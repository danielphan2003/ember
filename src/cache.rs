//! Host-side vsock HTTP cache proxy.
//!
//! Guests have no IP route to the host, LAN or tailnet. When caching is
//! enabled, `ember-agent` listens on `127.0.0.1:<guest_port>` inside the VM
//! and forwards connections over virtio-vsock (`CID=2`, port `CACHE_PORT`).
//! Firecracker bridges those guest-initiated vsock streams to
//! `<vm_dir>/vsock.sock_<CACHE_PORT>` on the host, where this module serves
//! either:
//!
//! - a local on-disk HTTP/WebDAV-compatible object cache with namespace
//!   isolation and LRU eviction, or
//! - a credential-injecting reverse proxy to a host-configured upstream
//!   (`http://`, `https://`, or `unix://`) without exposing credentials or
//!   arbitrary host networking to the guest.

use std::{
    convert::Infallible,
    io,
    os::fd::AsRawFd,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime},
};

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use futures_util::TryStreamExt;
use http::{
    HeaderMap, HeaderName, HeaderValue, Method, Request, Response, StatusCode, Uri, header,
};
use http_body_util::{BodyExt, Full, StreamBody, combinators::BoxBody};
use hyper::{
    body::{Frame, Incoming},
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
    sync::{Mutex, Semaphore, mpsc},
};
use tokio_stream::wrappers::ReceiverStream;
use tracing::warn;

use crate::{CACHE_PORT, config::CacheConfig};

/// Maximum concurrent cache HTTP connections per VM.
const MAX_CONNS_PER_VM: usize = 128;
/// Streaming read/write chunk size.
const CHUNK_SIZE: usize = 64 << 10;

/// Effective cache access mode for a VM.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheMode {
    Off,
    Ro,
    Rw,
}

impl CacheMode {
    pub fn parse(s: &str) -> Result<Self> {
        match s {
            "off" | "none" | "false" => Ok(Self::Off),
            "ro" | "readonly" | "read-only" => Ok(Self::Ro),
            "rw" | "readwrite" | "read-write" | "true" => Ok(Self::Rw),
            _ => bail!("cache_mode {s:?} must be \"rw\", \"ro\" or \"off\""),
        }
    }

    pub fn allows_write(self) -> bool {
        matches!(self, Self::Rw)
    }
}

/// Validates a cache namespace scope (safe for host directory names and headers).
pub fn validate_scope(scope: &str) -> Result<()> {
    if scope.is_empty()
        || scope.len() > 64
        || scope.starts_with('.')
        || scope.contains("..")
        || !scope
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        bail!(
            "cache_scope {scope:?} must be 1-64 ASCII letters, digits, '.', '_' or '-', not starting with '.'"
        );
    }
    Ok(())
}

/// Shared host-side cache proxy configuration and state.
#[derive(Clone)]
pub struct CacheProxy {
    inner: Arc<Inner>,
}

struct Inner {
    backend: Backend,
    guest_port: u16,
    default_mode: CacheMode,
    max_object_bytes: u64,
}

enum Backend {
    Local {
        dir: PathBuf,
        max_size_bytes: u64,
        evict_lock: Mutex<()>,
    },
    Upstream {
        target: UpstreamTarget,
        auth_header: Option<HeaderName>,
        auth_scheme: String,
        auth_token_file: Option<PathBuf>,
        client: reqwest::Client,
    },
}

enum UpstreamTarget {
    Http(url::Url),
    Unix(PathBuf),
}

/// Stops the per-VM vsock cache listener when the VM is destroyed or dropped.
pub struct ListenerGuard {
    abort: tokio::task::AbortHandle,
    path: PathBuf,
}

impl Drop for ListenerGuard {
    fn drop(&mut self) {
        self.abort.abort();
        let _ = std::fs::remove_file(&self.path);
    }
}

type RespBody = BoxBody<Bytes, io::Error>;

impl CacheProxy {
    /// Builds a proxy from config, returning `None` when caching is disabled.
    pub fn from_config(cfg: &CacheConfig) -> Result<Option<Self>> {
        if !cfg.is_enabled() {
            return Ok(None);
        }
        let default_mode = CacheMode::parse(&cfg.mode)?;
        let max_object_bytes = cfg.max_object_mib << 20;
        let backend = if let Some(dir) = &cfg.dir {
            std::fs::create_dir_all(dir.join(".tmp"))
                .with_context(|| format!("create cache dir {}", dir.display()))?;
            Backend::Local {
                dir: dir.clone(),
                max_size_bytes: cfg.max_size_mib << 20,
                evict_lock: Mutex::new(()),
            }
        } else {
            let raw = cfg.upstream.trim();
            let target = if let Some(sock) = raw.strip_prefix("unix://") {
                UpstreamTarget::Unix(PathBuf::from(sock))
            } else {
                let mut u =
                    url::Url::parse(raw).with_context(|| format!("cache.upstream {raw:?}"))?;
                // Trim a single trailing slash so joining `/foo` never doubles it.
                let trimmed = u.path().trim_end_matches('/').to_string();
                u.set_path(&trimmed);
                UpstreamTarget::Http(u)
            };
            let (auth_header, auth_token_file) = if let Some(path) = &cfg.auth_token_file {
                let name = HeaderName::from_bytes(cfg.auth_header.as_bytes())
                    .with_context(|| format!("cache.auth_header {:?}", cfg.auth_header))?;
                (Some(name), Some(path.clone()))
            } else {
                (None, None)
            };
            let client = reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(Duration::from_secs(10))
                .timeout(Duration::from_secs(300))
                .build()
                .context("build cache upstream HTTP client")?;
            Backend::Upstream {
                target,
                auth_header,
                auth_scheme: cfg.auth_scheme.clone(),
                auth_token_file,
                client,
            }
        };
        Ok(Some(Self {
            inner: Arc::new(Inner {
                backend,
                guest_port: cfg.guest_port,
                default_mode,
                max_object_bytes,
            }),
        }))
    }

    pub fn guest_port(&self) -> u16 {
        self.inner.guest_port
    }

    pub fn default_mode(&self) -> CacheMode {
        self.inner.default_mode
    }

    /// Resolves a per-job cache mode, refusing escalation above the server default.
    pub fn resolve_mode(&self, requested: Option<&str>) -> Result<CacheMode> {
        let mode = match requested.filter(|s| !s.is_empty()) {
            None => self.inner.default_mode,
            Some(s) => CacheMode::parse(s)?,
        };
        if mode == CacheMode::Rw && self.inner.default_mode != CacheMode::Rw {
            bail!("cache_mode=\"rw\" is not allowed when the server cache mode is read-only");
        }
        Ok(mode)
    }

    /// Binds Firecracker's guest->host vsock listener `<vsock_path>_<CACHE_PORT>`
    /// for one VM. Must be called before Firecracker starts so early guest
    /// connections do not race the listener.
    pub fn bind_vm(
        &self,
        vsock_path: &Path,
        scope: String,
        mode: CacheMode,
    ) -> Result<Option<ListenerGuard>> {
        if mode == CacheMode::Off {
            return Ok(None);
        }
        validate_scope(&scope)?;
        let path = vsock_listener_path(vsock_path);
        let _ = std::fs::remove_file(&path);
        let std_lis = std::os::unix::net::UnixListener::bind(&path)
            .with_context(|| format!("bind vsock cache proxy {}", path.display()))?;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
        std_lis.set_nonblocking(true)?;
        let lis = UnixListener::from_std(std_lis)?;
        let guard = self.spawn_listener(lis, path, scope, mode);
        Ok(Some(guard))
    }

    /// Serves the cache proxy on an already-bound Unix listener (used in tests
    /// and by `bind_vm`).
    pub fn spawn_listener(
        &self,
        lis: UnixListener,
        path: PathBuf,
        scope: String,
        mode: CacheMode,
    ) -> ListenerGuard {
        let inner = self.inner.clone();
        let scope = Arc::new(scope);
        let permits = Arc::new(Semaphore::new(MAX_CONNS_PER_VM));
        let task = tokio::spawn(async move {
            loop {
                let (stream, _) = match lis.accept().await {
                    Ok(s) => s,
                    Err(e) => {
                        warn!(error = %e, "cache proxy accept failed");
                        break;
                    }
                };
                let Ok(permit) = permits.clone().acquire_owned().await else {
                    break;
                };
                let inner = inner.clone();
                let scope = scope.clone();
                tokio::spawn(async move {
                    let _permit = permit;
                    let io = TokioIo::new(stream);
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let inner = inner.clone();
                        let scope = scope.clone();
                        async move { Ok::<_, Infallible>(handle_request(inner, scope, mode, req).await) }
                    });
                    if let Err(e) = hyper::server::conn::http1::Builder::new()
                        .keep_alive(false)
                        .max_buf_size(64 << 10)
                        .serve_connection(io, svc)
                        .await
                    {
                        tracing::debug!(error = %e, "cache proxy connection ended");
                    }
                });
            }
        });
        ListenerGuard {
            abort: task.abort_handle(),
            path,
        }
    }
}

/// Firecracker's UDS path for guest-initiated vsock connections to `CACHE_PORT`.
pub fn vsock_listener_path(vsock_path: &Path) -> PathBuf {
    PathBuf::from(format!("{}_{}", vsock_path.display(), CACHE_PORT))
}

async fn handle_request(
    inner: Arc<Inner>,
    scope: Arc<String>,
    mode: CacheMode,
    req: Request<Incoming>,
) -> Response<RespBody> {
    let (norm_path, query) = match sanitize_uri(req.uri()) {
        Ok(v) => v,
        Err(msg) => return plain(StatusCode::BAD_REQUEST, msg),
    };
    if let Some(cl) = req
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok())
        && cl > inner.max_object_bytes
    {
        return plain(StatusCode::PAYLOAD_TOO_LARGE, "object exceeds cache limit");
    }
    match &inner.backend {
        Backend::Local {
            dir,
            max_size_bytes,
            evict_lock,
        } => {
            handle_local(
                dir,
                *max_size_bytes,
                evict_lock,
                inner.max_object_bytes,
                &scope,
                mode,
                &norm_path,
                query.as_deref(),
                req,
            )
            .await
        }
        Backend::Upstream {
            target,
            auth_header,
            auth_scheme,
            auth_token_file,
            client,
        } => {
            handle_upstream(
                target,
                auth_header.as_ref(),
                auth_scheme,
                auth_token_file.as_deref(),
                client,
                inner.max_object_bytes,
                &scope,
                mode,
                &norm_path,
                query.as_deref(),
                req,
            )
            .await
        }
    }
}

/// Rejects absolute-form URIs, NUL/CRLF, backslashes, and `.` / `..` segments
/// (including percent-encoded forms) so guests cannot escape the cache prefix.
pub fn sanitize_uri(uri: &Uri) -> Result<(String, Option<String>), &'static str> {
    if uri.scheme().is_some() || uri.authority().is_some() {
        return Err("absolute URI not allowed");
    }
    let raw = uri.path();
    if !raw.starts_with('/') {
        return Err("path must start with /");
    }
    if raw.bytes().any(|b| matches!(b, 0 | b'\r' | b'\n' | b'\\')) {
        return Err("invalid byte in path");
    }
    for seg in raw.split('/').skip(1) {
        if seg.is_empty() {
            continue;
        }
        if seg == "." || seg == ".." {
            return Err("dot segment not allowed");
        }
        let decoded = percent_decode(seg)?;
        if decoded == "."
            || decoded == ".."
            || decoded
                .bytes()
                .any(|b| matches!(b, 0 | b'/' | b'\\' | b'\r' | b'\n'))
        {
            return Err("invalid encoded path segment");
        }
    }
    let query = match uri.query() {
        Some(q) if q.bytes().any(|b| matches!(b, 0 | b'\r' | b'\n')) => {
            return Err("invalid byte in query");
        }
        Some(q) => Some(q.to_string()),
        None => None,
    };
    Ok((raw.to_string(), query))
}

fn percent_decode(s: &str) -> Result<String, &'static str> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err("bad percent encoding");
            }
            let hi = from_hex(bytes[i + 1]).ok_or("bad percent encoding")?;
            let lo = from_hex(bytes[i + 2]).ok_or("bad percent encoding")?;
            out.push((hi << 4) | lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|_| "invalid utf-8 in path")
}

fn from_hex(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_local(
    dir: &Path,
    max_size_bytes: u64,
    evict_lock: &Mutex<()>,
    max_object_bytes: u64,
    scope: &str,
    mode: CacheMode,
    norm_path: &str,
    query: Option<&str>,
    req: Request<Incoming>,
) -> Response<RespBody> {
    let method = req.method().clone();
    if method == Method::from_bytes(b"MKCOL").unwrap() {
        if !mode.allows_write() {
            return plain(StatusCode::FORBIDDEN, "cache is read-only");
        }
        return empty(StatusCode::CREATED);
    }
    let key = norm_path.trim_start_matches('/');
    if key.is_empty() || key.ends_with('/') {
        return plain(
            StatusCode::BAD_REQUEST,
            "cache key must be a non-empty path",
        );
    }
    let full_key = match query {
        Some(q) => format!("{key}?{q}"),
        None => key.to_string(),
    };
    let digest = hex::encode(Sha256::digest(full_key.as_bytes()));
    let obj_path = dir.join(scope).join(&digest[..2]).join(&digest);

    match method {
        Method::GET | Method::HEAD => {
            let file = match tokio::fs::File::open(&obj_path).await {
                Ok(f) => f,
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    return plain(StatusCode::NOT_FOUND, "not found");
                }
                Err(e) => {
                    warn!(error = %e, "cache read failed");
                    return plain(StatusCode::INTERNAL_SERVER_ERROR, "cache read failed");
                }
            };
            let len = match file.metadata().await {
                Ok(m) => m.len(),
                Err(e) => {
                    warn!(error = %e, "cache stat failed");
                    return plain(StatusCode::INTERNAL_SERVER_ERROR, "cache read failed");
                }
            };
            touch_now(&file);
            let mut builder = Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_LENGTH, len.to_string())
                .header(header::ETAG, format!("\"{digest}\""));
            if method == Method::HEAD {
                return builder.body(empty_body()).unwrap();
            }
            let (tx, rx) = mpsc::channel::<io::Result<Frame<Bytes>>>(8);
            tokio::spawn(async move {
                let mut file = file;
                let mut buf = vec![0u8; CHUNK_SIZE];
                loop {
                    match file.read(&mut buf).await {
                        Ok(0) => break,
                        Ok(n) => {
                            let frame = Frame::data(Bytes::copy_from_slice(&buf[..n]));
                            if tx.send(Ok(frame)).await.is_err() {
                                break;
                            }
                        }
                        Err(e) => {
                            let _ = tx.send(Err(e)).await;
                            break;
                        }
                    }
                }
            });
            builder = builder.header(header::CONTENT_TYPE, "application/octet-stream");
            builder
                .body(StreamBody::new(ReceiverStream::new(rx)).boxed())
                .unwrap()
        }
        Method::PUT => {
            if !mode.allows_write() {
                return plain(StatusCode::FORBIDDEN, "cache is read-only");
            }
            let tmp_dir = dir.join(".tmp");
            if let Err(e) = tokio::fs::create_dir_all(&tmp_dir).await {
                warn!(error = %e, "cache tmp dir");
                return plain(StatusCode::INTERNAL_SERVER_ERROR, "cache write failed");
            }
            let tmp_path = tmp_dir.join(format!("{}.part", hex::encode(rand::random::<[u8; 8]>())));
            let mut tmp = match tokio::fs::File::create(&tmp_path).await {
                Ok(f) => f,
                Err(e) => {
                    warn!(error = %e, "cache temp file");
                    return plain(StatusCode::INTERNAL_SERVER_ERROR, "cache write failed");
                }
            };
            let mut body = req.into_body();
            let mut written = 0u64;
            while let Some(frame) = body.frame().await {
                let frame = match frame {
                    Ok(f) => f,
                    Err(_) => {
                        drop(tmp);
                        let _ = tokio::fs::remove_file(&tmp_path).await;
                        return plain(StatusCode::BAD_REQUEST, "truncated body");
                    }
                };
                let Some(data) = frame.data_ref() else {
                    continue;
                };
                written = written.saturating_add(data.len() as u64);
                if written > max_object_bytes {
                    drop(tmp);
                    let _ = tokio::fs::remove_file(&tmp_path).await;
                    return plain(StatusCode::PAYLOAD_TOO_LARGE, "object exceeds cache limit");
                }
                if let Err(e) = tmp.write_all(data).await {
                    warn!(error = %e, "cache write failed");
                    drop(tmp);
                    let _ = tokio::fs::remove_file(&tmp_path).await;
                    return plain(StatusCode::INTERNAL_SERVER_ERROR, "cache write failed");
                }
            }
            if let Err(e) = tmp.flush().await {
                warn!(error = %e, "cache flush failed");
                drop(tmp);
                let _ = tokio::fs::remove_file(&tmp_path).await;
                return plain(StatusCode::INTERNAL_SERVER_ERROR, "cache write failed");
            }
            drop(tmp);
            if let Some(parent) = obj_path.parent()
                && let Err(e) = tokio::fs::create_dir_all(parent).await
            {
                warn!(error = %e, "cache bucket dir");
                let _ = tokio::fs::remove_file(&tmp_path).await;
                return plain(StatusCode::INTERNAL_SERVER_ERROR, "cache write failed");
            }
            if let Err(e) = tokio::fs::rename(&tmp_path, &obj_path).await {
                warn!(error = %e, "cache rename failed");
                let _ = tokio::fs::remove_file(&tmp_path).await;
                return plain(StatusCode::INTERNAL_SERVER_ERROR, "cache write failed");
            }
            evict_if_needed(dir, max_size_bytes, evict_lock).await;
            empty(StatusCode::CREATED)
        }
        Method::DELETE => {
            if !mode.allows_write() {
                return plain(StatusCode::FORBIDDEN, "cache is read-only");
            }
            match tokio::fs::remove_file(&obj_path).await {
                Ok(()) => empty(StatusCode::NO_CONTENT),
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    plain(StatusCode::NOT_FOUND, "not found")
                }
                Err(e) => {
                    warn!(error = %e, "cache delete failed");
                    plain(StatusCode::INTERNAL_SERVER_ERROR, "cache delete failed")
                }
            }
        }
        _ => plain(StatusCode::METHOD_NOT_ALLOWED, "method not allowed"),
    }
}

fn touch_now(file: &tokio::fs::File) {
    unsafe {
        libc::futimens(file.as_raw_fd(), std::ptr::null());
    }
}

async fn evict_if_needed(dir: &Path, max_size_bytes: u64, lock: &Mutex<()>) {
    let Ok(_guard) = lock.try_lock() else {
        return;
    };
    let dir = dir.to_path_buf();
    let _ = tokio::task::spawn_blocking(move || evict_sync(&dir, max_size_bytes)).await;
}

/// Deletes the oldest-mtime cache entries across all scopes until total size
/// is at or below `max_size_bytes`.
pub fn evict_sync(dir: &Path, max_size_bytes: u64) -> usize {
    let mut files: Vec<(PathBuf, u64, SystemTime)> = Vec::new();
    let mut total = 0u64;
    collect_files(dir, dir, &mut files, &mut total);
    if total <= max_size_bytes {
        return 0;
    }
    files.sort_by_key(|(_, _, mtime)| *mtime);
    let mut removed = 0;
    for (path, size, _) in files {
        if total <= max_size_bytes {
            break;
        }
        if std::fs::remove_file(&path).is_ok() {
            total = total.saturating_sub(size);
            removed += 1;
        }
    }
    removed
}

fn collect_files(
    root: &Path,
    dir: &Path,
    out: &mut Vec<(PathBuf, u64, SystemTime)>,
    total: &mut u64,
) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for e in entries.flatten() {
        let path = e.path();
        if path.file_name().is_some_and(|n| n == ".tmp") && dir == root {
            continue;
        }
        let Ok(md) = e.metadata() else {
            continue;
        };
        if md.is_dir() {
            collect_files(root, &path, out, total);
        } else if md.is_file() {
            let len = md.len();
            let mtime = md.modified().unwrap_or(SystemTime::UNIX_EPOCH);
            *total = total.saturating_add(len);
            out.push((path, len, mtime));
        }
    }
}

fn is_hop_or_sensitive_req_header(name: &HeaderName) -> bool {
    matches!(
        name.as_str(),
        "authorization"
            | "proxy-authorization"
            | "cookie"
            | "host"
            | "connection"
            | "keep-alive"
            | "proxy-connection"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
            | "forwarded"
            | "x-forwarded-for"
            | "x-forwarded-host"
            | "x-forwarded-proto"
            | "x-ember-cache-scope"
    )
}

fn is_hop_or_sensitive_resp_header(name: &HeaderName) -> bool {
    matches!(
        name.as_str(),
        "set-cookie"
            | "www-authenticate"
            | "proxy-authenticate"
            | "connection"
            | "keep-alive"
            | "proxy-connection"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
    )
}

fn read_auth_header_value(scheme: &str, token_file: &Path) -> Result<HeaderValue> {
    let raw = std::fs::read_to_string(token_file)
        .with_context(|| format!("read cache auth token {}", token_file.display()))?;
    let tok = raw.trim();
    if tok.is_empty() {
        bail!("cache auth token file is empty");
    }
    let val = if scheme.is_empty() {
        tok.to_string()
    } else {
        format!("{scheme} {tok}")
    };
    HeaderValue::from_str(&val).context("invalid characters in cache auth token")
}

#[allow(clippy::too_many_arguments)]
async fn handle_upstream(
    target: &UpstreamTarget,
    auth_header: Option<&HeaderName>,
    auth_scheme: &str,
    auth_token_file: Option<&Path>,
    client: &reqwest::Client,
    max_object_bytes: u64,
    scope: &str,
    mode: CacheMode,
    norm_path: &str,
    query: Option<&str>,
    req: Request<Incoming>,
) -> Response<RespBody> {
    let method = req.method().clone();
    let is_read = matches!(method, Method::GET | Method::HEAD);
    let is_write = matches!(
        method,
        Method::PUT | Method::POST | Method::PATCH | Method::DELETE
    ) || method.as_str() == "MKCOL";
    if !is_read && !is_write {
        return plain(StatusCode::METHOD_NOT_ALLOWED, "method not allowed");
    }
    if is_write && !mode.allows_write() {
        return plain(StatusCode::FORBIDDEN, "cache is read-only");
    }

    let mut headers = HeaderMap::new();
    for (k, v) in req.headers() {
        if !is_hop_or_sensitive_req_header(k) {
            headers.append(k.clone(), v.clone());
        }
    }
    if let Ok(v) = HeaderValue::from_str(scope) {
        headers.insert(HeaderName::from_static("x-ember-cache-scope"), v);
    }
    if let (Some(h), Some(f)) = (auth_header, auth_token_file) {
        match read_auth_header_value(auth_scheme, f) {
            Ok(val) => {
                headers.insert(h.clone(), val);
            }
            Err(e) => {
                warn!(error = %e, "cache upstream auth token unavailable");
                return plain(StatusCode::BAD_GATEWAY, "cache upstream unavailable");
            }
        }
    }

    let has_body = !is_read;
    let exceeded = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut rx_opt = if has_body {
        let (tx, rx) = mpsc::channel::<io::Result<Bytes>>(4);
        let flag = exceeded.clone();
        let mut body = req.into_body();
        tokio::spawn(async move {
            let mut total = 0u64;
            while let Some(frame) = body.frame().await {
                let frame = match frame {
                    Ok(f) => f,
                    Err(e) => {
                        let _ = tx.send(Err(io::Error::other(e))).await;
                        return;
                    }
                };
                let Some(data) = frame.data_ref() else {
                    continue;
                };
                total = total.saturating_add(data.len() as u64);
                if total > max_object_bytes {
                    flag.store(true, std::sync::atomic::Ordering::Relaxed);
                    let _ = tx
                        .send(Err(io::Error::other("object exceeds cache limit")))
                        .await;
                    return;
                }
                if tx.send(Ok(data.clone())).await.is_err() {
                    return;
                }
            }
        });
        Some(rx)
    } else {
        None
    };

    match target {
        UpstreamTarget::Http(base) => {
            let mut url = base.clone();
            let joined = format!("{}{}", base.path().trim_end_matches('/'), norm_path);
            url.set_path(&joined);
            url.set_query(query);
            let mut rb = client.request(method, url).headers(headers);
            if let Some(rx) = rx_opt.take() {
                rb = rb.body(reqwest::Body::wrap_stream(ReceiverStream::new(rx)));
            }
            let resp = match rb.send().await {
                Ok(r) => r,
                Err(e) => {
                    if exceeded.load(std::sync::atomic::Ordering::Relaxed) {
                        return plain(StatusCode::PAYLOAD_TOO_LARGE, "object exceeds cache limit");
                    }
                    warn!(error = %e, "cache upstream request failed");
                    return plain(StatusCode::BAD_GATEWAY, "cache upstream unavailable");
                }
            };
            let mut builder = Response::builder().status(resp.status());
            for (k, v) in resp.headers() {
                if !is_hop_or_sensitive_resp_header(k) {
                    builder = builder.header(k, v);
                }
            }
            let stream = resp
                .bytes_stream()
                .map_ok(Frame::data)
                .map_err(io::Error::other);
            builder.body(StreamBody::new(stream).boxed()).unwrap()
        }
        UpstreamTarget::Unix(sock) => {
            let stream = match UnixStream::connect(sock).await {
                Ok(s) => s,
                Err(e) => {
                    warn!(error = %e, "cache unix upstream connect failed");
                    return plain(StatusCode::BAD_GATEWAY, "cache upstream unavailable");
                }
            };
            let (mut sender, conn) =
                match hyper::client::conn::http1::handshake(TokioIo::new(stream)).await {
                    Ok(c) => c,
                    Err(e) => {
                        warn!(error = %e, "cache unix upstream handshake failed");
                        return plain(StatusCode::BAD_GATEWAY, "cache upstream unavailable");
                    }
                };
            tokio::spawn(async move {
                if let Err(e) = conn.await {
                    tracing::debug!(error = %e, "cache unix upstream conn closed");
                }
            });
            let path_and_query = match query {
                Some(q) => format!("{norm_path}?{q}"),
                None => norm_path.to_string(),
            };
            let mut rb = Request::builder()
                .method(method)
                .uri(&path_and_query)
                .header(header::HOST, "localhost");
            for (k, v) in &headers {
                rb = rb.header(k, v);
            }
            let up_body: RespBody = match rx_opt.take() {
                Some(rx) => StreamBody::new(ReceiverStream::new(rx).map_ok(Frame::data)).boxed(),
                None => empty_body(),
            };
            let up_req = match rb.body(up_body) {
                Ok(r) => r,
                Err(_) => return plain(StatusCode::BAD_REQUEST, "invalid request"),
            };
            let resp = match sender.send_request(up_req).await {
                Ok(r) => r,
                Err(e) => {
                    if exceeded.load(std::sync::atomic::Ordering::Relaxed) {
                        return plain(StatusCode::PAYLOAD_TOO_LARGE, "object exceeds cache limit");
                    }
                    warn!(error = %e, "cache unix upstream request failed");
                    return plain(StatusCode::BAD_GATEWAY, "cache upstream unavailable");
                }
            };
            let mut builder = Response::builder().status(resp.status());
            for (k, v) in resp.headers() {
                if !is_hop_or_sensitive_resp_header(k) {
                    builder = builder.header(k, v);
                }
            }
            let body = resp.into_body().map_err(io::Error::other).boxed();
            builder.body(body).unwrap()
        }
    }
}

fn empty_body() -> RespBody {
    Full::new(Bytes::new())
        .map_err(|never| match never {})
        .boxed()
}

fn empty(status: StatusCode) -> Response<RespBody> {
    Response::builder()
        .status(status)
        .body(empty_body())
        .unwrap()
}

fn plain(status: StatusCode, msg: &'static str) -> Response<RespBody> {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .header(header::CONTENT_LENGTH, msg.len().to_string())
        .body(
            Full::new(Bytes::from_static(msg.as_bytes()))
                .map_err(|never| match never {})
                .boxed(),
        )
        .unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scope_validation() {
        assert!(validate_scope("default").is_ok());
        assert!(validate_scope("patchbay_v1.2-rc").is_ok());
        for bad in ["", ".", "..", ".hidden", "a/b", "a..b", "a b"] {
            assert!(validate_scope(bad).is_err(), "{bad:?} should fail");
        }
    }

    #[test]
    fn uri_sanitization() {
        assert_eq!(
            sanitize_uri(&"/v1/key?v=1".parse().unwrap()).unwrap(),
            ("/v1/key".into(), Some("v=1".into()))
        );
        for bad in [
            "http://169.254.169.254/latest",
            "/../etc/passwd",
            "/a/./b",
            "/a/%2e%2e/b",
            "/a/%2f/b",
            "/a/%5c/b",
        ] {
            let uri: Uri = bad.parse().unwrap();
            assert!(sanitize_uri(&uri).is_err(), "{bad:?} should be rejected");
        }
    }

    async fn unix_request(
        sock: &Path,
        method: Method,
        path: &str,
        body: &[u8],
        extra_headers: &[(&str, &str)],
    ) -> (StatusCode, HeaderMap, Vec<u8>) {
        let stream = UnixStream::connect(sock).await.unwrap();
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });
        let mut rb = Request::builder()
            .method(method)
            .uri(path)
            .header(header::HOST, "127.0.0.1");
        for &(k, v) in extra_headers {
            rb = rb.header(k, v);
        }
        let req = rb.body(Full::new(Bytes::copy_from_slice(body))).unwrap();
        let resp = sender.send_request(req).await.unwrap();
        let status = resp.status();
        let headers = resp.headers().clone();
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        (status, headers, bytes.to_vec())
    }

    #[tokio::test]
    async fn local_cache_crud_scope_ro_and_eviction() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = CacheConfig {
            dir: Some(dir.path().join("cache")),
            max_size_mib: 1,
            max_object_mib: 1,
            ..CacheConfig::default()
        };
        let proxy = CacheProxy::from_config(&cfg).unwrap().unwrap();
        let vsock_a = dir.path().join("vm-a.sock");
        let vsock_b = dir.path().join("vm-b.sock");
        let vsock_ro = dir.path().join("vm-ro.sock");
        let _ga = proxy
            .bind_vm(&vsock_a, "alpha".into(), CacheMode::Rw)
            .unwrap()
            .unwrap();
        let _gb = proxy
            .bind_vm(&vsock_b, "beta".into(), CacheMode::Rw)
            .unwrap()
            .unwrap();
        let _gro = proxy
            .bind_vm(&vsock_ro, "alpha".into(), CacheMode::Ro)
            .unwrap()
            .unwrap();
        let sock_a = vsock_listener_path(&vsock_a);
        let sock_b = vsock_listener_path(&vsock_b);
        let sock_ro = vsock_listener_path(&vsock_ro);

        // Miss -> PUT -> HIT in alpha.
        let (st, _, _) = unix_request(&sock_a, Method::GET, "/build/art.bin", b"", &[]).await;
        assert_eq!(st, StatusCode::NOT_FOUND);
        let (st, _, _) =
            unix_request(&sock_a, Method::PUT, "/build/art.bin", b"hello-cache", &[]).await;
        assert_eq!(st, StatusCode::CREATED);
        let (st, hdrs, body) = unix_request(&sock_a, Method::GET, "/build/art.bin", b"", &[]).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(body, b"hello-cache");
        assert!(hdrs.contains_key(header::ETAG));

        // Scope isolation: beta does not see alpha's object.
        let (st, _, _) = unix_request(&sock_b, Method::GET, "/build/art.bin", b"", &[]).await;
        assert_eq!(st, StatusCode::NOT_FOUND);

        // Read-only mode can read alpha, cannot write or delete.
        let (st, _, body) = unix_request(&sock_ro, Method::GET, "/build/art.bin", b"", &[]).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(body, b"hello-cache");
        let (st, _, _) =
            unix_request(&sock_ro, Method::PUT, "/build/other.bin", b"nope", &[]).await;
        assert_eq!(st, StatusCode::FORBIDDEN);
        let (st, _, _) = unix_request(&sock_ro, Method::DELETE, "/build/art.bin", b"", &[]).await;
        assert_eq!(st, StatusCode::FORBIDDEN);

        // Path traversal is rejected.
        let (st, _, _) = unix_request(&sock_a, Method::GET, "/../secret", b"", &[]).await;
        assert_eq!(st, StatusCode::BAD_REQUEST);

        // Eviction shrinks cache back to budget.
        let removed = evict_sync(&dir.path().join("cache"), 4);
        assert_eq!(removed, 1);
        let (st, _, _) = unix_request(&sock_a, Method::GET, "/build/art.bin", b"", &[]).await;
        assert_eq!(st, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn upstream_unix_proxy_injects_auth_and_strips_guest_headers() {
        let dir = tempfile::tempdir().unwrap();
        let up_sock = dir.path().join("upstream.sock");
        let up_lis = UnixListener::bind(&up_sock).unwrap();
        let token_file = dir.path().join("token");
        std::fs::write(&token_file, "host-secret-token\n").unwrap();

        // Upstream echoes back the Authorization and X-Ember-Cache-Scope headers it saw,
        // plus tries to set a Set-Cookie that the proxy must strip.
        tokio::spawn(async move {
            while let Ok((stream, _)) = up_lis.accept().await {
                tokio::spawn(async move {
                    let svc = service_fn(|req: Request<Incoming>| async move {
                        let auth = req
                            .headers()
                            .get(header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        let scope = req
                            .headers()
                            .get("x-ember-cache-scope")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        let cookie = req.headers().contains_key(header::COOKIE);
                        let body = format!("{auth}|{scope}|{cookie}|{}", req.uri());
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(StatusCode::OK)
                                .header(header::SET_COOKIE, "secret=1")
                                .body(Full::new(Bytes::from(body)))
                                .unwrap(),
                        )
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        let cfg = CacheConfig {
            upstream: format!("unix://{}", up_sock.display()),
            auth_header: "Authorization".into(),
            auth_scheme: "Bearer".into(),
            auth_token_file: Some(token_file),
            ..CacheConfig::default()
        };
        let proxy = CacheProxy::from_config(&cfg).unwrap().unwrap();
        let vsock = dir.path().join("vm.sock");
        let _g = proxy
            .bind_vm(&vsock, "trusted".into(), CacheMode::Rw)
            .unwrap()
            .unwrap();

        let (st, hdrs, body) = unix_request(
            &vsock_listener_path(&vsock),
            Method::GET,
            "/v1/item?k=1",
            b"",
            &[
                ("Authorization", "Bearer guest-spoof"),
                ("Cookie", "a=b"),
                ("X-Ember-Cache-Scope", "spoofed"),
            ],
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert!(!hdrs.contains_key(header::SET_COOKIE));
        assert_eq!(
            String::from_utf8(body).unwrap(),
            "Bearer host-secret-token|trusted|false|/v1/item?k=1"
        );
    }
}
