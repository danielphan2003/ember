//! The forgejo-runner's plugin.v1alpha BackendPlugin service: one
//! Firecracker microVM per job.

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::Result;
use hyper_util::rt::TokioIo;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tonic::{Code, Request, Response, Status, Streaming, transport::Endpoint};
use tracing::{info, warn};

use crate::{
    authority::ConnInfo,
    cache::{CacheMode, CacheProxy, validate_scope},
    config::{Config, Slot, validate_init_mode, validate_rootless_user},
    image::{Image, Progress, Store},
    pb::{
        self, CapabilitiesRequest, CapabilitiesResponse, CopyInChunk, CopyInResponse, CopyOutChunk,
        CopyOutRequest, CreateRequest, CreateResponse, ExecOutput, ExecRequest, RemoveRequest,
        RemoveResponse, StartOutput, StartRequest, backend_plugin_client::BackendPluginClient,
        data_chunk, exec_output, start_output,
    },
    vm::{self, Killer, Machine},
};

// Paths the runner lays files out under inside every VM.
const ROOT_PATH: &str = "/ember";
const ACT_PATH: &str = "/ember/act";
const TOOL_CACHE_PATH: &str = "/ember/toolcache";
const TEMP_PATH: &str = "/ember/tmp";

/// Bounds an environment when the runner sends no timeout.
const DEFAULT_LIFETIME: Duration = Duration::from_secs(6 * 3600);

/// Reserved backend_options keys used between peer ember servers.
pub(crate) const OPT_FORWARDED: &str = "ember_forwarded";
pub(crate) const OPT_NO_WAIT: &str = "ember_no_wait";

const PEER_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const PEER_CREATE_TIMEOUT: Duration = Duration::from_secs(15);
const PEER_START_OPEN_TIMEOUT: Duration = Duration::from_secs(30);
const PEER_REMOVE_TIMEOUT: Duration = Duration::from_secs(5);

/// The plugin. Cheap to clone; all state is shared.
#[derive(Clone)]
pub struct Server(Arc<Inner>);

struct Inner {
    cfg: Config,
    images: Arc<Store>,
    cache: Option<CacheProxy>,
    slot_permits: Arc<Semaphore>,
    free_slots: Mutex<Vec<Slot>>,
    mem_budget: u32,
    committed: Mutex<u32>,
    envs: Mutex<HashMap<String, Arc<Environment>>>,
    host: Box<dyn HostProbe>,
}

/// Host resources, replaceable in tests.
pub trait HostProbe: Send + Sync {
    fn mem_available_mib(&self) -> Option<u32>;
    fn disk_free_gib(&self, path: &std::path::Path) -> Option<u64>;
}

struct RealHost;

impl HostProbe for RealHost {
    fn mem_available_mib(&self) -> Option<u32> {
        meminfo_mib("MemAvailable:")
    }
    fn disk_free_gib(&self, path: &std::path::Path) -> Option<u64> {
        let c = std::ffi::CString::new(path.as_os_str().as_encoded_bytes()).ok()?;
        let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
        (unsafe { libc::statvfs(c.as_ptr(), &mut st) } == 0)
            .then(|| (st.f_bavail * st.f_frsize) >> 30)
    }
}

fn meminfo_mib(key: &str) -> Option<u32> {
    let s = std::fs::read_to_string("/proc/meminfo").ok()?;
    let line = s.lines().find(|l| l.starts_with(key))?;
    let kb: u64 = line[key.len()..]
        .trim()
        .trim_end_matches(" kB")
        .trim()
        .parse()
        .ok()?;
    Some((kb / 1024) as u32)
}

#[derive(Clone)]
struct RemoteHandle {
    peer: String,
    env_id: String,
    client: BackendPluginClient<tonic::transport::Channel>,
}

enum LocalBlock {
    Hard(Status),
    Busy(String),
}

struct Environment {
    id: String,
    image_ref: String,
    vcpus: u32,
    memory_mib: u32,
    disk_gib: u32,
    docker: bool,
    /// Original request, preserved so Start can forward to a peer if local cannot schedule.
    create_req: CreateRequest,
    /// False when this environment was already forwarded from another ember (1-hop limit).
    allow_forward: bool,
    /// True when the caller wants immediate ResourceExhausted instead of waiting on slots/memory.
    no_wait: bool,
    cache_mode: CacheMode,
    cache_scope: String,
    init_mode: String,
    rootless: bool,
    rootless_user: String,
    /// One RPC at a time per environment, as the protocol advises.
    state: Arc<tokio::sync::Mutex<State>>,
    /// Readable without `state`, so Remove can stop a VM whose agent call
    /// is stuck while holding it.
    killer: Mutex<Option<Killer>>,
    /// Readable without `state`, so Remove can tear down a forwarded remote
    /// environment even while a remote Exec is stuck holding `state`.
    remote_killer: Mutex<Option<RemoteHandle>>,
    lifetime: Mutex<Option<tokio::task::AbortHandle>>,
    disconnect: Mutex<Option<tokio::task::AbortHandle>>,
    exit_watch: Mutex<Option<tokio::task::AbortHandle>>,
}

#[derive(Default)]
struct State {
    /// Set by destroy: a Start that looked the environment up just before
    /// must not boot a VM nothing can reach.
    removed: bool,
    /// A boot in progress on a blocking thread.
    booting: Option<tokio::task::JoinHandle<anyhow::Result<Machine>>>,
    slot: Option<(Slot, OwnedSemaphorePermit)>,
    reserved_mib: u32,
    machine: Option<Machine>,
    /// Preserved console tail when `reap_exited` releases a dead VM's slot
    /// and memory before Remove arrives.
    exited_console: Option<String>,
    image: Option<Image>,
    /// Set when Start forwarded this environment to a peer ember.
    remote: Option<RemoteHandle>,
    /// Image ENV returned by a peer's StartComplete.
    remote_image_env: HashMap<String, String>,
}

impl Environment {
    fn kill(&self) {
        if let Some(k) = self.killer.lock().unwrap().as_ref() {
            k.kill();
        }
    }

    fn cache_url(&self, cache: Option<&CacheProxy>) -> Option<String> {
        let proxy = cache?;
        (self.cache_mode != CacheMode::Off)
            .then(|| format!("http://127.0.0.1:{}", proxy.guest_port()))
    }
}

async fn connect_peer(
    path: &Path,
) -> Result<BackendPluginClient<tonic::transport::Channel>, String> {
    let path = path.to_path_buf();
    let endpoint = Endpoint::from_static("http://ember").connect_timeout(PEER_CONNECT_TIMEOUT);
    let fut = endpoint.connect_with_connector(tower::service_fn(move |_| {
        let path = path.clone();
        async move {
            tokio::net::UnixStream::connect(path)
                .await
                .map(TokioIo::new)
        }
    }));
    let channel = tokio::time::timeout(PEER_CONNECT_TIMEOUT, fut)
        .await
        .map_err(|_| "connect timed out".to_string())?
        .map_err(|e| format!("{e}"))?;
    Ok(BackendPluginClient::new(channel).max_decoding_message_size(16 << 20))
}

async fn best_effort_remove(remote: &RemoteHandle) {
    let mut client = remote.client.clone();
    let req = RemoveRequest {
        environment_id: remote.env_id.clone(),
    };
    let _ = tokio::time::timeout(PEER_REMOVE_TIMEOUT, client.remove(req)).await;
}

type Stream<T> = ReceiverStream<Result<T, Status>>;

impl Server {
    pub fn new(cfg: Config, agent: &'static [u8]) -> Result<Self> {
        Self::with_host(cfg, agent, Box::new(RealHost))
    }

    pub fn with_host(cfg: Config, agent: &'static [u8], host: Box<dyn HostProbe>) -> Result<Self> {
        let images = Store::new(
            cfg.state_dir.join("images"),
            agent,
            cfg.image_refresh,
            cfg.disk_gib,
            cfg.max_image_mib,
            cfg.min_free_gib,
        )?;
        let cache = CacheProxy::from_config(&cfg.cache)?;
        let mem_budget = match cfg.memory_budget_mib {
            0 => meminfo_mib("MemTotal:")
                .map(|t| t.saturating_sub(cfg.host_reserve_mib))
                .unwrap_or(cfg.memory_mib * cfg.slots as u32)
                .max(cfg.memory_mib),
            b => b,
        };
        let mut slots = cfg.slot_list();
        slots.reverse(); // hand out ember0 first
        Ok(Self(Arc::new(Inner {
            slot_permits: Arc::new(Semaphore::new(cfg.slots)),
            free_slots: Mutex::new(slots),
            mem_budget,
            committed: Mutex::new(0),
            envs: Mutex::new(HashMap::new()),
            images,
            cache,
            host,
            cfg,
        })))
    }

    pub fn images(&self) -> &Arc<Store> {
        &self.0.images
    }

    /// Memory currently committed to running VMs, in MiB.
    pub fn committed_mib(&self) -> u32 {
        *self.0.committed.lock().unwrap()
    }

    /// Free VM slots currently available.
    pub fn available_slots(&self) -> usize {
        self.0.slot_permits.available_permits()
    }

    /// Number of environments currently tracked.
    pub fn env_count(&self) -> usize {
        self.0.envs.lock().unwrap().len()
    }

    fn vm_dir(&self, id: &str) -> PathBuf {
        self.0.cfg.state_dir.join("vms").join(id)
    }

    /// Removes VM directories left by a previous run.
    pub fn clean_stale(&self) {
        let _ = std::fs::remove_dir_all(self.0.cfg.state_dir.join("vms"));
    }

    /// Removes VM directories that belong to no environment, left by a
    /// crash during teardown, say. Entries are listed before the live set
    /// is taken, and environments are registered before their directory
    /// exists, so a live one is never removed.
    pub fn prune_vm_dirs(&self) -> usize {
        let Ok(entries) = std::fs::read_dir(self.0.cfg.state_dir.join("vms")) else {
            return 0;
        };
        let entries: Vec<_> = entries.flatten().collect();
        let live: std::collections::HashSet<String> =
            self.0.envs.lock().unwrap().keys().cloned().collect();
        entries
            .into_iter()
            .filter(|e| !live.contains(&*e.file_name().to_string_lossy()))
            .filter(|e| std::fs::remove_dir_all(e.path()).is_ok())
            .count()
    }

    fn snapshot(&self) -> Vec<Arc<Environment>> {
        self.0.envs.lock().unwrap().values().cloned().collect()
    }

    /// Kills every VM at once, without waiting for in-flight calls.
    pub fn kill_all(&self) {
        for e in self.snapshot() {
            e.kill();
            if let Some(remote) = e.remote_killer.lock().unwrap().take() {
                tokio::spawn(async move {
                    best_effort_remove(&remote).await;
                });
            }
        }
    }

    /// Destroys every environment. Call after the gRPC server has stopped.
    pub async fn shutdown(&self) {
        self.kill_all();
        for e in self.snapshot() {
            self.destroy(&e).await;
        }
    }

    fn lookup(&self, id: &str) -> Result<Arc<Environment>, Status> {
        self.0
            .envs
            .lock()
            .unwrap()
            .get(id)
            .cloned()
            .ok_or_else(|| Status::not_found(format!("environment {id:?} not found")))
    }

    /// Stops the VM and returns its slot, memory and disk, but keeps the
    /// environment known so the runner's Remove still succeeds.
    async fn teardown(&self, st: &mut State, id: &str) {
        if let Some(boot) = st.booting.take()
            && let Ok(Ok(m)) = boot.await
        {
            m.destroy().await;
        }
        if let Some(m) = st.machine.take() {
            m.destroy().await;
        }
        if let Some(remote) = st.remote.take() {
            best_effort_remove(&remote).await;
        }
        st.remote_image_env.clear();
        let _ = tokio::fs::remove_dir_all(self.vm_dir(id)).await;
        if let Some((slot, permit)) = st.slot.take() {
            self.0.free_slots.lock().unwrap().push(slot);
            drop(permit);
        }
        if st.reserved_mib > 0 {
            *self.0.committed.lock().unwrap() -= st.reserved_mib;
            st.reserved_mib = 0;
        }
    }

    /// Immediately releases a dead VM's slot and memory budget so an OOM-killed
    /// or externally killed Firecracker process never wedges accounting until
    /// Remove arrives. Keeps the environment and console tail for diagnostics.
    async fn reap_exited(&self, e: &Arc<Environment>) {
        let mut st = e.state.lock().await;
        if st.removed {
            return;
        }
        if !st.machine.as_ref().is_some_and(Machine::has_exited) {
            return;
        }
        if let Some(m) = st.machine.take() {
            st.exited_console = Some(m.console_tail(20));
            m.destroy().await;
        }
        if let Some((slot, permit)) = st.slot.take() {
            self.0.free_slots.lock().unwrap().push(slot);
            drop(permit);
        }
        if st.reserved_mib > 0 {
            *self.0.committed.lock().unwrap() -= st.reserved_mib;
            st.reserved_mib = 0;
        }
        *e.killer.lock().unwrap() = None;
        warn!(env = %e.id, "microVM exited; released slot and memory");
    }

    /// Tears the environment down and forgets it.
    async fn destroy(&self, e: &Arc<Environment>) {
        if let Some(h) = e.exit_watch.lock().unwrap().take() {
            h.abort();
        }
        e.kill();
        let remote = e.remote_killer.lock().unwrap().take();
        if let Some(remote) = remote {
            best_effort_remove(&remote).await;
        }
        let mut st = e.state.lock().await;
        st.removed = true;
        // Remote was already removed above if present in remote_killer; avoid
        // double-removing on a slow or unreachable peer.
        st.remote = None;
        self.teardown(&mut st, &e.id).await;
        *e.killer.lock().unwrap() = None;
        if let Some(h) = e.lifetime.lock().unwrap().take() {
            h.abort();
        }
        if let Some(h) = e.disconnect.lock().unwrap().take() {
            h.abort();
        }
        if self.0.envs.lock().unwrap().remove(&e.id).is_some() {
            info!(env = %e.id, "removed");
        }
    }

    /// Checks whether this host cannot schedule `e` right now, distinguishing
    /// hard failures (low disk, over memory budget) from transient busyness.
    fn local_block_reason(&self, e: &Environment) -> Option<LocalBlock> {
        let inner = &self.0;
        if let Some(free) = inner.host.disk_free_gib(&inner.cfg.state_dir)
            && free < inner.cfg.min_free_gib
        {
            return Some(LocalBlock::Hard(Status::resource_exhausted(format!(
                "only {free} GiB free in {} (min_free_gib is {}); refusing to start a VM",
                inner.cfg.state_dir.display(),
                inner.cfg.min_free_gib
            ))));
        }
        if e.memory_mib > inner.mem_budget {
            return Some(LocalBlock::Hard(Status::invalid_argument(format!(
                "job asks for {} MiB, more than the {} MiB budget for all VMs",
                e.memory_mib, inner.mem_budget
            ))));
        }
        if inner.slot_permits.available_permits() == 0 {
            return Some(LocalBlock::Busy(format!(
                "all {} slots busy",
                inner.cfg.slots
            )));
        }
        let free = inner.host.mem_available_mib();
        let committed = *inner.committed.lock().unwrap();
        if committed + e.memory_mib > inner.mem_budget
            || free.is_some_and(|f| f < e.memory_mib + inner.cfg.host_reserve_mib)
        {
            return Some(LocalBlock::Busy(format!(
                "memory busy: {committed} of {} MiB promised to VMs, {} MiB available on the host; job needs {} MiB",
                inner.mem_budget,
                free.map_or("?".into(), |f| f.to_string()),
                e.memory_mib
            )));
        }
        None
    }

    /// Non-blocking attempt to acquire a local slot and memory reservation.
    fn try_acquire_local(&self, e: &Environment, st: &mut State) -> Result<(), String> {
        let inner = &self.0;
        let Ok(permit) = inner.slot_permits.clone().try_acquire_owned() else {
            return Err(format!("all {} slots busy", inner.cfg.slots));
        };
        let free = inner.host.mem_available_mib();
        let ok = {
            let mut committed = inner.committed.lock().unwrap();
            let fits = *committed + e.memory_mib <= inner.mem_budget
                && free.is_none_or(|f| f >= e.memory_mib + inner.cfg.host_reserve_mib);
            if fits {
                *committed += e.memory_mib;
            }
            fits
        };
        if ok {
            st.reserved_mib = e.memory_mib;
            let slot = inner
                .free_slots
                .lock()
                .unwrap()
                .pop()
                .expect("a permit means a free slot");
            st.slot = Some((slot, permit));
            Ok(())
        } else {
            drop(permit);
            let committed = *inner.committed.lock().unwrap();
            Err(format!(
                "memory busy: {committed} of {} MiB promised to VMs, {} MiB available on the host; job needs {} MiB",
                inner.mem_budget,
                free.map_or("?".into(), |f| f.to_string()),
                e.memory_mib
            ))
        }
    }

    /// Tries each configured peer in order. Returns Ok(true) once a peer has
    /// started the environment, Ok(false) if forwarding is disabled, or Err
    /// with per-peer failure descriptions if every peer failed.
    async fn try_forward(
        &self,
        e: &Environment,
        st: &mut State,
        log: &StartLog,
        reason: &str,
    ) -> Result<bool, Vec<String>> {
        if !e.allow_forward || self.0.cfg.peers.is_empty() {
            return Ok(false);
        }
        let mut fwd_req = e.create_req.clone();
        fwd_req
            .backend_options
            .insert(OPT_FORWARDED.into(), "1".into());
        fwd_req
            .backend_options
            .insert(OPT_NO_WAIT.into(), "1".into());

        let mut errors = Vec::new();
        for peer in &self.0.cfg.peers {
            let path = Path::new(peer.trim_start_matches("unix://"));
            log.line(format!("local unavailable ({reason}); trying peer {peer}"))
                .await;
            let mut client = match connect_peer(path).await {
                Ok(c) => c,
                Err(err) => {
                    warn!(env = %e.id, peer = %peer, error = %err, "peer connect failed");
                    errors.push(format!("{peer}: {err}"));
                    continue;
                }
            };
            let remote_id = match tokio::time::timeout(
                PEER_CREATE_TIMEOUT,
                client.create(fwd_req.clone()),
            )
            .await
            {
                Ok(Ok(resp)) => resp.into_inner().environment_id,
                Ok(Err(s)) => {
                    warn!(env = %e.id, peer = %peer, error = %s.message(), "peer create failed");
                    errors.push(format!("{peer}: {}", s.message()));
                    continue;
                }
                Err(_) => {
                    warn!(env = %e.id, peer = %peer, "peer create timed out");
                    errors.push(format!("{peer}: create timed out"));
                    continue;
                }
            };

            let handle = RemoteHandle {
                peer: peer.clone(),
                env_id: remote_id.clone(),
                client: client.clone(),
            };
            // Make Remove able to tear down the remote env even if Start is cancelled mid-boot.
            *e.remote_killer.lock().unwrap() = Some(handle.clone());
            st.remote = Some(handle.clone());

            let start_stream = match tokio::time::timeout(
                PEER_START_OPEN_TIMEOUT,
                client.start(StartRequest {
                    environment_id: remote_id.clone(),
                }),
            )
            .await
            {
                Ok(Ok(resp)) => resp.into_inner(),
                Ok(Err(s)) => {
                    warn!(env = %e.id, peer = %peer, error = %s.message(), "peer start failed");
                    errors.push(format!("{peer}: {}", s.message()));
                    *e.remote_killer.lock().unwrap() = None;
                    st.remote = None;
                    best_effort_remove(&handle).await;
                    continue;
                }
                Err(_) => {
                    warn!(env = %e.id, peer = %peer, "peer start timed out");
                    errors.push(format!("{peer}: start timed out"));
                    *e.remote_killer.lock().unwrap() = None;
                    st.remote = None;
                    best_effort_remove(&handle).await;
                    continue;
                }
            };

            let mut stream = start_stream;
            let mut completed: Option<HashMap<String, String>> = None;
            let mut stream_err: Option<String> = None;
            while let Some(item) = stream.next().await {
                match item {
                    Ok(msg) => match msg.output {
                        Some(start_output::Output::Data(d)) => {
                            let _ = log
                                .tx
                                .send(Ok(StartOutput {
                                    output: Some(start_output::Output::Data(d)),
                                }))
                                .await;
                        }
                        Some(start_output::Output::StartComplete(done)) => {
                            completed = Some(done.image_env);
                            break;
                        }
                        None => {}
                    },
                    Err(s) => {
                        stream_err = Some(s.message().to_string());
                        break;
                    }
                }
            }

            if let Some(image_env) = completed {
                st.remote_image_env = image_env;
                info!(env = %e.id, peer = %peer, remote_env = %remote_id, "forwarded");
                return Ok(true);
            }

            let err = stream_err.unwrap_or_else(|| "start stream ended unexpectedly".into());
            warn!(env = %e.id, peer = %peer, error = %err, "peer start failed");
            errors.push(format!("{peer}: {err}"));
            *e.remote_killer.lock().unwrap() = None;
            st.remote = None;
            best_effort_remove(&handle).await;
        }
        Err(errors)
    }

    /// Takes a slot and reserves the VM's memory. Waits while the budget is
    /// spent or the host is short of memory, holding no slot meanwhile so a
    /// smaller job can still start. When `e.no_wait` is set, fails immediately
    /// instead of waiting.
    async fn acquire(&self, e: &Environment, st: &mut State, log: &StartLog) -> Result<(), Status> {
        let inner = &self.0;
        if e.memory_mib > inner.mem_budget {
            return Err(Status::invalid_argument(format!(
                "job asks for {} MiB, more than the {} MiB budget for all VMs",
                e.memory_mib, inner.mem_budget
            )));
        }
        if e.no_wait {
            return self
                .try_acquire_local(e, st)
                .map_err(Status::resource_exhausted);
        }
        let (mut warned_slots, mut warned_mem) = (false, false);
        loop {
            if inner.slot_permits.available_permits() == 0 && !warned_slots {
                log.line(format!("all {} slots busy; waiting", inner.cfg.slots))
                    .await;
                warned_slots = true;
            }
            let permit = inner
                .slot_permits
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| Status::unavailable("shutting down"))?;
            let free = inner.host.mem_available_mib();
            let ok = {
                let mut committed = inner.committed.lock().unwrap();
                let fits = *committed + e.memory_mib <= inner.mem_budget
                    && free.is_none_or(|f| f >= e.memory_mib + inner.cfg.host_reserve_mib);
                if fits {
                    *committed += e.memory_mib;
                }
                fits
            };
            if ok {
                st.reserved_mib = e.memory_mib;
                let slot = inner
                    .free_slots
                    .lock()
                    .unwrap()
                    .pop()
                    .expect("a permit means a free slot");
                st.slot = Some((slot, permit));
                return Ok(());
            }
            drop(permit);
            if !warned_mem {
                let committed = *inner.committed.lock().unwrap();
                log.line(format!(
                    "waiting for memory: {committed} of {} MiB promised to VMs, {} MiB available on the host; job needs {} MiB",
                    inner.mem_budget,
                    free.map_or("?".into(), |f| f.to_string()),
                    e.memory_mib
                ))
                .await;
                warned_mem = true;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    async fn start_inner(
        &self,
        e: Arc<Environment>,
        st: &mut State,
        log: &StartLog,
    ) -> Result<(), Status> {
        let cfg = &self.0.cfg;
        let began = Instant::now();
        if let Some(block) = self.local_block_reason(&e) {
            let reason = match &block {
                LocalBlock::Hard(s) => s.message().to_string(),
                LocalBlock::Busy(msg) => msg.clone(),
            };
            match self.try_forward(&e, st, log, &reason).await {
                Ok(true) => return Ok(()),
                Ok(false) => match block {
                    LocalBlock::Hard(s) => return Err(s),
                    LocalBlock::Busy(msg) if e.no_wait => {
                        return Err(Status::resource_exhausted(msg));
                    }
                    LocalBlock::Busy(_) => {}
                },
                Err(errs) => match block {
                    LocalBlock::Hard(s) => {
                        return Err(Status::new(
                            s.code(),
                            format!("{} (peers unavailable: {})", s.message(), errs.join("; ")),
                        ));
                    }
                    LocalBlock::Busy(_) => {
                        log.line(format!(
                            "peers unavailable ({}); waiting locally",
                            errs.join("; ")
                        ))
                        .await;
                    }
                },
            }
        }
        if let Some(free) = self.0.host.disk_free_gib(&cfg.state_dir)
            && free < cfg.min_free_gib
        {
            return Err(Status::resource_exhausted(format!(
                "only {free} GiB free in {} (min_free_gib is {}); refusing to start a VM",
                cfg.state_dir.display(),
                cfg.min_free_gib
            )));
        }
        let tx = log.tx.clone();
        let progress: Progress = Arc::new(move |line: String| {
            let _ = tx.try_send(Ok(data_line(&line)));
        });
        let img = self
            .0
            .images
            .ensure(&e.image_ref, progress)
            .await
            .map_err(|err| {
                Status::failed_precondition(format!("image {}: {err:#}", e.image_ref))
            })?;
        st.image = Some(img.clone());

        if !e.no_wait
            && e.allow_forward
            && !cfg.peers.is_empty()
            && let Err(busy) = self.try_acquire_local(&e, st)
        {
            match self.try_forward(&e, st, log, &busy).await {
                Ok(true) => return Ok(()),
                Ok(false) => {}
                Err(errs) => {
                    log.line(format!(
                        "peers unavailable ({}); waiting locally",
                        errs.join("; ")
                    ))
                    .await;
                }
            }
        }
        if st.slot.is_none() {
            self.acquire(&e, st, log).await?;
        }
        let slot = st.slot.as_ref().map(|(s, _)| s.clone()).expect("acquired");
        let boot_start = Instant::now();
        let cache = self
            .0
            .cache
            .as_ref()
            .filter(|_| e.cache_mode != CacheMode::Off)
            .map(|p| (p.clone(), e.cache_scope.clone(), e.cache_mode));
        let rootless = if e.rootless {
            if !e.rootless_user.is_empty() {
                Some(e.rootless_user.clone())
            } else if !img.user.is_empty() && img.user != "root" && img.user != "0" {
                Some(img.user.clone())
            } else {
                Some(String::new())
            }
        } else {
            None
        };
        let spec = vm::Spec {
            dir: self.vm_dir(&e.id),
            firecracker: cfg.firecracker.clone(),
            kernel: cfg.kernel.clone(),
            base_rootfs: img.rootfs.clone(),
            disk_bytes: u64::from(e.disk_gib) << 30,
            vcpus: e.vcpus,
            memory_mib: e.memory_mib,
            tap: slot.tap.clone(),
            mac: slot.mac.clone(),
            guest_cidr: slot.guest_cidr(),
            gateway: slot.host.to_string(),
            dns: cfg.dns.clone(),
            hostname: e.id.clone(),
            docker: e.docker,
            cache,
            init_mode: e.init_mode.clone(),
            rootless,
        };
        // Cloning (or copying, without reflinks) and resize2fs are disk work:
        // keep them off the async workers.
        let rt = tokio::runtime::Handle::current();
        // The handle lives in the state, so a Start cancelled mid-boot leaves
        // it for teardown to wait on: the VM must be gone before its tap and
        // slot are handed to another job.
        let boot = st.booting.insert(tokio::task::spawn_blocking(move || {
            let _guard = rt.enter(); // boot spawns tasks for the console and exit
            vm::boot(&spec)
        }));
        let booted = boot.await;
        st.booting = None;
        let machine = booted
            .map_err(|err| Status::internal(format!("boot: {err}")))?
            .map_err(|err| Status::internal(format!("boot: {err:#}")))?;
        *e.killer.lock().unwrap() = Some(machine.killer());
        let machine = st.machine.insert(machine);
        if let Err(err) = machine.wait_agent(Duration::from_secs(60)).await {
            let tail = machine.console_tail(40);
            return Err(Status::internal(format!(
                "microVM did not come up: {err:#}\n--- console (last 40 lines) ---\n{tail}"
            )));
        }
        let mut exited = machine.exited();
        let (server, env) = (self.clone(), e.clone());
        let watch = tokio::spawn(async move {
            if exited.wait_for(|&dead| dead).await.is_ok() {
                server.reap_exited(&env).await;
            }
        });
        *e.exit_watch.lock().unwrap() = Some(watch.abort_handle());
        log.line(format!(
            "microVM {} ready: {}, {} vCPU, {} MiB; booted in {} ms ({} ms total)",
            e.id,
            short_digest(&img.digest),
            e.vcpus,
            e.memory_mib,
            boot_start.elapsed().as_millis(),
            began.elapsed().as_millis()
        ))
        .await;
        info!(env = %e.id, slot = %slot.tap, boot_ms = boot_start.elapsed().as_millis() as u64, "started");
        Ok(())
    }

    /// Whether the VM behind an environment has died, and why, for errors.
    fn vm_gone(st: &State, err: impl std::fmt::Display) -> String {
        if let Some(tail) = &st.exited_console {
            return format!(
                "the microVM stopped (out of memory, timeout or guest crash)\n--- console (last 20 lines) ---\n{tail}"
            );
        }
        match &st.machine {
            Some(m) if m.has_exited() => format!(
                "the microVM stopped (out of memory, timeout or guest crash)\n--- console (last 20 lines) ---\n{}",
                m.console_tail(20)
            ),
            _ => err.to_string(),
        }
    }
}

struct StartLog {
    tx: mpsc::Sender<Result<StartOutput, Status>>,
}

fn data_line(line: &str) -> StartOutput {
    StartOutput {
        output: Some(start_output::Output::Data(pb::DataChunk {
            stream: data_chunk::Stream::Stdout as i32,
            data: format!("ember: {line}\n").into_bytes(),
        })),
    }
}

impl StartLog {
    async fn line(&self, line: String) {
        let _ = self.tx.send(Ok(data_line(&line))).await;
    }
}

#[tonic::async_trait]
impl pb::backend_plugin_server::BackendPlugin for Server {
    async fn capabilities(
        &self,
        _: Request<CapabilitiesRequest>,
    ) -> Result<Response<CapabilitiesResponse>, Status> {
        Ok(Response::new(CapabilitiesResponse {
            name: "ember".into(),
        }))
    }

    async fn create(
        &self,
        req: Request<CreateRequest>,
    ) -> Result<Response<CreateResponse>, Status> {
        let conn = req.extensions().get::<ConnInfo>().cloned();
        let req = req.into_inner();
        if !req.services.is_empty() {
            return Err(Status::invalid_argument(
                "ember does not support service containers: run the service inside the job (it is a full VM)",
            ));
        }
        let cfg = &self.0.cfg;
        let opts = &req.backend_options;
        let allow_forward = opts.get(OPT_FORWARDED).map(String::as_str) != Some("1");
        let no_wait = opts.get(OPT_NO_WAIT).map(String::as_str) == Some("1");
        let cache_mode = match &self.0.cache {
            Some(proxy) => proxy
                .resolve_mode(opts.get("cache_mode").map(String::as_str))
                .map_err(|e| Status::invalid_argument(e.to_string()))?,
            None => match opts.get("cache_mode").filter(|v| !v.is_empty()) {
                None => CacheMode::Off,
                Some(v) => match CacheMode::parse(v) {
                    Ok(CacheMode::Off) => CacheMode::Off,
                    Ok(_) => {
                        return Err(Status::failed_precondition(
                            "cache_mode requested, but server cache is not configured",
                        ));
                    }
                    Err(e) => return Err(Status::invalid_argument(e.to_string())),
                },
            },
        };
        let cache_scope = match opts.get("cache_scope").filter(|v| !v.is_empty()) {
            None => "default".to_string(),
            Some(s) => {
                validate_scope(s).map_err(|e| Status::invalid_argument(e.to_string()))?;
                s.clone()
            }
        };
        let init_mode = match opts.get("init_mode").filter(|v| !v.is_empty()) {
            None => cfg.init_mode.clone(),
            Some(m) => {
                validate_init_mode(m).map_err(|e| Status::invalid_argument(e.to_string()))?;
                m.clone()
            }
        };
        let rootless = bool_option(opts, "rootless", cfg.rootless)?;
        let rootless_user = match opts.get("rootless_user").filter(|v| !v.is_empty()) {
            None => cfg.rootless_user.clone(),
            Some(u) => {
                validate_rootless_user(u).map_err(|e| Status::invalid_argument(e.to_string()))?;
                u.clone()
            }
        };
        let keep_on_disconnect = bool_option(opts, "keep_on_disconnect", false)?;
        let id = format!("ember-{}", hex::encode(rand::random::<[u8; 6]>()));
        let image_ref = [&req.image, &req.label_arg, &cfg.default_image]
            .into_iter()
            .find(|s| !s.is_empty())
            .cloned()
            .unwrap_or_default();
        let lifetime = req
            .environment_timeout
            .and_then(|d| Duration::try_from(d).ok())
            .filter(|d| !d.is_zero())
            .unwrap_or(DEFAULT_LIFETIME);
        let vcpus = int_option(opts, "vcpus", cfg.vcpus, 1, 32)?;
        let memory_mib = int_option(opts, "memory_mib", cfg.memory_mib, 128, 1 << 20)?;
        let disk_gib = int_option(opts, "disk_gib", cfg.disk_gib, 1, 1024)?;
        let docker = bool_option(opts, "docker", false)?;
        let e = Arc::new(Environment {
            id: id.clone(),
            image_ref,
            vcpus,
            memory_mib,
            disk_gib,
            docker,
            create_req: req,
            allow_forward,
            no_wait,
            cache_mode,
            cache_scope,
            init_mode,
            rootless,
            rootless_user,
            state: Arc::new(tokio::sync::Mutex::new(State::default())),
            killer: Mutex::new(None),
            remote_killer: Mutex::new(None),
            lifetime: Mutex::new(None),
            disconnect: Mutex::new(None),
            exit_watch: Mutex::new(None),
        });
        // The lifetime runs from Create, so an environment whose Remove never
        // comes (the runner restarted mid-job) still gives its slot back. The
        // handle is in place before the environment is visible to Remove.
        let (server, env) = (self.clone(), e.clone());
        let timer = tokio::spawn(async move {
            tokio::time::sleep(lifetime).await;
            warn!(env = %env.id, after = ?lifetime, "environment lifetime exceeded; removing");
            env.lifetime.lock().unwrap().take();
            server.destroy(&env).await;
        });
        *e.lifetime.lock().unwrap() = Some(timer.abort_handle());
        if !keep_on_disconnect && let Some(conn) = conn {
            let mut closed = conn.closed;
            let (server, env) = (self.clone(), e.clone());
            let watch = tokio::spawn(async move {
                if closed.wait_for(|&c| c).await.is_ok() {
                    warn!(env = %env.id, "client disconnected; removing");
                    env.disconnect.lock().unwrap().take();
                    server.destroy(&env).await;
                }
            });
            *e.disconnect.lock().unwrap() = Some(watch.abort_handle());
        }
        self.0.envs.lock().unwrap().insert(id.clone(), e.clone());
        info!(env = %id, image = %e.image_ref, vcpus = e.vcpus, memory_mib = e.memory_mib, "create");
        Ok(Response::new(CreateResponse {
            environment_id: id,
            root_path: ROOT_PATH.into(),
            act_path: ACT_PATH.into(),
            tool_cache_path: TOOL_CACHE_PATH.into(),
            temp_path: TEMP_PATH.into(),
            os: "Linux".into(),
            arch: runner_arch().into(),
            ..Default::default()
        }))
    }

    type StartStream = Stream<StartOutput>;
    async fn start(
        &self,
        req: Request<StartRequest>,
    ) -> Result<Response<Self::StartStream>, Status> {
        let e = self.lookup(&req.into_inner().environment_id)?;
        let (tx, rx) = mpsc::channel(64);
        let server = self.clone();
        tokio::spawn(async move {
            let log = StartLog { tx: tx.clone() };
            let mut st = e.state.clone().lock_owned().await;
            if st.removed {
                let _ = tx
                    .send(Err(Status::not_found(format!(
                        "environment {:?} was removed",
                        e.id
                    ))))
                    .await;
                return;
            }
            if st.machine.is_some() || st.remote.is_some() || st.exited_console.is_some() {
                let _ = tx
                    .send(Err(Status::failed_precondition(
                        "environment already started",
                    )))
                    .await;
                return;
            }
            // A closed stream means the job was cancelled: stop starting.
            // Whatever was acquired is in `st`, so Remove cleans it up.
            let res = tokio::select! {
                r = server.start_inner(e.clone(), &mut st, &log) => r,
                _ = tx.closed() => Err(Status::cancelled("start cancelled")),
            };
            match res {
                Ok(()) => {
                    let env = if st.remote.is_some() {
                        st.remote_image_env.clone()
                    } else {
                        let mut env = st
                            .image
                            .as_ref()
                            .map(|i| image_env(&i.env))
                            .unwrap_or_default();
                        if let Some(url) = e.cache_url(server.0.cache.as_ref()) {
                            env.insert("EMBER_CACHE_URL".into(), url);
                        }
                        env
                    };
                    let done = StartOutput {
                        output: Some(start_output::Output::StartComplete(pb::StartComplete {
                            image_env: env,
                        })),
                    };
                    let _ = tx.send(Ok(done)).await;
                }
                Err(status) => {
                    *e.remote_killer.lock().unwrap() = None;
                    server.teardown(&mut st, &e.id).await; // the runner still sends Remove
                    *e.killer.lock().unwrap() = None;
                    let _ = tx.send(Err(status)).await;
                }
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }

    type ExecStream = Stream<ExecOutput>;
    async fn exec(&self, req: Request<ExecRequest>) -> Result<Response<Self::ExecStream>, Status> {
        let mut req = req.into_inner();
        let e = self.lookup(&req.environment_id)?;
        let st = e.state.clone().lock_owned().await;
        if let Some(mut remote) = st.remote.clone() {
            req.environment_id = remote.env_id.clone();
            let (tx, rx) = mpsc::channel(64);
            tokio::spawn(async move {
                let _st = st; // held until the step ends
                let failed = |msg: String| ExecOutput {
                    output: Some(exec_output::Output::ExecFailed(pb::ExecFailed {
                        error_message: msg,
                    })),
                };
                let relay = async {
                    let mut stream = match remote.client.exec(req).await {
                        Ok(r) => r.into_inner(),
                        Err(err) => return Some(failed(format!("peer {}: {err}", remote.peer))),
                    };
                    loop {
                        match stream.next().await {
                            Some(Ok(msg)) => {
                                if tx.send(Ok(msg)).await.is_err() {
                                    return None;
                                }
                            }
                            Some(Err(err)) => {
                                return Some(failed(format!("peer {}: {err}", remote.peer)));
                            }
                            None => return None,
                        }
                    }
                };
                let last = tokio::select! {
                    last = relay => last,
                    _ = tx.closed() => None,
                };
                if let Some(msg) = last {
                    let _ = tx.send(Ok(msg)).await;
                }
            });
            return Ok(Response::new(ReceiverStream::new(rx)));
        }
        let (Some(machine), Some(img)) = (st.machine.as_ref(), st.image.as_ref()) else {
            if st.exited_console.is_some() {
                return Err(Status::internal(Server::vm_gone(&st, "microVM exited")));
            }
            return Err(Status::failed_precondition(format!(
                "environment {:?} is not started",
                e.id
            )));
        };
        // The runner does not merge the image's ENV into steps, so a golang
        // image would lose /usr/local/go/bin. Layer it under the step's own.
        req.env = merge_image_env(&img.env, std::mem::take(&mut req.env));
        if let Some(url) = e.cache_url(self.0.cache.as_ref()) {
            req.env.entry("EMBER_CACHE_URL".into()).or_insert(url);
        }
        if e.rootless {
            // In rootless mode, the guest agent owns the resolved non-root user
            // and never allows escalating back to root.
            if matches!(req.user.as_deref(), None | Some("" | "root" | "0")) {
                req.user = None;
            }
        } else if req.user.is_none() && !img.user.is_empty() {
            req.user = Some(img.user.clone());
        }
        let mut agent = machine
            .agent
            .clone()
            .ok_or_else(|| Status::failed_precondition("agent not connected"))?;
        let (tx, rx) = mpsc::channel(64);
        tokio::spawn(async move {
            let st = st; // held until the step ends
            let failed = |msg: String| ExecOutput {
                output: Some(exec_output::Output::ExecFailed(pb::ExecFailed {
                    error_message: msg,
                })),
            };
            let relay = async {
                let mut stream = match agent.exec(req).await {
                    Ok(r) => r.into_inner(),
                    Err(err) => return Some(failed(Server::vm_gone(&st, err))),
                };
                loop {
                    match stream.next().await {
                        Some(Ok(msg)) => {
                            if tx.send(Ok(msg)).await.is_err() {
                                return None;
                            }
                        }
                        Some(Err(err)) => return Some(failed(Server::vm_gone(&st, err))),
                        None => return None,
                    }
                }
            };
            // Dropping the relay cancels the agent call, which kills the step.
            let last = tokio::select! {
                last = relay => last,
                _ = tx.closed() => None,
            };
            if let Some(msg) = last {
                let _ = tx.send(Ok(msg)).await;
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn copy_in(
        &self,
        req: Request<Streaming<CopyInChunk>>,
    ) -> Result<Response<CopyInResponse>, Status> {
        let mut incoming = req.into_inner();
        let mut first = incoming
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("copyin: no chunks"))?;
        let (Some(id), Some(_)) = (first.environment_id.clone(), first.dest_path.as_ref()) else {
            return Err(Status::invalid_argument(
                "copyin: first chunk must set environment_id and dest_path",
            ));
        };
        let e = self.lookup(&id)?;
        let st = e.state.lock().await;
        let (mut client, peer_label) = if let Some(remote) = st.remote.clone() {
            first.environment_id = Some(remote.env_id);
            (remote.client, Some(remote.peer))
        } else {
            let Some(machine) = st.machine.as_ref() else {
                if st.exited_console.is_some() {
                    return Err(Status::internal(format!(
                        "copyin: {}",
                        Server::vm_gone(&st, "microVM exited")
                    )));
                }
                return Err(Status::failed_precondition(format!(
                    "environment {id:?} is not started"
                )));
            };
            let agent = machine
                .agent
                .clone()
                .ok_or_else(|| Status::failed_precondition("agent not connected"))?;
            (agent, None)
        };
        let (tx, rx) = mpsc::channel::<CopyInChunk>(16);
        let (err_tx, mut err_rx) = mpsc::channel::<Status>(1);
        tokio::spawn(async move {
            if tx.send(first).await.is_err() {
                return;
            }
            loop {
                match incoming.message().await {
                    Ok(Some(c)) if c.environment_id.is_some() || c.dest_path.is_some() => {
                        let _ = err_tx
                            .send(Status::invalid_argument(
                                "copyin: environment_id or dest_path on a later chunk",
                            ))
                            .await;
                        return;
                    }
                    Ok(Some(c)) => {
                        if tx.send(c).await.is_err() {
                            return;
                        }
                    }
                    Ok(None) => return,
                    Err(s) => {
                        let _ = err_tx.send(s).await;
                        return;
                    }
                }
            }
        });
        let res = client.copy_in(ReceiverStream::new(rx)).await;
        if let Ok(s) = err_rx.try_recv() {
            return Err(s);
        }
        match res {
            Ok(_) => Ok(Response::new(CopyInResponse {})),
            Err(s) if s.code() == Code::InvalidArgument => Err(s),
            Err(s) => match peer_label {
                Some(peer) => Err(Status::internal(format!("copyin (peer {peer}): {s}"))),
                None => Err(Status::internal(format!(
                    "copyin: {}",
                    Server::vm_gone(&st, s)
                ))),
            },
        }
    }

    type CopyOutStream = Stream<CopyOutChunk>;
    async fn copy_out(
        &self,
        req: Request<CopyOutRequest>,
    ) -> Result<Response<Self::CopyOutStream>, Status> {
        let mut req = req.into_inner();
        let e = self.lookup(&req.environment_id)?;
        let st = e.state.clone().lock_owned().await;
        let (mut client, peer_label) = if let Some(remote) = st.remote.clone() {
            req.environment_id = remote.env_id;
            (remote.client, Some(remote.peer))
        } else {
            let Some(machine) = st.machine.as_ref() else {
                if st.exited_console.is_some() {
                    return Err(Status::internal(format!(
                        "copyout: {}",
                        Server::vm_gone(&st, "microVM exited")
                    )));
                }
                return Err(Status::failed_precondition(format!(
                    "environment {:?} is not started",
                    e.id
                )));
            };
            let agent = machine
                .agent
                .clone()
                .ok_or_else(|| Status::failed_precondition("agent not connected"))?;
            (agent, None)
        };
        let mut stream = client
            .copy_out(req)
            .await
            .map_err(|s| copy_out_error(&st, peer_label.as_deref(), s))?
            .into_inner();
        let (tx, rx) = mpsc::channel(8);
        tokio::spawn(async move {
            let st = st;
            while let Some(item) = stream.next().await {
                let item = item.map_err(|s| copy_out_error(&st, peer_label.as_deref(), s));
                let stop = item.is_err();
                if tx.send(item).await.is_err() || stop {
                    return;
                }
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn remove(
        &self,
        req: Request<RemoveRequest>,
    ) -> Result<Response<RemoveResponse>, Status> {
        let e = self.lookup(&req.into_inner().environment_id)?;
        // destroy kills first, without the lock: an agent call stuck in a
        // hung guest holds the lock, and killing the VM is what frees it.
        self.destroy(&e).await;
        Ok(Response::new(RemoveResponse {}))
    }
}

/// Keeps NotFound (the runner reads it as "no such file"); anything else
/// becomes Internal with the VM's state.
fn copy_out_error(st: &State, peer: Option<&str>, s: Status) -> Status {
    if s.code() == Code::NotFound {
        return s;
    }
    match peer {
        Some(p) => Status::internal(format!("copyout (peer {p}): {s}")),
        None => Status::internal(format!("copyout: {}", Server::vm_gone(st, s))),
    }
}

pub(crate) fn bool_option(
    opts: &HashMap<String, String>,
    key: &str,
    default: bool,
) -> Result<bool, Status> {
    match opts.get(key).map(String::as_str).filter(|v| !v.is_empty()) {
        None => Ok(default),
        Some("true" | "1" | "yes") => Ok(true),
        Some("false" | "0" | "no") => Ok(false),
        Some(v) => Err(Status::invalid_argument(format!(
            "option {key}={v:?} must be true/false or 1/0"
        ))),
    }
}

pub(crate) fn int_option(
    opts: &HashMap<String, String>,
    key: &str,
    default: u32,
    lo: u32,
    hi: u32,
) -> Result<u32, Status> {
    match opts.get(key).filter(|v| !v.is_empty()) {
        None => Ok(default),
        Some(v) => v
            .parse()
            .ok()
            .filter(|n| (lo..=hi).contains(n))
            .ok_or_else(|| {
                Status::invalid_argument(format!(
                    "option {key}={v:?} must be an integer from {lo} to {hi}"
                ))
            }),
    }
}

pub(crate) fn image_env(env: &[String]) -> HashMap<String, String> {
    env.iter()
        .map(|kv| {
            kv.split_once('=')
                .map_or((kv.clone(), String::new()), |(k, v)| (k.into(), v.into()))
        })
        .collect()
}

/// Layers a step's variables over the image's ENV. PATH is joined: the
/// step's entries first, then any image entries it lacks.
pub fn merge_image_env(image: &[String], step: HashMap<String, String>) -> HashMap<String, String> {
    let mut out = image_env(image);
    let image_path = out.get("PATH").cloned().unwrap_or_default();
    let step_path = step.get("PATH").cloned().unwrap_or_default();
    out.extend(step);
    if !image_path.is_empty() && !step_path.is_empty() {
        let mut seen = std::collections::HashSet::new();
        let joined: Vec<&str> = step_path
            .split(':')
            .chain(image_path.split(':'))
            .filter(|p| !p.is_empty() && seen.insert(*p))
            .collect();
        out.insert("PATH".into(), joined.join(":"));
    }
    out
}

/// GOARCH-style names, as GitHub-style actions expect in RUNNER_ARCH.
pub(crate) fn runner_arch() -> &'static str {
    match std::env::consts::ARCH {
        "x86_64" => "X64",
        "aarch64" => "ARM64",
        a => a,
    }
}

fn short_digest(d: &str) -> String {
    match d.split_once(':') {
        Some((alg, h)) if h.len() > 12 => format!("{alg}:{}", &h[..12]),
        _ => d.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pb::backend_plugin_server::BackendPlugin;

    struct FakeHost;
    impl HostProbe for FakeHost {
        fn mem_available_mib(&self) -> Option<u32> {
            Some(1 << 20)
        }
        fn disk_free_gib(&self, _: &std::path::Path) -> Option<u64> {
            Some(1 << 20)
        }
    }

    fn server() -> (Server, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            state_dir: dir.path().into(),
            memory_budget_mib: 8192,
            ..Config::default()
        };
        (
            Server::with_host(cfg, b"agent", Box::new(FakeHost)).unwrap(),
            dir,
        )
    }

    #[tokio::test]
    async fn create_defaults_and_options() {
        let (s, _d) = server();
        let resp = s
            .create(Request::new(CreateRequest {
                label_arg: "docker.io/library/alpine:3.22".into(),
                backend_options: [
                    ("vcpus".into(), "4".into()),
                    ("memory_mib".into(), "4096".into()),
                ]
                .into(),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        let e = s.lookup(&resp.environment_id).unwrap();
        assert_eq!(
            (e.image_ref.as_str(), e.vcpus, e.memory_mib),
            ("docker.io/library/alpine:3.22", 4, 4096)
        );
        assert_eq!(
            (resp.act_path.as_str(), resp.os.as_str()),
            (ACT_PATH, "Linux")
        );

        let resp = s
            .create(Request::new(CreateRequest {
                image: "debian:trixie".into(),
                label_arg: "alpine".into(),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            s.lookup(&resp.environment_id).unwrap().image_ref,
            "debian:trixie",
            "workflow container wins"
        );
    }

    #[tokio::test]
    async fn create_rejects() {
        let (s, _d) = server();
        for req in [
            CreateRequest {
                services: vec![pb::ServiceContainer {
                    name: "db".into(),
                    ..Default::default()
                }],
                ..Default::default()
            },
            CreateRequest {
                backend_options: [("vcpus".into(), "lots".into())].into(),
                ..Default::default()
            },
            CreateRequest {
                backend_options: [("memory_mib".into(), "1".into())].into(),
                ..Default::default()
            },
        ] {
            assert_eq!(
                s.create(Request::new(req)).await.unwrap_err().code(),
                Code::InvalidArgument
            );
        }
    }

    #[tokio::test]
    async fn remove_unknown_and_before_start() {
        let (s, _d) = server();
        let err = s
            .remove(Request::new(RemoveRequest {
                environment_id: "nope".into(),
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);
        let id = s
            .create(Request::new(CreateRequest::default()))
            .await
            .unwrap()
            .into_inner()
            .environment_id;
        s.remove(Request::new(RemoveRequest { environment_id: id }))
            .await
            .unwrap();
        assert_eq!(s.0.slot_permits.available_permits(), s.0.cfg.slots);
        assert!(s.0.envs.lock().unwrap().is_empty());
    }

    #[test]
    fn image_env_merge() {
        let got = merge_image_env(
            &[
                "PATH=/usr/local/go/bin:/usr/bin:/bin".into(),
                "GOLANG_VERSION=1.26".into(),
                "LANG=C.UTF-8".into(),
            ],
            [
                ("PATH".into(), "/root/.local/bin:/usr/bin".into()),
                ("LANG".into(), "en_US.UTF-8".into()),
            ]
            .into(),
        );
        assert_eq!(
            got["PATH"],
            "/root/.local/bin:/usr/bin:/usr/local/go/bin:/bin"
        );
        assert_eq!(got["GOLANG_VERSION"], "1.26");
        assert_eq!(got["LANG"], "en_US.UTF-8");
        assert_eq!(
            merge_image_env(&["PATH=/opt/bin".into()], HashMap::new())["PATH"],
            "/opt/bin"
        );
    }

    struct LowDiskHost(u64);
    impl HostProbe for LowDiskHost {
        fn mem_available_mib(&self) -> Option<u32> {
            Some(1 << 20)
        }
        fn disk_free_gib(&self, _: &std::path::Path) -> Option<u64> {
            Some(self.0)
        }
    }

    #[derive(Clone, Default)]
    struct MockPeer {
        seen_opts: Arc<Mutex<Vec<HashMap<String, String>>>>,
        copied_in: Arc<Mutex<Vec<u8>>>,
        removed: Arc<Mutex<Vec<String>>>,
        fail_start: Option<String>,
    }

    #[tonic::async_trait]
    impl BackendPlugin for MockPeer {
        async fn capabilities(
            &self,
            _: Request<CapabilitiesRequest>,
        ) -> Result<Response<CapabilitiesResponse>, Status> {
            Ok(Response::new(CapabilitiesResponse {
                name: "mock-peer".into(),
            }))
        }

        async fn create(
            &self,
            req: Request<CreateRequest>,
        ) -> Result<Response<CreateResponse>, Status> {
            self.seen_opts
                .lock()
                .unwrap()
                .push(req.into_inner().backend_options);
            Ok(Response::new(CreateResponse {
                environment_id: "remote-123".into(),
                root_path: ROOT_PATH.into(),
                act_path: ACT_PATH.into(),
                tool_cache_path: TOOL_CACHE_PATH.into(),
                temp_path: TEMP_PATH.into(),
                os: "Linux".into(),
                arch: "X64".into(),
                ..Default::default()
            }))
        }

        type StartStream = Stream<StartOutput>;
        async fn start(
            &self,
            _: Request<StartRequest>,
        ) -> Result<Response<Self::StartStream>, Status> {
            let (tx, rx) = mpsc::channel(8);
            let fail = self.fail_start.clone();
            tokio::spawn(async move {
                if let Some(msg) = fail {
                    let _ = tx.send(Err(Status::resource_exhausted(msg))).await;
                    return;
                }
                let _ = tx.send(Ok(data_line("peer booted"))).await;
                let _ = tx
                    .send(Ok(StartOutput {
                        output: Some(start_output::Output::StartComplete(pb::StartComplete {
                            image_env: [("FROM_PEER".into(), "yes".into())].into(),
                        })),
                    }))
                    .await;
            });
            Ok(Response::new(ReceiverStream::new(rx)))
        }

        type ExecStream = Stream<ExecOutput>;
        async fn exec(
            &self,
            req: Request<ExecRequest>,
        ) -> Result<Response<Self::ExecStream>, Status> {
            let req = req.into_inner();
            assert_eq!(req.environment_id, "remote-123");
            let (tx, rx) = mpsc::channel(8);
            tokio::spawn(async move {
                let _ = tx
                    .send(Ok(ExecOutput {
                        output: Some(exec_output::Output::Data(pb::DataChunk {
                            stream: data_chunk::Stream::Stdout as i32,
                            data: req.command.join(" ").into_bytes(),
                        })),
                    }))
                    .await;
                let _ = tx
                    .send(Ok(ExecOutput {
                        output: Some(exec_output::Output::ExecComplete(pb::ExecComplete {
                            exit_code: 0,
                        })),
                    }))
                    .await;
            });
            Ok(Response::new(ReceiverStream::new(rx)))
        }

        async fn copy_in(
            &self,
            req: Request<Streaming<CopyInChunk>>,
        ) -> Result<Response<CopyInResponse>, Status> {
            let mut stream = req.into_inner();
            let mut got = Vec::new();
            let mut first = true;
            while let Some(chunk) = stream.message().await? {
                if first {
                    assert_eq!(chunk.environment_id.as_deref(), Some("remote-123"));
                    first = false;
                }
                got.extend_from_slice(&chunk.data);
            }
            *self.copied_in.lock().unwrap() = got;
            Ok(Response::new(CopyInResponse {}))
        }

        type CopyOutStream = Stream<CopyOutChunk>;
        async fn copy_out(
            &self,
            req: Request<CopyOutRequest>,
        ) -> Result<Response<Self::CopyOutStream>, Status> {
            let req = req.into_inner();
            assert_eq!(req.environment_id, "remote-123");
            if req.src_path == "/missing" {
                return Err(Status::not_found("missing"));
            }
            let (tx, rx) = mpsc::channel(4);
            tokio::spawn(async move {
                let _ = tx
                    .send(Ok(CopyOutChunk {
                        data: b"tar-bytes".to_vec(),
                    }))
                    .await;
            });
            Ok(Response::new(ReceiverStream::new(rx)))
        }

        async fn remove(
            &self,
            req: Request<RemoveRequest>,
        ) -> Result<Response<RemoveResponse>, Status> {
            self.removed
                .lock()
                .unwrap()
                .push(req.into_inner().environment_id);
            Ok(Response::new(RemoveResponse {}))
        }
    }

    async fn spawn_peer(
        peer: MockPeer,
        dir: &Path,
        name: &str,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let sock = dir.join(name);
        let lis = tokio::net::UnixListener::bind(&sock).unwrap();
        let svc = pb::backend_plugin_server::BackendPluginServer::new(peer);
        let handle = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(svc)
                .serve_with_incoming(tokio_stream::wrappers::UnixListenerStream::new(lis))
                .await;
        });
        (format!("unix://{}", sock.display()), handle)
    }

    #[tokio::test]
    async fn forward_full_lifecycle_on_low_disk() {
        let dir = tempfile::tempdir().unwrap();
        let peer = MockPeer::default();
        let (peer_url, peer_task) = spawn_peer(peer.clone(), dir.path(), "peer.sock").await;
        let bad_peer = format!("unix://{}", dir.path().join("offline.sock").display());
        let cfg = Config {
            state_dir: dir.path().into(),
            memory_budget_mib: 8192,
            min_free_gib: 20,
            peers: vec![bad_peer, peer_url],
            ..Config::default()
        };
        let srv = Server::with_host(cfg, b"agent", Box::new(LowDiskHost(5))).unwrap();

        // Serve `srv` over a real Unix socket so CopyIn streaming works via tonic client.
        let main_sock = dir.path().join("main.sock");
        let lis = tokio::net::UnixListener::bind(&main_sock).unwrap();
        let main_task = tokio::spawn({
            let srv = srv.clone();
            async move {
                let _ = tonic::transport::Server::builder()
                    .add_service(pb::backend_plugin_server::BackendPluginServer::new(srv))
                    .serve_with_incoming(tokio_stream::wrappers::UnixListenerStream::new(lis))
                    .await;
            }
        });

        let mut client = connect_peer(&main_sock).await.unwrap();
        let id = client
            .create(CreateRequest {
                image: "alpine:3.22".into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner()
            .environment_id;

        // Start forwards to second peer after first peer is offline.
        let mut start_stream = client
            .start(StartRequest {
                environment_id: id.clone(),
            })
            .await
            .unwrap()
            .into_inner();
        let mut got_env = HashMap::new();
        while let Some(item) = start_stream.next().await {
            if let Some(start_output::Output::StartComplete(done)) = item.unwrap().output {
                got_env = done.image_env;
            }
        }
        assert_eq!(got_env.get("FROM_PEER").map(String::as_str), Some("yes"));
        let opts = peer.seen_opts.lock().unwrap()[0].clone();
        assert_eq!(opts.get(OPT_FORWARDED).map(String::as_str), Some("1"));
        assert_eq!(opts.get(OPT_NO_WAIT).map(String::as_str), Some("1"));

        // CopyIn proxies bytes with rewritten remote environment_id.
        let chunks = vec![
            CopyInChunk {
                environment_id: Some(id.clone()),
                dest_path: Some("/root/work".into()),
                data: b"hello ".to_vec(),
            },
            CopyInChunk {
                data: b"world".to_vec(),
                ..Default::default()
            },
        ];
        client.copy_in(tokio_stream::iter(chunks)).await.unwrap();
        assert_eq!(*peer.copied_in.lock().unwrap(), b"hello world");

        // Exec proxies command and output.
        let mut exec_stream = client
            .exec(ExecRequest {
                environment_id: id.clone(),
                command: vec!["echo".into(), "ok".into()],
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        let mut out = Vec::new();
        let mut exit_code = -1;
        while let Some(item) = exec_stream.next().await {
            match item.unwrap().output {
                Some(exec_output::Output::Data(d)) => out.extend_from_slice(&d.data),
                Some(exec_output::Output::ExecComplete(c)) => exit_code = c.exit_code,
                _ => {}
            }
        }
        assert_eq!(out, b"echo ok");
        assert_eq!(exit_code, 0);

        // CopyOut proxies bytes and preserves NotFound.
        let mut co = client
            .copy_out(CopyOutRequest {
                environment_id: id.clone(),
                src_path: "/out".into(),
            })
            .await
            .unwrap()
            .into_inner();
        let mut co_bytes = Vec::new();
        while let Some(c) = co.next().await {
            co_bytes.extend_from_slice(&c.unwrap().data);
        }
        assert_eq!(co_bytes, b"tar-bytes");
        let missing = client
            .copy_out(CopyOutRequest {
                environment_id: id.clone(),
                src_path: "/missing".into(),
            })
            .await
            .unwrap_err();
        assert_eq!(missing.code(), Code::NotFound);

        // Remove tears down the remote environment.
        client
            .remove(RemoveRequest {
                environment_id: id.clone(),
            })
            .await
            .unwrap();
        assert_eq!(
            *peer.removed.lock().unwrap(),
            vec!["remote-123".to_string()]
        );

        main_task.abort();
        peer_task.abort();
    }

    #[tokio::test]
    async fn forward_prevents_loops_and_reports_peer_failures() {
        let dir = tempfile::tempdir().unwrap();
        let peer = MockPeer {
            fail_start: Some("peer busy".into()),
            ..Default::default()
        };
        let (peer_url, peer_task) = spawn_peer(peer.clone(), dir.path(), "busy.sock").await;
        let cfg = Config {
            state_dir: dir.path().into(),
            memory_budget_mib: 8192,
            min_free_gib: 20,
            peers: vec![peer_url],
            ..Config::default()
        };
        let srv = Server::with_host(cfg, b"agent", Box::new(LowDiskHost(5))).unwrap();

        // Already-forwarded request must NOT forward again.
        let id = srv
            .create(Request::new(CreateRequest {
                backend_options: [(OPT_FORWARDED.into(), "1".into())].into(),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner()
            .environment_id;
        let mut st = srv
            .start(Request::new(StartRequest { environment_id: id }))
            .await
            .unwrap()
            .into_inner();
        let err = st.next().await.unwrap().unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted);
        assert!(peer.seen_opts.lock().unwrap().is_empty());

        // Normal request tries peer, cleans up failed remote env, and reports both errors.
        let id2 = srv
            .create(Request::new(CreateRequest::default()))
            .await
            .unwrap()
            .into_inner()
            .environment_id;
        let mut st2 = srv
            .start(Request::new(StartRequest {
                environment_id: id2,
            }))
            .await
            .unwrap()
            .into_inner();
        let mut last_err = None;
        while let Some(item) = st2.next().await {
            if let Err(s) = item {
                last_err = Some(s);
            }
        }
        let err = last_err.unwrap();
        assert_eq!(err.code(), Code::ResourceExhausted);
        assert!(err.message().contains("peer busy"));
        assert_eq!(
            *peer.removed.lock().unwrap(),
            vec!["remote-123".to_string()]
        );

        peer_task.abort();
    }

    #[tokio::test]
    async fn no_wait_fails_fast_when_slots_busy() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            state_dir: dir.path().into(),
            slots: 1,
            memory_budget_mib: 8192,
            ..Config::default()
        };
        let srv = Server::with_host(cfg, b"agent", Box::new(FakeHost)).unwrap();
        let _held = srv.0.slot_permits.clone().try_acquire_owned().unwrap();
        let id = srv
            .create(Request::new(CreateRequest {
                backend_options: [(OPT_NO_WAIT.into(), "1".into())].into(),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner()
            .environment_id;
        let mut st = srv
            .start(Request::new(StartRequest { environment_id: id }))
            .await
            .unwrap()
            .into_inner();
        let err = st.next().await.unwrap().unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted);
        assert!(err.message().contains("slots busy"));
    }

    #[tokio::test]
    async fn create_validates_cache_init_and_rootless_options() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            state_dir: dir.path().into(),
            memory_budget_mib: 8192,
            cache: crate::config::CacheConfig {
                dir: Some(dir.path().join("cache")),
                mode: "ro".into(),
                ..Default::default()
            },
            ..Config::default()
        };
        let s = Server::with_host(cfg, b"agent", Box::new(FakeHost)).unwrap();

        // Read-only server rejects escalation to rw.
        let err = s
            .create(Request::new(CreateRequest {
                backend_options: [("cache_mode".into(), "rw".into())].into(),
                ..Default::default()
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);

        // Invalid scope, init_mode, rootless_user rejected.
        for (k, v) in [
            ("cache_scope", "../escape"),
            ("init_mode", "relative/init"),
            ("rootless_user", "root"),
            ("rootless_user", "0"),
            ("rootless", "maybe"),
        ] {
            let err = s
                .create(Request::new(CreateRequest {
                    backend_options: [(k.into(), v.into())].into(),
                    ..Default::default()
                }))
                .await
                .unwrap_err();
            assert_eq!(err.code(), Code::InvalidArgument, "{k}={v} should fail");
        }

        // Valid combination succeeds.
        let resp = s
            .create(Request::new(CreateRequest {
                backend_options: [
                    ("cache_mode".into(), "ro".into()),
                    ("cache_scope".into(), "repo-1".into()),
                    ("init_mode".into(), "full".into()),
                    ("rootless".into(), "true".into()),
                    ("rootless_user".into(), "postgres".into()),
                ]
                .into(),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        let e = s.lookup(&resp.environment_id).unwrap();
        assert_eq!(e.cache_mode, CacheMode::Ro);
        assert_eq!(e.cache_scope, "repo-1");
        assert_eq!(e.init_mode, "full");
        assert!(e.rootless);
        assert_eq!(e.rootless_user, "postgres");
    }

    #[tokio::test]
    async fn client_disconnect_removes_environment_unless_kept() {
        use hyper_util::rt::TokioIo;
        use pb::backend_plugin_client::BackendPluginClient;
        use pb::backend_plugin_server::BackendPluginServer;
        use tokio_stream::wrappers::UnixListenerStream;
        use tonic::transport::Endpoint;

        let (s, dir) = server();
        let sock = dir.path().join("ember.sock");
        let lis = tokio::net::UnixListener::bind(&sock).unwrap();
        let srv = tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(BackendPluginServer::new(s.clone()))
                .serve_with_incoming(
                    UnixListenerStream::new(lis).map(|c| c.map(crate::authority::wrap)),
                ),
        );

        let connect = |sock: PathBuf| async move {
            let ch = Endpoint::from_static("http://ember")
                .connect_with_connector(tower::service_fn(move |_| {
                    let sock = sock.clone();
                    async move {
                        tokio::net::UnixStream::connect(sock)
                            .await
                            .map(TokioIo::new)
                    }
                }))
                .await
                .unwrap();
            BackendPluginClient::new(ch)
        };

        // Default: dropping the client tears down the environment.
        let mut c1 = connect(sock.clone()).await;
        c1.create(CreateRequest::default()).await.unwrap();
        assert_eq!(s.env_count(), 1);
        drop(c1);
        let deadline = Instant::now() + Duration::from_secs(3);
        while s.env_count() > 0 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(s.env_count(), 0, "environment leaked after client drop");

        // keep_on_disconnect=true preserves the environment after client drop.
        let mut c2 = connect(sock.clone()).await;
        let id = c2
            .create(CreateRequest {
                backend_options: [("keep_on_disconnect".into(), "true".into())].into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner()
            .environment_id;
        drop(c2);
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(s.env_count(), 1);
        s.remove(Request::new(RemoveRequest { environment_id: id }))
            .await
            .unwrap();
        assert_eq!(s.env_count(), 0);
        srv.abort();
    }
}
