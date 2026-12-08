//! Generic `plugin.v1alpha` BackendPlugin backed by a Docker-compatible CLI.
//!
//! Used as an `ember` peer on hosts without `/dev/kvm` (or via a brokered
//! remote Docker helper). Speaks the exact same Unix-socket gRPC protocol as
//! `ember serve`, so `ember`'s `peers:` forwarding works transparently.

use std::{
    collections::HashMap,
    process::Stdio,
    sync::{Arc, Mutex},
    time::Duration,
};

use serde::Deserialize;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, Command},
    sync::{OwnedSemaphorePermit, Semaphore, mpsc},
};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};
use tracing::{info, warn};

use crate::{
    pb::{
        self, CapabilitiesRequest, CapabilitiesResponse, CopyInChunk, CopyInResponse, CopyOutChunk,
        CopyOutRequest, CreateRequest, CreateResponse, ExecOutput, ExecRequest, RemoveRequest,
        RemoveResponse, StartOutput, StartRequest, data_chunk, exec_output, start_output,
    },
    server::{OPT_NO_WAIT, image_env, int_option, merge_image_env, runner_arch},
};

const ROOT_PATH: &str = "/ember";
const ACT_PATH: &str = "/ember/act";
const TOOL_CACHE_PATH: &str = "/ember/toolcache";
const TEMP_PATH: &str = "/ember/tmp";
const DEFAULT_LIFETIME: Duration = Duration::from_secs(6 * 3600);
const LEASE_READY_TIMEOUT: Duration = Duration::from_secs(90);
const DOCKER_RM_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Debug, Clone)]
pub struct ContainerPeerConfig {
    pub docker: String,
    pub lease_cmd: Option<String>,
    pub slots: usize,
    pub max_lifetime: Option<Duration>,
    pub vcpus: u32,
    pub memory_mib: u32,
    pub default_image: String,
}

#[derive(Clone)]
pub struct ContainerPeer(Arc<Inner>);

struct Inner {
    cfg: ContainerPeerConfig,
    slot_permits: Arc<Semaphore>,
    envs: Mutex<HashMap<String, Arc<Env>>>,
}

struct Env {
    id: String,
    image_ref: String,
    vcpus: u32,
    memory_mib: u32,
    no_wait: bool,
    requested_lifetime: Duration,
    state: Arc<tokio::sync::Mutex<State>>,
    lease_token: Mutex<Option<String>>,
    lifetime: Mutex<Option<tokio::task::AbortHandle>>,
}

#[derive(Default)]
struct State {
    removed: bool,
    started: bool,
    slot: Option<OwnedSemaphorePermit>,
    lease: Option<Child>,
    image_env: Vec<String>,
    image_user: String,
}

#[derive(Deserialize, Default)]
struct DockerImageConfig {
    #[serde(rename = "Env", default)]
    env: Option<Vec<String>>,
    #[serde(rename = "User", default)]
    user: Option<String>,
}

type Stream<T> = ReceiverStream<Result<T, Status>>;

fn data_line(line: &str) -> StartOutput {
    StartOutput {
        output: Some(start_output::Output::Data(pb::DataChunk {
            stream: data_chunk::Stream::Stdout as i32,
            data: format!("ember-peer: {line}\n").into_bytes(),
        })),
    }
}

impl ContainerPeer {
    pub fn new(cfg: ContainerPeerConfig) -> Self {
        Self(Arc::new(Inner {
            slot_permits: Arc::new(Semaphore::new(cfg.slots.max(1))),
            envs: Mutex::new(HashMap::new()),
            cfg,
        }))
    }

    fn snapshot(&self) -> Vec<Arc<Env>> {
        self.0.envs.lock().unwrap().values().cloned().collect()
    }

    pub async fn shutdown(&self) {
        for e in self.snapshot() {
            self.destroy(&e).await;
        }
    }

    fn lookup(&self, id: &str) -> Result<Arc<Env>, Status> {
        self.0
            .envs
            .lock()
            .unwrap()
            .get(id)
            .cloned()
            .ok_or_else(|| Status::not_found(format!("environment {id:?} not found")))
    }

    fn docker_cmd(&self, e: &Env) -> Command {
        let mut cmd = Command::new(&self.0.cfg.docker);
        cmd.env("EMBER_ENV_ID", &e.id);
        if let Some(tok) = e.lease_token.lock().unwrap().as_ref() {
            cmd.env("EMBER_LEASE_TOKEN", tok);
        }
        cmd
    }

    fn arm_lifetime(&self, e: &Arc<Env>, lifetime: Duration) {
        let mut slot = e.lifetime.lock().unwrap();
        if let Some(prev) = slot.take() {
            prev.abort();
        }
        let (peer, env) = (self.clone(), e.clone());
        let handle = tokio::spawn(async move {
            tokio::time::sleep(lifetime).await;
            warn!(env = %env.id, after = ?lifetime, "peer environment lifetime exceeded; removing");
            env.lifetime.lock().unwrap().take();
            peer.destroy(&env).await;
        });
        *slot = Some(handle.abort_handle());
    }

    async fn teardown(&self, e: &Env, st: &mut State) {
        if st.started {
            let mut rm = self.docker_cmd(e);
            rm.args(["rm", "-f", &e.id])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null());
            let _ = tokio::time::timeout(DOCKER_RM_TIMEOUT, rm.status()).await;
            st.started = false;
        }
        if let Some(mut lease) = st.lease.take() {
            let _ = lease.kill().await;
            let _ = lease.wait().await;
        }
        *e.lease_token.lock().unwrap() = None;
        st.slot = None;
    }

    async fn destroy(&self, e: &Arc<Env>) {
        // Send docker rm -f first without waiting on `state` in case Exec is stuck.
        let mut rm = self.docker_cmd(e);
        rm.args(["rm", "-f", &e.id])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        let _ = tokio::time::timeout(DOCKER_RM_TIMEOUT, rm.status()).await;

        let mut st = e.state.lock().await;
        st.removed = true;
        self.teardown(e, &mut st).await;
        if let Some(h) = e.lifetime.lock().unwrap().take() {
            h.abort();
        }
        if self.0.envs.lock().unwrap().remove(&e.id).is_some() {
            info!(env = %e.id, "removed");
        }
    }

    async fn acquire_lease(&self, e: &Arc<Env>, st: &mut State) -> Result<(), Status> {
        let Some(lease_cmd) = &self.0.cfg.lease_cmd else {
            return Ok(());
        };
        let mut cmd = Command::new(lease_cmd);
        cmd.env("EMBER_ENV_ID", &e.id);
        if e.no_wait {
            cmd.env("EMBER_NO_WAIT", "1");
        }
        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let mut child = cmd
            .spawn()
            .map_err(|err| Status::unavailable(format!("lease_cmd {lease_cmd}: {err}")))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| Status::internal("lease_cmd missing stdout"))?;
        let mut stderr = child
            .stderr
            .take()
            .ok_or_else(|| Status::internal("lease_cmd missing stderr"))?;

        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        let read_res = tokio::time::timeout(LEASE_READY_TIMEOUT, reader.read_line(&mut line)).await;
        match read_res {
            Ok(Ok(n)) if n > 0 && line.trim_start().starts_with("ready") => {
                for part in line.split_whitespace().skip(1) {
                    if let Some(tok) = part.strip_prefix("token=") {
                        *e.lease_token.lock().unwrap() = Some(tok.to_string());
                    } else if let Some(secs) = part
                        .strip_prefix("max_lifetime_secs=")
                        .and_then(|s| s.parse::<u64>().ok())
                    {
                        let cap = Duration::from_secs(secs.max(60));
                        let effective = e.requested_lifetime.min(cap);
                        let effective = self
                            .0
                            .cfg
                            .max_lifetime
                            .map_or(effective, |m| effective.min(m));
                        self.arm_lifetime(e, effective);
                    }
                }
                st.lease = Some(child);
                Ok(())
            }
            Ok(Ok(_)) => {
                let mut err_buf = String::new();
                let _ = tokio::time::timeout(
                    Duration::from_secs(2),
                    stderr.read_to_string(&mut err_buf),
                )
                .await;
                let _ = child.kill().await;
                let _ = child.wait().await;
                let detail = err_buf.trim();
                let msg = if detail.is_empty() {
                    "lease declined".to_string()
                } else {
                    detail.to_string()
                };
                Err(Status::resource_exhausted(msg))
            }
            Ok(Err(err)) => {
                let _ = child.kill().await;
                let _ = child.wait().await;
                Err(Status::unavailable(format!("lease_cmd read: {err}")))
            }
            Err(_) => {
                let _ = child.kill().await;
                let _ = child.wait().await;
                Err(Status::deadline_exceeded(
                    "lease_cmd timed out waiting for ready",
                ))
            }
        }
    }

    async fn inspect_image(&self, e: &Env) -> Option<DockerImageConfig> {
        let out = self
            .docker_cmd(e)
            .args([
                "image",
                "inspect",
                "--format",
                "{{json .Config}}",
                &e.image_ref,
            ])
            .stdin(Stdio::null())
            .output()
            .await
            .ok()?;
        if !out.status.success() {
            return None;
        }
        serde_json::from_slice(&out.stdout).ok()
    }

    async fn start_inner(
        &self,
        e: Arc<Env>,
        st: &mut State,
        tx: &mpsc::Sender<Result<StartOutput, Status>>,
    ) -> Result<(), Status> {
        let permit = if e.no_wait {
            self.0
                .slot_permits
                .clone()
                .try_acquire_owned()
                .map_err(|_| {
                    Status::resource_exhausted(format!("all {} slots busy", self.0.cfg.slots))
                })?
        } else {
            self.0
                .slot_permits
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| Status::unavailable("shutting down"))?
        };
        st.slot = Some(permit);

        self.acquire_lease(&e, st).await?;

        let img_cfg = match self.inspect_image(&e).await {
            Some(c) => c,
            None => {
                let _ = tx
                    .send(Ok(data_line(&format!("pulling {}", e.image_ref))))
                    .await;
                let pull = self
                    .docker_cmd(&e)
                    .args(["pull", &e.image_ref])
                    .stdin(Stdio::null())
                    .output()
                    .await
                    .map_err(|err| Status::internal(format!("docker pull: {err}")))?;
                if !pull.status.success() {
                    let stderr = String::from_utf8_lossy(&pull.stderr);
                    return Err(Status::failed_precondition(format!(
                        "image {}: {}",
                        e.image_ref,
                        stderr.trim()
                    )));
                }
                self.inspect_image(&e).await.unwrap_or_default()
            }
        };

        st.image_env = img_cfg.env.unwrap_or_default();
        st.image_user = img_cfg.user.unwrap_or_default();

        let mem = format!("{}m", e.memory_mib);
        let cpus = e.vcpus.to_string();
        let label = format!("ember.peer={}", e.id);
        let run = self
            .docker_cmd(&e)
            .args([
                "run",
                "-d",
                "--rm",
                "--name",
                &e.id,
                "--label",
                &label,
                "--cap-drop=ALL",
                "--cap-add=CHOWN",
                "--cap-add=DAC_OVERRIDE",
                "--cap-add=FOWNER",
                "--cap-add=SETGID",
                "--cap-add=SETUID",
                "--security-opt=no-new-privileges:true",
                "--pids-limit=2048",
                "--cpus",
                &cpus,
                "--memory",
                &mem,
                "--memory-swap",
                &mem,
                "--entrypoint",
                "/bin/sh",
                &e.image_ref,
                "-c",
                "mkdir -p /ember/act /ember/toolcache /ember/tmp /root/work && trap 'exit 0' TERM INT && while :; do sleep 3600 & wait $!; done",
            ])
            .stdin(Stdio::null())
            .output()
            .await
            .map_err(|err| Status::internal(format!("docker run: {err}")))?;
        if !run.status.success() {
            let stderr = String::from_utf8_lossy(&run.stderr);
            return Err(Status::internal(format!(
                "docker run failed: {}",
                stderr.trim()
            )));
        }
        st.started = true;
        let _ = tx
            .send(Ok(data_line(&format!(
                "container {} ready ({}, {} vCPU, {} MiB)",
                e.id, e.image_ref, e.vcpus, e.memory_mib
            ))))
            .await;
        info!(env = %e.id, image = %e.image_ref, "started");
        Ok(())
    }
}

#[tonic::async_trait]
impl pb::backend_plugin_server::BackendPlugin for ContainerPeer {
    async fn capabilities(
        &self,
        _: Request<CapabilitiesRequest>,
    ) -> Result<Response<CapabilitiesResponse>, Status> {
        Ok(Response::new(CapabilitiesResponse {
            name: "ember-container-peer".into(),
        }))
    }

    async fn create(
        &self,
        req: Request<CreateRequest>,
    ) -> Result<Response<CreateResponse>, Status> {
        let req = req.into_inner();
        if !req.services.is_empty() {
            return Err(Status::invalid_argument(
                "ember container-peer does not support service containers",
            ));
        }
        let cfg = &self.0.cfg;
        let opts = &req.backend_options;
        if crate::server::bool_option(opts, "docker", false)? {
            return Err(Status::failed_precondition(
                "ember container-peer does not support docker-in-container",
            ));
        }
        let id = format!("ember-ctr-{}", hex::encode(rand::random::<[u8; 6]>()));
        let image_ref = [&req.image, &req.label_arg, &cfg.default_image]
            .into_iter()
            .find(|s| !s.is_empty())
            .cloned()
            .unwrap_or_default();
        let vcpus = int_option(opts, "vcpus", cfg.vcpus, 1, 32)?;
        let memory_mib = int_option(opts, "memory_mib", cfg.memory_mib, 128, 1 << 20)?;
        let no_wait = opts.get(OPT_NO_WAIT).map(String::as_str) == Some("1");
        let requested_lifetime = req
            .environment_timeout
            .and_then(|d| Duration::try_from(d).ok())
            .filter(|d| !d.is_zero())
            .unwrap_or(DEFAULT_LIFETIME);
        let effective_lifetime = cfg
            .max_lifetime
            .map_or(requested_lifetime, |m| requested_lifetime.min(m));

        let e = Arc::new(Env {
            id: id.clone(),
            image_ref,
            vcpus,
            memory_mib,
            no_wait,
            requested_lifetime,
            state: Arc::new(tokio::sync::Mutex::new(State::default())),
            lease_token: Mutex::new(None),
            lifetime: Mutex::new(None),
        });
        self.arm_lifetime(&e, effective_lifetime);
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
        let peer = self.clone();
        tokio::spawn(async move {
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
            if st.started {
                let _ = tx
                    .send(Err(Status::failed_precondition(
                        "environment already started",
                    )))
                    .await;
                return;
            }
            let res = tokio::select! {
                r = peer.start_inner(e.clone(), &mut st, &tx) => r,
                _ = tx.closed() => Err(Status::cancelled("start cancelled")),
            };
            match res {
                Ok(()) => {
                    let done = StartOutput {
                        output: Some(start_output::Output::StartComplete(pb::StartComplete {
                            image_env: image_env(&st.image_env),
                        })),
                    };
                    let _ = tx.send(Ok(done)).await;
                }
                Err(status) => {
                    peer.teardown(&e, &mut st).await;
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
        if !st.started {
            return Err(Status::failed_precondition(format!(
                "environment {:?} is not started",
                e.id
            )));
        }
        req.env = merge_image_env(&st.image_env, std::mem::take(&mut req.env));
        if req.user.is_none() && !st.image_user.is_empty() {
            req.user = Some(st.image_user.clone());
        }
        let mut cmd = self.docker_cmd(&e);
        cmd.arg("exec");
        if let Some(u) = &req.user
            && !u.is_empty()
        {
            cmd.args(["-u", u]);
        }
        if !req.workdir.is_empty() {
            cmd.args(["-w", &req.workdir]);
        }
        for (k, v) in &req.env {
            cmd.args(["-e", &format!("{k}={v}")]);
        }
        cmd.arg(&e.id);
        cmd.args(&req.command);
        cmd.stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        let mut child = cmd
            .spawn()
            .map_err(|err| Status::internal(format!("docker exec spawn: {err}")))?;
        let mut stdout = child
            .stdout
            .take()
            .ok_or_else(|| Status::internal("docker exec missing stdout"))?;
        let mut stderr = child
            .stderr
            .take()
            .ok_or_else(|| Status::internal("docker exec missing stderr"))?;

        let (tx, rx) = mpsc::channel(64);
        tokio::spawn(async move {
            let _st = st;
            let tx_out = tx.clone();
            let out_task = tokio::spawn(async move {
                let mut buf = [0u8; 32 * 1024];
                while let Ok(n) = stdout.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                    let chunk = ExecOutput {
                        output: Some(exec_output::Output::Data(pb::DataChunk {
                            stream: data_chunk::Stream::Stdout as i32,
                            data: buf[..n].to_vec(),
                        })),
                    };
                    if tx_out.send(Ok(chunk)).await.is_err() {
                        break;
                    }
                }
            });
            let tx_err = tx.clone();
            let err_task = tokio::spawn(async move {
                let mut buf = [0u8; 32 * 1024];
                while let Ok(n) = stderr.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                    let chunk = ExecOutput {
                        output: Some(exec_output::Output::Data(pb::DataChunk {
                            stream: data_chunk::Stream::Stderr as i32,
                            data: buf[..n].to_vec(),
                        })),
                    };
                    if tx_err.send(Ok(chunk)).await.is_err() {
                        break;
                    }
                }
            });

            let wait = async {
                let status = child.wait().await;
                let _ = out_task.await;
                let _ = err_task.await;
                match status {
                    Ok(s) => ExecOutput {
                        output: Some(exec_output::Output::ExecComplete(pb::ExecComplete {
                            exit_code: s.code().unwrap_or(1),
                        })),
                    },
                    Err(err) => ExecOutput {
                        output: Some(exec_output::Output::ExecFailed(pb::ExecFailed {
                            error_message: format!("docker exec wait: {err}"),
                        })),
                    },
                }
            };
            tokio::select! {
                last = wait => {
                    let _ = tx.send(Ok(last)).await;
                }
                _ = tx.closed() => {
                    let _ = child.kill().await;
                    let _ = child.wait().await;
                }
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn copy_in(
        &self,
        req: Request<Streaming<CopyInChunk>>,
    ) -> Result<Response<CopyInResponse>, Status> {
        let mut incoming = req.into_inner();
        let first = incoming
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("copyin: no chunks"))?;
        let (Some(id), Some(dest)) = (first.environment_id.clone(), first.dest_path.clone()) else {
            return Err(Status::invalid_argument(
                "copyin: first chunk must set environment_id and dest_path",
            ));
        };
        let e = self.lookup(&id)?;
        let st = e.state.lock().await;
        if !st.started {
            return Err(Status::failed_precondition(format!(
                "environment {id:?} is not started"
            )));
        }

        // Ensure destination directory exists inside the container.
        let mk = self
            .docker_cmd(&e)
            .args(["exec", &e.id, "mkdir", "-p", "--", &dest])
            .stdin(Stdio::null())
            .output()
            .await
            .map_err(|err| Status::internal(format!("copyin mkdir: {err}")))?;
        if !mk.status.success() {
            return Err(Status::internal(format!(
                "copyin mkdir failed: {}",
                String::from_utf8_lossy(&mk.stderr).trim()
            )));
        }

        let target = format!("{}:{dest}", e.id);
        let mut child = self
            .docker_cmd(&e)
            .args(["cp", "-", &target])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map_err(|err| Status::internal(format!("copyin spawn: {err}")))?;
        let mut stdin = child
            .stdin
            .take()
            .ok_or_else(|| Status::internal("copyin missing stdin"))?;

        let mut write_err: Option<Status> = None;
        if !first.data.is_empty()
            && let Err(err) = stdin.write_all(&first.data).await
        {
            write_err = Some(Status::internal(format!("copyin write: {err}")));
        }
        if write_err.is_none() {
            loop {
                match incoming.message().await {
                    Ok(Some(c)) if c.environment_id.is_some() || c.dest_path.is_some() => {
                        write_err = Some(Status::invalid_argument(
                            "copyin: environment_id or dest_path on a later chunk",
                        ));
                        break;
                    }
                    Ok(Some(c)) => {
                        if !c.data.is_empty()
                            && let Err(err) = stdin.write_all(&c.data).await
                        {
                            write_err = Some(Status::internal(format!("copyin write: {err}")));
                            break;
                        }
                    }
                    Ok(None) => break,
                    Err(s) => {
                        write_err = Some(s);
                        break;
                    }
                }
            }
        }
        drop(stdin);
        let out = child
            .wait_with_output()
            .await
            .map_err(|err| Status::internal(format!("copyin wait: {err}")))?;
        if let Some(s) = write_err {
            return Err(s);
        }
        if !out.status.success() {
            return Err(Status::internal(format!(
                "copyin failed: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            )));
        }
        Ok(Response::new(CopyInResponse {}))
    }

    type CopyOutStream = Stream<CopyOutChunk>;
    async fn copy_out(
        &self,
        req: Request<CopyOutRequest>,
    ) -> Result<Response<Self::CopyOutStream>, Status> {
        let req = req.into_inner();
        let e = self.lookup(&req.environment_id)?;
        let st = e.state.clone().lock_owned().await;
        if !st.started {
            return Err(Status::failed_precondition(format!(
                "environment {:?} is not started",
                e.id
            )));
        }
        let source = format!("{}:{}", e.id, req.src_path);
        let mut child = self
            .docker_cmd(&e)
            .args(["cp", &source, "-"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map_err(|err| Status::internal(format!("copyout spawn: {err}")))?;
        let mut stdout = child
            .stdout
            .take()
            .ok_or_else(|| Status::internal("copyout missing stdout"))?;
        let mut stderr = child
            .stderr
            .take()
            .ok_or_else(|| Status::internal("copyout missing stderr"))?;

        let (tx, rx) = mpsc::channel(8);
        tokio::spawn(async move {
            let _st = st;
            let mut buf = [0u8; 32 * 1024];
            let mut sent_any = false;
            loop {
                match stdout.read(&mut buf).await {
                    Ok(0) => break,
                    Ok(n) => {
                        sent_any = true;
                        if tx
                            .send(Ok(CopyOutChunk {
                                data: buf[..n].to_vec(),
                            }))
                            .await
                            .is_err()
                        {
                            let _ = child.kill().await;
                            let _ = child.wait().await;
                            return;
                        }
                    }
                    Err(err) => {
                        let _ = tx
                            .send(Err(Status::internal(format!("copyout read: {err}"))))
                            .await;
                        let _ = child.kill().await;
                        let _ = child.wait().await;
                        return;
                    }
                }
            }
            let mut err_text = String::new();
            let _ = stderr.read_to_string(&mut err_text).await;
            match child.wait().await {
                Ok(s) if s.success() => {}
                Ok(_) => {
                    let lower = err_text.to_ascii_lowercase();
                    let status = if !sent_any
                        && (lower.contains("could not find")
                            || lower.contains("no such")
                            || lower.contains("not found"))
                    {
                        Status::not_found(err_text.trim())
                    } else {
                        Status::internal(format!("copyout: {}", err_text.trim()))
                    };
                    let _ = tx.send(Err(status)).await;
                }
                Err(err) => {
                    let _ = tx
                        .send(Err(Status::internal(format!("copyout wait: {err}"))))
                        .await;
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
        self.destroy(&e).await;
        Ok(Response::new(RemoveResponse {}))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pb::backend_plugin_server::BackendPlugin;
    use std::os::unix::fs::PermissionsExt;
    use tokio_stream::StreamExt;
    use tonic::Code;

    fn write_exec(dir: &std::path::Path, name: &str, body: &str) -> String {
        let p = dir.join(name);
        std::fs::write(&p, body).unwrap();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
        p.to_string_lossy().into_owned()
    }

    #[tokio::test]
    async fn full_lifecycle_with_fake_docker_and_lease() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("docker.log");
        let docker = write_exec(
            dir.path(),
            "fake-docker",
            &format!(
                r#"#!/bin/sh
set -eu
printf '%s | %s\n' "${{EMBER_LEASE_TOKEN:-}}" "$*" >> "{log}"
case "$1" in
  image)
    printf '{{"Env":["FOO=bar","PATH=/usr/bin"],"User":""}}\n'
    ;;
  run)
    printf 'cid-1\n'
    ;;
  exec)
    shift
    while [ $# -gt 0 ]; do
      case "$1" in
        -u|-w|-e) shift 2 ;;
        *) break ;;
      esac
    done
    shift # container id
    if [ "$1" = "mkdir" ]; then exit 0; fi
    printf 'ran:%s\n' "$*"
    ;;
  cp)
    if [ "$2" = "-" ]; then
      cat > "{cpin}"
    else
      case "$2" in
        *:/missing) echo "Could not find the file /missing" >&2; exit 1 ;;
        *) printf 'copied-out' ;;
      esac
    fi
    ;;
  rm)
    exit 0
    ;;
esac
"#,
                log = log.display(),
                cpin = dir.path().join("cpin.tar").display(),
            ),
        );
        let lease = write_exec(
            dir.path(),
            "fake-lease",
            r#"#!/bin/sh
printf 'ready token=tok-42 max_lifetime_secs=600\n'
exec sleep 60
"#,
        );

        let peer = ContainerPeer::new(ContainerPeerConfig {
            docker,
            lease_cmd: Some(lease),
            slots: 1,
            max_lifetime: Some(Duration::from_secs(1800)),
            vcpus: 2,
            memory_mib: 2048,
            default_image: "alpine:3.22".into(),
        });

        let id = peer
            .create(Request::new(CreateRequest {
                image: "alpine:3.22".into(),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner()
            .environment_id;

        let mut start = peer
            .start(Request::new(StartRequest {
                environment_id: id.clone(),
            }))
            .await
            .unwrap()
            .into_inner();
        let mut got_env = HashMap::new();
        while let Some(item) = start.next().await {
            if let Some(start_output::Output::StartComplete(done)) = item.unwrap().output {
                got_env = done.image_env;
            }
        }
        assert_eq!(got_env.get("FOO").map(String::as_str), Some("bar"));

        // Second no_wait request must fail fast while slot is held.
        let id2 = peer
            .create(Request::new(CreateRequest {
                backend_options: [(OPT_NO_WAIT.into(), "1".into())].into(),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner()
            .environment_id;
        let mut start2 = peer
            .start(Request::new(StartRequest {
                environment_id: id2,
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            start2.next().await.unwrap().unwrap_err().code(),
            Code::ResourceExhausted
        );

        // Exec runs through fake docker with lease token.
        let mut exec = peer
            .exec(Request::new(ExecRequest {
                environment_id: id.clone(),
                command: vec!["echo".into(), "hi".into()],
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        let mut out = Vec::new();
        let mut code = -1;
        while let Some(item) = exec.next().await {
            match item.unwrap().output {
                Some(exec_output::Output::Data(d)) => out.extend_from_slice(&d.data),
                Some(exec_output::Output::ExecComplete(c)) => code = c.exit_code,
                _ => {}
            }
        }
        assert_eq!(out, b"ran:echo hi\n");
        assert_eq!(code, 0);

        // CopyOut works and maps missing file to NotFound.
        let mut co = peer
            .copy_out(Request::new(CopyOutRequest {
                environment_id: id.clone(),
                src_path: "/out".into(),
            }))
            .await
            .unwrap()
            .into_inner();
        let mut co_bytes = Vec::new();
        while let Some(c) = co.next().await {
            co_bytes.extend_from_slice(&c.unwrap().data);
        }
        assert_eq!(co_bytes, b"copied-out");

        let mut co_miss = peer
            .copy_out(Request::new(CopyOutRequest {
                environment_id: id.clone(),
                src_path: "/missing".into(),
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            co_miss.next().await.unwrap().unwrap_err().code(),
            Code::NotFound
        );

        peer.remove(Request::new(RemoveRequest { environment_id: id }))
            .await
            .unwrap();
        let logged = std::fs::read_to_string(&log).unwrap();
        assert!(logged.contains("tok-42 | run -d --rm"));
        assert!(logged.contains("tok-42 | rm -f"));
    }

    #[tokio::test]
    async fn declined_lease_returns_resource_exhausted() {
        let dir = tempfile::tempdir().unwrap();
        let lease = write_exec(
            dir.path(),
            "busy-lease",
            "#!/bin/sh\necho 'builder busy' >&2\nexit 75\n",
        );
        let peer = ContainerPeer::new(ContainerPeerConfig {
            docker: "/bin/false".into(),
            lease_cmd: Some(lease),
            slots: 1,
            max_lifetime: None,
            vcpus: 2,
            memory_mib: 2048,
            default_image: "alpine:3.22".into(),
        });
        let id = peer
            .create(Request::new(CreateRequest::default()))
            .await
            .unwrap()
            .into_inner()
            .environment_id;
        let mut start = peer
            .start(Request::new(StartRequest { environment_id: id }))
            .await
            .unwrap()
            .into_inner();
        let err = start.next().await.unwrap().unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted);
        assert!(err.message().contains("builder busy"));
    }
}
