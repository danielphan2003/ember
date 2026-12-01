//! ember-agent runs inside each ember microVM as PID 1 (or as a background
//! daemon when full-init hands PID 1 off to `/sbin/init`).
//!
//! As PID 1 it mounts the pseudo-filesystems, configures the network from
//! the kernel command line, optionally prepares rootless or full-init guest
//! mode, then supervises `ember-agent serve`, which answers the host over
//! vsock. For tests it can serve on a unix socket:
//! `ember-agent serve --listen unix:/tmp/agent.sock`.

use std::sync::Arc;

use ember::{
    AGENT_PORT, CACHE_PORT, CONTROL_PORT,
    agent::{Agent, init},
    pb::backend_plugin_server::BackendPluginServer,
};
use tokio::{
    io::AsyncReadExt,
    net::TcpListener,
    sync::{Semaphore, oneshot},
};
use tokio_stream::wrappers::UnixListenerStream;
use tokio_vsock::{VMADDR_CID_ANY, VsockAddr, VsockListener, VsockStream};
use tonic::transport::Server;

/// Standard virtio-vsock host CID (`VMADDR_CID_HOST`).
const VMADDR_CID_HOST: u32 = 2;
/// Maximum concurrent guest-to-host cache proxy connections.
const MAX_CACHE_CONNS: usize = 64;

fn main() {
    if std::process::id() == 1 {
        let (_rt_cfg, init_bin) = init::init();
        init::supervise(init_bin);
    }
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().map(String::as_str) != Some("serve") {
        eprintln!("usage: ember-agent serve [--in-vm] [--listen unix:PATH]");
        std::process::exit(2);
    }
    let in_vm = args.iter().any(|a| a == "--in-vm");
    let listen = args
        .iter()
        .position(|a| a == "--listen")
        .and_then(|i| args.get(i + 1))
        .cloned();
    let rt_cfg = if in_vm {
        init::load_runtime_config()
    } else {
        init::RuntimeConfig::default()
    };

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("tokio runtime");
    let res = rt.block_on(serve(listen, rt_cfg.clone()));
    if let Err(e) = res {
        eprintln!("ember-agent: {e}");
        if in_vm && rt_cfg.handed_off_init {
            init::power_off();
        }
        std::process::exit(1);
    }
    if in_vm && rt_cfg.handed_off_init {
        init::power_off();
    }
}

async fn serve(
    listen: Option<String>,
    rt_cfg: init::RuntimeConfig,
) -> Result<(), Box<dyn std::error::Error>> {
    let svc = BackendPluginServer::new(Agent::with_rootless(rt_cfg.rootless))
        .max_decoding_message_size(16 << 20);
    let server = Server::builder().add_service(svc);
    match listen.as_deref().and_then(|l| l.strip_prefix("unix:")) {
        Some(path) => {
            let _ = std::fs::remove_file(path);
            let lis = tokio::net::UnixListener::bind(path)?;
            server
                .serve_with_incoming(UnixListenerStream::new(lis))
                .await?;
        }
        None => {
            // Bind the control channel before AGENT_PORT so the host never
            // races it after Capabilities succeeds.
            let ctrl_lis = VsockListener::bind(VsockAddr::new(VMADDR_CID_ANY, CONTROL_PORT))?;
            let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
            tokio::spawn(async move {
                let Ok((mut stream, _)) = ctrl_lis.accept().await else {
                    return;
                };
                let mut buf = [0u8; 64];
                loop {
                    match stream.read(&mut buf).await {
                        Ok(0) | Err(_) => {
                            eprintln!("ember-agent: host control channel closed; shutting down");
                            let _ = shutdown_tx.send(());
                            return;
                        }
                        Ok(_) => {}
                    }
                }
            });

            if let Some(port) = rt_cfg.cache_port {
                spawn_cache_bridge(port).await?;
            }

            let lis = VsockListener::bind(VsockAddr::new(VMADDR_CID_ANY, AGENT_PORT))?;
            eprintln!("ember-agent: ready on vsock port {AGENT_PORT}");
            server
                .serve_with_incoming_shutdown(lis.incoming(), async {
                    let _ = shutdown_rx.await;
                })
                .await?;
        }
    }
    Ok(())
}

/// Bridges guest `127.0.0.1:<port>` TCP connections to the host vsock cache
/// proxy (`CID=2`, port `CACHE_PORT`), keeping host networking closed.
async fn spawn_cache_bridge(port: u16) -> Result<(), Box<dyn std::error::Error>> {
    let lis = TcpListener::bind(("127.0.0.1", port)).await?;
    eprintln!("ember-agent: cache proxy listening on 127.0.0.1:{port} -> vsock:{CACHE_PORT}");
    let permits = Arc::new(Semaphore::new(MAX_CACHE_CONNS));
    tokio::spawn(async move {
        loop {
            let (mut tcp, _) = match lis.accept().await {
                Ok(c) => c,
                Err(e) => {
                    eprintln!("ember-agent: cache bridge accept: {e}");
                    break;
                }
            };
            let Ok(permit) = permits.clone().acquire_owned().await else {
                break;
            };
            tokio::spawn(async move {
                let _permit = permit;
                match VsockStream::connect(VsockAddr::new(VMADDR_CID_HOST, CACHE_PORT)).await {
                    Ok(mut vsock) => {
                        let _ = tokio::io::copy_bidirectional(&mut tcp, &mut vsock).await;
                    }
                    Err(e) => {
                        eprintln!("ember-agent: cache vsock connect: {e}");
                    }
                }
            });
        }
    });
    Ok(())
}
