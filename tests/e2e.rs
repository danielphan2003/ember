//! Boots real microVMs. Runs only when EMBER_E2E_CONFIG names an ember
//! config whose host network is up (`ember host up`) and no `ember serve`
//! uses the same slots. `just e2e` builds and runs it natively (KVM).

use std::{
    collections::HashMap,
    io::Read,
    net::Ipv4Addr,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use ember::{
    AGENT,
    config::Config,
    pb::{
        CopyInChunk, CopyOutRequest, CreateRequest, ExecRequest, RemoveRequest, StartRequest,
        backend_plugin_client::BackendPluginClient, backend_plugin_server::BackendPluginServer,
        exec_output, start_output,
    },
    server::Server,
};
use hyper_util::rt::TokioIo;
use tokio_stream::{StreamExt, wrappers::UnixListenerStream};
use tonic::transport::{Channel, Endpoint};

const IMAGE: &str = "docker.io/library/alpine:3.22";

async fn connect_sock(sock: PathBuf) -> BackendPluginClient<Channel> {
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
}

async fn setup_with(
    dir: &Path,
    mutate: impl FnOnce(&mut Config),
) -> Option<(Server, PathBuf, BackendPluginClient<Channel>)> {
    let path = std::env::var("EMBER_E2E_CONFIG")
        .ok()
        .filter(|p| !p.is_empty())?;
    let mut cfg = Config::load(&path).unwrap();
    mutate(&mut cfg);
    cfg.validate().unwrap();
    assert!(cfg.slots >= 2, "e2e needs at least 2 slots");
    assert!(
        !AGENT.is_empty(),
        "build with `just e2e` so the agent is embedded"
    );
    let server = Server::new(cfg, AGENT).unwrap();
    let sock = dir.join("ember.sock");
    let lis = tokio::net::UnixListener::bind(&sock).unwrap();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(BackendPluginServer::new(server.clone()))
            .serve_with_incoming(
                UnixListenerStream::new(lis).map(|c| c.map(ember::authority::wrap)),
            ),
    );
    let client = connect_sock(sock.clone()).await;
    Some((server, sock, client))
}

async fn setup(dir: &Path) -> Option<BackendPluginClient<Channel>> {
    setup_with(dir, |_| {}).await.map(|(_, _, c)| c)
}

struct Vm {
    c: BackendPluginClient<Channel>,
    id: String,
    image_env: HashMap<String, String>,
}

impl Vm {
    async fn boot(c: &BackendPluginClient<Channel>) -> Vm {
        Self::boot_with(c, IMAGE, HashMap::new()).await
    }

    async fn boot_with(
        c: &BackendPluginClient<Channel>,
        image: &str,
        backend_options: HashMap<String, String>,
    ) -> Vm {
        let mut c = c.clone();
        let t0 = Instant::now();
        let id = c
            .create(CreateRequest {
                image: image.into(),
                backend_options,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner()
            .environment_id;
        let mut s = c
            .start(StartRequest {
                environment_id: id.clone(),
            })
            .await
            .unwrap()
            .into_inner();
        let mut image_env = HashMap::new();
        while let Some(msg) = s.next().await {
            match msg.unwrap().output.unwrap() {
                start_output::Output::Data(d) => eprint!("{}", String::from_utf8_lossy(&d.data)),
                start_output::Output::StartComplete(done) => {
                    image_env = done.image_env;
                    break;
                }
            }
        }
        eprintln!("{id} ready after {} ms", t0.elapsed().as_millis());
        Vm { c, id, image_env }
    }

    async fn sh(&mut self, script: &str) -> (String, i32) {
        self.sh_in(script, "/root").await
    }

    async fn sh_in(&mut self, script: &str, workdir: &str) -> (String, i32) {
        let req = ExecRequest {
            environment_id: self.id.clone(),
            command: vec!["sh".into(), "-c".into(), script.into()],
            workdir: workdir.into(),
            env: [(
                "PATH".to_string(),
                "/usr/sbin:/usr/bin:/sbin:/bin".to_string(),
            )]
            .into(),
            ..Default::default()
        };
        let mut s = self.c.exec(req).await.unwrap().into_inner();
        let mut out = String::new();
        while let Some(msg) = s.next().await {
            match msg.unwrap().output.unwrap() {
                exec_output::Output::Data(d) => out += &String::from_utf8_lossy(&d.data),
                exec_output::Output::ExecComplete(c) => return (out, c.exit_code),
                exec_output::Output::ExecFailed(f) => panic!("exec failed: {}", f.error_message),
            }
        }
        panic!("exec ended without completion")
    }

    async fn remove(mut self) {
        self.c
            .remove(RemoveRequest {
                environment_id: self.id.clone(),
            })
            .await
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn e2e_lifecycle() {
    let tmp = tempfile::tempdir().unwrap();
    let Some(c) = setup(tmp.path()).await else {
        return;
    };
    let mut vm = Vm::boot(&c).await;
    assert_eq!(vm.sh("echo hi; exit 4").await, ("hi\n".into(), 4));

    // CopyIn a script, run it, CopyOut what it wrote.
    let body = "#!/bin/sh\necho copied > /ember/act/out.txt\n";
    let mut b = tar::Builder::new(Vec::new());
    let mut h = tar::Header::new_gnu();
    h.set_size(body.len() as u64);
    h.set_mode(0o755);
    b.append_data(&mut h, "run.sh", body.as_bytes()).unwrap();
    let chunks = vec![
        CopyInChunk {
            environment_id: Some(vm.id.clone()),
            dest_path: Some("/ember/act".into()),
            data: vec![],
        },
        CopyInChunk {
            data: b.into_inner().unwrap(),
            ..Default::default()
        },
    ];
    vm.c.copy_in(tokio_stream::iter(chunks)).await.unwrap();
    assert_eq!(vm.sh("/ember/act/run.sh").await.1, 0);
    let mut s =
        vm.c.copy_out(CopyOutRequest {
            environment_id: vm.id.clone(),
            src_path: "/ember/act/out.txt".into(),
        })
        .await
        .unwrap()
        .into_inner();
    let mut data = vec![];
    while let Some(ch) = s.next().await {
        data.extend(ch.unwrap().data);
    }
    let mut ar = tar::Archive::new(&data[..]);
    let mut text = String::new();
    ar.entries()
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .read_to_string(&mut text)
        .unwrap();
    assert_eq!(text, "copied\n");

    // A background process does not hold the step.
    let t0 = Instant::now();
    assert_eq!(vm.sh("sleep 30 & echo bg").await, ("bg\n".into(), 0));
    assert!(t0.elapsed().as_secs() < 5);
    vm.remove().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn e2e_network_isolation() {
    let tmp = tempfile::tempdir().unwrap();
    let Some(c) = setup(tmp.path()).await else {
        return;
    };
    let (mut a, mut b) = (Vm::boot(&c).await, Vm::boot(&c).await);
    let ip = |out: (String, i32)| out.0.trim().to_string();
    let a_ip = ip(a
        .sh("ip -4 -o addr show eth0 | awk '{print $4}' | cut -d/ -f1")
        .await);
    let b_ip = ip(b
        .sh("ip -4 -o addr show eth0 | awk '{print $4}' | cut -d/ -f1")
        .await);
    let gw = ip(a.sh("ip route | awk '/default/ {print $3}'").await);

    // Positive controls: the probes below must be able to succeed at all.
    assert_eq!(
        a.sh("wget -q -T 10 -O /dev/null https://example.com && echo ok")
            .await
            .1,
        0,
        "internet unreachable"
    );
    assert_eq!(
        a.sh("nc -z -w 3 1.1.1.1 443").await.1,
        0,
        "nc cannot reach the internet, so the probes prove nothing"
    );
    assert_eq!(
        a.sh(&format!("nc -z -w 3 -s {a_ip} 1.1.1.1 443")).await.1,
        0,
        "nc -s with the guest's own address"
    );

    let mut blocked = vec![
        ("gateway (host)", gw),
        ("other VM", b_ip.clone()),
        ("cloud metadata", "169.254.169.254".into()),
        ("tailnet", "100.100.100.100".into()),
        ("private LAN", "192.168.1.1".into()),
    ];
    if let Some(lan) = host_lan_addr() {
        blocked.push(("host LAN address", lan.to_string()));
    }
    for (name, ip) in &blocked {
        let probe = format!("nc -z -w 2 {ip} 22 || nc -z -w 2 {ip} 80 || nc -z -w 2 {ip} 443");
        assert_ne!(
            a.sh(&probe).await.1,
            0,
            "{name} ({ip}) is reachable from a guest"
        );
    }
    // Spoofing another slot's address must not get packets out.
    let spoof = format!("ip addr add {b_ip}/32 dev eth0 && nc -z -w 3 -s {b_ip} 1.1.1.1 443");
    assert_ne!(
        a.sh(&spoof).await.1,
        0,
        "spoofed source address reached the internet"
    );
    // SMTP is dropped.
    assert_ne!(
        a.sh("nc -z -w 3 smtp.gmail.com 25 || nc -z -w 3 smtp.gmail.com 587 || nc -z -w 3 smtp.gmail.com 465 || nc -z -w 3 mail.smtp2go.com 2525").await.1,
        0,
        "outbound SMTP is open"
    );
    a.remove().await;
    b.remove().await;
}

/// The host's first private IPv4 address outside ember's ranges, if any.
fn host_lan_addr() -> Option<Ipv4Addr> {
    let out = std::process::Command::new("ip")
        .args(["-4", "-o", "addr", "show", "scope", "global"])
        .output()
        .ok()?;
    String::from_utf8_lossy(&out.stdout)
        .split_whitespace()
        .filter_map(|w| w.split('/').next()?.parse::<Ipv4Addr>().ok())
        .find(|ip| ip.is_private() && ip.octets()[0] != 172)
}

/// debugfs once deadlocked on large fixup scripts (its echo filled a pipe).
/// Needs only e2fsprogs, but runs with the e2e tests because the unit tests
/// run in a container without it.
#[test]
fn e2e_many_fixups() {
    if std::env::var("EMBER_E2E_CONFIG").map_or(true, |v| v.is_empty()) {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let tree = tmp.path().join("tree");
    std::fs::create_dir(&tree).unwrap();
    let mut fixups = vec![];
    for i in 0..3000 {
        std::fs::write(tree.join(format!("f{i}")), "x").unwrap();
        fixups.push(ember::image::Fixup {
            path: format!("/f{i}"),
            uid: 1000,
            gid: 1000,
            mode: libc::S_IFREG | 0o640,
        });
    }
    let out = tmp.path().join("rootfs.ext4");
    let t0 = Instant::now();
    ember::image::build_ext4(&tree, &out, 256 << 20, &fixups, &Default::default()).unwrap();
    eprintln!("3000 fixups applied in {} ms", t0.elapsed().as_millis());
}

#[tokio::test(flavor = "multi_thread")]
async fn e2e_vsock_cache_proxy() {
    let tmp = tempfile::tempdir().unwrap();
    let cache_dir = tmp.path().join("cache");
    let Some((_, _, c)) = setup_with(tmp.path(), |cfg| {
        cfg.cache.dir = Some(cache_dir.clone());
        cfg.cache.guest_port = 18080;
    })
    .await
    else {
        return;
    };

    // VM A writes to scope "alpha" over the vsock cache bridge (plain HTTP on loopback).
    let mut a = Vm::boot_with(&c, IMAGE, [("cache_scope".into(), "alpha".into())].into()).await;
    assert_eq!(
        a.image_env.get("EMBER_CACHE_URL").map(String::as_str),
        Some("http://127.0.0.1:18080")
    );
    let put_script = r#"
printf 'PUT /build/art.txt HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 11\r\nConnection: close\r\n\r\nhello-vsock' | nc 127.0.0.1 18080
"#;
    let (resp, code) = a.sh(put_script).await;
    assert_eq!(code, 0);
    assert!(
        resp.contains("201 Created"),
        "unexpected PUT resp: {resp:?}"
    );
    // Host gateway must still be unreachable even with the cache proxy active.
    let (gw_out, _) = a.sh("ip route | awk '/default/ {print $3}'").await;
    let gw = gw_out.trim();
    assert_ne!(
        a.sh(&format!("nc -z -w 2 {gw} 22 || nc -z -w 2 {gw} 80"))
            .await
            .1,
        0
    );
    a.remove().await;

    // VM B (same scope, read-only) reads it back, and cannot overwrite it.
    let mut b = Vm::boot_with(
        &c,
        IMAGE,
        [
            ("cache_scope".into(), "alpha".into()),
            ("cache_mode".into(), "ro".into()),
        ]
        .into(),
    )
    .await;
    let (got, code) = b.sh(r#"wget -qO- "$EMBER_CACHE_URL/build/art.txt""#).await;
    assert_eq!((got.as_str(), code), ("hello-vsock", 0));
    let (ro_put, _) = b.sh(put_script).await;
    assert!(ro_put.contains("403 Forbidden"), "ro PUT resp: {ro_put:?}");
    b.remove().await;

    // VM C (different scope) gets 404.
    let mut other = Vm::boot_with(&c, IMAGE, [("cache_scope".into(), "beta".into())].into()).await;
    let (miss, _) = other
        .sh("printf 'GET /build/art.txt HTTP/1.1\\r\\nHost: 127.0.0.1\\r\\nConnection: close\\r\\n\\r\\n' | nc 127.0.0.1 18080")
        .await;
    assert!(miss.contains("404 Not Found"), "beta resp: {miss:?}");
    other.remove().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn e2e_client_disconnect_and_vm_exit_teardown() {
    let tmp = tempfile::tempdir().unwrap();
    let Some((server, sock, _)) = setup_with(tmp.path(), |_| {}).await else {
        return;
    };
    let initial_slots = server.available_slots();

    // 1. Client disconnects abruptly without calling Remove: VM dies and budget returns.
    {
        let client = connect_sock(sock.clone()).await;
        let _vm = Vm::boot_with(&client, IMAGE, [("memory_mib".into(), "512".into())].into()).await;
        assert_eq!(server.committed_mib(), 512);
        assert_eq!(server.available_slots(), initial_slots - 1);
        assert_eq!(server.env_count(), 1);
        // Drop both `_vm` and `client` without Remove.
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    while (server.committed_mib() > 0
        || server.available_slots() != initial_slots
        || server.env_count() > 0)
        && Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        server.committed_mib(),
        0,
        "memory budget leaked after client disconnect"
    );
    assert_eq!(
        server.available_slots(),
        initial_slots,
        "slot leaked after client disconnect"
    );
    assert_eq!(
        server.env_count(),
        0,
        "environment leaked after client disconnect"
    );

    // 2. Firecracker exits unexpectedly (guest reboot/crash): budget & slot return immediately.
    let client = connect_sock(sock.clone()).await;
    let mut vm = Vm::boot_with(&client, IMAGE, [("memory_mib".into(), "512".into())].into()).await;
    assert_eq!(server.committed_mib(), 512);
    // Force guest reboot and drain the exec stream so the command actually runs.
    if let Ok(resp) =
        vm.c.exec(ExecRequest {
            environment_id: vm.id.clone(),
            command: vec!["/sbin/reboot".into(), "-f".into()],
            workdir: "/root".into(),
            ..Default::default()
        })
        .await
    {
        let mut stream = resp.into_inner();
        while stream.next().await.is_some() {}
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    while (server.committed_mib() > 0 || server.available_slots() != initial_slots)
        && Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        server.committed_mib(),
        0,
        "memory budget leaked after VM exit"
    );
    assert_eq!(
        server.available_slots(),
        initial_slots,
        "slot leaked after VM exit"
    );
    vm.remove().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn e2e_rootless_and_full_init_modes() {
    let tmp = tempfile::tempdir().unwrap();
    let Some((_, _, c)) = setup_with(tmp.path(), |_| {}).await else {
        return;
    };

    // Rootless guest mode: non-root user, XDG_RUNTIME_DIR, subuid/subgid,
    // delegated cgroupv2 subtree, shared root mount, ip_forward=1, owned CopyIn.
    let mut rl = Vm::boot_with(&c, IMAGE, [("rootless".into(), "true".into())].into()).await;
    let (out, code) = rl
        .sh_in(
            "printf 'uid=%s user=%s rt=%s ipf=%s subuid=%s cg=%s\n' \
             \"$(id -u)\" \"$(whoami)\" \"$XDG_RUNTIME_DIR\" \
             \"$(cat /proc/sys/net/ipv4/ip_forward)\" \
             \"$(grep -c '^ember:' /etc/subuid)\" \
             \"$(cat /proc/self/cgroup)\"",
            "",
        )
        .await;
    assert_eq!(code, 0, "rootless probe failed: {out}");
    assert!(out.contains("uid=1000"), "{out}");
    assert!(out.contains("user=ember"), "{out}");
    assert!(out.contains("rt=/run/user/1000"), "{out}");
    assert!(out.contains("ipf=1"), "{out}");
    assert!(out.contains("subuid=1"), "{out}");
    assert!(out.contains("/user-1000"), "{out}");
    let (shared, code) = rl
        .sh_in(
            "grep -E ' / / ' /proc/self/mountinfo | grep -q 'shared:' && echo shared",
            "",
        )
        .await;
    assert_eq!((shared.trim(), code), ("shared", 0));

    // CopyIn into /ember/work must be owned by the rootless user (1000:1000).
    let mut b = tar::Builder::new(Vec::new());
    let mut h = tar::Header::new_gnu();
    let body = b"ok\n";
    h.set_size(body.len() as u64);
    h.set_mode(0o644);
    b.append_data(&mut h, "hello.txt", &body[..]).unwrap();
    let chunks = vec![
        CopyInChunk {
            environment_id: Some(rl.id.clone()),
            dest_path: Some("/ember/work".into()),
            data: vec![],
        },
        CopyInChunk {
            data: b.into_inner().unwrap(),
            ..Default::default()
        },
    ];
    rl.c.copy_in(tokio_stream::iter(chunks)).await.unwrap();
    let (owner, code) = rl
        .sh_in(
            "stat -c '%u:%g' /ember/work/hello.txt && echo appended >> /ember/work/hello.txt",
            "/ember/work",
        )
        .await;
    assert_eq!((owner.trim(), code), ("1000:1000", 0));
    rl.remove().await;

    // Full-init mode on an OCI image: hands off PID 1 to /sbin/init (when present),
    // sets shared root mount, ip_forward=1, and delegates cgroup2 controllers.
    let mut fi = Vm::boot_with(&c, IMAGE, [("init_mode".into(), "full".into())].into()).await;
    let (out, code) = fi
        .sh("tr '\\0' ' ' </proc/1/cmdline; echo; cat /proc/sys/net/ipv4/ip_forward; cat /sys/fs/cgroup/cgroup.subtree_control; grep -E ' / / ' /proc/self/mountinfo")
        .await;
    assert_eq!(code, 0, "{out}");
    assert!(
        out.contains("/sbin/init"),
        "expected /sbin/init as PID 1: {out}"
    );
    assert!(out.contains("\n1\n"), "expected ip_forward=1: {out}");
    assert!(
        out.contains("memory") || out.contains("pids"),
        "expected cgroup controllers: {out}"
    );
    assert!(out.contains("shared:"), "expected shared root mount: {out}");
    fi.remove().await;
}
