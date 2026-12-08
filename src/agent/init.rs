//! PID 1 duties: pseudo-filesystems, hostname, network, optional full-init
//! and rootless guest preparation, and reaping.

use std::{
    ffi::CString,
    io, mem,
    net::Ipv4Addr,
    os::unix::{fs::PermissionsExt, process::CommandExt},
    path::{Path, PathBuf},
    process::Command,
};

use serde::{Deserialize, Serialize};

/// Guest runtime settings written by PID 1 and read by `ember-agent serve`.
pub const RUNTIME_CONFIG_PATH: &str = "/run/ember/agent-config.json";

/// Runtime settings communicated from PID 1 init to `ember-agent serve`.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeConfig {
    pub cache_port: Option<u16>,
    pub rootless: Option<RootlessUser>,
    pub handed_off_init: bool,
}

/// Resolved non-root user for rootless guest mode.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RootlessUser {
    pub name: String,
    pub uid: u32,
    pub gid: u32,
    pub home: String,
    pub runtime_dir: String,
    pub cgroup_dir: Option<String>,
}

/// The `ember.*` parameters the host puts on the kernel command line.
#[derive(Debug, Default, PartialEq, Eq, Clone)]
pub struct BootParams {
    pub addr: Option<(Ipv4Addr, u8)>, // guest address and prefix length
    pub gateway: Option<Ipv4Addr>,
    pub dns: Vec<String>,
    pub hostname: Option<String>,
    pub docker: bool,
    pub cache_port: Option<u16>,
    pub init_mode: Option<String>,
    pub rootless: Option<String>,
}

pub fn parse_cmdline(cmdline: &str) -> BootParams {
    let mut p = BootParams::default();
    for field in cmdline.split_whitespace() {
        let Some((k, v)) = field.split_once('=') else {
            continue;
        };
        match k {
            "ember.ip" => {
                p.addr = v
                    .split_once('/')
                    .and_then(|(a, l)| Some((a.parse().ok()?, l.parse().ok()?)));
            }
            "ember.gw" => p.gateway = v.parse().ok(),
            "ember.dns" => p.dns = v.split(',').map(String::from).collect(),
            "ember.hostname" => p.hostname = Some(v.into()),
            "ember.docker" => p.docker = matches!(v, "1" | "true"),
            "ember.cache_port" => p.cache_port = v.parse().ok().filter(|&port| port > 0),
            "ember.init" if !v.is_empty() => p.init_mode = Some(v.into()),
            "ember.rootless" if !v.is_empty() => p.rootless = Some(v.into()),
            _ => {}
        }
    }
    p
}

fn mount(src: &str, target: &str, fstype: &str, flags: libc::c_ulong, data: &str) {
    let _ = std::fs::create_dir_all(target);
    let c = |s: &str| CString::new(s).expect("no NUL");
    let (src, tgt, fs, dat) = (c(src), c(target), c(fstype), c(data));
    let rc = unsafe {
        libc::mount(
            src.as_ptr(),
            tgt.as_ptr(),
            fs.as_ptr(),
            flags,
            dat.as_ptr().cast(),
        )
    };
    if rc != 0 {
        let err = io::Error::last_os_error();
        if err.raw_os_error() != Some(libc::EBUSY) {
            eprintln!("ember-agent: mount {target}: {err}");
        }
    }
}

fn write_sysctl(path: &str, value: &str) {
    if Path::new(path).exists()
        && let Err(e) = std::fs::write(path, value)
    {
        eprintln!("ember-agent: sysctl {path}: {e}");
    }
}

/// Prepares the guest and returns the resolved runtime config and optional
/// external init binary to `exec` as PID 1. Failures in optional steps are
/// logged, not fatal, so a job still gets a shell to report from.
pub fn init() -> (RuntimeConfig, Option<PathBuf>) {
    use libc::{MS_NODEV, MS_NOEXEC, MS_NOSUID};
    mount(
        "proc",
        "/proc",
        "proc",
        MS_NOSUID | MS_NODEV | MS_NOEXEC,
        "",
    );
    mount(
        "sysfs",
        "/sys",
        "sysfs",
        MS_NOSUID | MS_NODEV | MS_NOEXEC,
        "",
    );
    mount("devtmpfs", "/dev", "devtmpfs", MS_NOSUID, "mode=0755");
    mount(
        "devpts",
        "/dev/pts",
        "devpts",
        MS_NOSUID | MS_NOEXEC,
        "gid=5,mode=0620,ptmxmode=0666",
    );
    mount(
        "tmpfs",
        "/dev/shm",
        "tmpfs",
        MS_NOSUID | MS_NODEV,
        "mode=1777",
    );
    mount("tmpfs", "/run", "tmpfs", MS_NOSUID | MS_NODEV, "mode=0755");
    mount(
        "cgroup2",
        "/sys/fs/cgroup",
        "cgroup2",
        MS_NOSUID | MS_NODEV | MS_NOEXEC,
        "",
    );
    for (link, target) in [
        ("/dev/fd", "/proc/self/fd"),
        ("/dev/stdin", "/proc/self/fd/0"),
        ("/dev/stdout", "/proc/self/fd/1"),
        ("/dev/stderr", "/proc/self/fd/2"),
        ("/dev/ptmx", "pts/ptmx"),
    ] {
        let _ = std::fs::remove_file(link);
        let _ = std::os::unix::fs::symlink(target, link);
    }
    // /tmp and the runner's RUNNER_TEMP and RUNNER_TOOL_CACHE must be
    // writable by whatever user the image runs steps as.
    for dir in ["/tmp", "/ember/tmp", "/ember/toolcache"] {
        if std::fs::create_dir_all(dir).is_ok() {
            let _ = std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o1777));
        }
    }

    let cmdline = std::fs::read_to_string("/proc/cmdline").unwrap_or_default();
    let p = parse_cmdline(&cmdline);
    if let Some(h) = &p.hostname {
        unsafe { libc::sethostname(h.as_ptr().cast(), h.len()) };
    }
    write_etc(&p);
    if let Err(e) = network(&p) {
        eprintln!("ember-agent: network: {e}");
    }
    if p.docker {
        start_docker();
    }

    let init_bin = p.init_mode.as_deref().and_then(resolve_init_binary);
    let handed_off_init = init_bin.is_some();
    let systemd_init = init_bin.as_deref().is_some_and(is_systemd_init);
    let full_prep = p.init_mode.is_some() || p.rootless.is_some();

    if full_prep {
        prepare_full_guest(systemd_init);
    }

    let rootless = p
        .rootless
        .as_deref()
        .and_then(|spec| setup_rootless(spec, systemd_init));

    let rt_cfg = RuntimeConfig {
        cache_port: p.cache_port,
        rootless,
        handed_off_init,
    };
    write_runtime_config(&rt_cfg);
    (rt_cfg, init_bin)
}

/// Starts `dockerd` inside the microVM when booted with `ember.docker=1`.
fn start_docker() {
    use std::process::Stdio;
    use std::time::{Duration, Instant};

    let _ = std::fs::write("/proc/sys/net/ipv4/ip_forward", "1\n");
    for (name, target) in [
        ("iptables", "/usr/sbin/iptables-legacy"),
        ("ip6tables", "/usr/sbin/ip6tables-legacy"),
    ] {
        if Path::new(target).exists() {
            let _ = Command::new("update-alternatives")
                .args(["--set", name, target])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
        }
    }

    let log = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open("/tmp/dockerd.log");
    let (stdout, stderr) = match log {
        Ok(f) => {
            let f2 = f
                .try_clone()
                .map(Stdio::from)
                .unwrap_or_else(|_| Stdio::null());
            (Stdio::from(f), f2)
        }
        Err(_) => (Stdio::null(), Stdio::null()),
    };

    let path_env = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin";
    if let Err(e) = Command::new("dockerd")
        .arg("--storage-driver=overlay2")
        .env("PATH", path_env)
        .env("DOCKER_INSECURE_NO_IPTABLES_RAW", "1")
        .stdin(Stdio::null())
        .stdout(stdout)
        .stderr(stderr)
        .spawn()
    {
        eprintln!("ember-agent: start dockerd: {e}");
        return;
    }

    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        if Path::new("/var/run/docker.sock").exists()
            && Command::new("docker")
                .arg("info")
                .env("PATH", path_env)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .is_ok_and(|s| s.success())
        {
            return;
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    eprintln!("ember-agent: dockerd did not become ready within 20s (see /tmp/dockerd.log)");
}

fn write_runtime_config(cfg: &RuntimeConfig) {
    let path = Path::new(RUNTIME_CONFIG_PATH);
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
        let _ = std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700));
    }
    if let Ok(json) = serde_json::to_vec(cfg)
        && std::fs::write(path, json).is_ok()
    {
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
    }
}

pub fn load_runtime_config() -> RuntimeConfig {
    std::fs::read(RUNTIME_CONFIG_PATH)
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_default()
}

/// Finds the external PID 1 binary for full-init mode, if present in the image.
pub fn resolve_init_binary(mode: &str) -> Option<PathBuf> {
    if mode == "full" {
        for cand in [
            "/sbin/init",
            "/lib/systemd/systemd",
            "/usr/lib/systemd/systemd",
        ] {
            let p = Path::new(cand);
            if is_executable(p) {
                return Some(p.to_path_buf());
            }
        }
        eprintln!("ember-agent: full-init requested, no /sbin/init in image; supervising directly");
        return None;
    }
    if mode.starts_with('/') {
        let p = Path::new(mode);
        if is_executable(p) {
            return Some(p.to_path_buf());
        }
        eprintln!("ember-agent: init {mode:?} not found or not executable; supervising directly");
    }
    None
}

fn is_executable(p: &Path) -> bool {
    std::fs::metadata(p)
        .map(|m| m.is_file() && (m.permissions().mode() & 0o111 != 0))
        .unwrap_or(false)
}

/// Returns true if `init_bin` resolves to systemd (which manages `/sys/fs/cgroup` itself).
fn is_systemd_init(init_bin: &Path) -> bool {
    std::fs::canonicalize(init_bin)
        .ok()
        .and_then(|p| p.file_name().map(|n| n.to_string_lossy().into_owned()))
        .is_some_and(|name| name.contains("systemd"))
}

/// Prepares mount propagation, extra filesystems, cgroup v2 delegation and
/// sysctls needed by Docker, containerd, Podman, systemd and Postgres inside
/// the microVM.
fn prepare_full_guest(systemd_init: bool) {
    use libc::{MS_NODEV, MS_NOEXEC, MS_NOSUID, MS_REC, MS_SHARED};
    // Container runtimes (runc/dockerd/podman) require shared root mount propagation.
    let root = CString::new("/").unwrap();
    if unsafe {
        libc::mount(
            std::ptr::null(),
            root.as_ptr(),
            std::ptr::null(),
            MS_REC | MS_SHARED,
            std::ptr::null(),
        )
    } != 0
    {
        eprintln!(
            "ember-agent: mount --make-rshared /: {}",
            io::Error::last_os_error()
        );
    }

    mount(
        "mqueue",
        "/dev/mqueue",
        "mqueue",
        MS_NOSUID | MS_NODEV | MS_NOEXEC,
        "",
    );
    mount(
        "bpf",
        "/sys/fs/bpf",
        "bpf",
        MS_NOSUID | MS_NODEV | MS_NOEXEC,
        "",
    );
    if Path::new("/sys/kernel/security").exists() {
        mount(
            "securityfs",
            "/sys/kernel/security",
            "securityfs",
            MS_NOSUID | MS_NODEV | MS_NOEXEC,
            "",
        );
    }
    let _ = std::fs::create_dir_all("/run/lock");

    // Enable guest-local container networking and rootless-friendly sysctls.
    // Host nftables still drops all guest traffic to the host, LAN and tailnet.
    write_sysctl("/proc/sys/net/ipv4/ip_forward", "1\n");
    write_sysctl("/proc/sys/net/ipv4/conf/all/forwarding", "1\n");
    write_sysctl("/proc/sys/net/bridge/bridge-nf-call-iptables", "1\n");
    write_sysctl("/proc/sys/net/ipv4/ping_group_range", "0 2147483647\n");
    write_sysctl("/proc/sys/fs/inotify/max_user_instances", "512\n");
    write_sysctl("/proc/sys/fs/inotify/max_user_watches", "524288\n");
    write_sysctl("/proc/sys/user/max_user_namespaces", "15000\n");

    if systemd_init {
        prepare_systemd_handoff();
    } else {
        setup_cgroup2_delegation();
    }
}

/// Ensures systemd keeps ember's preconfigured `eth0` and has a machine-id.
fn prepare_systemd_handoff() {
    let net_dir = Path::new("/run/systemd/network");
    if std::fs::create_dir_all(net_dir).is_ok() {
        let _ = std::fs::write(
            net_dir.join("10-ember.network"),
            "[Match]\nName=eth0\n\n[Network]\nKeepConfiguration=yes\n",
        );
    }
    let mid = Path::new("/etc/machine-id");
    let needs_id = std::fs::read_to_string(mid)
        .map(|s| s.trim().is_empty())
        .unwrap_or(true);
    if needs_id {
        let id = hex::encode(rand::random::<[u8; 16]>());
        let _ = std::fs::write(mid, format!("{id}\n"));
    }
}

/// Moves PID 1 into a leaf cgroup so cgroup v2's no-internal-processes rule
/// allows enabling all available controllers in `/sys/fs/cgroup/cgroup.subtree_control`.
fn setup_cgroup2_delegation() {
    let cg = Path::new("/sys/fs/cgroup");
    let scope = cg.join("ember.scope");
    if std::fs::create_dir_all(&scope).is_err() {
        return;
    }
    if let Err(e) = std::fs::write(scope.join("cgroup.procs"), "1\n") {
        eprintln!("ember-agent: move pid 1 to ember.scope: {e}");
        return;
    }
    enable_all_controllers(cg);
}

fn enable_all_controllers(cg_dir: &Path) {
    let Ok(raw) = std::fs::read_to_string(cg_dir.join("cgroup.controllers")) else {
        return;
    };
    let enable: Vec<String> = raw
        .split_whitespace()
        .filter(|c| !c.is_empty())
        .map(|c| format!("+{c}"))
        .collect();
    if !enable.is_empty()
        && let Err(e) = std::fs::write(cg_dir.join("cgroup.subtree_control"), enable.join(" "))
    {
        eprintln!(
            "ember-agent: enable cgroup controllers in {}: {e}",
            cg_dir.display()
        );
    }
}

/// Resolves or creates the rootless user and prepares home, runtime dir,
/// subuid/subgid, `/ember` ownership, and delegated cgroup v2 subtree.
fn setup_rootless(spec: &str, systemd_init: bool) -> Option<RootlessUser> {
    let mut ru = match resolve_or_create_rootless_in(spec, Path::new("/etc")) {
        Ok(u) => u,
        Err(e) => {
            eprintln!("ember-agent: rootless setup ({spec}): {e}");
            return None;
        }
    };

    // Ensure home directory exists and is owned by the rootless user.
    if !ru.home.is_empty() && ru.home != "/" {
        let h = Path::new(&ru.home);
        if std::fs::create_dir_all(h).is_ok() {
            let _ = std::os::unix::fs::chown(h, Some(ru.uid), Some(ru.gid));
        }
    }

    // XDG_RUNTIME_DIR: /run/user/<uid>, mode 0700.
    let rt = Path::new(&ru.runtime_dir);
    if std::fs::create_dir_all(rt).is_ok() {
        let _ = std::fs::set_permissions(rt, std::fs::Permissions::from_mode(0o700));
        let _ = std::os::unix::fs::chown(rt, Some(ru.uid), Some(ru.gid));
    }

    // Make runner paths and /ember/work writable by the rootless user.
    for dir in [
        "/ember",
        "/ember/act",
        "/ember/work",
        "/ember/tmp",
        "/ember/toolcache",
    ] {
        let p = Path::new(dir);
        if std::fs::create_dir_all(p).is_ok() {
            let _ = std::os::unix::fs::chown(p, Some(ru.uid), Some(ru.gid));
        }
    }

    // Delegate a cgroup v2 subtree to the rootless user when systemd is not PID 1.
    // Put processes in a leaf (`session`) so `user-<uid>/cgroup.subtree_control`
    // can keep controllers enabled without hitting cgroupv2's no-internal-processes rule.
    if !systemd_init {
        let user_cg = PathBuf::from(format!("/sys/fs/cgroup/user-{}", ru.uid));
        let session_cg = user_cg.join("session");
        if std::fs::create_dir_all(&session_cg).is_ok() {
            enable_all_controllers(&user_cg);
            for path in [
                user_cg.clone(),
                user_cg.join("cgroup.procs"),
                user_cg.join("cgroup.threads"),
                user_cg.join("cgroup.subtree_control"),
                session_cg.clone(),
                session_cg.join("cgroup.procs"),
                session_cg.join("cgroup.threads"),
                session_cg.join("cgroup.subtree_control"),
            ] {
                let _ = std::os::unix::fs::chown(&path, Some(ru.uid), Some(ru.gid));
            }
            ru.cgroup_dir = Some(session_cg.to_string_lossy().into_owned());
        }
    }

    Some(ru)
}

/// Resolves `spec` (`"1"` for auto, or a user/uid) against `etc/passwd`,
/// creating a fallback `ember` (or named) user and ensuring `etc/subuid` and
/// `etc/subgid` ranges exist.
pub fn resolve_or_create_rootless_in(spec: &str, etc: &Path) -> Result<RootlessUser, String> {
    let passwd_path = etc.join("passwd");
    let group_path = etc.join("group");
    let passwd_raw = std::fs::read_to_string(&passwd_path).unwrap_or_default();
    let group_raw = std::fs::read_to_string(&group_path).unwrap_or_default();

    let mut entries: Vec<Vec<String>> = passwd_raw
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| l.split(':').map(String::from).collect())
        .collect();

    let (name, uid, gid, home) = if spec == "1" {
        // Prefer an existing non-root UID 1000 user (node, ubuntu, runner, ...).
        if let Some(f) = entries.iter().find(|f| f.len() >= 7 && f[2] == "1000") {
            let uid: u32 = f[2].parse().map_err(|_| "bad uid in passwd".to_string())?;
            let gid: u32 = f[3].parse().map_err(|_| "bad gid in passwd".to_string())?;
            let home = if f[5].is_empty() {
                format!("/home/{}", f[0])
            } else {
                f[5].clone()
            };
            (f[0].clone(), uid, gid, home)
        } else {
            create_user_in("ember", &mut entries, &passwd_path, &group_path, &group_raw)?
        }
    } else if let Ok(u) = super::lookup_user_in(spec, etc) {
        let Some((uid, gid)) = u.ids else {
            return Err(format!("rootless user {spec:?} resolves to root"));
        };
        if uid == 0 {
            return Err(format!("rootless user {spec:?} resolves to uid 0"));
        }
        let name = entries
            .iter()
            .find(|f| f.len() >= 7 && f[2] == uid.to_string())
            .map(|f| f[0].clone())
            .unwrap_or_else(|| spec.split_once(':').map_or(spec, |(n, _)| n).to_string());
        let home = u
            .home
            .filter(|h| !h.is_empty())
            .unwrap_or_else(|| format!("/home/{name}"));
        (name, uid, gid, home)
    } else {
        let base_name = spec.split_once(':').map_or(spec, |(n, _)| n);
        if base_name.is_empty()
            || base_name == "root"
            || base_name == "0"
            || base_name.chars().all(|c| c.is_ascii_digit())
        {
            return Err(format!("unknown rootless user {spec:?}"));
        }
        create_user_in(
            base_name,
            &mut entries,
            &passwd_path,
            &group_path,
            &group_raw,
        )?
    };

    ensure_subid(&etc.join("subuid"), &name, uid);
    ensure_subid(&etc.join("subgid"), &name, gid);

    Ok(RootlessUser {
        name,
        uid,
        gid,
        home,
        runtime_dir: format!("/run/user/{uid}"),
        cgroup_dir: None,
    })
}

fn create_user_in(
    name: &str,
    entries: &mut Vec<Vec<String>>,
    passwd_path: &Path,
    group_path: &Path,
    group_raw: &str,
) -> Result<(String, u32, u32, String), String> {
    let used_uids: std::collections::HashSet<u32> = entries
        .iter()
        .filter_map(|f| f.get(2)?.parse().ok())
        .collect();
    let used_gids: std::collections::HashSet<u32> = group_raw
        .lines()
        .filter_map(|l| l.split(':').nth(2)?.parse().ok())
        .collect();
    let uid = (1000u32..60000)
        .find(|u| !used_uids.contains(u))
        .ok_or_else(|| "no free uid for rootless user".to_string())?;
    let gid = if !used_gids.contains(&uid) {
        uid
    } else {
        (1000u32..60000)
            .find(|g| !used_gids.contains(g))
            .ok_or_else(|| "no free gid for rootless user".to_string())?
    };
    let home = format!("/home/{name}");
    let shell = if Path::new("/bin/bash").exists() {
        "/bin/bash"
    } else {
        "/bin/sh"
    };
    let mut pw = std::fs::read_to_string(passwd_path).unwrap_or_default();
    if !pw.is_empty() && !pw.ends_with('\n') {
        pw.push('\n');
    }
    pw.push_str(&format!("{name}:x:{uid}:{gid}::{home}:{shell}\n"));
    std::fs::write(passwd_path, pw).map_err(|e| format!("write passwd: {e}"))?;

    let mut gr = group_raw.to_string();
    if !gr.is_empty() && !gr.ends_with('\n') {
        gr.push('\n');
    }
    gr.push_str(&format!("{name}:x:{gid}:\n"));
    std::fs::write(group_path, gr).map_err(|e| format!("write group: {e}"))?;

    entries.push(vec![
        name.into(),
        "x".into(),
        uid.to_string(),
        gid.to_string(),
        String::new(),
        home.clone(),
        shell.into(),
    ]);
    Ok((name.to_string(), uid, gid, home))
}

/// Ensures `path` (`/etc/subuid` or `/etc/subgid`) grants a 65536-ID range to
/// `name` (or `id`), picking a non-overlapping start >= 100000.
pub fn ensure_subid(path: &Path, name: &str, id: u32) {
    let raw = std::fs::read_to_string(path).unwrap_or_default();
    let id_str = id.to_string();
    let mut next_start = 100_000u64;
    for line in raw.lines() {
        let mut parts = line.trim().split(':');
        let Some(owner) = parts.next() else {
            continue;
        };
        if owner == name || owner == id_str {
            return;
        }
        if let (Some(start), Some(count)) = (
            parts.next().and_then(|s| s.parse::<u64>().ok()),
            parts.next().and_then(|s| s.parse::<u64>().ok()),
        ) {
            next_start = next_start.max(start.saturating_add(count));
        }
    }
    let mut out = raw;
    if !out.is_empty() && !out.ends_with('\n') {
        out.push('\n');
    }
    out.push_str(&format!("{name}:{next_start}:65536\n"));
    let _ = std::fs::write(path, out);
}

fn write_etc(p: &BootParams) {
    if !p.dns.is_empty() {
        let conf: String = p
            .dns
            .iter()
            .map(|ns| format!("nameserver {ns}\n"))
            .collect();
        // Images often ship resolv.conf as a symlink into /run; replace it.
        let _ = std::fs::remove_file("/etc/resolv.conf");
        let _ = std::fs::write("/etc/resolv.conf", conf);
    }
    let mut hosts = String::from("127.0.0.1 localhost\n::1 localhost ip6-localhost ip6-loopback\n");
    if let Some(h) = &p.hostname {
        hosts.push_str(&format!("127.0.1.1 {h}\n"));
        let _ = std::fs::write("/etc/hostname", format!("{h}\n"));
    }
    let _ = std::fs::write("/etc/hosts", hosts);
}

fn sockaddr(ip: Ipv4Addr) -> libc::sockaddr {
    let sin = libc::sockaddr_in {
        sin_family: libc::AF_INET as libc::sa_family_t,
        sin_port: 0,
        sin_addr: libc::in_addr {
            s_addr: u32::from(ip).to_be(),
        },
        sin_zero: [0; 8],
    };
    unsafe { mem::transmute::<libc::sockaddr_in, libc::sockaddr>(sin) }
}

fn ifreq(name: &str) -> libc::ifreq {
    let mut r: libc::ifreq = unsafe { mem::zeroed() };
    for (d, s) in r.ifr_name.iter_mut().zip(name.bytes()) {
        *d = s as libc::c_char;
    }
    r
}

fn ioctl(
    fd: libc::c_int,
    req: libc::c_ulong,
    arg: *mut libc::c_void,
    what: &str,
) -> io::Result<()> {
    if unsafe { libc::ioctl(fd, req as libc::Ioctl, arg) } < 0 {
        return Err(io::Error::other(format!(
            "{what}: {}",
            io::Error::last_os_error()
        )));
    }
    Ok(())
}

fn link_up(fd: libc::c_int, name: &str) -> io::Result<()> {
    let mut r = ifreq(name);
    ioctl(fd, libc::SIOCGIFFLAGS, (&raw mut r).cast(), "get flags")?;
    unsafe { r.ifr_ifru.ifru_flags |= libc::IFF_UP as libc::c_short };
    ioctl(fd, libc::SIOCSIFFLAGS, (&raw mut r).cast(), "set flags")
}

/// Configures lo and eth0 with plain ioctls: images need not ship `ip`.
fn network(p: &BootParams) -> io::Result<()> {
    let fd = unsafe { libc::socket(libc::AF_INET, libc::SOCK_DGRAM | libc::SOCK_CLOEXEC, 0) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    let res = (|| {
        link_up(fd, "lo")?;
        let Some((addr, len)) = p.addr else {
            return Ok(());
        };
        let mut r = ifreq("eth0");
        r.ifr_ifru.ifru_addr = sockaddr(addr);
        ioctl(fd, libc::SIOCSIFADDR, (&raw mut r).cast(), "set address")?;
        let mask = Ipv4Addr::from(u32::MAX.checked_shl(32 - u32::from(len)).unwrap_or(0));
        r.ifr_ifru.ifru_netmask = sockaddr(mask);
        ioctl(fd, libc::SIOCSIFNETMASK, (&raw mut r).cast(), "set netmask")?;
        link_up(fd, "eth0")?;
        if let Some(gw) = p.gateway {
            let mut rt: libc::rtentry = unsafe { mem::zeroed() };
            rt.rt_dst = sockaddr(Ipv4Addr::UNSPECIFIED);
            rt.rt_genmask = sockaddr(Ipv4Addr::UNSPECIFIED);
            rt.rt_gateway = sockaddr(gw);
            rt.rt_flags = (libc::RTF_UP | libc::RTF_GATEWAY) as libc::c_ushort;
            ioctl(
                fd,
                libc::SIOCADDRT,
                (&raw mut rt).cast(),
                "add default route",
            )?;
        }
        Ok(())
    })();
    unsafe { libc::close(fd) };
    res
}

/// Runs as PID 1: starts the agent server as a child process, then either
/// hands PID 1 off to `init_bin` (full-init mode) or stays as PID 1 reaping
/// orphans. When the supervised server exits, the VM powers off.
pub fn supervise(init_bin: Option<PathBuf>) -> ! {
    let mut cmd = Command::new("/proc/self/exe");
    cmd.arg0("ember-agent").args(["serve", "--in-vm"]);
    if init_bin.is_some() {
        // Detach from the serial console before handing PID 1 to systemd/init.
        unsafe {
            cmd.pre_exec(|| {
                libc::setsid();
                Ok(())
            });
        }
    }
    let child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("ember-agent: start server: {e}");
            power_off();
        }
    };
    if let Some(bin) = init_bin {
        eprintln!("ember-agent: handing off PID 1 to {}", bin.display());
        let err = Command::new(&bin).exec();
        eprintln!(
            "ember-agent: exec {}: {err}; falling back to reaper",
            bin.display()
        );
    }
    let server = child.id() as libc::pid_t;
    loop {
        let mut status = 0;
        let pid = unsafe { libc::waitpid(-1, &mut status, 0) };
        if pid == server {
            eprintln!("ember-agent: server exited ({status})");
            power_off();
        }
        if pid < 0 && io::Error::last_os_error().raw_os_error() != Some(libc::EINTR) {
            power_off();
        }
    }
}

/// Stops the VM: Firecracker exits when the guest reboots.
pub fn power_off() -> ! {
    unsafe {
        libc::sync();
        libc::reboot(libc::RB_AUTOBOOT);
    }
    std::process::exit(1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_cmdline_reads_docker_flag() {
        let p = parse_cmdline(
            "console=ttyS0 ember.ip=172.30.0.2/30 ember.gw=172.30.0.1 ember.docker=1",
        );
        assert!(p.docker);
        assert!(!parse_cmdline("console=ttyS0 ember.hostname=test").docker);
    }

    #[test]
    fn parse_cmdline_reads_cache_init_and_rootless() {
        let p = parse_cmdline(
            "console=ttyS0 ember.ip=172.30.0.2/30 ember.gw=172.30.0.1 ember.dns=1.1.1.1,9.9.9.9 \
             ember.hostname=vm1 ember.cache_port=18080 ember.init=full ember.rootless=postgres",
        );
        assert_eq!(p.addr, Some((Ipv4Addr::new(172, 30, 0, 2), 30)));
        assert_eq!(p.gateway, Some(Ipv4Addr::new(172, 30, 0, 1)));
        assert_eq!(p.dns, vec!["1.1.1.1", "9.9.9.9"]);
        assert_eq!(p.hostname.as_deref(), Some("vm1"));
        assert_eq!(p.cache_port, Some(18080));
        assert_eq!(p.init_mode.as_deref(), Some("full"));
        assert_eq!(p.rootless.as_deref(), Some("postgres"));
    }

    #[test]
    fn rootless_user_creation_reuse_and_subids() {
        let etc = tempfile::tempdir().unwrap();
        std::fs::write(etc.path().join("passwd"), "root:x:0:0::/root:/bin/sh\n").unwrap();
        std::fs::write(etc.path().join("group"), "root:x:0:\n").unwrap();

        // Auto creates `ember` (1000:1000) and allocates subuid/subgid.
        let u = resolve_or_create_rootless_in("1", etc.path()).unwrap();
        assert_eq!(
            (u.name.as_str(), u.uid, u.gid, u.home.as_str()),
            ("ember", 1000, 1000, "/home/ember")
        );
        assert_eq!(u.runtime_dir, "/run/user/1000");
        assert!(
            std::fs::read_to_string(etc.path().join("subuid"))
                .unwrap()
                .contains("ember:100000:65536")
        );
        assert!(
            std::fs::read_to_string(etc.path().join("subgid"))
                .unwrap()
                .contains("ember:100000:65536")
        );

        // Creating another named user gets the next free uid and non-overlapping subid range.
        let pg = resolve_or_create_rootless_in("postgres", etc.path()).unwrap();
        assert_eq!((pg.name.as_str(), pg.uid, pg.gid), ("postgres", 1001, 1001));
        assert!(
            std::fs::read_to_string(etc.path().join("subuid"))
                .unwrap()
                .contains("postgres:165536:65536")
        );

        // Auto reuses an existing UID 1000 user instead of creating a duplicate.
        let reused = resolve_or_create_rootless_in("1", etc.path()).unwrap();
        assert_eq!(reused.name, "ember");

        // Refuses root / 0.
        assert!(resolve_or_create_rootless_in("root", etc.path()).is_err());
        assert!(resolve_or_create_rootless_in("0", etc.path()).is_err());
    }
}
