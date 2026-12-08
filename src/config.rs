//! ember's configuration file. Every field has a default, so an empty file
//! (or none) is a working configuration.

use std::{net::Ipv4Addr, path::PathBuf, time::Duration};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Deserializer};

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    /// Where the runner reaches ember: unix:///path (keep it a unix socket:
    /// the protocol has no authentication).
    pub listen: String,
    /// Optional peer ember unix sockets (unix:///path) to forward jobs to when
    /// this host cannot schedule them locally (low disk, over budget, or busy).
    pub peers: Vec<String>,
    /// Image cache and per-VM working directories.
    pub state_dir: PathBuf,
    pub firecracker: PathBuf,
    pub kernel: PathBuf,
    /// Owns the tap devices and runs the VMs (used by `ember host up`).
    /// Empty: the user who ran sudo.
    pub user: String,
    /// VMs that may run at once; each has its own tap and /30 network.
    pub slots: usize,
    /// Names the taps (<prefix>0, ...), the nftables table and the firewalld zone.
    pub tap_prefix: String,
    /// Carved into one /30 per slot.
    pub subnet: String,
    /// Guests cannot reach the host, so these must be public resolvers.
    pub dns: Vec<String>,
    pub default_image: String,
    /// How long a tag's digest is trusted before asking the registry again.
    #[serde(deserialize_with = "duration")]
    pub image_refresh: Duration,
    /// Cached images unused this long are deleted.
    #[serde(deserialize_with = "duration")]
    pub image_keep: Duration,
    /// Largest unpacked image accepted, so a hostile image cannot fill the disk.
    pub max_image_mib: u64,
    pub vcpus: u32,
    pub memory_mib: u32,
    pub disk_gib: u32,
    /// A VM starts only while MemAvailable covers it plus this reserve.
    pub host_reserve_mib: u32,
    /// Memory promised to all VMs together; 0 means MemTotal minus the reserve.
    pub memory_budget_mib: u32,
    /// No VM starts while state_dir has less free space.
    pub min_free_gib: u64,
    /// Host-side vsock HTTP cache proxy (disabled by default).
    pub cache: CacheConfig,
    /// Default guest init mode: "agent" (fast PID 1 agent) or "full" (prepares
    /// mount propagation, cgroupv2 delegation, forwarding and execs /sbin/init
    /// when present in the image, for Docker or Postgres workloads).
    pub init_mode: String,
    /// Run jobs in rootless guest mode by default (non-root user, XDG_RUNTIME_DIR,
    /// subuid/subgid and delegated cgroupv2 subtree).
    pub rootless: bool,
    /// Default username or uid for rootless mode when the image has no non-root USER.
    pub rootless_user: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CacheConfig {
    /// Local on-disk cache directory (mutually exclusive with `upstream`).
    pub dir: Option<PathBuf>,
    /// Maximum size of the local cache in MiB (LRU eviction by mtime).
    pub max_size_mib: u64,
    /// Maximum single object size in MiB.
    pub max_object_mib: u64,
    /// Upstream HTTP(S) base URL or `unix:///path` socket (mutually exclusive with `dir`).
    pub upstream: String,
    /// Header name injected on the host when `auth_token_file` is set.
    pub auth_header: String,
    /// Optional prefix before the token (e.g. "Bearer", "Basic", or "" for raw).
    pub auth_scheme: String,
    /// Path to host-only credential file injected into upstream requests.
    pub auth_token_file: Option<PathBuf>,
    /// Loopback TCP port inside guests (`EMBER_CACHE_URL=http://127.0.0.1:<port>`).
    pub guest_port: u16,
    /// Default cache access mode for VMs: "rw" or "ro".
    pub mode: String,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            dir: None,
            max_size_mib: 4096,
            max_object_mib: 512,
            upstream: String::new(),
            auth_header: "Authorization".into(),
            auth_scheme: "Bearer".into(),
            auth_token_file: None,
            guest_port: 18080,
            mode: "rw".into(),
        }
    }
}

impl CacheConfig {
    pub fn is_enabled(&self) -> bool {
        self.dir.is_some() || !self.upstream.trim().is_empty()
    }

    pub fn validate(&self) -> Result<()> {
        if self.dir.is_some() && !self.upstream.trim().is_empty() {
            bail!("cache: set either dir or upstream, not both");
        }
        if !self.is_enabled() {
            return Ok(());
        }
        if self.guest_port == 0 {
            bail!("cache.guest_port must be 1-65535");
        }
        if self.max_size_mib == 0 || self.max_object_mib == 0 {
            bail!("cache.max_size_mib and cache.max_object_mib must be positive");
        }
        match self.mode.as_str() {
            "rw" | "ro" => {}
            other => bail!("cache.mode {other:?} must be \"rw\" or \"ro\""),
        }
        if !self.upstream.trim().is_empty() {
            let u = self.upstream.trim();
            if let Some(sock) = u.strip_prefix("unix://") {
                if sock.is_empty() {
                    bail!("cache.upstream: empty unix socket path");
                }
            } else {
                let parsed = url::Url::parse(u).with_context(|| format!("cache.upstream {u:?}"))?;
                if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
                    bail!("cache.upstream {u:?} must be http://, https://, or unix://");
                }
            }
        }
        if self.auth_token_file.is_some() {
            if self.upstream.trim().is_empty() {
                bail!("cache.auth_token_file requires cache.upstream");
            }
            if http::header::HeaderName::from_bytes(self.auth_header.as_bytes()).is_err() {
                bail!(
                    "cache.auth_header {:?} is not a valid HTTP header name",
                    self.auth_header
                );
            }
        }
        Ok(())
    }
}

/// Validates guest init mode: "agent", "full", or an absolute binary path.
pub fn validate_init_mode(mode: &str) -> Result<()> {
    match mode {
        "agent" | "full" => Ok(()),
        p if p.starts_with('/')
            && p.len() > 1
            && !p.bytes().any(|b| b.is_ascii_whitespace() || b == 0) =>
        {
            Ok(())
        }
        other => bail!("init_mode {other:?} must be \"agent\", \"full\", or an absolute path"),
    }
}

/// Validates a rootless guest user specifier (username or non-zero uid, optional `:group`).
pub fn validate_rootless_user(spec: &str) -> Result<()> {
    if spec.is_empty()
        || spec.len() > 64
        || !spec
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b':'))
    {
        bail!("rootless_user {spec:?} contains invalid characters");
    }
    let user = spec.split_once(':').map_or(spec, |(u, _)| u);
    if user.is_empty() || user == "root" || user == "0" {
        bail!("rootless_user {spec:?} must be a non-root user");
    }
    Ok(())
}

impl Default for Config {
    fn default() -> Self {
        Self {
            listen: "unix:///run/ember/ember.sock".into(),
            peers: Vec::new(),
            state_dir: "/var/lib/ember".into(),
            firecracker: "/usr/local/lib/ember/firecracker".into(),
            kernel: "/usr/local/lib/ember/vmlinux".into(),
            user: "ember".into(),
            slots: 8,
            tap_prefix: "ember".into(),
            subnet: "172.30.0.0/16".into(),
            dns: vec!["1.1.1.1".into(), "9.9.9.9".into()],
            default_image: "docker.io/library/node:24-trixie".into(),
            image_refresh: Duration::from_secs(3600),
            image_keep: Duration::from_secs(7 * 24 * 3600),
            max_image_mib: 16 << 10,
            vcpus: 2,
            memory_mib: 2048,
            disk_gib: 16,
            host_reserve_mib: 1024,
            memory_budget_mib: 0,
            min_free_gib: 20,
            cache: CacheConfig::default(),
            init_mode: "agent".into(),
            rootless: false,
            rootless_user: String::new(),
        }
    }
}

/// Accepts Go-style durations: "90s", "30m", "1h", "168h", "1h30m".
fn duration<'de, D: Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
    let s = String::deserialize(d)?;
    parse_duration(&s).map_err(serde::de::Error::custom)
}

pub fn parse_duration(s: &str) -> Result<Duration> {
    let mut total = 0u64;
    let mut num = String::new();
    for c in s.trim().chars() {
        if c.is_ascii_digit() {
            num.push(c);
            continue;
        }
        let n: u64 = num.parse().with_context(|| format!("bad duration {s:?}"))?;
        num.clear();
        total += n * match c {
            's' => 1,
            'm' => 60,
            'h' => 3600,
            'd' => 86400,
            _ => bail!("bad duration {s:?}: unit must be s, m, h or d"),
        };
    }
    if !num.is_empty() {
        bail!("bad duration {s:?}: missing unit");
    }
    Ok(Duration::from_secs(total))
}

/// One VM's network position.
#[derive(Debug, Clone, PartialEq)]
pub struct Slot {
    pub index: usize,
    pub tap: String,
    pub host: Ipv4Addr,
    pub guest: Ipv4Addr,
    pub mac: String,
}

impl Slot {
    pub fn guest_cidr(&self) -> String {
        format!("{}/30", self.guest)
    }
    pub fn host_cidr(&self) -> String {
        format!("{}/30", self.host)
    }
}

impl Config {
    /// Reads path over the defaults. A missing file is not an error.
    pub fn load(path: &str) -> Result<Self> {
        let mut c: Config = match std::fs::read_to_string(path) {
            Ok(s) if s.trim().is_empty() => Config::default(),
            Ok(s) => serde_yaml::from_str(&s).with_context(|| path.to_string())?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Config::default(),
            Err(e) => return Err(e).with_context(|| path.to_string()),
        };
        // Firecracker runs in each VM's own directory: make paths absolute.
        let cwd = std::env::current_dir()?;
        for p in [&mut c.state_dir, &mut c.firecracker, &mut c.kernel] {
            if p.is_relative() {
                *p = cwd.join(&*p);
            }
        }
        if let Some(p) = &mut c.cache.dir
            && p.is_relative()
        {
            *p = cwd.join(&*p);
        }
        if let Some(p) = &mut c.cache.auth_token_file
            && p.is_relative()
        {
            *p = cwd.join(&*p);
        }
        c.validate()?;
        Ok(c)
    }

    pub fn validate(&self) -> Result<()> {
        if self.slots < 1 {
            bail!("slots must be at least 1");
        }
        let (base, bits) = self.subnet_parts()?;
        let _ = base;
        if bits > 30 || (1u64 << (32 - bits)) / 4 < self.slots as u64 {
            bail!(
                "subnet {} holds fewer than slots={} /30 networks",
                self.subnet,
                self.slots
            );
        }
        let p = &self.tap_prefix;
        if p.is_empty()
            || p.len() > 8
            || !p.starts_with(|c: char| c.is_ascii_lowercase())
            || !p
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
        {
            bail!(
                "tap_prefix {p:?} must be 1-8 lowercase letters or digits, starting with a letter"
            );
        }
        if self.vcpus < 1 || self.memory_mib < 128 || self.disk_gib < 1 {
            bail!("vcpus, memory_mib and disk_gib must be positive (memory_mib >= 128)");
        }
        if self.max_image_mib < 64 {
            bail!("max_image_mib must be at least 64");
        }
        if let Some(l) = self.listen.strip_prefix("unix://") {
            if l.is_empty() {
                bail!("listen: empty unix socket path");
            }
        } else {
            bail!("listen must be unix:///path: the plugin protocol has no authentication");
        }
        for p in &self.peers {
            let Some(path) = p.strip_prefix("unix://") else {
                bail!(
                    "peers entry {p:?} must be unix:///path: keep peer transport on authenticated local sockets"
                );
            };
            if path.is_empty() {
                bail!("peers: empty unix socket path");
            }
            if p == &self.listen {
                bail!("peers entry {p:?} must not equal listen");
            }
        }
        self.cache.validate()?;
        validate_init_mode(&self.init_mode)?;
        if !self.rootless_user.is_empty() {
            validate_rootless_user(&self.rootless_user)?;
        }
        Ok(())
    }

    fn subnet_parts(&self) -> Result<(u32, u32)> {
        let (a, l) = self
            .subnet
            .split_once('/')
            .context("subnet must be a.b.c.d/len")?;
        let ip: Ipv4Addr = a
            .parse()
            .with_context(|| format!("subnet {:?}", self.subnet))?;
        let bits: u32 = l
            .parse()
            .with_context(|| format!("subnet {:?}", self.subnet))?;
        if bits > 32 {
            bail!("subnet {:?}: bad prefix length", self.subnet);
        }
        let mask = u32::MAX.checked_shl(32 - bits).unwrap_or(0);
        Ok((u32::from(ip) & mask, bits))
    }

    pub fn socket_path(&self) -> PathBuf {
        PathBuf::from(self.listen.trim_start_matches("unix://"))
    }

    /// Every slot's tap and addresses.
    pub fn slot_list(&self) -> Vec<Slot> {
        let (base, _) = self.subnet_parts().expect("validated");
        (0..self.slots)
            .map(|i| {
                let net = base + i as u32 * 4;
                let guest = Ipv4Addr::from(net + 2);
                let g = guest.octets();
                Slot {
                    index: i,
                    tap: format!("{}{i}", self.tap_prefix),
                    host: Ipv4Addr::from(net + 1),
                    guest,
                    mac: format!("06:00:{:02x}:{:02x}:{:02x}:{:02x}", g[0], g[1], g[2], g[3]),
                }
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slots() {
        let c = Config {
            slots: 3,
            ..Config::default()
        };
        let s = &c.slot_list()[2];
        assert_eq!(s.tap, "ember2");
        assert_eq!(s.host.to_string(), "172.30.0.9");
        assert_eq!(s.guest_cidr(), "172.30.0.10/30");
        assert_eq!(s.mac, "06:00:ac:1e:00:0a");
    }

    #[test]
    fn validation() {
        let bad: [fn(&mut Config); 8] = [
            |c| {
                c.subnet = "10.0.0.0/30".into();
                c.slots = 2
            },
            |c| c.tap_prefix = "Ember-0".into(),
            |c| c.subnet = "fd00::/64".into(),
            |c| c.slots = 0,
            |c| c.listen = "0.0.0.0:9000".into(),
            |c| c.peers = vec!["http://bridge:9443".into()],
            |c| c.peers = vec!["unix://".into()],
            |c| c.peers = vec![c.listen.clone()],
        ];
        for (i, f) in bad.iter().enumerate() {
            let mut c = Config::default();
            f(&mut c);
            assert!(c.validate().is_err(), "case {i} should fail");
        }
        Config::default().validate().unwrap();
        let with_peers = Config {
            peers: vec!["unix:///run/ember-peers/bridge.sock".into()],
            ..Config::default()
        };
        with_peers.validate().unwrap();
    }

    #[test]
    fn load_merges_over_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("c.yaml");
        std::fs::write(&p, "slots: 4\nstate_dir: rel\nimage_keep: 1h30m\n").unwrap();
        let c = Config::load(p.to_str().unwrap()).unwrap();
        assert_eq!(c.slots, 4);
        assert_eq!(c.vcpus, Config::default().vcpus);
        assert!(c.state_dir.is_absolute());
        assert_eq!(c.image_keep, Duration::from_secs(5400));
        assert!(Config::load(dir.path().join("missing").to_str().unwrap()).is_ok());
        std::fs::write(&p, "slotz: 4\n").unwrap();
        assert!(
            Config::load(p.to_str().unwrap()).is_err(),
            "unknown keys are rejected"
        );
    }
}
