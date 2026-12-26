use std::env;
use std::fs;
use std::path::{Component, Path, PathBuf};

use anyhow::{bail, Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const DEFAULT_CONSOLE_HOST: &str = "console.wasi.localhost";
pub const DEFAULT_CONSOLE_PORT: u16 = 22080;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Wk3sUserConfig {
    #[serde(default)]
    pub services_dir: Option<String>,
    #[serde(default)]
    pub console_host: Option<String>,
    #[serde(default)]
    pub console_port: Option<u16>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClusterWorkspaceConfig {
    #[serde(default)]
    pub gateway_port: Option<u16>,
    #[serde(default)]
    pub console_host: Option<String>,
    #[serde(default)]
    pub management_port: Option<u16>,
    #[serde(default)]
    pub services_dir: Option<String>,
    #[serde(default)]
    pub scan_dirs: Vec<String>,
    #[serde(default)]
    pub exclude_scan_patterns: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct Wk3sPaths {
    pub home: PathBuf,
}

impl Wk3sPaths {
    pub fn resolve() -> Result<Self> {
        if let Ok(custom) = env::var("WK3S_HOME") {
            if !custom.trim().is_empty() {
                return Ok(Self {
                    home: PathBuf::from(custom),
                });
            }
        }
        let user_home = env::var("HOME").context("HOME environment variable is not set")?;
        Ok(Self {
            home: PathBuf::from(user_home).join(".wk3s"),
        })
    }

    pub fn from_home(home: impl Into<PathBuf>) -> Self {
        Self { home: home.into() }
    }

    pub fn ensure_dirs(&self) -> Result<()> {
        fs::create_dir_all(&self.home)
            .with_context(|| format!("failed to create {}", self.home.display()))?;
        fs::create_dir_all(self.gateway_dir())
            .with_context(|| format!("failed to create {}", self.gateway_dir().display()))?;
        fs::create_dir_all(self.namespaces_dir())
            .with_context(|| format!("failed to create {}", self.namespaces_dir().display()))?;
        Ok(())
    }

    pub fn config_json_path(&self) -> PathBuf {
        self.home.join("config.json")
    }

    pub fn load_user_config(&self) -> Wk3sUserConfig {
        let p = self.config_json_path();
        if let Ok(raw) = fs::read_to_string(p) {
            if let Ok(cfg) = serde_json::from_str::<Wk3sUserConfig>(&raw) {
                return cfg;
            }
        }
        Wk3sUserConfig::default()
    }

    pub fn resolve_services_dir(&self) -> PathBuf {
        if let Ok(custom) = env::var("WK3S_SERVICES_DIR") {
            let trimmed = custom.trim();
            if !trimmed.is_empty() {
                return lexical_normalize(Path::new(trimmed));
            }
        }
        let user_cfg = self.load_user_config();
        if let Some(dir) = user_cfg.services_dir {
            let trimmed = dir.trim();
            if !trimmed.is_empty() {
                return lexical_normalize(Path::new(trimmed));
            }
        }
        if let Ok(user_home) = env::var("HOME") {
            let trimmed = user_home.trim();
            if !trimmed.is_empty() {
                return PathBuf::from(trimmed).join("services");
            }
        }
        PathBuf::from("services")
    }

    pub fn load_workspace_config(&self) -> ClusterWorkspaceConfig {
        let services_dir = self.resolve_services_dir();
        let cluster_yaml = services_dir.join("cluster.yaml");
        if let Ok(raw) = fs::read_to_string(cluster_yaml) {
            if let Ok(cfg) = serde_yaml::from_str::<ClusterWorkspaceConfig>(&raw) {
                return cfg;
            }
        }
        ClusterWorkspaceConfig::default()
    }

    pub fn resolve_scan_dirs(&self) -> Vec<PathBuf> {
        if let Ok(custom) = env::var("WK3S_SCAN_DIRS") {
            let dirs: Vec<PathBuf> = env::split_paths(&custom)
                .filter(|p| !p.as_os_str().is_empty())
                .collect();
            if !dirs.is_empty() {
                return dirs;
            }
        }
        let ws = self.load_workspace_config();
        if !ws.scan_dirs.is_empty() {
            return ws
                .scan_dirs
                .iter()
                .map(|s| PathBuf::from(s.trim()))
                .filter(|p| !p.as_os_str().is_empty())
                .collect();
        }
        Vec::new()
    }

    pub fn resolve_exclude_scan_patterns(&self) -> Vec<String> {
        if let Ok(custom) = env::var("WK3S_EXCLUDE_SCAN_PATTERNS") {
            let patterns: Vec<String> = custom
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
            if !patterns.is_empty() {
                return patterns;
            }
        }
        self.load_workspace_config()
            .exclude_scan_patterns
            .into_iter()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect()
    }

    pub fn socket_path(&self) -> PathBuf {
        self.home.join("wk3s.sock")
    }

    pub fn daemon_pid_path(&self) -> PathBuf {
        self.home.join("daemon.pid")
    }

    pub fn daemon_log_path(&self) -> PathBuf {
        self.home.join("daemon.log")
    }

    pub fn state_path(&self) -> PathBuf {
        self.home.join("state.json")
    }

    pub fn gateway_dir(&self) -> PathBuf {
        self.home.join("gateway")
    }

    pub fn caddyfile_path(&self) -> PathBuf {
        self.gateway_dir().join("Caddyfile")
    }

    pub fn port80_snippet_path(&self) -> PathBuf {
        self.gateway_dir().join("port80-system-caddy.snippet")
    }

    pub fn caddy_log_path(&self) -> PathBuf {
        self.gateway_dir().join("caddy.log")
    }

    pub fn namespaces_dir(&self) -> PathBuf {
        self.home.join("namespaces")
    }

    pub fn deployment_dir(&self, namespace: &str, name: &str) -> PathBuf {
        self.namespaces_dir()
            .join(namespace)
            .join("deployments")
            .join(name)
    }

    pub fn deployment_spin_toml(&self, namespace: &str, name: &str) -> PathBuf {
        self.deployment_dir(namespace, name).join("spin.toml")
    }

    pub fn deployment_state_dir(&self, namespace: &str, name: &str) -> PathBuf {
        self.deployment_dir(namespace, name).join("state")
    }

    pub fn deployment_logs_dir(&self, namespace: &str, name: &str) -> PathBuf {
        self.deployment_dir(namespace, name).join("logs")
    }

    pub fn deployment_log_file(&self, namespace: &str, name: &str) -> PathBuf {
        self.deployment_dir(namespace, name).join("workload.log")
    }

    pub fn statefulset_dir(&self, namespace: &str, name: &str) -> PathBuf {
        self.namespaces_dir()
            .join(namespace)
            .join("statefulsets")
            .join(name)
    }

    pub fn statefulset_log_file(&self, namespace: &str, name: &str) -> PathBuf {
        self.statefulset_dir(namespace, name).join("workload.log")
    }
}

/// Resolve a possibly-relative path against `manifest_parent_dir`, normalizing `.` / `..`
/// and canonicalizing any existing directory ancestor on disk so non-existent targets
/// (e.g. `./data/wk3s-app.redb` or `./build/app.wasm` prior to build) resolve cleanly.
pub fn resolve_manifest_path(manifest_parent_dir: &Path, raw: &str) -> Result<PathBuf> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("manifest path cannot be empty");
    }
    let candidate = Path::new(trimmed);
    let joined = if candidate.is_absolute() {
        candidate.to_path_buf()
    } else {
        let base = if manifest_parent_dir.exists() {
            fs::canonicalize(manifest_parent_dir)
                .unwrap_or_else(|_| manifest_parent_dir.to_path_buf())
        } else if manifest_parent_dir.is_absolute() {
            manifest_parent_dir.to_path_buf()
        } else {
            env::current_dir()
                .context("failed to read current working directory")?
                .join(manifest_parent_dir)
        };
        base.join(candidate)
    };

    let normalized = lexical_normalize(&joined);
    if normalized.exists() {
        return Ok(fs::canonicalize(&normalized).unwrap_or(normalized));
    }

    // Canonicalize the deepest existing ancestor and re-attach non-existent tail segments.
    let mut existing = normalized.as_path();
    let mut tail_segments = Vec::new();
    while !existing.exists() {
        if let Some(name) = existing.file_name() {
            tail_segments.push(name.to_os_string());
        }
        match existing.parent() {
            Some(parent) if parent != existing => existing = parent,
            _ => break,
        }
    }
    if existing.exists() {
        if let Ok(mut canon) = fs::canonicalize(existing) {
            for seg in tail_segments.into_iter().rev() {
                canon.push(seg);
            }
            return Ok(canon);
        }
    }
    Ok(normalized)
}

pub fn canonicalize_or_normalize(path: &Path) -> PathBuf {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("."))
            .join(path)
    };
    if abs.exists() {
        fs::canonicalize(&abs).unwrap_or_else(|_| lexical_normalize(&abs))
    } else {
        resolve_manifest_path(Path::new("/"), &abs.to_string_lossy())
            .unwrap_or_else(|_| lexical_normalize(&abs))
    }
}

pub fn lexical_normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::Prefix(p) => out.push(p.as_os_str()),
            Component::RootDir => out.push(comp.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                if !out.pop() {
                    out.push("..");
                }
            }
            Component::Normal(c) => out.push(c),
        }
    }
    out
}

pub fn find_binary(binary_name: &str, env_override: &str) -> Result<PathBuf> {
    if let Ok(val) = env::var(env_override) {
        let p = PathBuf::from(val.trim());
        if is_executable_file(&p) {
            return Ok(p);
        }
        bail!(
            "{}={} does not point to an executable binary",
            env_override,
            p.display()
        );
    }

    let mut search_dirs: Vec<PathBuf> = Vec::new();
    if let Ok(path_var) = env::var("PATH") {
        search_dirs.extend(env::split_paths(&path_var));
    }
    if let Ok(home) = env::var("HOME") {
        let home_path = PathBuf::from(home);
        search_dirs.push(home_path.join(".local/bin"));
        search_dirs.push(home_path.join(".cargo/bin"));
    }
    search_dirs.push(PathBuf::from("/opt/homebrew/bin"));
    search_dirs.push(PathBuf::from("/usr/local/bin"));
    search_dirs.push(PathBuf::from("/usr/bin"));

    for dir in search_dirs {
        let candidate = dir.join(binary_name);
        if is_executable_file(&candidate) {
            return Ok(candidate);
        }
    }

    bail!(
        "required binary '{}' not found in PATH, ~/.local/bin, ~/.cargo/bin, or /opt/homebrew/bin (override with {})",
        binary_name,
        env_override
    )
}

fn is_executable_file(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    match fs::metadata(path) {
        Ok(meta) => meta.is_file() && (meta.permissions().mode() & 0o111 != 0),
        Err(_) => false,
    }
}

pub fn sha256_bytes(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

pub fn sha256_file(path: &Path) -> Result<String> {
    let bytes = fs::read(path)
        .with_context(|| format!("failed to read file for sha256: {}", path.display()))?;
    Ok(sha256_bytes(&bytes))
}

pub fn now_rfc3339() -> String {
    Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

pub fn format_age(rfc3339: &str) -> String {
    let Ok(parsed) = DateTime::parse_from_rfc3339(rfc3339) else {
        return "-".to_string();
    };
    let delta = Utc::now().signed_duration_since(parsed.with_timezone(&Utc));
    let secs = delta.num_seconds().max(0);
    if secs < 60 {
        format!("{}s", secs)
    } else if secs < 3600 {
        let m = secs / 60;
        let s = secs % 60;
        if s == 0 {
            format!("{}m", m)
        } else {
            format!("{}m{}s", m, s)
        }
    } else if secs < 86400 {
        let h = secs / 3600;
        let m = (secs % 3600) / 60;
        if m == 0 {
            format!("{}h", h)
        } else {
            format!("{}h{}m", h, m)
        }
    } else {
        format!("{}d", secs / 86400)
    }
}
