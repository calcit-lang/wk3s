use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{self, OpenOptions};
use std::net::TcpListener;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use chrono::{DateTime, Utc};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::signal::unix::{signal, SignalKind};
use tokio::sync::{Mutex, Notify};

use crate::caddy::render_gateway_configs;
use crate::console::spawn_console_http_server;
use crate::cron::CronSchedule;
use crate::http_client::send_loopback_http;
use crate::ipc::{ActionReport, DaemonRequest, DaemonResponse};
use crate::model::{
    compute_crash_backoff_secs, load_manifests_from_path_with_sources, next_crash_backoff_state,
    ns_key, render_spin_toml, split_ns_key, validate_ingress, ClusterState, CronJobResource,
    CronJobState, DeploymentResource, DeploymentState, IngressResource, IngressState,
    ManifestResource, NamespaceState, ProvenancedResource, ResourceRef, ServiceResource,
    ServiceState, StatefulSetResource, StatefulSetState, DEFAULT_NAMESPACE,
    HEALTHY_UPTIME_RESET_MS,
};
use crate::paths::{
    find_binary, now_rfc3339, set_file_mode_0600, sha256_bytes, sha256_file, write_private_file,
    Wk3sPaths, DEFAULT_CONSOLE_HOST, DEFAULT_CONSOLE_PORT,
};
use crate::sync::{
    compute_sync_status, export_all_to_services_dir, export_namespace_to_services_dir,
    import_discovered_project, manifests_dir_for, SyncStatusReport,
};

const DEPLOYMENT_PORT_START: u16 = 30000;
const DEPLOYMENT_PORT_END: u16 = 30999;
const STATEFULSET_PORT_START: u16 = 31000;
const STATEFULSET_PORT_END: u16 = 31999;

pub const MAX_LOG_FILE_BYTES: u64 = 20 * 1024 * 1024;
pub const MAX_PRE_MIGRATE_BACKUPS: usize = 5;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct UnionidBackupEntry {
    pub filename: String,
    pub size_bytes: u64,
    pub modified_at: String,
    pub db_name: String,
    pub stateful_set: String,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct UnionidDatabaseTarget {
    pub stateful_set: String,
    pub db_name: String,
    pub db_path: String,
    pub db_exists: bool,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct UnionidBackupsListing {
    pub namespace: String,
    pub has_unionid: bool,
    pub databases: Vec<UnionidDatabaseTarget>,
    pub backups: Vec<UnionidBackupEntry>,
}

pub struct DaemonController {
    pub paths: Wk3sPaths,
    pub state: ClusterState,
    children: HashMap<u32, Child>,
    supervisor_ticks: u64,
    gateway_managed: bool,
}

impl DaemonController {
    pub fn load_or_init(paths: Wk3sPaths, gateway_port_override: Option<u16>) -> Result<Self> {
        paths.ensure_dirs()?;
        let ws_cfg = paths.load_workspace_config();
        let user_cfg = paths.load_user_config();

        let mut state: ClusterState = if paths.state_path().exists() {
            let raw = fs::read_to_string(paths.state_path())
                .with_context(|| format!("failed to read {}", paths.state_path().display()))?;
            serde_json::from_str(&raw).unwrap_or_default()
        } else {
            ClusterState::default()
        };

        if let Some(port) = gateway_port_override.or(ws_cfg.gateway_port) {
            state.gateway_port = port;
        }
        if let Some(chost) = ws_cfg
            .console_host
            .or(user_cfg.console_host)
            .filter(|s| !s.trim().is_empty())
        {
            state.console_host = chost;
        } else if state.console_host.trim().is_empty() {
            state.console_host = DEFAULT_CONSOLE_HOST.to_string();
        }

        if let Ok(cport_env) = std::env::var("WK3S_CONSOLE_PORT") {
            if let Ok(p) = cport_env.trim().parse::<u16>() {
                state.console_port = p;
            }
        } else if let Some(cport) = ws_cfg.management_port.or(user_cfg.console_port) {
            state.console_port = cport;
        } else if state.console_port == 0 {
            state.console_port = DEFAULT_CONSOLE_PORT;
        }

        if let Ok(admin_override) = std::env::var("WK3S_CADDY_ADMIN_ADDR") {
            if !admin_override.trim().is_empty() {
                state.caddy_admin_addr = admin_override;
            }
        }
        state.ensure_namespace(DEFAULT_NAMESPACE);
        state.started_at = now_rfc3339();

        let controller = Self {
            paths,
            state,
            children: HashMap::new(),
            supervisor_ticks: 0,
            gateway_managed: false,
        };
        controller.save_state()?;
        Ok(controller)
    }

    pub fn services_dir(&self) -> PathBuf {
        self.paths.resolve_services_dir()
    }

    pub fn scan_dirs(&self) -> Vec<PathBuf> {
        self.paths.resolve_scan_dirs()
    }

    pub fn compute_live_sync_status(&mut self) -> SyncStatusReport {
        self.refresh_live_statuses();
        let sdir = self.services_dir();
        let scan = self.scan_dirs();
        let excludes = self.paths.resolve_exclude_scan_patterns();
        compute_sync_status(&self.state, &sdir, &scan, &excludes)
    }

    pub fn save_state(&self) -> Result<()> {
        let json = serde_json::to_string_pretty(&self.state)?;
        write_private_file(&self.paths.state_path(), json.as_bytes())?;
        Ok(())
    }

    fn is_pid_alive(&mut self, pid: u32) -> bool {
        if let Some(child) = self.children.get_mut(&pid) {
            match child.try_wait() {
                Ok(Some(_status)) => {
                    self.children.remove(&pid);
                    return false;
                }
                Ok(None) => return true,
                Err(_) => {
                    self.children.remove(&pid);
                    return false;
                }
            }
        }
        let rc = unsafe { libc::kill(pid as i32, 0) };
        rc == 0
    }

    fn stop_pid(&mut self, pid: u32, label: &str) {
        if !self.is_pid_alive(pid) {
            self.children.remove(&pid);
            return;
        }
        eprintln!("[wk3s-daemon] sending SIGTERM to {} (pid={})", label, pid);
        unsafe {
            let _ = libc::kill(-(pid as i32), libc::SIGTERM);
            let _ = libc::kill(pid as i32, libc::SIGTERM);
        }

        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if !self.is_pid_alive(pid) {
                self.children.remove(&pid);
                return;
            }
            std::thread::sleep(Duration::from_millis(40));
        }

        eprintln!(
            "[wk3s-daemon] {} (pid={}) did not exit within 5s; sending SIGKILL",
            label, pid
        );
        unsafe {
            let _ = libc::kill(-(pid as i32), libc::SIGKILL);
            let _ = libc::kill(pid as i32, libc::SIGKILL);
        }
        if let Some(mut child) = self.children.remove(&pid) {
            let _ = child.wait();
        }
    }

    fn allocate_port(
        &mut self,
        existing_port: Option<u16>,
        own_pid: Option<u32>,
        range_start: u16,
        range_end: u16,
    ) -> Result<u16> {
        self.allocate_port_excluding(existing_port, own_pid, None, range_start, range_end)
    }

    fn allocate_port_excluding(
        &mut self,
        existing_port: Option<u16>,
        own_pid: Option<u32>,
        exclude_port: Option<u16>,
        range_start: u16,
        range_end: u16,
    ) -> Result<u16> {
        if let Some(port) = existing_port {
            if Some(port) != exclude_port
                && port >= range_start
                && port <= range_end
                && port != self.state.console_port
            {
                let own_alive = own_pid.map(|p| self.is_pid_alive(p)).unwrap_or(false);
                if own_alive || port_is_free(port) {
                    return Ok(port);
                }
            }
        }

        let used = self.state.used_ports();
        for candidate in range_start..=range_end {
            if Some(candidate) == exclude_port || used.contains(&candidate) {
                continue;
            }
            if port_is_free(candidate) {
                return Ok(candidate);
            }
        }
        bail!(
            "no free loopback TCP ports available in range {}..={}",
            range_start,
            range_end
        )
    }

    pub async fn bootstrap_on_startup(&mut self) -> Result<()> {
        self.gateway_managed = true;
        self.reconcile_caddy_gateway(true).await?;

        let sts_keys: Vec<String> = self.state.stateful_sets.keys().cloned().collect();
        for key in sts_keys {
            if let Some(existing) = self.state.stateful_sets.get(&key).cloned() {
                let desired = existing.resource.spec.effective_replicas();
                let alive = existing.pid.map(|p| self.is_pid_alive(p)).unwrap_or(false);
                if desired == 0 || !alive {
                    if let Err(err) = self
                        .reconcile_single_statefulset(
                            existing.resource,
                            existing.applied_from_path,
                            false,
                            true,
                            true,
                        )
                        .await
                    {
                        eprintln!(
                            "[wk3s-daemon] failed resuming StatefulSet {}: {:#}",
                            key, err
                        );
                    }
                }
            }
        }

        let dep_keys: Vec<String> = self.state.deployments.keys().cloned().collect();
        for key in dep_keys {
            if let Some(existing) = self.state.deployments.get(&key).cloned() {
                let desired = existing.resource.spec.effective_replicas();
                let alive = existing.pid.map(|p| self.is_pid_alive(p)).unwrap_or(false);
                if desired == 0 || !alive {
                    if let Err(err) = self
                        .reconcile_single_deployment(
                            existing.resource,
                            existing.applied_from_path,
                            false,
                            true,
                            true,
                        )
                        .await
                    {
                        eprintln!(
                            "[wk3s-daemon] failed resuming Deployment {}: {:#}",
                            key, err
                        );
                    }
                }
            }
        }

        self.refresh_all_service_bindings();
        self.reconcile_caddy_gateway(false).await?;
        self.save_state()?;
        Ok(())
    }

    pub async fn reconcile_caddy_gateway(&mut self, force_reload: bool) -> Result<()> {
        let caddy_bin = find_binary("caddy", "WK3S_CADDY_BIN")?;
        let rendered = render_gateway_configs(&self.state)?;

        let caddyfile_path = self.paths.caddyfile_path();
        let snippet_path = self.paths.port80_snippet_path();

        let prev_caddyfile = fs::read_to_string(&caddyfile_path).unwrap_or_default();
        let caddy_alive = self
            .state
            .caddy_pid
            .map(|p| self.is_pid_alive(p))
            .unwrap_or(false);

        if caddy_alive && !force_reload && prev_caddyfile == rendered.caddyfile {
            return Ok(());
        }

        fs::write(&caddyfile_path, &rendered.caddyfile)
            .with_context(|| format!("failed to write {}", caddyfile_path.display()))?;
        fs::write(&snippet_path, &rendered.port80_snippet)
            .with_context(|| format!("failed to write {}", snippet_path.display()))?;

        // 1. Validate generated Caddyfile before starting/reloading.
        let validate_out = Command::new(&caddy_bin)
            .args([
                "validate",
                "--config",
                &caddyfile_path.to_string_lossy(),
                "--adapter",
                "caddyfile",
            ])
            .output()
            .context("failed to execute 'caddy validate'")?;
        if !validate_out.status.success() {
            bail!(
                "caddy validate failed:\n{}{}",
                String::from_utf8_lossy(&validate_out.stdout),
                String::from_utf8_lossy(&validate_out.stderr)
            );
        }

        if caddy_alive {
            let reload_out = Command::new(&caddy_bin)
                .args([
                    "reload",
                    "--config",
                    &caddyfile_path.to_string_lossy(),
                    "--adapter",
                    "caddyfile",
                    "--address",
                    &self.state.caddy_admin_addr,
                ])
                .output()
                .context("failed to execute 'caddy reload'")?;
            if reload_out.status.success() {
                return Ok(());
            }
            eprintln!(
                "[wk3s-daemon] caddy reload returned non-zero ({}), restarting caddy process",
                String::from_utf8_lossy(&reload_out.stderr).trim()
            );
            if let Some(pid) = self.state.caddy_pid.take() {
                self.stop_pid(pid, "caddy");
            }
        }

        // 2. Spawn fresh Caddy gateway process.
        let log_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.paths.caddy_log_path())
            .with_context(|| format!("failed to open {}", self.paths.caddy_log_path().display()))?;
        let log_err = log_file.try_clone()?;

        let mut cmd = Command::new(&caddy_bin);
        cmd.args([
            "run",
            "--config",
            &caddyfile_path.to_string_lossy(),
            "--adapter",
            "caddyfile",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::from(log_file))
        .stderr(Stdio::from(log_err))
        .process_group(0);

        let child = cmd.spawn().context("failed to spawn 'caddy run'")?;
        let pid = child.id();
        self.children.insert(pid, child);
        self.state.caddy_pid = Some(pid);

        let deadline = Instant::now() + Duration::from_secs(6);
        while Instant::now() < deadline {
            if !self.is_pid_alive(pid) {
                let tail = read_tail_lines(&self.paths.caddy_log_path(), 30);
                bail!("caddy exited prematurely during startup:\n{}", tail);
            }
            if tokio::net::TcpStream::connect(("127.0.0.1", self.state.gateway_port))
                .await
                .is_ok()
            {
                self.save_state()?;
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(60)).await;
        }

        bail!(
            "timed out waiting for Caddy Ingress Gateway on 127.0.0.1:{}",
            self.state.gateway_port
        )
    }

    pub async fn apply_resources(
        &mut self,
        items: Vec<ProvenancedResource>,
        build: bool,
        restart: bool,
    ) -> Result<ActionReport> {
        let mut lines = Vec::new();

        // Phase 1: Namespaces, ConfigMaps, Secrets
        for item in &items {
            let src = item.source_path.as_deref();
            match &item.resource {
                ManifestResource::Namespace(ns) => {
                    let existed = self.state.namespaces.contains_key(&ns.metadata.name);
                    self.state.ensure_namespace(&ns.metadata.name);
                    if let Some(entry) = self.state.namespaces.get_mut(&ns.metadata.name) {
                        if !ns.metadata.labels.is_empty() {
                            entry.labels = ns.metadata.labels.clone();
                        }
                        if !ns.metadata.annotations.is_empty() {
                            entry.annotations = ns.metadata.annotations.clone();
                        }
                        if let Some(s) = src {
                            entry.applied_from_path = Some(s.to_string());
                        }
                    }
                    lines.push(format!(
                        "namespace/{} {}",
                        ns.metadata.name,
                        if existed { "configured" } else { "created" }
                    ));
                }
                ManifestResource::ConfigMap(cm) => {
                    let ns = cm.metadata.effective_namespace();
                    self.state.record_namespace_source(ns, src);
                    let key = ns_key(ns, &cm.metadata.name);
                    let existed = self.state.config_maps.contains_key(&key);
                    self.state.config_maps.insert(key.clone(), cm.clone());
                    if let Some(s) = src {
                        self.state.config_map_sources.insert(key, s.to_string());
                    }
                    lines.push(format!(
                        "configmap/{} {}",
                        cm.metadata.name,
                        if existed { "configured" } else { "created" }
                    ));
                }
                ManifestResource::Secret(sec) => {
                    let ns = sec.metadata.effective_namespace();
                    self.state.record_namespace_source(ns, src);
                    let key = ns_key(ns, &sec.metadata.name);
                    let existed = self.state.secrets.contains_key(&key);
                    self.state.secrets.insert(key.clone(), sec.clone());
                    if let Some(s) = src {
                        self.state.secret_sources.insert(key, s.to_string());
                    }
                    lines.push(format!(
                        "secret/{} {}",
                        sec.metadata.name,
                        if existed { "configured" } else { "created" }
                    ));
                }
                _ => {}
            }
        }

        // Phase 2: Pre-allocate ports & pre-register Services
        let mut incoming_sts: Vec<(StatefulSetResource, Option<String>)> = Vec::new();
        let mut incoming_deps: Vec<(DeploymentResource, Option<String>)> = Vec::new();
        let mut incoming_svcs: Vec<(ServiceResource, Option<String>)> = Vec::new();
        let mut incoming_ings: Vec<(IngressResource, Option<String>)> = Vec::new();
        let mut incoming_cjs: Vec<(CronJobResource, Option<String>)> = Vec::new();

        for item in items {
            let src = item.source_path;
            match item.resource {
                ManifestResource::StatefulSet(sts) => incoming_sts.push((sts, src)),
                ManifestResource::Deployment(dep) => incoming_deps.push((dep, src)),
                ManifestResource::Service(svc) => incoming_svcs.push((svc, src)),
                ManifestResource::Ingress(ing) => incoming_ings.push((ing, src)),
                ManifestResource::CronJob(cj) => incoming_cjs.push((cj, src)),
                _ => {}
            }
        }

        for (sts, src) in &incoming_sts {
            let ns = sts.metadata.effective_namespace();
            self.state.record_namespace_source(ns, src.as_deref());
            let key = ns_key(ns, &sts.metadata.name);
            if !self.state.stateful_sets.contains_key(&key) {
                let port =
                    self.allocate_port(None, None, STATEFULSET_PORT_START, STATEFULSET_PORT_END)?;
                let now = now_rfc3339();
                self.state.stateful_sets.insert(
                    key,
                    StatefulSetState {
                        resource: sts.clone(),
                        port,
                        pid: None,
                        status: "Pending".to_string(),
                        fingerprint: String::new(),
                        restarts: 0,
                        consecutive_failures: 0,
                        next_retry_at_ms: None,
                        last_started_at_ms: None,
                        created_at: now.clone(),
                        updated_at: now,
                        applied_from_path: src.clone(),
                    },
                );
            } else if let Some(entry) = self.state.stateful_sets.get_mut(&key) {
                entry.consecutive_failures = 0;
                entry.next_retry_at_ms = None;
            }
        }

        for (dep, src) in &incoming_deps {
            let ns = dep.metadata.effective_namespace();
            self.state.record_namespace_source(ns, src.as_deref());
            let key = ns_key(ns, &dep.metadata.name);
            if !self.state.deployments.contains_key(&key) {
                let port =
                    self.allocate_port(None, None, DEPLOYMENT_PORT_START, DEPLOYMENT_PORT_END)?;
                let now = now_rfc3339();
                self.state.deployments.insert(
                    key,
                    DeploymentState {
                        resource: dep.clone(),
                        port,
                        pid: None,
                        status: "Pending".to_string(),
                        wasm_sha256: String::new(),
                        fingerprint: String::new(),
                        resolved_upstreams: String::new(),
                        restarts: 0,
                        consecutive_failures: 0,
                        next_retry_at_ms: None,
                        last_started_at_ms: None,
                        created_at: now.clone(),
                        updated_at: now,
                        applied_from_path: src.clone(),
                    },
                );
            } else if let Some(entry) = self.state.deployments.get_mut(&key) {
                entry.consecutive_failures = 0;
                entry.next_retry_at_ms = None;
            }
        }

        for (svc, src) in &incoming_svcs {
            let ns = svc.metadata.effective_namespace();
            self.state.record_namespace_source(ns, src.as_deref());
            let key = ns_key(ns, &svc.metadata.name);
            let existed = self.state.services.contains_key(&key);
            let (target_kind, target_workload, target_port) =
                self.state.find_workload_for_service(ns, &svc.spec)?;
            let prev = self.state.services.get(&key);
            let created_at = prev
                .map(|s| s.created_at.clone())
                .unwrap_or_else(now_rfc3339);
            let applied_from_path = src
                .clone()
                .or_else(|| prev.and_then(|p| p.applied_from_path.clone()));
            self.state.services.insert(
                key,
                ServiceState {
                    resource: svc.clone(),
                    target_kind,
                    target_workload,
                    target_port,
                    created_at,
                    applied_from_path,
                },
            );
            lines.push(format!(
                "service/{} {}",
                svc.metadata.name,
                if existed { "configured" } else { "created" }
            ));
        }

        // Phase 3: Reconcile StatefulSets first
        for (sts, src) in incoming_sts {
            let name = sts.metadata.name.clone();
            let action = self
                .reconcile_single_statefulset(sts, src, build, restart, true)
                .await?;
            lines.push(format!("statefulset.apps/{} {}", name, action));
        }

        self.refresh_all_service_bindings();

        // Phase 4: Reconcile Deployments
        for (dep, src) in incoming_deps {
            let name = dep.metadata.name.clone();
            let action = self
                .reconcile_single_deployment(dep, src, build, restart, true)
                .await?;
            lines.push(format!("deployment.apps/{} {}", name, action));
        }

        self.refresh_all_service_bindings();

        // Phase 5: Reconcile Ingresses & reload Caddy (also reloads if replicas 0<->1 changed routes)
        for (ing, src) in incoming_ings {
            let ns = ing.metadata.effective_namespace();
            self.state.record_namespace_source(ns, src.as_deref());
            let key = ns_key(ns, &ing.metadata.name);
            let existed = self.state.ingresses.contains_key(&key);
            let prev = self.state.ingresses.get(&key);
            let created_at = prev
                .map(|i| i.created_at.clone())
                .unwrap_or_else(now_rfc3339);
            let applied_from_path = src
                .clone()
                .or_else(|| prev.and_then(|p| p.applied_from_path.clone()));
            self.state.ingresses.insert(
                key,
                IngressState {
                    resource: ing.clone(),
                    created_at,
                    updated_at: now_rfc3339(),
                    applied_from_path,
                },
            );
            lines.push(format!(
                "ingress.networking.k8s.io/{} {}",
                ing.metadata.name,
                if existed { "configured" } else { "created" }
            ));
        }
        self.reconcile_caddy_gateway(false).await?;

        // Phase 6: Reconcile CronJobs
        for (cj, src) in incoming_cjs {
            let ns = cj.metadata.effective_namespace();
            self.state.record_namespace_source(ns, src.as_deref());
            let key = ns_key(ns, &cj.metadata.name);
            let trig = cj.spec.effective_trigger()?;
            let _ = self.state.resolve_service_target_port(ns, &trig.service)?;
            for hdr_val in trig.headers.values() {
                let _ = self.state.resolve_header_value(ns, hdr_val)?;
            }

            let existed = self.state.cron_jobs.contains_key(&key);
            let prev = self.state.cron_jobs.get(&key).cloned();
            let applied_from_path =
                src.or_else(|| prev.as_ref().and_then(|p| p.applied_from_path.clone()));
            self.state.cron_jobs.insert(
                key,
                CronJobState {
                    resource: cj.clone(),
                    created_at: prev
                        .as_ref()
                        .map(|p| p.created_at.clone())
                        .unwrap_or_else(now_rfc3339),
                    last_schedule_time: prev.as_ref().and_then(|p| p.last_schedule_time.clone()),
                    last_status: prev.as_ref().and_then(|p| p.last_status.clone()),
                    run_count: prev.as_ref().map(|p| p.run_count).unwrap_or(0),
                    applied_from_path,
                },
            );
            lines.push(format!(
                "cronjob.batch/{} {}",
                cj.metadata.name,
                if existed { "configured" } else { "created" }
            ));
        }

        self.save_state()?;
        Ok(ActionReport { lines })
    }

    // ========================================================================
    // Interactive Management Mutations (CLI & Web Console API)
    // ========================================================================

    pub async fn scale_workload(
        &mut self,
        namespace: &str,
        kind: &str,
        name: &str,
        replicas: u32,
        auto_sync: bool,
    ) -> Result<ActionReport> {
        if replicas > 1 {
            bail!("replicas must be 0 or 1 (got {})", replicas);
        }
        let mut lines = Vec::new();
        let key = ns_key(namespace, name);
        let norm_kind = kind.trim().to_ascii_lowercase();

        if norm_kind == "statefulset" || norm_kind == "sts" {
            let existing = self
                .state
                .stateful_sets
                .get(&key)
                .cloned()
                .with_context(|| format!("StatefulSet '{}' not found", key))?;
            if let Some(entry) = self.state.stateful_sets.get_mut(&key) {
                entry.consecutive_failures = 0;
                entry.next_retry_at_ms = None;
            }
            let mut updated_res = existing.resource;
            updated_res.spec.replicas = Some(replicas);
            let act = self
                .reconcile_single_statefulset(
                    updated_res,
                    existing.applied_from_path,
                    false,
                    false,
                    true,
                )
                .await?;
            lines.push(format!(
                "statefulset.apps/{} scaled to replicas={} ({})",
                name, replicas, act
            ));
        } else {
            let existing = self
                .state
                .deployments
                .get(&key)
                .cloned()
                .with_context(|| format!("Deployment '{}' not found", key))?;
            if let Some(entry) = self.state.deployments.get_mut(&key) {
                entry.consecutive_failures = 0;
                entry.next_retry_at_ms = None;
            }

            // If scaling a Deployment to 1, ensure any StatefulSet upstream in the same namespace is also started!
            if replicas == 1 {
                for up in &existing.resource.spec.upstreams {
                    if let Ok(target) = self.state.resolve_service_target(namespace, &up.service) {
                        if target.target_kind == "StatefulSet" && target.desired_replicas == 0 {
                            let sts_key = ns_key(namespace, &target.target_workload);
                            if let Some(sts_st) = self.state.stateful_sets.get(&sts_key).cloned() {
                                if let Some(entry) = self.state.stateful_sets.get_mut(&sts_key) {
                                    entry.consecutive_failures = 0;
                                    entry.next_retry_at_ms = None;
                                }
                                let mut sts_res = sts_st.resource;
                                sts_res.spec.replicas = Some(1);
                                let _ = self
                                    .reconcile_single_statefulset(
                                        sts_res,
                                        sts_st.applied_from_path,
                                        false,
                                        false,
                                        true,
                                    )
                                    .await?;
                                lines.push(format!(
                                    "statefulset.apps/{} auto-started for upstream '{}'",
                                    target.target_workload, up.name
                                ));
                            }
                        }
                    }
                }
            }

            let mut updated_res = existing.resource;
            updated_res.spec.replicas = Some(replicas);
            let act = self
                .reconcile_single_deployment(
                    updated_res,
                    existing.applied_from_path,
                    false,
                    false,
                    true,
                )
                .await?;
            lines.push(format!(
                "deployment.apps/{} scaled to replicas={} ({})",
                name, replicas, act
            ));
        }

        self.refresh_all_service_bindings();
        if self.gateway_managed || self.state.caddy_pid.is_some() {
            self.reconcile_caddy_gateway(false).await?;
        }

        if auto_sync {
            let sdir = self.services_dir();
            let exported = export_namespace_to_services_dir(&mut self.state, &sdir, namespace)?;
            lines.push(format!("synced manifest -> {}", exported.path));
        }
        self.save_state()?;
        Ok(ActionReport { lines })
    }

    pub async fn restart_workload(
        &mut self,
        namespace: &str,
        kind: &str,
        name: &str,
        build: bool,
    ) -> Result<ActionReport> {
        let mut lines = Vec::new();
        let key = ns_key(namespace, name);
        let norm_kind = kind.trim().to_ascii_lowercase();

        if norm_kind == "statefulset" || norm_kind == "sts" {
            let existing = self
                .state
                .stateful_sets
                .get(&key)
                .cloned()
                .with_context(|| format!("StatefulSet '{}' not found", key))?;
            if let Some(entry) = self.state.stateful_sets.get_mut(&key) {
                entry.consecutive_failures = 0;
                entry.next_retry_at_ms = None;
            }
            let mut res = existing.resource;
            if res.spec.effective_replicas() == 0 {
                res.spec.replicas = Some(1);
            }
            let act = self
                .reconcile_single_statefulset(res, existing.applied_from_path, build, true, true)
                .await?;
            lines.push(format!("statefulset.apps/{} restarted ({})", name, act));
        } else {
            let existing = self
                .state
                .deployments
                .get(&key)
                .cloned()
                .with_context(|| format!("Deployment '{}' not found", key))?;
            if let Some(entry) = self.state.deployments.get_mut(&key) {
                entry.consecutive_failures = 0;
                entry.next_retry_at_ms = None;
            }
            let mut res = existing.resource;
            if res.spec.effective_replicas() == 0 && !build {
                res.spec.replicas = Some(1);
            }
            let act = self
                .reconcile_single_deployment(res, existing.applied_from_path, build, true, true)
                .await?;
            lines.push(format!(
                "deployment.apps/{} {} ({})",
                name,
                if build {
                    "rebuilt & reconciled"
                } else {
                    "restarted"
                },
                act
            ));
        }

        self.refresh_all_service_bindings();
        if self.gateway_managed || self.state.caddy_pid.is_some() {
            self.reconcile_caddy_gateway(false).await?;
        }
        self.save_state()?;
        Ok(ActionReport { lines })
    }

    pub async fn update_ingress_host(
        &mut self,
        namespace: &str,
        ingress_name: &str,
        old_host: Option<&str>,
        new_host: &str,
        auto_sync: bool,
    ) -> Result<ActionReport> {
        let cleaned = new_host
            .trim()
            .trim_start_matches("http://")
            .trim_start_matches("https://")
            .split('/')
            .next()
            .unwrap_or("")
            .split(':')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        if cleaned.is_empty() || cleaned.contains(' ') {
            bail!("invalid hostname '{}'", new_host);
        }

        let key = ns_key(namespace, ingress_name);
        let mut ing_state = self
            .state
            .ingresses
            .get(&key)
            .cloned()
            .with_context(|| format!("Ingress '{}' not found", key))?;

        let mut matched = false;
        if let Some(old) = old_host.filter(|s| !s.trim().is_empty()) {
            for rule in &mut ing_state.resource.spec.rules {
                if rule.host.eq_ignore_ascii_case(old.trim()) {
                    rule.host = cleaned.clone();
                    matched = true;
                }
            }
        }
        if !matched {
            if let Some(first) = ing_state.resource.spec.rules.first_mut() {
                first.host = cleaned.clone();
            } else {
                bail!("Ingress '{}' has no rules to update", key);
            }
        }

        validate_ingress(&ing_state.resource)?;
        ing_state.updated_at = now_rfc3339();
        self.state.ingresses.insert(key, ing_state);

        self.reconcile_caddy_gateway(false).await?;
        let mut lines = vec![format!(
            "ingress.networking.k8s.io/{} host updated -> http://{}:{}",
            ingress_name, cleaned, self.state.gateway_port
        )];

        if auto_sync {
            let sdir = self.services_dir();
            let exported = export_namespace_to_services_dir(&mut self.state, &sdir, namespace)?;
            lines.push(format!("synced manifest -> {}", exported.path));
        }

        self.save_state()?;
        Ok(ActionReport { lines })
    }

    pub fn toggle_cronjob_suspend(
        &mut self,
        namespace: &str,
        name: &str,
        suspend: bool,
        auto_sync: bool,
    ) -> Result<ActionReport> {
        let key = ns_key(namespace, name);
        let entry = self
            .state
            .cron_jobs
            .get_mut(&key)
            .with_context(|| format!("CronJob '{}' not found", key))?;
        entry.resource.spec.suspend = suspend;

        let mut lines = vec![format!(
            "cronjob.batch/{} suspend={}",
            name,
            if suspend { "true" } else { "false" }
        )];

        if auto_sync {
            let sdir = self.services_dir();
            let exported = export_namespace_to_services_dir(&mut self.state, &sdir, namespace)?;
            lines.push(format!("synced manifest -> {}", exported.path));
        }

        self.save_state()?;
        Ok(ActionReport { lines })
    }

    pub async fn trigger_cronjob_now(
        &mut self,
        namespace: &str,
        name: &str,
    ) -> Result<ActionReport> {
        let key = ns_key(namespace, name);
        let cj_state = self
            .state
            .cron_jobs
            .get(&key)
            .cloned()
            .with_context(|| format!("CronJob '{}' not found", key))?;

        let status_str = self.execute_cron_trigger(&key, &cj_state.resource).await;
        if let Some(entry) = self.state.cron_jobs.get_mut(&key) {
            entry.last_schedule_time = Some(now_rfc3339());
            entry.last_status = Some(status_str.clone());
            entry.run_count += 1;
        }
        self.save_state()?;
        Ok(ActionReport {
            lines: vec![format!(
                "cronjob.batch/{} triggered -> {}",
                name, status_str
            )],
        })
    }

    pub fn writeback_sync(&mut self, namespace: Option<&str>) -> Result<ActionReport> {
        let sdir = self.services_dir();
        let mut lines = Vec::new();
        match namespace.filter(|s| !s.trim().is_empty() && *s != "*") {
            Some(ns) => {
                let res = export_namespace_to_services_dir(&mut self.state, &sdir, ns.trim())?;
                lines.push(format!(
                    "exported namespace '{}' -> {}",
                    res.namespace, res.path
                ));
            }
            None => {
                let results = export_all_to_services_dir(&mut self.state, &sdir)?;
                if results.is_empty() {
                    lines.push("no active namespaces with resources to export".to_string());
                } else {
                    for res in results {
                        lines.push(format!(
                            "exported namespace '{}' -> {}",
                            res.namespace, res.path
                        ));
                    }
                }
            }
        }
        self.save_state()?;
        Ok(ActionReport { lines })
    }

    pub async fn reload_from_services_dir(
        &mut self,
        prune: bool,
        build: bool,
        restart: bool,
    ) -> Result<ActionReport> {
        let sdir = self.services_dir();
        let mdir = manifests_dir_for(&sdir);
        if !mdir.exists() {
            bail!(
                "services manifests directory '{}' does not exist",
                mdir.display()
            );
        }
        let items = load_manifests_from_path_with_sources(&mdir)?;
        let declared_namespaces: BTreeSet<String> = items
            .iter()
            .map(|i| i.resource.namespace().to_string())
            .collect();

        let mut report = self.apply_resources(items, build, restart).await?;

        if prune {
            let live_ns = self.state.active_namespaces();
            for ns in live_ns {
                if !declared_namespaces.contains(&ns) && self.state.namespace_has_resources(&ns) {
                    let sub = self.delete_namespace(&ns).await?;
                    for line in sub.lines {
                        report.lines.push(format!("pruned: {}", line));
                    }
                }
            }
        }
        self.save_state()?;
        Ok(report)
    }

    pub async fn import_project_and_optionally_apply(
        &mut self,
        project_dir: &str,
        apply_now: bool,
    ) -> Result<ActionReport> {
        let sdir = self.services_dir();
        let excludes = self.paths.resolve_exclude_scan_patterns();
        let exported = import_discovered_project(&sdir, Path::new(project_dir), &excludes)?;
        let mut lines = vec![format!(
            "imported project '{}' -> {}",
            project_dir, exported.path
        )];
        if apply_now {
            let items = load_manifests_from_path_with_sources(Path::new(&exported.path))?;
            let sub = self.apply_resources(items, false, false).await?;
            lines.extend(sub.lines);
        }
        self.save_state()?;
        Ok(ActionReport { lines })
    }

    pub fn read_logs_snapshot(
        &self,
        target: &str,
        kind_hint: Option<&str>,
        namespace: &str,
        tail: usize,
    ) -> Result<String> {
        let t = target.trim();
        if t.eq_ignore_ascii_case("caddy") {
            let p = self.paths.caddy_log_path();
            return Ok(read_tail_lines(&p, tail));
        }
        if t.eq_ignore_ascii_case("daemon") || t.eq_ignore_ascii_case("control-plane") {
            let p = self.paths.daemon_log_path();
            return Ok(read_tail_lines(&p, tail));
        }

        let is_sts = kind_hint
            .map(|k| {
                k.eq_ignore_ascii_case("StatefulSet")
                    || k.eq_ignore_ascii_case("statefulset")
                    || k.eq_ignore_ascii_case("sts")
            })
            .unwrap_or(false);

        let sts_log = self.paths.statefulset_log_file(namespace, t);
        if is_sts {
            return Ok(read_tail_lines(&sts_log, tail));
        }

        let dep_log = self.paths.deployment_log_file(namespace, t);
        if dep_log.exists() || kind_hint.is_some() {
            let mut out = read_tail_lines(&dep_log, tail);
            let comp_dir = self.paths.deployment_logs_dir(namespace, t);
            if comp_dir.exists() {
                if let Ok(entries) = fs::read_dir(&comp_dir) {
                    for entry in entries.flatten() {
                        let p = entry.path();
                        if p.is_file() && !is_rotated_archive_file(&p) {
                            let sub = read_tail_lines(&p, tail);
                            if !sub.trim().is_empty() {
                                if !out.is_empty() {
                                    out.push_str("\n\n");
                                }
                                out.push_str(&format!(
                                    "--- {} ---\n{}",
                                    p.file_name().unwrap_or_default().to_string_lossy(),
                                    sub
                                ));
                            }
                        }
                    }
                }
            }
            return Ok(out);
        }

        if sts_log.exists() {
            return Ok(read_tail_lines(&sts_log, tail));
        }

        Ok(String::new())
    }

    pub fn list_unionid_backups(&self, namespace: &str) -> UnionidBackupsListing {
        let mut databases = Vec::new();
        let mut scored_backups: Vec<(std::time::SystemTime, UnionidBackupEntry)> = Vec::new();
        let mut seen_backup_paths = BTreeSet::new();

        for (key, sts) in &self.state.stateful_sets {
            let (ns, sts_name) = split_ns_key(key);
            if ns != namespace {
                continue;
            }
            if sts.resource.spec.runtime != "unionid" && sts.resource.spec.unionid.is_none() {
                continue;
            }
            let Some(u) = &sts.resource.spec.unionid else {
                continue;
            };
            let db_path = Path::new(&u.db_path);
            let db_name = db_path
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("database.redb")
                .to_string();
            let stem = db_path
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or("database");
            let ext = db_path
                .extension()
                .and_then(|s| s.to_str())
                .unwrap_or("redb");

            databases.push(UnionidDatabaseTarget {
                stateful_set: sts_name.to_string(),
                db_name: db_name.clone(),
                db_path: u.db_path.clone(),
                db_exists: db_path.is_file(),
            });

            let db_parent = db_path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."));
            let backups_dir = db_parent.join("backups");
            let prefix = format!("{}-", stem);
            let suffix = format!(".{}", ext);

            if let Ok(entries) = fs::read_dir(&backups_dir) {
                for entry in entries.flatten() {
                    let path = entry.path();
                    if !path.is_file() {
                        continue;
                    }
                    let Some(fname) = path.file_name().and_then(|n| n.to_str()) else {
                        continue;
                    };
                    if !fname.starts_with(&prefix) || !fname.ends_with(&suffix) {
                        continue;
                    }
                    let canon_key = path.to_string_lossy().into_owned();
                    if !seen_backup_paths.insert(canon_key) {
                        continue;
                    }
                    if let Ok(meta) = fs::metadata(&path) {
                        let mtime = meta.modified().unwrap_or(std::time::UNIX_EPOCH);
                        let modified_at = DateTime::<Utc>::from(mtime)
                            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
                        scored_backups.push((
                            mtime,
                            UnionidBackupEntry {
                                filename: fname.to_string(),
                                size_bytes: meta.len(),
                                modified_at,
                                db_name: db_name.clone(),
                                stateful_set: sts_name.to_string(),
                            },
                        ));
                    }
                }
            }
        }

        // Sort newest first
        scored_backups
            .sort_by(|(ta, ea), (tb, eb)| tb.cmp(ta).then_with(|| eb.filename.cmp(&ea.filename)));

        UnionidBackupsListing {
            namespace: namespace.to_string(),
            has_unionid: !databases.is_empty(),
            databases,
            backups: scored_backups.into_iter().map(|(_, e)| e).collect(),
        }
    }

    pub fn backup_unionid_databases(
        &self,
        namespace: &str,
        sts_name_filter: Option<&str>,
    ) -> Result<Vec<UnionidBackupEntry>> {
        let target_filter = sts_name_filter.map(str::trim).filter(|s| !s.is_empty());
        let mut matched_any = false;
        let mut created = Vec::new();

        for (key, sts) in &self.state.stateful_sets {
            let (ns, sts_name) = split_ns_key(key);
            if ns != namespace {
                continue;
            }
            if let Some(target_name) = target_filter {
                if sts_name != target_name {
                    continue;
                }
            }
            let Some(u) = &sts.resource.spec.unionid else {
                continue;
            };
            matched_any = true;
            let db_path = Path::new(&u.db_path);
            let db_name = db_path
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("database.redb")
                .to_string();

            if let Some(backup_path) = backup_redb_file(db_path, "snapshot", None)? {
                let meta = fs::metadata(&backup_path)
                    .with_context(|| format!("failed to stat {}", backup_path.display()))?;
                let mtime = meta.modified().unwrap_or(std::time::UNIX_EPOCH);
                let modified_at =
                    DateTime::<Utc>::from(mtime).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
                let filename = backup_path
                    .file_name()
                    .unwrap_or_default()
                    .to_string_lossy()
                    .into_owned();
                created.push(UnionidBackupEntry {
                    filename,
                    size_bytes: meta.len(),
                    modified_at,
                    db_name,
                    stateful_set: sts_name.to_string(),
                });
            }
        }

        if !matched_any {
            if let Some(name) = target_filter {
                bail!(
                    "no unionid StatefulSet '{}' found in namespace '{}'",
                    name,
                    namespace
                );
            }
            bail!("no unionid StatefulSet found in namespace '{}'", namespace);
        }

        if created.is_empty() {
            bail!(
                "unionid database file does not exist on disk yet in namespace '{}' (start the StatefulSet first to initialize it)",
                namespace
            );
        }

        Ok(created)
    }

    // ========================================================================
    // Workload Reconciliation
    // ========================================================================

    fn refresh_all_service_bindings(&mut self) {
        let keys: Vec<String> = self.state.services.keys().cloned().collect();
        for key in keys {
            if let Some(svc_state) = self.state.services.get(&key).cloned() {
                let ns = svc_state.resource.metadata.effective_namespace();
                if let Ok((tk, tw, tp)) = self
                    .state
                    .find_workload_for_service(ns, &svc_state.resource.spec)
                {
                    if let Some(entry) = self.state.services.get_mut(&key) {
                        entry.target_kind = tk;
                        entry.target_workload = tw;
                        entry.target_port = tp;
                    }
                }
            }
        }
    }

    async fn reconcile_single_statefulset(
        &mut self,
        sts: StatefulSetResource,
        source_path: Option<String>,
        force_build: bool,
        force_restart: bool,
        clear_backoff: bool,
    ) -> Result<&'static str> {
        let ns = sts.metadata.effective_namespace().to_string();
        let name = sts.metadata.name.clone();
        let key = ns_key(&ns, &name);
        let desired = sts.spec.effective_replicas();

        if sts.spec.runtime == "calcit-realtime" {
            if let Some(wasm_raw) = &sts.spec.wasm {
                let wasm_path = Path::new(wasm_raw);
                if (force_build || (desired > 0 && !wasm_path.exists()))
                    && sts.spec.build_command.is_some()
                {
                    let build_cmd = sts.spec.build_command.as_deref().unwrap();
                    let work_dir = sts.spec.working_dir.as_deref().unwrap_or(".");
                    let out = Command::new("sh")
                        .args(["-c", build_cmd])
                        .current_dir(work_dir)
                        .output()
                        .with_context(|| {
                            format!(
                                "failed to run buildCommand '{}' in '{}'",
                                build_cmd, work_dir
                            )
                        })?;
                    if !out.status.success() {
                        bail!(
                            "buildCommand failed for StatefulSet '{}':\n{}{}",
                            key,
                            String::from_utf8_lossy(&out.stdout),
                            String::from_utf8_lossy(&out.stderr)
                        );
                    }
                }
            }
        }

        let prev = self.state.stateful_sets.get(&key).cloned();
        let was_created = prev
            .as_ref()
            .map(|p| p.fingerprint.is_empty())
            .unwrap_or(true);
        let prev_pid = prev.as_ref().and_then(|p| p.pid);
        let prev_port = prev.as_ref().map(|p| p.port);
        let applied_from_path =
            source_path.or_else(|| prev.as_ref().and_then(|p| p.applied_from_path.clone()));
        let port = self.allocate_port(
            prev_port,
            prev_pid,
            STATEFULSET_PORT_START,
            STATEFULSET_PORT_END,
        )?;
        let created_at = prev
            .as_ref()
            .map(|p| p.created_at.clone())
            .unwrap_or_else(now_rfc3339);
        let restarts = prev.as_ref().map(|p| p.restarts).unwrap_or(0);
        let retained_failures = if clear_backoff {
            0
        } else {
            prev.as_ref().map(|p| p.consecutive_failures).unwrap_or(0)
        };

        if desired == 0 {
            if let Some(old_pid) = prev_pid {
                self.stop_pid(old_pid, &format!("StatefulSet/{}", key));
            }
            self.state.stateful_sets.insert(
                key,
                StatefulSetState {
                    resource: sts,
                    port,
                    pid: None,
                    status: "Stopped".to_string(),
                    fingerprint: "replicas=0".to_string(),
                    restarts,
                    consecutive_failures: 0,
                    next_retry_at_ms: None,
                    last_started_at_ms: None,
                    created_at,
                    updated_at: now_rfc3339(),
                    applied_from_path,
                },
            );
            return Ok(if prev_pid.is_some() {
                "stopped (0/0)"
            } else if was_created {
                "created (0/0 stopped)"
            } else {
                "unchanged (0/0 stopped)"
            });
        }

        let mut env_map = self
            .state
            .resolve_env(&ns, &sts.spec.env_from, &sts.spec.env)?;
        if !sts.spec.upstreams.is_empty() {
            let (upstreams_env, _) =
                self.state
                    .resolve_deployment_upstreams(&ns, &sts.spec.upstreams, &[])?;
            if !upstreams_env.is_empty() {
                env_map.insert("CALCIT_HTTP_UPSTREAMS".to_string(), upstreams_env);
            }
        }
        env_map.insert("PORT".to_string(), port.to_string());

        let rt_wasm_sha = if sts.spec.runtime == "calcit-realtime" {
            let wasm_str = sts
                .spec
                .wasm
                .as_deref()
                .context("StatefulSet calcit-realtime missing spec.wasm")?;
            let wp = Path::new(wasm_str);
            if !wp.exists() {
                bail!(
                    "StatefulSet '{}' wasm component '{}' does not exist",
                    key,
                    wasm_str
                );
            }
            sha256_file(wp)?
        } else {
            String::new()
        };

        let fp_payload = serde_json::to_vec(&(&sts.spec, &rt_wasm_sha, port, &env_map))?;
        let fingerprint = sha256_bytes(&fp_payload);

        let prev_alive = prev_pid.map(|p| self.is_pid_alive(p)).unwrap_or(false);
        if prev_alive
            && !force_restart
            && prev
                .as_ref()
                .map(|p| p.fingerprint == fingerprint)
                .unwrap_or(false)
            && self
                .probe_statefulset_ready(&sts, port, &env_map)
                .await
                .is_ok()
        {
            if let Some(entry) = self.state.stateful_sets.get_mut(&key) {
                entry.resource = sts;
                entry.applied_from_path = applied_from_path;
                if clear_backoff {
                    entry.consecutive_failures = 0;
                    entry.next_retry_at_ms = None;
                }
            }
            return Ok("unchanged");
        }

        if let Some(old_pid) = prev_pid {
            self.stop_pid(old_pid, &format!("StatefulSet/{}", key));
        }

        let sts_dir = self.paths.statefulset_dir(&ns, &name);
        fs::create_dir_all(&sts_dir)?;
        let log_path = self.paths.statefulset_log_file(&ns, &name);

        let pid = if sts.spec.runtime == "unionid" {
            let unionid_bin = find_binary("unionid", "WK3S_UNIONID_BIN")?;
            let u = sts
                .spec
                .unionid
                .as_ref()
                .context("StatefulSet missing spec.unionid")?;
            let db_file_path = Path::new(&u.db_path);
            if let Some(parent) = db_file_path.parent() {
                fs::create_dir_all(parent)?;
            }

            if let Some(mig_dir) = &u.migrations_dir {
                // Automatic pre-migration backup when an existing .redb database is present
                if db_file_path.exists() {
                    if let Ok(Some(backup_path)) =
                        backup_redb_file(db_file_path, "pre-migrate", Some(MAX_PRE_MIGRATE_BACKUPS))
                    {
                        eprintln!(
                            "[wk3s-daemon] backed up {} -> {} prior to migration",
                            db_file_path.display(),
                            backup_path.display()
                        );
                    }
                }

                let mut mig_cmd = Command::new(&unionid_bin);
                mig_cmd.args(["migration", "apply", "--db", &u.db_path, "--dir", mig_dir]);
                if let Some(q_dir) = &u.queries_dir {
                    mig_cmd.args(["--queries", q_dir]);
                }
                mig_cmd.envs(&env_map);
                let out = mig_cmd
                    .output()
                    .context("failed to execute 'unionid migration apply'")?;
                if !out.status.success() {
                    bail!(
                        "unionid migration apply failed for StatefulSet '{}':\n{}{}",
                        key,
                        String::from_utf8_lossy(&out.stdout),
                        String::from_utf8_lossy(&out.stderr)
                    );
                }
            }

            let log_file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&log_path)?;
            let log_err = log_file.try_clone()?;

            let mut srv_cmd = Command::new(&unionid_bin);
            srv_cmd.args([
                "server",
                "--db",
                &u.db_path,
                "--no-tcp",
                "--http-addr",
                &format!("127.0.0.1:{}", port),
            ]);
            if let Some(token_env) = &u.auth_token_env {
                if !token_env.trim().is_empty() {
                    srv_cmd.args(["--http-auth-token-env", token_env.trim()]);
                }
            }
            if u.read_only {
                srv_cmd.arg("--read-only");
            }
            if let Some(wd) = &sts.spec.working_dir {
                srv_cmd.current_dir(wd);
            }
            srv_cmd
                .envs(&env_map)
                .stdin(Stdio::null())
                .stdout(Stdio::from(log_file))
                .stderr(Stdio::from(log_err))
                .process_group(0);

            let child = srv_cmd
                .spawn()
                .with_context(|| format!("failed to spawn unionid server for '{}'", key))?;
            let pid = child.id();
            self.children.insert(pid, child);
            pid
        } else if sts.spec.runtime == "calcit-realtime" {
            let wasm_str = sts
                .spec
                .wasm
                .as_deref()
                .context("StatefulSet calcit-realtime missing spec.wasm")?;
            self.spawn_calcit_realtime_process(RealtimeSpawnSpec {
                label: &format!("StatefulSet/{}", key),
                port,
                wasm_path: wasm_str,
                snapshot_path: sts.spec.snapshot_path.as_deref(),
                host_command: sts.spec.host_command.as_deref(),
                working_dir: sts.spec.working_dir.as_deref(),
                base_env: &env_map,
                log_path: &log_path,
            })?
        } else {
            let exec = sts
                .spec
                .exec
                .as_ref()
                .context("StatefulSet missing spec.exec")?;
            let log_file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&log_path)?;
            let log_err = log_file.try_clone()?;
            let rendered_args: Vec<String> = exec
                .args
                .iter()
                .map(|a| a.replace("{PORT}", &port.to_string()))
                .collect();

            let mut cmd = Command::new(&exec.command);
            cmd.args(&rendered_args)
                .envs(&env_map)
                .stdin(Stdio::null())
                .stdout(Stdio::from(log_file))
                .stderr(Stdio::from(log_err))
                .process_group(0);
            if let Some(wd) = &sts.spec.working_dir {
                cmd.current_dir(wd);
            }
            let child = cmd
                .spawn()
                .with_context(|| format!("failed to spawn exec StatefulSet '{}'", key))?;
            let pid = child.id();
            self.children.insert(pid, child);
            pid
        };

        let deadline = Instant::now() + Duration::from_secs(10);
        let mut last_err = String::new();
        let mut ready = false;
        while Instant::now() < deadline {
            if !self.is_pid_alive(pid) {
                let tail = read_tail_lines(&log_path, 30);
                bail!("StatefulSet '{}' exited prematurely:\n{}", key, tail);
            }
            match self.probe_statefulset_ready(&sts, port, &env_map).await {
                Ok(()) => {
                    ready = true;
                    break;
                }
                Err(e) => {
                    last_err = e.to_string();
                    tokio::time::sleep(Duration::from_millis(80)).await;
                }
            }
        }
        if !ready {
            self.stop_pid(pid, &format!("StatefulSet/{}", key));
            let tail = read_tail_lines(&log_path, 30);
            bail!(
                "StatefulSet '{}' failed readiness probe on 127.0.0.1:{} ({})\nLogs:\n{}",
                key,
                port,
                last_err,
                tail
            );
        }

        self.state.stateful_sets.insert(
            key,
            StatefulSetState {
                resource: sts,
                port,
                pid: Some(pid),
                status: "Running".to_string(),
                fingerprint,
                restarts,
                consecutive_failures: retained_failures,
                next_retry_at_ms: None,
                last_started_at_ms: Some(Utc::now().timestamp_millis()),
                created_at,
                updated_at: now_rfc3339(),
                applied_from_path,
            },
        );

        Ok(if was_created { "created" } else { "configured" })
    }

    async fn probe_statefulset_ready(
        &self,
        sts: &StatefulSetResource,
        port: u16,
        env_map: &BTreeMap<String, String>,
    ) -> Result<()> {
        if sts.spec.runtime == "unionid" {
            let mut headers = Vec::new();
            if let Some(u) = &sts.spec.unionid {
                if let Some(token_env) = &u.auth_token_env {
                    if let Some(tok) = env_map.get(token_env.trim()) {
                        headers.push(("Authorization".to_string(), format!("Bearer {}", tok)));
                    }
                }
            }
            let resp = send_loopback_http(
                port,
                "GET",
                "/v1/health",
                &headers,
                None,
                Duration::from_secs(2),
            )
            .await?;
            if (200..300).contains(&resp.status) {
                return Ok(());
            }
            bail!("unionid /v1/health returned HTTP {}", resp.status);
        }

        if let Some(probe) = &sts.spec.readiness_probe {
            if let Some(http_get) = &probe.http_get {
                let resp = send_loopback_http(
                    port,
                    "GET",
                    &http_get.path,
                    &[],
                    None,
                    Duration::from_secs(2),
                )
                .await?;
                if (200..300).contains(&resp.status) {
                    return Ok(());
                }
                bail!("HTTP probe {} returned {}", http_get.path, resp.status);
            }
        }

        let _ = tokio::net::TcpStream::connect(("127.0.0.1", port)).await?;
        Ok(())
    }

    fn spawn_calcit_realtime_process(&mut self, spec: RealtimeSpawnSpec<'_>) -> Result<u32> {
        let mut rt_env = spec.base_env.clone();
        rt_env.insert("PORT".to_string(), spec.port.to_string());
        rt_env.insert(
            "WASI_COMPONENT_PATH".to_string(),
            spec.wasm_path.to_string(),
        );
        if let Some(snap) = spec.snapshot_path.filter(|s| !s.trim().is_empty()) {
            if let Some(parent) = Path::new(snap).parent() {
                if !parent.as_os_str().is_empty() {
                    fs::create_dir_all(parent)?;
                }
            }
            rt_env.insert("REALTIME_SNAPSHOT_PATH".to_string(), snap.to_string());
        }

        let log_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(spec.log_path)?;
        let log_err = log_file.try_clone()?;

        let mut cmd = if let Some(custom_host) = spec.host_command.filter(|s| !s.trim().is_empty())
        {
            let rendered = custom_host.replace("{PORT}", &spec.port.to_string());
            let mut c = Command::new("sh");
            c.args(["-c", &rendered]);
            c
        } else {
            let wss_bin = find_binary("calcit-wss", "WK3S_CALCIT_WSS_BIN")?;
            Command::new(wss_bin)
        };

        if let Some(wd) = spec.working_dir {
            cmd.current_dir(wd);
        }
        cmd.envs(&rt_env)
            .stdin(Stdio::null())
            .stdout(Stdio::from(log_file))
            .stderr(Stdio::from(log_err))
            .process_group(0);

        let child = cmd.spawn().with_context(|| {
            format!("failed to spawn calcit-realtime host for '{}'", spec.label)
        })?;
        let pid = child.id();
        self.children.insert(pid, child);
        Ok(pid)
    }

    fn spawn_deployment_child(
        &mut self,
        dep: &DeploymentResource,
        port: u16,
        allowed_outbound_hosts: &[String],
        env_map: &BTreeMap<String, String>,
    ) -> Result<u32> {
        let ns = dep.metadata.effective_namespace();
        let name = &dep.metadata.name;
        let key = ns_key(ns, name);
        let deploy_dir = self.paths.deployment_dir(ns, name);
        let state_dir = self.paths.deployment_state_dir(ns, name);
        let logs_dir = self.paths.deployment_logs_dir(ns, name);
        fs::create_dir_all(&deploy_dir)?;
        fs::create_dir_all(&state_dir)?;
        fs::create_dir_all(&logs_dir)?;

        let log_path = self.paths.deployment_log_file(ns, name);

        if dep.spec.runtime == "calcit-realtime" {
            return self.spawn_calcit_realtime_process(RealtimeSpawnSpec {
                label: &format!("Deployment/{}", key),
                port,
                wasm_path: &dep.spec.wasm,
                snapshot_path: dep.spec.snapshot_path.as_deref(),
                host_command: dep.spec.host_command.as_deref(),
                working_dir: dep.spec.working_dir.as_deref(),
                base_env: env_map,
                log_path: &log_path,
            });
        }

        let log_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_path)?;
        let log_err = log_file.try_clone()?;

        if dep.spec.runtime == "spin" {
            let spin_bin = find_binary("spin", "WK3S_SPIN_BIN")?;
            let spin_toml_path = self.paths.deployment_spin_toml(ns, name);
            let spin_toml_content =
                render_spin_toml(ns, name, &dep.spec.wasm, allowed_outbound_hosts, env_map);
            write_private_file(&spin_toml_path, spin_toml_content.as_bytes())?;

            let mut cmd = Command::new(&spin_bin);
            cmd.args([
                "up",
                "--from",
                &spin_toml_path.to_string_lossy(),
                "--listen",
                &format!("127.0.0.1:{}", port),
                "--state-dir",
                &state_dir.to_string_lossy(),
                "--log-dir",
                &logs_dir.to_string_lossy(),
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::from(log_file))
            .stderr(Stdio::from(log_err))
            .process_group(0);

            let child = cmd
                .spawn()
                .with_context(|| format!("failed to spawn 'spin up' for '{}'", key))?;
            let pid = child.id();
            self.children.insert(pid, child);
            Ok(pid)
        } else {
            let wasmtime_bin = find_binary("wasmtime", "WK3S_WASMTIME_BIN")?;
            let mut cmd = Command::new(&wasmtime_bin);
            cmd.args(["serve", "-Scli=y", "--addr", &format!("127.0.0.1:{}", port)]);
            for (k, v) in env_map {
                cmd.arg("--env").arg(format!("{}={}", k, v));
            }
            cmd.arg(&dep.spec.wasm)
                .stdin(Stdio::null())
                .stdout(Stdio::from(log_file))
                .stderr(Stdio::from(log_err))
                .process_group(0);

            let child = cmd
                .spawn()
                .with_context(|| format!("failed to spawn 'wasmtime serve' for '{}'", key))?;
            let pid = child.id();
            self.children.insert(pid, child);
            Ok(pid)
        }
    }

    async fn wait_for_deployment_ready(
        &mut self,
        dep: &DeploymentResource,
        key: &str,
        pid: u32,
        port: u16,
        log_path: &Path,
    ) -> Result<()> {
        let deadline = Instant::now() + Duration::from_secs(15);
        let mut last_err = String::new();
        while Instant::now() < deadline {
            if !self.is_pid_alive(pid) {
                let tail = read_tail_lines(log_path, 35);
                bail!("Deployment '{}' exited prematurely:\n{}", key, tail);
            }
            match self.probe_deployment_ready(dep, port).await {
                Ok(()) => return Ok(()),
                Err(e) => {
                    last_err = e.to_string();
                    tokio::time::sleep(Duration::from_millis(90)).await;
                }
            }
        }
        self.stop_pid(pid, &format!("Deployment/{}", key));
        let tail = read_tail_lines(log_path, 35);
        bail!(
            "Deployment '{}' failed readiness probe on 127.0.0.1:{} ({})\nLogs:\n{}",
            key,
            port,
            last_err,
            tail
        )
    }

    async fn reconcile_single_deployment(
        &mut self,
        dep: DeploymentResource,
        source_path: Option<String>,
        force_build: bool,
        force_restart: bool,
        clear_backoff: bool,
    ) -> Result<&'static str> {
        let ns = dep.metadata.effective_namespace().to_string();
        let name = dep.metadata.name.clone();
        let key = ns_key(&ns, &name);
        let desired = dep.spec.effective_replicas();

        let wasm_path = Path::new(&dep.spec.wasm);
        if (force_build || (desired > 0 && !wasm_path.exists())) && dep.spec.build_command.is_some()
        {
            let build_cmd = dep.spec.build_command.as_deref().unwrap();
            let work_dir = dep.spec.working_dir.as_deref().unwrap_or(".");
            let out = Command::new("sh")
                .args(["-c", build_cmd])
                .current_dir(work_dir)
                .output()
                .with_context(|| {
                    format!(
                        "failed to run buildCommand '{}' in '{}'",
                        build_cmd, work_dir
                    )
                })?;
            if !out.status.success() {
                bail!(
                    "buildCommand failed for Deployment '{}':\n{}{}",
                    key,
                    String::from_utf8_lossy(&out.stdout),
                    String::from_utf8_lossy(&out.stderr)
                );
            }
        }

        let prev = self.state.deployments.get(&key).cloned();
        let was_created = prev
            .as_ref()
            .map(|p| p.fingerprint.is_empty())
            .unwrap_or(true);
        let prev_pid = prev.as_ref().and_then(|p| p.pid);
        let prev_port = prev.as_ref().map(|p| p.port);
        let applied_from_path =
            source_path.or_else(|| prev.as_ref().and_then(|p| p.applied_from_path.clone()));
        let created_at = prev
            .as_ref()
            .map(|p| p.created_at.clone())
            .unwrap_or_else(now_rfc3339);
        let restarts = prev.as_ref().map(|p| p.restarts).unwrap_or(0);
        let retained_failures = if clear_backoff {
            0
        } else {
            prev.as_ref().map(|p| p.consecutive_failures).unwrap_or(0)
        };

        let (upstreams_env, allowed_outbound_hosts) = self.state.resolve_deployment_upstreams(
            &ns,
            &dep.spec.upstreams,
            &dep.spec.allowed_outbound_hosts,
        )?;

        if desired == 0 {
            let port = self.allocate_port(
                prev_port,
                prev_pid,
                DEPLOYMENT_PORT_START,
                DEPLOYMENT_PORT_END,
            )?;
            if let Some(old_pid) = prev_pid {
                self.stop_pid(old_pid, &format!("Deployment/{}", key));
            }
            let wasm_sha256 = if wasm_path.exists() {
                sha256_file(wasm_path).unwrap_or_default()
            } else {
                String::new()
            };
            self.state.deployments.insert(
                key,
                DeploymentState {
                    resource: dep,
                    port,
                    pid: None,
                    status: "Stopped".to_string(),
                    wasm_sha256,
                    fingerprint: "replicas=0".to_string(),
                    resolved_upstreams: upstreams_env,
                    restarts,
                    consecutive_failures: 0,
                    next_retry_at_ms: None,
                    last_started_at_ms: None,
                    created_at,
                    updated_at: now_rfc3339(),
                    applied_from_path,
                },
            );
            return Ok(if prev_pid.is_some() {
                "stopped (0/0)"
            } else if was_created {
                "created (0/0 stopped)"
            } else {
                "unchanged (0/0 stopped)"
            });
        }

        if !wasm_path.exists() {
            bail!(
                "Deployment '{}' wasm component '{}' does not exist (pass --build or configure spec.buildCommand)",
                key,
                dep.spec.wasm
            );
        }

        let wasm_sha256 = sha256_file(wasm_path)?;

        let mut env_map = self
            .state
            .resolve_env(&ns, &dep.spec.env_from, &dep.spec.env)?;
        if !upstreams_env.is_empty() {
            env_map.insert("CALCIT_HTTP_UPSTREAMS".to_string(), upstreams_env.clone());
        }

        let fp_payload = serde_json::to_vec(&(
            &dep.spec.runtime,
            &dep.spec.wasm,
            &wasm_sha256,
            &dep.spec.snapshot_path,
            &dep.spec.host_command,
            &env_map,
            &allowed_outbound_hosts,
            &dep.spec.readiness_probe,
        ))?;
        let fingerprint = sha256_bytes(&fp_payload);

        let prev_alive = prev_pid.map(|p| self.is_pid_alive(p)).unwrap_or(false);
        if prev_alive {
            let active_port = prev_port.unwrap_or(DEPLOYMENT_PORT_START);
            if !force_restart
                && prev
                    .as_ref()
                    .map(|p| p.fingerprint == fingerprint)
                    .unwrap_or(false)
                && self.probe_deployment_ready(&dep, active_port).await.is_ok()
            {
                if let Some(entry) = self.state.deployments.get_mut(&key) {
                    entry.resource = dep;
                    entry.applied_from_path = applied_from_path;
                    if clear_backoff {
                        entry.consecutive_failures = 0;
                        entry.next_retry_at_ms = None;
                    }
                }
                return Ok("unchanged");
            }

            // Zero-Downtime Blue/Green Reload:
            // Spawn candidate on a fresh port != old_port, verify readiness, cut over Caddy,
            // drain in-flight requests for 150ms, then terminate old_pid.
            let old_pid = prev_pid.unwrap();
            let old_port = active_port;
            let new_port = self.allocate_port_excluding(
                None,
                None,
                Some(old_port),
                DEPLOYMENT_PORT_START,
                DEPLOYMENT_PORT_END,
            )?;
            let spin_toml_path = self.paths.deployment_spin_toml(&ns, &name);
            let prev_spin_toml = fs::read(&spin_toml_path).ok();

            let new_pid = match self.spawn_deployment_child(
                &dep,
                new_port,
                &allowed_outbound_hosts,
                &env_map,
            ) {
                Ok(pid) => pid,
                Err(err) => {
                    if let Some(orig) = prev_spin_toml {
                        let _ = write_private_file(&spin_toml_path, &orig);
                    }
                    return Err(err);
                }
            };

            let log_path = self.paths.deployment_log_file(&ns, &name);
            if let Err(probe_err) = self
                .wait_for_deployment_ready(&dep, &key, new_pid, new_port, &log_path)
                .await
            {
                if let Some(orig) = prev_spin_toml {
                    let _ = write_private_file(&spin_toml_path, &orig);
                }
                bail!(
                    "blue/green reload candidate failed while keeping previous instance running (pid={}, port=127.0.0.1:{}): {:#}",
                    old_pid,
                    old_port,
                    probe_err
                );
            }

            self.state.deployments.insert(
                key.clone(),
                DeploymentState {
                    resource: dep,
                    port: new_port,
                    pid: Some(new_pid),
                    status: "Running".to_string(),
                    wasm_sha256,
                    fingerprint,
                    resolved_upstreams: upstreams_env,
                    restarts,
                    consecutive_failures: retained_failures,
                    next_retry_at_ms: None,
                    last_started_at_ms: Some(Utc::now().timestamp_millis()),
                    created_at,
                    updated_at: now_rfc3339(),
                    applied_from_path,
                },
            );

            self.refresh_all_service_bindings();
            if self.state.caddy_pid.is_some() {
                self.reconcile_caddy_gateway(false).await?;
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
            self.stop_pid(
                old_pid,
                &format!("Deployment/{} (draining old blue/green pid)", key),
            );

            return Ok("configured (blue/green)");
        }

        // Cold start / resume path (`prev_alive == false`)
        let port =
            self.allocate_port(prev_port, None, DEPLOYMENT_PORT_START, DEPLOYMENT_PORT_END)?;
        if let Some(old_pid) = prev_pid {
            self.stop_pid(old_pid, &format!("Deployment/{}", key));
        }

        let pid = self.spawn_deployment_child(&dep, port, &allowed_outbound_hosts, &env_map)?;
        let log_path = self.paths.deployment_log_file(&ns, &name);
        self.wait_for_deployment_ready(&dep, &key, pid, port, &log_path)
            .await?;

        self.state.deployments.insert(
            key,
            DeploymentState {
                resource: dep,
                port,
                pid: Some(pid),
                status: "Running".to_string(),
                wasm_sha256,
                fingerprint,
                resolved_upstreams: upstreams_env,
                restarts,
                consecutive_failures: retained_failures,
                next_retry_at_ms: None,
                last_started_at_ms: Some(Utc::now().timestamp_millis()),
                created_at,
                updated_at: now_rfc3339(),
                applied_from_path,
            },
        );

        Ok(if was_created { "created" } else { "configured" })
    }

    async fn probe_deployment_ready(&self, dep: &DeploymentResource, port: u16) -> Result<()> {
        if let Some(probe) = &dep.spec.readiness_probe {
            if let Some(http_get) = &probe.http_get {
                let resp = send_loopback_http(
                    port,
                    "GET",
                    &http_get.path,
                    &[],
                    None,
                    Duration::from_secs(3),
                )
                .await?;
                if (200..300).contains(&resp.status) {
                    return Ok(());
                }
                bail!(
                    "readinessProbe GET {} returned HTTP {} ({})",
                    http_get.path,
                    resp.status,
                    resp.body.trim()
                );
            }
        }
        let _ = tokio::net::TcpStream::connect(("127.0.0.1", port)).await?;
        Ok(())
    }

    pub async fn delete_resources(&mut self, targets: Vec<ResourceRef>) -> Result<ActionReport> {
        let mut lines = Vec::new();
        let mut reload_caddy = false;

        let mut ordered = targets;
        ordered.sort_by_key(|r| match r.kind.as_str() {
            "cronjob" => 0,
            "ingress" => 1,
            "service" => 2,
            "deployment" => 3,
            "statefulset" => 4,
            "configmap" | "secret" => 5,
            "namespace" => 6,
            _ => 7,
        });

        for target in ordered {
            let key = ns_key(&target.namespace, &target.name);
            match target.kind.as_str() {
                "namespace" => {
                    let sub = self.delete_namespace(&target.name).await?;
                    lines.extend(sub.lines);
                }
                "cronjob" => {
                    if self.state.cron_jobs.remove(&key).is_some() {
                        lines.push(format!("cronjob.batch \"{}\" deleted", target.name));
                    }
                }
                "ingress" => {
                    if self.state.ingresses.remove(&key).is_some() {
                        reload_caddy = true;
                        lines.push(format!(
                            "ingress.networking.k8s.io \"{}\" deleted",
                            target.name
                        ));
                    }
                }
                "service" => {
                    if self.state.services.remove(&key).is_some() {
                        lines.push(format!("service \"{}\" deleted", target.name));
                    }
                }
                "deployment" => {
                    if let Some(dep) = self.state.deployments.remove(&key) {
                        if let Some(pid) = dep.pid {
                            self.stop_pid(pid, &format!("Deployment/{}", key));
                        }
                        lines.push(format!("deployment.apps \"{}\" deleted", target.name));
                    }
                }
                "statefulset" => {
                    if let Some(sts) = self.state.stateful_sets.remove(&key) {
                        if let Some(pid) = sts.pid {
                            self.stop_pid(pid, &format!("StatefulSet/{}", key));
                        }
                        lines.push(format!("statefulset.apps \"{}\" deleted", target.name));
                    }
                }
                "configmap" => {
                    if self.state.config_maps.remove(&key).is_some() {
                        self.state.config_map_sources.remove(&key);
                        lines.push(format!("configmap \"{}\" deleted", target.name));
                    }
                }
                "secret" => {
                    if self.state.secrets.remove(&key).is_some() {
                        self.state.secret_sources.remove(&key);
                        lines.push(format!("secret \"{}\" deleted", target.name));
                    }
                }
                other => bail!("unsupported Kind '{}' in delete", other),
            }
        }

        if reload_caddy {
            self.reconcile_caddy_gateway(false).await?;
        }
        self.save_state()?;
        Ok(ActionReport { lines })
    }

    pub async fn delete_namespace(&mut self, namespace: &str) -> Result<ActionReport> {
        let mut lines = Vec::new();
        let ns = namespace.trim();

        let cj_keys: Vec<String> = self
            .state
            .cron_jobs
            .keys()
            .filter(|k| split_ns_key(k).0 == ns)
            .cloned()
            .collect();
        for k in cj_keys {
            self.state.cron_jobs.remove(&k);
        }

        let ing_keys: Vec<String> = self
            .state
            .ingresses
            .keys()
            .filter(|k| split_ns_key(k).0 == ns)
            .cloned()
            .collect();
        let had_ingresses = !ing_keys.is_empty();
        for k in ing_keys {
            self.state.ingresses.remove(&k);
        }

        let svc_keys: Vec<String> = self
            .state
            .services
            .keys()
            .filter(|k| split_ns_key(k).0 == ns)
            .cloned()
            .collect();
        for k in svc_keys {
            self.state.services.remove(&k);
        }

        let dep_keys: Vec<String> = self
            .state
            .deployments
            .keys()
            .filter(|k| split_ns_key(k).0 == ns)
            .cloned()
            .collect();
        for k in dep_keys {
            if let Some(dep) = self.state.deployments.remove(&k) {
                if let Some(pid) = dep.pid {
                    self.stop_pid(pid, &format!("Deployment/{}", k));
                }
            }
        }

        let sts_keys: Vec<String> = self
            .state
            .stateful_sets
            .keys()
            .filter(|k| split_ns_key(k).0 == ns)
            .cloned()
            .collect();
        for k in sts_keys {
            if let Some(sts) = self.state.stateful_sets.remove(&k) {
                if let Some(pid) = sts.pid {
                    self.stop_pid(pid, &format!("StatefulSet/{}", k));
                }
            }
        }

        self.state
            .config_maps
            .retain(|k, _| split_ns_key(k).0 != ns);
        self.state
            .config_map_sources
            .retain(|k, _| split_ns_key(k).0 != ns);
        self.state.secrets.retain(|k, _| split_ns_key(k).0 != ns);
        self.state
            .secret_sources
            .retain(|k, _| split_ns_key(k).0 != ns);

        if ns != DEFAULT_NAMESPACE {
            if self.state.namespaces.remove(ns).is_some() {
                lines.push(format!("namespace \"{}\" deleted", ns));
            } else {
                bail!("namespace \"{}\" not found", ns);
            }
        } else {
            self.state.namespaces.insert(
                DEFAULT_NAMESPACE.to_string(),
                NamespaceState {
                    name: DEFAULT_NAMESPACE.to_string(),
                    created_at: now_rfc3339(),
                    labels: BTreeMap::new(),
                    annotations: BTreeMap::new(),
                    applied_from_path: None,
                },
            );
            lines.push("namespace \"default\" cleared".to_string());
        }

        if had_ingresses {
            self.reconcile_caddy_gateway(false).await?;
        }
        self.save_state()?;
        Ok(ActionReport { lines })
    }

    pub fn rotate_logs_if_needed(&self) {
        let mut candidates = vec![self.paths.daemon_log_path(), self.paths.caddy_log_path()];

        for k in self.state.stateful_sets.keys() {
            let (ns, name) = split_ns_key(k);
            candidates.push(self.paths.statefulset_log_file(ns, name));
        }
        for k in self.state.deployments.keys() {
            let (ns, name) = split_ns_key(k);
            candidates.push(self.paths.deployment_log_file(ns, name));
            let comp_dir = self.paths.deployment_logs_dir(ns, name);
            if comp_dir.is_dir() {
                if let Ok(entries) = fs::read_dir(&comp_dir) {
                    for entry in entries.flatten() {
                        let p = entry.path();
                        if p.is_file() && !is_rotated_archive_file(&p) {
                            candidates.push(p);
                        }
                    }
                }
            }
        }

        for log_path in candidates {
            if let Err(err) = rotate_single_log_if_needed(&log_path, MAX_LOG_FILE_BYTES) {
                eprintln!(
                    "[wk3s-daemon] log rotation warning for {}: {:#}",
                    log_path.display(),
                    err
                );
            }
        }
    }

    pub async fn tick_supervisor(&mut self) {
        if self.supervisor_ticks.is_multiple_of(15) {
            self.rotate_logs_if_needed();
        }
        self.supervisor_ticks = self.supervisor_ticks.wrapping_add(1);

        let mut dirty = false;
        let now_ms = Utc::now().timestamp_millis();

        // 1. Supervise Caddy gateway
        if let Some(cpid) = self.state.caddy_pid {
            if !self.is_pid_alive(cpid) {
                eprintln!("[wk3s-daemon] Caddy exited unexpectedly; restarting gateway");
                self.state.caddy_pid = None;
                if let Err(e) = self.reconcile_caddy_gateway(true).await {
                    eprintln!("[wk3s-daemon] failed restarting Caddy: {:#}", e);
                }
                dirty = true;
            }
        }

        // 2. Supervise StatefulSets (only those with replicas > 0) with CrashLoopBackOff
        let sts_keys: Vec<String> = self.state.stateful_sets.keys().cloned().collect();
        for key in sts_keys {
            let Some(sts_state) = self.state.stateful_sets.get(&key).cloned() else {
                continue;
            };
            if sts_state.resource.spec.effective_replicas() == 0 {
                continue;
            }

            if let Some(pid) = sts_state.pid {
                if !self.is_pid_alive(pid) {
                    if let Some(entry) = self.state.stateful_sets.get_mut(&key) {
                        let (failures, delay_secs) = apply_unexpected_exit_backoff(
                            &mut entry.status,
                            &mut entry.pid,
                            &mut entry.restarts,
                            &mut entry.consecutive_failures,
                            &mut entry.next_retry_at_ms,
                            &mut entry.last_started_at_ms,
                            now_ms,
                        );
                        eprintln!(
                            "[wk3s-daemon] StatefulSet {} (pid={}) exited unexpectedly; CrashLoopBackOff #{} (retry in {}s)",
                            key, pid, failures, delay_secs
                        );
                        dirty = true;
                    }
                } else if sts_state.consecutive_failures > 0
                    && sts_state
                        .last_started_at_ms
                        .map(|started| now_ms - started >= HEALTHY_UPTIME_RESET_MS)
                        .unwrap_or(false)
                {
                    if let Some(entry) = self.state.stateful_sets.get_mut(&key) {
                        entry.consecutive_failures = 0;
                        dirty = true;
                    }
                }
            } else if sts_state.status == "CrashLoopBackOff" || sts_state.next_retry_at_ms.is_some()
            {
                let due_ms = sts_state.next_retry_at_ms.unwrap_or(0);
                if now_ms >= due_ms {
                    match self
                        .reconcile_single_statefulset(
                            sts_state.resource,
                            sts_state.applied_from_path,
                            false,
                            true,
                            false,
                        )
                        .await
                    {
                        Ok(_) => {
                            self.refresh_all_service_bindings();
                            if self.state.caddy_pid.is_some() {
                                let _ = self.reconcile_caddy_gateway(false).await;
                            }
                            dirty = true;
                        }
                        Err(e) => {
                            let retry_now = Utc::now().timestamp_millis();
                            if let Some(entry) = self.state.stateful_sets.get_mut(&key) {
                                let next_failures = entry.consecutive_failures.saturating_add(1);
                                let delay_secs = compute_crash_backoff_secs(next_failures);
                                entry.pid = None;
                                entry.status = "CrashLoopBackOff".to_string();
                                entry.consecutive_failures = next_failures;
                                entry.next_retry_at_ms =
                                    Some(retry_now + (delay_secs as i64) * 1000);
                                entry.last_started_at_ms = None;
                                eprintln!(
                                    "[wk3s-daemon] StatefulSet {} retry #{} failed (next retry in {}s): {:#}",
                                    key, next_failures, delay_secs, e
                                );
                            }
                            dirty = true;
                        }
                    }
                }
            }
        }

        // 3. Supervise Deployments (only those with replicas > 0) with CrashLoopBackOff
        let dep_keys: Vec<String> = self.state.deployments.keys().cloned().collect();
        for key in dep_keys {
            let Some(dep_state) = self.state.deployments.get(&key).cloned() else {
                continue;
            };
            if dep_state.resource.spec.effective_replicas() == 0 {
                continue;
            }

            if let Some(pid) = dep_state.pid {
                if !self.is_pid_alive(pid) {
                    if let Some(entry) = self.state.deployments.get_mut(&key) {
                        let (failures, delay_secs) = apply_unexpected_exit_backoff(
                            &mut entry.status,
                            &mut entry.pid,
                            &mut entry.restarts,
                            &mut entry.consecutive_failures,
                            &mut entry.next_retry_at_ms,
                            &mut entry.last_started_at_ms,
                            now_ms,
                        );
                        eprintln!(
                            "[wk3s-daemon] Deployment {} (pid={}) exited unexpectedly; CrashLoopBackOff #{} (retry in {}s)",
                            key, pid, failures, delay_secs
                        );
                        dirty = true;
                    }
                } else if dep_state.consecutive_failures > 0
                    && dep_state
                        .last_started_at_ms
                        .map(|started| now_ms - started >= HEALTHY_UPTIME_RESET_MS)
                        .unwrap_or(false)
                {
                    if let Some(entry) = self.state.deployments.get_mut(&key) {
                        entry.consecutive_failures = 0;
                        dirty = true;
                    }
                }
            } else if dep_state.status == "CrashLoopBackOff" || dep_state.next_retry_at_ms.is_some()
            {
                let due_ms = dep_state.next_retry_at_ms.unwrap_or(0);
                if now_ms >= due_ms {
                    match self
                        .reconcile_single_deployment(
                            dep_state.resource,
                            dep_state.applied_from_path,
                            false,
                            true,
                            false,
                        )
                        .await
                    {
                        Ok(_) => {
                            self.refresh_all_service_bindings();
                            if self.state.caddy_pid.is_some() {
                                let _ = self.reconcile_caddy_gateway(false).await;
                            }
                            dirty = true;
                        }
                        Err(e) => {
                            let retry_now = Utc::now().timestamp_millis();
                            if let Some(entry) = self.state.deployments.get_mut(&key) {
                                let next_failures = entry.consecutive_failures.saturating_add(1);
                                let delay_secs = compute_crash_backoff_secs(next_failures);
                                entry.pid = None;
                                entry.status = "CrashLoopBackOff".to_string();
                                entry.consecutive_failures = next_failures;
                                entry.next_retry_at_ms =
                                    Some(retry_now + (delay_secs as i64) * 1000);
                                entry.last_started_at_ms = None;
                                eprintln!(
                                    "[wk3s-daemon] Deployment {} retry #{} failed (next retry in {}s): {:#}",
                                    key, next_failures, delay_secs, e
                                );
                            }
                            dirty = true;
                        }
                    }
                }
            }
        }

        // 4. Evaluate due CronJobs
        let now = Utc::now();
        let cj_keys: Vec<String> = self.state.cron_jobs.keys().cloned().collect();
        for key in cj_keys {
            let Some(cj_state) = self.state.cron_jobs.get(&key).cloned() else {
                continue;
            };
            if cj_state.resource.spec.suspend {
                continue;
            }
            let Ok(sched) = CronSchedule::parse(&cj_state.resource.spec.schedule) else {
                continue;
            };
            let created_dt = DateTime::parse_from_rfc3339(&cj_state.created_at)
                .map(|d| d.with_timezone(&Utc))
                .unwrap_or(now);
            let last_dt = cj_state
                .last_schedule_time
                .as_deref()
                .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                .map(|d| d.with_timezone(&Utc));

            let Some(slot_dt) = sched.check_due(now, last_dt, created_dt) else {
                continue;
            };

            let status_str = self.execute_cron_trigger(&key, &cj_state.resource).await;
            if let Some(entry) = self.state.cron_jobs.get_mut(&key) {
                entry.last_schedule_time =
                    Some(slot_dt.to_rfc3339_opts(chrono::SecondsFormat::Secs, true));
                entry.last_status = Some(status_str);
                entry.run_count += 1;
                dirty = true;
            }
        }

        if dirty {
            let _ = self.save_state();
        }
    }

    async fn execute_cron_trigger(&self, key: &str, cj: &CronJobResource) -> String {
        let ns = cj.metadata.effective_namespace();
        let Ok(trig) = cj.spec.effective_trigger() else {
            return "ERR invalid trigger".to_string();
        };
        let Ok(target) = self.state.resolve_service_target(ns, &trig.service) else {
            return format!("ERR service '{}' not found", trig.service);
        };
        if target.desired_replicas == 0 {
            return "SKIP target stopped (replicas=0)".to_string();
        }

        let mut headers = Vec::with_capacity(trig.headers.len() + 1);
        headers.push(("X-Wk3s-CronJob".to_string(), key.to_string()));
        for (hk, hv) in &trig.headers {
            match self.state.resolve_header_value(ns, hv) {
                Ok(val) => headers.push((hk.clone(), val)),
                Err(e) => return format!("ERR header {}: {}", hk, e),
            }
        }

        match send_loopback_http(
            target.target_port,
            &trig.method,
            &trig.path,
            &headers,
            trig.body.as_deref().map(|s| s.as_bytes()),
            Duration::from_secs(5),
        )
        .await
        {
            Ok(resp) => {
                if resp.reason.is_empty() {
                    format!("{}", resp.status)
                } else {
                    format!("{} {}", resp.status, resp.reason)
                }
            }
            Err(e) => format!("ERR {}", e),
        }
    }

    pub fn refresh_live_statuses(&mut self) {
        let now_ms = Utc::now().timestamp_millis();

        let sts_keys: Vec<String> = self.state.stateful_sets.keys().cloned().collect();
        for key in sts_keys {
            let pid_opt = self.state.stateful_sets.get(&key).and_then(|s| s.pid);
            let alive = pid_opt.map(|p| self.is_pid_alive(p)).unwrap_or(false);
            if let Some(entry) = self.state.stateful_sets.get_mut(&key) {
                if pid_opt.is_some() && !alive {
                    if entry.resource.spec.effective_replicas() > 0 {
                        let _ = apply_unexpected_exit_backoff(
                            &mut entry.status,
                            &mut entry.pid,
                            &mut entry.restarts,
                            &mut entry.consecutive_failures,
                            &mut entry.next_retry_at_ms,
                            &mut entry.last_started_at_ms,
                            now_ms,
                        );
                    } else {
                        entry.status = "Stopped".to_string();
                        entry.pid = None;
                    }
                }
            }
        }

        let dep_keys: Vec<String> = self.state.deployments.keys().cloned().collect();
        for key in dep_keys {
            let pid_opt = self.state.deployments.get(&key).and_then(|d| d.pid);
            let alive = pid_opt.map(|p| self.is_pid_alive(p)).unwrap_or(false);
            if let Some(entry) = self.state.deployments.get_mut(&key) {
                if pid_opt.is_some() && !alive {
                    if entry.resource.spec.effective_replicas() > 0 {
                        let _ = apply_unexpected_exit_backoff(
                            &mut entry.status,
                            &mut entry.pid,
                            &mut entry.restarts,
                            &mut entry.consecutive_failures,
                            &mut entry.next_retry_at_ms,
                            &mut entry.last_started_at_ms,
                            now_ms,
                        );
                    } else {
                        entry.status = "Stopped".to_string();
                        entry.pid = None;
                    }
                }
            }
        }

        if let Some(cpid) = self.state.caddy_pid {
            if !self.is_pid_alive(cpid) {
                self.state.caddy_pid = None;
            }
        }
    }

    pub fn graceful_cluster_down(&mut self) -> Vec<String> {
        let mut lines = Vec::new();

        let dep_keys: Vec<String> = self.state.deployments.keys().cloned().collect();
        for key in dep_keys {
            let pid_opt = self.state.deployments.get(&key).and_then(|d| d.pid);
            if let Some(pid) = pid_opt {
                self.stop_pid(pid, &format!("Deployment/{}", key));
                lines.push(format!("stopped deployment.apps/{} (pid={})", key, pid));
            }
            if let Some(entry) = self.state.deployments.get_mut(&key) {
                entry.pid = None;
                entry.status = "Stopped".to_string();
                entry.consecutive_failures = 0;
                entry.next_retry_at_ms = None;
                entry.last_started_at_ms = None;
            }
        }

        let sts_keys: Vec<String> = self.state.stateful_sets.keys().cloned().collect();
        for key in sts_keys {
            let pid_opt = self.state.stateful_sets.get(&key).and_then(|s| s.pid);
            if let Some(pid) = pid_opt {
                self.stop_pid(pid, &format!("StatefulSet/{}", key));
                lines.push(format!("stopped statefulset.apps/{} (pid={})", key, pid));
            }
            if let Some(entry) = self.state.stateful_sets.get_mut(&key) {
                entry.pid = None;
                entry.status = "Stopped".to_string();
                entry.consecutive_failures = 0;
                entry.next_retry_at_ms = None;
                entry.last_started_at_ms = None;
            }
        }

        if let Some(cpid) = self.state.caddy_pid.take() {
            self.stop_pid(cpid, "caddy-ingress-gateway");
            lines.push(format!("stopped caddy-ingress-gateway (pid={})", cpid));
        }

        let _ = self.save_state();
        lines
    }
}

struct RealtimeSpawnSpec<'a> {
    label: &'a str,
    port: u16,
    wasm_path: &'a str,
    snapshot_path: Option<&'a str>,
    host_command: Option<&'a str>,
    working_dir: Option<&'a str>,
    base_env: &'a BTreeMap<String, String>,
    log_path: &'a Path,
}

fn port_is_free(port: u16) -> bool {
    TcpListener::bind(("127.0.0.1", port)).is_ok()
}

fn apply_unexpected_exit_backoff(
    status: &mut String,
    pid: &mut Option<u32>,
    restarts: &mut u32,
    consecutive_failures: &mut u32,
    next_retry_at_ms: &mut Option<i64>,
    last_started_at_ms: &mut Option<i64>,
    now_ms: i64,
) -> (u32, u64) {
    let ran_ms = last_started_at_ms.map(|started| (now_ms - started).max(0));
    let (new_failures, delay_secs, retry_at) =
        next_crash_backoff_state(*consecutive_failures, ran_ms, now_ms);
    *pid = None;
    *status = "CrashLoopBackOff".to_string();
    *restarts = restarts.saturating_add(1);
    *consecutive_failures = new_failures;
    *next_retry_at_ms = Some(retry_at);
    *last_started_at_ms = None;
    (new_failures, delay_secs)
}

pub fn is_rotated_archive_file(path: &Path) -> bool {
    let name = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or_default();
    name.ends_with(".1") || name.ends_with(".2") || name.ends_with(".3")
}

pub fn rotated_log_path(path: &Path, slot: u8) -> PathBuf {
    let mut os = path.as_os_str().to_os_string();
    os.push(format!(".{}", slot));
    PathBuf::from(os)
}

/// Rotates `path` when its size exceeds `max_bytes`:
/// `.log.2 -> .log.3`, `.log.1 -> .log.2`, copy `path -> .log.1`, then truncate `path` in place
/// so child file descriptors opened with `O_APPEND` continue writing cleanly from offset 0.
pub fn rotate_single_log_if_needed(path: &Path, max_bytes: u64) -> Result<bool> {
    let Ok(meta) = fs::metadata(path) else {
        return Ok(false);
    };
    if !meta.is_file() || meta.len() <= max_bytes {
        return Ok(false);
    }

    let p1 = rotated_log_path(path, 1);
    let p2 = rotated_log_path(path, 2);
    let p3 = rotated_log_path(path, 3);

    if p2.exists() {
        let _ = fs::rename(&p2, &p3);
    }
    if p1.exists() {
        let _ = fs::rename(&p1, &p2);
    }
    fs::copy(path, &p1)
        .with_context(|| format!("failed copying {} -> {}", path.display(), p1.display()))?;
    let _ = OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(path)
        .with_context(|| format!("failed truncating {}", path.display()))?;
    Ok(true)
}

/// Copies an existing `.redb` file to `<db_parent>/backups/<db_stem>-<tag>-<timestamp>.<ext>`
/// and optionally prunes older backups for the same `<db_stem>-<tag>-` prefix beyond `prune_keep`.
pub fn backup_redb_file(
    db_path: &Path,
    tag: &str,
    prune_keep: Option<usize>,
) -> Result<Option<PathBuf>> {
    if !db_path.is_file() {
        return Ok(None);
    }
    let db_parent = db_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let backups_dir = db_parent.join("backups");
    fs::create_dir_all(&backups_dir)
        .with_context(|| format!("failed to create {}", backups_dir.display()))?;

    let stem = db_path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("database");
    let ext = db_path
        .extension()
        .and_then(|s| s.to_str())
        .unwrap_or("redb");
    let ts = Utc::now().format("%Y%m%dT%H%M%S%.6fZ");
    let backup_name = format!("{}-{}-{}.{}", stem, tag, ts, ext);
    let backup_path = backups_dir.join(backup_name);

    fs::copy(db_path, &backup_path).with_context(|| {
        format!(
            "failed to copy {} -> {}",
            db_path.display(),
            backup_path.display()
        )
    })?;
    let _ = set_file_mode_0600(&backup_path);

    if let Some(keep) = prune_keep {
        let prefix = format!("{}-{}-", stem, tag);
        let suffix = format!(".{}", ext);
        if let Ok(entries) = fs::read_dir(&backups_dir) {
            let mut matched: Vec<PathBuf> = entries
                .flatten()
                .map(|e| e.path())
                .filter(|p| {
                    p.is_file()
                        && p.file_name()
                            .and_then(|n| n.to_str())
                            .map(|n| n.starts_with(&prefix) && n.ends_with(&suffix))
                            .unwrap_or(false)
                })
                .collect();
            matched.sort();
            if matched.len() > keep {
                let remove_count = matched.len() - keep;
                for old in matched.into_iter().take(remove_count) {
                    let _ = fs::remove_file(old);
                }
            }
        }
    }

    Ok(Some(backup_path))
}

pub fn read_tail_lines(path: &Path, max_lines: usize) -> String {
    let Ok(raw) = fs::read_to_string(path) else {
        return String::new();
    };
    let all: Vec<&str> = raw.lines().collect();
    let start = all.len().saturating_sub(max_lines);
    all[start..].join("\n")
}

pub async fn run_daemon_loop(paths: Wk3sPaths, gateway_port_override: Option<u16>) -> Result<()> {
    paths.ensure_dirs()?;
    let sock_path = paths.socket_path();
    if sock_path.exists() {
        let _ = fs::remove_file(&sock_path);
    }

    let listener = UnixListener::bind(&sock_path)
        .with_context(|| format!("failed to bind Unix socket {}", sock_path.display()))?;
    fs::write(paths.daemon_pid_path(), format!("{}\n", std::process::id()))?;

    let mut initial_controller =
        DaemonController::load_or_init(paths.clone(), gateway_port_override)?;
    let console_port = initial_controller.state.console_port;
    let gateway_port = initial_controller.state.gateway_port;
    let console_host = initial_controller.state.console_host.clone();

    // Bind Web Management Console TCP listener strictly on loopback 127.0.0.1 before starting Caddy!
    let console_listener = match tokio::net::TcpListener::bind(("127.0.0.1", console_port)).await {
        Ok(l) => l,
        Err(err) => {
            let _ = fs::remove_file(&sock_path);
            let _ = fs::remove_file(paths.daemon_pid_path());
            bail!(
                "failed to bind Web Management Console on 127.0.0.1:{}: {}",
                console_port,
                err
            );
        }
    };

    if let Err(err) = initial_controller.bootstrap_on_startup().await {
        let _ = fs::remove_file(&sock_path);
        let _ = fs::remove_file(paths.daemon_pid_path());
        return Err(err);
    }

    let shared = Arc::new(Mutex::new(initial_controller));
    let shutdown_notify = Arc::new(Notify::new());

    spawn_console_http_server(console_listener, shared.clone(), shutdown_notify.clone());

    eprintln!(
        "[wk3s-daemon] ready (pid={}, gateway=http://*.wasi.localhost:{}, console=http://{}:{} -> 127.0.0.1:{}, sock={})",
        std::process::id(),
        gateway_port,
        console_host,
        gateway_port,
        console_port,
        sock_path.display()
    );

    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let mut sigterm = signal(SignalKind::terminate())?;
    let mut sigint = signal(SignalKind::interrupt())?;

    loop {
        tokio::select! {
            accept_res = listener.accept() => {
                match accept_res {
                    Ok((stream, _addr)) => {
                        let should_shutdown = handle_ipc_connection(stream, &shared).await;
                        if should_shutdown {
                            break;
                        }
                    }
                    Err(e) => {
                        eprintln!("[wk3s-daemon] socket accept error: {}", e);
                    }
                }
            }
            _ = tick.tick() => {
                let mut ctrl = shared.lock().await;
                ctrl.tick_supervisor().await;
            }
            _ = shutdown_notify.notified() => {
                break;
            }
            _ = sigterm.recv() => {
                eprintln!("[wk3s-daemon] received SIGTERM; shutting down workloads cleanly");
                let mut ctrl = shared.lock().await;
                ctrl.graceful_cluster_down();
                break;
            }
            _ = sigint.recv() => {
                eprintln!("[wk3s-daemon] received SIGINT; shutting down workloads cleanly");
                let mut ctrl = shared.lock().await;
                ctrl.graceful_cluster_down();
                break;
            }
        }
    }

    let _ = fs::remove_file(&sock_path);
    let _ = fs::remove_file(paths.daemon_pid_path());
    eprintln!("[wk3s-daemon] clean shutdown complete");
    Ok(())
}

async fn handle_ipc_connection(stream: UnixStream, shared: &Arc<Mutex<DaemonController>>) -> bool {
    let (reader, mut writer) = stream.into_split();
    let mut buf_reader = BufReader::new(reader);
    let mut line = String::new();
    if buf_reader.read_line(&mut line).await.unwrap_or(0) == 0 {
        return false;
    }

    let req: DaemonRequest = match serde_json::from_str(&line) {
        Ok(r) => r,
        Err(e) => {
            let resp = DaemonResponse::Error {
                message: format!("invalid IPC request JSON: {}", e),
            };
            let _ = write_response(&mut writer, &resp).await;
            return false;
        }
    };

    let mut shutdown_after = false;
    let mut controller = shared.lock().await;
    let resp = match req {
        DaemonRequest::Ping => DaemonResponse::Pong {
            daemon_pid: std::process::id(),
            gateway_port: controller.state.gateway_port,
            console_port: controller.state.console_port,
        },
        DaemonRequest::GetState => {
            controller.refresh_live_statuses();
            DaemonResponse::State(Box::new(controller.state.clone()))
        }
        DaemonRequest::GetSyncStatus => {
            let rep = controller.compute_live_sync_status();
            DaemonResponse::SyncStatus(Box::new(rep))
        }
        DaemonRequest::Apply {
            items,
            build,
            restart,
        } => match controller.apply_resources(items, build, restart).await {
            Ok(report) => DaemonResponse::Report(report),
            Err(e) => DaemonResponse::Error {
                message: format!("{:#}", e),
            },
        },
        DaemonRequest::ScaleWorkload {
            namespace,
            kind,
            name,
            replicas,
            auto_sync,
        } => match controller
            .scale_workload(&namespace, &kind, &name, replicas, auto_sync)
            .await
        {
            Ok(report) => DaemonResponse::Report(report),
            Err(e) => DaemonResponse::Error {
                message: format!("{:#}", e),
            },
        },
        DaemonRequest::SyncWriteback { namespace } => {
            match controller.writeback_sync(namespace.as_deref()) {
                Ok(report) => DaemonResponse::Report(report),
                Err(e) => DaemonResponse::Error {
                    message: format!("{:#}", e),
                },
            }
        }
        DaemonRequest::SyncReload {
            prune,
            build,
            restart,
        } => match controller
            .reload_from_services_dir(prune, build, restart)
            .await
        {
            Ok(report) => DaemonResponse::Report(report),
            Err(e) => DaemonResponse::Error {
                message: format!("{:#}", e),
            },
        },
        DaemonRequest::DeleteResources { targets } => {
            match controller.delete_resources(targets).await {
                Ok(report) => DaemonResponse::Report(report),
                Err(e) => DaemonResponse::Error {
                    message: format!("{:#}", e),
                },
            }
        }
        DaemonRequest::DeleteNamespace { namespace } => {
            match controller.delete_namespace(&namespace).await {
                Ok(report) => DaemonResponse::Report(report),
                Err(e) => DaemonResponse::Error {
                    message: format!("{:#}", e),
                },
            }
        }
        DaemonRequest::ClusterDown => {
            let mut lines = controller.graceful_cluster_down();
            lines.push(format!(
                "stopped wk3s-daemon control plane (pid={})",
                std::process::id()
            ));
            shutdown_after = true;
            DaemonResponse::DownAck { lines }
        }
    };
    drop(controller);

    let _ = write_response(&mut writer, &resp).await;
    shutdown_after
}

async fn write_response(
    writer: &mut tokio::net::unix::OwnedWriteHalf,
    resp: &DaemonResponse,
) -> Result<()> {
    let mut payload = serde_json::to_vec(resp)?;
    payload.push(b'\n');
    writer.write_all(&payload).await?;
    writer.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::parse_manifest_str;
    use std::io::Write;

    #[test]
    fn rotates_oversized_logs_with_copy_truncate_preserving_append_fd() {
        let tmp = tempfile::tempdir().unwrap();
        let log_path = tmp.path().join("workload.log");

        // Open an O_APPEND writer before rotation to simulate a running child process FD
        let mut child_fd = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_path)
            .unwrap();

        child_fd.write_all(&[b'A'; 150]).unwrap();
        assert!(rotate_single_log_if_needed(&log_path, 100).unwrap());
        assert_eq!(fs::metadata(&log_path).unwrap().len(), 0);
        assert_eq!(
            fs::metadata(rotated_log_path(&log_path, 1)).unwrap().len(),
            150
        );

        // Existing child append FD writes cleanly at offset 0 without reopening
        child_fd.write_all(&[b'B'; 160]).unwrap();
        assert_eq!(fs::metadata(&log_path).unwrap().len(), 160);
        assert!(rotate_single_log_if_needed(&log_path, 100).unwrap());
        assert_eq!(
            fs::metadata(rotated_log_path(&log_path, 1)).unwrap().len(),
            160
        );
        assert_eq!(
            fs::metadata(rotated_log_path(&log_path, 2)).unwrap().len(),
            150
        );
    }

    #[test]
    fn backs_up_redb_and_prunes_beyond_five_most_recent_files() {
        let tmp = tempfile::tempdir().unwrap();
        let data_dir = tmp.path().join("data");
        fs::create_dir_all(&data_dir).unwrap();
        let db_path = data_dir.join("sample.redb");
        fs::write(&db_path, b"redb-v1").unwrap();

        let mut created = Vec::new();
        for i in 0..7 {
            fs::write(&db_path, format!("redb-rev-{}", i)).unwrap();
            let b = backup_redb_file(&db_path, "pre-migrate", Some(5))
                .unwrap()
                .unwrap();
            created.push(b);
            std::thread::sleep(Duration::from_millis(2));
        }

        let backups_dir = data_dir.join("backups");
        let mut remaining: Vec<PathBuf> = fs::read_dir(&backups_dir)
            .unwrap()
            .flatten()
            .map(|e| e.path())
            .collect();
        remaining.sort();

        assert_eq!(remaining.len(), 5);
        assert!(!created[0].exists());
        assert!(!created[1].exists());
        assert!(created[6].exists());
        assert_eq!(fs::read_to_string(&created[6]).unwrap(), "redb-rev-6");
    }

    #[tokio::test]
    async fn blue_green_reloads_calcit_realtime_deployment_and_rolls_back_on_bad_candidate() {
        let tmp = tempfile::tempdir().unwrap();
        let wk3s_home = tmp.path().join("wk3s-home");
        let app_dir = tmp.path().join("app");
        fs::create_dir_all(&app_dir).unwrap();

        let wasm_file = app_dir.join("realtime.wasm");
        fs::write(&wasm_file, b"wasm-rev-1").unwrap();

        let yaml_v1 = r#"
apiVersion: apps/v1
kind: Deployment
metadata:
  name: rt-demo
  namespace: demo
spec:
  runtime: calcit-realtime
  replicas: 1
  wasm: ./realtime.wasm
  snapshotPath: ./data/state.edn
  hostCommand: python3 -m http.server "$PORT" --bind 127.0.0.1
"#;
        let docs_v1 = parse_manifest_str(yaml_v1, &app_dir).unwrap();
        let mut ctrl =
            DaemonController::load_or_init(Wk3sPaths::from_home(&wk3s_home), Some(18080)).unwrap();

        let ManifestResource::Deployment(dep_v1) = docs_v1[0].clone() else {
            panic!("expected Deployment");
        };
        let act1 = ctrl
            .reconcile_single_deployment(dep_v1.clone(), None, false, false, true)
            .await
            .unwrap();
        assert_eq!(act1, "created");

        let st1 = ctrl.state.deployments.get("demo/rt-demo").cloned().unwrap();
        let pid1 = st1.pid.unwrap();
        let port1 = st1.port;
        assert!(ctrl.is_pid_alive(pid1));

        // Update wasm artifact -> triggers zero-downtime blue/green reload onto a NEW port
        fs::write(&wasm_file, b"wasm-rev-2").unwrap();
        let act2 = ctrl
            .reconcile_single_deployment(dep_v1, None, false, false, true)
            .await
            .unwrap();
        assert_eq!(act2, "configured (blue/green)");

        let st2 = ctrl.state.deployments.get("demo/rt-demo").cloned().unwrap();
        let pid2 = st2.pid.unwrap();
        let port2 = st2.port;
        assert_ne!(
            port1, port2,
            "blue/green reload must allocate a distinct port"
        );
        assert_ne!(pid1, pid2);
        assert!(ctrl.is_pid_alive(pid2));
        assert!(
            !ctrl.is_pid_alive(pid1),
            "old blue/green PID should be drained and stopped"
        );

        // Broken candidate failing readiness must roll back cleanly WITHOUT killing pid2!
        let yaml_bad = r#"
apiVersion: apps/v1
kind: Deployment
metadata:
  name: rt-demo
  namespace: demo
spec:
  runtime: calcit-realtime
  replicas: 1
  wasm: ./realtime.wasm
  hostCommand: exit 1
"#;
        let docs_bad = parse_manifest_str(yaml_bad, &app_dir).unwrap();
        let ManifestResource::Deployment(dep_bad) = docs_bad[0].clone() else {
            panic!("expected Deployment");
        };
        let res_bad = ctrl
            .reconcile_single_deployment(dep_bad, None, false, true, true)
            .await;
        assert!(res_bad.is_err());
        assert!(
            ctrl.is_pid_alive(pid2),
            "previous healthy instance pid2 must remain alive when candidate fails readiness"
        );
        assert_eq!(
            ctrl.state.deployments.get("demo/rt-demo").unwrap().port,
            port2
        );

        ctrl.graceful_cluster_down();
    }

    #[tokio::test]
    async fn supervisor_sets_crash_loop_backoff_and_explicit_restart_clears_it_immediately() {
        let tmp = tempfile::tempdir().unwrap();
        let wk3s_home = tmp.path().join("wk3s-home");
        let app_dir = tmp.path().join("app");
        fs::create_dir_all(&app_dir).unwrap();
        fs::write(app_dir.join("app.wasm"), b"wasm-v1").unwrap();

        let yaml = r#"
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: crashy-ws
  namespace: demo
spec:
  runtime: calcit-realtime
  replicas: 1
  wasm: ./app.wasm
  snapshotPath: ./data/ws-snapshot.edn
  hostCommand: python3 -m http.server "$PORT" --bind 127.0.0.1
"#;
        let docs = parse_manifest_str(yaml, &app_dir).unwrap();
        let mut ctrl =
            DaemonController::load_or_init(Wk3sPaths::from_home(&wk3s_home), Some(18081)).unwrap();

        let ManifestResource::StatefulSet(sts) = docs[0].clone() else {
            panic!("expected StatefulSet");
        };
        ctrl.reconcile_single_statefulset(sts, None, false, false, true)
            .await
            .unwrap();

        let pid1 = ctrl.state.stateful_sets["demo/crashy-ws"].pid.unwrap();
        // Simulate an unexpected crash of the child process
        ctrl.stop_pid(pid1, "simulate-crash");
        // Put pid1 back in state so tick_supervisor observes an unexpected dead PID
        if let Some(entry) = ctrl.state.stateful_sets.get_mut("demo/crashy-ws") {
            entry.pid = Some(pid1);
            // Pretend it already had 2 prior rapid crashes so next delay is 4s (won't fire immediately)
            entry.consecutive_failures = 2;
        }

        ctrl.tick_supervisor().await;
        let crashed_state = &ctrl.state.stateful_sets["demo/crashy-ws"];
        assert_eq!(crashed_state.status, "CrashLoopBackOff");
        assert!(crashed_state.pid.is_none());
        assert_eq!(crashed_state.consecutive_failures, 3);
        assert_eq!(crashed_state.restarts, 1);
        assert!(crashed_state.next_retry_at_ms.is_some());

        // Another immediate tick before 4s backoff timer expires keeps it in CrashLoopBackOff
        ctrl.tick_supervisor().await;
        assert_eq!(
            ctrl.state.stateful_sets["demo/crashy-ws"].status,
            "CrashLoopBackOff"
        );
        assert!(ctrl.state.stateful_sets["demo/crashy-ws"].pid.is_none());

        // Explicit restart immediately clears CrashLoopBackOff and starts the process right away!
        ctrl.restart_workload("demo", "StatefulSet", "crashy-ws", false)
            .await
            .unwrap();
        let recovered = &ctrl.state.stateful_sets["demo/crashy-ws"];
        assert_eq!(recovered.status, "Running");
        assert!(recovered.pid.is_some());
        assert_eq!(recovered.consecutive_failures, 0);
        assert!(recovered.next_retry_at_ms.is_none());

        ctrl.graceful_cluster_down();
    }
}
