use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use chrono::Utc;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, Notify};

use crate::daemon::DaemonController;
use crate::k8s_export::{export_resources_to_k8s_yaml, K8sExportOptions, DEFAULT_K8S_IMAGE_PREFIX};
use crate::launchd::{
    query_launch_agent_status_for_paths, set_launch_agent_enabled_from_daemon, LAUNCHD_LABEL,
};
use crate::model::{ns_key, split_ns_key, ANNOTATION_ORIGIN_MANIFEST, ANNOTATION_PROJECT_DIR};
use crate::paths::format_age;
use crate::sync::{
    collect_live_namespace_resources, render_namespace_manifest_yaml, scan_namespace_manifest_files,
};

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ProcessMetrics {
    pub rss_kb: u64,
    pub cpu_percent: f32,
}

impl ProcessMetrics {
    pub fn rss_bytes(&self) -> u64 {
        self.rss_kb.saturating_mul(1024)
    }

    pub fn format_rss_mb(&self) -> String {
        format!("{:.1} MB", self.rss_kb as f64 / 1024.0)
    }

    pub fn rounded_cpu_percent(&self) -> f64 {
        ((self.cpu_percent as f64) * 10.0).round() / 10.0
    }
}

pub fn parse_ps_metrics_output(raw: &str) -> BTreeMap<u32, ProcessMetrics> {
    let mut map = BTreeMap::new();
    for line in raw.lines() {
        let mut parts = line.split_whitespace();
        let (Some(pid_raw), Some(rss_raw), Some(cpu_raw)) =
            (parts.next(), parts.next(), parts.next())
        else {
            continue;
        };
        let Ok(pid) = pid_raw.parse::<u32>() else {
            continue;
        };
        if pid == 0 {
            continue;
        }
        let Ok(rss_kb) = rss_raw.parse::<u64>() else {
            continue;
        };
        let cpu_norm = cpu_raw.replace(',', ".");
        let Ok(cpu_percent) = cpu_norm.parse::<f32>() else {
            continue;
        };
        map.insert(
            pid,
            ProcessMetrics {
                rss_kb,
                cpu_percent,
            },
        );
    }
    map
}

pub fn sample_process_metrics(pids: &[u32]) -> BTreeMap<u32, ProcessMetrics> {
    let unique: Vec<String> = pids
        .iter()
        .copied()
        .filter(|&p| p > 0)
        .collect::<BTreeSet<u32>>()
        .into_iter()
        .map(|p| p.to_string())
        .collect();
    if unique.is_empty() {
        return BTreeMap::new();
    }
    let csv = unique.join(",");
    let Ok(out) = Command::new("ps")
        .env("LC_ALL", "C")
        .args(["-o", "pid=,rss=,%cpu=", "-p", &csv])
        .output()
    else {
        return BTreeMap::new();
    };
    if out.stdout.is_empty() {
        return BTreeMap::new();
    }
    parse_ps_metrics_output(&String::from_utf8_lossy(&out.stdout))
}

const CONSOLE_HTML: &str = include_str!("console_ui.html");
const MAX_HTTP_HEADER_BYTES: usize = 32 * 1024;
const MAX_HTTP_BODY_BYTES: usize = 1024 * 1024;

#[derive(Debug)]
struct ParsedHttpRequest {
    method: String,
    path: String,
    query: BTreeMap<String, String>,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

pub fn spawn_console_http_server(
    listener: TcpListener,
    shared: Arc<Mutex<DaemonController>>,
    _shutdown_notify: Arc<Notify>,
) {
    tokio::spawn(async move {
        loop {
            let Ok((stream, _peer)) = listener.accept().await else {
                continue;
            };
            let ctrl = shared.clone();
            tokio::spawn(async move {
                if let Err(err) = handle_http_client(stream, ctrl).await {
                    let _ = err;
                }
            });
        }
    });
}

async fn handle_http_client(
    mut stream: TcpStream,
    shared: Arc<Mutex<DaemonController>>,
) -> Result<()> {
    let req = tokio::time::timeout(Duration::from_secs(15), read_http_request(&mut stream))
        .await
        .context("HTTP read timeout")??;

    if req.method == "OPTIONS" {
        if validate_console_csrf_headers(&req.headers).is_err() {
            return write_error_json(
                &mut stream,
                403,
                "forbidden: cross-origin preflight rejected",
            )
            .await;
        }
        return write_http_response(&mut stream, 204, "No Content", "text/plain", b"").await;
    }

    let is_head = req.method == "HEAD";
    let effective_method = if is_head { "GET" } else { req.method.as_str() };

    if effective_method == "POST" && req.path.starts_with("/api/") {
        if let Err(reason) = validate_console_csrf_headers(&req.headers) {
            return write_error_json(&mut stream, 403, reason).await;
        }
    }

    match (effective_method, req.path.as_str()) {
        ("GET", "/") | ("GET", "/index.html") => {
            write_http_response_ext(
                &mut stream,
                200,
                "OK",
                "text/html; charset=utf-8",
                CONSOLE_HTML.as_bytes(),
                is_head,
            )
            .await
        }
        ("GET", "/healthz") => {
            let body = serde_json::to_vec(&json!({ "ok": true, "service": "wk3s-console" }))?;
            write_http_response(
                &mut stream,
                200,
                "OK",
                "application/json; charset=utf-8",
                &body,
            )
            .await
        }
        ("GET", "/api/gateway-status") => {
            let payload = {
                let mut ctrl = shared.lock().await;
                ctrl.refresh_live_statuses();
                build_gateway_status_json(&ctrl)
            };
            write_json_response(&mut stream, 200, &payload).await
        }
        ("GET", "/api/state") => {
            let payload = {
                let mut ctrl = shared.lock().await;
                ctrl.refresh_live_statuses();
                build_console_state_json(&mut ctrl)
            };
            write_json_response(&mut stream, 200, &payload).await
        }
        ("GET", "/api/sync-status") => {
            let report = {
                let mut ctrl = shared.lock().await;
                ctrl.compute_live_sync_status()
            };
            write_json_response(&mut stream, 200, &serde_json::to_value(report)?).await
        }
        ("GET", "/api/yaml") => {
            let ns = req
                .query
                .get("namespace")
                .cloned()
                .unwrap_or_else(|| "default".to_string());
            let result = {
                let ctrl = shared.lock().await;
                let sdir = ctrl.services_dir();
                let mapped = scan_namespace_manifest_files(&sdir);
                let mapped_path = mapped.get(&ns).cloned();
                let disk_yaml = mapped_path
                    .as_ref()
                    .and_then(|p| fs::read_to_string(p).ok());
                let live_yaml = render_namespace_manifest_yaml(&ctrl.state, &ns);
                (mapped_path, disk_yaml, live_yaml)
            };
            match result.2 {
                Ok(live_yaml) => {
                    let mapped_file = result.0.as_ref().map(|p| {
                        p.file_name()
                            .unwrap_or_default()
                            .to_string_lossy()
                            .into_owned()
                    });
                    let mapped_path = result.0.map(|p| p.to_string_lossy().into_owned());
                    write_json_response(
                        &mut stream,
                        200,
                        &json!({
                            "ok": true,
                            "namespace": ns,
                            "mapped_file": mapped_file,
                            "mapped_path": mapped_path,
                            "live_yaml": live_yaml,
                            "disk_yaml": result.1,
                        }),
                    )
                    .await
                }
                Err(e) => write_error_json(&mut stream, 404, &format!("{:#}", e)).await,
            }
        }
        ("GET", "/api/export-k8s") => {
            let ns = req
                .query
                .get("namespace")
                .cloned()
                .unwrap_or_else(|| "default".to_string());
            let image_prefix = req
                .query
                .get("image_prefix")
                .cloned()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| DEFAULT_K8S_IMAGE_PREFIX.to_string());
            let exported = {
                let ctrl = shared.lock().await;
                let resources = collect_live_namespace_resources(&ctrl.state, &ns);
                if resources.is_empty() {
                    Err(anyhow::anyhow!(
                        "namespace '{}' contains no resources to export",
                        ns
                    ))
                } else {
                    export_resources_to_k8s_yaml(
                        &resources,
                        &K8sExportOptions {
                            image_prefix: image_prefix.clone(),
                        },
                    )
                }
            };
            match exported {
                Ok(k8s_yaml) => {
                    write_json_response(
                        &mut stream,
                        200,
                        &json!({
                            "ok": true,
                            "namespace": ns,
                            "image_prefix": image_prefix,
                            "k8s_yaml": k8s_yaml,
                        }),
                    )
                    .await
                }
                Err(e) => write_error_json(&mut stream, 404, &format!("{:#}", e)).await,
            }
        }
        ("GET", "/api/logs") => {
            let target = req
                .query
                .get("target")
                .cloned()
                .unwrap_or_else(|| "caddy".to_string());
            let ns = req
                .query
                .get("namespace")
                .cloned()
                .unwrap_or_else(|| "default".to_string());
            let kind = req.query.get("kind").map(|s| s.as_str());
            let tail: usize = req
                .query
                .get("tail")
                .and_then(|s| s.parse().ok())
                .unwrap_or(120)
                .min(1000);

            let res = {
                let ctrl = shared.lock().await;
                ctrl.read_logs_snapshot(&target, kind, &ns, tail)
            };
            match res {
                Ok(logs) => {
                    write_json_response(
                        &mut stream,
                        200,
                        &json!({
                            "ok": true,
                            "target": target,
                            "namespace": ns,
                            "logs": logs,
                        }),
                    )
                    .await
                }
                Err(e) => write_error_json(&mut stream, 400, &format!("{:#}", e)).await,
            }
        }
        ("POST", "/api/workloads/scale") => {
            #[derive(Deserialize)]
            struct ScaleReq {
                namespace: String,
                kind: String,
                name: String,
                replicas: u32,
                #[serde(default = "default_true")]
                auto_sync: bool,
            }
            let payload: ScaleReq = match serde_json::from_slice(&req.body) {
                Ok(p) => p,
                Err(e) => return write_error_json(&mut stream, 400, &e.to_string()).await,
            };
            let res = {
                let mut ctrl = shared.lock().await;
                ctrl.scale_workload(
                    &payload.namespace,
                    &payload.kind,
                    &payload.name,
                    payload.replicas,
                    payload.auto_sync,
                )
                .await
            };
            match res {
                Ok(rep) => {
                    write_json_response(
                        &mut stream,
                        200,
                        &json!({ "ok": true, "lines": rep.lines }),
                    )
                    .await
                }
                Err(e) => write_error_json(&mut stream, 400, &format!("{:#}", e)).await,
            }
        }
        ("POST", "/api/workloads/restart") => {
            #[derive(Deserialize)]
            struct RestartReq {
                namespace: String,
                kind: String,
                name: String,
                #[serde(default)]
                build: bool,
            }
            let payload: RestartReq = match serde_json::from_slice(&req.body) {
                Ok(p) => p,
                Err(e) => return write_error_json(&mut stream, 400, &e.to_string()).await,
            };
            let res = {
                let mut ctrl = shared.lock().await;
                ctrl.restart_workload(
                    &payload.namespace,
                    &payload.kind,
                    &payload.name,
                    payload.build,
                )
                .await
            };
            match res {
                Ok(rep) => {
                    write_json_response(
                        &mut stream,
                        200,
                        &json!({ "ok": true, "lines": rep.lines }),
                    )
                    .await
                }
                Err(e) => write_error_json(&mut stream, 400, &format!("{:#}", e)).await,
            }
        }
        ("POST", "/api/ingresses/host") => {
            #[derive(Deserialize)]
            struct HostReq {
                namespace: String,
                ingress: String,
                #[serde(default)]
                old_host: Option<String>,
                new_host: String,
                #[serde(default = "default_true")]
                auto_sync: bool,
            }
            let payload: HostReq = match serde_json::from_slice(&req.body) {
                Ok(p) => p,
                Err(e) => return write_error_json(&mut stream, 400, &e.to_string()).await,
            };
            let res = {
                let mut ctrl = shared.lock().await;
                ctrl.update_ingress_host(
                    &payload.namespace,
                    &payload.ingress,
                    payload.old_host.as_deref(),
                    &payload.new_host,
                    payload.auto_sync,
                )
                .await
            };
            match res {
                Ok(rep) => {
                    write_json_response(
                        &mut stream,
                        200,
                        &json!({ "ok": true, "lines": rep.lines }),
                    )
                    .await
                }
                Err(e) => write_error_json(&mut stream, 400, &format!("{:#}", e)).await,
            }
        }
        ("POST", "/api/cronjobs/toggle") => {
            #[derive(Deserialize)]
            struct ToggleCronReq {
                namespace: String,
                name: String,
                suspend: bool,
                #[serde(default = "default_true")]
                auto_sync: bool,
            }
            let payload: ToggleCronReq = match serde_json::from_slice(&req.body) {
                Ok(p) => p,
                Err(e) => return write_error_json(&mut stream, 400, &e.to_string()).await,
            };
            let res = {
                let mut ctrl = shared.lock().await;
                ctrl.toggle_cronjob_suspend(
                    &payload.namespace,
                    &payload.name,
                    payload.suspend,
                    payload.auto_sync,
                )
            };
            match res {
                Ok(rep) => {
                    write_json_response(
                        &mut stream,
                        200,
                        &json!({ "ok": true, "lines": rep.lines }),
                    )
                    .await
                }
                Err(e) => write_error_json(&mut stream, 400, &format!("{:#}", e)).await,
            }
        }
        ("POST", "/api/cronjobs/trigger") => {
            #[derive(Deserialize)]
            struct TriggerCronReq {
                namespace: String,
                name: String,
            }
            let payload: TriggerCronReq = match serde_json::from_slice(&req.body) {
                Ok(p) => p,
                Err(e) => return write_error_json(&mut stream, 400, &e.to_string()).await,
            };
            let res = {
                let mut ctrl = shared.lock().await;
                ctrl.trigger_cronjob_now(&payload.namespace, &payload.name)
                    .await
            };
            match res {
                Ok(rep) => {
                    write_json_response(
                        &mut stream,
                        200,
                        &json!({ "ok": true, "lines": rep.lines }),
                    )
                    .await
                }
                Err(e) => write_error_json(&mut stream, 400, &format!("{:#}", e)).await,
            }
        }
        ("POST", "/api/sync/writeback") => {
            #[derive(Deserialize, Default)]
            struct WritebackReq {
                #[serde(default)]
                namespace: Option<String>,
            }
            let payload: WritebackReq = if req.body.is_empty() {
                WritebackReq::default()
            } else {
                match serde_json::from_slice(&req.body) {
                    Ok(p) => p,
                    Err(e) => return write_error_json(&mut stream, 400, &e.to_string()).await,
                }
            };
            let res = {
                let mut ctrl = shared.lock().await;
                ctrl.writeback_sync(payload.namespace.as_deref())
            };
            match res {
                Ok(rep) => {
                    write_json_response(
                        &mut stream,
                        200,
                        &json!({ "ok": true, "lines": rep.lines }),
                    )
                    .await
                }
                Err(e) => write_error_json(&mut stream, 400, &format!("{:#}", e)).await,
            }
        }
        ("POST", "/api/sync/reload") => {
            #[derive(Deserialize, Default)]
            struct ReloadReq {
                #[serde(default)]
                prune: bool,
                #[serde(default)]
                build: bool,
                #[serde(default)]
                restart: bool,
            }
            let payload: ReloadReq = if req.body.is_empty() {
                ReloadReq::default()
            } else {
                match serde_json::from_slice(&req.body) {
                    Ok(p) => p,
                    Err(e) => return write_error_json(&mut stream, 400, &e.to_string()).await,
                }
            };
            let res = {
                let mut ctrl = shared.lock().await;
                ctrl.reload_from_services_dir(payload.prune, payload.build, payload.restart)
                    .await
            };
            match res {
                Ok(rep) => {
                    write_json_response(
                        &mut stream,
                        200,
                        &json!({ "ok": true, "lines": rep.lines }),
                    )
                    .await
                }
                Err(e) => write_error_json(&mut stream, 400, &format!("{:#}", e)).await,
            }
        }
        ("GET", "/api/backups") => {
            let ns = req
                .query
                .get("namespace")
                .cloned()
                .unwrap_or_else(|| "default".to_string());
            let listing = {
                let ctrl = shared.lock().await;
                ctrl.list_unionid_backups(&ns)
            };
            write_json_response(
                &mut stream,
                200,
                &json!({
                    "ok": true,
                    "namespace": listing.namespace,
                    "has_unionid": listing.has_unionid,
                    "databases": listing.databases,
                    "backups": listing.backups,
                }),
            )
            .await
        }
        ("POST", "/api/workloads/backup") => {
            #[derive(Deserialize)]
            struct BackupReq {
                namespace: String,
                #[serde(default)]
                name: Option<String>,
            }
            let payload: BackupReq = match serde_json::from_slice(&req.body) {
                Ok(p) => p,
                Err(e) => return write_error_json(&mut stream, 400, &e.to_string()).await,
            };
            let res = {
                let ctrl = shared.lock().await;
                ctrl.backup_unionid_databases(&payload.namespace, payload.name.as_deref())
            };
            match res {
                Ok(created) => {
                    let first = created.first();
                    write_json_response(
                        &mut stream,
                        200,
                        &json!({
                            "ok": true,
                            "namespace": payload.namespace,
                            "filename": first.map(|e| e.filename.as_str()),
                            "size_bytes": first.map(|e| e.size_bytes),
                            "modified_at": first.map(|e| e.modified_at.as_str()),
                            "db_name": first.map(|e| e.db_name.as_str()),
                            "created": created,
                        }),
                    )
                    .await
                }
                Err(e) => write_error_json(&mut stream, 400, &format!("{:#}", e)).await,
            }
        }
        ("POST", "/api/system/launchd") => {
            #[derive(Deserialize)]
            struct LaunchdToggleReq {
                enabled: bool,
            }
            let payload: LaunchdToggleReq = match serde_json::from_slice(&req.body) {
                Ok(p) => p,
                Err(e) => return write_error_json(&mut stream, 400, &e.to_string()).await,
            };
            let res = {
                let ctrl = shared.lock().await;
                set_launch_agent_enabled_from_daemon(
                    &ctrl.paths,
                    ctrl.state.gateway_port,
                    payload.enabled,
                )
            };
            match res {
                Ok(st) => {
                    write_json_response(
                        &mut stream,
                        200,
                        &json!({
                            "ok": true,
                            "enabled": st.installed,
                            "launchd": {
                                "installed": st.installed,
                                "loaded": st.loaded,
                                "label": st.label,
                                "plist_path": st.plist_path.to_string_lossy(),
                                "detail": st.launchctl_detail,
                            },
                        }),
                    )
                    .await
                }
                Err(e) => write_error_json(&mut stream, 400, &format!("{:#}", e)).await,
            }
        }
        ("POST", "/api/sync/import-project") => {
            #[derive(Deserialize)]
            struct ImportReq {
                project_dir: String,
                #[serde(default = "default_true")]
                apply: bool,
            }
            let payload: ImportReq = match serde_json::from_slice(&req.body) {
                Ok(p) => p,
                Err(e) => return write_error_json(&mut stream, 400, &e.to_string()).await,
            };
            let res = {
                let mut ctrl = shared.lock().await;
                ctrl.import_project_and_optionally_apply(&payload.project_dir, payload.apply)
                    .await
            };
            match res {
                Ok(rep) => {
                    write_json_response(
                        &mut stream,
                        200,
                        &json!({ "ok": true, "lines": rep.lines }),
                    )
                    .await
                }
                Err(e) => write_error_json(&mut stream, 400, &format!("{:#}", e)).await,
            }
        }
        _ => write_error_json(&mut stream, 404, "endpoint not found").await,
    }
}

fn default_true() -> bool {
    true
}

fn build_launchd_json(ctrl: &DaemonController) -> Value {
    match query_launch_agent_status_for_paths(&ctrl.paths) {
        Ok(st) => json!({
            "installed": st.installed,
            "loaded": st.loaded,
            "label": st.label,
            "plist_path": st.plist_path.to_string_lossy(),
            "detail": st.launchctl_detail,
        }),
        Err(_) => json!({
            "installed": false,
            "loaded": false,
            "label": LAUNCHD_LABEL,
            "plist_path": Value::Null,
            "detail": Value::Null,
        }),
    }
}

fn build_gateway_status_json(ctrl: &DaemonController) -> Value {
    let st = &ctrl.state;
    let mut pids = Vec::new();
    if let Some(cpid) = st.caddy_pid {
        pids.push(cpid);
    }
    let metrics_map = sample_process_metrics(&pids);
    let caddy_metrics = st.caddy_pid.and_then(|cpid| metrics_map.get(&cpid));

    let mut routes = Vec::new();
    for ing in st.ingresses.values() {
        let ns = ing.resource.metadata.effective_namespace();
        for rule in &ing.resource.spec.rules {
            for p in &rule.http.paths {
                if let Some(static_dir) = &p.static_dir {
                    routes.push(json!({
                        "namespace": ns,
                        "ingress": ing.resource.metadata.name,
                        "host": rule.host,
                        "url": format!("http://{}:{}{}", rule.host, st.gateway_port, p.path),
                        "static_dir": static_dir,
                        "service": Value::Null,
                        "target_port": Value::Null,
                        "desired_replicas": 1,
                    }));
                } else if let Some(backend) = &p.backend {
                    let target_info = st.resolve_service_target(ns, &backend.service.name).ok();
                    routes.push(json!({
                        "namespace": ns,
                        "ingress": ing.resource.metadata.name,
                        "host": rule.host,
                        "url": format!("http://{}:{}{}", rule.host, st.gateway_port, p.path),
                        "service": backend.service.name,
                        "target_port": target_info.as_ref().map(|t| t.target_port),
                        "desired_replicas": target_info.as_ref().map(|t| t.desired_replicas),
                    }));
                }
            }
        }
    }
    json!({
        "gateway": "wk3s-caddy-ingress",
        "gateway_port": st.gateway_port,
        "console_url": format!("http://{}:{}", st.console_host, st.gateway_port),
        "console_loopback": format!("http://127.0.0.1:{}", st.console_port),
        "caddy_pid": st.caddy_pid,
        "rss_bytes": caddy_metrics.map(|m| m.rss_bytes()),
        "rss_mb": caddy_metrics.map(|m| m.format_rss_mb()),
        "cpu_percent": caddy_metrics.map(|m| m.rounded_cpu_percent()),
        "daemon_pid": std::process::id(),
        "services_dir": ctrl.services_dir().to_string_lossy(),
        "launchd": build_launchd_json(ctrl),
        "routes": routes,
    })
}

fn build_console_state_json(ctrl: &mut DaemonController) -> Value {
    let sdir = ctrl.services_dir();
    let mapped_files = scan_namespace_manifest_files(&sdir);
    let launchd_json = build_launchd_json(ctrl);
    let st = &ctrl.state;

    // Sample live RSS & CPU% for Caddy + all active running workloads in one batched `ps` call
    let mut pids_to_sample = Vec::new();
    if let Some(cpid) = st.caddy_pid {
        pids_to_sample.push(cpid);
    }
    for dep in st.deployments.values() {
        if dep.resource.spec.effective_replicas() > 0 && dep.status == "Running" {
            if let Some(pid) = dep.pid {
                pids_to_sample.push(pid);
            }
        }
    }
    for sts in st.stateful_sets.values() {
        if sts.resource.spec.effective_replicas() > 0 && sts.status == "Running" {
            if let Some(pid) = sts.pid {
                pids_to_sample.push(pid);
            }
        }
    }
    let metrics_map = sample_process_metrics(&pids_to_sample);
    let caddy_metrics = st.caddy_pid.and_then(|cpid| metrics_map.get(&cpid));
    let mut workloads_rss_kb: u64 = 0;

    // Map (namespace, target_kind, target_workload) -> Vec<(ingress_name, host, url, service_name)>
    let mut workload_domains: BTreeMap<(String, String, String), Vec<Value>> = BTreeMap::new();
    for ing in st.ingresses.values() {
        let ns = ing.resource.metadata.effective_namespace().to_string();
        let ing_name = ing.resource.metadata.name.clone();
        for rule in &ing.resource.spec.rules {
            for p in &rule.http.paths {
                if let Some(backend) = &p.backend {
                    if let Ok(target) = st.resolve_service_target(&ns, &backend.service.name) {
                        workload_domains
                            .entry((
                                ns.clone(),
                                target.target_kind.clone(),
                                target.target_workload.clone(),
                            ))
                            .or_default()
                            .push(json!({
                                "ingress": ing_name,
                                "host": rule.host,
                                "path": p.path,
                                "url": format!("http://{}:{}{}", rule.host, st.gateway_port, p.path),
                                "service": backend.service.name,
                            }));
                    }
                }
            }
        }
    }

    let now_ms = Utc::now().timestamp_millis();
    let mut workloads = Vec::new();

    for (k, dep) in &st.deployments {
        let (ns, name) = split_ns_key(k);
        let desired = dep.resource.spec.effective_replicas();
        let is_running = desired > 0 && dep.status == "Running";
        let ready = if desired == 0 {
            "0/0"
        } else if dep.status == "Running" {
            "1/1"
        } else {
            "0/1"
        };
        let proc_m = if is_running {
            dep.pid.and_then(|p| metrics_map.get(&p))
        } else {
            None
        };
        if let Some(m) = proc_m {
            workloads_rss_kb = workloads_rss_kb.saturating_add(m.rss_kb);
        }
        let mapped_file = mapped_files.get(ns).map(|p| {
            p.file_name()
                .unwrap_or_default()
                .to_string_lossy()
                .into_owned()
        });
        let ns_ann = st.namespaces.get(ns).map(|n| &n.annotations);
        let origin_manifest = dep
            .resource
            .metadata
            .annotations
            .get(ANNOTATION_ORIGIN_MANIFEST)
            .or_else(|| ns_ann.and_then(|a| a.get(ANNOTATION_ORIGIN_MANIFEST)))
            .cloned();
        let project_dir = dep
            .resource
            .metadata
            .annotations
            .get(ANNOTATION_PROJECT_DIR)
            .or_else(|| ns_ann.and_then(|a| a.get(ANNOTATION_PROJECT_DIR)))
            .cloned();

        let domains = workload_domains
            .get(&(ns.to_string(), "Deployment".to_string(), name.to_string()))
            .cloned()
            .unwrap_or_default();

        let retry_in_secs = dep
            .next_retry_at_ms
            .map(|due| ((due - now_ms + 999) / 1000).max(0));

        workloads.push(json!({
            "key": k,
            "namespace": ns,
            "kind": "Deployment",
            "name": name,
            "runtime": dep.resource.spec.runtime,
            "replicas": desired,
            "ready": ready,
            "status": if desired == 0 { "Stopped" } else { dep.status.as_str() },
            "pid": dep.pid,
            "rss_bytes": proc_m.map(|m| m.rss_bytes()),
            "rss_mb": proc_m.map(|m| m.format_rss_mb()),
            "cpu_percent": proc_m.map(|m| m.rounded_cpu_percent()),
            "port": dep.port,
            "endpoint": format!("127.0.0.1:{}", dep.port),
            "wasm": dep.resource.spec.wasm,
            "wasm_sha256": dep.wasm_sha256,
            "snapshot_path": dep.resource.spec.snapshot_path,
            "has_build_command": dep.resource.spec.build_command.is_some(),
            "build_command": dep.resource.spec.build_command,
            "upstreams": dep.resolved_upstreams,
            "restarts": dep.restarts,
            "consecutive_failures": dep.consecutive_failures,
            "next_retry_at_ms": dep.next_retry_at_ms,
            "retry_in_secs": retry_in_secs,
            "age": format_age(&dep.created_at),
            "domains": domains,
            "mapped_file": mapped_file,
            "applied_from_path": dep.applied_from_path,
            "origin_manifest": origin_manifest,
            "project_dir": project_dir,
        }));
    }

    for (k, sts) in &st.stateful_sets {
        let (ns, name) = split_ns_key(k);
        let desired = sts.resource.spec.effective_replicas();
        let is_running = desired > 0 && sts.status == "Running";
        let ready = if desired == 0 {
            "0/0"
        } else if sts.status == "Running" {
            "1/1"
        } else {
            "0/1"
        };
        let proc_m = if is_running {
            sts.pid.and_then(|p| metrics_map.get(&p))
        } else {
            None
        };
        if let Some(m) = proc_m {
            workloads_rss_kb = workloads_rss_kb.saturating_add(m.rss_kb);
        }
        let mapped_file = mapped_files.get(ns).map(|p| {
            p.file_name()
                .unwrap_or_default()
                .to_string_lossy()
                .into_owned()
        });
        let db_path = sts
            .resource
            .spec
            .unionid
            .as_ref()
            .map(|u| u.db_path.clone());
        let domains = workload_domains
            .get(&(ns.to_string(), "StatefulSet".to_string(), name.to_string()))
            .cloned()
            .unwrap_or_default();

        let retry_in_secs = sts
            .next_retry_at_ms
            .map(|due| ((due - now_ms + 999) / 1000).max(0));

        workloads.push(json!({
            "key": k,
            "namespace": ns,
            "kind": "StatefulSet",
            "name": name,
            "runtime": sts.resource.spec.runtime,
            "replicas": desired,
            "ready": ready,
            "status": if desired == 0 { "Stopped" } else { sts.status.as_str() },
            "pid": sts.pid,
            "rss_bytes": proc_m.map(|m| m.rss_bytes()),
            "rss_mb": proc_m.map(|m| m.format_rss_mb()),
            "cpu_percent": proc_m.map(|m| m.rounded_cpu_percent()),
            "port": sts.port,
            "endpoint": format!("127.0.0.1:{}", sts.port),
            "db_path": db_path,
            "wasm": sts.resource.spec.wasm,
            "snapshot_path": sts.resource.spec.snapshot_path,
            "has_build_command": sts.resource.spec.build_command.is_some(),
            "restarts": sts.restarts,
            "consecutive_failures": sts.consecutive_failures,
            "next_retry_at_ms": sts.next_retry_at_ms,
            "retry_in_secs": retry_in_secs,
            "age": format_age(&sts.created_at),
            "domains": domains,
            "mapped_file": mapped_file,
            "applied_from_path": sts.applied_from_path,
        }));
    }

    // Sort workloads: mapped filename order first, then namespace, then Deployment before StatefulSet
    workloads.sort_by(|a, b| {
        let af = a["mapped_file"].as_str().unwrap_or("zzzz");
        let bf = b["mapped_file"].as_str().unwrap_or("zzzz");
        af.cmp(bf)
            .then_with(|| {
                a["namespace"]
                    .as_str()
                    .unwrap_or("")
                    .cmp(b["namespace"].as_str().unwrap_or(""))
            })
            .then_with(|| {
                a["kind"]
                    .as_str()
                    .unwrap_or("")
                    .cmp(b["kind"].as_str().unwrap_or(""))
            })
            .then_with(|| {
                a["name"]
                    .as_str()
                    .unwrap_or("")
                    .cmp(b["name"].as_str().unwrap_or(""))
            })
    });

    let mut cron_jobs = Vec::new();
    for (k, cj) in &st.cron_jobs {
        let (ns, name) = split_ns_key(k);
        let trig = cj.resource.spec.effective_trigger().ok();
        let mapped_file = mapped_files.get(ns).map(|p| {
            p.file_name()
                .unwrap_or_default()
                .to_string_lossy()
                .into_owned()
        });
        cron_jobs.push(json!({
            "key": k,
            "namespace": ns,
            "name": name,
            "schedule": cj.resource.spec.schedule,
            "suspend": cj.resource.spec.suspend,
            "service": trig.map(|t| t.service.clone()),
            "method": trig.map(|t| t.method.clone()),
            "path": trig.map(|t| t.path.clone()),
            "run_count": cj.run_count,
            "last_status": cj.last_status,
            "last_schedule_age": cj.last_schedule_time.as_deref().map(format_age),
            "last_schedule_time": cj.last_schedule_time,
            "age": format_age(&cj.created_at),
            "mapped_file": mapped_file,
        }));
    }

    let _ = ns_key("a", "b");

    let caddy_rss_kb = caddy_metrics.map(|m| m.rss_kb).unwrap_or(0);
    let total_rss_kb = workloads_rss_kb.saturating_add(caddy_rss_kb);

    json!({
        "daemon_pid": std::process::id(),
        "gateway_port": st.gateway_port,
        "console_host": st.console_host,
        "console_port": st.console_port,
        "console_url": format!("http://{}:{}", st.console_host, st.gateway_port),
        "caddy_pid": st.caddy_pid,
        "caddy_rss_bytes": caddy_metrics.map(|m| m.rss_bytes()),
        "caddy_rss_mb": caddy_metrics.map(|m| m.format_rss_mb()),
        "caddy_cpu_percent": caddy_metrics.map(|m| m.rounded_cpu_percent()),
        "workloads_rss_bytes": workloads_rss_kb.saturating_mul(1024),
        "workloads_rss_mb": format!("{:.1} MB", workloads_rss_kb as f64 / 1024.0),
        "total_rss_bytes": total_rss_kb.saturating_mul(1024),
        "total_rss_mb": format!("{:.1} MB", total_rss_kb as f64 / 1024.0),
        "caddy_admin_addr": st.caddy_admin_addr,
        "started_at": st.started_at,
        "uptime": format_age(&st.started_at),
        "services_dir": sdir.to_string_lossy(),
        "manifests_dir": sdir.join("manifests").to_string_lossy(),
        "launchd": launchd_json,
        "workloads": workloads,
        "cron_jobs": cron_jobs,
    })
}

async fn read_http_request(stream: &mut TcpStream) -> Result<ParsedHttpRequest> {
    let mut buf = Vec::with_capacity(4096);
    let mut chunk = [0u8; 4096];
    let header_end;

    loop {
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            bail!("client closed connection before sending headers");
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            header_end = pos;
            break;
        }
        if buf.len() > MAX_HTTP_HEADER_BYTES {
            bail!("HTTP request headers exceeded limit");
        }
    }

    let header_str = String::from_utf8_lossy(&buf[..header_end]).into_owned();
    let mut lines = header_str.split("\r\n");
    let req_line = lines.next().context("empty request line")?;
    let mut parts = req_line.split_whitespace();
    let method = parts.next().context("missing HTTP method")?.to_uppercase();
    let raw_target = parts.next().context("missing HTTP target")?.to_string();

    let mut content_length: usize = 0;
    let mut headers = BTreeMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            let name = k.trim().to_ascii_lowercase();
            let val = v.trim().to_string();
            if name == "content-length" {
                content_length = val.parse().unwrap_or(0);
            }
            headers.insert(name, val);
        }
    }
    if content_length > MAX_HTTP_BODY_BYTES {
        bail!("HTTP request body exceeded 1 MiB limit");
    }

    let body_start = header_end + 4;
    let total_needed = body_start + content_length;
    while buf.len() < total_needed {
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    let end = total_needed.min(buf.len());
    let body = buf[body_start..end].to_vec();

    let (path, query_raw) = match raw_target.split_once('?') {
        Some((p, q)) => (p.to_string(), q),
        None => (raw_target.to_string(), ""),
    };
    let query = parse_query_params(query_raw);

    Ok(ParsedHttpRequest {
        method,
        path,
        query,
        headers,
        body,
    })
}

/// Validates `Host` and `Origin` headers on state-mutating `POST /api/*` requests to defeat
/// cross-site CSRF and DNS-rebinding attacks from external websites.
/// Only loopback (`127.0.0.1`, `[::1]`) and `localhost` / `*.localhost` authorities are permitted.
pub fn validate_console_csrf_headers(
    headers: &BTreeMap<String, String>,
) -> std::result::Result<(), &'static str> {
    let Some(host) = headers.get("host") else {
        return Err("forbidden: missing Host header");
    };
    if !is_allowed_local_authority(host) {
        return Err("forbidden: untrusted Host header");
    }

    if let Some(origin) = headers.get("origin") {
        if !is_allowed_local_origin(origin) {
            return Err("forbidden: cross-origin request rejected");
        }
    } else {
        if let Some(fetch_site) = headers.get("sec-fetch-site") {
            if fetch_site.trim().eq_ignore_ascii_case("cross-site") {
                return Err("forbidden: cross-site request rejected");
            }
        }
        if let Some(referer) = headers.get("referer") {
            if !is_allowed_local_referer(referer) {
                return Err("forbidden: cross-origin Referer rejected");
            }
        }
    }

    Ok(())
}

pub fn is_allowed_local_origin(origin_raw: &str) -> bool {
    let trimmed = origin_raw.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("null") {
        return false;
    }
    let rest = if let Some(r) = trimmed.strip_prefix("http://") {
        r
    } else if let Some(r) = trimmed.strip_prefix("https://") {
        r
    } else {
        return false;
    };
    // Origin header must strictly be `<scheme>://<host>[:<port>]` without path, query, or userinfo
    if rest.contains('/') || rest.contains('?') || rest.contains('#') || rest.contains('@') {
        return false;
    }
    is_allowed_local_authority(rest)
}

fn is_allowed_local_referer(referer_raw: &str) -> bool {
    let trimmed = referer_raw.trim();
    let rest = if let Some(r) = trimmed.strip_prefix("http://") {
        r
    } else if let Some(r) = trimmed.strip_prefix("https://") {
        r
    } else {
        return false;
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    !authority.contains('@') && is_allowed_local_authority(authority)
}

pub fn is_allowed_local_authority(authority_raw: &str) -> bool {
    let trimmed = authority_raw.trim();
    if trimmed.is_empty() || trimmed.contains('@') || trimmed.contains('/') || trimmed.contains(' ')
    {
        return false;
    }

    if let Some(after_open) = trimmed.strip_prefix('[') {
        let Some((ipv6_host, tail)) = after_open.split_once(']') else {
            return false;
        };
        if ipv6_host != "::1" {
            return false;
        }
        if tail.is_empty() {
            return true;
        }
        if let Some(port_str) = tail.strip_prefix(':') {
            return port_str.parse::<u16>().is_ok();
        }
        return false;
    }

    let (host_part, port_opt) = match trimmed.rsplit_once(':') {
        Some((h, p)) => (h, Some(p)),
        None => (trimmed, None),
    };
    if let Some(p) = port_opt {
        if p.is_empty() || p.parse::<u16>().is_err() {
            return false;
        }
    }

    let host_lower = host_part.to_ascii_lowercase();
    if host_lower == "127.0.0.1" || host_lower == "localhost" {
        return true;
    }
    if let Some(prefix) = host_lower.strip_suffix(".localhost") {
        return !prefix.is_empty()
            && !prefix.starts_with('.')
            && !prefix.ends_with('.')
            && prefix
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '.');
    }
    false
}

fn parse_query_params(raw: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for pair in raw.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        map.insert(percent_decode(k), percent_decode(v));
    }
    map
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
        } else if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hi = (bytes[i + 1] as char).to_digit(16);
            let lo = (bytes[i + 2] as char).to_digit(16);
            if let (Some(h), Some(l)) = (hi, lo) {
                out.push(((h << 4) | l) as u8);
                i += 3;
                continue;
            }
            out.push(bytes[i]);
            i += 1;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

async fn write_json_response(stream: &mut TcpStream, status: u16, val: &Value) -> Result<()> {
    let reason = match status {
        200 => "OK",
        400 => "Bad Request",
        403 => "Forbidden",
        404 => "Not Found",
        _ => "Error",
    };
    let body = serde_json::to_vec(val)?;
    write_http_response(
        stream,
        status,
        reason,
        "application/json; charset=utf-8",
        &body,
    )
    .await
}

async fn write_error_json(stream: &mut TcpStream, status: u16, message: &str) -> Result<()> {
    write_json_response(
        stream,
        status,
        &json!({
            "ok": false,
            "error": message,
        }),
    )
    .await
}

async fn write_http_response(
    stream: &mut TcpStream,
    status: u16,
    reason: &str,
    content_type: &str,
    body: &[u8],
) -> Result<()> {
    write_http_response_ext(stream, status, reason, content_type, body, false).await
}

async fn write_http_response_ext(
    stream: &mut TcpStream,
    status: u16,
    reason: &str,
    content_type: &str,
    body: &[u8],
    head_only: bool,
) -> Result<()> {
    let header = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n",
        status,
        reason,
        content_type,
        body.len()
    );
    stream.write_all(header.as_bytes()).await?;
    if !head_only && !body.is_empty() {
        stream.write_all(body).await?;
    }
    stream.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http_client::send_loopback_http;
    use crate::paths::Wk3sPaths;

    #[test]
    fn validates_loopback_and_localhost_origins_and_rejects_external_csrf() {
        let mut h = BTreeMap::new();
        h.insert("host".into(), "console.wasi.localhost:8080".into());
        h.insert("origin".into(), "http://console.wasi.localhost:8080".into());
        assert!(validate_console_csrf_headers(&h).is_ok());

        for valid_origin in [
            "http://127.0.0.1:22080",
            "http://[::1]:8080",
            "http://localhost:8080",
            "http://demo.wasi.localhost:8080",
            "http://localhost",
        ] {
            h.insert("origin".into(), valid_origin.into());
            assert!(
                validate_console_csrf_headers(&h).is_ok(),
                "expected valid local origin {}",
                valid_origin
            );
        }

        for bad_origin in [
            "https://evil.example.com",
            "http://attacker.com:8080",
            "http://localhost.attacker.com",
            "http://fake-localhost:8080",
            "http://localhost@evil.com",
            "null",
        ] {
            h.insert("origin".into(), bad_origin.into());
            assert!(
                validate_console_csrf_headers(&h).is_err(),
                "expected external origin {} to be rejected",
                bad_origin
            );
        }

        // DNS rebinding via untrusted Host header must also be rejected even without Origin
        h.remove("origin");
        h.insert("host".into(), "rebind.attacker.com:22080".into());
        assert!(validate_console_csrf_headers(&h).is_err());
    }

    #[tokio::test]
    async fn console_http_server_rejects_cross_origin_post_with_403_forbidden() {
        let tmp = tempfile::tempdir().unwrap();
        let ctrl = DaemonController::load_or_init(
            Wk3sPaths::from_home(tmp.path().join("wk3s")),
            Some(18080),
        )
        .unwrap();
        let shared = Arc::new(Mutex::new(ctrl));
        let notify = Arc::new(Notify::new());
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        spawn_console_http_server(listener, shared, notify);

        // Cross-origin POST from external site -> 403 Forbidden
        let blocked = send_loopback_http(
            port,
            "POST",
            "/api/sync/writeback",
            &[
                ("Origin".to_string(), "https://evil.example.com".to_string()),
                ("Content-Type".to_string(), "application/json".to_string()),
            ],
            Some(b"{}"),
            Duration::from_secs(3),
        )
        .await
        .unwrap();
        assert_eq!(blocked.status, 403);
        assert!(blocked.body.contains("forbidden"));

        // Same-origin loopback POST -> 200 OK
        let allowed = send_loopback_http(
            port,
            "POST",
            "/api/sync/writeback",
            &[
                ("Origin".to_string(), format!("http://127.0.0.1:{}", port)),
                ("Content-Type".to_string(), "application/json".to_string()),
            ],
            Some(b"{}"),
            Duration::from_secs(3),
        )
        .await
        .unwrap();
        assert_eq!(allowed.status, 200);
    }

    #[test]
    fn parses_ps_metrics_output_across_formats_and_skips_invalid_lines() {
        let raw = "\
  1024  14540   0.3
  2048  28672  12.6
  3072    512   0,8
  bad   line   here
     0   1000   0.0
";
        let map = parse_ps_metrics_output(raw);
        assert_eq!(map.len(), 3);

        let m1 = map.get(&1024).unwrap();
        assert_eq!(m1.rss_kb, 14540);
        assert_eq!(m1.rss_bytes(), 14540 * 1024);
        assert_eq!(m1.format_rss_mb(), "14.2 MB");
        assert!((m1.cpu_percent - 0.3).abs() < 0.001);

        let m2 = map.get(&2048).unwrap();
        assert_eq!(m2.rss_kb, 28672);
        assert_eq!(m2.format_rss_mb(), "28.0 MB");
        assert!((m2.cpu_percent - 12.6).abs() < 0.001);

        let m3 = map.get(&3072).unwrap();
        assert_eq!(m3.format_rss_mb(), "0.5 MB");
        assert!((m3.cpu_percent - 0.8).abs() < 0.001);

        // Live self-PID sampling smoke test
        let self_pid = std::process::id();
        let live = sample_process_metrics(&[self_pid, self_pid, 0]);
        let self_m = live.get(&self_pid).expect("expected current PID metrics");
        assert!(self_m.rss_kb > 0);
        assert_eq!(sample_process_metrics(&[]).len(), 0);
    }

    #[tokio::test]
    async fn console_http_server_serves_backups_launchd_toggle_and_enforces_csrf() {
        use crate::model::{
            ObjectMeta, StatefulSetResource, StatefulSetSpec, StatefulSetState, UnionidSpec,
        };
        use crate::paths::now_rfc3339;

        let tmp = tempfile::tempdir().unwrap();
        let fake_user_home = tmp.path().join("fake-home");
        fs::create_dir_all(&fake_user_home).unwrap();
        let paths = Wk3sPaths::from_home_with_user_home(tmp.path().join("wk3s"), &fake_user_home);

        let mut ctrl = DaemonController::load_or_init(paths, Some(18088)).unwrap();

        // Register a unionid StatefulSet with an existing .redb file in isolated tempdir
        let data_dir = tmp.path().join("data");
        fs::create_dir_all(&data_dir).unwrap();
        let db_file = data_dir.join("catalog.redb");
        fs::write(&db_file, vec![42u8; 8192]).unwrap();

        ctrl.state.ensure_namespace("catalog");
        ctrl.state.stateful_sets.insert(
            ns_key("catalog", "catalog-db"),
            StatefulSetState {
                resource: StatefulSetResource {
                    api_version: "apps/v1".into(),
                    metadata: ObjectMeta {
                        name: "catalog-db".into(),
                        namespace: Some("catalog".into()),
                        labels: BTreeMap::new(),
                        annotations: BTreeMap::new(),
                    },
                    spec: StatefulSetSpec {
                        runtime: "unionid".into(),
                        replicas: Some(1),
                        wasm: None,
                        snapshot_path: None,
                        host_command: None,
                        build_command: None,
                        working_dir: None,
                        env: Vec::new(),
                        env_from: Vec::new(),
                        upstreams: Vec::new(),
                        unionid: Some(UnionidSpec {
                            db_path: db_file.to_string_lossy().into_owned(),
                            migrations_dir: None,
                            queries_dir: None,
                            auth_token_env: None,
                            read_only: false,
                        }),
                        exec: None,
                        readiness_probe: None,
                    },
                },
                port: 31005,
                pid: Some(std::process::id()),
                status: "Running".into(),
                fingerprint: String::new(),
                restarts: 0,
                consecutive_failures: 0,
                next_retry_at_ms: None,
                last_started_at_ms: None,
                created_at: now_rfc3339(),
                updated_at: now_rfc3339(),
                applied_from_path: None,
            },
        );

        let shared = Arc::new(Mutex::new(ctrl));
        let notify = Arc::new(Notify::new());
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        spawn_console_http_server(listener, shared, notify);

        // 1. CSRF guard MUST reject cross-origin POST on both new POST endpoints
        for route in ["/api/workloads/backup", "/api/system/launchd"] {
            let blocked = send_loopback_http(
                port,
                "POST",
                route,
                &[
                    (
                        "Origin".to_string(),
                        "https://attacker.example.org".to_string(),
                    ),
                    ("Content-Type".to_string(), "application/json".to_string()),
                ],
                Some(b"{\"namespace\":\"catalog\",\"enabled\":true}"),
                Duration::from_secs(3),
            )
            .await
            .unwrap();
            assert_eq!(blocked.status, 403, "expected 403 on {}", route);
        }

        // 2. Initially GET /api/backups?namespace=catalog returns empty list with has_unionid=true
        let list0 = send_loopback_http(
            port,
            "GET",
            "/api/backups?namespace=catalog",
            &[],
            None,
            Duration::from_secs(3),
        )
        .await
        .unwrap();
        assert_eq!(list0.status, 200);
        let j0: Value = serde_json::from_str(&list0.body).unwrap();
        assert_eq!(j0["has_unionid"], json!(true));
        assert_eq!(j0["backups"].as_array().unwrap().len(), 0);

        // 3. POST /api/workloads/backup creates a .redb snapshot and returns filename & size
        let origin_hdr = format!("http://127.0.0.1:{}", port);
        let b1 = send_loopback_http(
            port,
            "POST",
            "/api/workloads/backup",
            &[
                ("Origin".to_string(), origin_hdr.clone()),
                ("Content-Type".to_string(), "application/json".to_string()),
            ],
            Some(b"{\"namespace\":\"catalog\",\"name\":\"catalog-db\"}"),
            Duration::from_secs(3),
        )
        .await
        .unwrap();
        assert_eq!(b1.status, 200, "body: {}", b1.body);
        let jb1: Value = serde_json::from_str(&b1.body).unwrap();
        let fname1 = jb1["filename"].as_str().unwrap().to_string();
        assert!(fname1.starts_with("catalog-snapshot-") && fname1.ends_with(".redb"));
        assert_eq!(jb1["size_bytes"], json!(8192));
        assert_eq!(jb1["db_name"], json!("catalog.redb"));

        // Create a second slightly newer backup and verify newest-first ordering on GET /api/backups
        tokio::time::sleep(Duration::from_millis(15)).await;
        fs::write(&db_file, vec![7u8; 12288]).unwrap();
        let b2 = send_loopback_http(
            port,
            "POST",
            "/api/workloads/backup",
            &[
                ("Origin".to_string(), origin_hdr.clone()),
                ("Content-Type".to_string(), "application/json".to_string()),
            ],
            Some(b"{\"namespace\":\"catalog\"}"),
            Duration::from_secs(3),
        )
        .await
        .unwrap();
        assert_eq!(b2.status, 200);
        let jb2: Value = serde_json::from_str(&b2.body).unwrap();
        let fname2 = jb2["filename"].as_str().unwrap().to_string();

        let list2 = send_loopback_http(
            port,
            "GET",
            "/api/backups?namespace=catalog",
            &[],
            None,
            Duration::from_secs(3),
        )
        .await
        .unwrap();
        assert_eq!(list2.status, 200);
        let j2: Value = serde_json::from_str(&list2.body).unwrap();
        let arr = j2["backups"].as_array().unwrap();
        assert_eq!(arr.len(), 2);
        assert_eq!(arr[0]["filename"], json!(fname2));
        assert_eq!(arr[0]["size_bytes"], json!(12288));
        assert_eq!(arr[1]["filename"], json!(fname1));
        assert_eq!(arr[1]["size_bytes"], json!(8192));

        // 4. POST /api/system/launchd installs & removes LaunchAgent plist cleanly in fake_user_home
        let l_on = send_loopback_http(
            port,
            "POST",
            "/api/system/launchd",
            &[
                ("Origin".to_string(), origin_hdr.clone()),
                ("Content-Type".to_string(), "application/json".to_string()),
            ],
            Some(b"{\"enabled\":true}"),
            Duration::from_secs(3),
        )
        .await
        .unwrap();
        assert_eq!(l_on.status, 200, "body: {}", l_on.body);
        let j_on: Value = serde_json::from_str(&l_on.body).unwrap();
        assert_eq!(j_on["launchd"]["installed"], json!(true));
        assert_eq!(j_on["launchd"]["label"], json!("org.calcit-lang.wk3s"));
        let expected_plist = fake_user_home.join("Library/LaunchAgents/org.calcit-lang.wk3s.plist");
        assert!(expected_plist.is_file());

        // Verify /api/state & /api/gateway-status include launchd + process RSS metrics
        let st_resp =
            send_loopback_http(port, "GET", "/api/state", &[], None, Duration::from_secs(3))
                .await
                .unwrap();
        assert_eq!(st_resp.status, 200);
        let j_st: Value = serde_json::from_str(&st_resp.body).unwrap();
        assert_eq!(j_st["launchd"]["installed"], json!(true));
        assert!(j_st["workloads"][0]["rss_bytes"].as_u64().unwrap() > 0);
        assert!(j_st["workloads"][0]["rss_mb"]
            .as_str()
            .unwrap()
            .ends_with(" MB"));

        let l_off = send_loopback_http(
            port,
            "POST",
            "/api/system/launchd",
            &[
                ("Origin".to_string(), origin_hdr),
                ("Content-Type".to_string(), "application/json".to_string()),
            ],
            Some(b"{\"enabled\":false}"),
            Duration::from_secs(3),
        )
        .await
        .unwrap();
        assert_eq!(l_off.status, 200);
        let j_off: Value = serde_json::from_str(&l_off.body).unwrap();
        assert_eq!(j_off["launchd"]["installed"], json!(false));
        assert!(!expected_plist.exists());
    }
}
