use std::collections::BTreeSet;
use std::env;
use std::fs::{self, OpenOptions};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use clap::{Args, Parser, Subcommand};
use serde_json::json;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

use crate::daemon::{backup_redb_file, is_rotated_archive_file, read_tail_lines, run_daemon_loop};
use crate::ipc::{DaemonRequest, DaemonResponse};
use crate::k8s_export::{export_resources_to_k8s_yaml, K8sExportOptions, DEFAULT_K8S_IMAGE_PREFIX};
use crate::launchd::{
    install_launch_agent, query_launch_agent_status, uninstall_launch_agent, LAUNCHD_LABEL,
};
use crate::model::{
    load_manifests_from_path, load_manifests_from_path_with_sources, split_ns_key, ClusterState,
    ResourceRef, DEFAULT_GATEWAY_PORT, DEFAULT_NAMESPACE,
};
use crate::paths::{format_age, Wk3sPaths};
use crate::sync::{
    collect_live_namespace_resources, compute_sync_status, export_all_to_services_dir,
    export_namespace_to_services_dir, scan_namespace_manifest_files, SyncStatusReport,
};

const ANSI_RED: &str = "\x1b[31m";
const ANSI_YELLOW: &str = "\x1b[33m";
const ANSI_GREEN: &str = "\x1b[32m";
const ANSI_BOLD: &str = "\x1b[1m";
const ANSI_RESET: &str = "\x1b[0m";

#[derive(Debug, Parser)]
#[command(
    name = "wk3s",
    version,
    about = "Lightweight macOS-native Kubernetes/k3s-inspired declarative WASI cluster & Caddy Ingress controller"
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Debug, Subcommand)]
pub enum Commands {
    /// Manage the local wk3s control plane and Caddy Ingress Gateway
    Cluster {
        #[command(subcommand)]
        action: ClusterAction,
    },
    /// Manage macOS launchd login auto-start LaunchAgent (org.calcit-lang.wk3s)
    System {
        #[command(subcommand)]
        action: SystemAction,
    },
    /// Alias for 'wk3s cluster status'
    Status,
    /// Apply declarative Kubernetes-style YAML manifest(s)
    Apply(ApplyArgs),
    /// Delete resources from a manifest file or by kind/name
    Delete(DeleteArgs),
    /// Display one or many cluster resources in kubectl-style tables or JSON
    Get(GetArgs),
    /// Scale a Deployment or StatefulSet between 0 (on-demand stopped) and 1 (running)
    Scale(ScaleArgs),
    /// Bidirectional declarative sync, drift inspection, and export for ~/services
    Sync {
        #[command(subcommand)]
        action: SyncAction,
    },
    /// Create an on-demand snapshot backup of StatefulSet .redb databases in <db_parent>/backups/
    Backup(BackupArgs),
    /// Export wk3s manifests or live namespace into standard Linux k3s + SpinKube multi-doc YAML
    ExportK8s(ExportK8sArgs),
    /// Print logs for a workload (Deployment/StatefulSet), 'caddy', or 'daemon'
    Logs(LogsArgs),
    /// Inspect registered Ingress hosts, macOS *.localhost routing, and /etc/hosts hints
    Hosts,
    /// Internal background control plane daemon
    #[command(hide = true)]
    Daemon {
        #[arg(long)]
        gateway_port: Option<u16>,
    },
}

#[derive(Debug, Subcommand)]
pub enum ClusterAction {
    /// Start the wk3s control plane daemon and Caddy Ingress Gateway (idempotent)
    Up {
        #[arg(long, default_value_t = DEFAULT_GATEWAY_PORT)]
        gateway_port: u16,
    },
    /// Gracefully stop all CronJobs, Deployments, StatefulSets (releasing redb locks), Caddy, and daemon
    Down,
    /// Display Control Plane status, Web Console URL, Caddy Gateway URL, resource counts, and Ingress routes
    Status,
}

#[derive(Debug, Subcommand)]
pub enum SyncAction {
    /// Inspect sync status between live runtime, ~/services/manifests, and upstream project repos
    Status {
        /// Output sync report as JSON
        #[arg(long)]
        json: bool,
    },
    /// Display YAML & field diffs for drifted manifests or upstream repo config updates
    Diff {
        /// Filter to a specific namespace
        #[arg(short = 'n', long = "namespace")]
        namespace: Option<String>,
    },
    /// Export / write back live runtime state into ~/services/manifests/*.yaml
    Export {
        /// Specific namespace to export (exports all active namespaces when --all or omitted)
        #[arg(short = 'n', long = "namespace")]
        namespace: Option<String>,
        /// Export all active namespaces with resources
        #[arg(long)]
        all: bool,
    },
    /// Apply all manifests from ~/services/manifests/*.yaml in sorted order
    Apply {
        /// Delete active namespaces/resources not declared in ~/services/manifests/
        #[arg(long)]
        prune: bool,
        /// Execute Deployment spec.buildCommand before starting workloads
        #[arg(long)]
        build: bool,
        /// Force clean restart of applied workloads
        #[arg(long)]
        restart: bool,
    },
}

#[derive(Debug, Args)]
pub struct ApplyArgs {
    /// Path to YAML manifest file or directory
    #[arg(short = 'f', long = "filename")]
    pub filename: PathBuf,
    /// Execute Deployment spec.buildCommand before starting workloads
    #[arg(long)]
    pub build: bool,
    /// Force clean restart of applied workloads even if spec/wasm SHA-256 is unchanged
    #[arg(long)]
    pub restart: bool,
}

#[derive(Debug, Args)]
pub struct ScaleArgs {
    /// Target workload (<kind>/<name> such as deploy/demo-api, or <kind> followed by <name>)
    pub target: String,
    /// Optional workload name if kind and name were separated by space
    pub name: Option<String>,
    /// Desired replica count (0 = stopped on-demand, 1 = running)
    #[arg(long)]
    pub replicas: u32,
    /// Target namespace
    #[arg(short = 'n', long = "namespace", default_value = DEFAULT_NAMESPACE)]
    pub namespace: String,
    /// Do NOT write the replica change back to ~/services/manifests/*.yaml
    #[arg(long)]
    pub no_sync: bool,
}

#[derive(Debug, Args)]
pub struct DeleteArgs {
    /// Delete resources declared in a YAML manifest file or directory
    #[arg(short = 'f', long = "filename")]
    pub filename: Option<PathBuf>,
    /// Resource kind when deleting by name (e.g. 'namespace', 'deploy', 'sts', 'svc', 'ing', 'cj')
    pub kind: Option<String>,
    /// Resource name when deleting by kind/name
    pub name: Option<String>,
    /// Target namespace (defaults to 'default')
    #[arg(short = 'n', long = "namespace", default_value = DEFAULT_NAMESPACE)]
    pub namespace: String,
}

#[derive(Debug, Args)]
pub struct GetArgs {
    /// Resource type (all|pods|deployments|deploy|statefulsets|sts|services|svc|ingresses|ing|ingress|cronjobs|cj|namespaces|ns|configmaps|cm|secrets)
    pub kind: String,
    /// Optional resource name filter
    pub name: Option<String>,
    /// Namespace filter
    #[arg(short = 'n', long = "namespace", default_value = DEFAULT_NAMESPACE)]
    pub namespace: String,
    /// List resources across all namespaces
    #[arg(short = 'A', long = "all-namespaces")]
    pub all_namespaces: bool,
    /// Output format (table or json)
    #[arg(short = 'o', long = "output")]
    pub output: Option<String>,
}

#[derive(Debug, Subcommand)]
pub enum SystemAction {
    /// Install and load ~/Library/LaunchAgents/org.calcit-lang.wk3s.plist for macOS login auto-start
    Install {
        #[arg(long, default_value_t = DEFAULT_GATEWAY_PORT)]
        gateway_port: u16,
    },
    /// Unload LaunchAgent and remove ~/Library/LaunchAgents/org.calcit-lang.wk3s.plist
    Uninstall,
    /// Report macOS LaunchAgent installation/load state alongside Control Plane status
    Status,
}

#[derive(Debug, Args)]
pub struct BackupArgs {
    /// Filter backup to a specific namespace (backs up all namespaces when omitted)
    #[arg(short = 'n', long = "namespace")]
    pub namespace: Option<String>,
}

#[derive(Debug, Args)]
pub struct ExportK8sArgs {
    /// Input wk3s YAML manifest file or directory (exports from live/persisted state when omitted)
    #[arg(short = 'f', long = "filename")]
    pub filename: Option<PathBuf>,
    /// Target namespace to export
    #[arg(short = 'n', long = "namespace")]
    pub namespace: Option<String>,
    /// OCI registry image prefix for exported SpinKube SpinApp & StatefulSet images
    #[arg(long, default_value = DEFAULT_K8S_IMAGE_PREFIX)]
    pub image_prefix: String,
    /// Write exported multi-document YAML to file instead of stdout
    #[arg(short = 'o', long = "output")]
    pub output: Option<PathBuf>,
}

#[derive(Debug, Args)]
pub struct LogsArgs {
    /// Workload name (or deploy/<name>, sts/<name>), 'caddy', or 'daemon'
    pub target: String,
    /// Namespace of the workload
    #[arg(short = 'n', long = "namespace", default_value = DEFAULT_NAMESPACE)]
    pub namespace: String,
    /// Number of trailing lines to show
    #[arg(long, default_value_t = 80)]
    pub tail: usize,
}

pub async fn run_cli(cli: Cli) -> Result<()> {
    let paths = Wk3sPaths::resolve()?;
    match cli.command {
        Commands::Daemon { gateway_port } => run_daemon_loop(paths, gateway_port).await,
        Commands::Cluster { action } => match action {
            ClusterAction::Up { gateway_port } => {
                let (pid, port, started_new) =
                    ensure_daemon_running(&paths, Some(gateway_port)).await?;
                if started_new {
                    println!(
                        "wk3s control plane started (pid={}, gateway=http://*.wasi.localhost:{}, console=http://console.wasi.localhost:{})",
                        pid, port, port
                    );
                } else {
                    println!(
                        "wk3s control plane already running (pid={}, gateway=http://*.wasi.localhost:{}, console=http://console.wasi.localhost:{})",
                        pid, port, port
                    );
                }
                Ok(())
            }
            ClusterAction::Down => cmd_cluster_down(&paths).await,
            ClusterAction::Status => cmd_cluster_status(&paths).await,
        },
        Commands::System { action } => cmd_system(&paths, action).await,
        Commands::Status => cmd_cluster_status(&paths).await,
        Commands::Apply(args) => cmd_apply(&paths, args).await,
        Commands::Scale(args) => cmd_scale(&paths, args).await,
        Commands::Sync { action } => cmd_sync(&paths, action).await,
        Commands::Backup(args) => cmd_backup(&paths, args).await,
        Commands::ExportK8s(args) => cmd_export_k8s(&paths, args).await,
        Commands::Delete(args) => cmd_delete(&paths, args).await,
        Commands::Get(args) => cmd_get(&paths, args).await,
        Commands::Logs(args) => cmd_logs(&paths, args).await,
        Commands::Hosts => cmd_hosts(&paths).await,
    }
}

async fn send_ipc(paths: &Wk3sPaths, req: &DaemonRequest) -> Result<DaemonResponse> {
    let sock = paths.socket_path();
    let stream = UnixStream::connect(&sock)
        .await
        .with_context(|| format!("failed to connect to wk3s daemon socket {}", sock.display()))?;
    let (reader, mut writer) = stream.into_split();

    let mut payload = serde_json::to_vec(req)?;
    payload.push(b'\n');
    writer.write_all(&payload).await?;
    writer.flush().await?;

    let mut buf_reader = BufReader::new(reader);
    let mut line = String::new();
    let n = buf_reader.read_line(&mut line).await?;
    if n == 0 {
        bail!("wk3s daemon closed IPC connection unexpectedly");
    }
    let resp: DaemonResponse = serde_json::from_str(&line)?;
    Ok(resp)
}

async fn try_ping_daemon(paths: &Wk3sPaths) -> Option<(u32, u16)> {
    match send_ipc(paths, &DaemonRequest::Ping).await {
        Ok(DaemonResponse::Pong {
            daemon_pid,
            gateway_port,
            ..
        }) => Some((daemon_pid, gateway_port)),
        _ => None,
    }
}

async fn ensure_daemon_running(
    paths: &Wk3sPaths,
    gateway_port: Option<u16>,
) -> Result<(u32, u16, bool)> {
    if let Some((pid, port)) = try_ping_daemon(paths).await {
        return Ok((pid, port, false));
    }

    paths.ensure_dirs()?;
    let exe = env::current_exe().context("failed to determine current wk3s executable path")?;
    let log_file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(paths.daemon_log_path())
        .with_context(|| format!("failed to open {}", paths.daemon_log_path().display()))?;
    let log_err = log_file.try_clone()?;

    let mut cmd = Command::new(exe);
    cmd.arg("daemon");
    if let Some(p) = gateway_port {
        cmd.arg("--gateway-port").arg(p.to_string());
    }
    cmd.stdin(Stdio::null())
        .stdout(Stdio::from(log_file))
        .stderr(Stdio::from(log_err));

    unsafe {
        cmd.pre_exec(|| {
            libc::setsid();
            Ok(())
        });
    }

    let mut child = cmd
        .spawn()
        .context("failed to spawn background 'wk3s daemon'")?;
    let spawned_pid = child.id();

    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if let Ok(Some(status)) = child.try_wait() {
            let tail = read_tail_lines(&paths.daemon_log_path(), 40);
            bail!("wk3s daemon exited early with status {}:\n{}", status, tail);
        }
        if let Some((pid, port)) = try_ping_daemon(paths).await {
            return Ok((pid, port, true));
        }
        tokio::time::sleep(Duration::from_millis(75)).await;
    }

    let tail = read_tail_lines(&paths.daemon_log_path(), 40);
    bail!(
        "timed out waiting for wk3s daemon (pid={}) to become ready:\n{}",
        spawned_pid,
        tail
    )
}

async fn load_live_or_disk_state(paths: &Wk3sPaths) -> Result<(bool, Option<u32>, ClusterState)> {
    if let Some((daemon_pid, _)) = try_ping_daemon(paths).await {
        if let DaemonResponse::State(state) = send_ipc(paths, &DaemonRequest::GetState).await? {
            return Ok((true, Some(daemon_pid), *state));
        }
    }
    if paths.state_path().exists() {
        let raw = fs::read_to_string(paths.state_path())?;
        let mut st: ClusterState = serde_json::from_str(&raw).unwrap_or_default();
        st.caddy_pid = None;
        for d in st.deployments.values_mut() {
            d.pid = None;
            d.status = "Stopped".to_string();
        }
        for s in st.stateful_sets.values_mut() {
            s.pid = None;
            s.status = "Stopped".to_string();
        }
        return Ok((false, None, st));
    }
    Ok((false, None, ClusterState::default()))
}

async fn load_sync_report(paths: &Wk3sPaths) -> Result<SyncStatusReport> {
    if try_ping_daemon(paths).await.is_some() {
        if let Ok(DaemonResponse::SyncStatus(rep)) =
            send_ipc(paths, &DaemonRequest::GetSyncStatus).await
        {
            return Ok(*rep);
        }
    }
    let (_running, _pid, state) = load_live_or_disk_state(paths).await?;
    let sdir = paths.resolve_services_dir();
    let scan = paths.resolve_scan_dirs();
    let excludes = paths.resolve_exclude_scan_patterns();
    Ok(compute_sync_status(&state, &sdir, &scan, &excludes))
}

/// Prints a concise yellow reminder whenever an active service is not yet saved under
/// `~/services/manifests/` or has unsynced runtime-vs-file drift / upstream updates.
fn print_sync_prompt_banner(sync: &SyncStatusReport) {
    let active_drifts: Vec<_> = sync
        .drifted_manifests
        .iter()
        .filter(|d| d.drift_kind == "modified")
        .collect();

    if sync.unmapped_namespaces.is_empty()
        && active_drifts.is_empty()
        && sync.upstream_updates.is_empty()
    {
        return;
    }

    println!();
    for u in &sync.unmapped_namespaces {
        println!(
            "{}{}⚠ [未写入 {}]{} 服务命名空间 '{}' ({}) 尚未保存到 {}/",
            ANSI_YELLOW,
            ANSI_BOLD,
            sync.services_dir,
            ANSI_RESET,
            u.namespace,
            u.workloads.join(", "),
            sync.manifests_dir
        );
        println!(
            "  {}→ 一键导出保存命令:{} {}wk3s sync export -n {}{}",
            ANSI_YELLOW, ANSI_RESET, ANSI_BOLD, u.namespace, ANSI_RESET
        );
    }

    for d in active_drifts {
        println!(
            "{}{}⚠ [运行态配置漂移]{} manifests/{} ({}): {}",
            ANSI_YELLOW,
            ANSI_BOLD,
            ANSI_RESET,
            d.filename,
            d.namespace,
            d.diff_items.join("; ")
        );
        println!(
            "  {}→ 写回配置文件:{} {}wk3s sync export -n {}{}  (或访问 http://console.wasi.localhost:8080 一键同步)",
            ANSI_YELLOW, ANSI_RESET, ANSI_BOLD, d.namespace, ANSI_RESET
        );
    }

    for up in &sync.upstream_updates {
        println!(
            "{}{}⚠ [上游项目配置更新]{} manifests/{} 关联的上游清单 {} 有演进: {}",
            ANSI_YELLOW,
            ANSI_BOLD,
            ANSI_RESET,
            up.filename,
            up.origin_manifest,
            up.diff_items.join("; ")
        );
    }
}

async fn cmd_cluster_down(paths: &Wk3sPaths) -> Result<()> {
    if try_ping_daemon(paths).await.is_none() {
        println!("wk3s cluster is already down");
        return Ok(());
    }
    match send_ipc(paths, &DaemonRequest::ClusterDown).await? {
        DaemonResponse::DownAck { lines } => {
            for line in lines {
                println!("{}", line);
            }
            let deadline = Instant::now() + Duration::from_secs(3);
            while Instant::now() < deadline && paths.socket_path().exists() {
                tokio::time::sleep(Duration::from_millis(40)).await;
            }
            println!("wk3s cluster is down");
            Ok(())
        }
        DaemonResponse::Error { message } => bail!("{}", message),
        other => bail!("unexpected response from daemon: {:?}", other),
    }
}

async fn cmd_cluster_status(paths: &Wk3sPaths) -> Result<()> {
    let (daemon_running, daemon_pid, state) = load_live_or_disk_state(paths).await?;
    let services_dir = paths.resolve_services_dir();

    println!("Control Plane:");
    if daemon_running {
        println!(
            "  Daemon:         Running (pid={}, socket={})",
            daemon_pid.unwrap_or(0),
            paths.socket_path().display()
        );
    } else {
        println!("  Daemon:         Stopped");
    }

    match state.caddy_pid {
        Some(cpid) if daemon_running => println!(
            "  Caddy Gateway:  Running (pid={}, listen=127.0.0.1:{} & [::1]:{}, admin={})",
            cpid, state.gateway_port, state.gateway_port, state.caddy_admin_addr
        ),
        _ => println!(
            "  Caddy Gateway:  Stopped (configured port={})",
            state.gateway_port
        ),
    }
    println!(
        "  Web Console:    http://{}:{} (loopback 127.0.0.1:{})",
        state.console_host, state.gateway_port, state.console_port
    );
    println!("  Services Dir:   {}", services_dir.display());
    println!(
        "  Wildcard URL:   http://*.wasi.localhost:{}",
        state.gateway_port
    );
    println!(
        "  Port-80 Snippet: {}",
        paths.port80_snippet_path().display()
    );

    let active_deps = state
        .deployments
        .values()
        .filter(|d| d.resource.spec.effective_replicas() > 0)
        .count();
    let running_deps = state
        .deployments
        .values()
        .filter(|d| d.resource.spec.effective_replicas() > 0 && d.status == "Running")
        .count();
    let stopped_deps = state
        .deployments
        .values()
        .filter(|d| d.resource.spec.effective_replicas() == 0)
        .count();

    let active_sts = state
        .stateful_sets
        .values()
        .filter(|s| s.resource.spec.effective_replicas() > 0)
        .count();
    let running_sts = state
        .stateful_sets
        .values()
        .filter(|s| s.resource.spec.effective_replicas() > 0 && s.status == "Running")
        .count();
    let stopped_sts = state
        .stateful_sets
        .values()
        .filter(|s| s.resource.spec.effective_replicas() == 0)
        .count();

    let crash_deps = state
        .deployments
        .values()
        .filter(|d| d.resource.spec.effective_replicas() > 0 && d.status == "CrashLoopBackOff")
        .count();
    let crash_sts = state
        .stateful_sets
        .values()
        .filter(|s| s.resource.spec.effective_replicas() > 0 && s.status == "CrashLoopBackOff")
        .count();

    println!("\nResources:");
    println!("  Namespaces:     {}", state.namespaces.len());
    if crash_sts > 0 {
        println!(
            "  StatefulSets:   {}/{} active ready ({} CrashLoopBackOff, {} on-demand 0/0 stopped)",
            running_sts, active_sts, crash_sts, stopped_sts
        );
    } else {
        println!(
            "  StatefulSets:   {}/{} active ready ({} on-demand 0/0 stopped)",
            running_sts, active_sts, stopped_sts
        );
    }
    if crash_deps > 0 {
        println!(
            "  Deployments:    {}/{} active ready ({} CrashLoopBackOff, {} on-demand 0/0 stopped)",
            running_deps, active_deps, crash_deps, stopped_deps
        );
    } else {
        println!(
            "  Deployments:    {}/{} active ready ({} on-demand 0/0 stopped)",
            running_deps, active_deps, stopped_deps
        );
    }
    println!("  Services:       {}", state.services.len());
    println!("  Ingresses:      {}", state.ingresses.len());
    println!("  CronJobs:       {}", state.cron_jobs.len());

    println!("\nIngress Routes:");
    println!(
        "  http://{}:{}/  ->  wk3s-web-console (127.0.0.1:{})",
        state.console_host, state.gateway_port, state.console_port
    );
    for ing in state.ingresses.values() {
        let ns = ing.resource.metadata.effective_namespace();
        for rule in &ing.resource.spec.rules {
            for p in &rule.http.paths {
                let target_desc = if let Some(static_dir) = &p.static_dir {
                    format!("staticDir ({})", static_dir)
                } else if let Some(backend) = &p.backend {
                    match state.resolve_service_target(ns, &backend.service.name) {
                        Ok(t) if t.desired_replicas == 0 => {
                            format!("{} (0/0 Stopped -> 503 start via Console)", t.service_key)
                        }
                        Ok(t) => format!("{} (127.0.0.1:{})", t.service_key, t.target_port),
                        Err(_) => format!("{}/{} (unresolved)", ns, backend.service.name),
                    }
                } else {
                    "(unconfigured)".to_string()
                };
                println!(
                    "  http://{}:{}{}  ->  {}",
                    rule.host, state.gateway_port, p.path, target_desc
                );
            }
        }
    }

    if let Ok(sync) = load_sync_report(paths).await {
        print_sync_prompt_banner(&sync);
    }
    Ok(())
}

async fn cmd_apply(paths: &Wk3sPaths, args: ApplyArgs) -> Result<()> {
    let items = load_manifests_from_path_with_sources(&args.filename)?;
    if items.is_empty() {
        bail!(
            "no Kubernetes/wk3s resources found in '{}'",
            args.filename.display()
        );
    }

    let (_pid, _port, _started) = ensure_daemon_running(paths, None).await?;
    match send_ipc(
        paths,
        &DaemonRequest::Apply {
            items,
            build: args.build,
            restart: args.restart,
        },
    )
    .await?
    {
        DaemonResponse::Report(rep) => {
            for line in rep.lines {
                println!("{}", line);
            }
            if let Ok(sync) = load_sync_report(paths).await {
                print_sync_prompt_banner(&sync);
            }
            Ok(())
        }
        DaemonResponse::Error { message } => bail!("{}", message),
        other => bail!("unexpected daemon response: {:?}", other),
    }
}

async fn cmd_scale(paths: &Wk3sPaths, args: ScaleArgs) -> Result<()> {
    let (raw_kind, name) = if let Some((k, n)) = args.target.split_once('/') {
        (k.to_string(), n.to_string())
    } else if let Some(n) = args.name {
        (args.target, n)
    } else {
        ("deployment".to_string(), args.target)
    };

    let norm_kind = normalize_kind_alias(&raw_kind)?;
    if norm_kind != "deployment" && norm_kind != "statefulset" {
        bail!(
            "wk3s scale supports Deployment or StatefulSet (got '{}')",
            raw_kind
        );
    }

    let (_pid, _port, _started) = ensure_daemon_running(paths, None).await?;
    match send_ipc(
        paths,
        &DaemonRequest::ScaleWorkload {
            namespace: args.namespace,
            kind: norm_kind.to_string(),
            name,
            replicas: args.replicas,
            auto_sync: !args.no_sync,
        },
    )
    .await?
    {
        DaemonResponse::Report(rep) => {
            for line in rep.lines {
                println!("{}", line);
            }
            if let Ok(sync) = load_sync_report(paths).await {
                print_sync_prompt_banner(&sync);
            }
            Ok(())
        }
        DaemonResponse::Error { message } => bail!("{}", message),
        other => bail!("unexpected daemon response: {:?}", other),
    }
}

async fn cmd_sync(paths: &Wk3sPaths, action: SyncAction) -> Result<()> {
    match action {
        SyncAction::Status { json: as_json } => {
            let sync = load_sync_report(paths).await?;
            if as_json {
                println!("{}", serde_json::to_string_pretty(&sync)?);
                return Ok(());
            }

            println!("Declarative Workspace: {}", sync.services_dir);
            println!("Manifests Directory:   {}", sync.manifests_dir);
            if sync.in_sync {
                println!(
                    "Sync Status:           {}{}✓ IN SYNC (当前运行状态与 manifests/*.yaml 完全一致){}",
                    ANSI_GREEN, ANSI_BOLD, ANSI_RESET
                );
            } else {
                println!(
                    "Sync Status:           {}{}⚠ ATTENTION NEEDED (存在未映射服务、运行态漂移或上游更新){}",
                    ANSI_YELLOW, ANSI_BOLD, ANSI_RESET
                );
            }

            if !sync.mapped_manifests.is_empty() {
                println!("\nMapped Manifests ({}):", sync.mapped_manifests.len());
                let mut rows = vec![vec![
                    "MANIFEST".into(),
                    "NAMESPACE(S)".into(),
                    "STATE".into(),
                    "UPSTREAM-ORIGIN".into(),
                ]];
                for m in &sync.mapped_manifests {
                    rows.push(vec![
                        m.filename.clone(),
                        m.namespaces.join(","),
                        if m.in_sync {
                            "InSync".into()
                        } else {
                            "Drifted".into()
                        },
                        m.origin_manifest.clone().unwrap_or_else(|| "-".to_string()),
                    ]);
                }
                print_table(&rows);
            }

            if !sync.unmapped_namespaces.is_empty() {
                println!(
                    "\nUnmapped Active Services (未写入 {}):",
                    sync.manifests_dir
                );
                for u in &sync.unmapped_namespaces {
                    println!(
                        "  {}• namespace/{}{} ({})  [from: {}]",
                        ANSI_YELLOW,
                        u.namespace,
                        ANSI_RESET,
                        u.workloads.join(", "),
                        u.applied_from_path.as_deref().unwrap_or("runtime")
                    );
                    println!("    Export command: {}", u.export_command);
                }
            }

            if !sync.drifted_manifests.is_empty() {
                println!("\nRuntime-vs-File Drift (运行态与 YAML 文件不一致):");
                for d in &sync.drifted_manifests {
                    println!(
                        "  {}• {} (namespace: {}, {}):{}",
                        ANSI_YELLOW, d.filename, d.namespace, d.drift_kind, ANSI_RESET
                    );
                    for item in &d.diff_items {
                        println!("    - {}", item);
                    }
                }
            }

            if !sync.upstream_updates.is_empty() {
                println!("\nUpstream Project Updates (项目内部初始配置更新):");
                for up in &sync.upstream_updates {
                    println!(
                        "  {}• {} <- {}:{}",
                        ANSI_YELLOW, up.filename, up.origin_manifest, ANSI_RESET
                    );
                    for item in &up.diff_items {
                        println!("    - {}", item);
                    }
                }
            }

            if !sync.discovered_projects.is_empty() {
                println!("\nDiscovered Local WASI Projects:");
                let mut rows = vec![vec![
                    "PROJECT".into(),
                    "CONFIG".into(),
                    "IMPORT-STATUS".into(),
                    "PATH".into(),
                ]];
                for p in &sync.discovered_projects {
                    rows.push(vec![
                        p.name.clone(),
                        p.detected_kind.clone(),
                        if let Some(mf) = &p.mapped_manifest {
                            format!("Imported ({})", mf)
                        } else {
                            "Unimported (未收纳)".into()
                        },
                        p.project_dir.clone(),
                    ]);
                }
                print_table(&rows);
            }
            Ok(())
        }
        SyncAction::Diff { namespace } => {
            let sync = load_sync_report(paths).await?;
            let ns_f = namespace.as_deref();
            let mut printed = false;

            for u in &sync.unmapped_namespaces {
                if ns_f.map(|f| f != u.namespace).unwrap_or(false) {
                    continue;
                }
                printed = true;
                println!(
                    "=== Unmapped Namespace: {} (not in {}) ===",
                    u.namespace, sync.manifests_dir
                );
                println!("  Workloads: {}", u.workloads.join(", "));
                println!("  Run:       {}\n", u.export_command);
            }

            for d in &sync.drifted_manifests {
                if ns_f.map(|f| f != d.namespace).unwrap_or(false) {
                    continue;
                }
                printed = true;
                println!(
                    "=== Drift in manifests/{} (namespace: {}) ===",
                    d.filename, d.namespace
                );
                for item in &d.diff_items {
                    println!("  * {}", item);
                }
                println!();
            }

            for up in &sync.upstream_updates {
                if ns_f.map(|f| f != up.namespace).unwrap_or(false) {
                    continue;
                }
                printed = true;
                println!(
                    "=== Upstream Project Update for manifests/{} ({}) ===",
                    up.filename, up.origin_manifest
                );
                for item in &up.diff_items {
                    println!("  * {}", item);
                }
                println!();
            }

            if !printed {
                println!(
                    "{}{}✓ No drift or unmapped services detected ({} is 100% in sync).{}",
                    ANSI_GREEN, ANSI_BOLD, sync.manifests_dir, ANSI_RESET
                );
            }
            Ok(())
        }
        SyncAction::Export { namespace, all } => {
            let target_ns = if all { None } else { namespace };
            if try_ping_daemon(paths).await.is_some() {
                match send_ipc(
                    paths,
                    &DaemonRequest::SyncWriteback {
                        namespace: target_ns,
                    },
                )
                .await?
                {
                    DaemonResponse::Report(rep) => {
                        for line in rep.lines {
                            println!("{}", line);
                        }
                        return Ok(());
                    }
                    DaemonResponse::Error { message } => bail!("{}", message),
                    other => bail!("unexpected daemon response: {:?}", other),
                }
            }

            // Offline fallback using persisted state.json
            let (_running, _pid, mut state) = load_live_or_disk_state(paths).await?;
            let sdir = paths.resolve_services_dir();
            if let Some(ns) = target_ns {
                let res = export_namespace_to_services_dir(&mut state, &sdir, &ns)?;
                println!("exported namespace '{}' -> {}", res.namespace, res.path);
            } else {
                let results = export_all_to_services_dir(&mut state, &sdir)?;
                for res in results {
                    println!("exported namespace '{}' -> {}", res.namespace, res.path);
                }
            }
            Ok(())
        }
        SyncAction::Apply {
            prune,
            build,
            restart,
        } => {
            let (_pid, _port, _started) = ensure_daemon_running(paths, None).await?;
            match send_ipc(
                paths,
                &DaemonRequest::SyncReload {
                    prune,
                    build,
                    restart,
                },
            )
            .await?
            {
                DaemonResponse::Report(rep) => {
                    for line in rep.lines {
                        println!("{}", line);
                    }
                    if let Ok(sync) = load_sync_report(paths).await {
                        print_sync_prompt_banner(&sync);
                    }
                    Ok(())
                }
                DaemonResponse::Error { message } => bail!("{}", message),
                other => bail!("unexpected daemon response: {:?}", other),
            }
        }
    }
}

async fn cmd_delete(paths: &Wk3sPaths, args: DeleteArgs) -> Result<()> {
    if try_ping_daemon(paths).await.is_none() {
        bail!("wk3s control plane is not running (start with 'wk3s cluster up')");
    }

    if let Some(file_path) = args.filename {
        let resources = load_manifests_from_path(&file_path)?;
        let targets: Vec<ResourceRef> = resources.iter().map(|r| r.to_ref()).collect();
        match send_ipc(paths, &DaemonRequest::DeleteResources { targets }).await? {
            DaemonResponse::Report(rep) => {
                for line in rep.lines {
                    println!("{}", line);
                }
                return Ok(());
            }
            DaemonResponse::Error { message } => bail!("{}", message),
            other => bail!("unexpected daemon response: {:?}", other),
        }
    }

    let Some(raw_kind) = args.kind else {
        bail!("specify either '-f <manifest.yaml>' or '<kind> <name>' (e.g. 'wk3s delete namespace sandbox')");
    };
    let Some(name) = args.name else {
        bail!(
            "missing resource name for 'wk3s delete {} <name>'",
            raw_kind
        );
    };

    let norm_kind = normalize_kind_alias(&raw_kind)?;
    if norm_kind == "namespace" {
        match send_ipc(paths, &DaemonRequest::DeleteNamespace { namespace: name }).await? {
            DaemonResponse::Report(rep) => {
                for line in rep.lines {
                    println!("{}", line);
                }
                return Ok(());
            }
            DaemonResponse::Error { message } => bail!("{}", message),
            other => bail!("unexpected daemon response: {:?}", other),
        }
    }

    let targets = vec![ResourceRef {
        kind: norm_kind.to_string(),
        namespace: args.namespace,
        name,
    }];
    match send_ipc(paths, &DaemonRequest::DeleteResources { targets }).await? {
        DaemonResponse::Report(rep) => {
            for line in rep.lines {
                println!("{}", line);
            }
            Ok(())
        }
        DaemonResponse::Error { message } => bail!("{}", message),
        other => bail!("unexpected daemon response: {:?}", other),
    }
}

fn normalize_kind_alias(raw: &str) -> Result<&'static str> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "all" => Ok("all"),
        "pod" | "pods" | "po" => Ok("pods"),
        "deployment" | "deployments" | "deploy" => Ok("deployment"),
        "statefulset" | "statefulsets" | "sts" => Ok("statefulset"),
        "service" | "services" | "svc" => Ok("service"),
        "ingress" | "ingresses" | "ing" => Ok("ingress"),
        "cronjob" | "cronjobs" | "cj" => Ok("cronjob"),
        "namespace" | "namespaces" | "ns" => Ok("namespace"),
        "configmap" | "configmaps" | "cm" => Ok("configmap"),
        "secret" | "secrets" => Ok("secret"),
        other => bail!(
            "unknown resource type '{}' (supported: all, pods, deployments/deploy, statefulsets/sts, services/svc, ingresses/ing, cronjobs/cj, namespaces/ns, configmaps/cm, secrets)",
            other
        ),
    }
}

async fn cmd_get(paths: &Wk3sPaths, args: GetArgs) -> Result<()> {
    let kind = normalize_kind_alias(&args.kind)?;
    let (_running, _pid, state) = load_live_or_disk_state(paths).await?;
    let show_ns = args.all_namespaces;
    let ns_filter = if args.all_namespaces {
        None
    } else {
        Some(args.namespace.as_str())
    };
    let name_filter = args.name.as_deref();

    if let Some(fmt) = args.output.as_deref() {
        if fmt.eq_ignore_ascii_case("json") {
            let val = build_json_output(&state, kind, ns_filter, name_filter);
            println!("{}", serde_json::to_string_pretty(&val)?);
            return Ok(());
        }
        bail!("unsupported output format '{}' (supported: json)", fmt);
    }

    match kind {
        "namespace" => {
            let mut rows = vec![vec!["NAME".into(), "STATUS".into(), "AGE".into()]];
            for ns in state.namespaces.values() {
                if name_filter.map(|f| f != ns.name).unwrap_or(false) {
                    continue;
                }
                rows.push(vec![
                    ns.name.clone(),
                    "Active".to_string(),
                    format_age(&ns.created_at),
                ]);
            }
            print_Resource_table(&rows, ns_filter);
        }
        "pods" => {
            let rows = build_pods_table(&state, ns_filter, name_filter, show_ns, false);
            print_Resource_table(&rows, ns_filter);
        }
        "deployment" => {
            let rows = build_deployments_table(&state, ns_filter, name_filter, show_ns, false);
            print_Resource_table(&rows, ns_filter);
        }
        "statefulset" => {
            let rows = build_statefulsets_table(&state, ns_filter, name_filter, show_ns, false);
            print_Resource_table(&rows, ns_filter);
        }
        "service" => {
            let rows = build_services_table(&state, ns_filter, name_filter, show_ns, false);
            print_Resource_table(&rows, ns_filter);
        }
        "ingress" => {
            let rows = build_ingresses_table(&state, ns_filter, name_filter, show_ns, false);
            print_Resource_table(&rows, ns_filter);
        }
        "cronjob" => {
            let rows = build_cronjobs_table(&state, ns_filter, name_filter, show_ns, false);
            print_Resource_table(&rows, ns_filter);
        }
        "configmap" => {
            let mut header = Vec::new();
            if show_ns {
                header.push("NAMESPACE".to_string());
            }
            header.extend(["NAME".to_string(), "DATA".to_string()]);
            let mut rows = vec![header];
            for (k, cm) in &state.config_maps {
                let (ns, name) = split_ns_key(k);
                if !matches_filters(ns, name, ns_filter, name_filter) {
                    continue;
                }
                let mut r = Vec::new();
                if show_ns {
                    r.push(ns.to_string());
                }
                r.push(name.to_string());
                r.push(cm.merged_data().len().to_string());
                rows.push(r);
            }
            print_Resource_table(&rows, ns_filter);
        }
        "secret" => {
            let mut header = Vec::new();
            if show_ns {
                header.push("NAMESPACE".to_string());
            }
            header.extend(["NAME".to_string(), "TYPE".to_string(), "DATA".to_string()]);
            let mut rows = vec![header];
            for (k, sec) in &state.secrets {
                let (ns, name) = split_ns_key(k);
                if !matches_filters(ns, name, ns_filter, name_filter) {
                    continue;
                }
                let mut r = Vec::new();
                if show_ns {
                    r.push(ns.to_string());
                }
                r.push(name.to_string());
                r.push(
                    sec.secret_type
                        .clone()
                        .unwrap_or_else(|| "Opaque".to_string()),
                );
                r.push(sec.merged_data().len().to_string());
                rows.push(r);
            }
            print_Resource_table(&rows, ns_filter);
        }
        "all" => {
            let sections = [
                build_pods_table(&state, ns_filter, name_filter, show_ns, true),
                build_statefulsets_table(&state, ns_filter, name_filter, show_ns, true),
                build_deployments_table(&state, ns_filter, name_filter, show_ns, true),
                build_services_table(&state, ns_filter, name_filter, show_ns, true),
                build_ingresses_table(&state, ns_filter, name_filter, show_ns, true),
                build_cronjobs_table(&state, ns_filter, name_filter, show_ns, true),
            ];
            let mut printed_any = false;
            for sec in &sections {
                if sec.len() > 1 {
                    if printed_any {
                        println!();
                    }
                    print_table(sec);
                    printed_any = true;
                }
            }
            if !printed_any {
                match ns_filter {
                    Some(ns) => println!("No resources found in {} namespace.", ns),
                    None => println!("No resources found."),
                }
            }
        }
        _ => unreachable!(),
    }

    if let Ok(sync) = load_sync_report(paths).await {
        print_sync_prompt_banner(&sync);
    }
    Ok(())
}

fn matches_filters(
    ns: &str,
    name: &str,
    ns_filter: Option<&str>,
    name_filter: Option<&str>,
) -> bool {
    if let Some(nsf) = ns_filter {
        if ns != nsf {
            return false;
        }
    }
    if let Some(nf) = name_filter {
        if name != nf {
            return false;
        }
    }
    true
}

fn format_ready_status(desired_replicas: u32, status: &str) -> (&'static str, String) {
    use std::io::IsTerminal;
    if desired_replicas == 0 {
        ("0/0", "Stopped".to_string())
    } else if status == "Running" {
        ("1/1", "Running".to_string())
    } else if status == "CrashLoopBackOff" && std::io::stdout().is_terminal() {
        (
            "0/1",
            format!("{}{}CrashLoopBackOff{}", ANSI_RED, ANSI_BOLD, ANSI_RESET),
        )
    } else {
        ("0/1", status.to_string())
    }
}

fn build_pods_table(
    state: &ClusterState,
    ns_filter: Option<&str>,
    name_filter: Option<&str>,
    show_ns: bool,
    prefix_kind: bool,
) -> Vec<Vec<String>> {
    let mut header = Vec::new();
    if show_ns {
        header.push("NAMESPACE".into());
    }
    header.extend([
        "NAME".into(),
        "READY".into(),
        "STATUS".into(),
        "RUNTIME".into(),
        "ENDPOINT".into(),
        "PID".into(),
        "RESTARTS".into(),
        "AGE".into(),
    ]);
    let mut rows = vec![header];

    for (k, sts) in &state.stateful_sets {
        let (ns, name) = split_ns_key(k);
        if !matches_filters(ns, name, ns_filter, name_filter) {
            continue;
        }
        let pod_name = format!("{}-0", name);
        let disp = if prefix_kind {
            format!("pod/{}", pod_name)
        } else {
            pod_name
        };
        let (ready, status) =
            format_ready_status(sts.resource.spec.effective_replicas(), &sts.status);
        let mut r = Vec::new();
        if show_ns {
            r.push(ns.into());
        }
        r.extend([
            disp,
            ready.into(),
            status,
            sts.resource.spec.runtime.clone(),
            format!("127.0.0.1:{}", sts.port),
            sts.pid
                .map(|p| p.to_string())
                .unwrap_or_else(|| "-".to_string()),
            sts.restarts.to_string(),
            format_age(&sts.created_at),
        ]);
        rows.push(r);
    }

    for (k, dep) in &state.deployments {
        let (ns, name) = split_ns_key(k);
        if !matches_filters(ns, name, ns_filter, name_filter) {
            continue;
        }
        let suffix = if dep.wasm_sha256.len() >= 7 {
            &dep.wasm_sha256[..7]
        } else {
            "wasi"
        };
        let pod_name = format!("{}-{}", name, suffix);
        let disp = if prefix_kind {
            format!("pod/{}", pod_name)
        } else {
            pod_name
        };
        let (ready, status) =
            format_ready_status(dep.resource.spec.effective_replicas(), &dep.status);
        let mut r = Vec::new();
        if show_ns {
            r.push(ns.into());
        }
        r.extend([
            disp,
            ready.into(),
            status,
            dep.resource.spec.runtime.clone(),
            format!("127.0.0.1:{}", dep.port),
            dep.pid
                .map(|p| p.to_string())
                .unwrap_or_else(|| "-".to_string()),
            dep.restarts.to_string(),
            format_age(&dep.created_at),
        ]);
        rows.push(r);
    }
    rows
}

fn build_statefulsets_table(
    state: &ClusterState,
    ns_filter: Option<&str>,
    name_filter: Option<&str>,
    show_ns: bool,
    prefix_kind: bool,
) -> Vec<Vec<String>> {
    let mut header = Vec::new();
    if show_ns {
        header.push("NAMESPACE".into());
    }
    header.extend([
        "NAME".into(),
        "READY".into(),
        "STATUS".into(),
        "RUNTIME".into(),
        "ENDPOINT".into(),
        "AGE".into(),
    ]);
    let mut rows = vec![header];

    for (k, sts) in &state.stateful_sets {
        let (ns, name) = split_ns_key(k);
        if !matches_filters(ns, name, ns_filter, name_filter) {
            continue;
        }
        let disp = if prefix_kind {
            format!("statefulset.apps/{}", name)
        } else {
            name.to_string()
        };
        let (ready, status) =
            format_ready_status(sts.resource.spec.effective_replicas(), &sts.status);
        let mut r = Vec::new();
        if show_ns {
            r.push(ns.into());
        }
        r.extend([
            disp,
            ready.into(),
            status,
            sts.resource.spec.runtime.clone(),
            format!("127.0.0.1:{}", sts.port),
            format_age(&sts.created_at),
        ]);
        rows.push(r);
    }
    rows
}

fn build_deployments_table(
    state: &ClusterState,
    ns_filter: Option<&str>,
    name_filter: Option<&str>,
    show_ns: bool,
    prefix_kind: bool,
) -> Vec<Vec<String>> {
    let mut header = Vec::new();
    if show_ns {
        header.push("NAMESPACE".into());
    }
    header.extend([
        "NAME".into(),
        "READY".into(),
        "STATUS".into(),
        "RUNTIME".into(),
        "ENDPOINT".into(),
        "UPSTREAMS".into(),
        "AGE".into(),
    ]);
    let mut rows = vec![header];

    for (k, dep) in &state.deployments {
        let (ns, name) = split_ns_key(k);
        if !matches_filters(ns, name, ns_filter, name_filter) {
            continue;
        }
        let disp = if prefix_kind {
            format!("deployment.apps/{}", name)
        } else {
            name.to_string()
        };
        let (ready, status) =
            format_ready_status(dep.resource.spec.effective_replicas(), &dep.status);
        let upstreams = if dep.resolved_upstreams.is_empty() {
            "-".to_string()
        } else {
            dep.resolved_upstreams.clone()
        };
        let mut r = Vec::new();
        if show_ns {
            r.push(ns.into());
        }
        r.extend([
            disp,
            ready.into(),
            status,
            dep.resource.spec.runtime.clone(),
            format!("127.0.0.1:{}", dep.port),
            upstreams,
            format_age(&dep.created_at),
        ]);
        rows.push(r);
    }
    rows
}

fn build_services_table(
    state: &ClusterState,
    ns_filter: Option<&str>,
    name_filter: Option<&str>,
    show_ns: bool,
    prefix_kind: bool,
) -> Vec<Vec<String>> {
    let mut header = Vec::new();
    if show_ns {
        header.push("NAMESPACE".into());
    }
    header.extend([
        "NAME".into(),
        "TYPE".into(),
        "CLUSTER-DNS".into(),
        "TARGET".into(),
        "PORT(S)".into(),
        "AGE".into(),
    ]);
    let mut rows = vec![header];

    for (k, svc) in &state.services {
        let (ns, name) = split_ns_key(k);
        if !matches_filters(ns, name, ns_filter, name_filter) {
            continue;
        }
        let disp = if prefix_kind {
            format!("service/{}", name)
        } else {
            name.to_string()
        };
        let mut r = Vec::new();
        if show_ns {
            r.push(ns.into());
        }
        r.extend([
            disp,
            "ClusterIP".into(),
            format!("{}.{}.svc", name, ns),
            format!("{}/{}", svc.target_kind, svc.target_workload),
            format!(
                "{}->127.0.0.1:{}/TCP",
                svc.resource.spec.logical_port(),
                svc.target_port
            ),
            format_age(&svc.created_at),
        ]);
        rows.push(r);
    }
    rows
}

fn build_ingresses_table(
    state: &ClusterState,
    ns_filter: Option<&str>,
    name_filter: Option<&str>,
    show_ns: bool,
    prefix_kind: bool,
) -> Vec<Vec<String>> {
    let mut header = Vec::new();
    if show_ns {
        header.push("NAMESPACE".into());
    }
    header.extend([
        "NAME".into(),
        "CLASS".into(),
        "HOSTS".into(),
        "ADDRESS".into(),
        "PORTS".into(),
        "URL".into(),
        "AGE".into(),
    ]);
    let mut rows = vec![header];

    for (k, ing) in &state.ingresses {
        let (ns, name) = split_ns_key(k);
        if !matches_filters(ns, name, ns_filter, name_filter) {
            continue;
        }
        let disp = if prefix_kind {
            format!("ingress.networking.k8s.io/{}", name)
        } else {
            name.to_string()
        };
        let hosts: Vec<&str> = ing
            .resource
            .spec
            .rules
            .iter()
            .map(|r| r.host.as_str())
            .collect();
        let urls: Vec<String> = hosts
            .iter()
            .map(|h| format!("http://{}:{}", h, state.gateway_port))
            .collect();
        let mut r = Vec::new();
        if show_ns {
            r.push(ns.into());
        }
        r.extend([
            disp,
            ing.resource
                .spec
                .ingress_class_name
                .clone()
                .unwrap_or_else(|| "caddy".into()),
            hosts.join(","),
            "127.0.0.1,::1".into(),
            state.gateway_port.to_string(),
            urls.join(","),
            format_age(&ing.created_at),
        ]);
        rows.push(r);
    }
    rows
}

fn build_cronjobs_table(
    state: &ClusterState,
    ns_filter: Option<&str>,
    name_filter: Option<&str>,
    show_ns: bool,
    prefix_kind: bool,
) -> Vec<Vec<String>> {
    let mut header = Vec::new();
    if show_ns {
        header.push("NAMESPACE".into());
    }
    header.extend([
        "NAME".into(),
        "SCHEDULE".into(),
        "SUSPEND".into(),
        "RUNS".into(),
        "LAST-STATUS".into(),
        "LAST-SCHEDULE".into(),
        "AGE".into(),
    ]);
    let mut rows = vec![header];

    for (k, cj) in &state.cron_jobs {
        let (ns, name) = split_ns_key(k);
        if !matches_filters(ns, name, ns_filter, name_filter) {
            continue;
        }
        let disp = if prefix_kind {
            format!("cronjob.batch/{}", name)
        } else {
            name.to_string()
        };
        let last_sched = cj
            .last_schedule_time
            .as_deref()
            .map(format_age)
            .unwrap_or_else(|| "<none>".to_string());
        let mut r = Vec::new();
        if show_ns {
            r.push(ns.into());
        }
        r.extend([
            disp,
            cj.resource.spec.schedule.clone(),
            if cj.resource.spec.suspend {
                "True".into()
            } else {
                "False".into()
            },
            cj.run_count.to_string(),
            cj.last_status
                .clone()
                .unwrap_or_else(|| "<pending>".to_string()),
            last_sched,
            format_age(&cj.created_at),
        ]);
        rows.push(r);
    }
    rows
}

fn build_json_output(
    state: &ClusterState,
    kind: &str,
    ns_filter: Option<&str>,
    name_filter: Option<&str>,
) -> serde_json::Value {
    let filter_key = |k: &str| {
        let (ns, name) = split_ns_key(k);
        matches_filters(ns, name, ns_filter, name_filter)
    };

    match kind {
        "namespace" => json!({
            "kind": "NamespaceList",
            "items": state.namespaces.values()
                .filter(|n| name_filter.map(|f| f == n.name).unwrap_or(true))
                .collect::<Vec<_>>()
        }),
        "deployment" => json!({
            "kind": "DeploymentList",
            "items": state.deployments.iter()
                .filter(|(k, _)| filter_key(k))
                .map(|(_, v)| v)
                .collect::<Vec<_>>()
        }),
        "statefulset" => json!({
            "kind": "StatefulSetList",
            "items": state.stateful_sets.iter()
                .filter(|(k, _)| filter_key(k))
                .map(|(_, v)| v)
                .collect::<Vec<_>>()
        }),
        "service" => json!({
            "kind": "ServiceList",
            "items": state.services.iter()
                .filter(|(k, _)| filter_key(k))
                .map(|(_, v)| v)
                .collect::<Vec<_>>()
        }),
        "ingress" => json!({
            "kind": "IngressList",
            "items": state.ingresses.iter()
                .filter(|(k, _)| filter_key(k))
                .map(|(_, v)| v)
                .collect::<Vec<_>>()
        }),
        "cronjob" => json!({
            "kind": "CronJobList",
            "items": state.cron_jobs.iter()
                .filter(|(k, _)| filter_key(k))
                .map(|(_, v)| v)
                .collect::<Vec<_>>()
        }),
        "configmap" => json!({
            "kind": "ConfigMapList",
            "items": state.config_maps.iter()
                .filter(|(k, _)| filter_key(k))
                .map(|(_, v)| v)
                .collect::<Vec<_>>()
        }),
        "secret" => json!({
            "kind": "SecretList",
            "items": state.secrets.iter()
                .filter(|(k, _)| filter_key(k))
                .map(|(_, v)| v)
                .collect::<Vec<_>>()
        }),
        _ => json!({
            "kind": "List",
            "gatewayPort": state.gateway_port,
            "consoleHost": state.console_host,
            "statefulSets": state.stateful_sets.iter().filter(|(k, _)| filter_key(k)).map(|(_, v)| v).collect::<Vec<_>>(),
            "deployments": state.deployments.iter().filter(|(k, _)| filter_key(k)).map(|(_, v)| v).collect::<Vec<_>>(),
            "services": state.services.iter().filter(|(k, _)| filter_key(k)).map(|(_, v)| v).collect::<Vec<_>>(),
            "ingresses": state.ingresses.iter().filter(|(k, _)| filter_key(k)).map(|(_, v)| v).collect::<Vec<_>>(),
            "cronJobs": state.cron_jobs.iter().filter(|(k, _)| filter_key(k)).map(|(_, v)| v).collect::<Vec<_>>(),
        }),
    }
}

#[allow(non_snake_case)]
fn print_Resource_table(rows: &[Vec<String>], ns_filter: Option<&str>) {
    if rows.len() <= 1 {
        match ns_filter {
            Some(ns) => println!("No resources found in {} namespace.", ns),
            None => println!("No resources found."),
        }
        return;
    }
    print_table(rows);
}

fn visible_str_width(s: &str) -> usize {
    let mut width = 0usize;
    let mut in_ansi = false;
    for ch in s.chars() {
        if in_ansi {
            if ch == 'm' {
                in_ansi = false;
            }
        } else if ch == '\x1b' {
            in_ansi = true;
        } else {
            width += 1;
        }
    }
    width
}

fn print_table(rows: &[Vec<String>]) {
    if rows.is_empty() {
        return;
    }
    let cols = rows[0].len();
    let mut widths = vec![0usize; cols];
    for row in rows {
        for (i, cell) in row.iter().enumerate() {
            if i < cols {
                widths[i] = widths[i].max(visible_str_width(cell));
            }
        }
    }

    for row in rows {
        let mut line = String::new();
        for (i, cell) in row.iter().enumerate() {
            if i + 1 == row.len() {
                line.push_str(cell);
            } else {
                let pad_spaces = (widths[i] + 3).saturating_sub(visible_str_width(cell));
                line.push_str(cell);
                for _ in 0..pad_spaces {
                    line.push(' ');
                }
            }
        }
        println!("{}", line);
    }
}

async fn cmd_logs(paths: &Wk3sPaths, args: LogsArgs) -> Result<()> {
    let target = args.target.trim();
    if target.eq_ignore_ascii_case("caddy") {
        print_log_file(&paths.caddy_log_path(), args.tail, "caddy")?;
        return Ok(());
    }
    if target.eq_ignore_ascii_case("daemon") || target.eq_ignore_ascii_case("control-plane") {
        print_log_file(&paths.daemon_log_path(), args.tail, "wk3s-daemon")?;
        return Ok(());
    }

    let (explicit_kind, name) = if let Some((k, n)) = target.split_once('/') {
        (Some(normalize_kind_alias(k)?), n)
    } else {
        (None, target)
    };

    let dep_log = paths.deployment_log_file(&args.namespace, name);
    let sts_log = paths.statefulset_log_file(&args.namespace, name);

    match explicit_kind {
        Some("deployment") => {
            print_deployment_logs(paths, &args.namespace, name, args.tail)?;
            return Ok(());
        }
        Some("statefulset") => {
            print_log_file(&sts_log, args.tail, &format!("{}/{}", args.namespace, name))?;
            return Ok(());
        }
        _ => {
            if dep_log.exists() {
                print_deployment_logs(paths, &args.namespace, name, args.tail)?;
                return Ok(());
            }
            if sts_log.exists() {
                print_log_file(&sts_log, args.tail, &format!("{}/{}", args.namespace, name))?;
                return Ok(());
            }
        }
    }

    bail!(
        "no logs found for workload '{}' in namespace '{}' (tip: pass '-n <namespace>' or 'wk3s logs caddy')",
        name,
        args.namespace
    )
}

fn print_deployment_logs(paths: &Wk3sPaths, ns: &str, name: &str, tail: usize) -> Result<()> {
    let main_log = paths.deployment_log_file(ns, name);
    print_log_file(&main_log, tail, &format!("deployment/{}/{}", ns, name))?;

    let comp_logs_dir = paths.deployment_logs_dir(ns, name);
    if comp_logs_dir.exists() {
        if let Ok(entries) = fs::read_dir(&comp_logs_dir) {
            for entry in entries.flatten() {
                let p = entry.path();
                if p.is_file() && !is_rotated_archive_file(&p) {
                    let content = read_tail_lines(&p, tail);
                    if !content.trim().is_empty() {
                        println!(
                            "\n--- component log: {} ---\n{}",
                            p.file_name().unwrap_or_default().to_string_lossy(),
                            content
                        );
                    }
                }
            }
        }
    }
    Ok(())
}

fn print_log_file(path: &Path, tail: usize, label: &str) -> Result<()> {
    if !path.exists() {
        bail!(
            "log file for '{}' does not exist yet ({})",
            label,
            path.display()
        );
    }
    let out = read_tail_lines(path, tail);
    if out.is_empty() {
        println!("(log file {} is empty)", path.display());
    } else {
        println!("{}", out);
    }
    Ok(())
}

async fn cmd_hosts(paths: &Wk3sPaths) -> Result<()> {
    let (_running, _pid, state) = load_live_or_disk_state(paths).await?;

    let mut rows = vec![vec![
        "HOST".into(),
        "GATEWAY-URL".into(),
        "NAMESPACE/SERVICE".into(),
        "STATUS".into(),
        "MACOS-DNS-RESOLUTION".into(),
    ]];
    let mut custom_hosts = BTreeSet::new();

    rows.push(vec![
        state.console_host.clone(),
        format!("http://{}:{}", state.console_host, state.gateway_port),
        "system/wk3s-console".into(),
        "1/1 Running".into(),
        "Automatic (*.localhost -> ::1 / 127.0.0.1)".into(),
    ]);

    for ing in state.ingresses.values() {
        let ns = ing.resource.metadata.effective_namespace();
        for rule in &ing.resource.spec.rules {
            let host = rule.host.trim().to_ascii_lowercase();
            let auto_localhost = host == "localhost" || host.ends_with(".localhost");
            if !auto_localhost {
                custom_hosts.insert(host.clone());
            }
            let svc_names: Vec<String> = rule
                .http
                .paths
                .iter()
                .map(|p| {
                    if let Some(b) = &p.backend {
                        format!("{}/{}", ns, b.service.name)
                    } else {
                        format!("{}/staticDir", ns)
                    }
                })
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();

            let status_desc = rule
                .http
                .paths
                .iter()
                .find_map(|p| {
                    if let Some(b) = &p.backend {
                        state
                            .resolve_service_target(ns, &b.service.name)
                            .ok()
                            .map(|t| {
                                if t.desired_replicas == 0 {
                                    "0/0 Stopped (On-Demand)".to_string()
                                } else {
                                    "1/1 Active".to_string()
                                }
                            })
                    } else if p.static_dir.is_some() {
                        Some("Static Files (Caddy)".to_string())
                    } else {
                        None
                    }
                })
                .unwrap_or_else(|| "-".to_string());

            rows.push(vec![
                host.clone(),
                format!("http://{}:{}", host, state.gateway_port),
                svc_names.join(","),
                status_desc,
                if auto_localhost {
                    "Automatic (*.localhost -> ::1 / 127.0.0.1)".into()
                } else {
                    "Custom domain (/etc/hosts entry needed)".into()
                },
            ]);
        }
    }

    print_table(&rows);

    if !custom_hosts.is_empty() {
        let list = custom_hosts.into_iter().collect::<Vec<_>>().join(" ");
        println!("\nOptional /etc/hosts lines for custom non-.localhost domains:");
        println!("  127.0.0.1 {}", list);
        println!("  ::1       {}", list);
    } else {
        println!(
            "\nAll active Ingress hosts use *.localhost and resolve automatically on macOS (zero /etc/hosts edits required)."
        );
    }
    println!(
        "Optional port-80 Caddy snippet: {}",
        paths.port80_snippet_path().display()
    );
    Ok(())
}

async fn cmd_system(paths: &Wk3sPaths, action: SystemAction) -> Result<()> {
    match action {
        SystemAction::Install { gateway_port } => {
            let plist_path = install_launch_agent(paths, gateway_port)?;
            println!(
                "installed & loaded LaunchAgent '{}' -> {}",
                LAUNCHD_LABEL,
                plist_path.display()
            );
            println!(
                "wk3s daemon will now auto-start on macOS login (gateway=http://*.wasi.localhost:{})",
                gateway_port
            );
            Ok(())
        }
        SystemAction::Uninstall => {
            let (plist_path, removed) = uninstall_launch_agent()?;
            if removed {
                println!(
                    "unloaded & removed LaunchAgent '{}' ({})",
                    LAUNCHD_LABEL,
                    plist_path.display()
                );
            } else {
                println!(
                    "LaunchAgent '{}' was not installed ({})",
                    LAUNCHD_LABEL,
                    plist_path.display()
                );
            }
            Ok(())
        }
        SystemAction::Status => {
            let agent = query_launch_agent_status()?;
            println!("macOS LaunchAgent:");
            println!("  Label:          {}", agent.label);
            println!("  Plist:          {}", agent.plist_path.display());
            println!(
                "  Installed:      {}",
                if agent.installed { "Yes" } else { "No" }
            );
            match (agent.loaded, agent.launchctl_detail) {
                (true, Some(detail)) => println!("  Loaded:         Yes ({})", detail),
                (true, None) => println!("  Loaded:         Yes"),
                (false, _) => println!("  Loaded:         No"),
            }
            println!();
            cmd_cluster_status(paths).await
        }
    }
}

async fn cmd_backup(paths: &Wk3sPaths, args: BackupArgs) -> Result<()> {
    let (_running, _pid, state) = load_live_or_disk_state(paths).await?;
    let ns_filter = args.namespace.as_deref();
    let mut backed_up = 0usize;
    let mut matched_any = false;

    for (key, sts) in &state.stateful_sets {
        let (ns, name) = split_ns_key(key);
        if ns_filter.map(|f| f != ns).unwrap_or(false) {
            continue;
        }
        let Some(u) = &sts.resource.spec.unionid else {
            continue;
        };
        matched_any = true;
        let db_path = Path::new(&u.db_path);
        match backup_redb_file(db_path, "snapshot", None)? {
            Some(backup_path) => {
                println!(
                    "backed up statefulset/{}/{}: {} -> {}",
                    ns,
                    name,
                    db_path.display(),
                    backup_path.display()
                );
                backed_up += 1;
            }
            None => {
                println!(
                    "skipped statefulset/{}/{}: database file does not exist yet ({})",
                    ns,
                    name,
                    db_path.display()
                );
            }
        }
    }

    if !matched_any {
        match ns_filter {
            Some(ns) => println!("No unionid StatefulSets found in namespace '{}'.", ns),
            None => println!("No unionid StatefulSets registered in cluster state."),
        }
    } else {
        println!("completed {} database backup(s)", backed_up);
    }
    Ok(())
}

async fn cmd_export_k8s(paths: &Wk3sPaths, args: ExportK8sArgs) -> Result<()> {
    let resources = if let Some(file_path) = &args.filename {
        let loaded = load_manifests_from_path(file_path)?;
        if let Some(ns) = args.namespace.as_deref() {
            loaded
                .into_iter()
                .filter(|r| r.namespace() == ns)
                .collect::<Vec<_>>()
        } else {
            loaded
        }
    } else {
        let (_running, _pid, state) = load_live_or_disk_state(paths).await?;
        if let Some(ns) = args.namespace.as_deref() {
            let mut live = collect_live_namespace_resources(&state, ns);
            if live.is_empty() {
                let mapped = scan_namespace_manifest_files(&paths.resolve_services_dir());
                if let Some(disk_file) = mapped.get(ns) {
                    live = load_manifests_from_path(disk_file)?
                        .into_iter()
                        .filter(|r| r.namespace() == ns)
                        .collect();
                }
            }
            live
        } else {
            let mut all = Vec::new();
            for ns in state.active_namespaces() {
                if state.namespace_has_resources(&ns) {
                    all.extend(collect_live_namespace_resources(&state, &ns));
                }
            }
            all
        }
    };

    if resources.is_empty() {
        bail!("no resources found to export (pass '-f <manifest.yaml>' or '-n <namespace>')");
    }

    let opts = K8sExportOptions {
        image_prefix: args.image_prefix,
    };
    let k8s_yaml = export_resources_to_k8s_yaml(&resources, &opts)?;

    if let Some(out_path) = args.output {
        if let Some(parent) = out_path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        fs::write(&out_path, &k8s_yaml)
            .with_context(|| format!("failed to write {}", out_path.display()))?;
        println!(
            "exported Linux k3s + SpinKube manifest -> {}",
            out_path.display()
        );
    } else {
        print!("{}", k8s_yaml);
    }
    Ok(())
}
