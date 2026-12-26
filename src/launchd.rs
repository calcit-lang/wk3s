use std::collections::BTreeSet;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{bail, Context, Result};

use crate::paths::Wk3sPaths;

pub const LAUNCHD_LABEL: &str = "org.calcit-lang.wk3s";
pub const LAUNCHD_PLIST_FILENAME: &str = "org.calcit-lang.wk3s.plist";

#[derive(Debug, Clone)]
pub struct LaunchAgentStatus {
    pub label: String,
    pub plist_path: PathBuf,
    pub installed: bool,
    pub loaded: bool,
    pub launchctl_detail: Option<String>,
}

pub fn launch_agents_dir(user_home: &Path) -> PathBuf {
    user_home.join("Library").join("LaunchAgents")
}

pub fn launch_agent_plist_path(user_home: &Path) -> PathBuf {
    launch_agents_dir(user_home).join(LAUNCHD_PLIST_FILENAME)
}

pub fn build_launchd_path(user_home: &Path, extra_path_env: Option<&str>) -> String {
    let mut ordered = Vec::new();
    let mut seen = BTreeSet::new();

    let mut push_dir = |dir: String| {
        let trimmed = dir.trim().to_string();
        if !trimmed.is_empty() && seen.insert(trimmed.clone()) {
            ordered.push(trimmed);
        }
    };

    push_dir(user_home.join(".local/bin").to_string_lossy().into_owned());
    push_dir(user_home.join(".cargo/bin").to_string_lossy().into_owned());
    push_dir("/opt/homebrew/bin".to_string());
    push_dir("/usr/local/bin".to_string());
    push_dir("/usr/bin".to_string());
    push_dir("/bin".to_string());
    push_dir("/usr/sbin".to_string());
    push_dir("/sbin".to_string());

    if let Some(raw) = extra_path_env {
        for p in env::split_paths(raw) {
            push_dir(p.to_string_lossy().into_owned());
        }
    }

    ordered.join(":")
}

pub fn render_launchd_plist(
    wk3s_exe: &Path,
    user_home: &Path,
    wk3s_paths: &Wk3sPaths,
    gateway_port: u16,
    services_dir_env: Option<&str>,
    extra_path_env: Option<&str>,
) -> String {
    let path_value = build_launchd_path(user_home, extra_path_env);
    let log_path = wk3s_paths.daemon_log_path();
    let default_wk3s_home = user_home.join(".wk3s");

    let mut env_entries = vec![
        ("HOME", user_home.to_string_lossy().into_owned()),
        ("PATH", path_value),
    ];
    if wk3s_paths.home != default_wk3s_home {
        env_entries.push(("WK3S_HOME", wk3s_paths.home.to_string_lossy().into_owned()));
    }
    if let Some(sdir) = services_dir_env.map(str::trim).filter(|s| !s.is_empty()) {
        env_entries.push(("WK3S_SERVICES_DIR", sdir.to_string()));
    }

    let mut xml = String::new();
    xml.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
    xml.push_str("<!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" \"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">\n");
    xml.push_str("<plist version=\"1.0\">\n");
    xml.push_str("<dict>\n");
    xml.push_str("  <key>Label</key>\n");
    xml.push_str(&format!(
        "  <string>{}</string>\n",
        xml_escape(LAUNCHD_LABEL)
    ));
    xml.push_str("  <key>ProgramArguments</key>\n");
    xml.push_str("  <array>\n");
    xml.push_str(&format!(
        "    <string>{}</string>\n",
        xml_escape(&wk3s_exe.to_string_lossy())
    ));
    xml.push_str("    <string>daemon</string>\n");
    xml.push_str("    <string>--gateway-port</string>\n");
    xml.push_str(&format!("    <string>{}</string>\n", gateway_port));
    xml.push_str("  </array>\n");
    xml.push_str("  <key>RunAtLoad</key>\n");
    xml.push_str("  <true/>\n");
    xml.push_str("  <key>KeepAlive</key>\n");
    xml.push_str("  <true/>\n");
    xml.push_str("  <key>WorkingDirectory</key>\n");
    xml.push_str(&format!(
        "  <string>{}</string>\n",
        xml_escape(&user_home.to_string_lossy())
    ));
    xml.push_str("  <key>StandardOutPath</key>\n");
    xml.push_str(&format!(
        "  <string>{}</string>\n",
        xml_escape(&log_path.to_string_lossy())
    ));
    xml.push_str("  <key>StandardErrorPath</key>\n");
    xml.push_str(&format!(
        "  <string>{}</string>\n",
        xml_escape(&log_path.to_string_lossy())
    ));
    xml.push_str("  <key>EnvironmentVariables</key>\n");
    xml.push_str("  <dict>\n");
    for (k, v) in env_entries {
        xml.push_str(&format!("    <key>{}</key>\n", xml_escape(k)));
        xml.push_str(&format!("    <string>{}</string>\n", xml_escape(&v)));
    }
    xml.push_str("  </dict>\n");
    xml.push_str("</dict>\n");
    xml.push_str("</plist>\n");
    xml
}

pub fn install_launch_agent(paths: &Wk3sPaths, gateway_port: u16) -> Result<PathBuf> {
    paths.ensure_dirs()?;
    let user_home_raw = env::var("HOME").context("HOME environment variable is not set")?;
    let user_home = PathBuf::from(user_home_raw);
    let exe = env::current_exe().context("failed to resolve current wk3s executable path")?;
    let exe = fs::canonicalize(&exe).unwrap_or(exe);

    let services_dir_env = env::var("WK3S_SERVICES_DIR")
        .ok()
        .filter(|s| !s.trim().is_empty());
    let current_path_env = env::var("PATH").ok();

    let agents_dir = launch_agents_dir(&user_home);
    fs::create_dir_all(&agents_dir)
        .with_context(|| format!("failed to create {}", agents_dir.display()))?;

    let plist_path = launch_agent_plist_path(&user_home);
    let plist_xml = render_launchd_plist(
        &exe,
        &user_home,
        paths,
        gateway_port,
        services_dir_env.as_deref(),
        current_path_env.as_deref(),
    );
    fs::write(&plist_path, plist_xml)
        .with_context(|| format!("failed to write {}", plist_path.display()))?;

    let uid = unsafe { libc::geteuid() };
    let gui_domain = format!("gui/{}", uid);
    let service_target = format!("{}/{}", gui_domain, LAUNCHD_LABEL);
    let plist_arg = plist_path.to_string_lossy().into_owned();

    // Unload any previous definition first (ignore failure if not loaded yet).
    let _ = Command::new("launchctl")
        .args(["bootout", &gui_domain, &plist_arg])
        .output();
    let _ = Command::new("launchctl")
        .args(["bootout", &service_target])
        .output();

    // Bootstrap into gui/<uid> domain, falling back to legacy `launchctl load -w`.
    let bootstrap_out = Command::new("launchctl")
        .args(["bootstrap", &gui_domain, &plist_arg])
        .output()
        .context("failed to execute 'launchctl bootstrap'")?;

    if !bootstrap_out.status.success() {
        let load_out = Command::new("launchctl")
            .args(["load", "-w", &plist_arg])
            .output()
            .context("failed to execute fallback 'launchctl load -w'")?;
        if !load_out.status.success() {
            bail!(
                "failed to load LaunchAgent {}:\nbootstrap: {}\nload -w: {}",
                plist_path.display(),
                String::from_utf8_lossy(&bootstrap_out.stderr).trim(),
                String::from_utf8_lossy(&load_out.stderr).trim()
            );
        }
    }

    Ok(plist_path)
}

pub fn uninstall_launch_agent() -> Result<(PathBuf, bool)> {
    let user_home_raw = env::var("HOME").context("HOME environment variable is not set")?;
    let user_home = PathBuf::from(user_home_raw);
    let plist_path = launch_agent_plist_path(&user_home);
    let plist_arg = plist_path.to_string_lossy().into_owned();

    let uid = unsafe { libc::geteuid() };
    let gui_domain = format!("gui/{}", uid);
    let service_target = format!("{}/{}", gui_domain, LAUNCHD_LABEL);

    let bootout_a = Command::new("launchctl")
        .args(["bootout", &gui_domain, &plist_arg])
        .output();
    let bootout_b = Command::new("launchctl")
        .args(["bootout", &service_target])
        .output();

    let bootout_succeeded = bootout_a.map(|o| o.status.success()).unwrap_or(false)
        || bootout_b.map(|o| o.status.success()).unwrap_or(false);
    if !bootout_succeeded && plist_path.exists() {
        let _ = Command::new("launchctl")
            .args(["unload", "-w", &plist_arg])
            .output();
    }

    let existed = plist_path.exists();
    if existed {
        fs::remove_file(&plist_path)
            .with_context(|| format!("failed to remove {}", plist_path.display()))?;
    }
    Ok((plist_path, existed))
}

pub fn query_launch_agent_status() -> Result<LaunchAgentStatus> {
    let paths = Wk3sPaths::resolve()?;
    query_launch_agent_status_for_paths(&paths)
}

pub fn query_launch_agent_status_for_paths(paths: &Wk3sPaths) -> Result<LaunchAgentStatus> {
    let user_home = paths.resolve_user_home()?;
    let plist_path = launch_agent_plist_path(&user_home);
    let installed = plist_path.is_file();

    let (loaded, detail) = if paths.user_home_override.is_some() || !cfg!(target_os = "macos") {
        (installed, None)
    } else {
        let uid = unsafe { libc::geteuid() };
        let service_target = format!("gui/{}/{}", uid, LAUNCHD_LABEL);
        let print_out = Command::new("launchctl")
            .args(["print", &service_target])
            .output();

        match print_out {
            Ok(out) if out.status.success() => {
                let text = String::from_utf8_lossy(&out.stdout);
                let mut summary_parts = Vec::new();
                for line in text.lines() {
                    let trimmed = line.trim();
                    if trimmed.starts_with("state =") || trimmed.starts_with("pid =") {
                        summary_parts.push(trimmed.to_string());
                    }
                }
                let summary = if summary_parts.is_empty() {
                    Some(service_target)
                } else {
                    Some(format!("{} ({})", service_target, summary_parts.join(", ")))
                };
                (true, summary)
            }
            _ => (false, None),
        }
    };

    Ok(LaunchAgentStatus {
        label: LAUNCHD_LABEL.to_string(),
        plist_path,
        installed,
        loaded,
        launchctl_detail: detail,
    })
}

/// Toggles macOS `LaunchAgent` login auto-start safely from inside a live running `wk3s daemon`
/// without calling `launchctl bootout` or `launchctl bootstrap` on the live job (so the active
/// daemon process is never killed or duplicated mid-request and the HTTP response returns cleanly).
pub fn set_launch_agent_enabled_from_daemon(
    paths: &Wk3sPaths,
    gateway_port: u16,
    enabled: bool,
) -> Result<LaunchAgentStatus> {
    paths.ensure_dirs()?;
    let user_home = paths.resolve_user_home()?;
    let plist_path = launch_agent_plist_path(&user_home);
    let real_macos = paths.user_home_override.is_none() && cfg!(target_os = "macos");

    let uid = unsafe { libc::geteuid() };
    let service_target = format!("gui/{}/{}", uid, LAUNCHD_LABEL);

    if enabled {
        let exe = env::current_exe().context("failed to resolve current wk3s executable path")?;
        let exe = fs::canonicalize(&exe).unwrap_or(exe);
        let services_dir_env = env::var("WK3S_SERVICES_DIR")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                paths
                    .load_user_config()
                    .services_dir
                    .filter(|s| !s.trim().is_empty())
            });
        let current_path_env = env::var("PATH").ok();

        let agents_dir = launch_agents_dir(&user_home);
        fs::create_dir_all(&agents_dir)
            .with_context(|| format!("failed to create {}", agents_dir.display()))?;

        let plist_xml = render_launchd_plist(
            &exe,
            &user_home,
            paths,
            gateway_port,
            services_dir_env.as_deref(),
            current_path_env.as_deref(),
        );
        let tmp_plist = plist_path.with_extension("plist.tmp");
        fs::write(&tmp_plist, plist_xml)
            .with_context(|| format!("failed to write {}", tmp_plist.display()))?;
        fs::rename(&tmp_plist, &plist_path)
            .with_context(|| format!("failed to rename {}", plist_path.display()))?;

        if real_macos {
            let _ = Command::new("launchctl")
                .args(["enable", &service_target])
                .output();
        }
    } else {
        if plist_path.exists() {
            fs::remove_file(&plist_path)
                .with_context(|| format!("failed to remove {}", plist_path.display()))?;
        }
        if real_macos {
            // Only mark disabled in launchd's override DB for future logins; never bootout/unload
            // the currently running daemon process so the active cluster stays up cleanly.
            let _ = Command::new("launchctl")
                .args(["disable", &service_target])
                .output();
        }
    }

    query_launch_agent_status_for_paths(paths)
}

fn xml_escape(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            c => out.push(c),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generates_valid_launchd_plist_with_fake_paths_and_env_forwarding() {
        let exe = Path::new("/opt/bin/wk3s");
        let home = Path::new("/tmp/test-home");
        let wk3s_paths = Wk3sPaths::from_home(home.join(".wk3s"));

        let plist = render_launchd_plist(
            exe,
            home,
            &wk3s_paths,
            8080,
            Some("/tmp/test-home/custom-services"),
            Some("/custom/sdk/bin:/usr/bin"),
        );

        assert!(plist.starts_with("<?xml version=\"1.0\" encoding=\"UTF-8\"?>"));
        assert!(plist.contains("<key>Label</key>\n  <string>org.calcit-lang.wk3s</string>"));
        assert!(plist.contains("<string>/opt/bin/wk3s</string>"));
        assert!(plist.contains("<string>daemon</string>"));
        assert!(plist.contains("<string>--gateway-port</string>\n    <string>8080</string>"));
        assert!(plist.contains("<key>RunAtLoad</key>\n  <true/>"));
        assert!(plist.contains("<key>KeepAlive</key>\n  <true/>"));
        assert!(plist.contains(
            "<key>StandardOutPath</key>\n  <string>/tmp/test-home/.wk3s/daemon.log</string>"
        ));
        assert!(plist.contains(
            "<key>WK3S_SERVICES_DIR</key>\n    <string>/tmp/test-home/custom-services</string>"
        ));
        assert!(plist.contains("/tmp/test-home/.local/bin:/tmp/test-home/.cargo/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin"));
        assert!(plist.contains(":/custom/sdk/bin"));
        // Default ~/.wk3s should not emit redundant WK3S_HOME override
        assert!(!plist.contains("<key>WK3S_HOME</key>"));
    }

    #[test]
    fn omits_optional_services_dir_when_not_set_and_escapes_xml() {
        let exe = Path::new("/opt/bin/wk3s");
        let home = Path::new("/tmp/test-home");
        let wk3s_paths = Wk3sPaths::from_home("/tmp/custom-wk3s&state");

        let plist = render_launchd_plist(exe, home, &wk3s_paths, 9080, None, None);

        assert!(!plist.contains("WK3S_SERVICES_DIR"));
        assert!(plist.contains("<string>9080</string>"));
        assert!(
            plist.contains("<key>WK3S_HOME</key>\n    <string>/tmp/custom-wk3s&amp;state</string>")
        );
        assert_eq!(
            launch_agent_plist_path(home),
            PathBuf::from("/tmp/test-home/Library/LaunchAgents/org.calcit-lang.wk3s.plist")
        );
    }
}
