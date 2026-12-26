use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};

use crate::model::{
    list_manifest_yaml_files, load_manifest_file, ns_key, parse_manifest_str, split_ns_key,
    ClusterState, ConfigMapResource, CronJobResource, CronJobSpec, DeploymentResource,
    DeploymentSpec, IngressBackend, IngressHttpPath, IngressHttpRuleValue, IngressResource,
    IngressRule, IngressServiceBackend, IngressServicePort, IngressSpec, ManifestResource,
    ObjectMeta, SecretResource, ServiceResource, ServiceSpec, StatefulSetResource, StatefulSetSpec,
    ANNOTATION_ORIGIN_MANIFEST, ANNOTATION_PROJECT_DIR, DEFAULT_NAMESPACE,
};
use crate::paths::{canonicalize_or_normalize, resolve_manifest_path};

// ============================================================================
// Sync / Drift / Discovery Report Models
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MappedManifestSummary {
    pub filename: String,
    pub path: String,
    pub namespaces: Vec<String>,
    pub in_sync: bool,
    pub origin_manifest: Option<String>,
    pub project_dir: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UnmappedNamespaceInfo {
    pub namespace: String,
    pub applied_from_path: Option<String>,
    pub resource_count: usize,
    pub workloads: Vec<String>,
    pub hosts: Vec<String>,
    pub suggested_filename: String,
    pub export_command: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManifestDriftInfo {
    pub namespace: String,
    pub filename: String,
    pub path: String,
    pub drift_kind: String, // "modified" | "not_applied"
    pub diff_items: Vec<String>,
    pub file_yaml: String,
    pub live_yaml: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpstreamUpdateInfo {
    pub namespace: String,
    pub filename: String,
    pub manifest_path: String,
    pub origin_manifest: String,
    pub project_dir: Option<String>,
    pub origin_exists: bool,
    pub diff_items: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiscoveredProjectInfo {
    pub name: String,
    pub project_dir: String,
    pub detected_kind: String,
    pub origin_manifest: String,
    pub imported: bool,
    pub mapped_manifest: Option<String>,
    pub suggested_namespace: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncStatusReport {
    pub services_dir: String,
    pub manifests_dir: String,
    pub in_sync: bool,
    pub mapped_manifests: Vec<MappedManifestSummary>,
    pub unmapped_namespaces: Vec<UnmappedNamespaceInfo>,
    pub drifted_manifests: Vec<ManifestDriftInfo>,
    pub upstream_updates: Vec<UpstreamUpdateInfo>,
    pub discovered_projects: Vec<DiscoveredProjectInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExportedManifestResult {
    pub namespace: String,
    pub filename: String,
    pub path: String,
    pub yaml: String,
}

// ============================================================================
// Clean Multi-Document YAML Serialization (Kubernetes Field Order)
// ============================================================================

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct NamespaceDoc<'a> {
    api_version: &'a str,
    kind: &'static str,
    metadata: &'a ObjectMeta,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ConfigMapDoc<'a> {
    api_version: &'a str,
    kind: &'static str,
    metadata: &'a ObjectMeta,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    data: BTreeMap<String, String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SecretDoc<'a> {
    api_version: &'a str,
    kind: &'static str,
    metadata: &'a ObjectMeta,
    #[serde(rename = "type")]
    secret_type: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    env_file: Option<&'a str>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    string_data: BTreeMap<String, String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct StatefulSetDoc<'a> {
    api_version: &'a str,
    kind: &'static str,
    metadata: &'a ObjectMeta,
    spec: &'a StatefulSetSpec,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct DeploymentDoc<'a> {
    api_version: &'a str,
    kind: &'static str,
    metadata: &'a ObjectMeta,
    spec: &'a DeploymentSpec,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ServiceDoc<'a> {
    api_version: &'a str,
    kind: &'static str,
    metadata: &'a ObjectMeta,
    spec: &'a ServiceSpec,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct IngressDoc<'a> {
    api_version: &'a str,
    kind: &'static str,
    metadata: &'a ObjectMeta,
    spec: &'a IngressSpec,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct CronJobDoc<'a> {
    api_version: &'a str,
    kind: &'static str,
    metadata: &'a ObjectMeta,
    spec: &'a CronJobSpec,
}

fn serialize_yaml_doc<T: Serialize>(doc: &T) -> Result<String> {
    let mut s = serde_yaml::to_string(doc)?;
    if let Some(stripped) = s.strip_prefix("---\n") {
        s = stripped.to_string();
    }
    Ok(s.trim_end().to_string())
}

pub fn render_resources_to_yaml(resources: &[ManifestResource]) -> Result<String> {
    let mut docs = Vec::new();
    for res in resources {
        let yaml = match res {
            ManifestResource::Namespace(ns) => serialize_yaml_doc(&NamespaceDoc {
                api_version: &ns.api_version,
                kind: "Namespace",
                metadata: &ns.metadata,
            })?,
            ManifestResource::ConfigMap(cm) => serialize_yaml_doc(&ConfigMapDoc {
                api_version: &cm.api_version,
                kind: "ConfigMap",
                metadata: &cm.metadata,
                data: cm.merged_data(),
            })?,
            ManifestResource::Secret(sec) => serialize_yaml_doc(&SecretDoc {
                api_version: &sec.api_version,
                kind: "Secret",
                metadata: &sec.metadata,
                secret_type: sec.secret_type.as_deref().unwrap_or("Opaque"),
                env_file: sec.env_file.as_deref(),
                string_data: sec.inline_data(),
            })?,
            ManifestResource::StatefulSet(sts) => {
                let mut spec = sts.spec.clone();
                spec.replicas = Some(sts.spec.effective_replicas());
                serialize_yaml_doc(&StatefulSetDoc {
                    api_version: &sts.api_version,
                    kind: "StatefulSet",
                    metadata: &sts.metadata,
                    spec: &spec,
                })?
            }
            ManifestResource::Deployment(dep) => {
                let mut spec = dep.spec.clone();
                spec.replicas = Some(dep.spec.effective_replicas());
                serialize_yaml_doc(&DeploymentDoc {
                    api_version: &dep.api_version,
                    kind: "Deployment",
                    metadata: &dep.metadata,
                    spec: &spec,
                })?
            }
            ManifestResource::Service(svc) => serialize_yaml_doc(&ServiceDoc {
                api_version: &svc.api_version,
                kind: "Service",
                metadata: &svc.metadata,
                spec: &svc.spec,
            })?,
            ManifestResource::Ingress(ing) => serialize_yaml_doc(&IngressDoc {
                api_version: &ing.api_version,
                kind: "Ingress",
                metadata: &ing.metadata,
                spec: &ing.spec,
            })?,
            ManifestResource::CronJob(cj) => serialize_yaml_doc(&CronJobDoc {
                api_version: &cj.api_version,
                kind: "CronJob",
                metadata: &cj.metadata,
                spec: &cj.spec,
            })?,
        };
        docs.push(yaml);
    }
    let mut joined = docs.join("\n---\n");
    joined.push('\n');
    Ok(joined)
}

pub fn collect_live_namespace_resources(
    state: &ClusterState,
    namespace: &str,
) -> Vec<ManifestResource> {
    let mut out = Vec::new();

    if namespace != DEFAULT_NAMESPACE
        || state
            .namespaces
            .get(namespace)
            .map(|n| !n.annotations.is_empty() || !n.labels.is_empty())
            .unwrap_or(false)
    {
        let ns_state = state.namespaces.get(namespace);
        let meta = ObjectMeta {
            name: namespace.to_string(),
            namespace: None,
            labels: ns_state.map(|n| n.labels.clone()).unwrap_or_default(),
            annotations: ns_state.map(|n| n.annotations.clone()).unwrap_or_default(),
        };
        out.push(ManifestResource::Namespace(
            crate::model::NamespaceResource {
                api_version: "v1".to_string(),
                metadata: meta,
            },
        ));
    }

    for (k, cm) in &state.config_maps {
        if split_ns_key(k).0 == namespace {
            out.push(ManifestResource::ConfigMap(cm.clone()));
        }
    }

    for (k, sec) in &state.secrets {
        if split_ns_key(k).0 == namespace {
            out.push(ManifestResource::Secret(sec.clone()));
        }
    }

    // Group StatefulSet followed immediately by any Service targeting it
    let mut emitted_services = BTreeSet::new();
    for (k, sts) in &state.stateful_sets {
        let (ns, sts_name) = split_ns_key(k);
        if ns == namespace {
            let mut r = sts.resource.clone();
            r.spec.replicas = Some(r.spec.effective_replicas());
            out.push(ManifestResource::StatefulSet(r));
            for (sk, svc) in &state.services {
                if split_ns_key(sk).0 == namespace
                    && svc.target_kind == "StatefulSet"
                    && svc.target_workload == sts_name
                {
                    out.push(ManifestResource::Service(svc.resource.clone()));
                    emitted_services.insert(sk.clone());
                }
            }
        }
    }

    // Group Deployment followed immediately by any Service targeting it
    for (k, dep) in &state.deployments {
        let (ns, dep_name) = split_ns_key(k);
        if ns == namespace {
            let mut r = dep.resource.clone();
            r.spec.replicas = Some(r.spec.effective_replicas());
            out.push(ManifestResource::Deployment(r));
            for (sk, svc) in &state.services {
                if split_ns_key(sk).0 == namespace
                    && !emitted_services.contains(sk)
                    && svc.target_kind == "Deployment"
                    && svc.target_workload == dep_name
                {
                    out.push(ManifestResource::Service(svc.resource.clone()));
                    emitted_services.insert(sk.clone());
                }
            }
        }
    }

    // Any remaining Services in namespace
    for (sk, svc) in &state.services {
        if split_ns_key(sk).0 == namespace && !emitted_services.contains(sk) {
            out.push(ManifestResource::Service(svc.resource.clone()));
        }
    }

    for (k, ing) in &state.ingresses {
        if split_ns_key(k).0 == namespace {
            out.push(ManifestResource::Ingress(ing.resource.clone()));
        }
    }

    for (k, cj) in &state.cron_jobs {
        if split_ns_key(k).0 == namespace {
            out.push(ManifestResource::CronJob(cj.resource.clone()));
        }
    }

    out
}

pub fn render_namespace_manifest_yaml(state: &ClusterState, namespace: &str) -> Result<String> {
    let resources = collect_live_namespace_resources(state, namespace);
    if resources.is_empty() {
        bail!("namespace '{}' contains no resources to export", namespace);
    }
    render_resources_to_yaml(&resources)
}

// ============================================================================
// Workspace File Mapping & Writeback
// ============================================================================

pub fn manifests_dir_for(services_dir: &Path) -> PathBuf {
    services_dir.join("manifests")
}

pub fn is_path_inside_manifests_dir(path_str: &str, services_dir: &Path) -> bool {
    let manifests_dir = canonicalize_or_normalize(&manifests_dir_for(services_dir));
    let candidate = canonicalize_or_normalize(Path::new(path_str));
    candidate.starts_with(&manifests_dir)
}

/// Scans `<services_dir>/manifests/*.yaml` and maps `namespace -> canonical_yaml_path`.
pub fn scan_namespace_manifest_files(services_dir: &Path) -> BTreeMap<String, PathBuf> {
    let manifests_dir = manifests_dir_for(services_dir);
    let Ok(files) = list_manifest_yaml_files(&manifests_dir) else {
        return BTreeMap::new();
    };
    let mut map = BTreeMap::new();
    for file in files {
        let canon = canonicalize_or_normalize(&file);
        if let Ok(resources) = load_manifest_file(&canon) {
            for ns in extract_namespaces_from_resources(&resources) {
                map.entry(ns).or_insert_with(|| canon.clone());
            }
        }
    }
    map
}

pub fn extract_namespaces_from_resources(resources: &[ManifestResource]) -> Vec<String> {
    let mut set = BTreeSet::new();
    for res in resources {
        set.insert(res.namespace().to_string());
    }
    set.into_iter().collect()
}

pub fn export_namespace_to_services_dir(
    state: &mut ClusterState,
    services_dir: &Path,
    namespace: &str,
) -> Result<ExportedManifestResult> {
    if !state.namespace_has_resources(namespace) {
        bail!(
            "namespace '{}' has no active resources to export",
            namespace
        );
    }

    let manifests_dir = manifests_dir_for(services_dir);
    fs::create_dir_all(&manifests_dir)
        .with_context(|| format!("failed to create {}", manifests_dir.display()))?;

    let existing_map = scan_namespace_manifest_files(services_dir);
    let target_path = if let Some(existing) = existing_map.get(namespace) {
        existing.clone()
    } else if let Some(applied) = state
        .namespaces
        .get(namespace)
        .and_then(|n| n.applied_from_path.as_deref())
        .filter(|p| is_path_inside_manifests_dir(p, services_dir))
    {
        PathBuf::from(applied)
    } else {
        manifests_dir.join(format!("{}.yaml", sanitize_filename_slug(namespace)))
    };

    // If this namespace was originally applied from an external repo manifest outside
    // `<services_dir>/manifests/`, record `wk3s.calcit.org/origin-manifest` automatically!
    let external_origin = find_external_origin_for_namespace(state, namespace, services_dir);
    state.ensure_namespace(namespace);
    if let Some(origin_path) = external_origin {
        if let Some(ns_entry) = state.namespaces.get_mut(namespace) {
            ns_entry
                .annotations
                .entry(ANNOTATION_ORIGIN_MANIFEST.to_string())
                .or_insert_with(|| origin_path.clone());
            if !ns_entry.annotations.contains_key(ANNOTATION_PROJECT_DIR) {
                if let Some(proj_dir) = infer_project_dir_from_manifest(Path::new(&origin_path)) {
                    ns_entry
                        .annotations
                        .insert(ANNOTATION_PROJECT_DIR.to_string(), proj_dir);
                }
            }
        }
    }

    let yaml = render_namespace_manifest_yaml(state, namespace)?;
    let tmp = target_path.with_extension("yaml.tmp");
    fs::write(&tmp, &yaml).with_context(|| format!("failed to write {}", tmp.display()))?;
    fs::rename(&tmp, &target_path)
        .with_context(|| format!("failed to rename {}", target_path.display()))?;

    let canon_target = canonicalize_or_normalize(&target_path)
        .to_string_lossy()
        .into_owned();
    update_namespace_provenance(state, namespace, &canon_target);

    let filename = target_path
        .file_name()
        .unwrap_or_default()
        .to_string_lossy()
        .into_owned();

    Ok(ExportedManifestResult {
        namespace: namespace.to_string(),
        filename,
        path: canon_target,
        yaml,
    })
}

pub fn export_all_to_services_dir(
    state: &mut ClusterState,
    services_dir: &Path,
) -> Result<Vec<ExportedManifestResult>> {
    let namespaces = state.active_namespaces();
    let mut results = Vec::new();
    for ns in namespaces {
        if state.namespace_has_resources(&ns) {
            results.push(export_namespace_to_services_dir(state, services_dir, &ns)?);
        }
    }
    Ok(results)
}

fn find_external_origin_for_namespace(
    state: &ClusterState,
    namespace: &str,
    services_dir: &Path,
) -> Option<String> {
    let mut candidates = Vec::new();
    if let Some(ns) = state.namespaces.get(namespace) {
        if let Some(p) = &ns.applied_from_path {
            candidates.push(p.clone());
        }
    }
    for (k, d) in &state.deployments {
        if split_ns_key(k).0 == namespace {
            if let Some(p) = &d.applied_from_path {
                candidates.push(p.clone());
            }
        }
    }
    for (k, s) in &state.stateful_sets {
        if split_ns_key(k).0 == namespace {
            if let Some(p) = &s.applied_from_path {
                candidates.push(p.clone());
            }
        }
    }
    candidates
        .into_iter()
        .find(|p| !is_path_inside_manifests_dir(p, services_dir) && Path::new(p).exists())
}

fn infer_project_dir_from_manifest(manifest_path: &Path) -> Option<String> {
    let parent = manifest_path.parent()?;
    let parent_name = parent.file_name()?.to_str()?;
    let proj = if parent_name.eq_ignore_ascii_case("k8s")
        || parent_name.eq_ignore_ascii_case("deploy")
        || parent_name.eq_ignore_ascii_case("manifests")
        || parent_name.eq_ignore_ascii_case("examples")
    {
        parent.parent().unwrap_or(parent)
    } else {
        parent
    };
    Some(
        canonicalize_or_normalize(proj)
            .to_string_lossy()
            .into_owned(),
    )
}

pub fn update_namespace_provenance(state: &mut ClusterState, namespace: &str, path: &str) {
    if let Some(ns) = state.namespaces.get_mut(namespace) {
        ns.applied_from_path = Some(path.to_string());
    }
    for (k, v) in &mut state.stateful_sets {
        if split_ns_key(k).0 == namespace {
            v.applied_from_path = Some(path.to_string());
        }
    }
    for (k, v) in &mut state.deployments {
        if split_ns_key(k).0 == namespace {
            v.applied_from_path = Some(path.to_string());
        }
    }
    for (k, v) in &mut state.services {
        if split_ns_key(k).0 == namespace {
            v.applied_from_path = Some(path.to_string());
        }
    }
    for (k, v) in &mut state.ingresses {
        if split_ns_key(k).0 == namespace {
            v.applied_from_path = Some(path.to_string());
        }
    }
    for (k, v) in &mut state.cron_jobs {
        if split_ns_key(k).0 == namespace {
            v.applied_from_path = Some(path.to_string());
        }
    }
    let cm_keys: Vec<String> = state
        .config_maps
        .keys()
        .filter(|k| split_ns_key(k).0 == namespace)
        .cloned()
        .collect();
    for k in cm_keys {
        state.config_map_sources.insert(k, path.to_string());
    }
    let sec_keys: Vec<String> = state
        .secrets
        .keys()
        .filter(|k| split_ns_key(k).0 == namespace)
        .cloned()
        .collect();
    for k in sec_keys {
        state.secret_sources.insert(k, path.to_string());
    }
}

fn sanitize_filename_slug(raw: &str) -> String {
    raw.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '-'
            }
        })
        .collect()
}

// ============================================================================
// Three-Way Sync & Drift Computation + Local WASI Project Discovery
// ============================================================================

pub fn compute_sync_status(
    state: &ClusterState,
    services_dir: &Path,
    scan_dirs: &[PathBuf],
    exclude_patterns: &[String],
) -> SyncStatusReport {
    let services_dir_canon = canonicalize_or_normalize(services_dir);
    let manifests_dir = manifests_dir_for(&services_dir_canon);
    let files = list_manifest_yaml_files(&manifests_dir).unwrap_or_default();

    let mut mapped_namespaces = BTreeSet::new();
    let mut mapped_manifests = Vec::new();
    let mut drifted_manifests = Vec::new();
    let mut upstream_updates = Vec::new();

    // Track all known project dirs, origin manifests, and wasm paths across mapped manifests
    let mut known_origins = BTreeMap::<String, String>::new();
    let mut known_project_dirs = BTreeMap::<String, String>::new();
    let mut known_wasm_paths = BTreeMap::<String, String>::new();

    for file in &files {
        let canon_file = canonicalize_or_normalize(file);
        let filename = canon_file
            .file_name()
            .unwrap_or_default()
            .to_string_lossy()
            .into_owned();
        let file_yaml = fs::read_to_string(&canon_file).unwrap_or_default();
        let Ok(file_resources) = load_manifest_file(&canon_file) else {
            continue;
        };

        let namespaces = extract_namespaces_from_resources(&file_resources);
        let (origin_manifest, project_dir) = extract_origin_annotations(&file_resources);

        if let Some(orig) = &origin_manifest {
            let norm = canonicalize_or_normalize(Path::new(orig))
                .to_string_lossy()
                .into_owned();
            known_origins.insert(norm, filename.clone());
        }
        if let Some(pdir) = &project_dir {
            let norm = canonicalize_or_normalize(Path::new(pdir))
                .to_string_lossy()
                .into_owned();
            known_project_dirs.insert(norm, filename.clone());
        }
        for res in &file_resources {
            if let ManifestResource::Deployment(dep) = res {
                let norm_wasm = canonicalize_or_normalize(Path::new(&dep.spec.wasm))
                    .to_string_lossy()
                    .into_owned();
                known_wasm_paths.insert(norm_wasm, filename.clone());
                if let Some(wd) = &dep.spec.working_dir {
                    let norm_wd = canonicalize_or_normalize(Path::new(wd))
                        .to_string_lossy()
                        .into_owned();
                    known_project_dirs
                        .entry(norm_wd)
                        .or_insert_with(|| filename.clone());
                }
            }
        }

        let mut file_in_sync = true;
        for ns in &namespaces {
            mapped_namespaces.insert(ns.clone());
            let file_ns_res: Vec<ManifestResource> = file_resources
                .iter()
                .filter(|r| r.namespace() == ns)
                .cloned()
                .collect();
            let live_ns_res = collect_live_namespace_resources(state, ns);

            let (drift_kind, diff_items) = diff_live_vs_file(ns, &live_ns_res, &file_ns_res);
            if !diff_items.is_empty() {
                file_in_sync = false;
                let live_yaml = render_resources_to_yaml(&live_ns_res).unwrap_or_default();
                drifted_manifests.push(ManifestDriftInfo {
                    namespace: ns.clone(),
                    filename: filename.clone(),
                    path: canon_file.to_string_lossy().into_owned(),
                    drift_kind,
                    diff_items,
                    file_yaml: file_yaml.clone(),
                    live_yaml,
                });
            }
        }

        // Check #3a: Upstream Project Internal Config Evolution
        if let Some(orig_raw) = &origin_manifest {
            let orig_path = canonicalize_or_normalize(Path::new(orig_raw));
            let primary_ns = namespaces
                .first()
                .cloned()
                .unwrap_or_else(|| DEFAULT_NAMESPACE.to_string());
            if !orig_path.exists() {
                upstream_updates.push(UpstreamUpdateInfo {
                    namespace: primary_ns,
                    filename: filename.clone(),
                    manifest_path: canon_file.to_string_lossy().into_owned(),
                    origin_manifest: orig_raw.clone(),
                    project_dir: project_dir.clone(),
                    origin_exists: false,
                    diff_items: vec![format!("上游项目清单文件不存在或已移动: {}", orig_raw)],
                });
            } else if let Ok(upstream_resources) = load_manifest_file(&orig_path) {
                let upstream_diffs = diff_upstream_contract(&file_resources, &upstream_resources);
                if !upstream_diffs.is_empty() {
                    upstream_updates.push(UpstreamUpdateInfo {
                        namespace: primary_ns,
                        filename: filename.clone(),
                        manifest_path: canon_file.to_string_lossy().into_owned(),
                        origin_manifest: orig_path.to_string_lossy().into_owned(),
                        project_dir: project_dir.clone(),
                        origin_exists: true,
                        diff_items: upstream_diffs,
                    });
                }
            }
        }

        mapped_manifests.push(MappedManifestSummary {
            filename,
            path: canon_file.to_string_lossy().into_owned(),
            namespaces,
            in_sync: file_in_sync,
            origin_manifest,
            project_dir,
        });
    }

    // Check #1: External / Unmapped Active Namespaces in live cluster
    let mut unmapped_namespaces = Vec::new();
    for ns in state.active_namespaces() {
        if !state.namespace_has_resources(&ns) || mapped_namespaces.contains(&ns) {
            continue;
        }
        let applied_from_path = state
            .namespaces
            .get(&ns)
            .and_then(|n| n.applied_from_path.clone())
            .or_else(|| find_any_resource_source_in_ns(state, &ns));

        let mut workloads = Vec::new();
        for (k, sts) in &state.stateful_sets {
            if split_ns_key(k).0 == ns {
                workloads.push(format!("StatefulSet/{}", sts.resource.metadata.name));
            }
        }
        for (k, dep) in &state.deployments {
            if split_ns_key(k).0 == ns {
                workloads.push(format!("Deployment/{}", dep.resource.metadata.name));
            }
        }
        let mut hosts = Vec::new();
        for (k, ing) in &state.ingresses {
            if split_ns_key(k).0 == ns {
                for r in &ing.resource.spec.rules {
                    hosts.push(r.host.clone());
                }
            }
        }
        let res_count = collect_live_namespace_resources(state, &ns).len();
        unmapped_namespaces.push(UnmappedNamespaceInfo {
            namespace: ns.clone(),
            applied_from_path,
            resource_count: res_count,
            workloads,
            hosts,
            suggested_filename: format!("{}.yaml", sanitize_filename_slug(&ns)),
            export_command: format!("wk3s sync export -n {}", ns),
        });
    }

    // Check #3b: Local WASI Project Discovery (1 level deep, honoring workspace exclude patterns)
    let discovered_projects = discover_local_projects(
        scan_dirs,
        exclude_patterns,
        &known_origins,
        &known_project_dirs,
        &known_wasm_paths,
    );

    let in_sync = unmapped_namespaces.is_empty()
        && drifted_manifests.is_empty()
        && upstream_updates.is_empty();

    SyncStatusReport {
        services_dir: services_dir_canon.to_string_lossy().into_owned(),
        manifests_dir: manifests_dir.to_string_lossy().into_owned(),
        in_sync,
        mapped_manifests,
        unmapped_namespaces,
        drifted_manifests,
        upstream_updates,
        discovered_projects,
    }
}

fn find_any_resource_source_in_ns(state: &ClusterState, ns: &str) -> Option<String> {
    for (k, d) in &state.deployments {
        if split_ns_key(k).0 == ns && d.applied_from_path.is_some() {
            return d.applied_from_path.clone();
        }
    }
    for (k, s) in &state.stateful_sets {
        if split_ns_key(k).0 == ns && s.applied_from_path.is_some() {
            return s.applied_from_path.clone();
        }
    }
    for (k, i) in &state.ingresses {
        if split_ns_key(k).0 == ns && i.applied_from_path.is_some() {
            return i.applied_from_path.clone();
        }
    }
    None
}

fn extract_origin_annotations(resources: &[ManifestResource]) -> (Option<String>, Option<String>) {
    let mut origin = None;
    let mut proj = None;
    for res in resources {
        let ann = match res {
            ManifestResource::Namespace(r) => &r.metadata.annotations,
            ManifestResource::Deployment(r) => &r.metadata.annotations,
            ManifestResource::StatefulSet(r) => &r.metadata.annotations,
            _ => continue,
        };
        if origin.is_none() {
            origin = ann.get(ANNOTATION_ORIGIN_MANIFEST).cloned();
        }
        if proj.is_none() {
            proj = ann.get(ANNOTATION_PROJECT_DIR).cloned();
        }
    }
    (origin, proj)
}

// ============================================================================
// Semantic Comparison: Live State vs Disk Manifest (Check #2)
// ============================================================================

fn index_resources(
    resources: &[ManifestResource],
) -> BTreeMap<(String, String), &ManifestResource> {
    let mut map = BTreeMap::new();
    for r in resources {
        if matches!(r, ManifestResource::Namespace(_)) {
            continue;
        }
        map.insert((r.kind_name().to_string(), r.name().to_string()), r);
    }
    map
}

fn diff_live_vs_file(
    namespace: &str,
    live_res: &[ManifestResource],
    file_res: &[ManifestResource],
) -> (String, Vec<String>) {
    let live_idx = index_resources(live_res);
    let file_idx = index_resources(file_res);

    if live_idx.is_empty() && !file_idx.is_empty() {
        return (
            "not_applied".to_string(),
            vec![format!(
                "命名空间 '{}' 在配置文件中声明了 {} 个资源，但尚未应用到当前运行集群",
                namespace,
                file_idx.len()
            )],
        );
    }

    let mut diffs = Vec::new();
    for (key, f_res) in &file_idx {
        let Some(l_res) = live_idx.get(key) else {
            diffs.push(format!(
                "{}/{}: 配置文件中存在，但当前运行态缺失",
                key.0, key.1
            ));
            continue;
        };
        diff_single_resource_live_vs_file(l_res, f_res, &mut diffs);
    }

    for key in live_idx.keys() {
        if !file_idx.contains_key(key) {
            diffs.push(format!(
                "{}/{}: 运行态新增资源，尚未写回配置文件",
                key.0, key.1
            ));
        }
    }

    ("modified".to_string(), diffs)
}

fn diff_single_resource_live_vs_file(
    live: &ManifestResource,
    file: &ManifestResource,
    diffs: &mut Vec<String>,
) {
    match (live, file) {
        (ManifestResource::Deployment(l), ManifestResource::Deployment(f)) => {
            let name = &l.metadata.name;
            if l.spec.effective_replicas() != f.spec.effective_replicas() {
                diffs.push(format!(
                    "Deployment/{}: replicas 运行态={} vs 文件={}",
                    name,
                    l.spec.effective_replicas(),
                    f.spec.effective_replicas()
                ));
            }
            if l.spec.runtime != f.spec.runtime {
                diffs.push(format!(
                    "Deployment/{}: runtime 运行态={} vs 文件={}",
                    name, l.spec.runtime, f.spec.runtime
                ));
            }
            if l.spec.wasm != f.spec.wasm {
                diffs.push(format!(
                    "Deployment/{}: wasm 运行态={} vs 文件={}",
                    name, l.spec.wasm, f.spec.wasm
                ));
            }
            if l.spec.build_command != f.spec.build_command {
                diffs.push(format!("Deployment/{}: buildCommand 已变更", name));
            }
            if l.spec.snapshot_path != f.spec.snapshot_path
                || l.spec.host_command != f.spec.host_command
            {
                diffs.push(format!(
                    "Deployment/{}: realtime snapshotPath/hostCommand 已变更",
                    name
                ));
            }
            if l.spec.env != f.spec.env || l.spec.env_from != f.spec.env_from {
                diffs.push(format!("Deployment/{}: 环境变量 env/envFrom 已变更", name));
            }
            if l.spec.upstreams != f.spec.upstreams {
                diffs.push(format!("Deployment/{}: upstreams 上游绑定已变更", name));
            }
            if l.spec.readiness_probe != f.spec.readiness_probe {
                diffs.push(format!("Deployment/{}: readinessProbe 已变更", name));
            }
        }
        (ManifestResource::StatefulSet(l), ManifestResource::StatefulSet(f)) => {
            let name = &l.metadata.name;
            if l.spec.effective_replicas() != f.spec.effective_replicas() {
                diffs.push(format!(
                    "StatefulSet/{}: replicas 运行态={} vs 文件={}",
                    name,
                    l.spec.effective_replicas(),
                    f.spec.effective_replicas()
                ));
            }
            if l.spec.runtime != f.spec.runtime {
                diffs.push(format!(
                    "StatefulSet/{}: runtime 运行态={} vs 文件={}",
                    name, l.spec.runtime, f.spec.runtime
                ));
            }
            if l.spec.unionid != f.spec.unionid {
                diffs.push(format!("StatefulSet/{}: unionid 存储配置已变更", name));
            }
            if l.spec.wasm != f.spec.wasm
                || l.spec.snapshot_path != f.spec.snapshot_path
                || l.spec.host_command != f.spec.host_command
                || l.spec.upstreams != f.spec.upstreams
            {
                diffs.push(format!(
                    "StatefulSet/{}: wasm/snapshotPath/hostCommand/upstreams 已变更",
                    name
                ));
            }
            if l.spec.env != f.spec.env || l.spec.env_from != f.spec.env_from {
                diffs.push(format!("StatefulSet/{}: 环境变量 env/envFrom 已变更", name));
            }
        }
        (ManifestResource::Service(l), ManifestResource::Service(f)) => {
            let name = &l.metadata.name;
            if l.spec.logical_port() != f.spec.logical_port()
                || l.spec.workload != f.spec.workload
                || l.spec.selector != f.spec.selector
            {
                diffs.push(format!("Service/{}: 端口或目标工作负载映射已变更", name));
            }
        }
        (ManifestResource::Ingress(l), ManifestResource::Ingress(f)) => {
            let name = &l.metadata.name;
            let l_hosts: Vec<&str> = l.spec.rules.iter().map(|r| r.host.as_str()).collect();
            let f_hosts: Vec<&str> = f.spec.rules.iter().map(|r| r.host.as_str()).collect();
            if l_hosts != f_hosts {
                diffs.push(format!(
                    "Ingress/{}: host 域名 运行态=[{}] vs 文件=[{}]",
                    name,
                    l_hosts.join(", "),
                    f_hosts.join(", ")
                ));
            } else if l.spec.rules != f.spec.rules {
                diffs.push(format!("Ingress/{}: HTTP 路由路径规则已变更", name));
            }
        }
        (ManifestResource::CronJob(l), ManifestResource::CronJob(f)) => {
            let name = &l.metadata.name;
            if l.spec.suspend != f.spec.suspend {
                diffs.push(format!(
                    "CronJob/{}: suspend 运行态={} vs 文件={}",
                    name, l.spec.suspend, f.spec.suspend
                ));
            }
            if l.spec.schedule != f.spec.schedule {
                diffs.push(format!(
                    "CronJob/{}: schedule 运行态='{}' vs 文件='{}'",
                    name, l.spec.schedule, f.spec.schedule
                ));
            }
            if l.spec.effective_trigger().ok() != f.spec.effective_trigger().ok() {
                diffs.push(format!("CronJob/{}: httpTrigger 触发器配置已变更", name));
            }
        }
        (ManifestResource::ConfigMap(l), ManifestResource::ConfigMap(f))
            if l.merged_data() != f.merged_data() =>
        {
            diffs.push(format!("ConfigMap/{}: 配置键值已变更", l.metadata.name));
        }
        (ManifestResource::Secret(l), ManifestResource::Secret(f))
            if l.env_file != f.env_file || l.inline_data() != f.inline_data() =>
        {
            diffs.push(format!(
                "Secret/{}: 密钥键值或 envFile 已变更",
                l.metadata.name
            ));
        }
        _ => {}
    }
}

// ============================================================================
// Semantic Comparison: Services Manifest vs Upstream Repo Origin (Check #3a)
// ============================================================================

fn normalize_same_ns_service_ref(service: &str, own_namespace: &str) -> String {
    if let Some((ns, svc)) = service.split_once('/') {
        if ns == own_namespace {
            return svc.to_string();
        }
    }
    service.to_string()
}

fn normalize_upstreams_for_ns(
    upstreams: &[crate::model::UpstreamSpec],
    own_namespace: &str,
) -> Vec<(String, String)> {
    upstreams
        .iter()
        .map(|u| {
            (
                u.name.clone(),
                normalize_same_ns_service_ref(&u.service, own_namespace),
            )
        })
        .collect()
}

fn diff_upstream_contract(
    local_res: &[ManifestResource],
    upstream_res: &[ManifestResource],
) -> Vec<String> {
    let local_non_ns: Vec<&ManifestResource> = local_res
        .iter()
        .filter(|r| !matches!(r, ManifestResource::Namespace(_)))
        .collect();
    let upstream_non_ns: Vec<&ManifestResource> = upstream_res
        .iter()
        .filter(|r| !matches!(r, ManifestResource::Namespace(_)))
        .collect();

    let mut local_idx = BTreeMap::new();
    for r in local_non_ns {
        local_idx.insert((r.kind_name().to_string(), r.name().to_string()), r);
    }
    let mut upstream_idx = BTreeMap::new();
    for r in upstream_non_ns {
        upstream_idx.insert((r.kind_name().to_string(), r.name().to_string()), r);
    }

    let mut diffs = Vec::new();

    for (key, up_r) in &upstream_idx {
        if matches!(*up_r, ManifestResource::Namespace(_)) {
            continue;
        }
        let Some(loc_r) = local_idx.get(key) else {
            diffs.push(format!("上游项目新增了资源 {}/{}", key.0, key.1));
            continue;
        };

        match (*loc_r, *up_r) {
            (ManifestResource::ConfigMap(loc), ManifestResource::ConfigMap(up)) => {
                let loc_keys: BTreeSet<String> = loc.merged_data().keys().cloned().collect();
                let up_keys: BTreeSet<String> = up.merged_data().keys().cloned().collect();
                for added in up_keys.difference(&loc_keys) {
                    diffs.push(format!(
                        "上游 ConfigMap/{} 新增配置项 '{}'",
                        loc.metadata.name, added
                    ));
                }
            }
            (ManifestResource::Secret(loc), ManifestResource::Secret(up)) => {
                let loc_keys: BTreeSet<String> = loc.merged_data().keys().cloned().collect();
                let up_keys: BTreeSet<String> = up.merged_data().keys().cloned().collect();
                for added in up_keys.difference(&loc_keys) {
                    diffs.push(format!(
                        "上游 Secret/{} 新增密钥项 '{}'",
                        loc.metadata.name, added
                    ));
                }
            }
            (ManifestResource::Deployment(loc), ManifestResource::Deployment(up)) => {
                let name = &loc.metadata.name;
                if loc.spec.wasm != up.spec.wasm {
                    diffs.push(format!(
                        "上游 Deployment/{} wasm 路径变更为 {}",
                        name, up.spec.wasm
                    ));
                }
                if loc.spec.build_command != up.spec.build_command {
                    diffs.push(format!(
                        "上游 Deployment/{} buildCommand 变更为 {:?}",
                        name, up.spec.build_command
                    ));
                }
                let loc_upstreams = normalize_upstreams_for_ns(
                    &loc.spec.upstreams,
                    loc.metadata.effective_namespace(),
                );
                let up_upstreams = normalize_upstreams_for_ns(
                    &up.spec.upstreams,
                    up.metadata.effective_namespace(),
                );
                if loc_upstreams != up_upstreams {
                    diffs.push(format!(
                        "上游 Deployment/{} upstreams 依赖服务列表已更新",
                        name
                    ));
                }
                if loc.spec.readiness_probe != up.spec.readiness_probe {
                    diffs.push(format!(
                        "上游 Deployment/{} readinessProbe 健康探针已更新",
                        name
                    ));
                }
                let loc_env_names: BTreeSet<&str> =
                    loc.spec.env.iter().map(|e| e.name.as_str()).collect();
                let up_env_names: BTreeSet<&str> =
                    up.spec.env.iter().map(|e| e.name.as_str()).collect();
                for added in up_env_names.difference(&loc_env_names) {
                    diffs.push(format!("上游 Deployment/{} 新增环境变量 '{}'", name, added));
                }
            }
            (ManifestResource::StatefulSet(loc), ManifestResource::StatefulSet(up)) => {
                let name = &loc.metadata.name;
                if let (Some(lu), Some(uu)) = (&loc.spec.unionid, &up.spec.unionid) {
                    // Intentionally allow local workspace dbPath override (e.g. ~/services/data/*.redb),
                    // while detecting upstream schema migration/query directory or auth token env changes!
                    if lu.migrations_dir != uu.migrations_dir || lu.queries_dir != uu.queries_dir {
                        diffs.push(format!(
                            "上游 StatefulSet/{} migrationsDir/queriesDir 路径已更新",
                            name
                        ));
                    }
                    if lu.auth_token_env != uu.auth_token_env {
                        diffs.push(format!("上游 StatefulSet/{} authTokenEnv 已更新", name));
                    }
                }
            }
            (ManifestResource::CronJob(loc), ManifestResource::CronJob(up)) => {
                let name = &loc.metadata.name;
                if let (Ok(lt), Ok(ut)) =
                    (loc.spec.effective_trigger(), up.spec.effective_trigger())
                {
                    let loc_svc = normalize_same_ns_service_ref(
                        &lt.service,
                        loc.metadata.effective_namespace(),
                    );
                    let up_svc = normalize_same_ns_service_ref(
                        &ut.service,
                        up.metadata.effective_namespace(),
                    );
                    if loc_svc != up_svc || lt.method != ut.method || lt.path != ut.path {
                        diffs.push(format!(
                            "上游 CronJob/{} 触发目标变更为 {} {} ({})",
                            name, ut.method, ut.path, ut.service
                        ));
                    }
                }
            }
            _ => {}
        }
    }

    diffs
}

// ============================================================================
// Local WASI Project Discovery & 1-Click Importer (Check #3b)
// ============================================================================

fn is_skipped_repo_name(dir_name: &str, exclude_patterns: &[String]) -> bool {
    let lower = dir_name.to_ascii_lowercase();
    if lower.starts_with('.') || matches!(lower.as_str(), "target" | "node_modules" | "wk3s") {
        return true;
    }
    exclude_patterns.iter().any(|pat| {
        let trimmed = pat.trim();
        !trimmed.is_empty() && lower.contains(&trimmed.to_ascii_lowercase())
    })
}

pub fn discover_local_projects(
    scan_dirs: &[PathBuf],
    exclude_patterns: &[String],
    known_origins: &BTreeMap<String, String>,
    known_project_dirs: &BTreeMap<String, String>,
    known_wasm_paths: &BTreeMap<String, String>,
) -> Vec<DiscoveredProjectInfo> {
    let mut out = Vec::new();
    let mut seen_dirs = BTreeSet::new();

    for parent_dir in scan_dirs {
        let parent_name = parent_dir
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("");
        if is_skipped_repo_name(parent_name, exclude_patterns) || !parent_dir.is_dir() {
            continue;
        }
        let Ok(entries) = fs::read_dir(parent_dir) else {
            continue;
        };
        let mut subdirs: Vec<PathBuf> = entries
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.is_dir())
            .collect();
        subdirs.sort();

        for repo_dir in subdirs {
            let Some(name) = repo_dir.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if is_skipped_repo_name(name, exclude_patterns) {
                continue;
            }
            let canon_repo = canonicalize_or_normalize(&repo_dir);
            let canon_repo_str = canon_repo.to_string_lossy().into_owned();
            if !seen_dirs.insert(canon_repo_str.clone()) {
                continue;
            }

            let k8s_local = canon_repo.join("k8s/local-cluster.yaml");
            let wk3s_yaml = canon_repo.join("wk3s.yaml");
            let spin_toml = canon_repo.join("spin.toml");

            let (detected_kind, origin_file) = if k8s_local.is_file() {
                ("k8s/local-cluster.yaml", k8s_local)
            } else if wk3s_yaml.is_file() {
                ("wk3s.yaml", wk3s_yaml)
            } else if spin_toml.is_file() {
                ("spin.toml", spin_toml)
            } else {
                continue;
            };

            let origin_str = origin_file.to_string_lossy().into_owned();
            let mapped = known_origins
                .get(&origin_str)
                .cloned()
                .or_else(|| known_project_dirs.get(&canon_repo_str).cloned())
                .or_else(|| {
                    known_wasm_paths
                        .iter()
                        .find(|(wasm_p, _)| wasm_p.starts_with(&canon_repo_str))
                        .map(|(_, mf)| mf.clone())
                });

            out.push(DiscoveredProjectInfo {
                name: name.to_string(),
                project_dir: canon_repo_str,
                detected_kind: detected_kind.to_string(),
                origin_manifest: origin_str,
                imported: mapped.is_some(),
                mapped_manifest: mapped,
                suggested_namespace: sanitize_filename_slug(&name.replace('.', "-")),
            });
        }
    }

    out
}

pub fn import_discovered_project(
    services_dir: &Path,
    project_dir: &Path,
    exclude_patterns: &[String],
) -> Result<ExportedManifestResult> {
    let canon_proj = canonicalize_or_normalize(project_dir);
    if !canon_proj.is_dir() {
        bail!(
            "project directory '{}' does not exist",
            canon_proj.display()
        );
    }
    let proj_name = canon_proj
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("wasi-app");
    if is_skipped_repo_name(proj_name, exclude_patterns) {
        bail!("importing '{}' is blocked by workspace policy", proj_name);
    }

    let k8s_local = canon_proj.join("k8s/local-cluster.yaml");
    let wk3s_yaml = canon_proj.join("wk3s.yaml");
    let spin_toml = canon_proj.join("spin.toml");

    let (origin_path, mut resources) = if k8s_local.is_file() {
        (k8s_local.clone(), load_manifest_file(&k8s_local)?)
    } else if wk3s_yaml.is_file() {
        (wk3s_yaml.clone(), load_manifest_file(&wk3s_yaml)?)
    } else if spin_toml.is_file() {
        (
            spin_toml.clone(),
            synthesize_resources_from_spin_toml(&canon_proj, &spin_toml)?,
        )
    } else {
        bail!(
            "no k8s/local-cluster.yaml, wk3s.yaml, or spin.toml found in '{}'",
            canon_proj.display()
        );
    };

    let namespaces = extract_namespaces_from_resources(&resources);
    let primary_ns = namespaces
        .first()
        .cloned()
        .unwrap_or_else(|| sanitize_filename_slug(&proj_name.replace('.', "-")));

    // Ensure Namespace resource exists at top with origin-manifest & project-dir annotations
    let mut has_ns_doc = false;
    for res in &mut resources {
        if let ManifestResource::Namespace(ns_res) = res {
            ns_res.metadata.annotations.insert(
                ANNOTATION_PROJECT_DIR.to_string(),
                canon_proj.to_string_lossy().into_owned(),
            );
            ns_res.metadata.annotations.insert(
                ANNOTATION_ORIGIN_MANIFEST.to_string(),
                origin_path.to_string_lossy().into_owned(),
            );
            has_ns_doc = true;
        }
    }
    if !has_ns_doc {
        let mut annotations = BTreeMap::new();
        annotations.insert(
            ANNOTATION_PROJECT_DIR.to_string(),
            canon_proj.to_string_lossy().into_owned(),
        );
        annotations.insert(
            ANNOTATION_ORIGIN_MANIFEST.to_string(),
            origin_path.to_string_lossy().into_owned(),
        );
        resources.insert(
            0,
            ManifestResource::Namespace(crate::model::NamespaceResource {
                api_version: "v1".to_string(),
                metadata: ObjectMeta {
                    name: primary_ns.clone(),
                    namespace: None,
                    labels: BTreeMap::new(),
                    annotations,
                },
            }),
        );
    }

    let manifests_dir = manifests_dir_for(services_dir);
    fs::create_dir_all(&manifests_dir)?;

    let existing_map = scan_namespace_manifest_files(services_dir);
    let target_path = existing_map.get(&primary_ns).cloned().unwrap_or_else(|| {
        manifests_dir.join(format!("{}.yaml", sanitize_filename_slug(&primary_ns)))
    });

    let yaml = render_resources_to_yaml(&resources)?;
    fs::write(&target_path, &yaml)?;

    let filename = target_path
        .file_name()
        .unwrap_or_default()
        .to_string_lossy()
        .into_owned();

    Ok(ExportedManifestResult {
        namespace: primary_ns,
        filename,
        path: canonicalize_or_normalize(&target_path)
            .to_string_lossy()
            .into_owned(),
        yaml,
    })
}

fn synthesize_resources_from_spin_toml(
    project_dir: &Path,
    spin_toml: &Path,
) -> Result<Vec<ManifestResource>> {
    let raw = fs::read_to_string(spin_toml)?;
    let mut source_wasm: Option<String> = None;
    let mut build_cmd: Option<String> = None;
    for line in raw.lines() {
        let trimmed = line.trim();
        if source_wasm.is_none() && trimmed.starts_with("source") {
            if let Some((_, val)) = trimmed.split_once('=') {
                let unquoted = val.trim().trim_matches('"').trim_matches('\'');
                if unquoted.ends_with(".wasm") {
                    source_wasm = Some(
                        resolve_manifest_path(project_dir, unquoted)?
                            .to_string_lossy()
                            .into_owned(),
                    );
                }
            }
        }
        if build_cmd.is_none() && trimmed.starts_with("command") {
            if let Some((_, val)) = trimmed.split_once('=') {
                let unquoted = val.trim().trim_matches('"').trim_matches('\'');
                if !unquoted.is_empty() {
                    build_cmd = Some(unquoted.to_string());
                }
            }
        }
    }

    let wasm_path = source_wasm.unwrap_or_else(|| {
        project_dir
            .join("build/app.wasm")
            .to_string_lossy()
            .into_owned()
    });
    let slug = sanitize_filename_slug(
        &project_dir
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("spin-app")
            .replace('.', "-"),
    );

    let mut annotations = BTreeMap::new();
    annotations.insert(
        ANNOTATION_PROJECT_DIR.to_string(),
        project_dir.to_string_lossy().into_owned(),
    );
    annotations.insert(
        ANNOTATION_ORIGIN_MANIFEST.to_string(),
        spin_toml.to_string_lossy().into_owned(),
    );

    let ns_res = ManifestResource::Namespace(crate::model::NamespaceResource {
        api_version: "v1".to_string(),
        metadata: ObjectMeta {
            name: slug.clone(),
            namespace: None,
            labels: BTreeMap::new(),
            annotations,
        },
    });

    let dep_res = ManifestResource::Deployment(DeploymentResource {
        api_version: "apps/v1".to_string(),
        metadata: ObjectMeta {
            name: slug.clone(),
            namespace: Some(slug.clone()),
            labels: BTreeMap::from([("app".to_string(), slug.clone())]),
            annotations: BTreeMap::new(),
        },
        spec: DeploymentSpec {
            runtime: "spin".to_string(),
            replicas: Some(0),
            wasm: wasm_path,
            snapshot_path: None,
            host_command: None,
            working_dir: Some(project_dir.to_string_lossy().into_owned()),
            build_command: build_cmd,
            env: Vec::new(),
            env_from: Vec::new(),
            upstreams: Vec::new(),
            allowed_outbound_hosts: Vec::new(),
            readiness_probe: None,
        },
    });

    let svc_res = ManifestResource::Service(ServiceResource {
        api_version: "v1".to_string(),
        metadata: ObjectMeta {
            name: slug.clone(),
            namespace: Some(slug.clone()),
            labels: BTreeMap::new(),
            annotations: BTreeMap::new(),
        },
        spec: ServiceSpec {
            workload: Some(slug.clone()),
            selector: BTreeMap::new(),
            port: Some(80),
            ports: Vec::new(),
        },
    });

    let ing_res = ManifestResource::Ingress(IngressResource {
        api_version: "networking.k8s.io/v1".to_string(),
        metadata: ObjectMeta {
            name: format!("{}-ingress", slug),
            namespace: Some(slug.clone()),
            labels: BTreeMap::new(),
            annotations: BTreeMap::new(),
        },
        spec: IngressSpec {
            ingress_class_name: Some("caddy".to_string()),
            rules: vec![IngressRule {
                host: format!("{}.wasi.localhost", slug),
                http: IngressHttpRuleValue {
                    paths: vec![IngressHttpPath {
                        path: "/".to_string(),
                        path_type: "Prefix".to_string(),
                        backend: Some(IngressBackend {
                            service: IngressServiceBackend {
                                name: slug,
                                port: Some(IngressServicePort {
                                    number: Some(80),
                                    name: None,
                                }),
                            },
                        }),
                        static_dir: None,
                    }],
                },
            }],
        },
    });

    Ok(vec![ns_res, dep_res, svc_res, ing_res])
}

// Unused import suppression check: ensure helpers stay cleanly used
#[allow(dead_code)]
fn _touch_helpers() {
    let _ = ns_key("a", "b");
    let _ = parse_manifest_str;
    let _: Option<ConfigMapResource> = None;
    let _: Option<SecretResource> = None;
    let _: Option<StatefulSetResource> = None;
    let _: Option<CronJobResource> = None;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{DeploymentState, IngressState, ServiceState};
    use crate::paths::now_rfc3339;

    #[test]
    fn round_trips_namespace_yaml_and_detects_drift_and_unmapped_namespaces() {
        let tmp = tempfile::tempdir().unwrap();
        let services_dir = tmp.path().join("services");
        fs::create_dir_all(services_dir.join("manifests")).unwrap();

        let yaml = r#"
apiVersion: v1
kind: Namespace
metadata:
  name: rest-api
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: demo-rest-api
  namespace: rest-api
spec:
  runtime: spin
  replicas: 0
  wasm: /tmp/demo-rest-api.wasm
---
apiVersion: v1
kind: Service
metadata:
  name: demo-rest-api
  namespace: rest-api
spec:
  workload: demo-rest-api
  port: 80
---
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: rest-api-ingress
  namespace: rest-api
spec:
  ingressClassName: caddy
  rules:
    - host: api.wasi.localhost
      http:
        paths:
          - path: /
            pathType: Prefix
            backend:
              service:
                name: demo-rest-api
                port:
                  number: 80
"#;
        let manifest_path = services_dir.join("manifests/40-demo-rest-api.yaml");
        fs::write(&manifest_path, yaml).unwrap();

        let parsed = load_manifest_file(&manifest_path).unwrap();
        let mut state = ClusterState::default();
        state.ensure_namespace("rest-api");
        for r in parsed {
            match r {
                ManifestResource::Deployment(dep) => {
                    state.deployments.insert(
                        ns_key("rest-api", &dep.metadata.name),
                        DeploymentState {
                            resource: dep,
                            port: 30010,
                            pid: None,
                            status: "Stopped".into(),
                            wasm_sha256: String::new(),
                            fingerprint: String::new(),
                            resolved_upstreams: String::new(),
                            restarts: 0,
                            consecutive_failures: 0,
                            next_retry_at_ms: None,
                            last_started_at_ms: None,
                            created_at: now_rfc3339(),
                            updated_at: now_rfc3339(),
                            applied_from_path: Some(manifest_path.to_string_lossy().into_owned()),
                        },
                    );
                }
                ManifestResource::Service(svc) => {
                    state.services.insert(
                        ns_key("rest-api", &svc.metadata.name),
                        ServiceState {
                            resource: svc,
                            target_kind: "Deployment".into(),
                            target_workload: "demo-rest-api".into(),
                            target_port: 30010,
                            created_at: now_rfc3339(),
                            applied_from_path: Some(manifest_path.to_string_lossy().into_owned()),
                        },
                    );
                }
                ManifestResource::Ingress(ing) => {
                    state.ingresses.insert(
                        ns_key("rest-api", &ing.metadata.name),
                        IngressState {
                            resource: ing,
                            created_at: now_rfc3339(),
                            updated_at: now_rfc3339(),
                            applied_from_path: Some(manifest_path.to_string_lossy().into_owned()),
                        },
                    );
                }
                _ => {}
            }
        }

        // 1. Initially 100% in sync
        let rep = compute_sync_status(&state, &services_dir, &[], &[]);
        assert!(
            rep.in_sync,
            "expected in_sync, got {:?}",
            rep.drifted_manifests
        );

        // 2. Toggle runtime replicas 0 -> 1 without writeback => detects drift!
        state
            .deployments
            .get_mut("rest-api/demo-rest-api")
            .unwrap()
            .resource
            .spec
            .replicas = Some(1);
        let rep2 = compute_sync_status(&state, &services_dir, &[], &[]);
        assert!(!rep2.in_sync);
        assert_eq!(rep2.drifted_manifests.len(), 1);
        assert!(rep2.drifted_manifests[0].diff_items[0].contains("replicas 运行态=1 vs 文件=0"));

        // 3. Writeback preserves 40-demo-rest-api.yaml filename and restores in_sync!
        let exported =
            export_namespace_to_services_dir(&mut state, &services_dir, "rest-api").unwrap();
        assert_eq!(exported.filename, "40-demo-rest-api.yaml");
        let rep3 = compute_sync_status(&state, &services_dir, &[], &[]);
        assert!(rep3.in_sync);
    }

    #[test]
    fn detects_unmapped_namespaces_upstream_updates_and_discovers_local_projects() {
        let tmp = tempfile::tempdir().unwrap();
        let services_dir = tmp.path().join("services");
        fs::create_dir_all(services_dir.join("manifests")).unwrap();

        let repos_root = tmp.path().join("repos");
        let proj_a = repos_root.join("alpha-wasi");
        let proj_b = repos_root.join("beta-spin");
        let skipped_archived = repos_root.join("archived-legacy-app");
        fs::create_dir_all(proj_a.join("k8s")).unwrap();
        fs::create_dir_all(&proj_b).unwrap();
        fs::create_dir_all(&skipped_archived).unwrap();

        let upstream_yaml = r#"
apiVersion: v1
kind: Namespace
metadata:
  name: alpha
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: alpha-cfg
  namespace: alpha
data:
  APP_ENV: dev
  NEW_UPSTREAM_KEY: enabled
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: alpha-web
  namespace: alpha
spec:
  runtime: spin
  wasm: ../build/alpha.wasm
---
apiVersion: v1
kind: Service
metadata:
  name: alpha-web
  namespace: alpha
spec:
  workload: alpha-web
  port: 80
"#;
        let origin_path = proj_a.join("k8s/local-cluster.yaml");
        fs::write(&origin_path, upstream_yaml).unwrap();
        fs::write(
            proj_b.join("spin.toml"),
            "spin_manifest_version = 2\n[component.app]\nsource = \"build/beta.wasm\"\n",
        )
        .unwrap();
        fs::write(
            skipped_archived.join("spin.toml"),
            "spin_manifest_version = 2\n[component.app]\nsource = \"legacy.wasm\"\n",
        )
        .unwrap();

        let excludes = vec!["archived".to_string()];

        // Import alpha first, then remove NEW_UPSTREAM_KEY locally to simulate upstream evolution
        let imported = import_discovered_project(&services_dir, &proj_a, &excludes).unwrap();
        let edited = imported.yaml.replace("  NEW_UPSTREAM_KEY: enabled\n", "");
        fs::write(&imported.path, edited).unwrap();

        // Create live state with an extra unmapped namespace 'ext-demo'
        let mut state = ClusterState::default();
        for r in load_manifest_file(Path::new(&imported.path)).unwrap() {
            match r {
                ManifestResource::Namespace(ns) => state.ensure_namespace(&ns.metadata.name),
                ManifestResource::ConfigMap(cm) => {
                    state
                        .config_maps
                        .insert(ns_key("alpha", &cm.metadata.name), cm);
                }
                ManifestResource::Deployment(dep) => {
                    state.deployments.insert(
                        ns_key("alpha", &dep.metadata.name),
                        DeploymentState {
                            resource: dep,
                            port: 30020,
                            pid: None,
                            status: "Running".into(),
                            wasm_sha256: String::new(),
                            fingerprint: String::new(),
                            resolved_upstreams: String::new(),
                            restarts: 0,
                            consecutive_failures: 0,
                            next_retry_at_ms: None,
                            last_started_at_ms: None,
                            created_at: now_rfc3339(),
                            updated_at: now_rfc3339(),
                            applied_from_path: Some(imported.path.clone()),
                        },
                    );
                }
                ManifestResource::Service(svc) => {
                    state.services.insert(
                        ns_key("alpha", &svc.metadata.name),
                        ServiceState {
                            resource: svc,
                            target_kind: "Deployment".into(),
                            target_workload: "alpha-web".into(),
                            target_port: 30020,
                            created_at: now_rfc3339(),
                            applied_from_path: Some(imported.path.clone()),
                        },
                    );
                }
                _ => {}
            }
        }

        // Add external unmapped namespace
        state.ensure_namespace("ext-demo");
        let ext_docs = parse_manifest_str(
            r#"
apiVersion: apps/v1
kind: Deployment
metadata:
  name: ext-app
  namespace: ext-demo
spec:
  runtime: spin
  wasm: /tmp/ext.wasm
"#,
            Path::new("/tmp"),
        )
        .unwrap();
        if let ManifestResource::Deployment(dep) = &ext_docs[0] {
            state.deployments.insert(
                ns_key("ext-demo", "ext-app"),
                DeploymentState {
                    resource: dep.clone(),
                    port: 30021,
                    pid: None,
                    status: "Running".into(),
                    wasm_sha256: String::new(),
                    fingerprint: String::new(),
                    resolved_upstreams: String::new(),
                    restarts: 0,
                    consecutive_failures: 0,
                    next_retry_at_ms: None,
                    last_started_at_ms: None,
                    created_at: now_rfc3339(),
                    updated_at: now_rfc3339(),
                    applied_from_path: Some("/tmp/external-app.yaml".into()),
                },
            );
        }

        let report = compute_sync_status(&state, &services_dir, &[repos_root], &excludes);
        assert_eq!(report.unmapped_namespaces.len(), 1);
        assert_eq!(report.unmapped_namespaces[0].namespace, "ext-demo");
        assert_eq!(
            report.unmapped_namespaces[0].export_command,
            "wk3s sync export -n ext-demo"
        );

        assert_eq!(report.upstream_updates.len(), 1);
        assert!(report.upstream_updates[0].diff_items[0].contains("NEW_UPSTREAM_KEY"));

        // Discovered projects should contain alpha-wasi (imported=true) and beta-spin (imported=false),
        // and MUST skip archived-legacy-app matching excludeScanPatterns!
        assert_eq!(report.discovered_projects.len(), 2);
        assert!(report
            .discovered_projects
            .iter()
            .any(|p| p.name == "alpha-wasi" && p.imported));
        assert!(report
            .discovered_projects
            .iter()
            .any(|p| p.name == "beta-spin" && !p.imported));
        assert!(!report
            .discovered_projects
            .iter()
            .any(|p| p.name.contains("archived")));
    }

    #[test]
    fn secret_env_file_round_trips_on_export_without_leaking_dotenv_values() {
        let tmp = tempfile::tempdir().unwrap();
        let env_path = tmp.path().join("private.env");
        fs::write(
            &env_path,
            "SUPER_SECRET_KEY=never-write-me-to-yaml\nDB_TOKEN=\"db-secret-999\"\n",
        )
        .unwrap();

        let yaml = r#"
apiVersion: v1
kind: Namespace
metadata:
  name: sec-test
---
apiVersion: v1
kind: Secret
metadata:
  name: app-sec
  namespace: sec-test
envFile: ./private.env
stringData:
  PUBLIC_PLACEHOLDER: keep-inline
"#;
        let parsed = parse_manifest_str(yaml, tmp.path()).unwrap();
        let exported_yaml = render_resources_to_yaml(&parsed).unwrap();

        assert!(exported_yaml.contains("envFile:"));
        assert!(exported_yaml.contains("private.env"));
        assert!(exported_yaml.contains("PUBLIC_PLACEHOLDER: keep-inline"));
        assert!(
            !exported_yaml.contains("never-write-me-to-yaml"),
            "envFile secret value must NOT leak into exported YAML:\n{}",
            exported_yaml
        );
        assert!(
            !exported_yaml.contains("db-secret-999"),
            "envFile secret value must NOT leak into exported YAML:\n{}",
            exported_yaml
        );

        // Re-parsing exported YAML must still resolve envFile secrets at runtime
        let reparsed = parse_manifest_str(&exported_yaml, tmp.path()).unwrap();
        let ManifestResource::Secret(sec) = &reparsed[1] else {
            panic!("expected Secret");
        };
        let merged = sec.try_merged_data().unwrap();
        assert_eq!(
            merged.get("SUPER_SECRET_KEY").map(String::as_str),
            Some("never-write-me-to-yaml")
        );
        assert_eq!(
            merged.get("DB_TOKEN").map(String::as_str),
            Some("db-secret-999")
        );
        assert_eq!(
            merged.get("PUBLIC_PLACEHOLDER").map(String::as_str),
            Some("keep-inline")
        );
    }

    #[test]
    fn upstream_contract_diff_ignores_local_namespace_override_and_detects_added_keys() {
        let tmp = tempfile::tempdir().unwrap();
        let upstream_dir = tmp.path().join("repo/k8s");
        let local_dir = tmp.path().join("services/manifests");
        fs::create_dir_all(&upstream_dir).unwrap();
        fs::create_dir_all(&local_dir).unwrap();

        let wasm_path = tmp.path().join("repo/build/app.wasm");
        let mig_dir = tmp.path().join("repo/db/migrations");
        fs::create_dir_all(wasm_path.parent().unwrap()).unwrap();
        fs::create_dir_all(&mig_dir).unwrap();
        fs::write(&wasm_path, b"\0asm").unwrap();

        let upstream_yaml = r#"
apiVersion: v1
kind: Namespace
metadata:
  name: demo-catalog
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: catalog-config
  namespace: demo-catalog
data:
  APP_ENV: local
---
apiVersion: v1
kind: Secret
metadata:
  name: catalog-secrets
  namespace: demo-catalog
stringData:
  UNIONID_AUTH_TOKEN: dev-placeholder
---
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: catalog-db
  namespace: demo-catalog
spec:
  runtime: unionid
  unionid:
    dbPath: ../data/catalog.redb
    migrationsDir: ../db/migrations
    authTokenEnv: UNIONID_AUTH_TOKEN
---
apiVersion: v1
kind: Service
metadata:
  name: catalog-db
  namespace: demo-catalog
spec:
  workload: catalog-db
  port: 7879
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: catalog-web
  namespace: demo-catalog
spec:
  runtime: spin
  replicas: 1
  wasm: ../build/app.wasm
  env:
    - name: LOG_FORMAT
      value: json
  upstreams:
    - name: unionid
      service: demo-catalog/catalog-db
  readinessProbe:
    httpGet:
      path: /health
---
apiVersion: v1
kind: Service
metadata:
  name: catalog-web
  namespace: demo-catalog
spec:
  workload: catalog-web
  port: 80
---
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: catalog-ingress
  namespace: demo-catalog
spec:
  rules:
    - host: demo-catalog.wasi.localhost
      http:
        paths:
          - path: /
            pathType: Prefix
            backend:
              service:
                name: catalog-web
---
apiVersion: batch/v1
kind: CronJob
metadata:
  name: catalog-sync
  namespace: demo-catalog
spec:
  schedule: "@every 10m"
  httpTrigger:
    service: demo-catalog/catalog-web
    method: POST
    path: /_internal/cron/sync
"#;
        let upstream_file = upstream_dir.join("local-cluster.yaml");
        fs::write(&upstream_file, upstream_yaml).unwrap();

        // Local private manifest overrides namespace to 'my-local-catalog', overrides dbPath,
        // replicas, and customizes Ingress host while pointing origin-manifest at upstream.
        let local_yaml = format!(
            r#"
apiVersion: v1
kind: Namespace
metadata:
  name: my-local-catalog
  annotations:
    wk3s.calcit.org/origin-manifest: "{origin}"
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: catalog-config
  namespace: my-local-catalog
data:
  APP_ENV: local
  LOCAL_EXTRA_OPT: "true"
---
apiVersion: v1
kind: Secret
metadata:
  name: catalog-secrets
  namespace: my-local-catalog
stringData:
  UNIONID_AUTH_TOKEN: private-local-token-xyz
---
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: catalog-db
  namespace: my-local-catalog
spec:
  runtime: unionid
  replicas: 0
  unionid:
    dbPath: "{custom_db}"
    migrationsDir: "{mig}"
    authTokenEnv: UNIONID_AUTH_TOKEN
---
apiVersion: v1
kind: Service
metadata:
  name: catalog-db
  namespace: my-local-catalog
spec:
  workload: catalog-db
  port: 7879
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: catalog-web
  namespace: my-local-catalog
spec:
  runtime: spin
  replicas: 0
  wasm: "{wasm}"
  env:
    - name: LOG_FORMAT
      value: pretty
  upstreams:
    - name: unionid
      service: catalog-db
  readinessProbe:
    httpGet:
      path: /health
---
apiVersion: v1
kind: Service
metadata:
  name: catalog-web
  namespace: my-local-catalog
spec:
  workload: catalog-web
  port: 80
---
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: catalog-ingress
  namespace: my-local-catalog
spec:
  rules:
    - host: catalog.wasi.localhost
      http:
        paths:
          - path: /
            pathType: Prefix
            backend:
              service:
                name: catalog-web
---
apiVersion: batch/v1
kind: CronJob
metadata:
  name: catalog-sync
  namespace: my-local-catalog
spec:
  schedule: "@every 30m"
  suspend: true
  httpTrigger:
    service: catalog-web
    method: POST
    path: /_internal/cron/sync
"#,
            origin = upstream_file.display(),
            custom_db = tmp.path().join("services/data/catalog.redb").display(),
            mig = mig_dir.display(),
            wasm = wasm_path.display(),
        );
        let local_file = local_dir.join("10-my-local-catalog.yaml");
        fs::write(&local_file, local_yaml).unwrap();

        let local_res = load_manifest_file(&local_file).unwrap();
        let upstream_res = load_manifest_file(&upstream_file).unwrap();

        // 1. Local namespace override must produce ZERO false upstream drift!
        let initial_diffs = diff_upstream_contract(&local_res, &upstream_res);
        assert!(
            initial_diffs.is_empty(),
            "expected zero upstream drift on namespace override, got {:?}",
            initial_diffs
        );

        // 2. When upstream adds a new ConfigMap key AND a new Deployment env var, both are caught
        //    without falsely reporting `namespace/demo-catalog`!
        let evolved_upstream_yaml = upstream_yaml
            .replace(
                "  APP_ENV: local\n",
                "  APP_ENV: local\n  NEW_CACHE_TTL_SECS: \"120\"\n",
            )
            .replace(
                "    - name: LOG_FORMAT\n      value: json\n",
                "    - name: LOG_FORMAT\n      value: json\n    - name: FEATURE_AUDIT_LOG\n      value: \"1\"\n",
            );
        fs::write(&upstream_file, evolved_upstream_yaml).unwrap();
        let evolved_upstream_res = load_manifest_file(&upstream_file).unwrap();

        let evolved_diffs = diff_upstream_contract(&local_res, &evolved_upstream_res);
        assert_eq!(evolved_diffs.len(), 2, "got {:?}", evolved_diffs);
        assert!(
            !evolved_diffs.iter().any(|d| d.contains("namespace/")),
            "must never report Namespace resource drift: {:?}",
            evolved_diffs
        );
        assert!(evolved_diffs
            .iter()
            .any(|d| d.contains("ConfigMap/catalog-config") && d.contains("NEW_CACHE_TTL_SECS")));
        assert!(evolved_diffs
            .iter()
            .any(|d| d.contains("Deployment/catalog-web") && d.contains("FEATURE_AUDIT_LOG")));
    }
}
