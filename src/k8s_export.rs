use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use anyhow::Result;
use serde::Serialize;

use crate::model::{
    parse_service_reference, CronJobResource, DeploymentResource, EnvFromSource, EnvVar,
    EnvVarSource, HeaderValueSpec, IngressBackend, IngressHttpPath, IngressHttpRuleValue,
    IngressResource, IngressRule, IngressServiceBackend, IngressServicePort, IngressSpec, KeyRef,
    ManifestResource, ObjectMeta, ProbeSpec, SecretResource, ServiceResource, StatefulSetResource,
    UpstreamSpec, ANNOTATION_ORIGIN_MANIFEST, ANNOTATION_PROJECT_DIR,
};

pub const DEFAULT_K8S_IMAGE_PREFIX: &str = "ghcr.io/example/apps";

#[derive(Debug, Clone)]
pub struct K8sExportOptions {
    pub image_prefix: String,
}

impl Default for K8sExportOptions {
    fn default() -> Self {
        Self {
            image_prefix: DEFAULT_K8S_IMAGE_PREFIX.to_string(),
        }
    }
}

impl K8sExportOptions {
    pub fn normalized_prefix(&self) -> String {
        let trimmed = self.image_prefix.trim().trim_end_matches('/');
        if trimmed.is_empty() {
            DEFAULT_K8S_IMAGE_PREFIX.to_string()
        } else {
            trimmed.to_string()
        }
    }
}

// ============================================================================
// Kubernetes / SpinKube Export Document Models
// ============================================================================

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct K8sNamespaceDoc {
    api_version: &'static str,
    kind: &'static str,
    metadata: ObjectMeta,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct K8sConfigMapDoc {
    api_version: &'static str,
    kind: &'static str,
    metadata: ObjectMeta,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    data: BTreeMap<String, String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct K8sSecretDoc {
    api_version: &'static str,
    kind: &'static str,
    metadata: ObjectMeta,
    #[serde(rename = "type")]
    secret_type: String,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    string_data: BTreeMap<String, String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SpinAppDoc {
    api_version: &'static str,
    kind: &'static str,
    metadata: ObjectMeta,
    spec: SpinAppSpec,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SpinAppSpec {
    image: String,
    executor: &'static str,
    replicas: u32,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    env: Vec<EnvVar>,
    #[serde(skip_serializing_if = "Option::is_none")]
    readiness_probe: Option<ProbeSpec>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct K8sPvcDoc {
    api_version: &'static str,
    kind: &'static str,
    metadata: ObjectMeta,
    spec: K8sPvcSpec,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct K8sPvcSpec {
    access_modes: Vec<&'static str>,
    resources: K8sResourceRequirements,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct K8sResourceRequirements {
    requests: BTreeMap<&'static str, &'static str>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct K8sStatefulSetDoc {
    api_version: &'static str,
    kind: &'static str,
    metadata: ObjectMeta,
    spec: K8sStatefulSetSpec,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct K8sStatefulSetSpec {
    service_name: String,
    replicas: u32,
    selector: K8sLabelSelector,
    template: K8sPodTemplateSpec,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct K8sDeploymentDoc {
    api_version: &'static str,
    kind: &'static str,
    metadata: ObjectMeta,
    spec: K8sDeploymentSpec,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct K8sDeploymentSpec {
    replicas: u32,
    selector: K8sLabelSelector,
    template: K8sPodTemplateSpec,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct K8sLabelSelector {
    match_labels: BTreeMap<String, String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct K8sPodTemplateSpec {
    metadata: ObjectMeta,
    spec: K8sPodSpec,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct K8sPodSpec {
    #[serde(skip_serializing_if = "Option::is_none")]
    restart_policy: Option<&'static str>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    init_containers: Vec<K8sContainer>,
    containers: Vec<K8sContainer>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    volumes: Vec<K8sVolume>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct K8sContainer {
    name: String,
    image: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    command: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    args: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    ports: Vec<K8sContainerPort>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    env_from: Vec<EnvFromSource>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    env: Vec<EnvVar>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    volume_mounts: Vec<K8sVolumeMount>,
    #[serde(skip_serializing_if = "Option::is_none")]
    readiness_probe: Option<K8sContainerProbe>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct K8sContainerPort {
    name: &'static str,
    container_port: u16,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct K8sContainerProbe {
    #[serde(skip_serializing_if = "Option::is_none")]
    http_get: Option<K8sProbeHttpGet>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tcp_socket: Option<K8sProbeTcpSocket>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct K8sProbeHttpGet {
    path: String,
    port: u16,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct K8sProbeTcpSocket {
    port: u16,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct K8sVolumeMount {
    name: &'static str,
    mount_path: &'static str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct K8sVolume {
    name: &'static str,
    persistent_volume_claim: K8sPvcVolumeSource,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct K8sPvcVolumeSource {
    claim_name: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct K8sServiceDoc {
    api_version: &'static str,
    kind: &'static str,
    metadata: ObjectMeta,
    spec: K8sServiceSpec,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct K8sServiceSpec {
    #[serde(rename = "type")]
    service_type: &'static str,
    selector: BTreeMap<String, String>,
    ports: Vec<K8sServicePort>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct K8sServicePort {
    name: String,
    protocol: &'static str,
    port: u16,
    target_port: u16,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct K8sIngressDoc {
    api_version: &'static str,
    kind: &'static str,
    metadata: ObjectMeta,
    spec: IngressSpec,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct K8sCronJobDoc {
    api_version: &'static str,
    kind: &'static str,
    metadata: ObjectMeta,
    spec: K8sCronJobSpec,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct K8sCronJobSpec {
    schedule: String,
    #[serde(skip_serializing_if = "is_false")]
    suspend: bool,
    job_template: K8sJobTemplate,
}

fn is_false(b: &bool) -> bool {
    !*b
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct K8sJobTemplate {
    spec: K8sJobSpec,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct K8sJobSpec {
    template: K8sPodTemplateSpec,
}

fn serialize_doc<T: Serialize>(doc: &T) -> Result<String> {
    let mut s = serde_yaml::to_string(doc)?;
    if let Some(stripped) = s.strip_prefix("---\n") {
        s = stripped.to_string();
    }
    Ok(s.trim_end().to_string())
}

fn sanitize_k8s_meta(meta: &ObjectMeta, ensure_app_label: Option<&str>) -> ObjectMeta {
    let mut cleaned = meta.clone();
    // Strip workstation-local provenance paths so exported k8s YAML is 100% portable & leak-free.
    cleaned.annotations.remove(ANNOTATION_ORIGIN_MANIFEST);
    cleaned.annotations.remove(ANNOTATION_PROJECT_DIR);
    if let Some(app) = ensure_app_label {
        cleaned
            .labels
            .entry("app".to_string())
            .or_insert_with(|| app.to_string());
    }
    cleaned
}

pub fn export_resources_to_k8s_yaml(
    resources: &[ManifestResource],
    opts: &K8sExportOptions,
) -> Result<String> {
    let image_prefix = opts.normalized_prefix();

    // Index Services, ConfigMaps, Secrets, and workload kinds for DNS & port resolution
    let mut service_ports: BTreeMap<(String, String), u16> = BTreeMap::new();
    let mut workload_service_ports: BTreeMap<(String, String), (String, u16)> = BTreeMap::new();
    let mut workload_kinds: BTreeMap<(String, String), (&str, String)> = BTreeMap::new();
    let mut config_map_keys: BTreeMap<(String, String), Vec<String>> = BTreeMap::new();
    let mut secret_keys: BTreeMap<(String, String), Vec<String>> = BTreeMap::new();

    for res in resources {
        match res {
            ManifestResource::ConfigMap(cm) => {
                let ns = cm.metadata.effective_namespace().to_string();
                let keys: Vec<String> = cm.merged_data().keys().cloned().collect();
                config_map_keys.insert((ns, cm.metadata.name.clone()), keys);
            }
            ManifestResource::Secret(sec) => {
                let ns = sec.metadata.effective_namespace().to_string();
                let keys: Vec<String> = sec.inline_data().keys().cloned().collect();
                secret_keys.insert((ns, sec.metadata.name.clone()), keys);
            }
            ManifestResource::Deployment(dep) => {
                let ns = dep.metadata.effective_namespace().to_string();
                workload_kinds.insert(
                    (ns, dep.metadata.name.clone()),
                    ("Deployment", dep.spec.runtime.clone()),
                );
            }
            ManifestResource::StatefulSet(sts) => {
                let ns = sts.metadata.effective_namespace().to_string();
                workload_kinds.insert(
                    (ns, sts.metadata.name.clone()),
                    ("StatefulSet", sts.spec.runtime.clone()),
                );
            }
            ManifestResource::Service(svc) => {
                let ns = svc.metadata.effective_namespace().to_string();
                let port = svc.spec.logical_port();
                service_ports.insert((ns.clone(), svc.metadata.name.clone()), port);
                let target_w = svc
                    .spec
                    .workload
                    .clone()
                    .or_else(|| svc.spec.selector.get("app").cloned())
                    .unwrap_or_else(|| svc.metadata.name.clone());
                workload_service_ports.insert((ns, target_w), (svc.metadata.name.clone(), port));
            }
            _ => {}
        }
    }

    let mut docs = Vec::new();

    for res in resources {
        match res {
            ManifestResource::Namespace(ns) => {
                let mut meta = sanitize_k8s_meta(&ns.metadata, None);
                meta.namespace = None;
                docs.push(serialize_doc(&K8sNamespaceDoc {
                    api_version: "v1",
                    kind: "Namespace",
                    metadata: meta,
                })?);
            }
            ManifestResource::ConfigMap(cm) => {
                docs.push(serialize_doc(&K8sConfigMapDoc {
                    api_version: "v1",
                    kind: "ConfigMap",
                    metadata: sanitize_k8s_meta(&cm.metadata, None),
                    data: cm.merged_data(),
                })?);
            }
            ManifestResource::Secret(sec) => {
                docs.push(export_secret_doc(sec)?);
            }
            ManifestResource::StatefulSet(sts) => {
                let sts_docs = export_statefulset_docs(
                    sts,
                    &image_prefix,
                    &service_ports,
                    &workload_service_ports,
                )?;
                docs.extend(sts_docs);
            }
            ManifestResource::Deployment(dep) => {
                docs.push(export_deployment_doc(
                    dep,
                    &image_prefix,
                    &service_ports,
                    &config_map_keys,
                    &secret_keys,
                )?);
            }
            ManifestResource::Service(svc) => {
                docs.push(export_service_doc(svc, &workload_kinds)?);
            }
            ManifestResource::Ingress(ing) => {
                docs.push(export_ingress_doc(ing, &service_ports)?);
            }
            ManifestResource::CronJob(cj) => {
                docs.push(export_cronjob_doc(cj, &service_ports)?);
            }
        }
    }

    let mut out = String::from(
        "# Generated by `wk3s export-k8s` for Linux k3s + SpinKube (containerd-shim-spin)\n",
    );
    out.push_str(&docs.join("\n---\n"));
    out.push('\n');
    Ok(out)
}

fn export_secret_doc(sec: &SecretResource) -> Result<String> {
    let mut meta = sanitize_k8s_meta(&sec.metadata, None);
    if sec.env_file.is_some() {
        meta.annotations.insert(
            "wk3s.calcit.org/env-file-note".to_string(),
            "Populate secret keys on cluster via `kubectl create secret generic --from-env-file` or SealedSecrets".to_string(),
        );
    }
    serialize_doc(&K8sSecretDoc {
        api_version: "v1",
        kind: "Secret",
        metadata: meta,
        secret_type: sec
            .secret_type
            .clone()
            .unwrap_or_else(|| "Opaque".to_string()),
        string_data: sec.inline_data(),
    })
}

fn build_k8s_upstreams_env(
    default_ns: &str,
    upstreams: &[UpstreamSpec],
    service_ports: &BTreeMap<(String, String), u16>,
) -> Option<String> {
    if upstreams.is_empty() {
        return None;
    }
    let mut pairs = Vec::with_capacity(upstreams.len());
    for up in upstreams {
        let (target_ns, svc_name) = parse_service_reference(default_ns, &up.service);
        let port = service_ports
            .get(&(target_ns.clone(), svc_name.clone()))
            .copied()
            .unwrap_or(80);
        pairs.push(format!(
            "{}=http://{}.{}.svc.cluster.local:{}",
            up.name.trim(),
            svc_name,
            target_ns,
            port
        ));
    }
    Some(pairs.join(","))
}

fn export_deployment_doc(
    dep: &DeploymentResource,
    image_prefix: &str,
    service_ports: &BTreeMap<(String, String), u16>,
    config_map_keys: &BTreeMap<(String, String), Vec<String>>,
    secret_keys: &BTreeMap<(String, String), Vec<String>>,
) -> Result<String> {
    let ns = dep.metadata.effective_namespace();
    let name = &dep.metadata.name;
    let image = format!("{}/{}:latest", image_prefix, name);
    let upstreams_val = build_k8s_upstreams_env(ns, &dep.spec.upstreams, service_ports);

    if dep.spec.runtime == "calcit-realtime" {
        let mut env = dep.spec.env.clone();
        env.push(EnvVar {
            name: "PORT".to_string(),
            value: Some("8080".to_string()),
            value_from: None,
        });
        let wasm_file = Path::new(&dep.spec.wasm)
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("program.wasm");
        env.push(EnvVar {
            name: "WASI_COMPONENT_PATH".to_string(),
            value: Some(format!("/app/{}", wasm_file)),
            value_from: None,
        });
        if let Some(snap) = &dep.spec.snapshot_path {
            let snap_file = Path::new(snap)
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("realtime-snapshot.edn");
            env.push(EnvVar {
                name: "REALTIME_SNAPSHOT_PATH".to_string(),
                value: Some(format!("/data/{}", snap_file)),
                value_from: None,
            });
        }
        if let Some(up) = upstreams_val {
            env.push(EnvVar {
                name: "CALCIT_HTTP_UPSTREAMS".to_string(),
                value: Some(up),
                value_from: None,
            });
        }

        let probe = Some(match &dep.spec.readiness_probe {
            Some(ProbeSpec {
                http_get: Some(h), ..
            }) => K8sContainerProbe {
                http_get: Some(K8sProbeHttpGet {
                    path: h.path.clone(),
                    port: 8080,
                }),
                tcp_socket: None,
            },
            _ => K8sContainerProbe {
                http_get: None,
                tcp_socket: Some(K8sProbeTcpSocket { port: 8080 }),
            },
        });

        let labels = BTreeMap::from([("app".to_string(), name.clone())]);
        return serialize_doc(&K8sDeploymentDoc {
            api_version: "apps/v1",
            kind: "Deployment",
            metadata: sanitize_k8s_meta(&dep.metadata, Some(name)),
            spec: K8sDeploymentSpec {
                replicas: dep.spec.effective_replicas(),
                selector: K8sLabelSelector {
                    match_labels: labels.clone(),
                },
                template: K8sPodTemplateSpec {
                    metadata: ObjectMeta {
                        name: String::new(),
                        namespace: None,
                        labels,
                        annotations: BTreeMap::new(),
                    },
                    spec: K8sPodSpec {
                        restart_policy: None,
                        init_containers: Vec::new(),
                        containers: vec![K8sContainer {
                            name: name.clone(),
                            image,
                            command: vec!["calcit-wss".to_string()],
                            args: Vec::new(),
                            ports: vec![K8sContainerPort {
                                name: "ws",
                                container_port: 8080,
                            }],
                            env_from: dep.spec.env_from.clone(),
                            env,
                            volume_mounts: Vec::new(),
                            readiness_probe: probe,
                        }],
                        volumes: Vec::new(),
                    },
                },
            },
        });
    }

    // Standard WASI HTTP 0.2 Deployment (`spin` | `wasmtime`) -> SpinKube `SpinApp`
    let mut env_list: Vec<EnvVar> = Vec::new();
    let explicit_names: BTreeSet<&str> = dep.spec.env.iter().map(|e| e.name.as_str()).collect();

    // Expand known ConfigMap / Secret keys from envFrom into SpinApp `spec.env` `valueFrom` refs
    for src in &dep.spec.env_from {
        if let Some(cm_ref) = &src.config_map_ref {
            if let Some(keys) = config_map_keys.get(&(ns.to_string(), cm_ref.name.clone())) {
                for key in keys {
                    if !explicit_names.contains(key.as_str()) {
                        env_list.push(EnvVar {
                            name: key.clone(),
                            value: None,
                            value_from: Some(EnvVarSource {
                                config_map_key_ref: Some(KeyRef {
                                    name: cm_ref.name.clone(),
                                    key: key.clone(),
                                }),
                                secret_key_ref: None,
                            }),
                        });
                    }
                }
            }
        }
        if let Some(sec_ref) = &src.secret_ref {
            if let Some(keys) = secret_keys.get(&(ns.to_string(), sec_ref.name.clone())) {
                for key in keys {
                    if !explicit_names.contains(key.as_str())
                        && !env_list.iter().any(|e| e.name == *key)
                    {
                        env_list.push(EnvVar {
                            name: key.clone(),
                            value: None,
                            value_from: Some(EnvVarSource {
                                config_map_key_ref: None,
                                secret_key_ref: Some(KeyRef {
                                    name: sec_ref.name.clone(),
                                    key: key.clone(),
                                }),
                            }),
                        });
                    }
                }
            }
        }
    }

    env_list.extend(dep.spec.env.clone());
    if let Some(up) = upstreams_val {
        env_list.retain(|e| e.name != "CALCIT_HTTP_UPSTREAMS");
        env_list.push(EnvVar {
            name: "CALCIT_HTTP_UPSTREAMS".to_string(),
            value: Some(up),
            value_from: None,
        });
    }

    serialize_doc(&SpinAppDoc {
        api_version: "core.spinkube.dev/v1alpha1",
        kind: "SpinApp",
        metadata: sanitize_k8s_meta(&dep.metadata, Some(name)),
        spec: SpinAppSpec {
            image,
            executor: "containerd-shim-spin",
            replicas: dep.spec.effective_replicas(),
            env: env_list,
            readiness_probe: dep.spec.readiness_probe.clone(),
        },
    })
}

fn export_statefulset_docs(
    sts: &StatefulSetResource,
    image_prefix: &str,
    service_ports: &BTreeMap<(String, String), u16>,
    workload_service_ports: &BTreeMap<(String, String), (String, u16)>,
) -> Result<Vec<String>> {
    let ns = sts.metadata.effective_namespace();
    let name = &sts.metadata.name;
    let (svc_name, svc_port) = workload_service_ports
        .get(&(ns.to_string(), name.clone()))
        .cloned()
        .unwrap_or_else(|| {
            let default_port = if sts.spec.runtime == "unionid" {
                7879
            } else {
                8080
            };
            (name.clone(), default_port)
        });

    let mut out = Vec::new();
    let claim_name = format!("{}-data", name);
    let labels = BTreeMap::from([("app".to_string(), name.clone())]);

    if sts.spec.runtime == "unionid" {
        let u = sts.spec.unionid.as_ref();
        let db_filename = u
            .and_then(|u| Path::new(&u.db_path).file_name())
            .and_then(|s| s.to_str())
            .unwrap_or("app.redb");
        let container_db_path = format!("/data/{}", db_filename);

        out.push(serialize_doc(&K8sPvcDoc {
            api_version: "v1",
            kind: "PersistentVolumeClaim",
            metadata: ObjectMeta {
                name: claim_name.clone(),
                namespace: Some(ns.to_string()),
                labels: labels.clone(),
                annotations: BTreeMap::new(),
            },
            spec: K8sPvcSpec {
                access_modes: vec!["ReadWriteOnce"],
                resources: K8sResourceRequirements {
                    requests: BTreeMap::from([("storage", "1Gi")]),
                },
            },
        })?);

        let image = format!("{}/{}:latest", image_prefix, name);
        let mut init_containers = Vec::new();
        if let Some(u_spec) = u {
            if u_spec.migrations_dir.is_some() {
                let mut mig_args = vec![
                    "migration".to_string(),
                    "apply".to_string(),
                    "--db".to_string(),
                    container_db_path.clone(),
                    "--dir".to_string(),
                    "/app/migrations".to_string(),
                ];
                if u_spec.queries_dir.is_some() {
                    mig_args.push("--queries".to_string());
                    mig_args.push("/app/queries".to_string());
                }
                init_containers.push(K8sContainer {
                    name: "unionid-migrate".to_string(),
                    image: image.clone(),
                    command: vec!["unionid".to_string()],
                    args: mig_args,
                    ports: Vec::new(),
                    env_from: sts.spec.env_from.clone(),
                    env: sts.spec.env.clone(),
                    volume_mounts: vec![K8sVolumeMount {
                        name: "data",
                        mount_path: "/data",
                    }],
                    readiness_probe: None,
                });
            }
        }

        let mut srv_args = vec![
            "server".to_string(),
            "--db".to_string(),
            container_db_path,
            "--no-tcp".to_string(),
            "--http-addr".to_string(),
            format!("0.0.0.0:{}", svc_port),
        ];
        if let Some(u_spec) = u {
            if let Some(tok_env) = u_spec
                .auth_token_env
                .as_deref()
                .filter(|s| !s.trim().is_empty())
            {
                srv_args.push("--http-auth-token-env".to_string());
                srv_args.push(tok_env.trim().to_string());
            }
            if u_spec.read_only {
                srv_args.push("--read-only".to_string());
            }
        }

        out.push(serialize_doc(&K8sStatefulSetDoc {
            api_version: "apps/v1",
            kind: "StatefulSet",
            metadata: sanitize_k8s_meta(&sts.metadata, Some(name)),
            spec: K8sStatefulSetSpec {
                service_name: svc_name,
                replicas: sts.spec.effective_replicas(),
                selector: K8sLabelSelector {
                    match_labels: labels.clone(),
                },
                template: K8sPodTemplateSpec {
                    metadata: ObjectMeta {
                        name: String::new(),
                        namespace: None,
                        labels,
                        annotations: BTreeMap::new(),
                    },
                    spec: K8sPodSpec {
                        restart_policy: None,
                        init_containers,
                        containers: vec![K8sContainer {
                            name: "unionid".to_string(),
                            image,
                            command: vec!["unionid".to_string()],
                            args: srv_args,
                            ports: vec![K8sContainerPort {
                                name: "http",
                                container_port: svc_port,
                            }],
                            env_from: sts.spec.env_from.clone(),
                            env: sts.spec.env.clone(),
                            volume_mounts: vec![K8sVolumeMount {
                                name: "data",
                                mount_path: "/data",
                            }],
                            readiness_probe: Some(K8sContainerProbe {
                                http_get: None,
                                tcp_socket: Some(K8sProbeTcpSocket { port: svc_port }),
                            }),
                        }],
                        volumes: vec![K8sVolume {
                            name: "data",
                            persistent_volume_claim: K8sPvcVolumeSource { claim_name },
                        }],
                    },
                },
            },
        })?);

        return Ok(out);
    }

    // `calcit-realtime` or `exec` StatefulSet
    let image = format!("{}/{}:latest", image_prefix, name);
    let mut env = sts.spec.env.clone();
    env.push(EnvVar {
        name: "PORT".to_string(),
        value: Some(svc_port.to_string()),
        value_from: None,
    });
    if let Some(up) = build_k8s_upstreams_env(ns, &sts.spec.upstreams, service_ports) {
        env.push(EnvVar {
            name: "CALCIT_HTTP_UPSTREAMS".to_string(),
            value: Some(up),
            value_from: None,
        });
    }

    let mut volumes = Vec::new();
    let mut volume_mounts = Vec::new();
    let (command, args) = if sts.spec.runtime == "calcit-realtime" {
        let wasm_file = sts
            .spec
            .wasm
            .as_deref()
            .and_then(|w| Path::new(w).file_name())
            .and_then(|s| s.to_str())
            .unwrap_or("program.wasm");
        env.push(EnvVar {
            name: "WASI_COMPONENT_PATH".to_string(),
            value: Some(format!("/app/{}", wasm_file)),
            value_from: None,
        });
        if let Some(snap) = &sts.spec.snapshot_path {
            let snap_file = Path::new(snap)
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("realtime-snapshot.edn");
            env.push(EnvVar {
                name: "REALTIME_SNAPSHOT_PATH".to_string(),
                value: Some(format!("/data/{}", snap_file)),
                value_from: None,
            });
            out.push(serialize_doc(&K8sPvcDoc {
                api_version: "v1",
                kind: "PersistentVolumeClaim",
                metadata: ObjectMeta {
                    name: claim_name.clone(),
                    namespace: Some(ns.to_string()),
                    labels: labels.clone(),
                    annotations: BTreeMap::new(),
                },
                spec: K8sPvcSpec {
                    access_modes: vec!["ReadWriteOnce"],
                    resources: K8sResourceRequirements {
                        requests: BTreeMap::from([("storage", "1Gi")]),
                    },
                },
            })?);
            volume_mounts.push(K8sVolumeMount {
                name: "data",
                mount_path: "/data",
            });
            volumes.push(K8sVolume {
                name: "data",
                persistent_volume_claim: K8sPvcVolumeSource { claim_name },
            });
        }
        (vec!["calcit-wss".to_string()], Vec::new())
    } else if let Some(exec) = &sts.spec.exec {
        let rendered_args = exec
            .args
            .iter()
            .map(|a| a.replace("{PORT}", &svc_port.to_string()))
            .collect();
        (vec![exec.command.clone()], rendered_args)
    } else {
        (Vec::new(), Vec::new())
    };

    out.push(serialize_doc(&K8sStatefulSetDoc {
        api_version: "apps/v1",
        kind: "StatefulSet",
        metadata: sanitize_k8s_meta(&sts.metadata, Some(name)),
        spec: K8sStatefulSetSpec {
            service_name: svc_name,
            replicas: sts.spec.effective_replicas(),
            selector: K8sLabelSelector {
                match_labels: labels.clone(),
            },
            template: K8sPodTemplateSpec {
                metadata: ObjectMeta {
                    name: String::new(),
                    namespace: None,
                    labels,
                    annotations: BTreeMap::new(),
                },
                spec: K8sPodSpec {
                    restart_policy: None,
                    init_containers: Vec::new(),
                    containers: vec![K8sContainer {
                        name: name.clone(),
                        image,
                        command,
                        args,
                        ports: vec![K8sContainerPort {
                            name: "http",
                            container_port: svc_port,
                        }],
                        env_from: sts.spec.env_from.clone(),
                        env,
                        volume_mounts,
                        readiness_probe: Some(K8sContainerProbe {
                            http_get: None,
                            tcp_socket: Some(K8sProbeTcpSocket { port: svc_port }),
                        }),
                    }],
                    volumes,
                },
            },
        },
    })?);

    Ok(out)
}

fn export_service_doc(
    svc: &ServiceResource,
    workload_kinds: &BTreeMap<(String, String), (&str, String)>,
) -> Result<String> {
    let ns = svc.metadata.effective_namespace().to_string();
    let target_workload = svc
        .spec
        .workload
        .clone()
        .or_else(|| svc.spec.selector.get("app").cloned())
        .unwrap_or_else(|| svc.metadata.name.clone());
    let selector = if !svc.spec.selector.is_empty() {
        svc.spec.selector.clone()
    } else {
        BTreeMap::from([("app".to_string(), target_workload.clone())])
    };

    let logical_port = svc.spec.logical_port();
    let target_port = match workload_kinds.get(&(ns, target_workload)) {
        Some(("Deployment", rt)) if rt == "spin" || rt == "wasmtime" => 80,
        Some(("Deployment", rt)) if rt == "calcit-realtime" => 8080,
        _ => logical_port,
    };

    serialize_doc(&K8sServiceDoc {
        api_version: "v1",
        kind: "Service",
        metadata: sanitize_k8s_meta(&svc.metadata, None),
        spec: K8sServiceSpec {
            service_type: "ClusterIP",
            selector,
            ports: vec![K8sServicePort {
                name: "http".to_string(),
                protocol: "TCP",
                port: logical_port,
                target_port,
            }],
        },
    })
}

fn export_ingress_doc(
    ing: &IngressResource,
    service_ports: &BTreeMap<(String, String), u16>,
) -> Result<String> {
    let ns = ing.metadata.effective_namespace();
    let mut meta = sanitize_k8s_meta(&ing.metadata, None);
    let mut static_notes = Vec::new();
    let mut rules = Vec::new();

    for rule in &ing.spec.rules {
        let mut paths = Vec::new();
        for p in &rule.http.paths {
            if p.static_dir.is_some() {
                static_notes.push(format!("{}{}", rule.host, p.path));
                paths.push(IngressHttpPath {
                    path: p.path.clone(),
                    path_type: p.path_type.clone(),
                    backend: Some(IngressBackend {
                        service: IngressServiceBackend {
                            name: format!("{}-static", ing.metadata.name),
                            port: Some(IngressServicePort {
                                number: Some(80),
                                name: None,
                            }),
                        },
                    }),
                    static_dir: None,
                });
            } else if let Some(b) = &p.backend {
                let (target_ns, svc_name) = parse_service_reference(ns, &b.service.name);
                let default_port = service_ports
                    .get(&(target_ns, svc_name.clone()))
                    .copied()
                    .unwrap_or(80);
                let port_num = b
                    .service
                    .port
                    .as_ref()
                    .and_then(|sp| sp.number)
                    .unwrap_or(default_port);
                paths.push(IngressHttpPath {
                    path: p.path.clone(),
                    path_type: p.path_type.clone(),
                    backend: Some(IngressBackend {
                        service: IngressServiceBackend {
                            name: svc_name,
                            port: Some(IngressServicePort {
                                number: Some(port_num),
                                name: None,
                            }),
                        },
                    }),
                    static_dir: None,
                });
            }
        }
        rules.push(IngressRule {
            host: rule.host.clone(),
            http: IngressHttpRuleValue { paths },
        });
    }

    if !static_notes.is_empty() {
        meta.annotations.insert(
            "wk3s.calcit.org/static-dir-note".to_string(),
            format!(
                "Routes [{}] used local Caddy staticDir in wk3s; deploy a static-files Service ('{}-static') or Object Storage/CDN on Linux k3s",
                static_notes.join(", "),
                ing.metadata.name
            ),
        );
    }

    let ingress_class_name = match ing.spec.ingress_class_name.as_deref() {
        None | Some("caddy") => Some("traefik".to_string()),
        Some(other) => Some(other.to_string()),
    };

    serialize_doc(&K8sIngressDoc {
        api_version: "networking.k8s.io/v1",
        kind: "Ingress",
        metadata: meta,
        spec: IngressSpec {
            ingress_class_name,
            rules,
        },
    })
}

fn normalize_k8s_cron_schedule(raw: &str) -> (String, Option<String>) {
    let expr = raw.trim();
    if let Some(rest) = expr.strip_prefix("@every") {
        let dur = rest.trim();
        if let Some(mins_str) = dur.strip_suffix('m') {
            if let Ok(m) = mins_str.trim().parse::<u32>() {
                if (1..=59).contains(&m) {
                    return (
                        if m == 1 {
                            "* * * * *".to_string()
                        } else {
                            format!("*/{} * * * *", m)
                        },
                        Some(expr.to_string()),
                    );
                }
            }
        }
        if let Some(hours_str) = dur.strip_suffix('h') {
            if let Ok(h) = hours_str.trim().parse::<u32>() {
                if (1..=23).contains(&h) {
                    return (
                        if h == 1 {
                            "0 * * * *".to_string()
                        } else {
                            format!("0 */{} * * *", h)
                        },
                        Some(expr.to_string()),
                    );
                }
            }
        }
        return ("* * * * *".to_string(), Some(expr.to_string()));
    }
    (expr.to_string(), None)
}

fn shell_single_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\"'\"'"))
}

fn export_cronjob_doc(
    cj: &CronJobResource,
    service_ports: &BTreeMap<(String, String), u16>,
) -> Result<String> {
    let ns = cj.metadata.effective_namespace();
    let trig = cj.spec.effective_trigger()?;
    let (target_ns, svc_name) = parse_service_reference(ns, &trig.service);
    let port = service_ports
        .get(&(target_ns.clone(), svc_name.clone()))
        .copied()
        .unwrap_or(80);
    let path = if trig.path.starts_with('/') {
        trig.path.clone()
    } else {
        format!("/{}", trig.path)
    };
    let url = format!(
        "http://{}.{}.svc.cluster.local:{}{}",
        svc_name, target_ns, port, path
    );

    let (schedule, converted_from) = normalize_k8s_cron_schedule(&cj.spec.schedule);
    let mut meta = sanitize_k8s_meta(&cj.metadata, None);
    if let Some(orig) = converted_from {
        meta.annotations
            .insert("wk3s.calcit.org/original-schedule".to_string(), orig);
    }

    let mut env_vars = Vec::new();
    let mut cmd_parts = vec![
        "curl".to_string(),
        "-fsS".to_string(),
        "-X".to_string(),
        shell_single_quote(&trig.method),
    ];

    for (idx, (hdr_name, hdr_spec)) in trig.headers.iter().enumerate() {
        match hdr_spec {
            HeaderValueSpec::Literal(val) => {
                cmd_parts.push("-H".to_string());
                cmd_parts.push(shell_single_quote(&format!("{}: {}", hdr_name, val)));
            }
            HeaderValueSpec::SecretRef { secret_key_ref } => {
                let env_name = format!("WK3S_CRON_HDR_{}", idx);
                env_vars.push(EnvVar {
                    name: env_name.clone(),
                    value: None,
                    value_from: Some(EnvVarSource {
                        config_map_key_ref: None,
                        secret_key_ref: Some(secret_key_ref.clone()),
                    }),
                });
                cmd_parts.push("-H".to_string());
                cmd_parts.push(format!("\"{}: ${{{}}}\"", hdr_name, env_name));
            }
            HeaderValueSpec::ConfigMapRef { config_map_key_ref } => {
                let env_name = format!("WK3S_CRON_HDR_{}", idx);
                env_vars.push(EnvVar {
                    name: env_name.clone(),
                    value: None,
                    value_from: Some(EnvVarSource {
                        config_map_key_ref: Some(config_map_key_ref.clone()),
                        secret_key_ref: None,
                    }),
                });
                cmd_parts.push("-H".to_string());
                cmd_parts.push(format!("\"{}: ${{{}}}\"", hdr_name, env_name));
            }
            HeaderValueSpec::ValueFrom { value_from } => {
                let env_name = format!("WK3S_CRON_HDR_{}", idx);
                env_vars.push(EnvVar {
                    name: env_name.clone(),
                    value: None,
                    value_from: Some(value_from.clone()),
                });
                cmd_parts.push("-H".to_string());
                cmd_parts.push(format!("\"{}: ${{{}}}\"", hdr_name, env_name));
            }
        }
    }

    if let Some(body) = &trig.body {
        cmd_parts.push("--data-raw".to_string());
        cmd_parts.push(shell_single_quote(body));
    }
    cmd_parts.push(shell_single_quote(&url));

    let shell_script = format!("exec {}", cmd_parts.join(" "));

    serialize_doc(&K8sCronJobDoc {
        api_version: "batch/v1",
        kind: "CronJob",
        metadata: meta,
        spec: K8sCronJobSpec {
            schedule,
            suspend: cj.spec.suspend,
            job_template: K8sJobTemplate {
                spec: K8sJobSpec {
                    template: K8sPodTemplateSpec {
                        metadata: ObjectMeta::default(),
                        spec: K8sPodSpec {
                            restart_policy: Some("OnFailure"),
                            init_containers: Vec::new(),
                            containers: vec![K8sContainer {
                                name: "http-trigger".to_string(),
                                image: "curlimages/curl:8.11.1".to_string(),
                                command: vec!["sh".to_string(), "-c".to_string()],
                                args: vec![shell_script],
                                ports: Vec::new(),
                                env_from: Vec::new(),
                                env: env_vars,
                                volume_mounts: Vec::new(),
                                readiness_probe: None,
                            }],
                            volumes: Vec::new(),
                        },
                    },
                },
            },
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{load_manifest_file, parse_manifest_str};

    #[test]
    fn exports_fullstack_manifest_to_spinkube_spinapp_unionid_pvc_and_cluster_dns() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"));
        let resources =
            load_manifest_file(&root.join("examples/fullstack-with-db-and-cron.yaml")).unwrap();

        let opts = K8sExportOptions {
            image_prefix: "ghcr.io/example/wasi-apps/".to_string(),
        };
        let k8s_yaml = export_resources_to_k8s_yaml(&resources, &opts).unwrap();

        // 1. SpinKube SpinApp with containerd-shim-spin & OCI Wasm image
        assert!(k8s_yaml.contains("apiVersion: core.spinkube.dev/v1alpha1"));
        assert!(k8s_yaml.contains("kind: SpinApp"));
        assert!(k8s_yaml.contains("image: ghcr.io/example/wasi-apps/demo-web:latest"));
        assert!(k8s_yaml.contains("executor: containerd-shim-spin"));

        // 2. CALCIT_HTTP_UPSTREAMS points to Kubernetes in-cluster DNS with Service logical port
        assert!(
            k8s_yaml.contains("http://demo-db.demo-fullstack.svc.cluster.local:7879"),
            "expected in-cluster DNS upstream in exported YAML:\n{}",
            k8s_yaml
        );

        // 3. StatefulSet (unionid) exports PVC + 0.0.0.0:7879 server args
        assert!(k8s_yaml.contains("kind: PersistentVolumeClaim"));
        assert!(k8s_yaml.contains("claimName: demo-db-data"));
        assert!(k8s_yaml.contains("/data/demo.redb"));
        assert!(k8s_yaml.contains("0.0.0.0:7879"));

        // 4. CronJob converts @every 10m -> */10 * * * * and uses curl + SecretRef env var
        assert!(
            k8s_yaml.contains("schedule: '*/10 * * * *'")
                || k8s_yaml.contains("schedule: \"*/10 * * * *\"")
                || k8s_yaml.contains("schedule: */10 * * * *")
        );
        assert!(k8s_yaml.contains(
            "http://demo-web.demo-fullstack.svc.cluster.local:80/_internal/cron/sweep-expired"
        ));
        assert!(k8s_yaml.contains("WK3S_CRON_HDR_0"));
        assert!(!k8s_yaml.contains("X-Cron-Secret: changeme-local-only-cron-secret"));
    }

    #[test]
    fn strips_local_annotations_and_notes_static_dir_on_ingress_export() {
        let tmp = tempfile::tempdir().unwrap();
        let yaml = r#"
apiVersion: v1
kind: Namespace
metadata:
  name: web-portal
  annotations:
    wk3s.calcit.org/project-dir: /tmp/local-workstation/portal
    wk3s.calcit.org/origin-manifest: /tmp/local-workstation/portal/wk3s.yaml
---
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: portal-ing
  namespace: web-portal
spec:
  ingressClassName: caddy
  rules:
    - host: portal.example.com
      http:
        paths:
          - path: /assets
            pathType: Prefix
            staticDir: ./public
"#;
        let resources = parse_manifest_str(yaml, tmp.path()).unwrap();
        let k8s_yaml =
            export_resources_to_k8s_yaml(&resources, &K8sExportOptions::default()).unwrap();

        assert!(!k8s_yaml.contains("/tmp/local-workstation/portal"));
        assert!(k8s_yaml.contains("wk3s.calcit.org/static-dir-note"));
        assert!(k8s_yaml.contains("ingressClassName: traefik"));
    }
}
