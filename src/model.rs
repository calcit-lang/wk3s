use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Deserializer, Serialize};

use crate::cron::CronSchedule;
use crate::paths::{
    canonicalize_or_normalize, now_rfc3339, resolve_manifest_path, DEFAULT_CONSOLE_HOST,
    DEFAULT_CONSOLE_PORT,
};

pub const DEFAULT_NAMESPACE: &str = "default";
pub const DEFAULT_GATEWAY_PORT: u16 = 8080;
pub const DEFAULT_CADDY_ADMIN_ADDR: &str = "127.0.0.1:22019";

pub const ANNOTATION_ORIGIN_MANIFEST: &str = "wk3s.calcit.org/origin-manifest";
pub const ANNOTATION_PROJECT_DIR: &str = "wk3s.calcit.org/project-dir";

pub fn ns_key(namespace: &str, name: &str) -> String {
    format!("{}/{}", namespace, name)
}

pub fn split_ns_key(key: &str) -> (&str, &str) {
    key.split_once('/').unwrap_or((DEFAULT_NAMESPACE, key))
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ObjectMeta {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub annotations: BTreeMap<String, String>,
}

impl ObjectMeta {
    pub fn effective_namespace(&self) -> &str {
        self.namespace
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(DEFAULT_NAMESPACE)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawKindOnly {
    pub kind: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawHeaderEnvelope {
    pub api_version: String,
    pub kind: String,
    pub metadata: ObjectMeta,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProvenancedResource {
    pub resource: ManifestResource,
    #[serde(default)]
    pub source_path: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ManifestResource {
    Namespace(NamespaceResource),
    ConfigMap(ConfigMapResource),
    Secret(SecretResource),
    StatefulSet(StatefulSetResource),
    Deployment(DeploymentResource),
    Service(ServiceResource),
    Ingress(IngressResource),
    CronJob(CronJobResource),
}

impl ManifestResource {
    pub fn kind_name(&self) -> &'static str {
        match self {
            Self::Namespace(_) => "namespace",
            Self::ConfigMap(_) => "configmap",
            Self::Secret(_) => "secret",
            Self::StatefulSet(_) => "statefulset",
            Self::Deployment(_) => "deployment",
            Self::Service(_) => "service",
            Self::Ingress(_) => "ingress",
            Self::CronJob(_) => "cronjob",
        }
    }

    pub fn name(&self) -> &str {
        match self {
            Self::Namespace(r) => &r.metadata.name,
            Self::ConfigMap(r) => &r.metadata.name,
            Self::Secret(r) => &r.metadata.name,
            Self::StatefulSet(r) => &r.metadata.name,
            Self::Deployment(r) => &r.metadata.name,
            Self::Service(r) => &r.metadata.name,
            Self::Ingress(r) => &r.metadata.name,
            Self::CronJob(r) => &r.metadata.name,
        }
    }

    pub fn namespace(&self) -> &str {
        match self {
            Self::Namespace(r) => &r.metadata.name,
            Self::ConfigMap(r) => r.metadata.effective_namespace(),
            Self::Secret(r) => r.metadata.effective_namespace(),
            Self::StatefulSet(r) => r.metadata.effective_namespace(),
            Self::Deployment(r) => r.metadata.effective_namespace(),
            Self::Service(r) => r.metadata.effective_namespace(),
            Self::Ingress(r) => r.metadata.effective_namespace(),
            Self::CronJob(r) => r.metadata.effective_namespace(),
        }
    }

    pub fn to_ref(&self) -> ResourceRef {
        ResourceRef {
            kind: self.kind_name().to_string(),
            namespace: self.namespace().to_string(),
            name: self.name().to_string(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ResourceRef {
    pub kind: String,
    pub namespace: String,
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NamespaceResource {
    pub api_version: String,
    pub metadata: ObjectMeta,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConfigMapResource {
    pub api_version: String,
    pub metadata: ObjectMeta,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub data: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub string_data: BTreeMap<String, String>,
}

impl ConfigMapResource {
    pub fn merged_data(&self) -> BTreeMap<String, String> {
        let mut out = self.data.clone();
        for (k, v) in &self.string_data {
            out.insert(k.clone(), v.clone());
        }
        out
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SecretResource {
    pub api_version: String,
    pub metadata: ObjectMeta,
    #[serde(default, rename = "type", skip_serializing_if = "Option::is_none")]
    pub secret_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env_file: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub data: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub string_data: BTreeMap<String, String>,
}

impl SecretResource {
    /// Returns only inline `data` overlaid with `string_data` (excluding `env_file`),
    /// used when serializing YAML back to disk so `env_file` values are never leaked.
    pub fn inline_data(&self) -> BTreeMap<String, String> {
        let mut out = self.data.clone();
        for (k, v) in &self.string_data {
            out.insert(k.clone(), v.clone());
        }
        out
    }

    /// Loads `KEY=VALUE` entries from `env_file` (if configured), then overlays `data` and `string_data`.
    pub fn try_merged_data(&self) -> Result<BTreeMap<String, String>> {
        let mut out = BTreeMap::new();
        if let Some(env_path) = self.env_file.as_deref().filter(|s| !s.trim().is_empty()) {
            let raw = fs::read_to_string(env_path).with_context(|| {
                format!(
                    "failed to read Secret '{}/{}' envFile '{}'",
                    self.metadata.effective_namespace(),
                    self.metadata.name,
                    env_path
                )
            })?;
            out.extend(parse_dotenv_str(&raw));
        }
        for (k, v) in &self.data {
            out.insert(k.clone(), v.clone());
        }
        for (k, v) in &self.string_data {
            out.insert(k.clone(), v.clone());
        }
        Ok(out)
    }

    pub fn merged_data(&self) -> BTreeMap<String, String> {
        let mut out = BTreeMap::new();
        if let Some(env_path) = self.env_file.as_deref().filter(|s| !s.trim().is_empty()) {
            if let Ok(raw) = fs::read_to_string(env_path) {
                out.extend(parse_dotenv_str(&raw));
            }
        }
        for (k, v) in &self.data {
            out.insert(k.clone(), v.clone());
        }
        for (k, v) in &self.string_data {
            out.insert(k.clone(), v.clone());
        }
        out
    }
}

pub fn parse_dotenv_str(raw: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for raw_line in raw.lines() {
        let trimmed = raw_line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let line = trimmed
            .strip_prefix("export ")
            .map(str::trim_start)
            .unwrap_or(trimmed);
        let Some((raw_key, raw_val)) = line.split_once('=') else {
            continue;
        };
        let key = raw_key.trim();
        if key.is_empty() {
            continue;
        }
        let val_trimmed = raw_val.trim();
        let parsed_val =
            if val_trimmed.len() >= 2 && val_trimmed.starts_with('"') && val_trimmed.ends_with('"')
            {
                unescape_double_quoted(&val_trimmed[1..val_trimmed.len() - 1])
            } else if val_trimmed.len() >= 2
                && val_trimmed.starts_with('\'')
                && val_trimmed.ends_with('\'')
            {
                val_trimmed[1..val_trimmed.len() - 1].to_string()
            } else if let Some((before_comment, _)) = val_trimmed.split_once(" #") {
                before_comment.trim_end().to_string()
            } else {
                val_trimmed.to_string()
            };
        map.insert(key.to_string(), parsed_val);
    }
    map
}

fn unescape_double_quoted(inner: &str) -> String {
    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars();
    while let Some(c) = chars.next() {
        if c == '\\' {
            match chars.next() {
                Some('n') => out.push('\n'),
                Some('r') => out.push('\r'),
                Some('t') => out.push('\t'),
                Some('"') => out.push('"'),
                Some('\\') => out.push('\\'),
                Some(other) => {
                    out.push('\\');
                    out.push(other);
                }
                None => out.push('\\'),
            }
        } else {
            out.push(c);
        }
    }
    out
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct NameRef {
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct KeyRef {
    pub name: String,
    pub key: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct EnvFromSource {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_map_ref: Option<NameRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_ref: Option<NameRef>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct EnvVarSource {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_map_key_ref: Option<KeyRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_key_ref: Option<KeyRef>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct EnvVar {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value_from: Option<EnvVarSource>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct HttpGetAction {
    pub path: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProbeSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http_get: Option<HttpGetAction>,
}

fn is_false(b: &bool) -> bool {
    !*b
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct UnionidSpec {
    pub db_path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub migrations_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queries_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_token_env: Option<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub read_only: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ExecSpec {
    pub command: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub args: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct StatefulSetSpec {
    #[serde(default = "default_stateful_runtime")]
    pub runtime: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replicas: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wasm: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_command: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub build_command: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub working_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub env: Vec<EnvVar>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub env_from: Vec<EnvFromSource>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub upstreams: Vec<UpstreamSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unionid: Option<UnionidSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exec: Option<ExecSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub readiness_probe: Option<ProbeSpec>,
}

impl StatefulSetSpec {
    pub fn effective_replicas(&self) -> u32 {
        self.replicas.unwrap_or(1)
    }
}

fn default_stateful_runtime() -> String {
    "unionid".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StatefulSetResource {
    pub api_version: String,
    pub metadata: ObjectMeta,
    pub spec: StatefulSetSpec,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct UpstreamSpec {
    pub name: String,
    pub service: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DeploymentSpec {
    #[serde(default = "default_deployment_runtime")]
    pub runtime: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replicas: Option<u32>,
    pub wasm: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_command: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub working_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub build_command: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub env: Vec<EnvVar>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub env_from: Vec<EnvFromSource>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub upstreams: Vec<UpstreamSpec>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_outbound_hosts: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub readiness_probe: Option<ProbeSpec>,
}

impl DeploymentSpec {
    pub fn effective_replicas(&self) -> u32 {
        self.replicas.unwrap_or(1)
    }
}

fn default_deployment_runtime() -> String {
    "spin".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeploymentResource {
    pub api_version: String,
    pub metadata: ObjectMeta,
    pub spec: DeploymentSpec,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ServicePortSpec {
    pub port: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ServiceSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workload: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub selector: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ports: Vec<ServicePortSpec>,
}

impl ServiceSpec {
    pub fn logical_port(&self) -> u16 {
        self.port
            .or_else(|| self.ports.first().map(|p| p.port))
            .unwrap_or(80)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServiceResource {
    pub api_version: String,
    pub metadata: ObjectMeta,
    pub spec: ServiceSpec,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct IngressServicePort {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub number: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct IngressServiceBackend {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<IngressServicePort>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct IngressBackend {
    pub service: IngressServiceBackend,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct IngressHttpPath {
    #[serde(default = "default_slash_path")]
    pub path: String,
    #[serde(default = "default_prefix_path_type")]
    pub path_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backend: Option<IngressBackend>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub static_dir: Option<String>,
}

fn default_slash_path() -> String {
    "/".to_string()
}

fn default_prefix_path_type() -> String {
    "Prefix".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct IngressHttpRuleValue {
    pub paths: Vec<IngressHttpPath>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct IngressRule {
    pub host: String,
    pub http: IngressHttpRuleValue,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct IngressSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ingress_class_name: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rules: Vec<IngressRule>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IngressResource {
    pub api_version: String,
    pub metadata: ObjectMeta,
    pub spec: IngressSpec,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(untagged)]
pub enum HeaderValueSpec {
    Literal(String),
    SecretRef {
        #[serde(rename = "secretKeyRef")]
        secret_key_ref: KeyRef,
    },
    ConfigMapRef {
        #[serde(rename = "configMapKeyRef")]
        config_map_key_ref: KeyRef,
    },
    ValueFrom {
        #[serde(rename = "valueFrom")]
        value_from: EnvVarSource,
    },
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HeaderListItem {
    name: String,
    #[serde(default)]
    value: Option<String>,
    #[serde(default)]
    secret_key_ref: Option<KeyRef>,
    #[serde(default)]
    config_map_key_ref: Option<KeyRef>,
    #[serde(default)]
    value_from: Option<EnvVarSource>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum RawHeaders {
    Map(BTreeMap<String, HeaderValueSpec>),
    List(Vec<HeaderListItem>),
}

fn deserialize_cron_headers<'de, D>(
    deserializer: D,
) -> std::result::Result<BTreeMap<String, HeaderValueSpec>, D::Error>
where
    D: Deserializer<'de>,
{
    let raw = Option::<RawHeaders>::deserialize(deserializer)?;
    let mut out = BTreeMap::new();
    match raw {
        None => {}
        Some(RawHeaders::Map(m)) => out = m,
        Some(RawHeaders::List(items)) => {
            for item in items {
                let spec = if let Some(v) = item.value {
                    HeaderValueSpec::Literal(v)
                } else if let Some(sk) = item.secret_key_ref {
                    HeaderValueSpec::SecretRef { secret_key_ref: sk }
                } else if let Some(cm) = item.config_map_key_ref {
                    HeaderValueSpec::ConfigMapRef {
                        config_map_key_ref: cm,
                    }
                } else if let Some(vf) = item.value_from {
                    HeaderValueSpec::ValueFrom { value_from: vf }
                } else {
                    return Err(serde::de::Error::custom(format!(
                        "CronJob header '{}' requires value, secretKeyRef, configMapKeyRef, or valueFrom",
                        item.name
                    )));
                };
                out.insert(item.name, spec);
            }
        }
    }
    Ok(out)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct HttpTriggerSpec {
    pub service: String,
    #[serde(default = "default_post_method")]
    pub method: String,
    #[serde(default = "default_slash_path")]
    pub path: String,
    #[serde(
        default,
        deserialize_with = "deserialize_cron_headers",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub headers: BTreeMap<String, HeaderValueSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
}

fn default_post_method() -> String {
    "POST".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct JobTemplateInnerSpec {
    pub http_trigger: HttpTriggerSpec,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct JobTemplateSpec {
    pub spec: JobTemplateInnerSpec,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CronJobSpec {
    pub schedule: String,
    #[serde(default)]
    pub suspend: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http_trigger: Option<HttpTriggerSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_template: Option<JobTemplateSpec>,
}

impl CronJobSpec {
    pub fn effective_trigger(&self) -> Result<&HttpTriggerSpec> {
        if let Some(t) = &self.http_trigger {
            return Ok(t);
        }
        if let Some(jt) = &self.job_template {
            return Ok(&jt.spec.http_trigger);
        }
        bail!(
            "CronJob spec must define either spec.httpTrigger or spec.jobTemplate.spec.httpTrigger"
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CronJobResource {
    pub api_version: String,
    pub metadata: ObjectMeta,
    pub spec: CronJobSpec,
}

// ============================================================================
// Persisted Cluster State
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NamespaceState {
    pub name: String,
    pub created_at: String,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    #[serde(default)]
    pub annotations: BTreeMap<String, String>,
    #[serde(default)]
    pub applied_from_path: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatefulSetState {
    pub resource: StatefulSetResource,
    pub port: u16,
    pub pid: Option<u32>,
    pub status: String,
    pub fingerprint: String,
    pub restarts: u32,
    #[serde(default)]
    pub consecutive_failures: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_retry_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_started_at_ms: Option<i64>,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default)]
    pub applied_from_path: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeploymentState {
    pub resource: DeploymentResource,
    pub port: u16,
    pub pid: Option<u32>,
    pub status: String,
    pub wasm_sha256: String,
    pub fingerprint: String,
    pub resolved_upstreams: String,
    pub restarts: u32,
    #[serde(default)]
    pub consecutive_failures: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_retry_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_started_at_ms: Option<i64>,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default)]
    pub applied_from_path: Option<String>,
}

pub const HEALTHY_UPTIME_RESET_MS: i64 = 60_000;

/// Exponential CrashLoopBackOff delay in seconds: `1s, 2s, 4s, 8s, 16s, 32s, 64s, 128s, 256s, 300s`.
pub fn compute_crash_backoff_secs(consecutive_failures: u32) -> u64 {
    if consecutive_failures == 0 {
        return 0;
    }
    let exp = (consecutive_failures - 1).min(9);
    (1u64 << exp).min(300)
}

/// Computes `(new_consecutive_failures, backoff_delay_secs, next_retry_at_ms)` when a running
/// child exits unexpectedly. Resets `consecutive_failures` to `1` if the process ran healthily
/// for at least 60 seconds prior to exiting.
pub fn next_crash_backoff_state(
    prev_consecutive_failures: u32,
    ran_duration_ms: Option<i64>,
    now_ms: i64,
) -> (u32, u64, i64) {
    let new_failures = if ran_duration_ms
        .map(|d| d >= HEALTHY_UPTIME_RESET_MS)
        .unwrap_or(false)
    {
        1
    } else {
        prev_consecutive_failures.saturating_add(1)
    };
    let delay_secs = compute_crash_backoff_secs(new_failures);
    let next_retry_at_ms = now_ms + (delay_secs as i64) * 1000;
    (new_failures, delay_secs, next_retry_at_ms)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServiceState {
    pub resource: ServiceResource,
    pub target_kind: String,
    pub target_workload: String,
    pub target_port: u16,
    pub created_at: String,
    #[serde(default)]
    pub applied_from_path: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngressState {
    pub resource: IngressResource,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default)]
    pub applied_from_path: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CronJobState {
    pub resource: CronJobResource,
    pub created_at: String,
    pub last_schedule_time: Option<String>,
    pub last_status: Option<String>,
    pub run_count: u64,
    #[serde(default)]
    pub applied_from_path: Option<String>,
}

fn default_console_host() -> String {
    DEFAULT_CONSOLE_HOST.to_string()
}

fn default_console_port() -> u16 {
    DEFAULT_CONSOLE_PORT
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterState {
    pub gateway_port: u16,
    #[serde(default = "default_console_host")]
    pub console_host: String,
    #[serde(default = "default_console_port")]
    pub console_port: u16,
    pub caddy_admin_addr: String,
    pub caddy_pid: Option<u32>,
    pub started_at: String,
    pub namespaces: BTreeMap<String, NamespaceState>,
    pub config_maps: BTreeMap<String, ConfigMapResource>,
    pub secrets: BTreeMap<String, SecretResource>,
    pub stateful_sets: BTreeMap<String, StatefulSetState>,
    pub deployments: BTreeMap<String, DeploymentState>,
    pub services: BTreeMap<String, ServiceState>,
    pub ingresses: BTreeMap<String, IngressState>,
    pub cron_jobs: BTreeMap<String, CronJobState>,
    #[serde(default)]
    pub config_map_sources: BTreeMap<String, String>,
    #[serde(default)]
    pub secret_sources: BTreeMap<String, String>,
}

impl Default for ClusterState {
    fn default() -> Self {
        let now = now_rfc3339();
        let mut namespaces = BTreeMap::new();
        namespaces.insert(
            DEFAULT_NAMESPACE.to_string(),
            NamespaceState {
                name: DEFAULT_NAMESPACE.to_string(),
                created_at: now.clone(),
                labels: BTreeMap::new(),
                annotations: BTreeMap::new(),
                applied_from_path: None,
            },
        );
        Self {
            gateway_port: DEFAULT_GATEWAY_PORT,
            console_host: DEFAULT_CONSOLE_HOST.to_string(),
            console_port: DEFAULT_CONSOLE_PORT,
            caddy_admin_addr: std::env::var("WK3S_CADDY_ADMIN_ADDR")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| DEFAULT_CADDY_ADMIN_ADDR.to_string()),
            caddy_pid: None,
            started_at: now,
            namespaces,
            config_maps: BTreeMap::new(),
            secrets: BTreeMap::new(),
            stateful_sets: BTreeMap::new(),
            deployments: BTreeMap::new(),
            services: BTreeMap::new(),
            ingresses: BTreeMap::new(),
            cron_jobs: BTreeMap::new(),
            config_map_sources: BTreeMap::new(),
            secret_sources: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct ResolvedServiceTarget {
    pub service_key: String,
    pub target_kind: String,
    pub target_workload: String,
    pub target_port: u16,
    pub desired_replicas: u32,
}

impl ClusterState {
    pub fn ensure_namespace(&mut self, ns: &str) {
        if !self.namespaces.contains_key(ns) {
            self.namespaces.insert(
                ns.to_string(),
                NamespaceState {
                    name: ns.to_string(),
                    created_at: now_rfc3339(),
                    labels: BTreeMap::new(),
                    annotations: BTreeMap::new(),
                    applied_from_path: None,
                },
            );
        }
    }

    pub fn record_namespace_source(&mut self, ns: &str, source_path: Option<&str>) {
        self.ensure_namespace(ns);
        if let Some(src) = source_path {
            if let Some(entry) = self.namespaces.get_mut(ns) {
                entry.applied_from_path = Some(src.to_string());
            }
        }
    }

    pub fn namespace_has_resources(&self, ns: &str) -> bool {
        self.deployments.keys().any(|k| split_ns_key(k).0 == ns)
            || self.stateful_sets.keys().any(|k| split_ns_key(k).0 == ns)
            || self.services.keys().any(|k| split_ns_key(k).0 == ns)
            || self.ingresses.keys().any(|k| split_ns_key(k).0 == ns)
            || self.cron_jobs.keys().any(|k| split_ns_key(k).0 == ns)
            || self.config_maps.keys().any(|k| split_ns_key(k).0 == ns)
            || self.secrets.keys().any(|k| split_ns_key(k).0 == ns)
    }

    pub fn active_namespaces(&self) -> Vec<String> {
        let mut out = BTreeSet::new();
        for ns in self.namespaces.keys() {
            if ns != DEFAULT_NAMESPACE || self.namespace_has_resources(ns) {
                out.insert(ns.clone());
            }
        }
        out.into_iter().collect()
    }

    pub fn used_ports(&self) -> BTreeSet<u16> {
        let mut set = BTreeSet::new();
        set.insert(self.gateway_port);
        set.insert(self.console_port);
        for sts in self.stateful_sets.values() {
            set.insert(sts.port);
        }
        for dep in self.deployments.values() {
            set.insert(dep.port);
        }
        set
    }

    pub fn resolve_env(
        &self,
        namespace: &str,
        env_from: &[EnvFromSource],
        env: &[EnvVar],
    ) -> Result<BTreeMap<String, String>> {
        let mut resolved = BTreeMap::new();
        for src in env_from {
            if let Some(cm_ref) = &src.config_map_ref {
                let key = ns_key(namespace, &cm_ref.name);
                let cm = self.config_maps.get(&key).with_context(|| {
                    format!(
                        "ConfigMap '{}' not found in namespace '{}'",
                        cm_ref.name, namespace
                    )
                })?;
                resolved.extend(cm.merged_data());
            }
            if let Some(sec_ref) = &src.secret_ref {
                let key = ns_key(namespace, &sec_ref.name);
                let sec = self.secrets.get(&key).with_context(|| {
                    format!(
                        "Secret '{}' not found in namespace '{}'",
                        sec_ref.name, namespace
                    )
                })?;
                resolved.extend(sec.try_merged_data()?);
            }
        }

        for item in env {
            if let Some(val) = &item.value {
                resolved.insert(item.name.clone(), val.clone());
            } else if let Some(vf) = &item.value_from {
                let val = self.resolve_env_var_source(namespace, vf)?;
                resolved.insert(item.name.clone(), val);
            }
        }
        Ok(resolved)
    }

    pub fn resolve_env_var_source(&self, namespace: &str, vf: &EnvVarSource) -> Result<String> {
        if let Some(cm_key) = &vf.config_map_key_ref {
            let key = ns_key(namespace, &cm_key.name);
            let cm = self.config_maps.get(&key).with_context(|| {
                format!(
                    "ConfigMap '{}' not found in namespace '{}'",
                    cm_key.name, namespace
                )
            })?;
            return cm.merged_data().get(&cm_key.key).cloned().with_context(|| {
                format!(
                    "key '{}' not found in ConfigMap '{}/{}'",
                    cm_key.key, namespace, cm_key.name
                )
            });
        }
        if let Some(sec_key) = &vf.secret_key_ref {
            let key = ns_key(namespace, &sec_key.name);
            let sec = self.secrets.get(&key).with_context(|| {
                format!(
                    "Secret '{}' not found in namespace '{}'",
                    sec_key.name, namespace
                )
            })?;
            return sec
                .try_merged_data()?
                .get(&sec_key.key)
                .cloned()
                .with_context(|| {
                    format!(
                        "key '{}' not found in Secret '{}/{}'",
                        sec_key.key, namespace, sec_key.name
                    )
                });
        }
        bail!("valueFrom must specify configMapKeyRef or secretKeyRef")
    }

    pub fn resolve_header_value(&self, namespace: &str, spec: &HeaderValueSpec) -> Result<String> {
        match spec {
            HeaderValueSpec::Literal(v) => Ok(v.clone()),
            HeaderValueSpec::SecretRef { secret_key_ref } => self.resolve_env_var_source(
                namespace,
                &EnvVarSource {
                    config_map_key_ref: None,
                    secret_key_ref: Some(secret_key_ref.clone()),
                },
            ),
            HeaderValueSpec::ConfigMapRef { config_map_key_ref } => self.resolve_env_var_source(
                namespace,
                &EnvVarSource {
                    config_map_key_ref: Some(config_map_key_ref.clone()),
                    secret_key_ref: None,
                },
            ),
            HeaderValueSpec::ValueFrom { value_from } => {
                self.resolve_env_var_source(namespace, value_from)
            }
        }
    }

    /// Resolve a service reference (`"svc"`, `"ns/svc"`, `"svc.ns"`, `"svc.ns.svc"`,
    /// or `"svc.ns.svc.cluster.local"`) to its target workload loopback port.
    pub fn resolve_service_target_port(
        &self,
        default_ns: &str,
        service_ref: &str,
    ) -> Result<(String, u16)> {
        let details = self.resolve_service_target(default_ns, service_ref)?;
        Ok((details.service_key, details.target_port))
    }

    pub fn resolve_service_target(
        &self,
        default_ns: &str,
        service_ref: &str,
    ) -> Result<ResolvedServiceTarget> {
        let (ns, svc_name) = parse_service_reference(default_ns, service_ref);
        let key = ns_key(&ns, &svc_name);
        if let Some(svc) = self.services.get(&key) {
            let w_key = ns_key(&ns, &svc.target_workload);
            let desired_replicas = if svc.target_kind == "StatefulSet" {
                self.stateful_sets
                    .get(&w_key)
                    .map(|s| s.resource.spec.effective_replicas())
                    .unwrap_or(1)
            } else {
                self.deployments
                    .get(&w_key)
                    .map(|d| d.resource.spec.effective_replicas())
                    .unwrap_or(1)
            };
            return Ok(ResolvedServiceTarget {
                service_key: key,
                target_kind: svc.target_kind.clone(),
                target_workload: svc.target_workload.clone(),
                target_port: svc.target_port,
                desired_replicas,
            });
        }
        bail!(
            "Service '{}' not found (looked up '{}/{}')",
            service_ref,
            ns,
            svc_name
        )
    }

    pub fn resolve_deployment_upstreams(
        &self,
        namespace: &str,
        upstreams: &[UpstreamSpec],
        extra_allowed_hosts: &[String],
    ) -> Result<(String, Vec<String>)> {
        let mut pairs = Vec::new();
        let mut allowed_set = BTreeSet::new();

        for up in upstreams {
            let (_svc_key, port) = self.resolve_service_target_port(namespace, &up.service)?;
            let url = format!("http://127.0.0.1:{}", port);
            pairs.push(format!("{}={}", up.name.trim(), url));
            allowed_set.insert(url);
        }
        for host in extra_allowed_hosts {
            let trimmed = host.trim();
            if !trimmed.is_empty() {
                allowed_set.insert(trimmed.to_string());
            }
        }

        Ok((pairs.join(","), allowed_set.into_iter().collect()))
    }

    pub fn find_workload_for_service(
        &self,
        namespace: &str,
        spec: &ServiceSpec,
    ) -> Result<(String, String, u16)> {
        let candidate = spec
            .workload
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| spec.selector.get("app").map(|s| s.as_str()));

        if let Some(name) = candidate {
            let key = ns_key(namespace, name);
            if let Some(dep) = self.deployments.get(&key) {
                return Ok(("Deployment".to_string(), name.to_string(), dep.port));
            }
            if let Some(sts) = self.stateful_sets.get(&key) {
                return Ok(("StatefulSet".to_string(), name.to_string(), sts.port));
            }
        }

        if !spec.selector.is_empty() {
            for dep in self.deployments.values() {
                if dep.resource.metadata.effective_namespace() == namespace
                    && labels_match(&spec.selector, &dep.resource.metadata)
                {
                    return Ok((
                        "Deployment".to_string(),
                        dep.resource.metadata.name.clone(),
                        dep.port,
                    ));
                }
            }
            for sts in self.stateful_sets.values() {
                if sts.resource.metadata.effective_namespace() == namespace
                    && labels_match(&spec.selector, &sts.resource.metadata)
                {
                    return Ok((
                        "StatefulSet".to_string(),
                        sts.resource.metadata.name.clone(),
                        sts.port,
                    ));
                }
            }
        }

        bail!(
            "Service in namespace '{}' could not resolve target workload (workload={:?}, selector={:?})",
            namespace,
            spec.workload,
            spec.selector
        )
    }
}

fn labels_match(selector: &BTreeMap<String, String>, meta: &ObjectMeta) -> bool {
    selector.iter().all(|(k, v)| {
        meta.labels.get(k).map(|lv| lv == v).unwrap_or(false) || (k == "app" && meta.name == *v)
    })
}

pub fn parse_service_reference(default_ns: &str, raw: &str) -> (String, String) {
    let trimmed = raw.trim();
    if let Some((ns, svc)) = trimmed.split_once('/') {
        return (ns.trim().to_string(), svc.trim().to_string());
    }
    let dot_parts: Vec<&str> = trimmed.split('.').collect();
    if dot_parts.len() >= 2 {
        return (dot_parts[1].to_string(), dot_parts[0].to_string());
    }
    (default_ns.to_string(), trimmed.to_string())
}

// ============================================================================
// Spin Manifest Generation
// ============================================================================

pub fn render_spin_toml(
    namespace: &str,
    name: &str,
    wasm_path: &str,
    allowed_outbound_hosts: &[String],
    env: &BTreeMap<String, String>,
) -> String {
    let app_name = sanitize_spin_name(&format!("{}-{}", namespace, name));
    let hosts_toml = allowed_outbound_hosts
        .iter()
        .map(|h| toml_quote(h))
        .collect::<Vec<_>>()
        .join(", ");

    let mut out = String::new();
    out.push_str("spin_manifest_version = 2\n\n");
    out.push_str("[application]\n");
    out.push_str(&format!("name = {}\n", toml_quote(&app_name)));
    out.push_str("version = \"0.1.0\"\n");
    out.push_str("description = \"Managed declaratively by wk3s\"\n\n");
    out.push_str("[[trigger.http]]\n");
    out.push_str("route = \"/...\"\n");
    out.push_str("component = \"app\"\n\n");
    out.push_str("[component.app]\n");
    out.push_str(&format!("source = {}\n", toml_quote(wasm_path)));
    out.push_str(&format!("allowed_outbound_hosts = [{}]\n", hosts_toml));

    if !env.is_empty() {
        out.push_str("\n[component.app.environment]\n");
        for (k, v) in env {
            out.push_str(&format!("{} = {}\n", toml_key(k), toml_quote(v)));
        }
    }
    out
}

fn sanitize_spin_name(raw: &str) -> String {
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

fn toml_key(k: &str) -> String {
    if !k.is_empty()
        && k.chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        k.to_string()
    } else {
        toml_quote(k)
    }
}

fn toml_quote(s: &str) -> String {
    let mut escaped = String::with_capacity(s.len() + 2);
    escaped.push('"');
    for ch in s.chars() {
        match ch {
            '\\' => escaped.push_str("\\\\"),
            '"' => escaped.push_str("\\\""),
            '\n' => escaped.push_str("\\n"),
            '\r' => escaped.push_str("\\r"),
            '\t' => escaped.push_str("\\t"),
            c => escaped.push(c),
        }
    }
    escaped.push('"');
    escaped
}

// ============================================================================
// Multi-Document YAML Manifest Loading & Canonical Path Resolution
// ============================================================================

pub fn load_manifests_from_path(path: &Path) -> Result<Vec<ManifestResource>> {
    Ok(load_manifests_from_path_with_sources(path)?
        .into_iter()
        .map(|p| p.resource)
        .collect())
}

pub fn load_manifests_from_path_with_sources(path: &Path) -> Result<Vec<ProvenancedResource>> {
    if !path.exists() {
        bail!("manifest path '{}' does not exist", path.display());
    }
    if path.is_dir() {
        let mut files = Vec::new();
        collect_yaml_files(path, &mut files)?;
        files.sort();
        if files.is_empty() {
            bail!(
                "no .yaml or .yml files found in directory '{}'",
                path.display()
            );
        }
        let mut all = Vec::new();
        for file in files {
            all.extend(load_manifest_file_with_source(&file)?);
        }
        return Ok(all);
    }
    load_manifest_file_with_source(path)
}

pub fn list_manifest_yaml_files(dir: &Path) -> Result<Vec<PathBuf>> {
    if !dir.exists() {
        return Ok(Vec::new());
    }
    let mut files = Vec::new();
    collect_yaml_files(dir, &mut files)?;
    files.sort();
    Ok(files)
}

fn collect_yaml_files(dir: &Path, out: &mut Vec<PathBuf>) -> Result<()> {
    for entry in fs::read_dir(dir)
        .with_context(|| format!("failed to read directory '{}'", dir.display()))?
    {
        let entry = entry?;
        let p = entry.path();
        if p.is_dir() {
            collect_yaml_files(&p, out)?;
        } else if let Some(ext) = p.extension().and_then(|e| e.to_str()) {
            if ext.eq_ignore_ascii_case("yaml") || ext.eq_ignore_ascii_case("yml") {
                if p.file_name()
                    .and_then(|n| n.to_str())
                    .map(|n| n.eq_ignore_ascii_case("cluster.yaml"))
                    .unwrap_or(false)
                {
                    continue;
                }
                out.push(p);
            }
        }
    }
    Ok(())
}

pub fn load_manifest_file(file_path: &Path) -> Result<Vec<ManifestResource>> {
    Ok(load_manifest_file_with_source(file_path)?
        .into_iter()
        .map(|p| p.resource)
        .collect())
}

pub fn load_manifest_file_with_source(file_path: &Path) -> Result<Vec<ProvenancedResource>> {
    let raw = fs::read_to_string(file_path)
        .with_context(|| format!("failed to read manifest '{}'", file_path.display()))?;
    let canon_file = canonicalize_or_normalize(file_path)
        .to_string_lossy()
        .into_owned();
    let parent = file_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let parsed = parse_manifest_str(&raw, parent)
        .with_context(|| format!("failed while parsing '{}'", file_path.display()))?;
    Ok(parsed
        .into_iter()
        .map(|resource| ProvenancedResource {
            resource,
            source_path: Some(canon_file.clone()),
        })
        .collect())
}

pub fn parse_manifest_str(
    yaml_content: &str,
    manifest_parent_dir: &Path,
) -> Result<Vec<ManifestResource>> {
    let mut resources = Vec::new();

    for (idx, doc) in serde_yaml::Deserializer::from_str(yaml_content).enumerate() {
        let value = serde_yaml::Value::deserialize(doc)
            .with_context(|| format!("invalid YAML in document #{}", idx + 1))?;
        if value.is_null() {
            continue;
        }

        if let Ok(kind_only) = serde_yaml::from_value::<RawKindOnly>(value.clone()) {
            if kind_only.kind == "ClusterConfig" {
                continue;
            }
        }

        let header: RawHeaderEnvelope =
            serde_yaml::from_value(value.clone()).with_context(|| {
                format!(
                    "document #{}: missing apiVersion, kind, or metadata.name",
                    idx + 1
                )
            })?;
        validate_k8s_name(&header.metadata.name, &header.kind)?;

        let resource = match header.kind.as_str() {
            "Namespace" => {
                check_api_version(&header.kind, &header.api_version, &["v1"])?;
                let ns: NamespaceResource = serde_yaml::from_value(value)?;
                ManifestResource::Namespace(ns)
            }
            "ConfigMap" => {
                check_api_version(&header.kind, &header.api_version, &["v1"])?;
                let mut cm: ConfigMapResource = serde_yaml::from_value(value)?;
                normalize_metadata_namespace(&mut cm.metadata);
                ManifestResource::ConfigMap(cm)
            }
            "Secret" => {
                check_api_version(&header.kind, &header.api_version, &["v1"])?;
                let mut sec: SecretResource = serde_yaml::from_value(value)?;
                normalize_metadata_namespace(&mut sec.metadata);
                if let Some(raw_env_file) = sec.env_file.clone() {
                    if raw_env_file.trim().is_empty() {
                        bail!(
                            "Secret '{}/{}' envFile cannot be empty",
                            sec.metadata.effective_namespace(),
                            sec.metadata.name
                        );
                    }
                    sec.env_file = Some(
                        resolve_manifest_path(manifest_parent_dir, &raw_env_file)?
                            .to_string_lossy()
                            .into_owned(),
                    );
                }
                ManifestResource::Secret(sec)
            }
            "StatefulSet" => {
                check_api_version(
                    &header.kind,
                    &header.api_version,
                    &["apps/v1", "wk3s.calcit.org/v1alpha1"],
                )?;
                let mut sts: StatefulSetResource = serde_yaml::from_value(value)?;
                normalize_metadata_namespace(&mut sts.metadata);
                if sts.spec.effective_replicas() > 1 {
                    bail!(
                        "StatefulSet '{}/{}' supports replicas 0 or 1, got {}",
                        sts.metadata.effective_namespace(),
                        sts.metadata.name,
                        sts.spec.effective_replicas()
                    );
                }
                canonicalize_statefulset_paths(&mut sts.spec, manifest_parent_dir)?;
                ManifestResource::StatefulSet(sts)
            }
            "Deployment" => {
                check_api_version(
                    &header.kind,
                    &header.api_version,
                    &["apps/v1", "wk3s.calcit.org/v1alpha1"],
                )?;
                let mut dep: DeploymentResource = serde_yaml::from_value(value)?;
                normalize_metadata_namespace(&mut dep.metadata);
                if dep.spec.effective_replicas() > 1 {
                    bail!(
                        "Deployment '{}/{}' supports replicas 0 or 1, got {}",
                        dep.metadata.effective_namespace(),
                        dep.metadata.name,
                        dep.spec.effective_replicas()
                    );
                }
                canonicalize_deployment_paths(&mut dep.spec, manifest_parent_dir)?;
                ManifestResource::Deployment(dep)
            }
            "Service" => {
                check_api_version(&header.kind, &header.api_version, &["v1"])?;
                let mut svc: ServiceResource = serde_yaml::from_value(value)?;
                normalize_metadata_namespace(&mut svc.metadata);
                ManifestResource::Service(svc)
            }
            "Ingress" => {
                check_api_version(
                    &header.kind,
                    &header.api_version,
                    &["networking.k8s.io/v1", "wk3s.calcit.org/v1alpha1"],
                )?;
                let mut ing: IngressResource = serde_yaml::from_value(value)?;
                normalize_metadata_namespace(&mut ing.metadata);
                canonicalize_ingress_paths(&mut ing.spec, manifest_parent_dir)?;
                validate_ingress(&ing)?;
                ManifestResource::Ingress(ing)
            }
            "CronJob" => {
                check_api_version(
                    &header.kind,
                    &header.api_version,
                    &["batch/v1", "wk3s.calcit.org/v1alpha1"],
                )?;
                let mut cj: CronJobResource = serde_yaml::from_value(value)?;
                normalize_metadata_namespace(&mut cj.metadata);
                CronSchedule::parse(&cj.spec.schedule).with_context(|| {
                    format!(
                        "invalid CronJob schedule '{}' on {}/{}",
                        cj.spec.schedule,
                        cj.metadata.effective_namespace(),
                        cj.metadata.name
                    )
                })?;
                let _ = cj.spec.effective_trigger()?;
                ManifestResource::CronJob(cj)
            }
            other => bail!(
                "unsupported resource Kind '{}' in document #{}",
                other,
                idx + 1
            ),
        };

        resources.push(resource);
    }

    Ok(resources)
}

fn normalize_metadata_namespace(meta: &mut ObjectMeta) {
    let ns = meta.effective_namespace().to_string();
    meta.namespace = Some(ns);
}

pub fn validate_k8s_name(name: &str, kind: &str) -> Result<()> {
    let trimmed = name.trim();
    if trimmed.is_empty() {
        bail!("{} metadata.name cannot be empty", kind);
    }
    if trimmed.contains('/') || trimmed.contains(' ') {
        bail!(
            "{} metadata.name '{}' contains invalid characters",
            kind,
            name
        );
    }
    Ok(())
}

fn check_api_version(kind: &str, got: &str, allowed: &[&str]) -> Result<()> {
    if allowed.contains(&got) {
        return Ok(());
    }
    bail!(
        "unsupported apiVersion '{}' for Kind '{}' (expected one of: {})",
        got,
        kind,
        allowed.join(", ")
    )
}

pub fn validate_ingress(ing: &IngressResource) -> Result<()> {
    if ing.spec.rules.is_empty() {
        bail!(
            "Ingress '{}/{}' must specify at least one rule in spec.rules",
            ing.metadata.effective_namespace(),
            ing.metadata.name
        );
    }
    for rule in &ing.spec.rules {
        if rule.host.trim().is_empty() {
            bail!(
                "Ingress '{}/{}' contains a rule with an empty host",
                ing.metadata.effective_namespace(),
                ing.metadata.name
            );
        }
        for p in &rule.http.paths {
            match p.path_type.as_str() {
                "Prefix" | "Exact" | "ImplementationSpecific" => {}
                other => bail!(
                    "Ingress '{}/{}' has unsupported pathType '{}' (expected Prefix or Exact)",
                    ing.metadata.effective_namespace(),
                    ing.metadata.name,
                    other
                ),
            }
            let has_backend = p
                .backend
                .as_ref()
                .map(|b| !b.service.name.trim().is_empty())
                .unwrap_or(false);
            let has_static = p
                .static_dir
                .as_ref()
                .map(|s| !s.trim().is_empty())
                .unwrap_or(false);
            if !has_backend && !has_static {
                bail!(
                    "Ingress '{}/{}' path '{}' must specify either backend.service.name or staticDir",
                    ing.metadata.effective_namespace(),
                    ing.metadata.name,
                    p.path
                );
            }
            if has_backend && has_static {
                bail!(
                    "Ingress '{}/{}' path '{}' cannot specify both backend and staticDir",
                    ing.metadata.effective_namespace(),
                    ing.metadata.name,
                    p.path
                );
            }
        }
    }
    Ok(())
}

fn canonicalize_ingress_paths(spec: &mut IngressSpec, manifest_parent_dir: &Path) -> Result<()> {
    for rule in &mut spec.rules {
        for p in &mut rule.http.paths {
            if let Some(raw_static) = p.static_dir.clone() {
                if raw_static.trim().is_empty() {
                    bail!("Ingress staticDir cannot be empty");
                }
                p.static_dir = Some(
                    resolve_manifest_path(manifest_parent_dir, &raw_static)?
                        .to_string_lossy()
                        .into_owned(),
                );
            }
        }
    }
    Ok(())
}

fn canonicalize_statefulset_paths(
    spec: &mut StatefulSetSpec,
    manifest_parent_dir: &Path,
) -> Result<()> {
    let work_dir = match &spec.working_dir {
        Some(wd) => resolve_manifest_path(manifest_parent_dir, wd)?,
        None => resolve_manifest_path(manifest_parent_dir, ".")?,
    };
    spec.working_dir = Some(work_dir.to_string_lossy().into_owned());

    let rt = spec.runtime.trim().to_ascii_lowercase();
    if rt != "unionid" && rt != "exec" && rt != "calcit-realtime" {
        bail!(
            "unsupported StatefulSet runtime '{}' (expected 'unionid', 'exec', or 'calcit-realtime')",
            spec.runtime
        );
    }
    spec.runtime = rt;

    if let Some(u) = &mut spec.unionid {
        u.db_path = resolve_manifest_path(manifest_parent_dir, &u.db_path)?
            .to_string_lossy()
            .into_owned();
        if let Some(m) = &u.migrations_dir {
            u.migrations_dir = Some(
                resolve_manifest_path(manifest_parent_dir, m)?
                    .to_string_lossy()
                    .into_owned(),
            );
        }
        if let Some(q) = &u.queries_dir {
            u.queries_dir = Some(
                resolve_manifest_path(manifest_parent_dir, q)?
                    .to_string_lossy()
                    .into_owned(),
            );
        }
    } else if spec.runtime == "unionid" {
        bail!("StatefulSet with runtime: unionid requires spec.unionid configuration");
    }

    if spec.runtime == "exec" && spec.exec.is_none() {
        bail!("StatefulSet with runtime: exec requires spec.exec configuration");
    }

    if spec.runtime == "calcit-realtime" {
        let Some(raw_wasm) = spec.wasm.clone().filter(|s| !s.trim().is_empty()) else {
            bail!("StatefulSet with runtime: calcit-realtime requires spec.wasm");
        };
        spec.wasm = Some(
            resolve_manifest_path(manifest_parent_dir, &raw_wasm)?
                .to_string_lossy()
                .into_owned(),
        );
    } else if let Some(raw_wasm) = spec.wasm.clone().filter(|s| !s.trim().is_empty()) {
        spec.wasm = Some(
            resolve_manifest_path(manifest_parent_dir, &raw_wasm)?
                .to_string_lossy()
                .into_owned(),
        );
    }

    if let Some(raw_snap) = spec.snapshot_path.clone().filter(|s| !s.trim().is_empty()) {
        spec.snapshot_path = Some(
            resolve_manifest_path(manifest_parent_dir, &raw_snap)?
                .to_string_lossy()
                .into_owned(),
        );
    }
    Ok(())
}

fn canonicalize_deployment_paths(
    spec: &mut DeploymentSpec,
    manifest_parent_dir: &Path,
) -> Result<()> {
    let rt = spec.runtime.trim().to_ascii_lowercase();
    if rt != "spin" && rt != "wasmtime" && rt != "calcit-realtime" {
        bail!(
            "unsupported Deployment runtime '{}' (expected 'spin', 'wasmtime', or 'calcit-realtime')",
            spec.runtime
        );
    }
    spec.runtime = rt;

    let work_dir = match &spec.working_dir {
        Some(wd) => resolve_manifest_path(manifest_parent_dir, wd)?,
        None => resolve_manifest_path(manifest_parent_dir, ".")?,
    };
    spec.working_dir = Some(work_dir.to_string_lossy().into_owned());

    spec.wasm = resolve_manifest_path(manifest_parent_dir, &spec.wasm)?
        .to_string_lossy()
        .into_owned();

    if let Some(raw_snap) = spec.snapshot_path.clone().filter(|s| !s.trim().is_empty()) {
        spec.snapshot_path = Some(
            resolve_manifest_path(manifest_parent_dir, &raw_snap)?
                .to_string_lossy()
                .into_owned(),
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_multi_doc_yaml_and_resolves_relative_paths_and_upstreams() {
        let dir = tempfile::tempdir().unwrap();
        let k8s_dir = dir.path().join("k8s");
        fs::create_dir_all(&k8s_dir).unwrap();
        let canon_root = fs::canonicalize(dir.path()).unwrap();

        let yaml = r#"
apiVersion: v1
kind: Namespace
metadata:
  name: demo-stack
---
apiVersion: v1
kind: Secret
metadata:
  name: demo-secrets
  namespace: demo-stack
stringData:
  UNIONID_AUTH_TOKEN: secret-unid-token
  APP_CRON_SECRET: secret-cron-token
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: demo-config
  namespace: demo-stack
data:
  APP_ENV: dev
---
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: unionid-db
  namespace: demo-stack
spec:
  runtime: unionid
  replicas: 1
  envFrom:
    - secretRef:
        name: demo-secrets
  unionid:
    dbPath: ../data/cluster-app.redb
    migrationsDir: ../db/migrations
    queriesDir: ../db/queries
    authTokenEnv: UNIONID_AUTH_TOKEN
---
apiVersion: v1
kind: Service
metadata:
  name: unionid-db
  namespace: demo-stack
spec:
  workload: unionid-db
  port: 7879
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: demo-web
  namespace: demo-stack
spec:
  runtime: spin
  replicas: 0
  workingDir: ..
  wasm: ../build/app.wasm
  buildCommand: bash scripts/build-fullstack.sh
  env:
    - name: LOG_LEVEL
      value: info
  envFrom:
    - configMapRef:
        name: demo-config
    - secretRef:
        name: demo-secrets
  upstreams:
    - name: unionid
      service: unionid-db
  readinessProbe:
    httpGet:
      path: /health
---
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: demo-ingress
  namespace: demo-stack
spec:
  rules:
    - host: demo.wasi.localhost
      http:
        paths:
          - path: /
            pathType: Prefix
            backend:
              service:
                name: demo-web
---
apiVersion: batch/v1
kind: CronJob
metadata:
  name: sweep-expired
  namespace: demo-stack
spec:
  schedule: "@every 5s"
  httpTrigger:
    service: demo-web
    method: POST
    path: /_internal/cron/sweep-expired
    headers:
      X-Cron-Secret:
        secretKeyRef:
          name: demo-secrets
          key: APP_CRON_SECRET
"#;

        let resources = parse_manifest_str(yaml, &k8s_dir).expect("parse multi-doc manifest");
        assert_eq!(resources.len(), 8);

        let mut state = ClusterState::default();
        for res in &resources {
            match res {
                ManifestResource::Namespace(ns) => state.ensure_namespace(&ns.metadata.name),
                ManifestResource::ConfigMap(cm) => {
                    state.config_maps.insert(
                        ns_key(cm.metadata.effective_namespace(), &cm.metadata.name),
                        cm.clone(),
                    );
                }
                ManifestResource::Secret(sec) => {
                    state.secrets.insert(
                        ns_key(sec.metadata.effective_namespace(), &sec.metadata.name),
                        sec.clone(),
                    );
                }
                ManifestResource::StatefulSet(sts) => {
                    assert_eq!(sts.spec.effective_replicas(), 1);
                    let u = sts.spec.unionid.as_ref().unwrap();
                    assert_eq!(
                        u.db_path,
                        canon_root.join("data/cluster-app.redb").to_string_lossy()
                    );
                    assert_eq!(
                        u.migrations_dir.as_deref(),
                        Some(canon_root.join("db/migrations").to_string_lossy().as_ref())
                    );
                    state.stateful_sets.insert(
                        ns_key("demo-stack", &sts.metadata.name),
                        StatefulSetState {
                            resource: sts.clone(),
                            port: 31000,
                            pid: None,
                            status: "Running".to_string(),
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
                }
                ManifestResource::Service(svc) => {
                    state.services.insert(
                        ns_key("demo-stack", &svc.metadata.name),
                        ServiceState {
                            resource: svc.clone(),
                            target_kind: "StatefulSet".to_string(),
                            target_workload: "unionid-db".to_string(),
                            target_port: 31000,
                            created_at: now_rfc3339(),
                            applied_from_path: None,
                        },
                    );
                }
                ManifestResource::Deployment(dep) => {
                    assert_eq!(dep.spec.effective_replicas(), 0);
                    assert_eq!(
                        dep.spec.wasm,
                        canon_root.join("build/app.wasm").to_string_lossy()
                    );
                    assert_eq!(
                        dep.spec.working_dir.as_deref(),
                        Some(canon_root.to_string_lossy().as_ref())
                    );

                    let mut env = state
                        .resolve_env("demo-stack", &dep.spec.env_from, &dep.spec.env)
                        .unwrap();
                    assert_eq!(env.get("APP_ENV").map(String::as_str), Some("dev"));
                    assert_eq!(
                        env.get("UNIONID_AUTH_TOKEN").map(String::as_str),
                        Some("secret-unid-token")
                    );
                    assert_eq!(env.get("LOG_LEVEL").map(String::as_str), Some("info"));

                    let (upstream_str, allowed_hosts) = state
                        .resolve_deployment_upstreams(
                            "demo-stack",
                            &dep.spec.upstreams,
                            &dep.spec.allowed_outbound_hosts,
                        )
                        .unwrap();
                    assert_eq!(upstream_str, "unionid=http://127.0.0.1:31000");
                    assert_eq!(allowed_hosts, vec!["http://127.0.0.1:31000".to_string()]);

                    env.insert("CALCIT_HTTP_UPSTREAMS".to_string(), upstream_str);
                    let spin_toml = render_spin_toml(
                        "demo-stack",
                        "demo-web",
                        &dep.spec.wasm,
                        &allowed_hosts,
                        &env,
                    );
                    assert!(
                        spin_toml.contains("allowed_outbound_hosts = [\"http://127.0.0.1:31000\"]")
                    );
                    assert!(spin_toml
                        .contains("CALCIT_HTTP_UPSTREAMS = \"unionid=http://127.0.0.1:31000\""));
                }
                ManifestResource::CronJob(cj) => {
                    let trig = cj.spec.effective_trigger().unwrap();
                    let secret_hdr = state
                        .resolve_header_value(
                            "demo-stack",
                            trig.headers.get("X-Cron-Secret").unwrap(),
                        )
                        .unwrap();
                    assert_eq!(secret_hdr, "secret-cron-token");
                }
                ManifestResource::Ingress(_) => {}
            }
        }
    }

    #[test]
    fn parses_bundled_example_manifests() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"));
        let sample = load_manifest_file(&root.join("examples/sample-app.yaml"))
            .expect("parse examples/sample-app.yaml");
        assert_eq!(sample.len(), 4);

        let fullstack = load_manifest_file(&root.join("examples/fullstack-with-db-and-cron.yaml"))
            .expect("parse examples/fullstack-with-db-and-cron.yaml");
        assert_eq!(fullstack.len(), 9);
    }

    #[test]
    fn computes_crash_loop_backoff_timing_and_healthy_reset() {
        assert_eq!(compute_crash_backoff_secs(0), 0);
        assert_eq!(compute_crash_backoff_secs(1), 1);
        assert_eq!(compute_crash_backoff_secs(2), 2);
        assert_eq!(compute_crash_backoff_secs(3), 4);
        assert_eq!(compute_crash_backoff_secs(4), 8);
        assert_eq!(compute_crash_backoff_secs(5), 16);
        assert_eq!(compute_crash_backoff_secs(6), 32);
        assert_eq!(compute_crash_backoff_secs(7), 64);
        assert_eq!(compute_crash_backoff_secs(8), 128);
        assert_eq!(compute_crash_backoff_secs(9), 256);
        assert_eq!(compute_crash_backoff_secs(10), 300);
        assert_eq!(compute_crash_backoff_secs(50), 300);

        let now = 1_700_000_000_000i64;
        // Rapid crashes (< 60s) escalate consecutive_failures
        let (f1, d1, next1) = next_crash_backoff_state(0, Some(2_500), now);
        assert_eq!((f1, d1, next1), (1, 1, now + 1_000));
        let (f2, d2, next2) = next_crash_backoff_state(f1, Some(5_000), now);
        assert_eq!((f2, d2, next2), (2, 2, now + 2_000));
        let (f3, d3, next3) = next_crash_backoff_state(f2, Some(59_999), now);
        assert_eq!((f3, d3, next3), (3, 4, now + 4_000));

        // Healthy run >= 60s resets consecutive_failures back to 1 (1s delay)
        let (f_reset, d_reset, next_reset) = next_crash_backoff_state(6, Some(60_000), now);
        assert_eq!((f_reset, d_reset, next_reset), (1, 1, now + 1_000));
    }

    #[test]
    fn loads_secret_env_file_and_overlays_inline_data_and_parses_calcit_realtime() {
        let dir = tempfile::tempdir().unwrap();
        let env_path = dir.path().join("local-secrets.env");
        fs::write(
            &env_path,
            "# Local secrets file\n\nAPI_TOKEN=\"tok-from-env-file\"\nSHARED_KEY='env-shared'\nexport PLAIN_VAL=alpha123 # inline comment\n",
        )
        .unwrap();

        let yaml = r#"
apiVersion: v1
kind: Secret
metadata:
  name: rt-secrets
  namespace: realtime-demo
envFile: ./local-secrets.env
stringData:
  SHARED_KEY: inline-override
---
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: ws-hub
  namespace: realtime-demo
spec:
  runtime: calcit-realtime
  replicas: 1
  wasm: ./build/realtime.wasm
  snapshotPath: ./data/realtime-snapshot.edn
  hostCommand: calcit-wss --port {PORT}
  envFrom:
    - secretRef:
        name: rt-secrets
"#;
        let docs = parse_manifest_str(yaml, dir.path()).unwrap();
        assert_eq!(docs.len(), 2);

        let ManifestResource::Secret(sec) = &docs[0] else {
            panic!("expected Secret");
        };
        assert!(sec
            .env_file
            .as_ref()
            .unwrap()
            .ends_with("local-secrets.env"));
        // inline_data must NOT contain envFile keys
        assert_eq!(sec.inline_data().len(), 1);
        assert_eq!(
            sec.inline_data().get("SHARED_KEY").map(String::as_str),
            Some("inline-override")
        );

        let merged = sec.try_merged_data().unwrap();
        assert_eq!(
            merged.get("API_TOKEN").map(String::as_str),
            Some("tok-from-env-file")
        );
        assert_eq!(
            merged.get("SHARED_KEY").map(String::as_str),
            Some("inline-override")
        );
        assert_eq!(
            merged.get("PLAIN_VAL").map(String::as_str),
            Some("alpha123")
        );

        let ManifestResource::StatefulSet(sts) = &docs[1] else {
            panic!("expected StatefulSet");
        };
        assert_eq!(sts.spec.runtime, "calcit-realtime");
        assert!(sts
            .spec
            .wasm
            .as_ref()
            .unwrap()
            .ends_with("build/realtime.wasm"));
        assert!(sts
            .spec
            .snapshot_path
            .as_ref()
            .unwrap()
            .ends_with("data/realtime-snapshot.edn"));
    }
}
