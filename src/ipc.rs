use serde::{Deserialize, Serialize};

use crate::model::{ClusterState, ProvenancedResource, ResourceRef};
use crate::sync::SyncStatusReport;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum DaemonRequest {
    Ping,
    GetState,
    GetSyncStatus,
    Apply {
        items: Vec<ProvenancedResource>,
        build: bool,
        restart: bool,
    },
    ScaleWorkload {
        namespace: String,
        kind: String,
        name: String,
        replicas: u32,
        auto_sync: bool,
    },
    SyncWriteback {
        namespace: Option<String>,
    },
    SyncReload {
        prune: bool,
        build: bool,
        restart: bool,
    },
    DeleteResources {
        targets: Vec<ResourceRef>,
    },
    DeleteNamespace {
        namespace: String,
    },
    ClusterDown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActionReport {
    pub lines: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum DaemonResponse {
    Pong {
        daemon_pid: u32,
        gateway_port: u16,
        #[serde(default)]
        console_port: u16,
    },
    State(Box<ClusterState>),
    SyncStatus(Box<SyncStatusReport>),
    Report(ActionReport),
    DownAck {
        lines: Vec<String>,
    },
    Error {
        message: String,
    },
}
