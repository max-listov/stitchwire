use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::{ClientErrorCode, DeliveryCertainty, WireClientError};

use super::{check_door_version, is_valid_country_code, LOCAL_API_VERSION};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LocalEventDeliveryCounts {
    pub accepted: u64,
    pub dropped: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DepartureInfo {
    pub at: String,
    pub reason: String,
    pub kind: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodePresence {
    pub node_id: String,
    pub online: bool,
    pub serves: bool,
    pub connections: u64,
    pub since: Option<String>,
    pub version: Option<String>,
    #[serde(default)]
    pub behind: Option<String>,
    #[serde(default)]
    pub version_seen_at: Option<String>,
    pub departure: Option<DepartureInfo>,
    #[serde(default)]
    pub zone: Option<String>,
    #[serde(default)]
    pub country: Option<String>,
    pub observing_since: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LaneFailure {
    pub at: String,
    pub reason: String,
    pub refused: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LaneStatus {
    pub id: String,
    pub url: String,
    pub connected: bool,
    pub serves: bool,
    pub nodes_visible: u64,
    pub presence: String,
    pub last_failure: Option<LaneFailure>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdmissionStatus {
    pub max_inflight: u64,
    pub max_calls_per_minute: u64,
    pub max_stream_producers: u64,
    pub max_stream_consumers: u64,
    pub max_stream_buffered_bytes: u64,
    pub max_event_subscriptions: u64,
    pub max_pending_publishes: u64,
    pub max_publishes_per_minute: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StatusResult {
    pub v: i64,
    pub node_id: String,
    pub connected: bool,
    pub lanes: Vec<LaneStatus>,
    pub serves: bool,
    pub version: String,
    pub admission: AdmissionStatus,
    pub nodes: Vec<NodePresence>,
}

/// Parsed `/wire/status` alongside the untouched raw JSON document.
#[derive(Debug, Clone)]
pub struct StatusResponse {
    pub parsed: StatusResult,
    pub raw: Value,
}

fn normalize_enum(value: &str, known: &[&str]) -> String {
    if known.contains(&value) {
        value.to_string()
    } else {
        "unrecognized".to_string()
    }
}

/// Forward-compatible `/wire/status` parser matching TypeScript `StatusResultSchema`.
pub fn parse_status_value(raw: Value) -> Result<StatusResponse, WireClientError> {
    check_door_version(&raw)?;
    let mut parsed: StatusResult = serde_json::from_value(raw.clone()).map_err(|err| {
        WireClientError::new(
            ClientErrorCode::InvalidResponse,
            format!("Invalid Wire status response: {err}"),
            DeliveryCertainty::Unknown,
        )
    })?;
    if parsed.v != LOCAL_API_VERSION {
        return Err(WireClientError::new(
            ClientErrorCode::Version,
            "Unsupported local Wire door version",
            DeliveryCertainty::Unknown,
        )
        .with_actual_version(parsed.v));
    }
    for lane in &mut parsed.lanes {
        lane.presence = normalize_enum(
            &lane.presence,
            &["ready", "pending", "unavailable", "disconnected"],
        );
    }
    for node in &mut parsed.nodes {
        if let Some(z) = node.zone.as_deref() {
            node.zone = Some(normalize_enum(z, &["inner", "outer"]));
        }
        if let Some(b) = node.behind.as_deref() {
            node.behind = Some(normalize_enum(b, &["patch", "minor", "major"]));
        }
        if let Some(dep) = &mut node.departure {
            dep.kind = normalize_enum(&dep.kind, &["announced", "lost", "broker-restart"]);
        }
        if let Some(country) = node.country.as_deref() {
            if !is_valid_country_code(country) {
                return Err(WireClientError::new(
                    ClientErrorCode::InvalidResponse,
                    format!("Invalid ISO 3166-1 country code: {country}"),
                    DeliveryCertainty::Unknown,
                ));
            }
        }
    }
    Ok(StatusResponse { parsed, raw })
}
