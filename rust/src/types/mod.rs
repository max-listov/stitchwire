use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine;
use serde_json::Value;

use crate::error::{ClientErrorCode, DeliveryCertainty, WireClientError};

mod declarations;
mod events;
mod status;
mod streams;

pub use declarations::*;
pub use events::*;
pub use status::*;
pub use streams::*;

pub const LOCAL_API_VERSION: i64 = 7;
pub const SERVICE_TRACE_HEADER: &str = "x-stitchwire-trace-id";

pub const DOOR_PATH_STATUS: &str = "/wire/status";
pub const DOOR_PATH_CALL: &str = "/wire/call";
pub const DOOR_PATH_STREAM: &str = "/wire/stream";
pub const DOOR_PATH_PUBLISH: &str = "/wire/events/publish";
pub const DOOR_PATH_SUBSCRIBE: &str = "/wire/events/subscribe";
pub const DOOR_PATH_INVOKE_SERVICE: &str = "/wire/services/invoke";

pub const DOOR_MAX_REQUEST_BYTES: usize = 8 * 1024 * 1024;
pub const DOOR_MAX_RESPONSE_BYTES: usize = 52 * 1024 * 1024;
pub const DOOR_MAX_FRAME_BYTES: usize = 512 * 1024;
pub const MAX_EVENT_BYTES: usize = 256 * 1024;
pub const MAX_STREAM_CHUNK_BYTES: usize = 32 * 1024;
pub const MAX_STREAM_TOTAL_BYTES: u64 = 2 * 1024 * 1024 * 1024;
pub const MAX_STREAM_TIMEOUT_MS: u64 = 900_000;
pub const SERVICE_MAX_REQUEST_BYTES: usize = 1_048_576;
pub const SERVICE_MAX_RESPONSE_BYTES: usize = 1_048_576;
pub const SERVICE_MAX_TIMEOUT_MS: u64 = 30_000;
pub const SERVICE_MAX_INFLIGHT: u32 = 128;
pub const SERVICE_MAX_DECLARATION_BYTES: usize = 64 * 1024;
pub const SERVICE_MAX_DESCRIPTOR_BYTES: usize = 262_144;
pub const MAX_RETRY_AFTER_MS: u64 = 3_600_000;

/// Computes the door's JSON envelope ceiling for a raw payload of `payload_bytes`
/// (`jsonEnvelopeBytes` in `packages/contracts/src/protocol/json-bounds.ts`).
pub fn json_envelope_bytes(payload_bytes: usize) -> usize {
    payload_bytes.saturating_mul(6).saturating_add(4096)
}

pub(crate) fn is_valid_node_id(s: &str) -> bool {
    // Matches `SLUG_PATTERN = /^[a-z0-9][a-z0-9-]{0,31}$/` in `packages/contracts/src/protocol/identity.ts`.
    let bytes = s.as_bytes();
    if bytes.is_empty() || bytes.len() > 32 {
        return false;
    }
    let Some(&first) = bytes.first() else {
        return false;
    };
    if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        return false;
    }
    bytes
        .iter()
        .all(|&b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

pub(crate) fn is_valid_service_id(s: &str) -> bool {
    let bytes = s.as_bytes();
    if bytes.is_empty() || bytes.len() > 128 {
        return false;
    }
    let Some(&first) = bytes.first() else {
        return false;
    };
    if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        return false;
    }
    bytes.iter().all(|&b| {
        b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'.' || b == b'_' || b == b'-'
    })
}

pub(crate) fn is_valid_operation_id(s: &str) -> bool {
    let bytes = s.as_bytes();
    if bytes.is_empty() || bytes.len() > 64 {
        return false;
    }
    let Some(&first) = bytes.first() else {
        return false;
    };
    if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        return false;
    }
    bytes.iter().all(|&b| {
        b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'.' || b == b'_' || b == b'-'
    })
}

pub(crate) fn is_valid_revision(s: &str) -> bool {
    let bytes = s.as_bytes();
    if bytes.is_empty() || bytes.len() > 64 {
        return false;
    }
    let Some(&first) = bytes.first() else {
        return false;
    };
    if !first.is_ascii_alphanumeric() {
        return false;
    }
    bytes
        .iter()
        .all(|&b| b.is_ascii_alphanumeric() || b == b'.' || b == b'_' || b == b'-')
}

pub(crate) fn is_valid_topic_name(s: &str) -> bool {
    let bytes = s.as_bytes();
    if bytes.is_empty() || bytes.len() > 128 {
        return false;
    }
    let Some(&first) = bytes.first() else {
        return false;
    };
    if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        return false;
    }
    bytes.iter().all(|&b| {
        b.is_ascii_lowercase()
            || b.is_ascii_digit()
            || b == b'.'
            || b == b'_'
            || b == b':'
            || b == b'-'
    })
}

pub(crate) fn is_valid_owner_route_path(s: &str) -> bool {
    if !s.starts_with('/') || s.len() < 2 || s.len() > 256 || s.ends_with('/') {
        return false;
    }
    if !s
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'_' || b == b'/' || b == b'-')
    {
        return false;
    }
    for segment in s.split('/').skip(1) {
        if segment.is_empty() || segment == "." || segment == ".." {
            return false;
        }
    }
    true
}

pub(crate) fn is_valid_uuid(s: &str) -> bool {
    uuid::Uuid::parse_str(s).is_ok()
}

pub(crate) fn is_valid_country_code(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() == 2 && b.iter().all(u8::is_ascii_uppercase)
}

pub(crate) fn is_valid_json_document(s: &str) -> bool {
    serde_json::from_str::<Value>(s).is_ok()
}

/// Strict RFC 4648 base64 decoder matching TypeScript `decodeWireData`: zero whitespace, exact
/// padding, and decoded length equal to `expected_bytes`.
pub fn decode_strict_base64(data: &str, expected_bytes: usize) -> Result<Vec<u8>, WireClientError> {
    if !data.len().is_multiple_of(4) || data.bytes().any(|b| b.is_ascii_whitespace()) {
        return Err(WireClientError::new(
            ClientErrorCode::InvalidResponse,
            "Wire payload encoding or byte count is invalid",
            DeliveryCertainty::Unknown,
        ));
    }
    let decoded = BASE64_STANDARD.decode(data).map_err(|_| {
        WireClientError::new(
            ClientErrorCode::InvalidResponse,
            "Wire payload encoding or byte count is invalid",
            DeliveryCertainty::Unknown,
        )
    })?;
    if decoded.len() != expected_bytes {
        return Err(WireClientError::new(
            ClientErrorCode::InvalidResponse,
            "Wire payload encoding or byte count is invalid",
            DeliveryCertainty::Unknown,
        ));
    }
    Ok(decoded)
}

pub(crate) fn check_door_version(raw: &Value) -> Result<(), WireClientError> {
    if let Some(v) = raw.get("v").and_then(Value::as_i64) {
        if v != LOCAL_API_VERSION {
            return Err(WireClientError::new(
                ClientErrorCode::Version,
                "Unsupported local Wire door version",
                DeliveryCertainty::Unknown,
            )
            .with_actual_version(v));
        }
    }
    Ok(())
}

pub(crate) fn validate_refusal_fields(
    failure: &str,
    refusal: &str,
    retry_after_ms: Option<u64>,
    transport_cause: Option<&str>,
) -> Result<(), WireClientError> {
    let valid_failure = matches!(
        failure,
        "none" | "offline" | "denied" | "timeout" | "rejected" | "exec" | "transport" | "cancelled"
    );
    let valid_refusal = matches!(refusal, "none" | "policy" | "capacity" | "request");
    if !valid_failure || !valid_refusal {
        return Err(WireClientError::new(
            ClientErrorCode::InvalidResponse,
            "Invalid Wire failure or refusal code",
            DeliveryCertainty::Unknown,
        ));
    }
    if refusal != "none" && failure == "none" {
        return Err(WireClientError::new(
            ClientErrorCode::InvalidResponse,
            "a classified refusal cannot carry failure \"none\"",
            DeliveryCertainty::Unknown,
        ));
    }
    if let Some(ms) = retry_after_ms {
        if refusal != "capacity" || ms > MAX_RETRY_AFTER_MS {
            return Err(WireClientError::new(
                ClientErrorCode::InvalidResponse,
                "retryAfterMs belongs to a capacity refusal within bounds",
                DeliveryCertainty::Unknown,
            ));
        }
    }
    if let Some(tc) = transport_cause {
        let expected_failure = match tc {
            "no-connected-lane" | "presence-pending-timeout" | "lane-lost-after-dispatch" => {
                "transport"
            }
            "target-offline" => "offline",
            "acknowledgement-timeout" => "timeout",
            _ => {
                return Err(WireClientError::new(
                    ClientErrorCode::InvalidResponse,
                    "Unknown transportCause in Wire envelope",
                    DeliveryCertainty::Unknown,
                ));
            }
        };
        if failure != expected_failure {
            return Err(WireClientError::new(
                ClientErrorCode::InvalidResponse,
                format!("{tc} requires failure \"{expected_failure}\""),
                DeliveryCertainty::Unknown,
            ));
        }
    }
    Ok(())
}
