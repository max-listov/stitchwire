use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::{ClientErrorCode, DeliveryCertainty, WireClientError, WireFailureDelivery};

use super::{
    check_door_version, decode_strict_base64, is_valid_json_document, is_valid_node_id,
    is_valid_operation_id, is_valid_revision, is_valid_service_id, is_valid_uuid,
    validate_refusal_fields, LOCAL_API_VERSION, MAX_STREAM_CHUNK_BYTES, MAX_STREAM_TIMEOUT_MS,
    SERVICE_MAX_REQUEST_BYTES, SERVICE_MAX_RESPONSE_BYTES, SERVICE_MAX_TIMEOUT_MS,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StreamChunkFrame {
    pub v: i64,
    pub stream_id: String,
    pub from: String,
    pub seq: u64,
    pub channel: String,
    pub encoding: String,
    pub data: String,
    pub bytes: usize,
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StreamEndFrame {
    pub v: i64,
    pub stream_id: String,
    pub from: String,
    pub last_seq: i64,
    pub code: i64,
    pub reason: String,
    pub cursor: Option<String>,
    #[serde(default)]
    pub planned: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StreamErrorFrame {
    pub v: i64,
    pub stream_id: String,
    pub from: String,
    pub failure: String,
    pub refusal: String,
    pub retry_after_ms: Option<u64>,
    pub transport_cause: Option<String>,
    pub reason: String,
    pub detail: String,
    #[serde(default)]
    pub delivery: Option<WireFailureDelivery>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamItem {
    Chunk {
        frame: StreamChunkFrame,
        data: Vec<u8>,
    },
    End(StreamEndFrame),
    Error(StreamErrorFrame),
}

impl StreamItem {
    pub fn is_planned_end(&self) -> bool {
        matches!(self, Self::End(end) if end.planned == Some(true))
    }

    pub fn non_completed_reason(&self) -> Option<&str> {
        match self {
            Self::End(end) if end.reason != "completed" => Some(end.reason.as_str()),
            Self::Error(err) if err.reason != "completed" => Some(err.reason.as_str()),
            _ => None,
        }
    }
}

pub fn parse_stream_item_value(raw: Value) -> Result<StreamItem, WireClientError> {
    check_door_version(&raw)?;
    let Some(obj) = raw.as_object() else {
        return Err(WireClientError::new(
            ClientErrorCode::InvalidResponse,
            "Invalid Wire stream frame",
            DeliveryCertainty::Unknown,
        ));
    };
    if obj.contains_key("data") {
        let frame: StreamChunkFrame = serde_json::from_value(raw).map_err(|_| {
            WireClientError::new(
                ClientErrorCode::InvalidResponse,
                "Invalid Wire stream chunk frame",
                DeliveryCertainty::Unknown,
            )
        })?;
        if frame.encoding != "base64"
            || !matches!(frame.channel.as_str(), "stdout" | "stderr" | "data")
            || frame.bytes == 0
            || frame.bytes > MAX_STREAM_CHUNK_BYTES
            || !is_valid_uuid(&frame.stream_id)
            || !is_valid_node_id(&frame.from)
        {
            return Err(WireClientError::new(
                ClientErrorCode::InvalidResponse,
                "Invalid Wire stream chunk metadata",
                DeliveryCertainty::Unknown,
            ));
        }
        let data = decode_strict_base64(&frame.data, frame.bytes)?;
        return Ok(StreamItem::Chunk { frame, data });
    }
    if obj.contains_key("lastSeq") {
        let frame: StreamEndFrame = serde_json::from_value(raw).map_err(|_| {
            WireClientError::new(
                ClientErrorCode::InvalidResponse,
                "Invalid Wire stream end frame",
                DeliveryCertainty::Unknown,
            )
        })?;
        if !is_valid_uuid(&frame.stream_id) || !is_valid_node_id(&frame.from) {
            return Err(WireClientError::new(
                ClientErrorCode::InvalidResponse,
                "Invalid Wire stream end metadata",
                DeliveryCertainty::Unknown,
            ));
        }
        return Ok(StreamItem::End(frame));
    }
    let frame: StreamErrorFrame = serde_json::from_value(raw).map_err(|_| {
        WireClientError::new(
            ClientErrorCode::InvalidResponse,
            "Invalid Wire stream error frame",
            DeliveryCertainty::Unknown,
        )
    })?;
    if !is_valid_uuid(&frame.stream_id)
        || (frame.from != "broker" && !is_valid_node_id(&frame.from))
    {
        return Err(WireClientError::new(
            ClientErrorCode::InvalidResponse,
            "Invalid Wire stream error metadata",
            DeliveryCertainty::Unknown,
        ));
    }
    validate_refusal_fields(
        &frame.failure,
        &frame.refusal,
        frame.retry_after_ms,
        frame.transport_cause.as_deref(),
    )?;
    Ok(StreamItem::Error(frame))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServiceCallRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<String>,
    pub to: String,
    pub service: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub revision: Option<String>,
    pub operation: String,
    pub payload: String,
    pub timeout_ms: u64,
}

impl ServiceCallRequest {
    pub fn validate(&self) -> Result<(), WireClientError> {
        if !is_valid_node_id(&self.to)
            || !is_valid_service_id(&self.service)
            || !is_valid_operation_id(&self.operation)
        {
            return Err(WireClientError::new(
                ClientErrorCode::InvalidRequest,
                "Invalid target, service, or operation identifier",
                DeliveryCertainty::NotSent,
            ));
        }
        if let Some(rev) = &self.revision {
            if !is_valid_revision(rev) {
                return Err(WireClientError::new(
                    ClientErrorCode::InvalidRequest,
                    "Invalid service revision",
                    DeliveryCertainty::NotSent,
                ));
            }
        }
        if self.timeout_ms == 0 || self.timeout_ms > SERVICE_MAX_TIMEOUT_MS {
            return Err(WireClientError::new(
                ClientErrorCode::InvalidRequest,
                format!("timeout_ms must be 1..={SERVICE_MAX_TIMEOUT_MS}"),
                DeliveryCertainty::NotSent,
            ));
        }
        if self.payload.len() > SERVICE_MAX_REQUEST_BYTES || !is_valid_json_document(&self.payload)
        {
            return Err(WireClientError::new(
                ClientErrorCode::InvalidRequest,
                "payload must be one JSON document within SERVICE_MAX_REQUEST_BYTES",
                DeliveryCertainty::NotSent,
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceStreamRequest {
    pub to: String,
    pub service: String,
    pub revision: Option<String>,
    pub operation: String,
    pub payload: String,
    pub timeout_ms: Option<u64>,
}

impl ServiceStreamRequest {
    pub fn validate(&self) -> Result<(), WireClientError> {
        if !is_valid_node_id(&self.to)
            || !is_valid_service_id(&self.service)
            || !is_valid_operation_id(&self.operation)
        {
            return Err(WireClientError::new(
                ClientErrorCode::InvalidRequest,
                "Invalid target, service, or operation identifier",
                DeliveryCertainty::NotSent,
            ));
        }
        if let Some(rev) = &self.revision {
            if !is_valid_revision(rev) {
                return Err(WireClientError::new(
                    ClientErrorCode::InvalidRequest,
                    "Invalid service revision",
                    DeliveryCertainty::NotSent,
                ));
            }
        }
        if let Some(ms) = self.timeout_ms {
            if ms == 0 || ms > MAX_STREAM_TIMEOUT_MS {
                return Err(WireClientError::new(
                    ClientErrorCode::InvalidRequest,
                    format!("timeout_ms must be 1..={MAX_STREAM_TIMEOUT_MS}"),
                    DeliveryCertainty::NotSent,
                ));
            }
        }
        if self.payload.len() > SERVICE_MAX_REQUEST_BYTES || !is_valid_json_document(&self.payload)
        {
            return Err(WireClientError::new(
                ClientErrorCode::InvalidRequest,
                "payload must be one JSON document within SERVICE_MAX_REQUEST_BYTES",
                DeliveryCertainty::NotSent,
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServiceResponseOutcome {
    pub delivery: WireFailureDelivery,
    pub http_status: u16,
    pub payload: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServiceFailureOutcome {
    pub code: String,
    pub delivery: WireFailureDelivery,
    pub retry_after_ms: Option<u64>,
    pub refusal: String,
    pub detail: Option<String>,
    pub transport_cause: Option<String>,
    pub cancellation_origin: Option<String>,
    #[serde(default)]
    pub stream_end_reason: Option<String>,
    #[serde(default)]
    pub planned_end: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "kebab-case")]
pub enum ServiceOutcome {
    Response(ServiceResponseOutcome),
    Failure(ServiceFailureOutcome),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServiceResult {
    pub v: i64,
    pub outcome: ServiceOutcome,
    #[serde(default)]
    pub trace_id: Option<String>,
}

pub fn parse_service_result_value(raw: Value) -> Result<ServiceResult, WireClientError> {
    check_door_version(&raw)?;
    let parsed: ServiceResult = serde_json::from_value(raw).map_err(|err| {
        WireClientError::new(
            ClientErrorCode::InvalidResponse,
            format!("Invalid Wire service result: {err}"),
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
    match &parsed.outcome {
        ServiceOutcome::Response(resp) => {
            if resp.delivery != WireFailureDelivery::Received
                || resp.http_status < 200
                || (300..400).contains(&resp.http_status)
                || resp.http_status > 599
                || resp.payload.len() > SERVICE_MAX_RESPONSE_BYTES
            {
                return Err(WireClientError::new(
                    ClientErrorCode::InvalidResponse,
                    "Invalid Wire service response bounds",
                    DeliveryCertainty::Unknown,
                ));
            }
            let body_ok = if resp.http_status == 204 || resp.http_status == 205 {
                resp.payload.is_empty()
            } else {
                is_valid_json_document(&resp.payload)
            };
            if !body_ok {
                return Err(WireClientError::new(
                    ClientErrorCode::InvalidResponse,
                    "Service response payload must be valid JSON or empty for 204/205",
                    DeliveryCertainty::Unknown,
                ));
            }
        }
        ServiceOutcome::Failure(fail) => {
            if fail.delivery == WireFailureDelivery::Received {
                return Err(WireClientError::new(
                    ClientErrorCode::InvalidResponse,
                    "Service failure cannot carry delivery \"received\"",
                    DeliveryCertainty::Unknown,
                ));
            }
            if fail.retry_after_ms.is_some() && fail.refusal != "capacity" {
                return Err(WireClientError::new(
                    ClientErrorCode::InvalidResponse,
                    "retryAfterMs requires capacity refusal",
                    DeliveryCertainty::Unknown,
                ));
            }
        }
    }
    Ok(parsed)
}
