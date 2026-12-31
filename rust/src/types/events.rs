use std::collections::HashSet;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::{ClientErrorCode, DeliveryCertainty, WireClientError};

use super::{
    check_door_version, decode_strict_base64, is_valid_node_id, is_valid_topic_name, is_valid_uuid,
    validate_refusal_fields, LocalEventDeliveryCounts, MAX_EVENT_BYTES,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PublishRequest {
    pub topic: String,
    pub boot_id: String,
    pub seq: u64,
    pub observed_at: Option<String>,
    pub cursor: Option<String>,
    pub data: String,
}

impl PublishRequest {
    pub fn validate(&self) -> Result<(), WireClientError> {
        if !is_valid_topic_name(&self.topic) {
            return Err(WireClientError::new(
                ClientErrorCode::InvalidRequest,
                format!("Invalid topic name '{}'", self.topic),
                DeliveryCertainty::NotSent,
            ));
        }
        if !is_valid_uuid(&self.boot_id) {
            return Err(WireClientError::new(
                ClientErrorCode::InvalidRequest,
                "boot_id must be a valid UUID",
                DeliveryCertainty::NotSent,
            ));
        }
        if self.data.is_empty() {
            return Err(WireClientError::new(
                ClientErrorCode::InvalidRequest,
                "event data must not be empty",
                DeliveryCertainty::NotSent,
            ));
        }
        if self.data.len() > MAX_EVENT_BYTES {
            return Err(WireClientError::new(
                ClientErrorCode::InvalidRequest,
                format!("event exceeds {MAX_EVENT_BYTES} bytes"),
                DeliveryCertainty::NotSent,
            ));
        }
        if let Some(cur) = &self.cursor {
            if cur.is_empty() || cur.len() > 512 {
                return Err(WireClientError::new(
                    ClientErrorCode::InvalidRequest,
                    "cursor must be 1..=512 bytes",
                    DeliveryCertainty::NotSent,
                ));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventAck {
    pub ok: bool,
    pub failure: String,
    pub refusal: String,
    pub retry_after_ms: Option<u64>,
    pub transport_cause: Option<String>,
    pub detail: String,
    #[serde(default)]
    pub local_delivery: Option<LocalEventDeliveryCounts>,
}

/// Validates and parses an `/wire/events/publish` JSON acknowledgement.
pub fn parse_event_ack_value(raw: Value) -> Result<EventAck, WireClientError> {
    let ack: EventAck = serde_json::from_value(raw).map_err(|err| {
        WireClientError::new(
            ClientErrorCode::InvalidResponse,
            format!("Invalid Wire publish ack: {err}"),
            DeliveryCertainty::Unknown,
        )
    })?;
    validate_refusal_fields(
        &ack.failure,
        &ack.refusal,
        ack.retry_after_ms,
        ack.transport_cause.as_deref(),
    )?;
    Ok(ack)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishAccepted {
    pub local_delivery: Option<LocalEventDeliveryCounts>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishRefused {
    pub failure: String,
    pub refusal: String,
    pub retry_after_ms: Option<u64>,
    pub transport_cause: Option<String>,
    pub detail: String,
    pub local_delivery: Option<LocalEventDeliveryCounts>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishDeliveryUnknown {
    pub code: ClientErrorCode,
    pub detail: String,
    pub http_status: Option<u16>,
}

/// Three post-send outcomes for [`crate::WireClient::publish`]:
///
/// - [`PublishOutcome::Accepted`]: agent accepted (`ok: true`).
/// - [`PublishOutcome::Refused`]: agent/broker explicitly refused (`ok: false`).
/// - [`PublishOutcome::DeliveryUnknown`]: socket closed, timed out, or failed AFTER request bytes
///   were written. Callers must NOT blindly retry without idempotency.
///
/// Failures strictly BEFORE any request byte is sent (socket absent, connect refused, local
/// validation error) are returned as `Err(WireClientError)` with `delivery == DeliveryCertainty::NotSent`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublishOutcome {
    Accepted(PublishAccepted),
    Refused(PublishRefused),
    DeliveryUnknown(PublishDeliveryUnknown),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventResume {
    pub boot_id: String,
    pub after_seq: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventSubscribeRequest {
    pub topic: String,
    pub resume: Option<EventResume>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lifecycle: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventSubscriptionStateFrame {
    pub v: i64,
    pub subscription_id: String,
    pub topic: String,
    pub subscription_state: String,
    pub lanes: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventFrame {
    pub v: i64,
    pub subscription_id: String,
    pub topic: String,
    pub producer: String,
    pub boot_id: String,
    pub seq: u64,
    pub observed_at: Option<String>,
    pub cursor: Option<String>,
    pub encoding: String,
    pub data: String,
    pub bytes: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventGapFrame {
    pub v: i64,
    pub subscription_id: String,
    pub topic: String,
    pub producer: String,
    pub boot_id: String,
    pub from_seq: u64,
    pub to_seq: u64,
    pub reason: String,
    #[serde(default)]
    pub next_boot_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventErrorFrame {
    pub v: i64,
    pub subscription_id: Option<String>,
    pub topic: String,
    pub from: String,
    pub failure: String,
    pub refusal: String,
    pub retry_after_ms: Option<u64>,
    pub transport_cause: Option<String>,
    pub detail: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EventItem {
    Subscription(EventSubscriptionStateFrame),
    Event { frame: EventFrame, data: Vec<u8> },
    Gap(EventGapFrame),
    Error(EventErrorFrame),
}

pub fn parse_event_item_value(raw: Value) -> Result<EventItem, WireClientError> {
    check_door_version(&raw)?;
    let Some(obj) = raw.as_object() else {
        return Err(WireClientError::new(
            ClientErrorCode::InvalidResponse,
            "Invalid Wire event frame",
            DeliveryCertainty::Unknown,
        ));
    };
    if obj.contains_key("subscriptionState") {
        let frame: EventSubscriptionStateFrame = serde_json::from_value(raw).map_err(|_| {
            WireClientError::new(
                ClientErrorCode::InvalidResponse,
                "Invalid Wire subscription state frame",
                DeliveryCertainty::Unknown,
            )
        })?;
        let distinct: HashSet<&str> = frame.lanes.iter().map(String::as_str).collect();
        let state_valid = match frame.subscription_state.as_str() {
            "ready" => !frame.lanes.is_empty() && distinct.len() == frame.lanes.len(),
            "opening" => frame.lanes.is_empty(),
            _ => false,
        };
        if !state_valid
            || !is_valid_uuid(&frame.subscription_id)
            || !is_valid_topic_name(&frame.topic)
        {
            return Err(WireClientError::new(
                ClientErrorCode::InvalidResponse,
                "Invalid Wire subscription state invariants",
                DeliveryCertainty::Unknown,
            ));
        }
        return Ok(EventItem::Subscription(frame));
    }
    if obj.contains_key("data") {
        let frame: EventFrame = serde_json::from_value(raw).map_err(|_| {
            WireClientError::new(
                ClientErrorCode::InvalidResponse,
                "Invalid Wire event frame",
                DeliveryCertainty::Unknown,
            )
        })?;
        if frame.encoding != "base64"
            || frame.bytes == 0
            || frame.bytes > MAX_EVENT_BYTES
            || !is_valid_uuid(&frame.subscription_id)
            || !is_valid_uuid(&frame.boot_id)
            || !is_valid_topic_name(&frame.topic)
            || !is_valid_node_id(&frame.producer)
        {
            return Err(WireClientError::new(
                ClientErrorCode::InvalidResponse,
                "Invalid Wire event frame metadata",
                DeliveryCertainty::Unknown,
            ));
        }
        let data = decode_strict_base64(&frame.data, frame.bytes)?;
        return Ok(EventItem::Event { frame, data });
    }
    if obj.contains_key("fromSeq") {
        let frame: EventGapFrame = serde_json::from_value(raw).map_err(|_| {
            WireClientError::new(
                ClientErrorCode::InvalidResponse,
                "Invalid Wire gap frame",
                DeliveryCertainty::Unknown,
            )
        })?;
        let valid_reason = matches!(
            frame.reason.as_str(),
            "latest-wins" | "overflow" | "boot-change" | "resume" | "retention"
        );
        let boot_exact = if frame.reason == "boot-change" {
            frame
                .next_boot_id
                .as_deref()
                .is_some_and(|next| is_valid_uuid(next) && next != frame.boot_id)
        } else {
            frame.next_boot_id.is_none()
        };
        if !valid_reason
            || frame.from_seq > frame.to_seq
            || !boot_exact
            || !is_valid_uuid(&frame.subscription_id)
            || !is_valid_uuid(&frame.boot_id)
            || !is_valid_topic_name(&frame.topic)
            || !is_valid_node_id(&frame.producer)
        {
            return Err(WireClientError::new(
                ClientErrorCode::InvalidResponse,
                "Invalid Wire gap range or boot transition",
                DeliveryCertainty::Unknown,
            ));
        }
        return Ok(EventItem::Gap(frame));
    }
    let frame: EventErrorFrame = serde_json::from_value(raw).map_err(|_| {
        WireClientError::new(
            ClientErrorCode::InvalidResponse,
            "Invalid Wire event error frame",
            DeliveryCertainty::Unknown,
        )
    })?;
    if frame.from != "broker" || !is_valid_topic_name(&frame.topic) {
        return Err(WireClientError::new(
            ClientErrorCode::InvalidResponse,
            "Invalid Wire event error frame",
            DeliveryCertainty::Unknown,
        ));
    }
    validate_refusal_fields(
        &frame.failure,
        &frame.refusal,
        frame.retry_after_ms,
        frame.transport_cause.as_deref(),
    )?;
    Ok(EventItem::Error(frame))
}
