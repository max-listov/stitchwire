use std::fmt;

use serde::{Deserialize, Serialize};

use crate::types::{EventAck, EventErrorFrame, ServiceOutcome, StreamEndFrame, StreamErrorFrame};

/// Machine-readable failure codes produced by local StitchWire clients.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ClientErrorCode {
    InvalidRequest,
    Closed,
    Capacity,
    Cancelled,
    Timeout,
    Unavailable,
    Permission,
    Transport,
    Http,
    Unsupported,
    Version,
    InvalidResponse,
    Limit,
    UnexpectedEof,
}

impl ClientErrorCode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::InvalidRequest => "invalid-request",
            Self::Closed => "closed",
            Self::Capacity => "capacity",
            Self::Cancelled => "cancelled",
            Self::Timeout => "timeout",
            Self::Unavailable => "unavailable",
            Self::Permission => "permission",
            Self::Transport => "transport",
            Self::Http => "http",
            Self::Unsupported => "unsupported",
            Self::Version => "version",
            Self::InvalidResponse => "invalid-response",
            Self::Limit => "limit",
            Self::UnexpectedEof => "unexpected-eof",
        }
    }
}

/// Whether request bytes could have reached the local door before the error happened.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum DeliveryCertainty {
    NotSent,
    Unknown,
}

/// Structured error returned by all local door operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireClientError {
    pub code: ClientErrorCode,
    pub message: String,
    pub delivery: DeliveryCertainty,
    pub status: Option<u16>,
    pub actual_version: Option<i64>,
    pub trace_id: Option<String>,
    pub cancellation_origin: Option<String>,
}

impl WireClientError {
    pub fn new(
        code: ClientErrorCode,
        message: impl Into<String>,
        delivery: DeliveryCertainty,
    ) -> Self {
        Self {
            code,
            message: message.into(),
            delivery,
            status: None,
            actual_version: None,
            trace_id: None,
            cancellation_origin: None,
        }
    }

    pub fn with_status(mut self, status: u16) -> Self {
        self.status = Some(status);
        self
    }

    pub fn with_actual_version(mut self, version: i64) -> Self {
        self.actual_version = Some(version);
        self
    }

    pub fn with_trace_id(mut self, trace_id: impl Into<String>) -> Self {
        self.trace_id = Some(trace_id.into());
        self
    }

    pub fn with_cancellation_origin(mut self, origin: impl Into<String>) -> Self {
        self.cancellation_origin = Some(origin.into());
        self
    }
}

impl fmt::Display for WireClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code.as_str(), self.message)
    }
}

impl std::error::Error for WireClientError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum WireFailureDelivery {
    NotDispatched,
    Received,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum WireFailurePermanence {
    Transient,
    Permanent,
    Cancelled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum WireFailureRetry {
    Safe,
    IdempotentOnly,
    DoNotRetry,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum WireFailureSide {
    Caller,
    LocalAgent,
    Transport,
    Target,
    Policy,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum WireFailureSource {
    Service,
    Client,
    Call,
    Stream,
    Event,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WireFailureClassification {
    pub source: WireFailureSource,
    pub code: String,
    pub delivery: WireFailureDelivery,
    pub permanence: WireFailurePermanence,
    pub retry: WireFailureRetry,
    pub backpressure: bool,
    pub side: WireFailureSide,
    pub retry_after_ms: Option<u64>,
}

fn compute_retry(
    permanence: WireFailurePermanence,
    delivery: WireFailureDelivery,
) -> WireFailureRetry {
    if permanence != WireFailurePermanence::Transient {
        return WireFailureRetry::DoNotRetry;
    }
    if delivery == WireFailureDelivery::NotDispatched {
        WireFailureRetry::Safe
    } else {
        WireFailureRetry::IdempotentOnly
    }
}

fn cancellation_origin_rule(origin: &str) -> Option<(WireFailureSide, WireFailurePermanence)> {
    match origin {
        "caller-abort" | "caller-deadline" | "caller-disconnect" | "door-disconnect" => {
            Some((WireFailureSide::Caller, WireFailurePermanence::Cancelled))
        }
        "door-deadline" | "agent-shutdown" => Some((
            WireFailureSide::LocalAgent,
            WireFailurePermanence::Transient,
        )),
        "broker-deadline" | "broker-shutdown" | "lane-disconnect" => {
            Some((WireFailureSide::Transport, WireFailurePermanence::Transient))
        }
        "target-disconnect" | "executor-deadline" => {
            Some((WireFailureSide::Target, WireFailurePermanence::Transient))
        }
        _ => None,
    }
}

fn transport_cause_delivery(cause: &str) -> Option<WireFailureDelivery> {
    match cause {
        "no-connected-lane" | "presence-pending-timeout" | "target-offline" => {
            Some(WireFailureDelivery::NotDispatched)
        }
        "lane-lost-after-dispatch" | "acknowledgement-timeout" => {
            Some(WireFailureDelivery::Unknown)
        }
        _ => None,
    }
}

/// Classifies a local [`WireClientError`] with the exact same table as TypeScript `classifyWireFailure`.
pub fn classify_client_error(err: &WireClientError) -> WireFailureClassification {
    let delivery = match err.delivery {
        DeliveryCertainty::NotSent => WireFailureDelivery::NotDispatched,
        DeliveryCertainty::Unknown => WireFailureDelivery::Unknown,
    };
    if err.code == ClientErrorCode::Http {
        let status = err.status;
        if status == Some(429) {
            return WireFailureClassification {
                source: WireFailureSource::Client,
                code: "http".to_string(),
                delivery,
                permanence: WireFailurePermanence::Transient,
                retry: compute_retry(WireFailurePermanence::Transient, delivery),
                backpressure: true,
                side: WireFailureSide::LocalAgent,
                retry_after_ms: None,
            };
        }
        if let Some(s) = status {
            if s >= 500 && s != 501 && s != 505 {
                return WireFailureClassification {
                    source: WireFailureSource::Client,
                    code: "http".to_string(),
                    delivery,
                    permanence: WireFailurePermanence::Transient,
                    retry: compute_retry(WireFailurePermanence::Transient, delivery),
                    backpressure: false,
                    side: WireFailureSide::LocalAgent,
                    retry_after_ms: None,
                };
            }
        }
        let side = if matches!(status, Some(401 | 403)) {
            WireFailureSide::Policy
        } else {
            WireFailureSide::LocalAgent
        };
        return WireFailureClassification {
            source: WireFailureSource::Client,
            code: "http".to_string(),
            delivery,
            permanence: WireFailurePermanence::Permanent,
            retry: WireFailureRetry::DoNotRetry,
            backpressure: false,
            side,
            retry_after_ms: None,
        };
    }

    let (mut permanence, backpressure, mut side) = match err.code {
        ClientErrorCode::InvalidRequest | ClientErrorCode::Closed | ClientErrorCode::Limit => (
            WireFailurePermanence::Permanent,
            false,
            WireFailureSide::Caller,
        ),
        ClientErrorCode::Capacity => (
            WireFailurePermanence::Transient,
            true,
            WireFailureSide::LocalAgent,
        ),
        ClientErrorCode::Cancelled => (
            WireFailurePermanence::Cancelled,
            false,
            WireFailureSide::Caller,
        ),
        ClientErrorCode::Timeout
        | ClientErrorCode::Unavailable
        | ClientErrorCode::Transport
        | ClientErrorCode::UnexpectedEof => (
            WireFailurePermanence::Transient,
            false,
            WireFailureSide::LocalAgent,
        ),
        ClientErrorCode::Permission => (
            WireFailurePermanence::Permanent,
            false,
            WireFailureSide::Policy,
        ),
        ClientErrorCode::Unsupported
        | ClientErrorCode::Version
        | ClientErrorCode::InvalidResponse
        | ClientErrorCode::Http => (
            WireFailurePermanence::Permanent,
            false,
            WireFailureSide::LocalAgent,
        ),
    };

    if err.code == ClientErrorCode::Cancelled {
        if let Some(origin) = err.cancellation_origin.as_deref() {
            if let Some((origin_side, origin_perm)) = cancellation_origin_rule(origin) {
                side = origin_side;
                permanence = origin_perm;
            }
        }
    }

    WireFailureClassification {
        source: WireFailureSource::Client,
        code: err.code.as_str().to_string(),
        delivery,
        permanence,
        retry: compute_retry(permanence, delivery),
        backpressure,
        side,
        retry_after_ms: None,
    }
}

/// Classifies a [`ServiceOutcome`] (returning `None` for 2xx owner responses).
pub fn classify_service_outcome(outcome: &ServiceOutcome) -> Option<WireFailureClassification> {
    match outcome {
        ServiceOutcome::Response(resp) => {
            if resp.http_status < 400 {
                return None;
            }
            if resp.http_status == 429 {
                return Some(WireFailureClassification {
                    source: WireFailureSource::Service,
                    code: "http-429".to_string(),
                    delivery: WireFailureDelivery::Received,
                    permanence: WireFailurePermanence::Transient,
                    retry: WireFailureRetry::IdempotentOnly,
                    backpressure: true,
                    side: WireFailureSide::Target,
                    retry_after_ms: None,
                });
            }
            if resp.http_status >= 500 && resp.http_status != 501 && resp.http_status != 505 {
                return Some(WireFailureClassification {
                    source: WireFailureSource::Service,
                    code: format!("http-{}", resp.http_status),
                    delivery: WireFailureDelivery::Received,
                    permanence: WireFailurePermanence::Transient,
                    retry: WireFailureRetry::IdempotentOnly,
                    backpressure: false,
                    side: WireFailureSide::Target,
                    retry_after_ms: None,
                });
            }
            let side = if matches!(resp.http_status, 401 | 403) {
                WireFailureSide::Policy
            } else if resp.http_status >= 500 {
                WireFailureSide::Target
            } else {
                WireFailureSide::Caller
            };
            Some(WireFailureClassification {
                source: WireFailureSource::Service,
                code: format!("http-{}", resp.http_status),
                delivery: WireFailureDelivery::Received,
                permanence: WireFailurePermanence::Permanent,
                retry: WireFailureRetry::DoNotRetry,
                backpressure: false,
                side,
                retry_after_ms: None,
            })
        }
        ServiceOutcome::Failure(fail) => {
            let delivery = fail.delivery;
            let (mut permanence, backpressure, mut side) = match fail.code.as_str() {
                "denied" => (
                    WireFailurePermanence::Permanent,
                    false,
                    WireFailureSide::Policy,
                ),
                "unsupported" | "invalid-response" => (
                    WireFailurePermanence::Permanent,
                    false,
                    WireFailureSide::Target,
                ),
                "capacity" => (
                    WireFailurePermanence::Transient,
                    true,
                    WireFailureSide::Target,
                ),
                "invalid-request" => (
                    WireFailurePermanence::Permanent,
                    false,
                    WireFailureSide::Caller,
                ),
                "offline" | "timeout" | "unavailable" => (
                    WireFailurePermanence::Transient,
                    false,
                    WireFailureSide::Target,
                ),
                "cancelled" => (
                    WireFailurePermanence::Cancelled,
                    false,
                    WireFailureSide::Caller,
                ),
                _ => {
                    return Some(WireFailureClassification {
                        source: WireFailureSource::Service,
                        code: fail.code.clone(),
                        delivery,
                        permanence: WireFailurePermanence::Permanent,
                        retry: WireFailureRetry::DoNotRetry,
                        backpressure: false,
                        side: WireFailureSide::Target,
                        retry_after_ms: fail.retry_after_ms,
                    });
                }
            };
            if fail.transport_cause.as_deref() == Some("no-connected-lane")
                || fail.transport_cause.as_deref() == Some("presence-pending-timeout")
                || fail.transport_cause.as_deref() == Some("lane-lost-after-dispatch")
                || fail.transport_cause.as_deref() == Some("acknowledgement-timeout")
            {
                side = WireFailureSide::Transport;
            }
            if fail.code == "cancelled" {
                if let Some(origin) = fail.cancellation_origin.as_deref() {
                    if let Some((origin_side, origin_perm)) = cancellation_origin_rule(origin) {
                        side = origin_side;
                        permanence = origin_perm;
                    }
                }
            }
            Some(WireFailureClassification {
                source: WireFailureSource::Service,
                code: fail.code.clone(),
                delivery,
                permanence,
                retry: compute_retry(permanence, delivery),
                backpressure,
                side,
                retry_after_ms: fail.retry_after_ms,
            })
        }
    }
}

fn classify_wire_envelope(
    source: WireFailureSource,
    failure: &str,
    refusal: &str,
    retry_after_ms: Option<u64>,
    transport_cause: Option<&str>,
    explicit_delivery: Option<WireFailureDelivery>,
) -> Option<WireFailureClassification> {
    if failure == "none" {
        return None;
    }
    let (mut delivery, mut permanence, mut backpressure, mut side) = match failure {
        "offline" => (
            WireFailureDelivery::NotDispatched,
            WireFailurePermanence::Transient,
            false,
            WireFailureSide::Target,
        ),
        "denied" => (
            WireFailureDelivery::NotDispatched,
            WireFailurePermanence::Permanent,
            false,
            WireFailureSide::Policy,
        ),
        "timeout" => (
            WireFailureDelivery::Unknown,
            WireFailurePermanence::Transient,
            false,
            WireFailureSide::Target,
        ),
        "rejected" => (
            WireFailureDelivery::NotDispatched,
            WireFailurePermanence::Permanent,
            false,
            WireFailureSide::Caller,
        ),
        "exec" => (
            WireFailureDelivery::Received,
            WireFailurePermanence::Permanent,
            false,
            WireFailureSide::Target,
        ),
        "transport" => (
            WireFailureDelivery::Unknown,
            WireFailurePermanence::Transient,
            false,
            WireFailureSide::Transport,
        ),
        "cancelled" => (
            WireFailureDelivery::Unknown,
            WireFailurePermanence::Cancelled,
            false,
            WireFailureSide::Caller,
        ),
        _ => {
            return Some(WireFailureClassification {
                source,
                code: failure.to_string(),
                delivery: explicit_delivery.unwrap_or(WireFailureDelivery::Unknown),
                permanence: WireFailurePermanence::Permanent,
                retry: WireFailureRetry::DoNotRetry,
                backpressure: false,
                side: WireFailureSide::Transport,
                retry_after_ms,
            });
        }
    };

    if let Some(tc) = transport_cause {
        if let Some(tc_delivery) = transport_cause_delivery(tc) {
            delivery = tc_delivery;
            if tc != "target-offline" {
                side = WireFailureSide::Transport;
            }
        }
    }

    match refusal {
        "capacity" => {
            permanence = WireFailurePermanence::Transient;
            backpressure = true;
            if failure == "denied" {
                side = WireFailureSide::Target;
            }
        }
        "policy" => {
            permanence = WireFailurePermanence::Permanent;
            backpressure = false;
            side = WireFailureSide::Policy;
        }
        "request" => {
            permanence = WireFailurePermanence::Permanent;
            backpressure = false;
            side = WireFailureSide::Caller;
        }
        _ => {}
    }

    if let Some(explicit) = explicit_delivery {
        delivery = explicit;
    }

    Some(WireFailureClassification {
        source,
        code: failure.to_string(),
        delivery,
        permanence,
        retry: compute_retry(permanence, delivery),
        backpressure,
        side,
        retry_after_ms,
    })
}

pub fn classify_event_ack(ack: &EventAck) -> Option<WireFailureClassification> {
    if ack.ok {
        return None;
    }
    classify_wire_envelope(
        WireFailureSource::Event,
        &ack.failure,
        &ack.refusal,
        ack.retry_after_ms,
        ack.transport_cause.as_deref(),
        None,
    )
}

pub fn classify_event_error(frame: &EventErrorFrame) -> Option<WireFailureClassification> {
    classify_wire_envelope(
        WireFailureSource::Event,
        &frame.failure,
        &frame.refusal,
        frame.retry_after_ms,
        frame.transport_cause.as_deref(),
        None,
    )
}

pub fn classify_stream_error(frame: &StreamErrorFrame) -> Option<WireFailureClassification> {
    let explicit_delivery = frame.delivery;
    classify_wire_envelope(
        WireFailureSource::Stream,
        &frame.failure,
        &frame.refusal,
        frame.retry_after_ms,
        frame.transport_cause.as_deref(),
        explicit_delivery,
    )
}

pub fn classify_stream_end(frame: &StreamEndFrame) -> Option<WireFailureClassification> {
    if frame.reason == "completed" {
        return None;
    }
    let (delivery, permanence, backpressure, side) = match frame.reason.as_str() {
        "cancelled" => (
            WireFailureDelivery::Unknown,
            WireFailurePermanence::Cancelled,
            false,
            WireFailureSide::Caller,
        ),
        "timeout" | "error" => (
            WireFailureDelivery::Unknown,
            WireFailurePermanence::Transient,
            false,
            WireFailureSide::Target,
        ),
        "limit" => (
            WireFailureDelivery::Unknown,
            WireFailurePermanence::Permanent,
            false,
            WireFailureSide::Target,
        ),
        "slow-consumer" => (
            WireFailureDelivery::Unknown,
            WireFailurePermanence::Transient,
            true,
            WireFailureSide::Caller,
        ),
        "disconnect" => (
            WireFailureDelivery::Unknown,
            WireFailurePermanence::Transient,
            false,
            WireFailureSide::Transport,
        ),
        "unsupported" => (
            WireFailureDelivery::NotDispatched,
            WireFailurePermanence::Permanent,
            false,
            WireFailureSide::Target,
        ),
        _ => (
            WireFailureDelivery::Unknown,
            WireFailurePermanence::Permanent,
            false,
            WireFailureSide::Target,
        ),
    };
    Some(WireFailureClassification {
        source: WireFailureSource::Stream,
        code: frame.reason.clone(),
        delivery,
        permanence,
        retry: compute_retry(permanence, delivery),
        backpressure,
        side,
        retry_after_ms: None,
    })
}
