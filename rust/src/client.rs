use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::Serialize;

use crate::cancel::CancelToken;
use crate::error::{ClientErrorCode, DeliveryCertainty, WireClientError, WireFailureDelivery};
use crate::follow::{EventSequence, FollowFeed, FollowOptions};
use crate::http_unix::{unary_json_request, DoorRequest, NdjsonDoorStream};
use crate::types::{
    is_valid_topic_name, parse_event_ack_value, parse_event_item_value, parse_service_result_value,
    parse_status_value, parse_stream_item_value, EventItem, EventSubscribeRequest, PublishAccepted,
    PublishDeliveryUnknown, PublishOutcome, PublishRefused, PublishRequest, ServiceCallRequest,
    ServiceResult, ServiceStreamRequest, StatusResponse, StreamItem, DOOR_MAX_RESPONSE_BYTES,
    DOOR_PATH_INVOKE_SERVICE, DOOR_PATH_PUBLISH, DOOR_PATH_STATUS, DOOR_PATH_STREAM,
    DOOR_PATH_SUBSCRIBE, MAX_STREAM_TIMEOUT_MS, MAX_STREAM_TOTAL_BYTES,
};

const PUBLISH_ACK_MAX_BYTES: usize = 16 * 1024;
const STREAM_TERMINAL_GRACE_MS: u64 = 5_000;
const SERVICE_DOOR_GRACE_MS: u64 = 500;

/// Configuration for [`WireClient`].
#[derive(Debug, Clone)]
pub struct WireClientOptions {
    pub socket_path: PathBuf,
    pub timeout: Duration,
    pub open_timeout: Duration,
    pub max_response_bytes: usize,
}

impl WireClientOptions {
    pub fn new(socket_path: impl Into<PathBuf>) -> Self {
        Self {
            socket_path: socket_path.into(),
            timeout: Duration::from_secs(30),
            open_timeout: Duration::from_secs(5),
            max_response_bytes: DOOR_MAX_RESPONSE_BYTES,
        }
    }
}

/// Thread-safe, lightweight blocking client for the local StitchWire Unix door (`agent.sock`).
#[derive(Debug, Clone)]
pub struct WireClient {
    options: Arc<WireClientOptions>,
}

impl WireClient {
    pub fn new(options: WireClientOptions) -> Result<Self, WireClientError> {
        let sock_str = options.socket_path.to_str().ok_or_else(|| {
            WireClientError::new(
                ClientErrorCode::InvalidRequest,
                "socket_path must be valid UTF-8",
                DeliveryCertainty::NotSent,
            )
        })?;
        if !sock_str.starts_with('/') || sock_str.contains('\0') {
            return Err(WireClientError::new(
                ClientErrorCode::InvalidRequest,
                "socket_path must be an absolute path without NUL bytes",
                DeliveryCertainty::NotSent,
            ));
        }
        if options.timeout.is_zero() || options.open_timeout.is_zero() {
            return Err(WireClientError::new(
                ClientErrorCode::InvalidRequest,
                "timeout and open_timeout must be non-zero",
                DeliveryCertainty::NotSent,
            ));
        }
        if options.max_response_bytes == 0 || options.max_response_bytes > DOOR_MAX_RESPONSE_BYTES {
            return Err(WireClientError::new(
                ClientErrorCode::InvalidRequest,
                "max_response_bytes out of bounds",
                DeliveryCertainty::NotSent,
            ));
        }
        Ok(Self {
            options: Arc::new(options),
        })
    }

    pub fn options(&self) -> &WireClientOptions {
        &self.options
    }

    /// Reads `/wire/status`, returning both the forward-compatible parsed struct and the raw JSON.
    pub fn status(&self, cancel: Option<&CancelToken>) -> Result<StatusResponse, WireClientError> {
        let req = DoorRequest {
            socket_path: &self.options.socket_path,
            method: "GET",
            path: DOOR_PATH_STATUS,
            body: None,
            trace_id: None,
            timeout: self.options.open_timeout,
            max_response_bytes: self.options.max_response_bytes,
        };
        let raw = unary_json_request(&req, cancel)?;
        parse_status_value(raw)
    }

    /// Publishes one event to `/wire/events/publish`.
    ///
    /// - Returns `Err(WireClientError)` with `delivery == DeliveryCertainty::NotSent` when the
    ///   request failed strictly before any byte reached the local socket (missing socket,
    ///   connection refused, permission denied, local validation error, or cancelled before write).
    /// - Returns `Ok(PublishOutcome::Accepted(_))` when accepted (`ok: true`).
    /// - Returns `Ok(PublishOutcome::Refused(_))` when explicitly refused (`ok: false`).
    /// - Returns `Ok(PublishOutcome::DeliveryUnknown(_))` when timeout, EOF, socket drop, or HTTP
    ///   failure occurred AFTER request bytes were written.
    pub fn publish(
        &self,
        req: &PublishRequest,
        cancel: Option<&CancelToken>,
    ) -> Result<PublishOutcome, WireClientError> {
        req.validate()?;
        let body = serde_json::to_vec(req).map_err(|err| {
            WireClientError::new(
                ClientErrorCode::InvalidRequest,
                format!("Failed to encode publish request: {err}"),
                DeliveryCertainty::NotSent,
            )
        })?;
        let max_bytes = PUBLISH_ACK_MAX_BYTES.min(self.options.max_response_bytes);
        let door_req = DoorRequest {
            socket_path: &self.options.socket_path,
            method: "POST",
            path: DOOR_PATH_PUBLISH,
            body: Some(&body),
            trace_id: None,
            timeout: self.options.timeout,
            max_response_bytes: max_bytes,
        };
        match unary_json_request(&door_req, cancel) {
            Ok(raw) => match parse_event_ack_value(raw) {
                Ok(ack) if ack.ok => Ok(PublishOutcome::Accepted(PublishAccepted {
                    local_delivery: ack.local_delivery,
                })),
                Ok(ack) => Ok(PublishOutcome::Refused(PublishRefused {
                    failure: ack.failure,
                    refusal: ack.refusal,
                    retry_after_ms: ack.retry_after_ms,
                    transport_cause: ack.transport_cause,
                    detail: ack.detail,
                    local_delivery: ack.local_delivery,
                })),
                Err(err) => Ok(PublishOutcome::DeliveryUnknown(PublishDeliveryUnknown {
                    code: err.code,
                    detail: err.message,
                    http_status: err.status,
                })),
            },
            Err(err) if err.delivery == DeliveryCertainty::NotSent => Err(err),
            Err(err) => Ok(PublishOutcome::DeliveryUnknown(PublishDeliveryUnknown {
                code: err.code,
                detail: err.message,
                http_status: err.status,
            })),
        }
    }

    /// Creates a long-lived [`EventPublisher`] that owns a generated UUIDv4 `boot_id` and
    /// monotonically increasing per-topic `seq` numbers.
    pub fn publisher(&self) -> EventPublisher {
        EventPublisher::new(self.clone())
    }

    /// Invokes a granted unary service operation over `/wire/services/invoke`.
    pub fn invoke_service(
        &self,
        req: &ServiceCallRequest,
        cancel: Option<&CancelToken>,
    ) -> Result<ServiceResult, WireClientError> {
        req.validate()?;
        let trace_id = req
            .trace_id
            .clone()
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        let with_trace = ServiceCallRequest {
            trace_id: Some(trace_id.clone()),
            to: req.to.clone(),
            service: req.service.clone(),
            revision: req.revision.clone(),
            operation: req.operation.clone(),
            payload: req.payload.clone(),
            timeout_ms: req.timeout_ms,
        };
        let body = serde_json::to_vec(&with_trace).map_err(|err| {
            WireClientError::new(
                ClientErrorCode::InvalidRequest,
                format!("Failed to encode service call: {err}"),
                DeliveryCertainty::NotSent,
            )
            .with_trace_id(&trace_id)
        })?;
        let door_timeout =
            Duration::from_millis(req.timeout_ms.saturating_add(SERVICE_DOOR_GRACE_MS));
        let door_req = DoorRequest {
            socket_path: &self.options.socket_path,
            method: "POST",
            path: DOOR_PATH_INVOKE_SERVICE,
            body: Some(&body),
            trace_id: Some(&trace_id),
            timeout: door_timeout,
            max_response_bytes: self.options.max_response_bytes,
        };
        let raw =
            unary_json_request(&door_req, cancel).map_err(|err| err.with_trace_id(&trace_id))?;
        let mut parsed =
            parse_service_result_value(raw).map_err(|err| err.with_trace_id(&trace_id))?;
        if parsed.trace_id.is_none() {
            parsed.trace_id = Some(trace_id);
        }
        Ok(parsed)
    }

    /// Opens a streaming service operation over `/wire/stream` (`source.kind = "service"`).
    pub fn open_service_stream(
        &self,
        req: &ServiceStreamRequest,
        cancel: Option<&CancelToken>,
    ) -> Result<ServiceStream, WireClientError> {
        req.validate()?;
        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct WireSource<'a> {
            kind: &'static str,
            service: &'a str,
            #[serde(skip_serializing_if = "Option::is_none")]
            revision: Option<&'a str>,
            operation: &'a str,
            payload: &'a str,
        }
        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct WireStreamBody<'a> {
            to: &'a str,
            source: WireSource<'a>,
            #[serde(skip_serializing_if = "Option::is_none")]
            timeout_ms: Option<u64>,
        }
        let timeout_ms = req.timeout_ms.unwrap_or_else(|| {
            let ms = self.options.timeout.as_millis();
            (ms.min(MAX_STREAM_TIMEOUT_MS as u128) as u64).max(1)
        });
        let wire_body = WireStreamBody {
            to: &req.to,
            source: WireSource {
                kind: "service",
                service: &req.service,
                revision: req.revision.as_deref(),
                operation: &req.operation,
                payload: &req.payload,
            },
            timeout_ms: Some(timeout_ms),
        };
        let encoded = serde_json::to_vec(&wire_body).map_err(|err| {
            WireClientError::new(
                ClientErrorCode::InvalidRequest,
                format!("Failed to encode service stream request: {err}"),
                DeliveryCertainty::NotSent,
            )
        })?;
        let open_timeout = self
            .options
            .open_timeout
            .max(Duration::from_millis(timeout_ms.min(30_000)));
        let ndjson = NdjsonDoorStream::open(
            &self.options.socket_path,
            DOOR_PATH_STREAM,
            &encoded,
            open_timeout,
            cancel,
        )?;
        let deadline = Instant::now()
            + Duration::from_millis(timeout_ms.saturating_add(STREAM_TERMINAL_GRACE_MS));
        Ok(ServiceStream {
            ndjson,
            expected_from: req.to.clone(),
            stream_id: None,
            next_seq: 0,
            total_bytes: 0,
            received_chunk: false,
            terminal_seen: false,
            deadline,
        })
    }

    /// Opens a single live event subscription over `/wire/events/subscribe`.
    pub fn subscribe(
        &self,
        req: &EventSubscribeRequest,
        cancel: Option<&CancelToken>,
    ) -> Result<EventFeed, WireClientError> {
        if !is_valid_topic_name(&req.topic) {
            return Err(WireClientError::new(
                ClientErrorCode::InvalidRequest,
                format!("Invalid topic name '{}'", req.topic),
                DeliveryCertainty::NotSent,
            ));
        }
        let encoded = serde_json::to_vec(req).map_err(|err| {
            WireClientError::new(
                ClientErrorCode::InvalidRequest,
                format!("Failed to encode subscribe request: {err}"),
                DeliveryCertainty::NotSent,
            )
        })?;
        let ndjson = NdjsonDoorStream::open(
            &self.options.socket_path,
            DOOR_PATH_SUBSCRIBE,
            &encoded,
            self.options.open_timeout,
            cancel,
        )?;
        let sequence = EventSequence::new(req.topic.clone(), req.resume.as_ref());
        Ok(EventFeed {
            ndjson,
            sequence,
            lifecycle_requested: req.lifecycle == Some(true),
            terminal_seen: false,
        })
    }

    /// Starts a reconnecting event follower that survives agent restarts and reports `Missed`
    /// sequence ranges. Call `feed.cancel_token().cancel()` from any thread to stop immediately.
    pub fn follow(
        &self,
        topic: impl Into<String>,
        options: FollowOptions,
    ) -> Result<FollowFeed, WireClientError> {
        let topic = topic.into();
        if !is_valid_topic_name(&topic) {
            return Err(WireClientError::new(
                ClientErrorCode::InvalidRequest,
                format!("Invalid topic name '{topic}'"),
                DeliveryCertainty::NotSent,
            ));
        }
        FollowFeed::new(self.clone(), topic, options)
    }
}

/// Long-lived publisher owning a UUIDv4 `boot_id` and per-topic monotonic `seq` counters.
///
/// Safe to clone and share across threads; each topic serializes its own sequence assignment
/// without blocking other topics.
#[derive(Debug, Clone)]
pub struct EventPublisher {
    client: WireClient,
    boot_id: String,
    topics: Arc<Mutex<HashMap<String, Arc<Mutex<u64>>>>>,
}

impl EventPublisher {
    pub fn new(client: WireClient) -> Self {
        Self {
            client,
            boot_id: uuid::Uuid::new_v4().to_string(),
            topics: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn boot_id(&self) -> &str {
        &self.boot_id
    }

    fn topic_lock(&self, topic: &str) -> Result<Arc<Mutex<u64>>, WireClientError> {
        let mut map = self.topics.lock().map_err(|_| {
            WireClientError::new(
                ClientErrorCode::Closed,
                "EventPublisher topic map lock poisoned",
                DeliveryCertainty::NotSent,
            )
        })?;
        let entry = map
            .entry(topic.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(0)));
        Ok(Arc::clone(entry))
    }

    /// Publishes `data` on `topic`, assigning the next monotonic sequence number.
    ///
    /// On `Err(NotSent)` before bytes leave the socket, the sequence number is NOT consumed.
    /// On `Accepted`, `Refused`, or `DeliveryUnknown`, the sequence number advances so a sequence
    /// number the broker may have observed is never reused.
    pub fn publish(
        &self,
        topic: &str,
        data: impl Into<String>,
        observed_at: Option<String>,
        cursor: Option<String>,
        cancel: Option<&CancelToken>,
    ) -> Result<(u64, PublishOutcome), WireClientError> {
        if !is_valid_topic_name(topic) {
            return Err(WireClientError::new(
                ClientErrorCode::InvalidRequest,
                format!("Invalid topic name '{topic}'"),
                DeliveryCertainty::NotSent,
            ));
        }
        let lock = self.topic_lock(topic)?;
        let mut seq_guard = lock.lock().map_err(|_| {
            WireClientError::new(
                ClientErrorCode::Closed,
                "EventPublisher sequence lock poisoned",
                DeliveryCertainty::NotSent,
            )
        })?;
        let seq = *seq_guard;
        let req = PublishRequest {
            topic: topic.to_string(),
            boot_id: self.boot_id.clone(),
            seq,
            observed_at,
            cursor,
            data: data.into(),
        };
        let outcome = self.client.publish(&req, cancel)?;
        *seq_guard = seq.saturating_add(1);
        Ok((seq, outcome))
    }
}

/// Active streaming service response reader over `/wire/stream`.
pub struct ServiceStream {
    ndjson: NdjsonDoorStream,
    expected_from: String,
    stream_id: Option<String>,
    next_seq: u64,
    total_bytes: u64,
    received_chunk: bool,
    terminal_seen: bool,
    deadline: Instant,
}

impl ServiceStream {
    /// Reads the next validated [`StreamItem`]. Returns `Ok(None)` only after a terminal `End` or
    /// `Error` frame has been delivered.
    pub fn next_item(
        &mut self,
        cancel: Option<&CancelToken>,
    ) -> Result<Option<StreamItem>, WireClientError> {
        if self.terminal_seen {
            return Ok(None);
        }
        let Some(raw) = self.ndjson.next_json_frame(cancel, Some(self.deadline))? else {
            return Err(WireClientError::new(
                ClientErrorCode::UnexpectedEof,
                "Wire stream completed before its declared terminator",
                DeliveryCertainty::Unknown,
            ));
        };
        let item = parse_stream_item_value(raw)?;
        let frame_stream_id = match &item {
            StreamItem::Chunk { frame, .. } => frame.stream_id.as_str(),
            StreamItem::End(frame) => frame.stream_id.as_str(),
            StreamItem::Error(frame) => frame.stream_id.as_str(),
        };
        match &self.stream_id {
            None => self.stream_id = Some(frame_stream_id.to_string()),
            Some(existing) if existing != frame_stream_id => {
                return Err(WireClientError::new(
                    ClientErrorCode::InvalidResponse,
                    "Wire stream identity changed",
                    DeliveryCertainty::Unknown,
                ));
            }
            Some(_) => {}
        }

        match item {
            StreamItem::Chunk { frame, data } => {
                if frame.from != self.expected_from || frame.seq != self.next_seq {
                    return Err(WireClientError::new(
                        ClientErrorCode::InvalidResponse,
                        "Wire stream source or sequence changed",
                        DeliveryCertainty::Unknown,
                    ));
                }
                self.next_seq = self.next_seq.saturating_add(1);
                self.total_bytes = self.total_bytes.saturating_add(data.len() as u64);
                if self.total_bytes > MAX_STREAM_TOTAL_BYTES {
                    return Err(WireClientError::new(
                        ClientErrorCode::Limit,
                        "Wire stream exceeds total byte limit",
                        DeliveryCertainty::Unknown,
                    ));
                }
                self.received_chunk = true;
                Ok(Some(StreamItem::Chunk { frame, data }))
            }
            StreamItem::End(frame) => {
                let expected_last = self.next_seq as i64 - 1;
                if frame.from != self.expected_from || frame.last_seq != expected_last {
                    return Err(WireClientError::new(
                        ClientErrorCode::InvalidResponse,
                        "Wire stream terminal sequence is inconsistent",
                        DeliveryCertainty::Unknown,
                    ));
                }
                self.terminal_seen = true;
                Ok(Some(StreamItem::End(frame)))
            }
            StreamItem::Error(mut frame) => {
                if self.received_chunk {
                    frame.delivery = Some(WireFailureDelivery::Unknown);
                }
                self.terminal_seen = true;
                Ok(Some(StreamItem::Error(frame)))
            }
        }
    }
}

/// Active event subscription reader over `/wire/events/subscribe`.
pub struct EventFeed {
    ndjson: NdjsonDoorStream,
    sequence: EventSequence,
    lifecycle_requested: bool,
    terminal_seen: bool,
}

impl EventFeed {
    /// Reads the next validated [`EventItem`], waiting up to `deadline` (or indefinitely if `None`)
    /// while listening on `cancel`.
    pub fn next_item(
        &mut self,
        cancel: Option<&CancelToken>,
        deadline: Option<Instant>,
    ) -> Result<Option<EventItem>, WireClientError> {
        if self.terminal_seen {
            return Ok(None);
        }
        let Some(raw) = self.ndjson.next_json_frame(cancel, deadline)? else {
            return Err(WireClientError::new(
                ClientErrorCode::UnexpectedEof,
                "Wire event stream ended before its declared terminator",
                DeliveryCertainty::Unknown,
            ));
        };
        let item = parse_event_item_value(raw)?;
        if !self.lifecycle_requested && matches!(item, EventItem::Subscription(_)) {
            return Err(WireClientError::new(
                ClientErrorCode::InvalidResponse,
                "Wire sent a subscription lifecycle frame to a feed that did not request one",
                DeliveryCertainty::Unknown,
            ));
        }
        let checked = self.sequence.check(item)?;
        if matches!(checked, EventItem::Error(_)) {
            self.terminal_seen = true;
        }
        Ok(Some(checked))
    }
}
