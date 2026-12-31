use std::collections::{BTreeMap, HashMap};
use std::io::{self, Read};
use std::time::Duration;

use serde::Serialize;
use serde_json::{json, Value};

use crate::cancel::CancelToken;
use crate::error::{ClientErrorCode, DeliveryCertainty, WireClientError};
pub use crate::ingress_http::IngressStreamWriter;
pub use crate::ingress_server::{ServiceIngressServer, ServiceIngressServerOptions};
use crate::types::{
    is_valid_json_document, is_valid_node_id, is_valid_operation_id, is_valid_revision,
    is_valid_service_id, is_valid_uuid, json_envelope_bytes, CallerProcess, ServiceDescriptor,
    ServiceIngressEnvelope, ServiceOperation, SERVICE_MAX_REQUEST_BYTES, SERVICE_MAX_TIMEOUT_MS,
    SERVICE_TRACE_HEADER,
};

/// Node-authenticated caller identity delivered to an owner service handler.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ServiceCaller {
    pub caller: String,
    pub device: bool,
    pub process: Option<CallerProcess>,
    pub operation: String,
    pub id: String,
    pub trace_id: String,
}

/// Incoming HTTP request evaluated by [`ServiceIngress`].
#[derive(Debug, Clone)]
pub struct IngressHttpRequest {
    pub method: String,
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
}

/// Closure type for [`IngressResponse::StreamWriter`].
pub type StreamWriterFn =
    Box<dyn FnOnce(&mut IngressStreamWriter<'_>, &CancelToken) -> io::Result<()> + Send>;

/// Handler answer written back to the local StitchWire node agent.
pub enum IngressResponse {
    Json {
        status: u16,
        body: String,
    },
    Empty {
        status: u16,
    },
    /// Chunked stream fed by a [`Read`] body. Handlers should attach cancellation via
    /// [`CancelToken::on_cancel`] or [`CancelToken::is_cancelled`] so departed callers and server
    /// shutdown release the slot promptly.
    Stream {
        status: u16,
        content_type: String,
        body: Box<dyn Read + Send>,
    },
    /// Chunked stream whose writer closure directly receives the per-request [`CancelToken`]
    /// (firing on both server shutdown and caller socket disconnect, matching TypeScript
    /// `request.signal`).
    StreamWriter {
        status: u16,
        content_type: String,
        body: StreamWriterFn,
    },
}

impl IngressResponse {
    pub fn json(status: u16, value: &Value) -> Self {
        let body = serde_json::to_string(value).unwrap_or_else(|_| "{}".to_string());
        Self::Json { status, body }
    }

    pub fn json_string(status: u16, body: impl Into<String>) -> Self {
        Self::Json {
            status,
            body: body.into(),
        }
    }

    pub fn refusal(detail: &str) -> Self {
        Self::json(
            400,
            &json!({ "error": "invalid-request", "detail": detail }),
        )
    }

    pub fn stream_writer<F>(status: u16, content_type: impl Into<String>, body: F) -> Self
    where
        F: FnOnce(&mut IngressStreamWriter<'_>, &CancelToken) -> io::Result<()> + Send + 'static,
    {
        Self::StreamWriter {
            status,
            content_type: content_type.into(),
            body: Box::new(body),
        }
    }
}

/// Pure envelope validator and router matching TypeScript `createServiceIngress` refusal-for-refusal.
#[derive(Debug, Clone)]
pub struct ServiceIngress {
    descriptor: ServiceDescriptor,
    operations: HashMap<String, ServiceOperation>,
    envelope_bytes: usize,
    body_timeout: Duration,
}

impl ServiceIngress {
    pub fn new(
        descriptor: ServiceDescriptor,
        body_timeout_ms: Option<u64>,
    ) -> Result<Self, WireClientError> {
        descriptor.validate()?;
        let body_timeout_ms = match body_timeout_ms {
            Some(ms) => {
                if ms == 0 || ms > SERVICE_MAX_TIMEOUT_MS {
                    return Err(WireClientError::new(
                        ClientErrorCode::InvalidRequest,
                        format!("body_timeout_ms must be 1..={SERVICE_MAX_TIMEOUT_MS}"),
                        DeliveryCertainty::NotSent,
                    ));
                }
                ms
            }
            None => descriptor
                .operations
                .iter()
                .map(ServiceOperation::budget_ms)
                .max()
                .unwrap_or(SERVICE_MAX_TIMEOUT_MS)
                .min(SERVICE_MAX_TIMEOUT_MS),
        };
        let max_req = descriptor
            .operations
            .iter()
            .map(|op| op.limits.request_bytes)
            .max()
            .unwrap_or(SERVICE_MAX_REQUEST_BYTES);
        let envelope_bytes = json_envelope_bytes(max_req);
        let operations = descriptor
            .operations
            .iter()
            .cloned()
            .map(|op| (op.id.clone(), op))
            .collect();
        Ok(Self {
            descriptor,
            operations,
            envelope_bytes,
            body_timeout: Duration::from_millis(body_timeout_ms),
        })
    }

    pub fn descriptor(&self) -> &ServiceDescriptor {
        &self.descriptor
    }

    pub fn envelope_bytes(&self) -> usize {
        self.envelope_bytes
    }

    pub fn body_timeout(&self) -> Duration {
        self.body_timeout
    }

    fn declared_length_exceeds(&self, headers: &BTreeMap<String, String>) -> bool {
        headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("content-length"))
            .and_then(|(_, v)| v.trim().parse::<usize>().ok())
            .is_some_and(|len| len > self.envelope_bytes)
    }

    /// Validates an incoming HTTP request and invokes `handler` with `(caller, operation_path, payload)`.
    pub fn dispatch<F>(&self, req: &IngressHttpRequest, handler: F) -> IngressResponse
    where
        F: FnOnce(ServiceCaller, &str, &str) -> IngressResponse,
    {
        if req.method != "POST" {
            return IngressResponse::refusal("service requests are POST envelopes");
        }
        if self.declared_length_exceeds(&req.headers) || req.body.len() > self.envelope_bytes {
            return IngressResponse::refusal(
                "service envelope exceeds the descriptor request limit",
            );
        }
        let Ok(text) = std::str::from_utf8(&req.body) else {
            return IngressResponse::refusal("service envelope could not be read");
        };
        let Ok(json_val) = serde_json::from_str::<Value>(text) else {
            return IngressResponse::refusal("service envelope is not JSON");
        };
        if !validate_raw_ingress_json(&json_val) {
            return IngressResponse::refusal("service envelope is not a version 1 ingress");
        }
        let Ok(envelope) = serde_json::from_value::<ServiceIngressEnvelope>(json_val) else {
            return IngressResponse::refusal("service envelope is not a version 1 ingress");
        };
        if !validate_ingress_envelope(&envelope) {
            return IngressResponse::refusal("service envelope is not a version 1 ingress");
        }
        if envelope.service != self.descriptor.service {
            return IngressResponse::refusal("service is not served here");
        }
        if envelope.revision != self.descriptor.revision {
            return IngressResponse::refusal("service revision is not served here");
        }
        let Some(operation) = self.operations.get(&envelope.operation) else {
            return IngressResponse::refusal("operation is not declared");
        };
        if envelope.payload.len() > operation.limits.request_bytes {
            return IngressResponse::refusal("payload exceeds the operation request limit");
        }
        let header_trace = req
            .headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(SERVICE_TRACE_HEADER))
            .map(|(_, v)| v.trim())
            .filter(|v| is_valid_uuid(v))
            .map(ToOwned::to_owned);
        let trace_id = header_trace.unwrap_or_else(|| envelope.id.clone());
        let caller = ServiceCaller {
            caller: envelope.caller,
            device: envelope.device == Some(true),
            process: envelope.caller_process,
            operation: envelope.operation,
            id: envelope.id,
            trace_id,
        };
        handler(caller, &operation.path, &envelope.payload)
    }
}

/// Validates JSON-level optional/nullable distinctions that `serde`'s `Option<T>` flattens:
/// - `device` is `z.literal(true).optional()` (absent or `true`, never `null` or `false`).
/// - `callerProcess` is `CallerProcessSchema.optional()` (absent or strict 5-key object, never `null`).
/// - Inside `callerProcess`, `pidVersion`, `executable`, and `name` are required nullable keys
///   (they must be present as `null` or a valid value, never omitted).
fn validate_raw_ingress_json(raw: &Value) -> bool {
    let Some(obj) = raw.as_object() else {
        return false;
    };
    if let Some(dev) = obj.get("device") {
        if dev != &Value::Bool(true) {
            return false;
        }
    }
    if let Some(cp) = obj.get("callerProcess") {
        let Some(cp_obj) = cp.as_object() else {
            return false;
        };
        if cp_obj.len() != 5
            || !cp_obj.contains_key("pid")
            || !cp_obj.contains_key("uid")
            || !cp_obj.contains_key("pidVersion")
            || !cp_obj.contains_key("executable")
            || !cp_obj.contains_key("name")
        {
            return false;
        }
    }
    true
}

fn validate_ingress_envelope(env: &ServiceIngressEnvelope) -> bool {
    if env.v != 1
        || !is_valid_uuid(&env.id)
        || !is_valid_node_id(&env.caller)
        || !is_valid_service_id(&env.service)
        || !is_valid_revision(&env.revision)
        || !is_valid_operation_id(&env.operation)
        || env.payload.len() > SERVICE_MAX_REQUEST_BYTES
        || !is_valid_json_document(&env.payload)
    {
        return false;
    }
    if env.device == Some(false) {
        return false;
    }
    if let Some(proc_info) = &env.caller_process {
        if proc_info.pid == 0 || proc_info.pid > 4_194_304 {
            return false;
        }
        if proc_info
            .executable
            .as_deref()
            .is_some_and(|e| e.is_empty() || e.len() > 1024)
        {
            return false;
        }
        if proc_info
            .name
            .as_deref()
            .is_some_and(|n| n.is_empty() || n.len() > 256)
        {
            return false;
        }
    }
    true
}
