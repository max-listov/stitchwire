use std::collections::HashSet;

use serde::{Deserialize, Serialize};

use crate::error::{ClientErrorCode, DeliveryCertainty, WireClientError};

use super::{
    is_valid_node_id, is_valid_operation_id, is_valid_owner_route_path, is_valid_revision,
    is_valid_service_id, MAX_STREAM_TIMEOUT_MS, MAX_STREAM_TOTAL_BYTES, SERVICE_MAX_INFLIGHT,
    SERVICE_MAX_REQUEST_BYTES, SERVICE_MAX_RESPONSE_BYTES, SERVICE_MAX_TIMEOUT_MS,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CallerProcess {
    pub pid: u32,
    pub uid: u32,
    pub pid_version: Option<u32>,
    pub executable: Option<String>,
    pub name: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ServiceIngressEnvelope {
    pub v: i64,
    pub id: String,
    pub caller: String,
    #[serde(default)]
    pub device: Option<bool>,
    #[serde(default)]
    pub caller_process: Option<CallerProcess>,
    pub service: String,
    pub revision: String,
    pub operation: String,
    pub payload: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ServiceEffect {
    Read,
    Write,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ServiceLimits {
    pub request_bytes: usize,
    pub response_bytes: u64,
    pub timeout_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ServiceStreamLimits {
    pub response_bytes: u64,
    pub lifetime_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum ServiceOperationResponse {
    Unary {},
    Stream {
        #[serde(rename = "lifetimeMs", skip_serializing_if = "Option::is_none")]
        lifetime_ms: Option<u64>,
        #[serde(rename = "idleTimeoutMs", skip_serializing_if = "Option::is_none")]
        idle_timeout_ms: Option<u64>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ServiceOperation {
    pub id: String,
    pub path: String,
    pub effect: ServiceEffect,
    pub limits: ServiceLimits,
    pub response: ServiceOperationResponse,
}

impl ServiceOperation {
    pub fn budget_ms(&self) -> u64 {
        match &self.response {
            ServiceOperationResponse::Unary {} => self.limits.timeout_ms,
            ServiceOperationResponse::Stream { lifetime_ms, .. } => {
                lifetime_ms.unwrap_or(self.limits.timeout_ms)
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ServiceDescriptor {
    pub service: String,
    pub revision: String,
    pub max_inflight: u32,
    pub operations: Vec<ServiceOperation>,
}

impl ServiceDescriptor {
    pub fn validate(&self) -> Result<(), WireClientError> {
        if !is_valid_service_id(&self.service) || !is_valid_revision(&self.revision) {
            return Err(WireClientError::new(
                ClientErrorCode::InvalidRequest,
                "Invalid descriptor service or revision",
                DeliveryCertainty::NotSent,
            ));
        }
        if self.max_inflight == 0 || self.max_inflight > SERVICE_MAX_INFLIGHT {
            return Err(WireClientError::new(
                ClientErrorCode::InvalidRequest,
                format!("maxInflight must be 1..={SERVICE_MAX_INFLIGHT}"),
                DeliveryCertainty::NotSent,
            ));
        }
        if self.operations.is_empty() {
            return Err(WireClientError::new(
                ClientErrorCode::InvalidRequest,
                "Descriptor must declare at least one operation",
                DeliveryCertainty::NotSent,
            ));
        }
        let mut ids = HashSet::new();
        let mut paths = HashSet::new();
        for op in &self.operations {
            if !is_valid_operation_id(&op.id) || !is_valid_owner_route_path(&op.path) {
                return Err(WireClientError::new(
                    ClientErrorCode::InvalidRequest,
                    format!("Invalid operation '{}' or route path '{}'", op.id, op.path),
                    DeliveryCertainty::NotSent,
                ));
            }
            if !ids.insert(op.id.as_str()) {
                return Err(WireClientError::new(
                    ClientErrorCode::InvalidRequest,
                    format!("duplicate operation '{}'", op.id),
                    DeliveryCertainty::NotSent,
                ));
            }
            if !paths.insert(op.path.as_str()) {
                return Err(WireClientError::new(
                    ClientErrorCode::InvalidRequest,
                    format!("duplicate route path '{}'", op.path),
                    DeliveryCertainty::NotSent,
                ));
            }
            if op.limits.request_bytes == 0
                || op.limits.request_bytes > SERVICE_MAX_REQUEST_BYTES
                || op.limits.timeout_ms == 0
                || op.limits.timeout_ms > SERVICE_MAX_TIMEOUT_MS
            {
                return Err(WireClientError::new(
                    ClientErrorCode::InvalidRequest,
                    format!("Operation '{}' limits out of bounds", op.id),
                    DeliveryCertainty::NotSent,
                ));
            }
            match &op.response {
                ServiceOperationResponse::Unary {} => {
                    if op.limits.response_bytes == 0
                        || op.limits.response_bytes > SERVICE_MAX_RESPONSE_BYTES as u64
                    {
                        return Err(WireClientError::new(
                            ClientErrorCode::InvalidRequest,
                            format!("Unary operation '{}' responseBytes out of bounds", op.id),
                            DeliveryCertainty::NotSent,
                        ));
                    }
                }
                ServiceOperationResponse::Stream {
                    lifetime_ms,
                    idle_timeout_ms,
                } => {
                    if op.limits.response_bytes == 0
                        || op.limits.response_bytes > MAX_STREAM_TOTAL_BYTES
                    {
                        return Err(WireClientError::new(
                            ClientErrorCode::InvalidRequest,
                            format!("Stream operation '{}' responseBytes out of bounds", op.id),
                            DeliveryCertainty::NotSent,
                        ));
                    }
                    if let Some(lt) = lifetime_ms {
                        if *lt == 0 || *lt > MAX_STREAM_TIMEOUT_MS {
                            return Err(WireClientError::new(
                                ClientErrorCode::InvalidRequest,
                                format!("Stream operation '{}' lifetimeMs out of bounds", op.id),
                                DeliveryCertainty::NotSent,
                            ));
                        }
                    }
                    if let Some(idle) = idle_timeout_ms {
                        if *idle > MAX_STREAM_TIMEOUT_MS {
                            return Err(WireClientError::new(
                                ClientErrorCode::InvalidRequest,
                                format!("Stream operation '{}' idleTimeoutMs out of bounds", op.id),
                                DeliveryCertainty::NotSent,
                            ));
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum ServiceScope {
    ServiceRead {},
    Operation { operation: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeclaredCaller {
    pub caller: String,
    pub scope: ServiceScope,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ServiceBinding {
    pub service: String,
    pub descriptor_path: String,
    pub socket_path: String,
    pub endpoint_path: String,
    pub max_inflight: u32,
    pub limits: ServiceLimits,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stream_limits: Option<ServiceStreamLimits>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ServiceDeclaration {
    pub binding: ServiceBinding,
    #[serde(default)]
    pub callers: Vec<DeclaredCaller>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub devices: Option<Vec<ServiceScope>>,
}

impl ServiceDeclaration {
    pub fn validate(&self) -> Result<(), WireClientError> {
        let b = &self.binding;
        if !is_valid_service_id(&b.service)
            || !b.descriptor_path.starts_with('/')
            || b.descriptor_path.contains('\0')
            || !b.socket_path.starts_with('/')
            || b.socket_path.contains('\0')
            || b.socket_path.len() > 103
            || !is_valid_owner_route_path(&b.endpoint_path)
            || b.max_inflight == 0
            || b.max_inflight > SERVICE_MAX_INFLIGHT
            || b.limits.request_bytes == 0
            || b.limits.request_bytes > SERVICE_MAX_REQUEST_BYTES
            || b.limits.response_bytes == 0
            || b.limits.response_bytes > SERVICE_MAX_RESPONSE_BYTES as u64
            || b.limits.timeout_ms == 0
            || b.limits.timeout_ms > SERVICE_MAX_TIMEOUT_MS
        {
            return Err(WireClientError::new(
                ClientErrorCode::InvalidRequest,
                "Invalid service binding in declaration",
                DeliveryCertainty::NotSent,
            ));
        }
        if let Some(sl) = &b.stream_limits {
            if sl.response_bytes == 0
                || sl.response_bytes > MAX_STREAM_TOTAL_BYTES
                || sl.lifetime_ms == 0
                || sl.lifetime_ms > MAX_STREAM_TIMEOUT_MS
            {
                return Err(WireClientError::new(
                    ClientErrorCode::InvalidRequest,
                    "Invalid streamLimits in service binding",
                    DeliveryCertainty::NotSent,
                ));
            }
        }
        let mut seen_callers = HashSet::new();
        for entry in &self.callers {
            if !is_valid_node_id(&entry.caller) {
                return Err(WireClientError::new(
                    ClientErrorCode::InvalidRequest,
                    "Invalid caller node id in service declaration",
                    DeliveryCertainty::NotSent,
                ));
            }
            if let ServiceScope::Operation { operation } = &entry.scope {
                if !is_valid_operation_id(operation) {
                    return Err(WireClientError::new(
                        ClientErrorCode::InvalidRequest,
                        "Invalid operation id in caller scope",
                        DeliveryCertainty::NotSent,
                    ));
                }
            }
            let key = (entry.caller.as_str(), &entry.scope);
            if !seen_callers.insert(key) {
                return Err(WireClientError::new(
                    ClientErrorCode::InvalidRequest,
                    "duplicate caller scope",
                    DeliveryCertainty::NotSent,
                ));
            }
        }
        if let Some(devices) = &self.devices {
            let mut seen_devices = HashSet::new();
            for scope in devices {
                if let ServiceScope::Operation { operation } = scope {
                    if !is_valid_operation_id(operation) {
                        return Err(WireClientError::new(
                            ClientErrorCode::InvalidRequest,
                            "Invalid operation id in device scope",
                            DeliveryCertainty::NotSent,
                        ));
                    }
                }
                if !seen_devices.insert(scope) {
                    return Err(WireClientError::new(
                        ClientErrorCode::InvalidRequest,
                        "duplicate device scope",
                        DeliveryCertainty::NotSent,
                    ));
                }
            }
        }
        Ok(())
    }
}
