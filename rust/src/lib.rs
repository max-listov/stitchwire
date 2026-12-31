#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::unreachable,
    clippy::todo,
    clippy::unimplemented
)]

//! Minimal blocking Rust client and owner service ingress for the StitchWire local Unix door
//! (`agent.sock`).
//!
//! No TLS, no WebSocket and no async runtime: the local agent owns all broker connections and
//! credentials. Every blocking socket read, write, accept and backoff pause listens on a
//! cross-thread [`CancelToken`] via `poll(2)`, so callers and servers stop immediately from
//! another thread.

pub mod cancel;
pub mod client;
pub mod declarations;
pub mod error;
pub mod follow;
pub mod http_unix;
pub mod ingress;
mod ingress_accept;
mod ingress_http;
mod ingress_server;
mod ingress_socket;
mod ingress_watch;
pub mod paths;
pub mod types;

pub use cancel::CancelToken;
pub use client::{EventFeed, EventPublisher, ServiceStream, WireClient, WireClientOptions};
pub use declarations::{
    remove_service_declaration_file, write_service_declaration_file, write_service_descriptor_file,
    DeclarationFileOptions, DeclarationRemoveResult, DeclarationWriteResult,
};
pub use error::{
    classify_client_error, classify_event_ack, classify_event_error, classify_service_outcome,
    classify_stream_end, classify_stream_error, ClientErrorCode, DeliveryCertainty,
    WireClientError, WireFailureClassification, WireFailureDelivery, WireFailurePermanence,
    WireFailureRetry, WireFailureSide, WireFailureSource,
};
pub use follow::{
    FollowFeed, FollowItem, FollowOptions, FollowPermanentFailurePolicy, FollowPosition,
    FollowProblem, FollowState,
};
pub use ingress::{
    IngressHttpRequest, IngressResponse, IngressStreamWriter, ServiceCaller, ServiceIngress,
    ServiceIngressServer, ServiceIngressServerOptions,
};
pub use paths::{
    default_config_dir, default_event_drop_in_dir, default_node_config_path,
    default_service_drop_in_dir, default_state_dir, default_wire_socket_path,
    WireDropInPathOptions, WirePathOptions, WireProgramKind,
};
pub use types::{
    CallerProcess, DeclaredCaller, EventAck, EventErrorFrame, EventFrame, EventGapFrame, EventItem,
    EventResume, EventSubscribeRequest, EventSubscriptionStateFrame, LocalEventDeliveryCounts,
    NodePresence, PublishAccepted, PublishDeliveryUnknown, PublishOutcome, PublishRefused,
    PublishRequest, ServiceBinding, ServiceCallRequest, ServiceDeclaration, ServiceDescriptor,
    ServiceEffect, ServiceFailureOutcome, ServiceIngressEnvelope, ServiceLimits, ServiceOperation,
    ServiceOperationResponse, ServiceOutcome, ServiceResponseOutcome, ServiceResult, ServiceScope,
    ServiceStreamLimits, ServiceStreamRequest, StatusResponse, StatusResult, StreamChunkFrame,
    StreamEndFrame, StreamErrorFrame, StreamItem, DOOR_MAX_FRAME_BYTES, DOOR_MAX_REQUEST_BYTES,
    DOOR_MAX_RESPONSE_BYTES, LOCAL_API_VERSION, MAX_EVENT_BYTES, MAX_STREAM_CHUNK_BYTES,
    MAX_STREAM_TIMEOUT_MS, MAX_STREAM_TOTAL_BYTES, SERVICE_MAX_DECLARATION_BYTES,
    SERVICE_MAX_DESCRIPTOR_BYTES, SERVICE_MAX_INFLIGHT, SERVICE_MAX_REQUEST_BYTES,
    SERVICE_MAX_RESPONSE_BYTES, SERVICE_MAX_TIMEOUT_MS, SERVICE_TRACE_HEADER,
};
