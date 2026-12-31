use std::collections::BTreeMap;

use serde_json::Value;
use stitchwire_client::error::{
    classify_client_error, classify_event_ack, classify_event_error, classify_service_outcome,
    classify_stream_end, classify_stream_error, ClientErrorCode, DeliveryCertainty,
    WireClientError, WireFailureClassification,
};
use stitchwire_client::ingress::{IngressHttpRequest, IngressResponse, ServiceIngress};
use stitchwire_client::paths::{
    default_config_dir, default_event_drop_in_dir, default_service_drop_in_dir, default_state_dir,
    default_wire_socket_path, WireDropInPathOptions, WirePathOptions,
};
use stitchwire_client::types::{
    parse_event_ack_value, parse_event_item_value, parse_service_result_value, parse_status_value,
    parse_stream_item_value, EventItem, ServiceDeclaration, ServiceDescriptor, StreamItem,
    DOOR_MAX_FRAME_BYTES, DOOR_MAX_REQUEST_BYTES, DOOR_MAX_RESPONSE_BYTES, DOOR_PATH_CALL,
    DOOR_PATH_INVOKE_SERVICE, DOOR_PATH_PUBLISH, DOOR_PATH_STATUS, DOOR_PATH_STREAM,
    DOOR_PATH_SUBSCRIBE, LOCAL_API_VERSION, MAX_EVENT_BYTES, MAX_STREAM_CHUNK_BYTES,
    MAX_STREAM_TIMEOUT_MS, MAX_STREAM_TOTAL_BYTES, SERVICE_MAX_DECLARATION_BYTES,
    SERVICE_MAX_DESCRIPTOR_BYTES, SERVICE_MAX_INFLIGHT, SERVICE_MAX_REQUEST_BYTES,
    SERVICE_MAX_RESPONSE_BYTES, SERVICE_MAX_TIMEOUT_MS, SERVICE_TRACE_HEADER,
};

const FIXTURE_JSON: &str =
    include_str!("../../packages/contracts/fixtures/door-contract-examples.json");

fn load_fixture() -> Value {
    serde_json::from_str(FIXTURE_JSON).expect("embedded fixture JSON must parse")
}

#[test]
fn door_constants_and_routes_match_typescript_generator() {
    let fx = load_fixture();
    assert_eq!(fx["doorVersion"].as_i64(), Some(LOCAL_API_VERSION));
    assert_eq!(fx["traceHeader"].as_str(), Some(SERVICE_TRACE_HEADER));
    assert_eq!(fx["doorPaths"]["status"].as_str(), Some(DOOR_PATH_STATUS));
    assert_eq!(fx["doorPaths"]["call"].as_str(), Some(DOOR_PATH_CALL));
    assert_eq!(fx["doorPaths"]["stream"].as_str(), Some(DOOR_PATH_STREAM));
    assert_eq!(fx["doorPaths"]["publish"].as_str(), Some(DOOR_PATH_PUBLISH));
    assert_eq!(
        fx["doorPaths"]["subscribe"].as_str(),
        Some(DOOR_PATH_SUBSCRIBE)
    );
    assert_eq!(
        fx["doorPaths"]["invokeService"].as_str(),
        Some(DOOR_PATH_INVOKE_SERVICE)
    );

    let b = &fx["bounds"];
    assert_eq!(
        b["DOOR_MAX_REQUEST_BYTES"].as_u64(),
        Some(DOOR_MAX_REQUEST_BYTES as u64)
    );
    assert_eq!(
        b["DOOR_MAX_RESPONSE_BYTES"].as_u64(),
        Some(DOOR_MAX_RESPONSE_BYTES as u64)
    );
    assert_eq!(
        b["DOOR_MAX_FRAME_BYTES"].as_u64(),
        Some(DOOR_MAX_FRAME_BYTES as u64)
    );
    assert_eq!(b["MAX_EVENT_BYTES"].as_u64(), Some(MAX_EVENT_BYTES as u64));
    assert_eq!(
        b["MAX_STREAM_CHUNK_BYTES"].as_u64(),
        Some(MAX_STREAM_CHUNK_BYTES as u64)
    );
    assert_eq!(
        b["MAX_STREAM_TOTAL_BYTES"].as_u64(),
        Some(MAX_STREAM_TOTAL_BYTES)
    );
    assert_eq!(
        b["MAX_STREAM_TIMEOUT_MS"].as_u64(),
        Some(MAX_STREAM_TIMEOUT_MS)
    );
    assert_eq!(
        b["SERVICE_MAX_REQUEST_BYTES"].as_u64(),
        Some(SERVICE_MAX_REQUEST_BYTES as u64)
    );
    assert_eq!(
        b["SERVICE_MAX_RESPONSE_BYTES"].as_u64(),
        Some(SERVICE_MAX_RESPONSE_BYTES as u64)
    );
    assert_eq!(
        b["SERVICE_MAX_TIMEOUT_MS"].as_u64(),
        Some(SERVICE_MAX_TIMEOUT_MS)
    );
    assert_eq!(
        b["SERVICE_MAX_INFLIGHT"].as_u64(),
        Some(SERVICE_MAX_INFLIGHT as u64)
    );
    assert_eq!(
        b["SERVICE_MAX_DECLARATION_BYTES"].as_u64(),
        Some(SERVICE_MAX_DECLARATION_BYTES as u64)
    );
    assert_eq!(
        b["SERVICE_MAX_DESCRIPTOR_BYTES"].as_u64(),
        Some(SERVICE_MAX_DESCRIPTOR_BYTES as u64)
    );
}

#[test]
fn default_path_cases_match_typescript() {
    let fx = load_fixture();
    for case in fx["defaultPathCases"].as_array().expect("defaultPathCases") {
        let name = case["name"].as_str().unwrap_or("unnamed");
        let opts_v = &case["options"];
        let mut env_map = BTreeMap::new();
        if let Some(obj) = opts_v["env"].as_object() {
            for (k, v) in obj {
                if let Some(s) = v.as_str() {
                    env_map.insert(k.clone(), s.to_string());
                }
            }
        }
        let path_opts = WirePathOptions {
            kind: None,
            root: opts_v["root"].as_str().map(ToOwned::to_owned),
            home_dir: opts_v["homeDir"].as_str().map(ToOwned::to_owned),
            env: Some(env_map),
            platform: opts_v["platform"].as_str().map(ToOwned::to_owned),
            euid: opts_v["euid"].as_u64().map(|n| n as u32),
        };
        let drop_opts = WireDropInPathOptions {
            paths: path_opts.clone(),
            config_path: None,
        };
        if case["ok"].as_bool() == Some(true) {
            assert_eq!(
                default_wire_socket_path(&path_opts)
                    .expect(name)
                    .to_string_lossy(),
                case["socketPath"].as_str().expect("socketPath"),
                "socketPath mismatch in {name}"
            );
            assert_eq!(
                default_config_dir(&path_opts)
                    .expect(name)
                    .to_string_lossy(),
                case["configDir"].as_str().expect("configDir"),
                "configDir mismatch in {name}"
            );
            assert_eq!(
                default_state_dir(&path_opts).expect(name).to_string_lossy(),
                case["stateDir"].as_str().expect("stateDir"),
                "stateDir mismatch in {name}"
            );
            assert_eq!(
                default_service_drop_in_dir(&drop_opts)
                    .expect(name)
                    .to_string_lossy(),
                case["serviceDropInDir"].as_str().expect("serviceDropInDir"),
                "serviceDropInDir mismatch in {name}"
            );
            assert_eq!(
                default_event_drop_in_dir(&drop_opts)
                    .expect(name)
                    .to_string_lossy(),
                case["eventDropInDir"].as_str().expect("eventDropInDir"),
                "eventDropInDir mismatch in {name}"
            );
        } else {
            assert!(
                default_wire_socket_path(&path_opts).is_err(),
                "expected error in {name}"
            );
        }
    }
}

#[test]
fn status_cases_match_typescript() {
    let fx = load_fixture();
    for case in fx["statusCases"].as_array().expect("statusCases") {
        let name = case["name"].as_str().unwrap_or("unnamed");
        let parsed = parse_status_value(case["raw"].clone());
        if case["expectedOk"].as_bool() == Some(true) {
            let status = parsed.unwrap_or_else(|e| panic!("status case {name} failed: {e}"));
            assert_eq!(
                status.parsed.node_id,
                case["expectedNodeId"].as_str().expect("expectedNodeId"),
                "nodeId mismatch in {name}"
            );
            assert_eq!(
                Some(status.parsed.connected),
                case["expectedConnected"].as_bool(),
                "connected mismatch in {name}"
            );
            let exp_nodes = case["expectedNodes"].as_array().expect("expectedNodes");
            assert_eq!(status.parsed.nodes.len(), exp_nodes.len(), "{name}");
            for (got, exp) in status.parsed.nodes.iter().zip(exp_nodes.iter()) {
                assert_eq!(
                    got.node_id,
                    exp["nodeId"].as_str().expect("nodeId"),
                    "{name}"
                );
                assert_eq!(Some(got.online), exp["online"].as_bool(), "{name}");
                assert_eq!(got.zone.as_deref(), exp["zone"].as_str(), "{name}");
                assert_eq!(got.country.as_deref(), exp["country"].as_str(), "{name}");
            }
            assert_eq!(
                status.raw, case["raw"],
                "raw JSON must stay untouched in {name}"
            );
        } else {
            let err = parsed.expect_err(name);
            assert_eq!(
                Some(err.code.as_str()),
                case["expectedErrorCode"].as_str(),
                "error code mismatch in {name}"
            );
        }
    }
}

fn assert_classification(got: Option<WireFailureClassification>, expected: &Value, name: &str) {
    if expected.is_null() {
        assert!(
            got.is_none(),
            "expected None classification in {name}, got {got:?}"
        );
        return;
    }
    let got_val = serde_json::to_value(got.expect("expected Some classification")).expect("json");
    assert_eq!(&got_val, expected, "classification mismatch in {name}");
}

#[test]
fn publish_event_stream_and_service_cases_match_typescript() {
    let fx = load_fixture();

    for case in fx["publishCases"].as_array().expect("publishCases") {
        let name = case["name"].as_str().unwrap_or("unnamed");
        let parsed = parse_event_ack_value(case["raw"].clone());
        if case["expectedOk"].as_bool() == Some(true) {
            let ack = parsed.unwrap_or_else(|e| panic!("publish case {name} failed: {e}"));
            assert_eq!(Some(ack.ok), case["expectedAccepted"].as_bool(), "{name}");
            assert_classification(
                classify_event_ack(&ack),
                &case["expectedClassification"],
                name,
            );
        } else {
            let err = parsed.expect_err(name);
            assert_eq!(
                Some(err.code.as_str()),
                case["expectedErrorCode"].as_str(),
                "{name}"
            );
        }
    }

    for case in fx["eventItemCases"].as_array().expect("eventItemCases") {
        let name = case["name"].as_str().unwrap_or("unnamed");
        let parsed = parse_event_item_value(case["raw"].clone());
        if case["expectedOk"].as_bool() == Some(true) {
            let item = parsed.unwrap_or_else(|e| panic!("event case {name} failed: {e}"));
            let kind = match &item {
                EventItem::Subscription(_) => "subscription",
                EventItem::Event { .. } => "event",
                EventItem::Gap(_) => "gap",
                EventItem::Error(_) => "error",
            };
            assert_eq!(Some(kind), case["expectedKind"].as_str(), "{name}");
            if let EventItem::Event { data, .. } = &item {
                assert_eq!(
                    std::str::from_utf8(data).ok(),
                    case["expectedText"].as_str(),
                    "{name}"
                );
            }
            if let EventItem::Error(frame) = &item {
                assert_classification(
                    classify_event_error(frame),
                    &case["expectedClassification"],
                    name,
                );
            }
        } else {
            let err = parsed.expect_err(name);
            assert_eq!(
                Some(err.code.as_str()),
                case["expectedErrorCode"].as_str(),
                "{name}"
            );
        }
    }

    for case in fx["streamItemCases"].as_array().expect("streamItemCases") {
        let name = case["name"].as_str().unwrap_or("unnamed");
        let parsed = parse_stream_item_value(case["raw"].clone());
        if case["expectedOk"].as_bool() == Some(true) {
            let item = parsed.unwrap_or_else(|e| panic!("stream case {name} failed: {e}"));
            let kind = match &item {
                StreamItem::Chunk { .. } => "chunk",
                StreamItem::End(_) => "end",
                StreamItem::Error(_) => "error",
            };
            assert_eq!(Some(kind), case["expectedKind"].as_str(), "{name}");
            if let StreamItem::Chunk { data, .. } = &item {
                assert_eq!(
                    std::str::from_utf8(data).ok(),
                    case["expectedText"].as_str(),
                    "{name}"
                );
            }
            assert_eq!(
                Some(item.is_planned_end()),
                case["expectedPlannedEnd"].as_bool(),
                "{name}"
            );
            assert_eq!(
                item.non_completed_reason(),
                case["expectedStreamEndReason"].as_str(),
                "{name}"
            );
            let cls = match &item {
                StreamItem::Chunk { .. } => None,
                StreamItem::End(e) => classify_stream_end(e),
                StreamItem::Error(e) => classify_stream_error(e),
            };
            assert_classification(cls, &case["expectedClassification"], name);
        } else {
            let err = parsed.expect_err(name);
            assert_eq!(
                Some(err.code.as_str()),
                case["expectedErrorCode"].as_str(),
                "{name}"
            );
        }
    }

    for case in fx["serviceResultCases"]
        .as_array()
        .expect("serviceResultCases")
    {
        let name = case["name"].as_str().unwrap_or("unnamed");
        let parsed = parse_service_result_value(case["raw"].clone());
        if case["expectedOk"].as_bool() == Some(true) {
            let res = parsed.unwrap_or_else(|e| panic!("service case {name} failed: {e}"));
            assert_classification(
                classify_service_outcome(&res.outcome),
                &case["expectedClassification"],
                name,
            );
        } else {
            let err = parsed.expect_err(name);
            assert_eq!(
                Some(err.code.as_str()),
                case["expectedErrorCode"].as_str(),
                "{name}"
            );
        }
    }

    for case in fx["clientErrorClassificationCases"]
        .as_array()
        .expect("clientErrorClassificationCases")
    {
        let name = case["name"].as_str().unwrap_or("unnamed");
        let code: ClientErrorCode =
            serde_json::from_value(case["code"].clone()).expect("client code");
        let delivery: DeliveryCertainty =
            serde_json::from_value(case["delivery"].clone()).expect("delivery");
        let mut err = WireClientError::new(code, name, delivery);
        if let Some(status) = case["metadata"]["status"].as_u64() {
            err = err.with_status(status as u16);
        }
        if let Some(origin) = case["metadata"]["cancellationOrigin"].as_str() {
            err = err.with_cancellation_origin(origin);
        }
        assert_classification(
            Some(classify_client_error(&err)),
            &case["expectedClassification"],
            name,
        );
    }
}

#[test]
fn declarations_and_service_ingress_match_typescript_exact_refusals() {
    let fx = load_fixture();

    for case in fx["declarationCases"].as_array().expect("declarationCases") {
        let name = case["name"].as_str().unwrap_or("unnamed");
        let parsed: Result<ServiceDeclaration, _> = serde_json::from_value(case["raw"].clone());
        let ok = parsed.is_ok_and(|d| d.validate().is_ok());
        assert_eq!(
            Some(ok),
            case["expectedOk"].as_bool(),
            "declaration verdict mismatch in {name}"
        );
    }

    let descriptor: ServiceDescriptor =
        serde_json::from_value(fx["ingress"]["descriptor"].clone()).expect("descriptor");
    let ingress = ServiceIngress::new(descriptor, Some(2_000)).expect("ingress");

    for case in fx["ingress"]["cases"].as_array().expect("ingress.cases") {
        let name = case["name"].as_str().unwrap_or("unnamed");
        let mut headers = BTreeMap::new();
        if let Some(obj) = case["headers"].as_object() {
            for (k, v) in obj {
                if let Some(s) = v.as_str() {
                    headers.insert(k.clone(), s.to_string());
                }
            }
        }
        let req = IngressHttpRequest {
            method: case["method"].as_str().expect("method").to_string(),
            headers,
            body: case["body"].as_str().expect("body").as_bytes().to_vec(),
        };
        let mut captured_caller = None;
        let mut captured_path = None;
        let mut captured_payload = None;
        let resp = ingress.dispatch(&req, |caller, path, payload| {
            let op = caller.operation.clone();
            captured_caller = Some(caller);
            captured_path = Some(path.to_string());
            captured_payload = Some(payload.to_string());
            IngressResponse::json(200, &serde_json::json!({ "ok": true, "operation": op }))
        });
        let (status, body_val) = match resp {
            IngressResponse::Json { status, body } => (
                status,
                serde_json::from_str::<Value>(&body).expect("json body"),
            ),
            _ => panic!("unexpected response variant in {name}"),
        };
        assert_eq!(
            Some(status as u64),
            case["expectedStatus"].as_u64(),
            "status mismatch in {name}"
        );
        assert_eq!(body_val, case["expectedBody"], "body mismatch in {name}");
        if status == 200 {
            assert_eq!(
                captured_path.as_deref(),
                case["expectedForwardedPath"].as_str(),
                "path mismatch in {name}"
            );
            assert_eq!(
                captured_payload.as_deref(),
                case["expectedPayload"].as_str(),
                "payload mismatch in {name}"
            );
            let got_caller =
                serde_json::to_value(captured_caller.expect("caller")).expect("caller json");
            assert_eq!(
                got_caller, case["expectedCaller"],
                "caller mismatch in {name}"
            );
        }
    }
}
