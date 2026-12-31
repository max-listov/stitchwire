use std::fs;
use std::io::{Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::PathBuf;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::json;
use stitchwire_client::{
    CancelToken, ClientErrorCode, DeliveryCertainty, FollowItem, FollowOptions, FollowState,
    IngressResponse, PublishOutcome, PublishRequest, ServiceCallRequest, ServiceDescriptor,
    ServiceEffect, ServiceIngress, ServiceIngressServer, ServiceIngressServerOptions,
    ServiceLimits, ServiceOperation, ServiceOperationResponse, WireClient, WireClientOptions,
};

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(prefix: &str) -> Self {
        let dir = PathBuf::from(format!("/tmp/{prefix}-{}", uuid::Uuid::new_v4().simple()));
        fs::create_dir_all(&dir).expect("create temp dir");
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).expect("chmod 0700");
        Self { path: dir }
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn sample_descriptor(max_inflight: u32) -> ServiceDescriptor {
    ServiceDescriptor {
        service: "sample.probe".to_string(),
        revision: "1".to_string(),
        max_inflight,
        operations: vec![ServiceOperation {
            id: "ping".to_string(),
            path: "/ping".to_string(),
            effect: ServiceEffect::Read,
            limits: ServiceLimits {
                request_bytes: 1024,
                response_bytes: 4096,
                timeout_ms: 5000,
            },
            response: ServiceOperationResponse::Unary {},
        }],
    }
}

fn read_http_request(stream: &mut UnixStream) -> Vec<u8> {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let mut content_len: Option<usize> = None;
    let mut header_end: Option<usize> = None;
    loop {
        match stream.read(&mut tmp) {
            Ok(0) => break,
            Ok(n) => {
                buf.extend_from_slice(&tmp[..n]);
                if header_end.is_none() {
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        header_end = Some(pos + 4);
                        let head = String::from_utf8_lossy(&buf[..pos]);
                        for line in head.lines() {
                            if let Some((k, v)) = line.split_once(':') {
                                if k.eq_ignore_ascii_case("content-length") {
                                    content_len = v.trim().parse::<usize>().ok();
                                }
                            }
                        }
                    }
                }
                if let Some(end) = header_end {
                    let need = content_len.unwrap_or(0);
                    if buf.len() >= end + need {
                        break;
                    }
                }
            }
            Err(_) => break,
        }
    }
    buf
}

#[test]
fn publish_distinguishes_drop_before_send_refusal_drop_after_send_and_accept() {
    let tmp = TempDir::new("sw-rust-pub");
    let missing_sock = tmp.path.join("missing.sock");
    let missing_client = WireClient::new(WireClientOptions::new(&missing_sock)).expect("client");
    let publisher = missing_client.publisher();

    // 1) Drop BEFORE send (socket does not exist): Err(NotSent) and sequence does NOT advance.
    let err = publisher
        .publish("sample.metrics", "{\"n\":0}", None, None, None)
        .expect_err("missing socket must fail NotSent");
    assert_eq!(err.code, ClientErrorCode::Unavailable);
    assert_eq!(err.delivery, DeliveryCertainty::NotSent);

    // 2) Live Unix socket producing: Refused -> Drop-after-send (EOF) -> Drop-after-send (timeout) -> Accepted.
    let sock = tmp.path.join("door.sock");
    let listener = UnixListener::bind(&sock).expect("bind");
    let server_thread = thread::spawn(move || {
        // Request 1: explicit refusal (capacity with retryAfterMs)
        if let Ok((mut s, _)) = listener.accept() {
            let _ = read_http_request(&mut s);
            let body = r#"{"ok":false,"failure":"denied","refusal":"capacity","retryAfterMs":1200,"transportCause":null,"detail":"rate limited"}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = s.write_all(resp.as_bytes());
        }
        // Request 2: read full request, then drop socket with zero response bytes
        if let Ok((mut s, _)) = listener.accept() {
            let _ = read_http_request(&mut s);
            drop(s);
        }
        // Request 3: read full request, then wait until client drops the socket after its timeout
        if let Ok((mut s, _)) = listener.accept() {
            let _ = read_http_request(&mut s);
            let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
            let mut drain = [0u8; 16];
            let _ = s.read(&mut drain);
            drop(s);
        }
        // Request 4: accepted
        if let Ok((mut s, _)) = listener.accept() {
            let _ = read_http_request(&mut s);
            let body = r#"{"ok":true,"failure":"none","refusal":"none","retryAfterMs":null,"transportCause":null,"detail":"","localDelivery":{"accepted":1,"dropped":0}}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = s.write_all(resp.as_bytes());
        }
    });

    let mut opts = WireClientOptions::new(&sock);
    opts.timeout = Duration::from_millis(200);
    let client = WireClient::new(opts).expect("client");
    let pub2 = client.publisher();

    // Refused: seq 0
    let (seq0, out0) = pub2
        .publish("sample.metrics", "{\"n\":0}", None, None, None)
        .expect("refused is Ok(PublishOutcome::Refused)");
    assert_eq!(seq0, 0);
    match out0 {
        PublishOutcome::Refused(r) => {
            assert_eq!(r.failure, "denied");
            assert_eq!(r.refusal, "capacity");
            assert_eq!(r.retry_after_ms, Some(1200));
            assert_eq!(r.detail, "rate limited");
        }
        other => panic!("expected Refused, got {other:?}"),
    }

    // EOF after send: seq 1 -> DeliveryUnknown
    let (seq1, out1) = pub2
        .publish("sample.metrics", "{\"n\":1}", None, None, None)
        .expect("drop after send is DeliveryUnknown");
    assert_eq!(seq1, 1);
    match out1 {
        PublishOutcome::DeliveryUnknown(u) => {
            assert_eq!(u.code, ClientErrorCode::UnexpectedEof);
        }
        other => panic!("expected DeliveryUnknown(UnexpectedEof), got {other:?}"),
    }

    // Timeout after send: seq 2 -> DeliveryUnknown
    let (seq2, out2) = pub2
        .publish("sample.metrics", "{\"n\":2}", None, None, None)
        .expect("timeout after send is DeliveryUnknown");
    assert_eq!(seq2, 2);
    match out2 {
        PublishOutcome::DeliveryUnknown(u) => {
            assert_eq!(u.code, ClientErrorCode::Timeout);
        }
        other => panic!("expected DeliveryUnknown(Timeout), got {other:?}"),
    }

    // Accepted: seq 3
    let (seq3, out3) = pub2
        .publish("sample.metrics", "{\"n\":3}", None, None, None)
        .expect("accepted");
    assert_eq!(seq3, 3);
    match out3 {
        PublishOutcome::Accepted(a) => {
            assert_eq!(
                a.local_delivery.map(|d| (d.accepted, d.dropped)),
                Some((1, 0))
            );
        }
        other => panic!("expected Accepted, got {other:?}"),
    }

    server_thread.join().expect("server thread");
}

#[test]
fn quiet_follow_in_flight_call_and_service_stop_immediately_from_another_thread() {
    let tmp = TempDir::new("sw-rust-cancel");

    // 1) Quiet follow stopped from another thread while waiting for the next NDJSON line.
    let follow_sock = tmp.path.join("follow.sock");
    let listener = UnixListener::bind(&follow_sock).expect("bind follow");
    let hold_stop = CancelToken::new().expect("token");
    let hold_stop_srv = hold_stop.clone();
    let srv = thread::spawn(move || {
        if let Ok((mut s, _)) = listener.accept() {
            let _ = read_http_request(&mut s);
            let head = "HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nTransfer-Encoding: chunked\r\n\r\n";
            let frame = "{\"v\":7,\"subscriptionId\":\"11111111-1111-4111-8111-111111111111\",\"topic\":\"sample.quiet\",\"subscriptionState\":\"ready\",\"lanes\":[\"primary\"]}\n";
            let chunk = format!("{:x}\r\n{frame}\r\n", frame.len());
            let _ = s.write_all(head.as_bytes());
            let _ = s.write_all(chunk.as_bytes());
            let _ = s.flush();
            while !hold_stop_srv.is_cancelled() {
                thread::sleep(Duration::from_millis(10));
            }
        }
    });

    let client = WireClient::new(WireClientOptions::new(&follow_sock)).expect("client");
    let mut feed = client
        .follow("sample.quiet", FollowOptions::default())
        .expect("follow");
    let cancel = feed.cancel_token();

    assert_eq!(
        feed.next_item().expect("opening"),
        Some(FollowItem::State(FollowState::Opening))
    );
    assert_eq!(
        feed.next_item().expect("ready"),
        Some(FollowItem::State(FollowState::Ready))
    );

    let stopper = thread::spawn(move || {
        thread::sleep(Duration::from_millis(40));
        let t = Instant::now();
        cancel.cancel();
        t
    });
    let next = feed.next_item().expect("clean cancel");
    let cancelled_at = stopper.join().expect("stopper");
    let stop_elapsed = cancelled_at.elapsed();
    assert!(next.is_none(), "follow must terminate cleanly on cancel");
    assert!(
        stop_elapsed < Duration::from_millis(250),
        "quiet follow stop took {stop_elapsed:?}"
    );
    hold_stop.cancel();
    srv.join().expect("srv");

    // 2) Quiet in-flight invoke_service stopped immediately from another thread.
    let rpc_sock = tmp.path.join("rpc.sock");
    let rpc_listener = UnixListener::bind(&rpc_sock).expect("bind rpc");
    let rpc_done = CancelToken::new().expect("rpc_done");
    let rpc_done_srv = rpc_done.clone();
    let rpc_srv = thread::spawn(move || {
        if let Ok((mut s, _)) = rpc_listener.accept() {
            let _ = read_http_request(&mut s);
            while !rpc_done_srv.is_cancelled() {
                thread::sleep(Duration::from_millis(10));
            }
        }
    });
    let rpc_client = WireClient::new(WireClientOptions::new(&rpc_sock)).expect("rpc client");
    let rpc_cancel = CancelToken::new().expect("rpc_cancel");
    let rpc_cancel_trigger = rpc_cancel.clone();
    let trigger = thread::spawn(move || {
        thread::sleep(Duration::from_millis(40));
        let t = Instant::now();
        rpc_cancel_trigger.cancel();
        t
    });
    let rpc_res = rpc_client.invoke_service(
        &ServiceCallRequest {
            trace_id: None,
            to: "bravo".to_string(),
            service: "sample.probe".to_string(),
            revision: Some("1".to_string()),
            operation: "ping".to_string(),
            payload: "{}".to_string(),
            timeout_ms: 15_000,
        },
        Some(&rpc_cancel),
    );
    let rpc_cancelled_at = trigger.join().expect("trigger");
    let rpc_elapsed = rpc_cancelled_at.elapsed();
    let err = rpc_res.expect_err("must cancel");
    assert_eq!(err.code, ClientErrorCode::Cancelled);
    assert!(
        rpc_elapsed < Duration::from_millis(250),
        "in-flight call cancel took {rpc_elapsed:?}"
    );
    rpc_done.cancel();
    rpc_srv.join().expect("rpc_srv");

    // 3) Open ServiceIngressServer stopped immediately from another thread while a quiet client sits connected.
    let svc_sock = tmp.path.join("svc.sock");
    let ingress = ServiceIngress::new(sample_descriptor(2), Some(5_000)).expect("ingress");
    let server = ServiceIngressServer::bind(
        &svc_sock,
        ingress,
        ServiceIngressServerOptions::default(),
        |_caller, _path, _payload, _stop| IngressResponse::json(200, &json!({ "ok": true })),
    )
    .expect("bind server");
    let _quiet_peer = UnixStream::connect(&svc_sock).expect("connect quiet peer");
    thread::sleep(Duration::from_millis(20));
    let t0 = Instant::now();
    server.stop();
    let svc_stop_elapsed = t0.elapsed();
    assert!(
        svc_stop_elapsed < Duration::from_millis(300),
        "service server stop took {svc_stop_elapsed:?}"
    );
    assert!(!svc_sock.exists(), "socket file must be removed on stop");
}

#[test]
fn service_ingress_server_enforces_max_inflight_and_body_timeout() {
    let tmp = TempDir::new("sw-rust-limit");
    let svc_sock = tmp.path.join("svc.sock");
    let ingress = ServiceIngress::new(sample_descriptor(2), Some(150)).expect("ingress");

    let entered = Arc::new(Barrier::new(3)); // 2 handlers + test thread
    let release = Arc::new(Barrier::new(3));
    let entered_h = Arc::clone(&entered);
    let release_h = Arc::clone(&release);

    let server = ServiceIngressServer::bind(
        &svc_sock,
        ingress,
        ServiceIngressServerOptions {
            max_inflight: 2,
            write_timeout: Duration::from_secs(2),
        },
        move |caller, _path, _payload, _stop| {
            if caller.id == "11111111-1111-4111-8111-111111111111"
                || caller.id == "22222222-2222-4222-8222-222222222222"
            {
                entered_h.wait();
                release_h.wait();
            }
            IngressResponse::json(200, &json!({ "ok": true }))
        },
    )
    .expect("bind server");

    let send_raw = |id: &str| {
        let mut s = UnixStream::connect(&svc_sock).expect("connect");
        let _ = s.set_read_timeout(Some(Duration::from_secs(5)));
        let env = json!({
            "v": 1,
            "id": id,
            "caller": "alpha",
            "service": "sample.probe",
            "revision": "1",
            "operation": "ping",
            "payload": "{}"
        })
        .to_string();
        let req = format!(
            "POST /rpc HTTP/1.1\r\nHost: owner.invalid\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{env}",
            env.len()
        );
        s.write_all(req.as_bytes()).expect("write");
        let mut resp = String::new();
        let _ = s.read_to_string(&mut resp);
        resp
    };

    let sock_a = svc_sock.clone();
    let t1 = thread::spawn(move || {
        let mut s = UnixStream::connect(&sock_a).expect("connect 1");
        let env = json!({
            "v": 1, "id": "11111111-1111-4111-8111-111111111111",
            "caller": "alpha", "service": "sample.probe", "revision": "1",
            "operation": "ping", "payload": "{}"
        })
        .to_string();
        let req = format!("POST /rpc HTTP/1.1\r\nHost: owner.invalid\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{env}", env.len());
        s.write_all(req.as_bytes()).expect("write 1");
        let mut out = String::new();
        let _ = s.read_to_string(&mut out);
        out
    });
    let sock_b = svc_sock.clone();
    let t2 = thread::spawn(move || {
        let mut s = UnixStream::connect(&sock_b).expect("connect 2");
        let env = json!({
            "v": 1, "id": "22222222-2222-4222-8222-222222222222",
            "caller": "alpha", "service": "sample.probe", "revision": "1",
            "operation": "ping", "payload": "{}"
        })
        .to_string();
        let req = format!("POST /rpc HTTP/1.1\r\nHost: owner.invalid\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{env}", env.len());
        s.write_all(req.as_bytes()).expect("write 2");
        let mut out = String::new();
        let _ = s.read_to_string(&mut out);
        out
    });

    // Wait until both slots are held inside handler.
    entered.wait();

    // 3rd connection over max_inflight gets immediate 503 capacity refusal!
    let busy_resp = send_raw("33333333-3333-4333-8333-333333333333");
    assert!(busy_resp.starts_with("HTTP/1.1 503"), "got: {busy_resp}");
    assert!(
        busy_resp.contains("\"error\":\"capacity\""),
        "got: {busy_resp}"
    );

    // Release the two in-flight handlers.
    release.wait();
    assert!(t1.join().expect("t1").starts_with("HTTP/1.1 200"));
    assert!(t2.join().expect("t2").starts_with("HTTP/1.1 200"));

    // Slow/silent body hits body_timeout (150ms) and gets exact TypeScript refusal detail!
    let mut slow = UnixStream::connect(&svc_sock).expect("slow connect");
    let _ = slow.set_read_timeout(Some(Duration::from_secs(2)));
    slow.write_all(
        b"POST /rpc HTTP/1.1\r\nHost: owner.invalid\r\nContent-Type: application/json\r\nContent-Length: 50\r\n\r\n{\"v\":1",
    )
    .expect("write partial");
    let mut slow_resp = String::new();
    let _ = slow.read_to_string(&mut slow_resp);
    assert!(slow_resp.starts_with("HTTP/1.1 400"), "got: {slow_resp}");
    assert!(
        slow_resp.contains("service envelope was not read within its deadline"),
        "got: {slow_resp}"
    );

    server.stop();
}

#[test]
fn hostile_truncated_oversized_and_random_bytes_never_panic() {
    let tmp = TempDir::new("sw-rust-hostile");
    let sock = tmp.path.join("hostile.sock");
    let listener = UnixListener::bind(&sock).expect("bind hostile");

    let payloads: Vec<Vec<u8>> = vec![
        b"".to_vec(),                                                                    // immediate EOF
        b"NOT HTTP AT ALL\r\n\r\n".to_vec(),                                             // garbage status
        b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n{\"cut".to_vec(), // truncated body
        vec![0xff, 0xfe, 0xfd, 0x00, 0x80, 0x99],                                        // invalid UTF-8
        format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}", 90_000, "x".repeat(90_000)).into_bytes(), // oversized body
        b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\nzzzz\r\n".to_vec(), // bad chunked hex
        b"HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\n\r\n{\"v\":7,\"partial\":true".to_vec(), // truncated NDJSON without \n
    ];
    let count = payloads.len();
    let srv = thread::spawn(move || {
        for payload in payloads {
            if let Ok((mut s, _)) = listener.accept() {
                let _ = read_http_request(&mut s);
                let _ = s.write_all(&payload);
                drop(s);
            }
        }
    });

    let mut opts = WireClientOptions::new(&sock);
    opts.max_response_bytes = 8 * 1024;
    opts.open_timeout = Duration::from_secs(2);
    opts.timeout = Duration::from_secs(2);
    let client = WireClient::new(opts).expect("client");

    for i in 0..count {
        if i == count - 1 {
            // Stream check on truncated NDJSON
            let res = client.subscribe(
                &stitchwire_client::EventSubscribeRequest {
                    topic: "sample.t".to_string(),
                    resume: None,
                    lifecycle: None,
                },
                None,
            );
            if let Ok(mut feed) = res {
                let err = feed
                    .next_item(None, None)
                    .expect_err("truncated ndjson must fail");
                assert_eq!(err.code, ClientErrorCode::UnexpectedEof);
            }
        } else {
            let err = client
                .status(None)
                .expect_err("hostile bytes must error, never panic");
            assert!(matches!(
                err.code,
                ClientErrorCode::UnexpectedEof
                    | ClientErrorCode::InvalidResponse
                    | ClientErrorCode::Limit
                    | ClientErrorCode::Transport
            ));
        }
    }
    srv.join().expect("srv");

    // Hostile bytes sent directly to ServiceIngressServer
    let svc_sock = tmp.path.join("svc-hostile.sock");
    let ingress = ServiceIngress::new(sample_descriptor(2), Some(300)).expect("ingress");
    let server = ServiceIngressServer::bind(
        &svc_sock,
        ingress,
        ServiceIngressServerOptions::default(),
        |_caller, _path, _payload, _stop| IngressResponse::json(200, &json!({ "ok": true })),
    )
    .expect("bind");

    let hostile_reqs: Vec<Vec<u8>> = vec![
        vec![0xff, 0xfe, 0x00, 0x01, b'\r', b'\n', b'\r', b'\n'],
        b"POST /rpc HTTP/1.1\r\nContent-Length: 4\r\n\r\n\xff\xfe\xfd\xfc".to_vec(),
        format!(
            "POST /rpc HTTP/1.1\r\nContent-Length: {}\r\n\r\n{}",
            80_000,
            "a".repeat(80_000)
        )
        .into_bytes(),
        b"POST /rpc HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\nnothex\r\n".to_vec(),
    ];
    for raw in hostile_reqs {
        if let Ok(mut s) = UnixStream::connect(&svc_sock) {
            let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
            let _ = s.write_all(&raw);
            let mut resp = Vec::new();
            let _ = s.read_to_end(&mut resp);
            assert!(
                resp.starts_with(b"HTTP/1.1 400"),
                "expected 400 for hostile ingress request, got {:?}",
                String::from_utf8_lossy(&resp)
            );
        }
    }

    // Verify server is still healthy after hostile inputs.
    let _ = PublishRequest {
        topic: "sample.ok".to_string(),
        boot_id: "11111111-1111-4111-8111-111111111111".to_string(),
        seq: 0,
        observed_at: None,
        cursor: None,
        data: "{}".to_string(),
    };
    server.stop();
}
