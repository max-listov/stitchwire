//! Interactive NDJSON driver and standalone soak/probe example for `stitchwire-client`.
//!
//! Modes:
//! - Default (stdin/stdout NDJSON): driven by `test/rust-client.test.ts` against a real StitchWire
//!   broker and agents.
//! - `--self-test-linux`: runs a self-contained local Unix socket smoke test (3-way publish,
//!   follow cancel, bounded service ingress, and hostile bytes under `panic = "abort"`), printing
//!   one JSON verdict line. Useful for verifying cross-compiled Linux x64/arm64 binaries on Linux.
//! - `--soak <N>`: runs a self-contained continuous load loop publishing, reading, and
//!   serving RPC calls over local Unix sockets for `<N>` seconds (default 600) and prints
//!   start/mid/end RSS KiB.

use std::io::{self, BufRead, Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use stitchwire_client::{
    write_service_declaration_file, write_service_descriptor_file, CancelToken,
    DeclarationFileOptions, DeclaredCaller, EventPublisher, FollowItem, FollowOptions, FollowState,
    IngressResponse, PublishOutcome, ServiceBinding, ServiceCallRequest, ServiceDeclaration,
    ServiceDescriptor, ServiceEffect, ServiceIngress, ServiceIngressServer,
    ServiceIngressServerOptions, ServiceLimits, ServiceOperation, ServiceOperationResponse,
    ServiceOutcome, ServiceScope, ServiceStreamLimits, ServiceStreamRequest, StreamItem,
    WireClient, WireClientOptions,
};

fn read_rss_and_threads() -> (u64, u64) {
    #[cfg(target_os = "linux")]
    {
        let mut rss = 0u64;
        let mut threads = 0u64;
        if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
            for line in status.lines() {
                if let Some(rest) = line.strip_prefix("VmRSS:") {
                    if let Some(num) = rest.split_whitespace().next() {
                        if let Ok(kib) = num.parse::<u64>() {
                            rss = kib;
                        }
                    }
                } else if let Some(rest) = line.strip_prefix("Threads:") {
                    if let Some(num) = rest.split_whitespace().next() {
                        if let Ok(t) = num.parse::<u64>() {
                            threads = t;
                        }
                    }
                }
            }
        }
        (rss, threads)
    }
    #[cfg(target_os = "macos")]
    {
        let pid = std::process::id().to_string();
        let mut rss = 0u64;
        if let Ok(out) = std::process::Command::new("ps")
            .args(["-o", "rss=", "-p", &pid])
            .output()
        {
            if let Ok(s) = std::str::from_utf8(&out.stdout) {
                if let Ok(kib) = s.trim().parse::<u64>() {
                    rss = kib;
                }
            }
        }
        (rss, 0)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        (0, 0)
    }
}

fn read_http_req_target(stream: &mut UnixStream) -> String {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let mut header_end: Option<usize> = None;
    let mut content_len: Option<usize> = None;
    loop {
        match stream.read(&mut tmp) {
            Ok(0) | Err(_) => break,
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
                    let expected = content_len.unwrap_or(0);
                    if buf.len() >= end + expected {
                        break;
                    }
                }
            }
        }
    }
    let first_line = String::from_utf8_lossy(&buf)
        .lines()
        .next()
        .unwrap_or("")
        .to_string();
    first_line
        .split_whitespace()
        .nth(1)
        .unwrap_or("")
        .to_string()
}

fn run_hostile_panic_abort_probe(dir: &std::path::Path) -> Result<u64, String> {
    let sock = dir.join("hostile.sock");
    let listener = UnixListener::bind(&sock).map_err(|e| format!("bind hostile: {e}"))?;
    let server = thread::spawn(move || {
        let payloads: [&[u8]; 4] = [
            b"HTTP/1.1 200 OK\r\nContent-Length: 999\r\n\r\n{\"partial\":",
            b"HTTP/1.1 200 OK\r\nContent-Length: 999999999\r\n\r\n",
            &[0xff, 0xfe, 0x00, 0x80, 0x01, 0x99, 0x10, 0x20, 0xfe, 0xff],
            b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 13\r\n\r\n{\"wrong\":123}",
        ];
        for payload in payloads {
            if let Ok((mut s, _)) = listener.accept() {
                let _ = read_http_req_target(&mut s);
                let _ = s.write_all(payload);
            }
        }
    });

    let client = WireClient::new(WireClientOptions::new(&sock))
        .map_err(|e| format!("hostile client: {e}"))?;
    let mut rejected = 0u64;
    for _ in 0..4 {
        if client.status(None).is_err() {
            rejected += 1;
        }
    }
    let _ = server.join();
    Ok(rejected)
}

fn run_self_test_and_soak(seconds: u64) -> i32 {
    let dir = PathBuf::from(format!(
        "/tmp/sw-rust-soak-{}",
        uuid::Uuid::new_v4().simple()
    ));
    if let Err(err) = std::fs::create_dir_all(&dir) {
        eprintln!("mkdir failed: {err}");
        return 1;
    }
    let _ = std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700));

    let hostile_rejected = match run_hostile_panic_abort_probe(&dir) {
        Ok(4) => 4,
        Ok(n) => {
            eprintln!("expected 4 hostile rejections, got {n}");
            let _ = std::fs::remove_dir_all(&dir);
            return 1;
        }
        Err(e) => {
            eprintln!("hostile probe failed: {e}");
            let _ = std::fs::remove_dir_all(&dir);
            return 1;
        }
    };

    let door_sock = dir.join("door.sock");
    let svc_sock = dir.join("svc.sock");

    // Local mock door serving /wire/events/publish and streaming /wire/events/subscribe.
    let stop = match CancelToken::new() {
        Ok(t) => t,
        Err(e) => {
            eprintln!("cancel token failed: {e}");
            let _ = std::fs::remove_dir_all(&dir);
            return 1;
        }
    };
    let door_stop = stop.clone();
    let published_seq = Arc::new(AtomicU64::new(0));
    let door_pub_seq = Arc::clone(&published_seq);
    let listener = match UnixListener::bind(&door_sock) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("bind door failed: {e}");
            let _ = std::fs::remove_dir_all(&dir);
            return 1;
        }
    };
    let _ = listener.set_nonblocking(true);
    let door_thread = thread::spawn(move || {
        let mut sub_threads: Vec<thread::JoinHandle<()>> = Vec::new();
        while !door_stop.is_cancelled() {
            match listener.accept() {
                Ok((mut s, _)) => {
                    let _ = s.set_nonblocking(false);
                    let target = read_http_req_target(&mut s);
                    if target.starts_with("/wire/events/subscribe") {
                        let sub_stop = door_stop.clone();
                        let sub_seq = Arc::clone(&door_pub_seq);
                        sub_threads.push(thread::spawn(move || {
                            let head = "HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nConnection: close\r\n\r\n";
                            if s.write_all(head.as_bytes()).is_err() {
                                return;
                            }
                            let sub_id = "11111111-1111-4111-8111-111111111111";
                            let open = json!({
                                "v": stitchwire_client::LOCAL_API_VERSION,
                                "subscriptionId": sub_id,
                                "topic": "sample.soak",
                                "subscriptionState": "ready",
                                "lanes": ["b1"],
                            })
                            .to_string();
                            if s.write_all(format!("{open}\n").as_bytes()).is_err() {
                                return;
                            }
                            let mut sent = 0u64;
                            let mut ticks = 0u64;
                            while !sub_stop.is_cancelled() {
                                let latest = sub_seq.load(Ordering::Relaxed);
                                if latest > sent {
                                    sent += 1;
                                    let payload = format!("{{\"ok\":true,\"seq\":{sent}}}");
                                    let b64 = base64::Engine::encode(
                                        &base64::engine::general_purpose::STANDARD,
                                        payload.as_bytes(),
                                    );
                                    let frame = json!({
                                        "v": stitchwire_client::LOCAL_API_VERSION,
                                        "subscriptionId": sub_id,
                                        "topic": "sample.soak",
                                        "producer": "soak",
                                        "bootId": "00000000-0000-4000-8000-000000000001",
                                        "seq": sent,
                                        "observedAt": "2026-12-30T00:00:00.000Z",
                                        "cursor": null,
                                        "encoding": "base64",
                                        "data": b64,
                                        "bytes": payload.len(),
                                    })
                                    .to_string();
                                    if s.write_all(format!("{frame}\n").as_bytes()).is_err() {
                                        break;
                                    }
                                } else {
                                    ticks += 1;
                                    if ticks.is_multiple_of(25) && s.write_all(b"\n").is_err() {
                                        break;
                                    }
                                    thread::sleep(Duration::from_millis(5));
                                }
                            }
                        }));
                    } else {
                        door_pub_seq.fetch_add(1, Ordering::Relaxed);
                        let body = r#"{"ok":true,"failure":"none","refusal":"none","retryAfterMs":null,"transportCause":null,"detail":""}"#;
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = s.write_all(resp.as_bytes());
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(2));
                }
                Err(_) => break,
            }
        }
        for h in sub_threads {
            let _ = h.join();
        }
    });

    let descriptor = ServiceDescriptor {
        service: "sample.soak".to_string(),
        revision: "1".to_string(),
        max_inflight: 4,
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
    };
    let ingress = match ServiceIngress::new(descriptor, Some(2_000)) {
        Ok(i) => i,
        Err(e) => {
            eprintln!("ingress init failed: {e}");
            stop.cancel();
            let _ = door_thread.join();
            let _ = std::fs::remove_dir_all(&dir);
            return 1;
        }
    };
    let rpc_served = Arc::new(AtomicU64::new(0));
    let rpc_served_h = Arc::clone(&rpc_served);
    let server = match ServiceIngressServer::bind(
        &svc_sock,
        ingress,
        ServiceIngressServerOptions {
            max_inflight: 4,
            write_timeout: Duration::from_secs(5),
        },
        move |caller, _path, _payload, _stop| {
            let n = rpc_served_h.fetch_add(1, Ordering::Relaxed) + 1;
            IngressResponse::json(200, &json!({ "ok": true, "caller": caller.caller, "n": n }))
        },
    ) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("server bind failed: {e}");
            stop.cancel();
            let _ = door_thread.join();
            let _ = std::fs::remove_dir_all(&dir);
            return 1;
        }
    };

    let client = match WireClient::new(WireClientOptions::new(&door_sock)) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("client init failed: {e}");
            server.stop();
            stop.cancel();
            let _ = door_thread.join();
            let _ = std::fs::remove_dir_all(&dir);
            return 1;
        }
    };

    // Concurrent follow reader consuming the published events.
    let follow_cancel = match CancelToken::new() {
        Ok(t) => t,
        Err(e) => {
            eprintln!("follow cancel token failed: {e}");
            server.stop();
            stop.cancel();
            let _ = door_thread.join();
            let _ = std::fs::remove_dir_all(&dir);
            return 1;
        }
    };
    let follow_cancel_bg = follow_cancel.clone();
    let follow_sock = door_sock.clone();
    let followed = Arc::new(AtomicU64::new(0));
    let followed_bg = Arc::clone(&followed);
    let follow_thread = thread::spawn(move || {
        if let Ok(fc) = WireClient::new(WireClientOptions::new(follow_sock)) {
            if let Ok(feed) = fc.follow(
                "sample.soak",
                FollowOptions {
                    cancel: Some(follow_cancel_bg),
                    ..Default::default()
                },
            ) {
                for item in feed {
                    if matches!(item, Ok(FollowItem::Event { .. })) {
                        followed_bg.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        }
    });

    let publisher = client.publisher();

    let start = Instant::now();
    let duration = Duration::from_secs(seconds.max(1));
    let mut published: u64 = 0;
    let mut rpc_ok: u64 = 0;
    let mut samples: Vec<Value> = Vec::new();
    let mut last_sample = Instant::now() - Duration::from_secs(60);

    while start.elapsed() < duration {
        match publisher.publish("sample.soak", "{\"ok\":true}", None, None, None) {
            Ok((_, PublishOutcome::Accepted(_))) => published += 1,
            other => {
                eprintln!("unexpected publish outcome: {other:?}");
                follow_cancel.cancel();
                let _ = follow_thread.join();
                server.stop();
                stop.cancel();
                let _ = door_thread.join();
                let _ = std::fs::remove_dir_all(&dir);
                return 1;
            }
        }

        if let Ok(mut s) = UnixStream::connect(&svc_sock) {
            let env = json!({
                "v": 1,
                "id": uuid::Uuid::new_v4().to_string(),
                "caller": "alpha",
                "service": "sample.soak",
                "revision": "1",
                "operation": "ping",
                "payload": "{}"
            })
            .to_string();
            let req = format!(
                "POST /rpc HTTP/1.1\r\nHost: owner.invalid\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{env}",
                env.len()
            );
            if s.write_all(req.as_bytes()).is_ok() {
                let mut resp = String::new();
                if s.read_to_string(&mut resp).is_ok() && resp.starts_with("HTTP/1.1 200") {
                    rpc_ok += 1;
                }
            }
        }

        if last_sample.elapsed() >= Duration::from_secs(30) || samples.is_empty() {
            let (rss, threads) = read_rss_and_threads();
            let sample = json!({
                "sec": start.elapsed().as_secs(),
                "rssKiB": rss,
                "threads": threads,
                "published": published,
                "followed": followed.load(Ordering::Relaxed),
                "rpcOk": rpc_ok,
            });
            eprintln!("soak sample: {sample}");
            samples.push(sample);
            last_sample = Instant::now();
        }
        thread::sleep(Duration::from_millis(5));
    }

    let (end_rss, end_threads) = read_rss_and_threads();
    let followed_total = followed.load(Ordering::Relaxed);
    samples.push(json!({
        "sec": start.elapsed().as_secs(),
        "rssKiB": end_rss,
        "threads": end_threads,
        "published": published,
        "followed": followed_total,
        "rpcOk": rpc_ok,
    }));
    let start_rss = samples
        .first()
        .and_then(|s| s.get("rssKiB"))
        .and_then(Value::as_u64)
        .unwrap_or(0);

    let t_follow = Instant::now();
    follow_cancel.cancel();
    let _ = follow_thread.join();
    let follow_stop_ms = t_follow.elapsed().as_millis() as u64;

    let t_srv = Instant::now();
    server.stop();
    let server_stop_ms = t_srv.elapsed().as_millis() as u64;

    stop.cancel();
    let _ = door_thread.join();
    let _ = std::fs::remove_dir_all(&dir);

    let ok = published > 0 && followed_total > 0 && rpc_ok > 0 && hostile_rejected == 4;
    let out = json!({
        "ok": ok,
        "arch": std::env::consts::ARCH,
        "os": std::env::consts::OS,
        "elapsedSecs": start.elapsed().as_secs(),
        "hostileRejected": hostile_rejected,
        "published": published,
        "followed": followed_total,
        "rpcOk": rpc_ok,
        "followStopMs": follow_stop_ms,
        "serverStopMs": server_stop_ms,
        "rssStartKiB": start_rss,
        "rssEndKiB": end_rss,
        "threadsEnd": end_threads,
        "samples": samples,
    });
    println!("{out}");
    if ok {
        0
    } else {
        1
    }
}

fn emit(out: &Arc<Mutex<io::Stdout>>, val: Value) {
    if let Ok(mut w) = out.lock() {
        let _ = writeln!(w, "{val}");
        let _ = w.flush();
    }
}

fn run_driver(socket_path: PathBuf) -> i32 {
    let client = match WireClient::new(WireClientOptions::new(&socket_path)) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("client init error: {e}");
            return 1;
        }
    };
    let publisher = EventPublisher::new(client.clone());
    let stdout = Arc::new(Mutex::new(io::stdout()));
    let mut follow_cancel: Option<CancelToken> = None;
    let mut follow_thread: Option<thread::JoinHandle<()>> = None;
    let mut svc_server: Option<ServiceIngressServer> = None;

    let stdin = io::stdin();
    for line_res in stdin.lock().lines() {
        let Ok(line) = line_res else {
            break;
        };
        if line.trim().is_empty() {
            continue;
        }
        let Ok(cmd) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        let id = cmd.get("id").cloned().unwrap_or(Value::Null);
        let action = cmd.get("do").and_then(Value::as_str).unwrap_or("");

        match action {
            "status" => match client.status(None) {
                Ok(s) => emit(
                    &stdout,
                    json!({
                        "id": id,
                        "ok": true,
                        "nodeId": s.parsed.node_id,
                        "connected": s.parsed.connected,
                        "v": s.parsed.v,
                        "nodes": s.parsed.nodes,
                        "rawHasNodes": s.raw.get("nodes").is_some(),
                    }),
                ),
                Err(e) => emit(
                    &stdout,
                    json!({ "id": id, "ok": false, "code": e.code.as_str(), "message": e.message }),
                ),
            },
            "publish" => {
                let topic = cmd["topic"].as_str().unwrap_or("");
                let data = cmd["data"].as_str().unwrap_or("{}");
                match publisher.publish(topic, data, None, None, None) {
                    Ok((seq, PublishOutcome::Accepted(a))) => emit(
                        &stdout,
                        json!({
                            "id": id,
                            "ok": true,
                            "kind": "accepted",
                            "seq": seq,
                            "bootId": publisher.boot_id(),
                            "localDelivery": a.local_delivery,
                        }),
                    ),
                    Ok((seq, PublishOutcome::Refused(r))) => emit(
                        &stdout,
                        json!({
                            "id": id,
                            "ok": true,
                            "kind": "refused",
                            "seq": seq,
                            "failure": r.failure,
                            "refusal": r.refusal,
                            "retryAfterMs": r.retry_after_ms,
                            "detail": r.detail,
                        }),
                    ),
                    Ok((seq, PublishOutcome::DeliveryUnknown(u))) => emit(
                        &stdout,
                        json!({
                            "id": id,
                            "ok": true,
                            "kind": "delivery-unknown",
                            "seq": seq,
                            "code": u.code.as_str(),
                            "detail": u.detail,
                        }),
                    ),
                    Err(e) => emit(
                        &stdout,
                        json!({
                            "id": id,
                            "ok": false,
                            "code": e.code.as_str(),
                            "delivery": e.delivery,
                            "message": e.message,
                        }),
                    ),
                }
            }
            "start_follow" => {
                let topic = cmd["topic"].as_str().unwrap_or("").to_string();
                let opts = FollowOptions {
                    min_pause: Duration::from_millis(50),
                    max_pause: Duration::from_millis(250),
                    ..FollowOptions::default()
                };
                match client.follow(topic, opts) {
                    Ok(mut feed) => {
                        let cancel = feed.cancel_token();
                        follow_cancel = Some(cancel);
                        let out = Arc::clone(&stdout);
                        follow_thread = Some(thread::spawn(move || {
                            while let Ok(Some(item)) = feed.next_item() {
                                let ev = match item {
                                    FollowItem::State(FollowState::Opening) => {
                                        json!({ "follow": "state", "state": "opening" })
                                    }
                                    FollowItem::State(FollowState::Ready) => {
                                        json!({ "follow": "state", "state": "ready" })
                                    }
                                    FollowItem::State(FollowState::Waiting {
                                        problem,
                                        retry_in,
                                    }) => {
                                        json!({
                                            "follow": "state",
                                            "state": "waiting",
                                            "detail": problem.detail,
                                            "retryInMs": retry_in.as_millis() as u64,
                                        })
                                    }
                                    FollowItem::Missed { after, next } => json!({
                                        "follow": "missed",
                                        "after": { "bootId": after.boot_id, "seq": after.seq },
                                        "next": { "bootId": next.boot_id, "seq": next.seq },
                                    }),
                                    FollowItem::Event { frame, data } => json!({
                                        "follow": "event",
                                        "seq": frame.seq,
                                        "bootId": frame.boot_id,
                                        "producer": frame.producer,
                                        "text": String::from_utf8_lossy(&data),
                                    }),
                                    FollowItem::Gap(gap) => json!({
                                        "follow": "gap",
                                        "fromSeq": gap.from_seq,
                                        "toSeq": gap.to_seq,
                                        "reason": gap.reason,
                                    }),
                                };
                                emit(&out, ev);
                            }
                            emit(&out, json!({ "follow": "ended" }));
                        }));
                        emit(&stdout, json!({ "id": id, "ok": true }));
                    }
                    Err(e) => emit(
                        &stdout,
                        json!({ "id": id, "ok": false, "code": e.code.as_str(), "message": e.message }),
                    ),
                }
            }
            "stop_follow" => {
                let t0 = Instant::now();
                if let Some(c) = follow_cancel.take() {
                    c.cancel();
                }
                if let Some(h) = follow_thread.take() {
                    let _ = h.join();
                }
                emit(
                    &stdout,
                    json!({ "id": id, "ok": true, "elapsedMs": t0.elapsed().as_millis() as u64 }),
                );
            }
            "invoke_service" => {
                let req = ServiceCallRequest {
                    trace_id: None,
                    to: cmd["to"].as_str().unwrap_or("").to_string(),
                    service: cmd["service"].as_str().unwrap_or("").to_string(),
                    revision: cmd["revision"].as_str().map(ToOwned::to_owned),
                    operation: cmd["operation"].as_str().unwrap_or("").to_string(),
                    payload: cmd["payload"].as_str().unwrap_or("{}").to_string(),
                    timeout_ms: cmd["timeoutMs"].as_u64().unwrap_or(5000),
                };
                match client.invoke_service(&req, None) {
                    Ok(res) => match res.outcome {
                        ServiceOutcome::Response(r) => emit(
                            &stdout,
                            json!({
                                "id": id,
                                "ok": true,
                                "status": "response",
                                "httpStatus": r.http_status,
                                "payload": r.payload,
                            }),
                        ),
                        ServiceOutcome::Failure(f) => emit(
                            &stdout,
                            json!({
                                "id": id,
                                "ok": true,
                                "status": "failure",
                                "code": f.code,
                                "refusal": f.refusal,
                                "delivery": f.delivery,
                                "detail": f.detail,
                            }),
                        ),
                    },
                    Err(e) => emit(
                        &stdout,
                        json!({ "id": id, "ok": false, "code": e.code.as_str(), "message": e.message }),
                    ),
                }
            }
            "stream_service" => {
                let req = ServiceStreamRequest {
                    to: cmd["to"].as_str().unwrap_or("").to_string(),
                    service: cmd["service"].as_str().unwrap_or("").to_string(),
                    revision: cmd["revision"].as_str().map(ToOwned::to_owned),
                    operation: cmd["operation"].as_str().unwrap_or("").to_string(),
                    payload: cmd["payload"].as_str().unwrap_or("{}").to_string(),
                    timeout_ms: cmd["timeoutMs"].as_u64(),
                };
                match client.open_service_stream(&req, None) {
                    Ok(mut stream) => {
                        let mut chunks = Vec::new();
                        let mut terminal = Value::Null;
                        loop {
                            match stream.next_item(None) {
                                Ok(Some(StreamItem::Chunk { data, .. })) => {
                                    chunks.push(String::from_utf8_lossy(&data).into_owned());
                                }
                                Ok(Some(StreamItem::End(end))) => {
                                    terminal = json!({
                                        "kind": "end",
                                        "reason": end.reason,
                                        "lastSeq": end.last_seq,
                                        "planned": end.planned,
                                    });
                                    break;
                                }
                                Ok(Some(StreamItem::Error(err))) => {
                                    terminal = json!({
                                        "kind": "error",
                                        "failure": err.failure,
                                        "refusal": err.refusal,
                                        "detail": err.detail,
                                    });
                                    break;
                                }
                                Ok(None) => break,
                                Err(e) => {
                                    terminal = json!({
                                        "kind": "client-error",
                                        "code": e.code.as_str(),
                                        "message": e.message,
                                    });
                                    break;
                                }
                            }
                        }
                        emit(
                            &stdout,
                            json!({ "id": id, "ok": true, "chunks": chunks, "terminal": terminal }),
                        );
                    }
                    Err(e) => emit(
                        &stdout,
                        json!({ "id": id, "ok": false, "code": e.code.as_str(), "message": e.message }),
                    ),
                }
            }
            "start_service" => {
                let svc_sock = PathBuf::from(cmd["socketPath"].as_str().unwrap_or(""));
                let desc_path = PathBuf::from(cmd["descriptorPath"].as_str().unwrap_or(""));
                let drop_in_dir = cmd["dropInDir"].as_str().unwrap_or("").to_string();
                let caller_node = cmd["allowCaller"].as_str().unwrap_or("alpha").to_string();
                let descriptor = ServiceDescriptor {
                    service: "sample.rust".to_string(),
                    revision: "1".to_string(),
                    max_inflight: 4,
                    operations: vec![
                        ServiceOperation {
                            id: "echo".to_string(),
                            path: "/echo".to_string(),
                            effect: ServiceEffect::Read,
                            limits: ServiceLimits {
                                request_bytes: 128,
                                response_bytes: 4096,
                                timeout_ms: 5000,
                            },
                            response: ServiceOperationResponse::Unary {},
                        },
                        ServiceOperation {
                            id: "ticks".to_string(),
                            path: "/ticks".to_string(),
                            effect: ServiceEffect::Read,
                            limits: ServiceLimits {
                                request_bytes: 128,
                                response_bytes: 65_536,
                                timeout_ms: 5000,
                            },
                            response: ServiceOperationResponse::Stream {
                                lifetime_ms: Some(10_000),
                                idle_timeout_ms: Some(5_000),
                            },
                        },
                    ],
                };
                let decl = ServiceDeclaration {
                    binding: ServiceBinding {
                        service: "sample.rust".to_string(),
                        descriptor_path: desc_path.to_string_lossy().into_owned(),
                        socket_path: svc_sock.to_string_lossy().into_owned(),
                        endpoint_path: "/rpc".to_string(),
                        max_inflight: 4,
                        limits: ServiceLimits {
                            request_bytes: 128,
                            response_bytes: 4096,
                            timeout_ms: 5000,
                        },
                        stream_limits: Some(ServiceStreamLimits {
                            response_bytes: 65_536,
                            lifetime_ms: 10_000,
                        }),
                    },
                    callers: vec![DeclaredCaller {
                        caller: caller_node,
                        scope: ServiceScope::ServiceRead {},
                    }],
                    devices: None,
                };
                let res = (|| -> Result<(), stitchwire_client::WireClientError> {
                    write_service_descriptor_file(&desc_path, &descriptor)?;
                    write_service_declaration_file(
                        "sample-rust",
                        &decl,
                        &DeclarationFileOptions {
                            drop_in_dir: Some(drop_in_dir),
                            ..DeclarationFileOptions::default()
                        },
                    )?;
                    let ingress = ServiceIngress::new(descriptor, Some(2_000))?;
                    let srv = ServiceIngressServer::bind(
                        &svc_sock,
                        ingress,
                        ServiceIngressServerOptions::default(),
                        |caller, path, payload, _stop| {
                            if path == "/ticks" {
                                let body = format!(
                                    "{}\n{}\n",
                                    json!({ "tick": 1, "caller": caller.caller }),
                                    json!({ "tick": 2, "caller": caller.caller })
                                );
                                IngressResponse::Stream {
                                    status: 200,
                                    content_type: "application/x-ndjson".to_string(),
                                    body: Box::new(io::Cursor::new(body.into_bytes())),
                                }
                            } else {
                                let parsed: Value =
                                    serde_json::from_str(payload).unwrap_or(Value::Null);
                                IngressResponse::json(
                                    200,
                                    &json!({
                                        "caller": caller.caller,
                                        "operation": caller.operation,
                                        "path": path,
                                        "hasProcess": caller.process.is_some(),
                                        "received": parsed,
                                    }),
                                )
                            }
                        },
                    )?;
                    svc_server = Some(srv);
                    Ok(())
                })();
                match res {
                    Ok(()) => emit(&stdout, json!({ "id": id, "ok": true })),
                    Err(e) => emit(
                        &stdout,
                        json!({ "id": id, "ok": false, "code": e.code.as_str(), "message": e.message }),
                    ),
                }
            }
            "stop_service" => {
                let t0 = Instant::now();
                if let Some(srv) = svc_server.take() {
                    srv.stop();
                }
                emit(
                    &stdout,
                    json!({ "id": id, "ok": true, "elapsedMs": t0.elapsed().as_millis() as u64 }),
                );
            }
            "quit" => {
                if let Some(c) = follow_cancel.take() {
                    c.cancel();
                }
                if let Some(h) = follow_thread.take() {
                    let _ = h.join();
                }
                if let Some(srv) = svc_server.take() {
                    srv.stop();
                }
                emit(&stdout, json!({ "id": id, "ok": true }));
                break;
            }
            _ => emit(
                &stdout,
                json!({ "id": id, "ok": false, "message": "unknown command" }),
            ),
        }
    }
    0
}

fn run_probe_busy(sock_path: PathBuf, hold_ms: u64) -> i32 {
    let descriptor = ServiceDescriptor {
        service: "sample.busy".to_string(),
        revision: "1".to_string(),
        max_inflight: 2,
        operations: vec![ServiceOperation {
            id: "state.read".to_string(),
            path: "/state".to_string(),
            effect: ServiceEffect::Read,
            limits: ServiceLimits {
                request_bytes: 1_048_576,
                response_bytes: 65_536,
                timeout_ms: 5_000,
            },
            response: ServiceOperationResponse::Unary {},
        }],
    };
    let Ok(ingress) = ServiceIngress::new(descriptor, Some(5_000)) else {
        eprintln!("ingress init failed");
        return 1;
    };
    let hold = Duration::from_millis(hold_ms);
    let Ok(_srv) = ServiceIngressServer::bind(
        &sock_path,
        ingress,
        ServiceIngressServerOptions::default(),
        move |caller, _path, payload, cancel| {
            let _ = cancel.wait_timeout(hold);
            IngressResponse::json(
                200,
                &json!({ "caller": caller.caller, "bytes": payload.len() }),
            )
        },
    ) else {
        eprintln!("busy server bind failed");
        return 1;
    };
    println!("READY");
    let _ = io::stdout().flush();
    thread::sleep(Duration::from_secs(60));
    0
}

fn cpu_time_ms() -> f64 {
    // SAFETY: `getrusage(RUSAGE_SELF)` fills a valid zero-initialized `rusage` struct.
    unsafe {
        let mut u: libc::rusage = std::mem::zeroed();
        libc::getrusage(libc::RUSAGE_SELF, &mut u);
        (u.ru_utime.tv_sec + u.ru_stime.tv_sec) as f64 * 1000.0
            + (u.ru_utime.tv_usec as f64 + u.ru_stime.tv_usec as f64) / 1000.0
    }
}

fn run_probe_backlog() -> i32 {
    let dir = PathBuf::from(format!(
        "/tmp/sw-probe-bl-{}",
        uuid::Uuid::new_v4().simple()
    ));
    if std::fs::create_dir_all(&dir).is_err() {
        return 1;
    }
    let sock = dir.join("b.sock");
    let Ok(listener) = UnixListener::bind(&sock) else {
        let _ = std::fs::remove_dir_all(&dir);
        return 1;
    };
    // SAFETY: setting a small listen backlog on our own listener fd.
    unsafe {
        libc::listen(std::os::fd::AsRawFd::as_raw_fd(&listener), 8);
    }
    let mut keep = Vec::new();
    let pbytes = sock.as_os_str().to_str().unwrap_or("").as_bytes();
    for _ in 0..5000 {
        // SAFETY: filling listen backlog with non-blocking sockets owned in `keep`.
        unsafe {
            let fd = libc::socket(libc::AF_UNIX, libc::SOCK_STREAM, 0);
            if fd < 0 {
                break;
            }
            libc::fcntl(fd, libc::F_SETFL, libc::O_NONBLOCK);
            let mut ad: libc::sockaddr_un = std::mem::zeroed();
            ad.sun_family = libc::AF_UNIX as libc::sa_family_t;
            std::ptr::copy_nonoverlapping(
                pbytes.as_ptr(),
                ad.sun_path.as_mut_ptr().cast::<u8>(),
                pbytes.len(),
            );
            if libc::connect(
                fd,
                (&ad as *const libc::sockaddr_un).cast::<libc::sockaddr>(),
                std::mem::size_of::<libc::sockaddr_un>() as libc::socklen_t,
            ) != 0
            {
                libc::close(fd);
                break;
            }
            keep.push(fd);
        }
    }

    let mut opts = WireClientOptions::new(&sock);
    opts.timeout = Duration::from_millis(400);
    opts.open_timeout = Duration::from_millis(400);
    let Ok(client) = WireClient::new(opts) else {
        let _ = std::fs::remove_dir_all(&dir);
        return 1;
    };
    let t0 = Instant::now();
    let r1 = client.status(None);
    let timeout_ms = t0.elapsed().as_millis() as u64;

    let mut opts2 = WireClientOptions::new(&sock);
    opts2.timeout = Duration::from_secs(10);
    opts2.open_timeout = Duration::from_secs(10);
    let Ok(client2) = WireClient::new(opts2) else {
        let _ = std::fs::remove_dir_all(&dir);
        return 1;
    };
    let Ok(tok) = CancelToken::new() else {
        let _ = std::fs::remove_dir_all(&dir);
        return 1;
    };
    let tok2 = tok.clone();
    thread::spawn(move || {
        thread::sleep(Duration::from_millis(200));
        tok2.cancel();
    });
    let t1 = Instant::now();
    let r2 = client2.status(Some(&tok));
    let cancel_ms = t1.elapsed().as_millis() as u64;

    for fd in keep {
        // SAFETY: closing sockets created above.
        unsafe {
            libc::close(fd);
        }
    }
    drop(listener);
    let _ = std::fs::remove_dir_all(&dir);

    let ok = r1
        .as_ref()
        .is_err_and(|e| e.code == stitchwire_client::ClientErrorCode::Timeout)
        && timeout_ms < 1500
        && r2
            .as_ref()
            .is_err_and(|e| e.code == stitchwire_client::ClientErrorCode::Cancelled)
        && cancel_ms < 1500;
    println!(
        "{}",
        json!({
            "ok": ok,
            "timeoutMs": timeout_ms,
            "timeoutCode": r1.err().map(|e| e.code.as_str()),
            "cancelMs": cancel_ms,
            "cancelCode": r2.err().map(|e| e.code.as_str()),
        })
    );
    if ok {
        0
    } else {
        1
    }
}

fn run_probe_emfile() -> i32 {
    let dir = PathBuf::from(format!(
        "/tmp/sw-probe-ef-{}",
        uuid::Uuid::new_v4().simple()
    ));
    if std::fs::create_dir_all(&dir).is_err() {
        return 1;
    }
    let sock = dir.join("e.sock");
    let descriptor = ServiceDescriptor {
        service: "sample.emfile".to_string(),
        revision: "1".to_string(),
        max_inflight: 4,
        operations: vec![ServiceOperation {
            id: "ping".to_string(),
            path: "/ping".to_string(),
            effect: ServiceEffect::Read,
            limits: ServiceLimits {
                request_bytes: 1024,
                response_bytes: 4096,
                timeout_ms: 5_000,
            },
            response: ServiceOperationResponse::Unary {},
        }],
    };
    let Ok(ingress) = ServiceIngress::new(descriptor, Some(30_000)) else {
        let _ = std::fs::remove_dir_all(&dir);
        return 1;
    };
    let Ok(srv) = ServiceIngressServer::bind(
        &sock,
        ingress,
        ServiceIngressServerOptions::default(),
        |_, _, _, _| IngressResponse::json(200, &json!({ "ok": true })),
    ) else {
        let _ = std::fs::remove_dir_all(&dir);
        return 1;
    };

    let mut clients = Vec::new();
    for _ in 0..3 {
        if let Ok(c) = UnixStream::connect(&sock) {
            clients.push(c);
        }
    }
    thread::sleep(Duration::from_millis(50));
    // SAFETY: capping RLIMIT_NOFILE in this dedicated probe process to force EMFILE in accept().
    unsafe {
        let r = libc::rlimit {
            rlim_cur: 64,
            rlim_max: 64,
        };
        libc::setrlimit(libc::RLIMIT_NOFILE, &r);
    }
    let extra = unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_STREAM, 0) };
    let mut fill = Vec::new();
    while let Ok(f) = std::fs::File::open("/dev/null") {
        fill.push(f);
    }
    let pbytes = sock.as_os_str().to_str().unwrap_or("").as_bytes();
    if extra >= 0 {
        // SAFETY: connecting extra socket to queue a pending connection while fd table is full.
        unsafe {
            let mut ad: libc::sockaddr_un = std::mem::zeroed();
            ad.sun_family = libc::AF_UNIX as libc::sa_family_t;
            std::ptr::copy_nonoverlapping(
                pbytes.as_ptr(),
                ad.sun_path.as_mut_ptr().cast::<u8>(),
                pbytes.len(),
            );
            libc::connect(
                extra,
                (&ad as *const libc::sockaddr_un).cast::<libc::sockaddr>(),
                std::mem::size_of::<libc::sockaddr_un>() as libc::socklen_t,
            );
        }
    }
    let c0 = cpu_time_ms();
    thread::sleep(Duration::from_secs(2));
    let elapsed_cpu = cpu_time_ms() - c0;

    drop(fill);
    if extra >= 0 {
        // SAFETY: closing probe socket.
        unsafe {
            libc::close(extra);
        }
    }
    drop(clients);
    srv.stop();
    let _ = std::fs::remove_dir_all(&dir);

    let ok = elapsed_cpu < 200.0;
    println!(
        "{}",
        json!({ "ok": ok, "cpuMsOver2s": elapsed_cpu.round() })
    );
    if ok {
        0
    } else {
        1
    }
}

fn run_probe_nothread() -> i32 {
    let dir = PathBuf::from(format!(
        "/tmp/sw-probe-nt-{}",
        uuid::Uuid::new_v4().simple()
    ));
    if std::fs::create_dir_all(&dir).is_err() {
        return 1;
    }
    let sock = dir.join("t.sock");
    let descriptor = ServiceDescriptor {
        service: "sample.nt".to_string(),
        revision: "1".to_string(),
        max_inflight: 64,
        operations: vec![ServiceOperation {
            id: "ping".to_string(),
            path: "/ping".to_string(),
            effect: ServiceEffect::Read,
            limits: ServiceLimits {
                request_bytes: 1024,
                response_bytes: 4096,
                timeout_ms: 5_000,
            },
            response: ServiceOperationResponse::Unary {},
        }],
    };
    let Ok(ingress) = ServiceIngress::new(descriptor, None) else {
        let _ = std::fs::remove_dir_all(&dir);
        return 1;
    };
    // SAFETY: capping virtual address space in this dedicated probe process to force thread spawn OOM.
    unsafe {
        let r = libc::rlimit {
            rlim_cur: 40 << 20,
            rlim_max: 40 << 20,
        };
        libc::setrlimit(libc::RLIMIT_AS, &r);
    }
    let res = ServiceIngressServer::bind(
        &sock,
        ingress,
        ServiceIngressServerOptions::default(),
        |_, _, _, _| IngressResponse::json(200, &json!({ "ok": true })),
    );
    let sock_cleaned = !sock.exists();
    let _ = std::fs::remove_dir_all(&dir);
    match res {
        Err(e) => {
            let ok = e.code == stitchwire_client::ClientErrorCode::Capacity && sock_cleaned;
            println!(
                "{}",
                json!({ "ok": ok, "code": e.code.as_str(), "message": e.message, "sockCleaned": sock_cleaned })
            );
            if ok {
                0
            } else {
                1
            }
        }
        Ok(srv) => {
            srv.stop();
            println!(
                "{}",
                json!({ "ok": false, "message": "bind unexpectedly succeeded" })
            );
            1
        }
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.get(1).map(String::as_str) == Some("--self-test-linux") {
        std::process::exit(run_self_test_and_soak(2));
    }
    if args.get(1).map(String::as_str) == Some("--soak") {
        let secs = args
            .get(2)
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(600);
        std::process::exit(run_self_test_and_soak(secs));
    }
    if args.get(1).map(String::as_str) == Some("--probe-busy") {
        let Some(sock) = args.get(2) else {
            std::process::exit(2);
        };
        let hold_ms = args
            .get(3)
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(800);
        std::process::exit(run_probe_busy(PathBuf::from(sock), hold_ms));
    }
    if args.get(1).map(String::as_str) == Some("--probe-backlog") {
        std::process::exit(run_probe_backlog());
    }
    if args.get(1).map(String::as_str) == Some("--probe-emfile") {
        std::process::exit(run_probe_emfile());
    }
    if args.get(1).map(String::as_str) == Some("--probe-nothread") {
        std::process::exit(run_probe_nothread());
    }
    let Some(sock) = args.get(1) else {
        eprintln!("usage: wire_driver <agent.sock> | --self-test-linux | --soak <seconds> | --probe-busy <sock> <holdMs> | --probe-backlog | --probe-emfile | --probe-nothread");
        std::process::exit(2);
    };
    std::process::exit(run_driver(PathBuf::from(sock)));
}
