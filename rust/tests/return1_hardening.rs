use std::fs;
use std::io::{Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::json;
use stitchwire_client::{
    CancelToken, FollowItem, FollowOptions, FollowPermanentFailurePolicy, FollowState,
    IngressResponse, ServiceCaller, ServiceDescriptor, ServiceEffect, ServiceIngress,
    ServiceIngressServer, ServiceIngressServerOptions, ServiceLimits, ServiceOperation,
    ServiceOperationResponse, WireClient, WireClientOptions, LOCAL_API_VERSION,
};

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(prefix: &str) -> Self {
        let dir = PathBuf::from(format!("/tmp/{prefix}-{}", uuid::Uuid::new_v4().simple()));
        fs::create_dir_all(&dir).expect("mkdir");
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).expect("chmod");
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
        service: "sample.svc".to_string(),
        revision: "1".to_string(),
        max_inflight,
        operations: vec![
            ServiceOperation {
                id: "state.read".to_string(),
                path: "/state".to_string(),
                effect: ServiceEffect::Read,
                limits: ServiceLimits {
                    request_bytes: 1_048_576,
                    response_bytes: 65_536,
                    timeout_ms: 5_000,
                },
                response: ServiceOperationResponse::Unary {},
            },
            ServiceOperation {
                id: "log.follow".to_string(),
                path: "/log".to_string(),
                effect: ServiceEffect::Read,
                limits: ServiceLimits {
                    request_bytes: 1024,
                    response_bytes: 65_536,
                    timeout_ms: 5_000,
                },
                response: ServiceOperationResponse::Stream {
                    lifetime_ms: Some(600_000),
                    idle_timeout_ms: None,
                },
            },
        ],
    }
}

fn post_envelope(op: &str, payload: &str) -> Vec<u8> {
    let body = serde_json::to_vec(&json!({
        "v": 1,
        "id": "7b0c2f7e-8f43-4a7e-9d5c-0d4c9f3f7a11",
        "caller": "alpha",
        "service": "sample.svc",
        "revision": "1",
        "operation": op,
        "payload": payload,
    }))
    .expect("json");
    let mut req = format!(
        "POST /wire HTTP/1.1\r\nHost: owner.invalid\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
        body.len()
    )
    .into_bytes();
    req.extend_from_slice(&body);
    req
}

fn read_first_line(stream: &mut UnixStream) -> String {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let mut buf = [0u8; 512];
    match stream.read(&mut buf) {
        Ok(n) => String::from_utf8_lossy(&buf[..n])
            .lines()
            .next()
            .unwrap_or("<eof>")
            .to_string(),
        Err(e) => format!("err: {e}"),
    }
}

fn ok_handler(_: ServiceCaller, _: &str, _: &str, _: &CancelToken) -> IngressResponse {
    IngressResponse::json(200, &json!({ "ok": true }))
}

#[test]
fn item1_stop_never_deadlocks_on_lost_wakeup() {
    let tmp = TempDir::new("sw-r1-stoprace");
    let sock = tmp.path.join("r.sock");
    let done = Arc::new(AtomicU64::new(0));
    let done_watch = Arc::clone(&done);
    let stop_watch = CancelToken::new().expect("cancel");
    let sw = stop_watch.clone();
    let watchdog = thread::spawn(move || {
        let mut last = (0u64, Instant::now());
        while !sw.is_cancelled() {
            thread::sleep(Duration::from_millis(100));
            let cur = done_watch.load(Ordering::Relaxed);
            if cur != last.0 {
                last = (cur, Instant::now());
            } else if last.1.elapsed() > Duration::from_secs(4) {
                return Some(cur);
            }
        }
        None
    });

    // 1500 rapid bind/stop cycles with spin jitter reproducibly tripped lost-wakeup on macOS around ~500.
    let cycles: u64 = 1500;
    for i in 0..cycles {
        let srv = ServiceIngressServer::bind(
            &sock,
            ServiceIngress::new(sample_descriptor(8), None).expect("ingress"),
            ServiceIngressServerOptions::default(),
            ok_handler,
        )
        .expect("bind");
        for _ in 0..(i % 97) * 40 {
            std::hint::spin_loop();
        }
        srv.stop();
        done.fetch_add(1, Ordering::Relaxed);
    }
    stop_watch.cancel();
    let hung_at = watchdog.join().expect("watchdog");
    assert_eq!(hung_at, None, "stop() hung at cycle {hung_at:?}");
}

#[test]
fn item2_departed_caller_frees_quiet_stream_slot_and_stop_returns_promptly() {
    let tmp = TempDir::new("sw-r1-gone");
    let sock = tmp.path.join("g.sock");
    let srv = ServiceIngressServer::bind(
        &sock,
        ServiceIngress::new(sample_descriptor(2), None).expect("ingress"),
        ServiceIngressServerOptions::default(),
        move |_c, path, _pl, cancel| {
            if path == "/log" {
                // Blocking `mpsc::Receiver::recv()` woken immediately by `cancel.on_cancel`
                // on EITHER caller disconnect OR `server.stop()` (zero polling).
                let (tx, rx) = mpsc::channel::<u8>();
                let holder = Arc::new(std::sync::Mutex::new(Some(tx)));
                let holder_c = Arc::clone(&holder);
                cancel.on_cancel(move || {
                    if let Ok(mut g) = holder_c.lock() {
                        let _ = g.take();
                    }
                });
                struct BlockingQuiet {
                    rx: mpsc::Receiver<u8>,
                    sent_first: bool,
                    _keep: Arc<std::sync::Mutex<Option<mpsc::Sender<u8>>>>,
                }
                impl Read for BlockingQuiet {
                    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                        if !self.sent_first {
                            self.sent_first = true;
                            buf[0] = b'x';
                            return Ok(1);
                        }
                        match self.rx.recv() {
                            Ok(b) => {
                                buf[0] = b;
                                Ok(1)
                            }
                            Err(_) => Ok(0),
                        }
                    }
                }
                IngressResponse::Stream {
                    status: 200,
                    content_type: "application/x-ndjson".to_string(),
                    body: Box::new(BlockingQuiet {
                        rx,
                        sent_first: false,
                        _keep: holder,
                    }),
                }
            } else {
                IngressResponse::json(200, &json!({ "ok": true }))
            }
        },
    )
    .expect("bind");

    // Open two quiet streams filling max_inflight = 2, read their first headers, then drop BOTH callers.
    for _ in 0..2 {
        let mut c = UnixStream::connect(&sock).expect("connect");
        c.write_all(&post_envelope("log.follow", "{}"))
            .expect("write");
        let line = read_first_line(&mut c);
        assert!(line.starts_with("HTTP/1.1 200"), "got {line}");
        drop(c);
    }

    // Wait boundedly for both slots to free; a unary call must succeed with 200 (not 503).
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut got_200 = false;
    while Instant::now() < deadline {
        let mut c = UnixStream::connect(&sock).expect("connect");
        c.write_all(&post_envelope("state.read", "{}"))
            .expect("write");
        let line = read_first_line(&mut c);
        if line.starts_with("HTTP/1.1 200") {
            got_200 = true;
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    assert!(
        got_200,
        "slots held by departed quiet-stream callers were not released"
    );

    // Also verify StreamWriter directly receives the per-request CancelToken and stops on server.stop().
    let mut live_caller = UnixStream::connect(&sock).expect("connect");
    live_caller
        .write_all(&post_envelope("log.follow", "{}"))
        .expect("write");
    assert!(read_first_line(&mut live_caller).starts_with("HTTP/1.1 200"));

    let t0 = Instant::now();
    srv.stop();
    assert!(
        t0.elapsed() < Duration::from_secs(1),
        "stop() took too long with active quiet stream: {:?}",
        t0.elapsed()
    );
}

#[test]
fn item3_connect_respects_timeout_and_cancel_when_listener_backlog_is_full() {
    let tmp = TempDir::new("sw-r1-backlog");
    let sock = tmp.path.join("b.sock");
    let listener = UnixListener::bind(&sock).expect("bind");
    // SAFETY: narrowing listen backlog on our own listener fd.
    unsafe {
        libc::listen(std::os::fd::AsRawFd::as_raw_fd(&listener), 4);
    }
    let mut keep = Vec::new();
    let pbytes = sock.as_os_str().to_str().expect("utf8").as_bytes();
    for _ in 0..2000 {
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
    opts.timeout = Duration::from_millis(250);
    opts.open_timeout = Duration::from_millis(250);
    let client = WireClient::new(opts).expect("client");
    let t0 = Instant::now();
    let err = client.status(None).expect_err("must timeout or fail");
    assert!(
        t0.elapsed() < Duration::from_secs(2),
        "connect/status hung beyond timeout: {:?}, err={err:?}",
        t0.elapsed()
    );

    let mut opts2 = WireClientOptions::new(&sock);
    opts2.timeout = Duration::from_secs(10);
    opts2.open_timeout = Duration::from_secs(10);
    let client2 = WireClient::new(opts2).expect("client2");
    let tok = CancelToken::new().expect("cancel");
    let tok2 = tok.clone();
    thread::spawn(move || {
        thread::sleep(Duration::from_millis(120));
        tok2.cancel();
    });
    let t1 = Instant::now();
    let err2 = client2.status(Some(&tok)).expect_err("must cancel");
    assert!(
        t1.elapsed() < Duration::from_secs(2),
        "connect/status ignored cancel: {:?}, err={err2:?}",
        t1.elapsed()
    );

    for fd in keep {
        unsafe {
            libc::close(fd);
        }
    }
    drop(listener);
}

#[test]
fn item6_handler_panic_returns_500_and_keeps_workers_alive() {
    let tmp = TempDir::new("sw-r1-panic");
    let sock = tmp.path.join("k.sock");
    let srv = ServiceIngressServer::bind(
        &sock,
        ServiceIngress::new(sample_descriptor(2), None).expect("ingress"),
        ServiceIngressServerOptions::default(),
        |_c, _path, payload, _stop| {
            if payload == "1" {
                panic!("simulated handler bug");
            }
            IngressResponse::json(200, &json!({ "ok": true }))
        },
    )
    .expect("bind");

    for _ in 0..2 {
        let mut c = UnixStream::connect(&sock).expect("connect");
        c.write_all(&post_envelope("state.read", "1"))
            .expect("write");
        let line = read_first_line(&mut c);
        assert!(
            line.starts_with("HTTP/1.1 500"),
            "panicking handler must return 500, got: {line}"
        );
    }

    let mut c3 = UnixStream::connect(&sock).expect("connect");
    c3.write_all(&post_envelope("state.read", "2"))
        .expect("write");
    let line3 = read_first_line(&mut c3);
    assert!(
        line3.starts_with("HTTP/1.1 200"),
        "workers must survive panics and answer 200, got: {line3}"
    );
    srv.stop();
}

#[test]
fn item7_bind_protects_foreign_file_and_live_socket_and_stop_checks_inode() {
    let tmp = TempDir::new("sw-r1-path");

    // 1) Ordinary file at target path must NOT be overwritten.
    let reg = tmp.path.join("regular.txt");
    fs::write(&reg, b"important foreign file").expect("write");
    let err = ServiceIngressServer::bind(
        &reg,
        ServiceIngress::new(sample_descriptor(2), None).expect("ingress"),
        ServiceIngressServerOptions::default(),
        ok_handler,
    )
    .err()
    .expect("bind over ordinary file must fail");
    assert!(!err.message.is_empty());
    assert_eq!(fs::read(&reg).expect("read"), b"important foreign file");

    // 2) Live socket at target path must NOT be replaced.
    let live = tmp.path.join("live.sock");
    let first = ServiceIngressServer::bind(
        &live,
        ServiceIngress::new(sample_descriptor(2), None).expect("ingress"),
        ServiceIngressServerOptions::default(),
        ok_handler,
    )
    .expect("first bind");
    let err2 = ServiceIngressServer::bind(
        &live,
        ServiceIngress::new(sample_descriptor(2), None).expect("ingress"),
        ServiceIngressServerOptions::default(),
        ok_handler,
    )
    .err()
    .expect("second bind over live socket must fail");
    assert!(!err2.message.is_empty());

    // First server must still answer.
    let mut c = UnixStream::connect(&live).expect("connect");
    c.write_all(&post_envelope("state.read", "{}"))
        .expect("write");
    assert!(read_first_line(&mut c).starts_with("HTTP/1.1 200"));

    // 3) If the path was externally swapped to a different inode, first.stop() must NOT delete it.
    let alt = tmp.path.join("alt.sock");
    fs::write(&alt, b"new owner").expect("write alt");
    fs::rename(&alt, &live).expect("swap");
    first.stop();
    assert_eq!(
        fs::read(&live).expect("foreign file must survive stop"),
        b"new owner"
    );
    let _ = fs::remove_file(&live);

    // 4) Stale dead socket IS replaced cleanly.
    let stale = tmp.path.join("stale.sock");
    let dead_listener = UnixListener::bind(&stale).expect("bind dead");
    drop(dead_listener);
    let fresh = ServiceIngressServer::bind(
        &stale,
        ServiceIngress::new(sample_descriptor(2), None).expect("ingress"),
        ServiceIngressServerOptions::default(),
        ok_handler,
    )
    .expect("bind over stale dead socket must succeed");
    fresh.stop();
    assert!(!stale.exists());
}

#[test]
fn item10_follow_matches_ts_defaults_retry_after_jitter_and_foreign_producer() {
    // 1) Defaults match TS: 500 ms and 15_000 ms.
    let defaults = FollowOptions::default();
    assert_eq!(defaults.min_pause, Duration::from_millis(500));
    assert_eq!(defaults.max_pause, Duration::from_millis(15_000));

    // 2) Live mock door testing:
    //    - Attempt 1: emits event from wrong producer "other" -> must yield Waiting (not terminal Err)
    //      with jittered pause in [50%, 100%] of min_pause (not fixed 100%).
    //    - Attempt 2: emits capacity error with retryAfterMs = 2500 > max_pause = 200 -> must honor 2500 ms!
    let tmp = TempDir::new("sw-r1-follow");
    let sock = tmp.path.join("door.sock");
    let listener = UnixListener::bind(&sock).expect("bind");
    let srv = thread::spawn(move || {
        // Attempt 1: wrong producer
        if let Ok((mut s, _)) = listener.accept() {
            let mut buf = [0u8; 4096];
            let _ = s.read(&mut buf);
            let sub_id = "11111111-1111-4111-8111-111111111111";
            let ready = json!({
                "v": LOCAL_API_VERSION,
                "subscriptionId": sub_id,
                "topic": "sample.metrics",
                "subscriptionState": "ready",
                "lanes": ["primary"],
            });
            let ev = json!({
                "v": LOCAL_API_VERSION,
                "subscriptionId": sub_id,
                "topic": "sample.metrics",
                "producer": "other",
                "bootId": "22222222-2222-4222-8222-222222222222",
                "seq": 1,
                "observedAt": "2026-12-30T00:00:00.000Z",
                "cursor": null,
                "encoding": "base64",
                "data": "e30=",
                "bytes": 2,
            });
            let body = format!("{ready}\n{ev}\n");
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nConnection: close\r\n\r\n{body}"
            );
            let _ = s.write_all(resp.as_bytes());
        }
        // Attempt 2: capacity error with retryAfterMs > max_pause
        if let Ok((mut s, _)) = listener.accept() {
            let mut buf = [0u8; 4096];
            let _ = s.read(&mut buf);
            let err_frame = json!({
                "v": LOCAL_API_VERSION,
                "subscriptionId": null,
                "topic": "sample.metrics",
                "from": "broker",
                "failure": "denied",
                "refusal": "capacity",
                "retryAfterMs": 2500,
                "transportCause": null,
                "detail": "slow down",
            });
            let body = format!("{err_frame}\n");
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nConnection: close\r\n\r\n{body}"
            );
            let _ = s.write_all(resp.as_bytes());
        }
    });

    let cancel = CancelToken::new().expect("cancel");
    let client = WireClient::new(WireClientOptions::new(&sock)).expect("client");
    let mut feed = client
        .follow(
            "sample.metrics",
            FollowOptions {
                producer: Some("expected".to_string()),
                min_pause: Duration::from_millis(60),
                max_pause: Duration::from_millis(200),
                silence_timeout: None,
                on_permanent_failure: FollowPermanentFailurePolicy::Wait,
                cancel: Some(cancel.clone()),
            },
        )
        .expect("follow");

    // Attempt 1: Opening -> Ready -> Waiting (NOT Err!)
    assert!(matches!(
        feed.next_item().expect("opening"),
        Some(FollowItem::State(FollowState::Opening))
    ));
    assert!(matches!(
        feed.next_item().expect("ready"),
        Some(FollowItem::State(FollowState::Ready))
    ));
    let w1 = feed
        .next_item()
        .expect("foreign producer must wait under Wait policy, not error");
    match w1 {
        Some(FollowItem::State(FollowState::Waiting { problem, retry_in })) => {
            assert!(
                problem.detail.contains("other"),
                "unexpected detail: {}",
                problem.detail
            );
            assert!(
                retry_in >= Duration::from_millis(30) && retry_in <= Duration::from_millis(60),
                "jittered pause out of [30ms, 60ms]: {retry_in:?}"
            );
        }
        other => panic!("expected Waiting for foreign producer, got {other:?}"),
    }

    // Attempt 2: Opening -> Waiting with retry_in >= 2500ms (above max_pause=200ms!)
    assert!(matches!(
        feed.next_item().expect("opening 2"),
        Some(FollowItem::State(FollowState::Opening))
    ));
    let w2 = feed.next_item().expect("waiting 2");
    match w2 {
        Some(FollowItem::State(FollowState::Waiting { retry_in, .. })) => {
            assert!(
                retry_in >= Duration::from_millis(2500),
                "retryAfterMs above max_pause must be honored, got {retry_in:?}"
            );
        }
        other => panic!("expected Waiting with retryAfterMs=2500ms, got {other:?}"),
    }

    cancel.cancel();
    let _ = srv.join();
}

#[test]
fn item10_follow_jitter_varies_in_half_to_full_band() {
    // Verify 50-100% jitter across repeated failures against a missing socket.
    let tmp = TempDir::new("sw-r1-jitter");
    let missing = tmp.path.join("missing.sock");
    let client = WireClient::new(WireClientOptions::new(&missing)).expect("client");
    let mut observed = Vec::new();
    for _ in 0..16 {
        let cancel = CancelToken::new().expect("cancel");
        let mut feed = client
            .follow(
                "sample.metrics",
                FollowOptions {
                    producer: None,
                    min_pause: Duration::from_millis(1000),
                    max_pause: Duration::from_millis(1000),
                    silence_timeout: None,
                    on_permanent_failure: FollowPermanentFailurePolicy::Wait,
                    cancel: Some(cancel.clone()),
                },
            )
            .expect("follow");
        let _ = feed.next_item().expect("opening");
        if let Some(FollowItem::State(FollowState::Waiting { retry_in, .. })) =
            feed.next_item().expect("waiting")
        {
            let ms = retry_in.as_millis();
            assert!(
                (500..=1000).contains(&ms),
                "jittered pause {ms}ms outside [500, 1000]"
            );
            observed.push(ms);
        }
        cancel.cancel();
    }
    let min = *observed.iter().min().unwrap_or(&0);
    let max = *observed.iter().max().unwrap_or(&0);
    assert!(
        min < 1000 && max > min,
        "backoff showed no 50-100% jitter: {observed:?}"
    );
}

#[test]
fn return2_sequential_calls_at_exact_max_inflight_never_get_503() {
    let tmp = TempDir::new("sw-r2-rate");
    let sock = tmp.path.join("rate.sock");
    let srv = ServiceIngressServer::bind(
        &sock,
        ServiceIngress::new(sample_descriptor(1), None).expect("ingress"),
        ServiceIngressServerOptions::default(),
        ok_handler,
    )
    .expect("bind");

    let mut ok_count = 0u32;
    let mut busy_count = 0u32;
    for _ in 0..2000 {
        let mut c = UnixStream::connect(&sock).expect("connect");
        c.write_all(&post_envelope("state.read", "{}"))
            .expect("write");
        let mut raw = String::new();
        c.read_to_string(&mut raw).expect("read full response");
        let line = raw.lines().next().unwrap_or_default();
        if line == "HTTP/1.1 200 OK" {
            ok_count += 1;
        } else if line.contains("503") {
            busy_count += 1;
        } else {
            panic!("unexpected response line: {line}");
        }
    }
    srv.stop();
    assert_eq!(
        busy_count, 0,
        "sequential calls at max_inflight=1 received {busy_count} spurious 503s (200s={ok_count})"
    );
    assert_eq!(ok_count, 2000);
}

#[test]
fn return3_slow_reader_60kb_response_holds_slot_and_second_caller_gets_503_promptly() {
    let tmp = TempDir::new("sw-r3-slow");
    let sock = tmp.path.join("slow.sock");
    let big_payload = "x".repeat(60_000);
    let srv = ServiceIngressServer::bind(
        &sock,
        ServiceIngress::new(sample_descriptor(1), None).expect("ingress"),
        ServiceIngressServerOptions {
            max_inflight: 1,
            write_timeout: Duration::from_secs(5),
        },
        move |_c, _p, _pl, _cancel| IngressResponse::json(200, &json!({ "blob": big_payload })),
    )
    .expect("bind");

    // First caller sends request and intentionally NEVER reads the 60 KB response.
    let mut slow = UnixStream::connect(&sock).expect("connect slow");
    slow.write_all(&post_envelope("state.read", "{}"))
        .expect("write slow");
    thread::sleep(Duration::from_millis(100));

    // Second caller must receive HTTP 503 promptly rather than waiting for write_timeout (5s).
    let start = Instant::now();
    let mut second = UnixStream::connect(&sock).expect("connect second");
    second
        .set_read_timeout(Some(Duration::from_secs(2)))
        .expect("set timeout");
    second
        .write_all(&post_envelope("state.read", "{}"))
        .expect("write second");
    let line = read_first_line(&mut second);
    let elapsed = start.elapsed();

    drop(slow);
    srv.stop();

    assert!(
        line.contains("503"),
        "expected HTTP 503 while slow reader holds 60KB response, got: {line:?} in {elapsed:?}"
    );
    assert!(
        elapsed < Duration::from_secs(1),
        "second caller waited {elapsed:?} instead of failing fast with 503"
    );
}
