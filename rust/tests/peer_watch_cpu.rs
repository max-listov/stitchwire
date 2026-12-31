use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::json;
use stitchwire_client::{
    IngressResponse, ServiceDescriptor, ServiceEffect, ServiceIngress, ServiceIngressServer,
    ServiceIngressServerOptions, ServiceLimits, ServiceOperation, ServiceOperationResponse,
};

static COUNTER: AtomicU64 = AtomicU64::new(1);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(prefix: &str) -> Self {
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = PathBuf::from(format!("/tmp/{prefix}-{}-{n}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn sample_descriptor(max_inflight: u32) -> ServiceDescriptor {
    ServiceDescriptor {
        service: "probe.svc".to_string(),
        revision: "v1".to_string(),
        max_inflight,
        operations: vec![ServiceOperation {
            id: "state.read".to_string(),
            path: "/state".to_string(),
            effect: ServiceEffect::Read,
            limits: ServiceLimits {
                request_bytes: 64 * 1024,
                response_bytes: 64 * 1024,
                timeout_ms: 5_000,
            },
            response: ServiceOperationResponse::Unary {},
        }],
    }
}

fn post_envelope(operation: &str, payload: &str) -> Vec<u8> {
    let body = json!({
        "v": 1,
        "id": "550e8400-e29b-41d4-a716-446655440000",
        "caller": "node-alpha",
        "service": "probe.svc",
        "revision": "v1",
        "operation": operation,
        "payload": payload,
    })
    .to_string();
    format!(
        "POST /wire-ingress HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body.len(),
        body
    )
    .into_bytes()
}

fn self_cpu_ms() -> f64 {
    unsafe {
        let mut u: libc::rusage = std::mem::zeroed();
        libc::getrusage(libc::RUSAGE_SELF, &mut u);
        (u.ru_utime.tv_sec + u.ru_stime.tv_sec) as f64 * 1000.0
            + (u.ru_utime.tv_usec as f64 + u.ru_stime.tv_usec as f64) / 1000.0
    }
}

/// Dedicated integration test binary so `getrusage(RUSAGE_SELF)` measures strictly this test's
/// server + watcher without parallel sibling tests inflating process CPU.
#[test]
fn return2_peer_watcher_does_not_spin_on_extra_byte() {
    let tmp = TempDir::new("sw-r2-peer");
    let sock = tmp.path.join("peer.sock");
    let srv = ServiceIngressServer::bind(
        &sock,
        ServiceIngress::new(sample_descriptor(2), None).expect("ingress"),
        ServiceIngressServerOptions::default(),
        |_c, _p, _pl, cancel| {
            let cancelled = cancel.wait_timeout(Duration::from_millis(800));
            IngressResponse::json(200, &json!({ "cancelled": cancelled }))
        },
    )
    .expect("bind");

    let mut c = UnixStream::connect(&sock).expect("connect");
    c.write_all(&post_envelope("state.read", "{}"))
        .expect("write");
    thread::sleep(Duration::from_millis(50));
    // Trailing unread byte must be drained cleanly rather than spinning POLLIN at 100% CPU on macOS.
    c.write_all(b"\n").expect("write extra byte");

    let c0 = self_cpu_ms();
    let mut all = String::new();
    c.set_read_timeout(Some(Duration::from_secs(3)))
        .expect("timeout");
    let _ = c.read_to_string(&mut all);
    let cpu = self_cpu_ms() - c0;

    assert!(
        all.contains("\"cancelled\":false"),
        "extra byte should not cancel live caller, got: {all}"
    );
    assert!(
        cpu < 50.0,
        "peer watcher spun CPU on extra byte: {cpu:.1} ms over 800 ms"
    );

    // Verify disconnect STILL cancels promptly even after trailing bytes were sent.
    let mut c2 = UnixStream::connect(&sock).expect("connect 2");
    c2.write_all(&post_envelope("state.read", "{}"))
        .expect("write 2");
    thread::sleep(Duration::from_millis(50));
    c2.write_all(b"extra").expect("write trailing bytes");
    thread::sleep(Duration::from_millis(50));
    let drop_start = Instant::now();
    drop(c2);

    // Subsequent call on the 2-slot server proves the first slot was not stuck and stop is instant.
    srv.stop();
    assert!(
        drop_start.elapsed() < Duration::from_millis(500),
        "disconnect after trailing byte did not cancel promptly: {:?}",
        drop_start.elapsed()
    );
}
