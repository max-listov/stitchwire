use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use serde_json::json;

use crate::cancel::CancelToken;
use crate::error::{ClientErrorCode, DeliveryCertainty, WireClientError};
use crate::ingress::{IngressResponse, ServiceCaller, ServiceIngress};
use crate::ingress_accept::{accept_loop, SlotGuard, WorkQueue};
use crate::ingress_http::{read_incoming_request, write_response, ReadRequestError};
use crate::ingress_socket::{bind_unix_socket_0600, remove_owned_socket};
use crate::ingress_watch::{peer_watch_loop, PeerWatch};
use crate::types::SERVICE_MAX_INFLIGHT;

/// Configuration for [`ServiceIngressServer`].
#[derive(Debug, Clone)]
pub struct ServiceIngressServerOptions {
    pub max_inflight: u32,
    pub write_timeout: Duration,
}

impl Default for ServiceIngressServerOptions {
    fn default() -> Self {
        Self {
            max_inflight: 0, // 0 means inherit `descriptor.max_inflight`
            write_timeout: Duration::from_secs(30),
        }
    }
}

type IngressHandler =
    Arc<dyn Fn(ServiceCaller, &str, &str, &CancelToken) -> IngressResponse + Send + Sync>;

/// Bounded-concurrency owner HTTP-over-Unix server with atomic `0600` socket creation,
/// per-request caller-disconnect cancellation, and instant cross-thread shutdown.
pub struct ServiceIngressServer {
    socket_path: PathBuf,
    bound_dev: u64,
    bound_ino: u64,
    stop_token: CancelToken,
    work: Arc<WorkQueue>,
    peer_watch: Arc<PeerWatch>,
    accept_thread: Option<JoinHandle<()>>,
    watch_thread: Option<JoinHandle<()>>,
    workers: Vec<JoinHandle<()>>,
}

impl ServiceIngressServer {
    pub fn bind<F>(
        socket_path: impl Into<PathBuf>,
        ingress: ServiceIngress,
        options: ServiceIngressServerOptions,
        handler: F,
    ) -> Result<Self, WireClientError>
    where
        F: Fn(ServiceCaller, &str, &str, &CancelToken) -> IngressResponse + Send + Sync + 'static,
    {
        let socket_path = socket_path.into();
        let sock_str = socket_path.to_str().ok_or_else(|| {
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

        let max_inflight = if options.max_inflight == 0 {
            ingress.descriptor().max_inflight
        } else {
            options.max_inflight
        }
        .clamp(1, SERVICE_MAX_INFLIGHT) as usize;

        let (listener, bound_dev, bound_ino) = bind_unix_socket_0600(&socket_path)?;
        if let Err(err) = listener.set_nonblocking(true) {
            drop(listener);
            remove_owned_socket(&socket_path, bound_dev, bound_ino);
            return Err(WireClientError::new(
                ClientErrorCode::Transport,
                format!("Failed to set ingress listener non-blocking: {err}"),
                DeliveryCertainty::NotSent,
            ));
        }

        let stop_token = match CancelToken::new() {
            Ok(t) => t,
            Err(err) => {
                drop(listener);
                remove_owned_socket(&socket_path, bound_dev, bound_ino);
                return Err(WireClientError::new(
                    ClientErrorCode::Transport,
                    format!("Cannot create ingress cancellation pipe: {err}"),
                    DeliveryCertainty::NotSent,
                ));
            }
        };

        let peer_watch = match PeerWatch::new() {
            Ok(w) => Arc::new(w),
            Err(err) => {
                drop(listener);
                remove_owned_socket(&socket_path, bound_dev, bound_ino);
                return Err(WireClientError::new(
                    ClientErrorCode::Transport,
                    format!("Cannot create peer disconnect watcher pipe: {err}"),
                    DeliveryCertainty::NotSent,
                ));
            }
        };

        let work = Arc::new(WorkQueue::new(max_inflight));
        let ingress = Arc::new(ingress);
        let handler: IngressHandler = Arc::new(handler);
        let write_timeout = options.write_timeout;

        let mut server = Self {
            socket_path,
            bound_dev,
            bound_ino,
            stop_token,
            work,
            peer_watch,
            accept_thread: None,
            watch_thread: None,
            workers: Vec::with_capacity(max_inflight),
        };

        let pw = Arc::clone(&server.peer_watch);
        let pw_stop = server.stop_token.clone();
        match thread::Builder::new()
            .name("sw-peer-watch".to_string())
            .spawn(move || peer_watch_loop(pw, pw_stop))
        {
            Ok(h) => server.watch_thread = Some(h),
            Err(err) => {
                drop(listener);
                server.shutdown_inner();
                return Err(WireClientError::new(
                    ClientErrorCode::Capacity,
                    format!("Cannot spawn ingress watcher thread: {err}"),
                    DeliveryCertainty::NotSent,
                ));
            }
        }

        for idx in 0..max_inflight {
            let w_work = Arc::clone(&server.work);
            let w_stop = server.stop_token.clone();
            let w_watch = Arc::clone(&server.peer_watch);
            let w_ingress = Arc::clone(&ingress);
            let w_handler = Arc::clone(&handler);
            match thread::Builder::new()
                .name(format!("sw-worker-{idx}"))
                .spawn(move || {
                    worker_loop(w_work, w_stop, w_watch, w_ingress, w_handler, write_timeout);
                }) {
                Ok(h) => server.workers.push(h),
                Err(err) => {
                    drop(listener);
                    server.shutdown_inner();
                    return Err(WireClientError::new(
                        ClientErrorCode::Capacity,
                        format!("Cannot spawn ingress worker thread: {err}"),
                        DeliveryCertainty::NotSent,
                    ));
                }
            }
        }

        let a_work = Arc::clone(&server.work);
        let a_stop = server.stop_token.clone();
        match thread::Builder::new()
            .name("sw-accept".to_string())
            .spawn(move || {
                accept_loop(listener, a_work, a_stop);
            }) {
            Ok(h) => server.accept_thread = Some(h),
            Err(err) => {
                server.shutdown_inner();
                return Err(WireClientError::new(
                    ClientErrorCode::Capacity,
                    format!("Cannot spawn ingress accept thread: {err}"),
                    DeliveryCertainty::NotSent,
                ));
            }
        }

        Ok(server)
    }

    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    pub fn stop_token(&self) -> CancelToken {
        self.stop_token.clone()
    }

    /// Stops accepting new connections, cancels active requests immediately, joins all threads,
    /// and removes the Unix socket file only if it still points to this server's `(dev, ino)`.
    pub fn stop(mut self) {
        self.shutdown_inner();
    }

    fn shutdown_inner(&mut self) {
        self.stop_token.cancel();
        self.work.mark_stopped();
        self.peer_watch.mark_stopped();
        if let Some(handle) = self.accept_thread.take() {
            let _ = handle.join();
        }
        if let Some(handle) = self.watch_thread.take() {
            let _ = handle.join();
        }
        for handle in self.workers.drain(..) {
            let _ = handle.join();
        }
        remove_owned_socket(&self.socket_path, self.bound_dev, self.bound_ino);
    }
}

impl Drop for ServiceIngressServer {
    fn drop(&mut self) {
        self.shutdown_inner();
    }
}

fn worker_loop(
    work: Arc<WorkQueue>,
    stop: CancelToken,
    peer_watch: Arc<PeerWatch>,
    ingress: Arc<ServiceIngress>,
    handler: IngressHandler,
    write_timeout: Duration,
) {
    loop {
        let stream = {
            let mut guard = work
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            while guard.queue.is_empty() && !guard.stopped {
                match work.cond.wait(guard) {
                    Ok(g) => guard = g,
                    Err(poisoned) => guard = poisoned.into_inner(),
                }
            }
            if guard.stopped {
                break;
            }
            guard.queue.pop_front()
        };
        let Some(mut stream) = stream else {
            continue;
        };
        let slot = SlotGuard {
            active: Arc::clone(&work),
        };
        handle_connection(
            &mut stream,
            &ingress,
            &handler,
            &stop,
            &peer_watch,
            write_timeout,
            Some(slot),
        );
    }
}

fn handle_connection(
    stream: &mut UnixStream,
    ingress: &ServiceIngress,
    handler: &IngressHandler,
    server_stop: &CancelToken,
    peer_watch: &Arc<PeerWatch>,
    write_timeout: Duration,
    mut slot: Option<SlotGuard>,
) {
    let req = match read_incoming_request(
        stream,
        ingress.envelope_bytes(),
        ingress.body_timeout(),
        server_stop,
    ) {
        Ok(req) => req,
        Err(ReadRequestError::Deadline) => {
            write_response(
                stream,
                IngressResponse::refusal("service envelope was not read within its deadline"),
                server_stop,
                write_timeout,
                || {
                    let _ = slot.take();
                },
            );
            return;
        }
        Err(ReadRequestError::TooLarge) => {
            write_response(
                stream,
                IngressResponse::refusal("service envelope exceeds the descriptor request limit"),
                server_stop,
                write_timeout,
                || {
                    let _ = slot.take();
                },
            );
            return;
        }
        Err(ReadRequestError::Io) => {
            write_response(
                stream,
                IngressResponse::refusal("service envelope could not be read"),
                server_stop,
                write_timeout,
                || {
                    let _ = slot.take();
                },
            );
            return;
        }
        Err(ReadRequestError::Cancelled) => return,
    };

    // Per-request cancel token fires on BOTH server shutdown and caller socket disconnect.
    let req_cancel = CancelToken::new().unwrap_or_else(|_| server_stop.clone());
    let mut watch_guard =
        Some(peer_watch.register(stream.as_raw_fd(), req_cancel.clone(), server_stop));

    let response = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        ingress.dispatch(&req, |caller, path, payload| {
            handler(caller, path, payload, &req_cancel)
        })
    })) {
        Ok(resp) => resp,
        Err(_) => IngressResponse::json(
            500,
            &json!({
                "error": "internal-error",
                "detail": "service handler panicked"
            }),
        ),
    };
    // Release peer watch and concurrency slot right before writing the final response bytes so a
    // sequential caller reading the answer and immediately reconnecting never meets a spurious 503.
    write_response(stream, response, &req_cancel, write_timeout, || {
        let _ = watch_guard.take();
        let _ = slot.take();
    });
}
