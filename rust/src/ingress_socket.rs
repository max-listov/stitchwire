use std::fs;
use std::io::{self, Read, Write};
use std::net::Shutdown;
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::time::{Duration, Instant};

use crate::cancel::set_nonblocking_cloexec;
use crate::error::{ClientErrorCode, DeliveryCertainty, WireClientError};

pub(crate) const MAX_INCOMING_HEADER_BYTES: usize = 64 * 1024;
const BUSY_DRAIN_DEADLINE: Duration = Duration::from_millis(1000);
const MAX_BUSY_DRAIN_BYTES: usize = 8 * 1024 * 1024;
const BUSY_RESPONSE_BYTES: &[u8] = b"HTTP/1.1 503 Service Unavailable\r\nContent-Type: application/json\r\nContent-Length: 72\r\nConnection: close\r\n\r\n{\"detail\":\"service ingress concurrency limit reached\",\"error\":\"capacity\"}";

pub(crate) fn remove_owned_socket(path: &Path, expected_dev: u64, expected_ino: u64) {
    if let Ok(meta) = fs::symlink_metadata(path) {
        if meta.dev() == expected_dev && meta.ino() == expected_ino {
            let _ = fs::remove_file(path);
        }
    }
}

enum SocketLiveness {
    Dead,
    Live,
}

/// Fail-closed liveness probe for an existing Unix socket: returns `Dead` ONLY on `ECONNREFUSED`
/// or `ENOENT`. A live listener, full backlog (`EAGAIN`/`EINPROGRESS`), or permission error
/// (`EACCES`/`EPERM`) returns `Live`.
fn probe_socket_liveness(socket_path: &Path) -> SocketLiveness {
    let bytes = socket_path.as_os_str().as_bytes();
    // SAFETY: `sockaddr_un` is a plain C struct.
    let mut addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
    if bytes.is_empty() || bytes.contains(&0) || bytes.len() >= addr.sun_path.len() {
        return SocketLiveness::Live;
    }
    addr.sun_family = libc::AF_UNIX as libc::sa_family_t;
    // SAFETY: `bytes.len() < addr.sun_path.len()`.
    unsafe {
        std::ptr::copy_nonoverlapping(
            bytes.as_ptr(),
            addr.sun_path.as_mut_ptr().cast::<u8>(),
            bytes.len(),
        );
    }
    let addr_len = std::mem::size_of::<libc::sockaddr_un>() as libc::socklen_t;
    // SAFETY: creating temporary Unix stream socket for liveness check.
    let fd = unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_STREAM, 0) };
    if fd < 0 {
        return SocketLiveness::Live;
    }
    // SAFETY: `fd` is exclusively owned and closed on drop.
    let stream = unsafe { UnixStream::from_raw_fd(fd) };
    if set_nonblocking_cloexec(stream.as_raw_fd()).is_err() {
        return SocketLiveness::Live;
    }
    // SAFETY: probing socket with initialized `addr`.
    let rc = unsafe {
        libc::connect(
            stream.as_raw_fd(),
            (&addr as *const libc::sockaddr_un).cast::<libc::sockaddr>(),
            addr_len,
        )
    };
    if rc == 0 {
        return SocketLiveness::Live;
    }
    let errno = io::Error::last_os_error().raw_os_error().unwrap_or(0);
    if errno == libc::ECONNREFUSED || errno == libc::ENOENT {
        SocketLiveness::Dead
    } else {
        SocketLiveness::Live
    }
}

/// Atomically binds a `0600` Unix socket without overwriting ordinary files, symlinks, or live
/// sockets. Replaces only verified dead (`ECONNREFUSED`) sockets; uses `hard_link` when publishing
/// to a fresh path so a concurrent creator cannot be overwritten.
pub(crate) fn bind_unix_socket_0600(
    socket_path: &Path,
) -> Result<(UnixListener, u64, u64), WireClientError> {
    let Some(parent) = socket_path.parent() else {
        return Err(WireClientError::new(
            ClientErrorCode::InvalidRequest,
            "socket_path has no parent directory",
            DeliveryCertainty::NotSent,
        ));
    };

    let replace_stale = match fs::symlink_metadata(socket_path) {
        Ok(meta) => {
            if !meta.file_type().is_socket() {
                return Err(WireClientError::new(
                    ClientErrorCode::InvalidRequest,
                    format!(
                        "Refusing to replace non-socket path {}",
                        socket_path.display()
                    ),
                    DeliveryCertainty::NotSent,
                ));
            }
            match probe_socket_liveness(socket_path) {
                SocketLiveness::Live => {
                    return Err(WireClientError::new(
                        ClientErrorCode::Unavailable,
                        format!(
                            "Unix socket {} is already in use by a live listener",
                            socket_path.display()
                        ),
                        DeliveryCertainty::NotSent,
                    ));
                }
                SocketLiveness::Dead => true,
            }
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => false,
        Err(err) => {
            return Err(WireClientError::new(
                ClientErrorCode::Permission,
                format!(
                    "Cannot inspect socket path {}: {err}",
                    socket_path.display()
                ),
                DeliveryCertainty::NotSent,
            ));
        }
    };

    let nonce = uuid::Uuid::new_v4().simple().to_string();
    let short_nonce: String = nonce.chars().take(12).collect();
    let tmp_path = parent.join(format!(".sw-s-{short_nonce}.sock"));
    let listener = UnixListener::bind(&tmp_path).map_err(|err| {
        WireClientError::new(
            ClientErrorCode::Transport,
            format!(
                "Cannot bind temporary Unix socket {}: {err}",
                tmp_path.display()
            ),
            DeliveryCertainty::NotSent,
        )
    })?;
    if let Err(err) = fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o600)) {
        drop(listener);
        let _ = fs::remove_file(&tmp_path);
        return Err(WireClientError::new(
            ClientErrorCode::Permission,
            format!("Cannot chmod Unix socket 0600: {err}"),
            DeliveryCertainty::NotSent,
        ));
    }
    let meta = match fs::symlink_metadata(&tmp_path) {
        Ok(m) => m,
        Err(err) => {
            drop(listener);
            let _ = fs::remove_file(&tmp_path);
            return Err(WireClientError::new(
                ClientErrorCode::Transport,
                format!("Cannot stat temporary Unix socket: {err}"),
                DeliveryCertainty::NotSent,
            ));
        }
    };
    let dev = meta.dev();
    let ino = meta.ino();

    if replace_stale {
        if let Err(err) = fs::rename(&tmp_path, socket_path) {
            drop(listener);
            let _ = fs::remove_file(&tmp_path);
            return Err(WireClientError::new(
                ClientErrorCode::Transport,
                format!(
                    "Cannot publish Unix socket {}: {err}",
                    socket_path.display()
                ),
                DeliveryCertainty::NotSent,
            ));
        }
    } else {
        if let Err(err) = fs::hard_link(&tmp_path, socket_path) {
            drop(listener);
            let _ = fs::remove_file(&tmp_path);
            let code = if err.kind() == io::ErrorKind::AlreadyExists {
                ClientErrorCode::Unavailable
            } else {
                ClientErrorCode::Transport
            };
            return Err(WireClientError::new(
                code,
                format!(
                    "Cannot publish Unix socket {}: {err}",
                    socket_path.display()
                ),
                DeliveryCertainty::NotSent,
            ));
        }
        let _ = fs::remove_file(&tmp_path);
    }

    Ok((listener, dev, ino))
}

/// Non-blocking HTTP/1.1 503 responder driven inside `accept_loop`. Drains the incoming request
/// (headers + `Content-Length` body) before writing 503 + FIN so large POST clients never see
/// `ECONNRESET` before reading the refusal.
pub(crate) struct BusySocket {
    pub(crate) stream: UnixStream,
    head_buf: Vec<u8>,
    headers_parsed: bool,
    request_done: bool,
    remaining_body: usize,
    drained_total: usize,
    out_pos: usize,
    wrote_fin: bool,
    pub(crate) deadline: Instant,
}

impl BusySocket {
    pub(crate) fn new(stream: UnixStream) -> Self {
        Self {
            stream,
            head_buf: Vec::with_capacity(512),
            headers_parsed: false,
            request_done: false,
            remaining_body: 0,
            drained_total: 0,
            out_pos: 0,
            wrote_fin: false,
            deadline: Instant::now() + BUSY_DRAIN_DEADLINE,
        }
    }

    pub(crate) fn want_write(&self) -> bool {
        self.request_done && !self.wrote_fin
    }

    pub(crate) fn step(&mut self, scratch: &mut [u8]) -> bool {
        loop {
            match self.stream.read(scratch) {
                Ok(0) => {
                    if self.wrote_fin {
                        return false;
                    }
                    self.request_done = true;
                    break;
                }
                Ok(n) => {
                    self.drained_total = self.drained_total.saturating_add(n);
                    if !self.headers_parsed {
                        if let Some(slice) = scratch.get(..n) {
                            if self.head_buf.len() < MAX_INCOMING_HEADER_BYTES {
                                self.head_buf.extend_from_slice(slice);
                            }
                        }
                        if let Some(pos) = self.head_buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            let body_start = pos.saturating_add(4);
                            let mut cl: usize = 0;
                            if let Some(hbytes) = self.head_buf.get(..pos) {
                                if let Ok(hstr) = std::str::from_utf8(hbytes) {
                                    for line in hstr.split("\r\n").skip(1) {
                                        if let Some((k, v)) = line.split_once(':') {
                                            if k.trim().eq_ignore_ascii_case("content-length") {
                                                if let Ok(len) = v.trim().parse::<usize>() {
                                                    cl = len;
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                            let already = self.head_buf.len().saturating_sub(body_start);
                            self.head_buf.clear();
                            self.head_buf.shrink_to(0);
                            self.headers_parsed = true;
                            if cl > MAX_BUSY_DRAIN_BYTES || already >= cl {
                                self.remaining_body = 0;
                                self.request_done = true;
                            } else {
                                self.remaining_body = cl.saturating_sub(already);
                            }
                        } else if self.head_buf.len() >= MAX_INCOMING_HEADER_BYTES {
                            self.head_buf.clear();
                            self.headers_parsed = true;
                            self.request_done = true;
                        }
                    } else if !self.request_done {
                        self.remaining_body = self.remaining_body.saturating_sub(n);
                        if self.remaining_body == 0 || self.drained_total >= MAX_BUSY_DRAIN_BYTES {
                            self.request_done = true;
                        }
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(_) => return false,
            }
        }

        if self.request_done && !self.wrote_fin {
            while let Some(rem) = BUSY_RESPONSE_BYTES.get(self.out_pos..) {
                if rem.is_empty() {
                    break;
                }
                match self.stream.write(rem) {
                    Ok(0) => return false,
                    Ok(n) => self.out_pos = self.out_pos.saturating_add(n),
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                    Err(_) => return false,
                }
            }
            if self.out_pos >= BUSY_RESPONSE_BYTES.len() {
                let _ = self.stream.shutdown(Shutdown::Write);
                self.wrote_fin = true;
            }
        }
        Instant::now() < self.deadline
    }
}
