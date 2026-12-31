use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::{Duration, Instant};

use crate::cancel::{
    poll_fd, set_nonblocking_cloexec, sleep_cancellable, CancelToken, WaitOutcome,
};
use crate::error::{ClientErrorCode, DeliveryCertainty, WireClientError};
use crate::types::{DOOR_MAX_REQUEST_BYTES, SERVICE_TRACE_HEADER};

mod ndjson;
mod response;

pub(crate) use ndjson::NdjsonDoorStream;
pub(crate) use response::{
    read_response_headers, unary_json_request, validate_response_head, HttpBodyReader,
    ParsedHeaders,
};

pub(crate) const READ_CHUNK_BYTES: usize = 8192;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExpectedContentType {
    Json,
    Ndjson,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BodyFraming {
    ContentLength(usize),
    Chunked,
    UntilEof,
}

pub(crate) struct DoorRequest<'a> {
    pub(crate) socket_path: &'a Path,
    pub(crate) method: &'a str,
    pub(crate) path: &'a str,
    pub(crate) body: Option<&'a [u8]>,
    pub(crate) trace_id: Option<&'a str>,
    pub(crate) timeout: Duration,
    pub(crate) max_response_bytes: usize,
}

/// Non-blocking `AF_UNIX` connect with deadline and cross-thread cancellation.
/// Handles both `EINPROGRESS` (waits on `POLLOUT` + `SO_ERROR`) and Linux's `EAGAIN` when the
/// peer's listen backlog is full (retries with cancellable backoff until `deadline` or `cancel`).
pub(crate) fn connect_unix_cancellable(
    socket_path: &Path,
    cancel: Option<&CancelToken>,
    deadline: Option<Instant>,
) -> Result<UnixStream, WireClientError> {
    let bytes = socket_path.as_os_str().as_bytes();
    // SAFETY: `sockaddr_un` is a plain C struct zero-initialized safely.
    let mut addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
    if bytes.is_empty() || bytes.contains(&0) || bytes.len() >= addr.sun_path.len() {
        return Err(WireClientError::new(
            ClientErrorCode::InvalidRequest,
            "Invalid Unix socket path length",
            DeliveryCertainty::NotSent,
        ));
    }
    addr.sun_family = libc::AF_UNIX as libc::sa_family_t;
    // SAFETY: `bytes.len() < addr.sun_path.len()` leaves at least one trailing NUL byte.
    unsafe {
        std::ptr::copy_nonoverlapping(
            bytes.as_ptr(),
            addr.sun_path.as_mut_ptr().cast::<u8>(),
            bytes.len(),
        );
    }
    let addr_len = std::mem::size_of::<libc::sockaddr_un>() as libc::socklen_t;

    // SAFETY: creates a new Unix stream socket descriptor.
    let fd = unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_STREAM, 0) };
    if fd < 0 {
        return Err(map_connect_error(&io::Error::last_os_error()));
    }
    // Wrap immediately so every early return closes `fd`.
    // SAFETY: `fd` is a newly created valid socket descriptor exclusively owned here.
    let stream = unsafe { UnixStream::from_raw_fd(fd) };
    set_nonblocking_cloexec(stream.as_raw_fd()).map_err(|err| {
        WireClientError::new(
            ClientErrorCode::Transport,
            format!("Failed to configure Unix socket non-blocking mode: {err}"),
            DeliveryCertainty::NotSent,
        )
    })?;

    loop {
        if cancel.is_some_and(CancelToken::is_cancelled) {
            return Err(WireClientError::new(
                ClientErrorCode::Cancelled,
                "Wire connect cancelled",
                DeliveryCertainty::NotSent,
            )
            .with_cancellation_origin("caller-abort"));
        }
        if deadline.is_some_and(|d| Instant::now() >= d) {
            return Err(WireClientError::new(
                ClientErrorCode::Timeout,
                "Timed out connecting to local Wire door",
                DeliveryCertainty::NotSent,
            ));
        }

        // SAFETY: `stream.as_raw_fd()` is open and `addr` is initialized with length `addr_len`.
        let rc = unsafe {
            libc::connect(
                stream.as_raw_fd(),
                (&addr as *const libc::sockaddr_un).cast::<libc::sockaddr>(),
                addr_len,
            )
        };
        if rc == 0 {
            return Ok(stream);
        }
        let err = io::Error::last_os_error();
        let errno = err.raw_os_error().unwrap_or(0);
        if errno == libc::EINTR {
            continue;
        }
        if errno == libc::EINPROGRESS {
            match poll_fd(stream.as_raw_fd(), libc::POLLOUT, cancel, deadline) {
                Ok(WaitOutcome::Ready) => {
                    let mut so_err: libc::c_int = 0;
                    let mut len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
                    // SAFETY: querying SO_ERROR on an open socket descriptor.
                    let g_rc = unsafe {
                        libc::getsockopt(
                            stream.as_raw_fd(),
                            libc::SOL_SOCKET,
                            libc::SO_ERROR,
                            (&mut so_err as *mut libc::c_int).cast::<libc::c_void>(),
                            &mut len,
                        )
                    };
                    if g_rc != 0 {
                        return Err(map_connect_error(&io::Error::last_os_error()));
                    }
                    if so_err == 0 {
                        return Ok(stream);
                    }
                    return Err(map_connect_error(&io::Error::from_raw_os_error(so_err)));
                }
                Ok(WaitOutcome::Cancelled) => {
                    return Err(WireClientError::new(
                        ClientErrorCode::Cancelled,
                        "Wire connect cancelled",
                        DeliveryCertainty::NotSent,
                    )
                    .with_cancellation_origin("caller-abort"));
                }
                Ok(WaitOutcome::TimedOut) => {
                    return Err(WireClientError::new(
                        ClientErrorCode::Timeout,
                        "Timed out connecting to local Wire door",
                        DeliveryCertainty::NotSent,
                    ));
                }
                Err(poll_err) => {
                    return Err(WireClientError::new(
                        ClientErrorCode::Transport,
                        format!("Poll failed connecting to local Wire door: {poll_err}"),
                        DeliveryCertainty::NotSent,
                    ));
                }
            }
        }
        if errno == libc::EAGAIN || errno == libc::EWOULDBLOCK {
            // Linux returns EAGAIN on non-blocking AF_UNIX connect when the listener backlog is full.
            let step = match deadline {
                Some(d) => {
                    let rem = d.saturating_duration_since(Instant::now());
                    if rem.is_zero() {
                        return Err(WireClientError::new(
                            ClientErrorCode::Timeout,
                            "Timed out connecting to local Wire door (backlog full)",
                            DeliveryCertainty::NotSent,
                        ));
                    }
                    rem.min(Duration::from_millis(10))
                }
                None => Duration::from_millis(10),
            };
            if !sleep_cancellable(step, cancel) {
                return Err(WireClientError::new(
                    ClientErrorCode::Cancelled,
                    "Wire connect cancelled",
                    DeliveryCertainty::NotSent,
                )
                .with_cancellation_origin("caller-abort"));
            }
            continue;
        }
        return Err(map_connect_error(&err));
    }
}

fn map_connect_error(err: &io::Error) -> WireClientError {
    match err.kind() {
        io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused => WireClientError::new(
            ClientErrorCode::Unavailable,
            format!("Local Wire agent is unavailable: {err}"),
            DeliveryCertainty::NotSent,
        ),
        io::ErrorKind::PermissionDenied => WireClientError::new(
            ClientErrorCode::Permission,
            format!("Local Wire socket access denied: {err}"),
            DeliveryCertainty::NotSent,
        ),
        _ => WireClientError::new(
            ClientErrorCode::Transport,
            format!("Local Wire connection failed: {err}"),
            DeliveryCertainty::NotSent,
        ),
    }
}

pub(crate) fn write_all_cancellable(
    stream: &mut UnixStream,
    bytes: &[u8],
    cancel: Option<&CancelToken>,
    deadline: Option<Instant>,
) -> Result<(), WireClientError> {
    let fd = stream.as_raw_fd();
    let mut written: usize = 0;
    while written < bytes.len() {
        let Some(slice) = bytes.get(written..) else {
            break;
        };
        let delivery = if written == 0 {
            DeliveryCertainty::NotSent
        } else {
            DeliveryCertainty::Unknown
        };
        match poll_fd(fd, libc::POLLOUT, cancel, deadline) {
            Ok(WaitOutcome::Ready) => {}
            Ok(WaitOutcome::Cancelled) => {
                return Err(WireClientError::new(
                    ClientErrorCode::Cancelled,
                    "Wire operation cancelled",
                    delivery,
                )
                .with_cancellation_origin("caller-abort"));
            }
            Ok(WaitOutcome::TimedOut) => {
                return Err(WireClientError::new(
                    ClientErrorCode::Timeout,
                    "Timed out writing request to local Wire door",
                    delivery,
                ));
            }
            Err(err) => {
                return Err(WireClientError::new(
                    ClientErrorCode::Transport,
                    format!("Poll failed writing to local Wire door: {err}"),
                    delivery,
                ));
            }
        }
        match stream.write(slice) {
            Ok(0) => {
                return Err(WireClientError::new(
                    ClientErrorCode::UnexpectedEof,
                    "Local Wire socket closed while writing request",
                    delivery,
                ));
            }
            Ok(n) => {
                written = written.saturating_add(n);
            }
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => continue,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => {
                return Err(WireClientError::new(
                    ClientErrorCode::Transport,
                    format!("Local Wire write failed: {err}"),
                    delivery,
                ));
            }
        }
    }
    Ok(())
}

pub(crate) fn read_some_cancellable(
    stream: &mut UnixStream,
    buf: &mut [u8],
    cancel: Option<&CancelToken>,
    deadline: Option<Instant>,
) -> Result<usize, WireClientError> {
    let fd = stream.as_raw_fd();
    loop {
        match poll_fd(fd, libc::POLLIN, cancel, deadline) {
            Ok(WaitOutcome::Ready) => {}
            Ok(WaitOutcome::Cancelled) => {
                return Err(WireClientError::new(
                    ClientErrorCode::Cancelled,
                    "Wire operation cancelled",
                    DeliveryCertainty::Unknown,
                )
                .with_cancellation_origin("caller-abort"));
            }
            Ok(WaitOutcome::TimedOut) => {
                return Err(WireClientError::new(
                    ClientErrorCode::Timeout,
                    "Timed out reading response from local Wire door",
                    DeliveryCertainty::Unknown,
                ));
            }
            Err(err) => {
                return Err(WireClientError::new(
                    ClientErrorCode::Transport,
                    format!("Poll failed reading from local Wire door: {err}"),
                    DeliveryCertainty::Unknown,
                ));
            }
        }
        match stream.read(buf) {
            Ok(n) => return Ok(n),
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => continue,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => {
                return Err(WireClientError::new(
                    ClientErrorCode::Transport,
                    format!("Local Wire read failed: {err}"),
                    DeliveryCertainty::Unknown,
                ));
            }
        }
    }
}

pub(crate) fn open_door_connection(
    req: &DoorRequest<'_>,
    cancel: Option<&CancelToken>,
    deadline: Option<Instant>,
    expected: ExpectedContentType,
) -> Result<(ParsedHeaders, UnixStream), WireClientError> {
    if cancel.is_some_and(CancelToken::is_cancelled) {
        return Err(WireClientError::new(
            ClientErrorCode::Cancelled,
            "Wire operation cancelled",
            DeliveryCertainty::NotSent,
        )
        .with_cancellation_origin("caller-abort"));
    }
    if let Some(b) = req.body {
        if b.len() > DOOR_MAX_REQUEST_BYTES {
            return Err(WireClientError::new(
                ClientErrorCode::Limit,
                "Encoded Wire request exceeds byte limit",
                DeliveryCertainty::NotSent,
            ));
        }
    }

    let mut stream = connect_unix_cancellable(req.socket_path, cancel, deadline)?;

    let mut encoded = Vec::with_capacity(256 + req.body.map_or(0, <[u8]>::len));
    let _ = write!(
        encoded,
        "{} {} HTTP/1.1\r\nHost: wire.invalid\r\nAccept: application/json, application/x-ndjson\r\nConnection: close\r\n",
        req.method, req.path
    );
    if let Some(tid) = req.trace_id {
        let _ = write!(encoded, "{SERVICE_TRACE_HEADER}: {tid}\r\n");
    }
    if let Some(b) = req.body {
        let _ = write!(
            encoded,
            "Content-Type: application/json\r\nContent-Length: {}\r\n\r\n",
            b.len()
        );
        encoded.extend_from_slice(b);
    } else {
        encoded.extend_from_slice(b"\r\n");
    }

    write_all_cancellable(&mut stream, &encoded, cancel, deadline)?;
    let headers = read_response_headers(&mut stream, cancel, deadline)?;
    validate_response_head(&headers, expected)?;
    Ok((headers, stream))
}
