use std::collections::BTreeMap;
use std::io::{self, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::time::{Duration, Instant};

use crate::cancel::{poll_fd, CancelToken, WaitOutcome};
use crate::ingress::{IngressHttpRequest, IngressResponse};
use crate::ingress_socket::MAX_INCOMING_HEADER_BYTES;

/// Chunked HTTP stream writer passed to [`IngressResponse::StreamWriter`] closures.
pub struct IngressStreamWriter<'a> {
    stream: &'a mut UnixStream,
    cancel: &'a CancelToken,
    write_timeout: Duration,
}

impl IngressStreamWriter<'_> {
    /// Writes one HTTP chunk to the local agent. Returns `Err(BrokenPipe)` if the caller
    /// disconnected, the server stopped, or the write deadline elapsed.
    pub fn write_chunk(&mut self, bytes: &[u8]) -> io::Result<()> {
        if bytes.is_empty() {
            return Ok(());
        }
        if self.cancel.is_cancelled() {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "request cancelled",
            ));
        }
        let deadline = Instant::now() + self.write_timeout;
        let prefix = format!("{:x}\r\n", bytes.len());
        if !write_slice_deadline(self.stream, prefix.as_bytes(), self.cancel, deadline)
            || !write_slice_deadline(self.stream, bytes, self.cancel, deadline)
            || !write_slice_deadline(self.stream, b"\r\n", self.cancel, deadline)
        {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "failed to write stream chunk",
            ));
        }
        Ok(())
    }
}

pub(crate) enum ReadRequestError {
    Deadline,
    TooLarge,
    Io,
    Cancelled,
}

pub(crate) fn read_incoming_request(
    stream: &mut UnixStream,
    max_body_bytes: usize,
    body_timeout: Duration,
    stop: &CancelToken,
) -> Result<IngressHttpRequest, ReadRequestError> {
    let deadline = Instant::now() + body_timeout;
    let fd = stream.as_raw_fd();
    let mut raw = Vec::with_capacity(1024);
    let mut tmp = [0u8; 4096];

    let header_end = loop {
        if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        if raw.len() >= MAX_INCOMING_HEADER_BYTES {
            return Err(ReadRequestError::TooLarge);
        }
        match poll_fd(fd, libc::POLLIN, Some(stop), Some(deadline)) {
            Ok(WaitOutcome::Ready) => {}
            Ok(WaitOutcome::TimedOut) => return Err(ReadRequestError::Deadline),
            Ok(WaitOutcome::Cancelled) => return Err(ReadRequestError::Cancelled),
            Err(_) => return Err(ReadRequestError::Io),
        }
        match stream.read(&mut tmp) {
            Ok(0) => return Err(ReadRequestError::Io),
            Ok(n) => {
                if let Some(slice) = tmp.get(..n) {
                    raw.extend_from_slice(slice);
                }
            }
            Err(e)
                if e.kind() == io::ErrorKind::WouldBlock
                    || e.kind() == io::ErrorKind::Interrupted =>
            {
                continue;
            }
            Err(_) => return Err(ReadRequestError::Io),
        }
    };

    let Some(header_bytes) = raw.get(..header_end) else {
        return Err(ReadRequestError::Io);
    };
    let Ok(header_str) = std::str::from_utf8(header_bytes) else {
        return Err(ReadRequestError::Io);
    };
    let mut lines = header_str.split("\r\n");
    let Some(request_line) = lines.next() else {
        return Err(ReadRequestError::Io);
    };
    let method = request_line
        .split_whitespace()
        .next()
        .unwrap_or_default()
        .to_string();

    let mut headers = BTreeMap::new();
    let mut content_length: Option<usize> = None;
    let mut chunked = false;
    for line in lines {
        let Some((name, val)) = line.split_once(':') else {
            continue;
        };
        let key = name.trim().to_ascii_lowercase();
        let value = val.trim().to_string();
        if key == "content-length" {
            if let Ok(n) = value.parse::<usize>() {
                content_length = Some(n);
            }
        } else if key == "transfer-encoding" && value.to_ascii_lowercase().contains("chunked") {
            chunked = true;
        }
        headers.insert(key, value);
    }

    if method != "POST" {
        return Ok(IngressHttpRequest {
            method,
            headers,
            body: Vec::new(),
        });
    }

    if let Some(len) = content_length {
        if len > max_body_bytes {
            return Err(ReadRequestError::TooLarge);
        }
    }

    let mut leftover = raw
        .get(header_end.saturating_add(4)..)
        .map(ToOwned::to_owned)
        .unwrap_or_default();

    let body = if chunked {
        read_chunked_request_body(stream, leftover, max_body_bytes, deadline, stop)?
    } else if let Some(len) = content_length {
        while leftover.len() < len {
            match poll_fd(fd, libc::POLLIN, Some(stop), Some(deadline)) {
                Ok(WaitOutcome::Ready) => {}
                Ok(WaitOutcome::TimedOut) => return Err(ReadRequestError::Deadline),
                Ok(WaitOutcome::Cancelled) => return Err(ReadRequestError::Cancelled),
                Err(_) => return Err(ReadRequestError::Io),
            }
            let want = (len - leftover.len()).min(tmp.len());
            let Some(buf_slice) = tmp.get_mut(..want) else {
                break;
            };
            match stream.read(buf_slice) {
                Ok(0) => return Err(ReadRequestError::Io),
                Ok(n) => {
                    if let Some(s) = buf_slice.get(..n) {
                        leftover.extend_from_slice(s);
                    }
                }
                Err(e)
                    if e.kind() == io::ErrorKind::WouldBlock
                        || e.kind() == io::ErrorKind::Interrupted =>
                {
                    continue;
                }
                Err(_) => return Err(ReadRequestError::Io),
            }
        }
        leftover.truncate(len);
        leftover
    } else {
        leftover
    };

    Ok(IngressHttpRequest {
        method,
        headers,
        body,
    })
}

fn read_chunked_request_body(
    stream: &mut UnixStream,
    mut buf: Vec<u8>,
    max_body_bytes: usize,
    deadline: Instant,
    stop: &CancelToken,
) -> Result<Vec<u8>, ReadRequestError> {
    let fd = stream.as_raw_fd();
    let mut pos: usize = 0;
    let mut out = Vec::new();
    let mut tmp = [0u8; 4096];

    let mut fill = |stream: &mut UnixStream,
                    buf: &mut Vec<u8>,
                    pos: &mut usize|
     -> Result<(), ReadRequestError> {
        if *pos > 8192 {
            buf.drain(..*pos);
            *pos = 0;
        }
        loop {
            match poll_fd(fd, libc::POLLIN, Some(stop), Some(deadline)) {
                Ok(WaitOutcome::Ready) => {}
                Ok(WaitOutcome::TimedOut) => return Err(ReadRequestError::Deadline),
                Ok(WaitOutcome::Cancelled) => return Err(ReadRequestError::Cancelled),
                Err(_) => return Err(ReadRequestError::Io),
            }
            match stream.read(&mut tmp) {
                Ok(0) => return Err(ReadRequestError::Io),
                Ok(n) => {
                    if let Some(s) = tmp.get(..n) {
                        buf.extend_from_slice(s);
                    }
                    return Ok(());
                }
                Err(e)
                    if e.kind() == io::ErrorKind::WouldBlock
                        || e.kind() == io::ErrorKind::Interrupted =>
                {
                    continue;
                }
                Err(_) => return Err(ReadRequestError::Io),
            }
        }
    };

    loop {
        let crlf = loop {
            let avail = buf.get(pos..).unwrap_or_default();
            if let Some(p) = avail.windows(2).position(|w| w == b"\r\n") {
                break p;
            }
            if avail.len() > 128 {
                return Err(ReadRequestError::Io);
            }
            fill(stream, &mut buf, &mut pos)?;
        };
        let line_bytes = buf.get(pos..pos.saturating_add(crlf)).unwrap_or_default();
        let Ok(line_str) = std::str::from_utf8(line_bytes) else {
            return Err(ReadRequestError::Io);
        };
        let size_hex = line_str.split(';').next().unwrap_or_default().trim();
        let Ok(chunk_len) = usize::from_str_radix(size_hex, 16) else {
            return Err(ReadRequestError::Io);
        };
        pos = pos.saturating_add(crlf.saturating_add(2));
        if chunk_len == 0 {
            break;
        }
        if out.len().saturating_add(chunk_len) > max_body_bytes {
            return Err(ReadRequestError::TooLarge);
        }
        let need = chunk_len.saturating_add(2);
        while buf.len().saturating_sub(pos) < need {
            fill(stream, &mut buf, &mut pos)?;
        }
        if let Some(data) = buf.get(pos..pos.saturating_add(chunk_len)) {
            out.extend_from_slice(data);
        }
        pos = pos.saturating_add(need);
    }
    Ok(out)
}

fn status_reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        204 => "No Content",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        _ => "Status",
    }
}

pub(crate) fn write_slice_deadline(
    stream: &mut UnixStream,
    bytes: &[u8],
    stop: &CancelToken,
    deadline: Instant,
) -> bool {
    let fd = stream.as_raw_fd();
    let mut written: usize = 0;
    while written < bytes.len() {
        let Some(slice) = bytes.get(written..) else {
            break;
        };
        match poll_fd(fd, libc::POLLOUT, Some(stop), Some(deadline)) {
            Ok(WaitOutcome::Ready) => {}
            _ => return false,
        }
        match stream.write(slice) {
            Ok(0) => return false,
            Ok(n) => written = written.saturating_add(n),
            Err(e)
                if e.kind() == io::ErrorKind::WouldBlock
                    || e.kind() == io::ErrorKind::Interrupted =>
            {
                continue;
            }
            Err(_) => return false,
        }
    }
    true
}

/// Conservative ceiling guaranteed to fit in one non-blocking write into an empty `AF_UNIX`
/// `SO_SNDBUF` on macOS (8 KiB default) and Linux (208 KiB default).
const ATOMIC_SMALL_RESPONSE_BYTES: usize = 4096;

/// Releases the peer watch and slot only once the remaining response fits in the socket without
/// stalling the worker: small unary responses (`<= 4 KiB`) release right before one atomic write
/// after `POLLOUT`; larger bodies and stream terminators hold the slot until only 1 byte remains.
fn write_with_late_slot_release<F>(
    stream: &mut UnixStream,
    bytes: &[u8],
    stop: &CancelToken,
    deadline: Instant,
    atomic_small: bool,
    mut before_final_write: F,
) where
    F: FnMut(),
{
    let fd = stream.as_raw_fd();
    let poll_out = || {
        matches!(
            poll_fd(fd, libc::POLLOUT, Some(stop), Some(deadline)),
            Ok(WaitOutcome::Ready)
        )
    };
    if atomic_small && bytes.len() <= ATOMIC_SMALL_RESPONSE_BYTES {
        if poll_out() {
            before_final_write();
            let _ = write_slice_deadline(stream, bytes, stop, deadline);
        }
        return;
    }
    let Some((&last, prefix)) = bytes.split_last() else {
        before_final_write();
        return;
    };
    if (!prefix.is_empty() && !write_slice_deadline(stream, prefix, stop, deadline)) || !poll_out()
    {
        return;
    }
    before_final_write();
    let _ = write_slice_deadline(stream, &[last], stop, deadline);
}

fn chunked_head(status: u16, content_type: &str) -> String {
    let reason = status_reason(status);
    format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n"
    )
}

pub(crate) fn write_response<F>(
    stream: &mut UnixStream,
    response: IngressResponse,
    stop: &CancelToken,
    write_timeout: Duration,
    before_final_write: F,
) where
    F: FnMut(),
{
    let deadline = Instant::now() + write_timeout;
    match response {
        IngressResponse::Json { status, body } => {
            let reason = status_reason(status);
            let head = format!(
                "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let total = head.len().saturating_add(body.len());
            if body.is_empty() {
                write_with_late_slot_release(
                    stream,
                    head.as_bytes(),
                    stop,
                    deadline,
                    true,
                    before_final_write,
                );
            } else if total <= ATOMIC_SMALL_RESPONSE_BYTES {
                let mut combined = Vec::with_capacity(total);
                combined.extend_from_slice(head.as_bytes());
                combined.extend_from_slice(body.as_bytes());
                write_with_late_slot_release(
                    stream,
                    &combined,
                    stop,
                    deadline,
                    true,
                    before_final_write,
                );
            } else if write_slice_deadline(stream, head.as_bytes(), stop, deadline) {
                write_with_late_slot_release(
                    stream,
                    body.as_bytes(),
                    stop,
                    deadline,
                    false,
                    before_final_write,
                );
            }
        }
        IngressResponse::Empty { status } => {
            let reason = status_reason(status);
            let head = format!(
                "HTTP/1.1 {status} {reason}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
            write_with_late_slot_release(
                stream,
                head.as_bytes(),
                stop,
                deadline,
                true,
                before_final_write,
            );
        }
        IngressResponse::Stream {
            status,
            content_type,
            mut body,
        } => {
            if !write_slice_deadline(
                stream,
                chunked_head(status, &content_type).as_bytes(),
                stop,
                deadline,
            ) {
                return;
            }
            let mut chunk_buf = [0u8; 8192];
            loop {
                if stop.is_cancelled() {
                    return;
                }
                let Ok(res) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    body.read(&mut chunk_buf)
                })) else {
                    return;
                };
                match res {
                    Ok(0) => {
                        write_with_late_slot_release(
                            stream,
                            b"0\r\n\r\n",
                            stop,
                            Instant::now() + write_timeout,
                            false,
                            before_final_write,
                        );
                        return;
                    }
                    Ok(n) => {
                        let cd = Instant::now() + write_timeout;
                        let prefix = format!("{n:x}\r\n");
                        let slice = chunk_buf.get(..n).unwrap_or_default();
                        if !write_slice_deadline(stream, prefix.as_bytes(), stop, cd)
                            || !write_slice_deadline(stream, slice, stop, cd)
                            || !write_slice_deadline(stream, b"\r\n", stop, cd)
                        {
                            return;
                        }
                    }
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(_) => return,
                }
            }
        }
        IngressResponse::StreamWriter {
            status,
            content_type,
            body,
        } => {
            if !write_slice_deadline(
                stream,
                chunked_head(status, &content_type).as_bytes(),
                stop,
                deadline,
            ) {
                return;
            }
            let mut writer = IngressStreamWriter {
                stream,
                cancel: stop,
                write_timeout,
            };
            let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                body(&mut writer, stop)
            }));
            if matches!(res, Ok(Ok(()))) && !stop.is_cancelled() {
                write_with_late_slot_release(
                    stream,
                    b"0\r\n\r\n",
                    stop,
                    Instant::now() + write_timeout,
                    false,
                    before_final_write,
                );
            }
        }
    }
}
