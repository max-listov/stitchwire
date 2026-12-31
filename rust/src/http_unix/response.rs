use std::os::unix::net::UnixStream;
use std::time::Instant;

use serde_json::Value;

use crate::cancel::CancelToken;
use crate::error::{ClientErrorCode, DeliveryCertainty, WireClientError};

use super::{
    open_door_connection, read_some_cancellable, BodyFraming, DoorRequest, ExpectedContentType,
    READ_CHUNK_BYTES,
};

const MAX_RESPONSE_HEADER_BYTES: usize = 64 * 1024;

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

pub(crate) struct ParsedHeaders {
    pub(crate) status: u16,
    pub(crate) content_type: Option<String>,
    pub(crate) framing: BodyFraming,
    pub(crate) declared_length: Option<usize>,
    pub(crate) leftover: Vec<u8>,
}

pub(crate) fn read_response_headers(
    stream: &mut UnixStream,
    cancel: Option<&CancelToken>,
    deadline: Option<Instant>,
) -> Result<ParsedHeaders, WireClientError> {
    let mut raw = Vec::with_capacity(1024);
    let mut tmp = [0u8; READ_CHUNK_BYTES];
    let header_end = loop {
        if let Some(pos) = find_header_end(&raw) {
            break pos;
        }
        if raw.len() >= MAX_RESPONSE_HEADER_BYTES {
            return Err(WireClientError::new(
                ClientErrorCode::InvalidResponse,
                "Wire response headers exceed byte limit",
                DeliveryCertainty::Unknown,
            ));
        }
        let n = read_some_cancellable(stream, &mut tmp, cancel, deadline)?;
        if n == 0 {
            return Err(WireClientError::new(
                ClientErrorCode::UnexpectedEof,
                "Local Wire socket closed before HTTP headers arrived",
                DeliveryCertainty::Unknown,
            ));
        }
        if let Some(slice) = tmp.get(..n) {
            raw.extend_from_slice(slice);
        }
    };

    let Some(header_bytes) = raw.get(..header_end) else {
        return Err(WireClientError::new(
            ClientErrorCode::InvalidResponse,
            "Invalid HTTP header slice",
            DeliveryCertainty::Unknown,
        ));
    };
    let header_str = std::str::from_utf8(header_bytes).map_err(|_| {
        WireClientError::new(
            ClientErrorCode::InvalidResponse,
            "Wire HTTP headers are not valid UTF-8",
            DeliveryCertainty::Unknown,
        )
    })?;

    let mut lines = header_str.split("\r\n");
    let Some(status_line) = lines.next() else {
        return Err(WireClientError::new(
            ClientErrorCode::InvalidResponse,
            "Empty HTTP status line",
            DeliveryCertainty::Unknown,
        ));
    };
    let mut parts = status_line.split_whitespace();
    let version = parts.next().unwrap_or_default();
    if !version.starts_with("HTTP/1.") {
        return Err(WireClientError::new(
            ClientErrorCode::InvalidResponse,
            "Unsupported HTTP response version",
            DeliveryCertainty::Unknown,
        ));
    }
    let status: u16 = parts
        .next()
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| {
            WireClientError::new(
                ClientErrorCode::InvalidResponse,
                "Invalid HTTP status code",
                DeliveryCertainty::Unknown,
            )
        })?;

    let mut content_type: Option<String> = None;
    let mut declared_length: Option<usize> = None;
    let mut chunked = false;

    for line in lines {
        let Some((name, val)) = line.split_once(':') else {
            continue;
        };
        let key = name.trim().to_ascii_lowercase();
        let value = val.trim();
        match key.as_str() {
            "content-type" => {
                content_type = Some(
                    value
                        .split(';')
                        .next()
                        .unwrap_or_default()
                        .trim()
                        .to_ascii_lowercase(),
                );
            }
            "content-length" => {
                let parsed = value.parse::<usize>().map_err(|_| {
                    WireClientError::new(
                        ClientErrorCode::InvalidResponse,
                        "Invalid Content-Length header",
                        DeliveryCertainty::Unknown,
                    )
                })?;
                declared_length = Some(parsed);
            }
            "transfer-encoding" if value.to_ascii_lowercase().contains("chunked") => {
                chunked = true;
            }
            _ => {}
        }
    }

    let framing = if chunked {
        BodyFraming::Chunked
    } else if let Some(len) = declared_length {
        BodyFraming::ContentLength(len)
    } else {
        BodyFraming::UntilEof
    };

    let leftover = raw
        .get(header_end.saturating_add(4)..)
        .map(ToOwned::to_owned)
        .unwrap_or_default();

    Ok(ParsedHeaders {
        status,
        content_type,
        framing,
        declared_length,
        leftover,
    })
}

pub(crate) fn validate_response_head(
    headers: &ParsedHeaders,
    expected: ExpectedContentType,
) -> Result<(), WireClientError> {
    if headers.status < 200 || headers.status >= 300 {
        let code = if headers.status == 404 {
            ClientErrorCode::Unsupported
        } else {
            ClientErrorCode::Http
        };
        return Err(WireClientError::new(
            code,
            format!(
                "Local Wire HTTP request failed with status {}",
                headers.status
            ),
            DeliveryCertainty::Unknown,
        )
        .with_status(headers.status));
    }
    let want = match expected {
        ExpectedContentType::Json => "application/json",
        ExpectedContentType::Ndjson => "application/x-ndjson",
    };
    if headers.content_type.as_deref() != Some(want) {
        return Err(WireClientError::new(
            ClientErrorCode::InvalidResponse,
            "Unexpected Wire response content type",
            DeliveryCertainty::Unknown,
        ));
    }
    Ok(())
}

/// Incremental HTTP/1.1 body reader supporting `Content-Length`, `Transfer-Encoding: chunked`,
/// and close-delimited responses without unchecked indexing.
pub(crate) struct HttpBodyReader {
    stream: UnixStream,
    framing: BodyFraming,
    raw_buf: Vec<u8>,
    raw_pos: usize,
    remaining: usize,
    chunk_state: ChunkState,
    done: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChunkState {
    SizeLine,
    Data(usize),
    DataCrLf,
    Trailers,
    Done,
}

impl HttpBodyReader {
    pub(crate) fn new(stream: UnixStream, framing: BodyFraming, leftover: Vec<u8>) -> Self {
        let remaining = match framing {
            BodyFraming::ContentLength(n) => n,
            _ => 0,
        };
        Self {
            stream,
            framing,
            raw_buf: leftover,
            raw_pos: 0,
            remaining,
            chunk_state: ChunkState::SizeLine,
            done: false,
        }
    }

    fn compact_if_needed(&mut self) {
        if self.raw_pos > 0 && self.raw_pos >= self.raw_buf.len() {
            self.raw_buf.clear();
            self.raw_pos = 0;
        } else if self.raw_pos > 16 * 1024 {
            self.raw_buf.drain(..self.raw_pos);
            self.raw_pos = 0;
        }
    }

    fn available(&self) -> &[u8] {
        self.raw_buf.get(self.raw_pos..).unwrap_or_default()
    }

    fn fill_more(
        &mut self,
        cancel: Option<&CancelToken>,
        deadline: Option<Instant>,
    ) -> Result<usize, WireClientError> {
        self.compact_if_needed();
        let mut tmp = [0u8; READ_CHUNK_BYTES];
        let n = read_some_cancellable(&mut self.stream, &mut tmp, cancel, deadline)?;
        if let Some(slice) = tmp.get(..n) {
            self.raw_buf.extend_from_slice(slice);
        }
        Ok(n)
    }

    fn read_crlf_line(
        &mut self,
        max_len: usize,
        cancel: Option<&CancelToken>,
        deadline: Option<Instant>,
    ) -> Result<Vec<u8>, WireClientError> {
        loop {
            let avail = self.available();
            if let Some(pos) = avail.windows(2).position(|w| w == b"\r\n") {
                let line = avail.get(..pos).unwrap_or_default().to_vec();
                self.raw_pos = self.raw_pos.saturating_add(pos.saturating_add(2));
                return Ok(line);
            }
            if avail.len() > max_len {
                return Err(WireClientError::new(
                    ClientErrorCode::InvalidResponse,
                    "Malformed chunked HTTP framing line",
                    DeliveryCertainty::Unknown,
                ));
            }
            let n = self.fill_more(cancel, deadline)?;
            if n == 0 {
                return Err(WireClientError::new(
                    ClientErrorCode::UnexpectedEof,
                    "Wire stream ended inside chunked HTTP framing",
                    DeliveryCertainty::Unknown,
                ));
            }
        }
    }

    /// Reads next decoded body bytes into `out`, returning `0` on clean body completion.
    pub(crate) fn read_chunk(
        &mut self,
        out: &mut Vec<u8>,
        max_append: usize,
        cancel: Option<&CancelToken>,
        deadline: Option<Instant>,
    ) -> Result<usize, WireClientError> {
        if self.done || max_append == 0 {
            return Ok(0);
        }
        match self.framing {
            BodyFraming::ContentLength(_) => {
                if self.remaining == 0 {
                    self.done = true;
                    return Ok(0);
                }
                if self.available().is_empty() {
                    let n = self.fill_more(cancel, deadline)?;
                    if n == 0 {
                        return Err(WireClientError::new(
                            ClientErrorCode::UnexpectedEof,
                            "Wire response ended before Content-Length",
                            DeliveryCertainty::Unknown,
                        ));
                    }
                }
                let take = self.available().len().min(self.remaining).min(max_append);
                if let Some(slice) = self.available().get(..take) {
                    out.extend_from_slice(slice);
                }
                self.raw_pos = self.raw_pos.saturating_add(take);
                self.remaining = self.remaining.saturating_sub(take);
                if self.remaining == 0 {
                    self.done = true;
                }
                Ok(take)
            }
            BodyFraming::UntilEof => {
                if self.available().is_empty() {
                    let n = self.fill_more(cancel, deadline)?;
                    if n == 0 {
                        self.done = true;
                        return Ok(0);
                    }
                }
                let take = self.available().len().min(max_append);
                if let Some(slice) = self.available().get(..take) {
                    out.extend_from_slice(slice);
                }
                self.raw_pos = self.raw_pos.saturating_add(take);
                Ok(take)
            }
            BodyFraming::Chunked => loop {
                match self.chunk_state {
                    ChunkState::Done => {
                        self.done = true;
                        return Ok(0);
                    }
                    ChunkState::SizeLine => {
                        let line = self.read_crlf_line(128, cancel, deadline)?;
                        let text = std::str::from_utf8(&line).map_err(|_| {
                            WireClientError::new(
                                ClientErrorCode::InvalidResponse,
                                "Invalid UTF-8 in chunk size",
                                DeliveryCertainty::Unknown,
                            )
                        })?;
                        let size_hex = text.split(';').next().unwrap_or_default().trim();
                        let size = usize::from_str_radix(size_hex, 16).map_err(|_| {
                            WireClientError::new(
                                ClientErrorCode::InvalidResponse,
                                "Invalid hexadecimal chunk size",
                                DeliveryCertainty::Unknown,
                            )
                        })?;
                        if size == 0 {
                            self.chunk_state = ChunkState::Trailers;
                        } else {
                            self.chunk_state = ChunkState::Data(size);
                        }
                    }
                    ChunkState::Data(rem) => {
                        if self.available().is_empty() {
                            let n = self.fill_more(cancel, deadline)?;
                            if n == 0 {
                                return Err(WireClientError::new(
                                    ClientErrorCode::UnexpectedEof,
                                    "Wire stream ended mid-chunk",
                                    DeliveryCertainty::Unknown,
                                ));
                            }
                        }
                        let take = self.available().len().min(rem).min(max_append);
                        if let Some(slice) = self.available().get(..take) {
                            out.extend_from_slice(slice);
                        }
                        self.raw_pos = self.raw_pos.saturating_add(take);
                        let left = rem.saturating_sub(take);
                        self.chunk_state = if left == 0 {
                            ChunkState::DataCrLf
                        } else {
                            ChunkState::Data(left)
                        };
                        return Ok(take);
                    }
                    ChunkState::DataCrLf => {
                        let crlf = self.read_crlf_line(2, cancel, deadline)?;
                        if !crlf.is_empty() {
                            return Err(WireClientError::new(
                                ClientErrorCode::InvalidResponse,
                                "Expected CRLF after chunk payload",
                                DeliveryCertainty::Unknown,
                            ));
                        }
                        self.chunk_state = ChunkState::SizeLine;
                    }
                    ChunkState::Trailers => {
                        let trailer = self.read_crlf_line(4096, cancel, deadline)?;
                        if trailer.is_empty() {
                            self.chunk_state = ChunkState::Done;
                            self.done = true;
                            return Ok(0);
                        }
                    }
                }
            },
        }
    }
}

/// Sends a unary HTTP/1.1 JSON request over `socket_path` and decodes the bounded JSON answer.
pub(crate) fn unary_json_request(
    req: &DoorRequest<'_>,
    cancel: Option<&CancelToken>,
) -> Result<Value, WireClientError> {
    let deadline = Some(Instant::now() + req.timeout);
    let (headers, stream) = open_door_connection(req, cancel, deadline, ExpectedContentType::Json)?;

    if let Some(declared) = headers.declared_length {
        if declared > req.max_response_bytes {
            return Err(WireClientError::new(
                ClientErrorCode::Limit,
                "Wire response exceeds byte limit",
                DeliveryCertainty::Unknown,
            ));
        }
    }

    let mut reader = HttpBodyReader::new(stream, headers.framing, headers.leftover);
    let mut body_bytes = Vec::with_capacity(headers.declared_length.unwrap_or(512).min(65_536));
    let cap = req.max_response_bytes.saturating_add(1);
    loop {
        let room = cap.saturating_sub(body_bytes.len());
        if room == 0 {
            return Err(WireClientError::new(
                ClientErrorCode::Limit,
                "Wire response exceeds byte limit",
                DeliveryCertainty::Unknown,
            ));
        }
        let n = reader.read_chunk(
            &mut body_bytes,
            room.min(READ_CHUNK_BYTES),
            cancel,
            deadline,
        )?;
        if n == 0 {
            break;
        }
        if body_bytes.len() > req.max_response_bytes {
            return Err(WireClientError::new(
                ClientErrorCode::Limit,
                "Wire response exceeds byte limit",
                DeliveryCertainty::Unknown,
            ));
        }
    }

    let text = String::from_utf8(body_bytes).map_err(|_| {
        WireClientError::new(
            ClientErrorCode::InvalidResponse,
            "Wire response is not valid UTF-8 JSON",
            DeliveryCertainty::Unknown,
        )
    })?;
    serde_json::from_str::<Value>(&text).map_err(|_| {
        WireClientError::new(
            ClientErrorCode::InvalidResponse,
            "Wire response is not valid UTF-8 JSON",
            DeliveryCertainty::Unknown,
        )
    })
}
