use std::path::Path;
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::cancel::CancelToken;
use crate::error::{ClientErrorCode, DeliveryCertainty, WireClientError};
use crate::types::DOOR_MAX_FRAME_BYTES;

use super::{
    open_door_connection, DoorRequest, ExpectedContentType, HttpBodyReader, READ_CHUNK_BYTES,
};

/// Streaming NDJSON reader over a local Unix door HTTP/1.1 connection.
pub(crate) struct NdjsonDoorStream {
    reader: HttpBodyReader,
    line_buf: Vec<u8>,
    line_pos: usize,
    max_frame_bytes: usize,
}

impl NdjsonDoorStream {
    pub(crate) fn open(
        socket_path: &Path,
        path: &str,
        body: &[u8],
        open_timeout: Duration,
        cancel: Option<&CancelToken>,
    ) -> Result<Self, WireClientError> {
        let deadline = Some(Instant::now() + open_timeout);
        let req = DoorRequest {
            socket_path,
            method: "POST",
            path,
            body: Some(body),
            trace_id: None,
            timeout: open_timeout,
            max_response_bytes: DOOR_MAX_FRAME_BYTES,
        };
        let (headers, stream) =
            open_door_connection(&req, cancel, deadline, ExpectedContentType::Ndjson)?;
        Ok(Self {
            reader: HttpBodyReader::new(stream, headers.framing, headers.leftover),
            line_buf: Vec::with_capacity(4096),
            line_pos: 0,
            max_frame_bytes: DOOR_MAX_FRAME_BYTES,
        })
    }

    fn buffered(&self) -> &[u8] {
        self.line_buf.get(self.line_pos..).unwrap_or_default()
    }

    fn compact(&mut self) {
        if self.line_pos >= self.line_buf.len() {
            self.line_buf.clear();
            self.line_pos = 0;
        } else if self.line_pos > 16 * 1024 {
            self.line_buf.drain(..self.line_pos);
            self.line_pos = 0;
        }
    }

    /// Reads one `\n`-terminated JSON frame. Returns `Ok(None)` only on clean EOF with zero
    /// trailing partial bytes; a partial line without `\n` fails with `UnexpectedEof`.
    pub(crate) fn next_json_frame(
        &mut self,
        cancel: Option<&CancelToken>,
        deadline: Option<Instant>,
    ) -> Result<Option<Value>, WireClientError> {
        loop {
            let buf = self.buffered();
            if let Some(nl) = buf.iter().position(|&b| b == b'\n') {
                if nl > self.max_frame_bytes {
                    return Err(WireClientError::new(
                        ClientErrorCode::Limit,
                        "Wire frame exceeds byte limit",
                        DeliveryCertainty::Unknown,
                    ));
                }
                let raw_line = buf.get(..nl).unwrap_or_default();
                let trimmed = raw_line.strip_suffix(b"\r").unwrap_or(raw_line);
                if trimmed.is_empty() {
                    // Blank keep-alive / header-flush line emitted by the door on quiet NDJSON streams.
                    self.line_pos = self.line_pos.saturating_add(nl.saturating_add(1));
                    self.compact();
                    continue;
                }
                let text = std::str::from_utf8(trimmed).map_err(|_| {
                    WireClientError::new(
                        ClientErrorCode::InvalidResponse,
                        "Invalid UTF-8 in Wire NDJSON frame",
                        DeliveryCertainty::Unknown,
                    )
                })?;
                let parsed = serde_json::from_str::<Value>(text).map_err(|_| {
                    WireClientError::new(
                        ClientErrorCode::InvalidResponse,
                        "Invalid JSON in Wire NDJSON frame",
                        DeliveryCertainty::Unknown,
                    )
                })?;
                self.line_pos = self.line_pos.saturating_add(nl.saturating_add(1));
                self.compact();
                return Ok(Some(parsed));
            }
            if buf.len() > self.max_frame_bytes {
                return Err(WireClientError::new(
                    ClientErrorCode::Limit,
                    "Wire frame exceeds byte limit",
                    DeliveryCertainty::Unknown,
                ));
            }
            self.compact();
            let n =
                self.reader
                    .read_chunk(&mut self.line_buf, READ_CHUNK_BYTES, cancel, deadline)?;
            if n == 0 {
                if !self.buffered().is_empty() {
                    return Err(WireClientError::new(
                        ClientErrorCode::UnexpectedEof,
                        "Wire NDJSON frame truncated before newline",
                        DeliveryCertainty::Unknown,
                    ));
                }
                return Ok(None);
            }
        }
    }
}
