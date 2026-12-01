use std::io::{self, BufRead, BufReader, Read, Write};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;

use crate::i18n::{message, ConsoleText};

use super::CtlResponse;

pub(super) fn exchange(
    mut stream: impl Read + Write,
    request: &impl serde::Serialize,
    text: &ConsoleText,
) -> Result<CtlResponse, String> {
    let mut payload = serde_json::to_vec(request)
        .map_err(|error| text.diagnostic(&text.file_encode_failed, error))?;
    payload.push(b'\n');
    stream
        .write_all(&payload)
        .map_err(|error| message(&text.control_write_failed, text.io_error(&error)))?;

    let mut response = String::new();
    BufReader::new(stream)
        .read_line(&mut response)
        .map_err(|error| message(&text.control_read_failed, text.io_error(&error)))?;
    serde_json::from_str(response.trim())
        .map_err(|error| text.diagnostic(&text.control_invalid_response, error))
}

pub(super) const IO_TIMEOUT: Duration = Duration::from_secs(3);
const MAX_REQUEST_BYTES: usize = 8 * 1024 * 1024;
const MAX_CONNECTIONS: usize = 8;

pub(super) fn read_request(
    mut reader: impl BufRead,
    set_timeout: impl Fn(Duration) -> io::Result<()>,
) -> io::Result<Vec<u8>> {
    let deadline = Instant::now() + IO_TIMEOUT;
    let mut request = Vec::new();
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(io::ErrorKind::TimedOut.into());
        }
        set_timeout(remaining)?;
        let chunk = reader.fill_buf()?;
        if chunk.is_empty() {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        let newline = chunk.iter().position(|&byte| byte == b'\n');
        let count = newline.map_or(chunk.len(), |offset| offset + 1);
        if request.len() + count > MAX_REQUEST_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "control request too large",
            ));
        }
        request.extend_from_slice(&chunk[..count]);
        if newline.is_some() {
            return Ok(request);
        }
        reader.consume(count);
    }
}

pub(super) fn serve_connections<S: Send + 'static>(
    incoming: impl Iterator<Item = io::Result<S>>,
    handle: impl Fn(S) + Send + Sync + 'static,
) {
    let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    let handle = Arc::new(handle);
    for stream in incoming {
        let Ok(stream) = stream else { continue };
        let Ok(slot) = Arc::clone(&slots).try_acquire_owned() else {
            continue;
        };
        let handle = Arc::clone(&handle);
        let _ = std::thread::Builder::new()
            .name("localbro-control-client".into())
            .spawn(move || {
                let _slot = slot;
                handle(stream);
            });
    }
}
