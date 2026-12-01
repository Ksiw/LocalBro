//! Windows loopback transport and per-user token storage.

use std::fs::{self, OpenOptions};
use std::io::{self, BufReader, Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::os::windows::io::AsRawSocket;
use std::path::{Path, PathBuf};
use std::ptr::{null, null_mut};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};

use socket2::{Domain, Protocol, Socket, Type};
use windows_sys::Win32::Foundation::LocalFree;
use windows_sys::Win32::Networking::WinSock::{
    setsockopt, WSAGetLastError, SOCKET_ERROR, SOL_SOCKET, SO_EXCLUSIVEADDRUSE,
};
use windows_sys::Win32::Security::Cryptography::{
    CryptProtectData, CryptUnprotectData, CRYPTPROTECT_UI_FORBIDDEN, CRYPT_INTEGER_BLOB,
};

use super::transport::{exchange, read_request, serve_connections, IO_TIMEOUT};
use super::{CtlRequest, CtlResponse, DaemonSharedState};
use crate::config::generate_device_key;
use crate::i18n::{message, ConsoleText};

const CONTROL_ADDR: SocketAddr = SocketAddr::new(std::net::IpAddr::V4(Ipv4Addr::LOCALHOST), 19883);

fn transform_token(bytes: &mut [u8], protect: bool) -> io::Result<Vec<u8>> {
    let input = CRYPT_INTEGER_BLOB {
        cbData: u32::try_from(bytes.len()).map_err(io::Error::other)?,
        pbData: bytes.as_mut_ptr(),
    };
    let mut output = CRYPT_INTEGER_BLOB::default();
    // DPAPI uses the current user's credentials and allocates the output with LocalAlloc.
    let result = unsafe {
        if protect {
            CryptProtectData(
                &input,
                null(),
                null(),
                null(),
                null(),
                CRYPTPROTECT_UI_FORBIDDEN,
                &mut output,
            )
        } else {
            CryptUnprotectData(
                &input,
                null_mut(),
                null(),
                null(),
                null(),
                CRYPTPROTECT_UI_FORBIDDEN,
                &mut output,
            )
        }
    };
    if result == 0 {
        return Err(io::Error::last_os_error());
    }
    if output.pbData.is_null() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "empty DPAPI output",
        ));
    }
    let bytes = unsafe {
        let bytes = std::slice::from_raw_parts(output.pbData, output.cbData as usize).to_vec();
        LocalFree(output.pbData.cast());
        bytes
    };
    Ok(bytes)
}

fn publish_token(path: &Path, token: &str) -> io::Result<()> {
    let encrypted = transform_token(&mut token.as_bytes().to_vec(), true)?;
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)?;
    let temp = parent.join(format!(".localbro-{}.tmp", generate_device_key()));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temp)?;
    let written = file.write_all(&encrypted).and_then(|()| file.sync_all());
    drop(file);
    let result = written.and_then(|()| fs::rename(&temp, path));
    if result.is_err() {
        let _ = fs::remove_file(&temp);
    }
    result
}

fn read_token(path: &Path) -> io::Result<String> {
    let mut encrypted = Vec::new();
    fs::File::open(path)?
        .take(16 * 1024)
        .read_to_end(&mut encrypted)?;
    let bytes = transform_token(&mut encrypted, false)?;
    String::from_utf8(bytes).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

fn bind_control(addr: SocketAddr) -> io::Result<TcpListener> {
    let socket = Socket::new(Domain::IPV4, Type::STREAM, Some(Protocol::TCP))?;
    let enabled: i32 = 1;
    // Winsock requires exclusive address use to be set before binding.
    let result = unsafe {
        setsockopt(
            socket.as_raw_socket() as usize,
            SOL_SOCKET,
            SO_EXCLUSIVEADDRUSE,
            (&enabled as *const i32).cast(),
            size_of::<i32>() as i32,
        )
    };
    if result == SOCKET_ERROR {
        return Err(io::Error::from_raw_os_error(unsafe { WSAGetLastError() }));
    }
    socket.bind(&addr.into())?;
    socket.listen(16)?;
    Ok(socket.into())
}

pub fn send_request_unix(
    path: &Path,
    req: &CtlRequest,
    text: &ConsoleText,
) -> Result<CtlResponse, String> {
    let token =
        read_token(path).map_err(|error| text.file_error(&text.file_read_failed, path, &error))?;
    send_request(CONTROL_ADDR, &token, req, text)
}

fn send_request(
    addr: SocketAddr,
    token: &str,
    req: &CtlRequest,
    text: &ConsoleText,
) -> Result<CtlResponse, String> {
    let stream = TcpStream::connect_timeout(&addr, IO_TIMEOUT)
        .map_err(|error| message(&text.control_connect_failed, text.io_error(&error)))?;
    stream
        .set_read_timeout(Some(IO_TIMEOUT))
        .map_err(|error| message(&text.control_read_failed, text.io_error(&error)))?;
    stream
        .set_write_timeout(Some(IO_TIMEOUT))
        .map_err(|error| message(&text.control_write_failed, text.io_error(&error)))?;
    exchange(stream, &(token, req), text)
}

#[cfg(test)]
mod tests;

fn handle_connection(
    mut stream: TcpStream,
    token: &str,
    state: &Mutex<DaemonSharedState>,
) -> io::Result<()> {
    stream.set_write_timeout(Some(IO_TIMEOUT))?;
    let request = read_request(BufReader::new(&stream), |timeout| {
        stream.set_read_timeout(Some(timeout))
    })?;
    let request = serde_json::from_slice::<(String, CtlRequest)>(&request);
    let response = match state.lock() {
        Ok(mut state) => match request {
            Ok((supplied, request)) if supplied == token => state.handle_request(request),
            Ok(_) => CtlResponse::Err(state.lang.console_text.control_invalid_token.clone()),
            Err(error) => {
                let text = &state.lang.console_text;
                CtlResponse::Err(text.diagnostic(&text.control_invalid_request, error))
            }
        },
        Err(error) => {
            let guard = error.into_inner();
            CtlResponse::Err(guard.lang.console_text.daemon_state_failed.clone())
        }
    };
    serde_json::to_writer(&mut stream, &response)?;
    stream.write_all(b"\n")
}

pub fn spawn_unix_control_server(
    token_path: PathBuf,
    shared: Arc<Mutex<DaemonSharedState>>,
    text: &ConsoleText,
) -> Result<JoinHandle<()>, String> {
    let listener = bind_control(CONTROL_ADDR).map_err(|error| {
        let context = message(&text.control_open_failed, &CONTROL_ADDR.to_string());
        format!("{context}: {}", text.io_error(&error))
    })?;
    let token = generate_device_key();
    publish_token(&token_path, &token)
        .map_err(|error| text.file_error(&text.file_write_failed, &token_path, &error))?;
    Ok(thread::spawn(move || {
        serve_connections(listener.incoming(), move |stream| {
            let _ = handle_connection(stream, &token, &shared);
        });
    }))
}
