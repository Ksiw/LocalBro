//! Windows loopback transport and per-user token storage.

use std::fs::{self, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Write};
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

use super::transport::{read_request, serve_connections, IO_TIMEOUT};
use super::{CtlRequest, CtlResponse, DaemonSharedState};
use crate::config::generate_device_key;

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

pub fn send_request_unix(path: &Path, req: &CtlRequest) -> Result<CtlResponse, String> {
    let token = read_token(path).map_err(|e| {
        format!(
            "Failed to read the control token {}: {e}",
            path.display()
        )
    })?;
    send_request(CONTROL_ADDR, &token, req)
}

fn send_request(addr: SocketAddr, token: &str, req: &CtlRequest) -> Result<CtlResponse, String> {
    let mut stream = TcpStream::connect_timeout(&addr, IO_TIMEOUT)
        .map_err(|e| format!("Failed to connect to the daemon ({addr}): {e}"))?;
    stream
        .set_read_timeout(Some(IO_TIMEOUT))
        .map_err(|e| e.to_string())?;
    stream
        .set_write_timeout(Some(IO_TIMEOUT))
        .map_err(|e| e.to_string())?;
    let payload = serde_json::to_string(&(token, req)).map_err(|e| e.to_string())?;
    stream
        .write_all(format!("{payload}\n").as_bytes())
        .map_err(|e| format!("Failed to write to the control channel: {e}"))?;
    let mut line = String::new();
    BufReader::new(stream)
        .read_line(&mut line)
        .map_err(|e| format!("Failed to read the daemon response: {e}"))?;
    serde_json::from_str(line.trim()).map_err(|e| format!("Failed to parse the daemon response: {e}"))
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
    let response = match serde_json::from_slice::<(String, CtlRequest)>(&request) {
        Ok((supplied, request)) if supplied == token => match state.lock() {
            Ok(mut state) => state.handle_request(request),
            Err(_) => CtlResponse::Err("daemon lock poisoned".to_string()),
        },
        Ok(_) => CtlResponse::Err("invalid control token".to_string()),
        Err(_) => CtlResponse::Err("bad request".to_string()),
    };
    serde_json::to_writer(&mut stream, &response)?;
    stream.write_all(b"\n")
}

pub fn spawn_unix_control_server(
    token_path: PathBuf,
    shared: Arc<Mutex<DaemonSharedState>>,
) -> Result<JoinHandle<()>, String> {
    let listener = bind_control(CONTROL_ADDR)
        .map_err(|e| format!("Failed to open local port {CONTROL_ADDR}: {e}"))?;
    let token = generate_device_key();
    publish_token(&token_path, &token).map_err(|e| {
        format!(
            "Failed to save the control token {}: {e}",
            token_path.display()
        )
    })?;
    Ok(thread::spawn(move || {
        serve_connections(listener.incoming(), move |stream| {
            let _ = handle_connection(stream, &token, &shared);
        });
    }))
}
