//! Nonblocking MQTT transport. TLS is available only in the opt-in feature.
use mio::net::TcpStream;
use std::io::{self, Read, Write};
#[cfg(feature = "security-preparation")]
use std::sync::Arc;

#[derive(Clone)]
pub(crate) enum TransportMode {
    WebSocket,
    #[cfg(feature = "security-preparation")]
    SecureWebSocket(Arc<rustls::ServerConfig>),
    Plain,
    #[cfg(feature = "security-preparation")]
    Tls(Arc<rustls::ServerConfig>),
}

impl TransportMode {
    pub(super) fn is_websocket(&self) -> bool {
        match self {
            Self::WebSocket => true,
            #[cfg(feature = "security-preparation")]
            Self::SecureWebSocket(_) => true,
            _ => false,
        }
    }
}

pub(crate) struct Transport {
    pub(crate) socket: TcpStream,
    #[cfg(feature = "security-preparation")]
    tls: Option<Box<rustls::ServerConnection>>,
}

impl Transport {
    #[cfg_attr(
        not(feature = "security-preparation"),
        expect(
            clippy::needless_pass_by_value,
            clippy::unnecessary_wraps,
            reason = "Keep the same transport interface when TLS is compiled out"
        )
    )]
    pub(crate) fn new(socket: TcpStream, mode: TransportMode) -> io::Result<Self> {
        #[cfg(feature = "security-preparation")]
        let tls = match mode {
            TransportMode::Plain | TransportMode::WebSocket => None,
            TransportMode::Tls(config) | TransportMode::SecureWebSocket(config) => Some(Box::new(
                rustls::ServerConnection::new(config).map_err(io::Error::other)?,
            )),
        };
        #[cfg(not(feature = "security-preparation"))]
        let _ = mode;
        Ok(Self {
            socket,
            #[cfg(feature = "security-preparation")]
            tls,
        })
    }

    #[cfg(target_os = "linux")]
    #[cfg_attr(
        not(feature = "security-preparation"),
        expect(
            clippy::unused_self,
            reason = "Keep the same transport interface when TLS is compiled out"
        )
    )]
    pub(super) fn reads_directly_from_tcp(&self) -> bool {
        #[cfg(feature = "security-preparation")]
        return self.tls.is_none();
        #[cfg(not(feature = "security-preparation"))]
        true
    }

    #[cfg_attr(
        not(feature = "security-preparation"),
        expect(
            clippy::unused_self,
            clippy::unnecessary_wraps,
            reason = "Keep the same transport interface when TLS is compiled out"
        )
    )]
    pub(crate) fn flush_encrypted(&mut self) -> io::Result<()> {
        #[cfg(feature = "security-preparation")]
        if let Some(tls) = &mut self.tls {
            drain_tls(tls, &mut self.socket)?;
        }
        Ok(())
    }

    #[cfg_attr(
        not(feature = "security-preparation"),
        expect(
            clippy::unused_self,
            reason = "Keep the same transport interface when TLS is compiled out"
        )
    )]
    pub(crate) fn pending_encrypted(&self) -> bool {
        #[cfg(feature = "security-preparation")]
        if let Some(tls) = &self.tls {
            return tls.wants_write();
        }
        false
    }
}

#[cfg(feature = "security-preparation")]
fn drain_tls(tls: &mut rustls::ServerConnection, writer: &mut impl Write) -> io::Result<()> {
    while tls.wants_write() {
        match tls.write_tls(writer) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

impl Read for Transport {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        #[cfg(feature = "security-preparation")]
        if let Some(tls) = &mut self.tls {
            loop {
                match tls.reader().read(buffer) {
                    Ok(n) if n > 0 => return Ok(n),
                    Ok(0) => return Ok(0),
                    Ok(_) => unreachable!(),
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                    Err(error) => return Err(error),
                }
                let count = match tls.read_tls(&mut self.socket) {
                    Ok(count) => count,
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                        drain_tls(tls, &mut self.socket)?;
                        return Err(error);
                    }
                    Err(error) => return Err(error),
                };
                if count == 0 {
                    return Ok(0);
                }
                tls.process_new_packets()
                    .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
                drain_tls(tls, &mut self.socket)?;
            }
        }
        self.socket.read(buffer)
    }
}

impl Write for Transport {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        #[cfg(feature = "security-preparation")]
        if let Some(tls) = &mut self.tls {
            drain_tls(tls, &mut self.socket)?;
            let written = tls.writer().write(buffer)?;
            drain_tls(tls, &mut self.socket)?;
            return Ok(written);
        }
        self.socket.write(buffer)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.flush_encrypted()
    }
}

#[cfg(all(test, feature = "security-preparation"))]
mod tests {
    use super::*;
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
    use std::io::Cursor;
    use std::process::Command;

    struct PartialThenBlocked {
        bytes: Vec<u8>,
        allow: usize,
    }
    impl Write for PartialThenBlocked {
        fn write(&mut self, data: &[u8]) -> io::Result<usize> {
            if self.allow == 0 {
                return Err(io::ErrorKind::WouldBlock.into());
            }
            let n = data.len().min(self.allow);
            self.bytes.extend_from_slice(&data[..n]);
            self.allow -= n;
            Ok(n)
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn encrypted_output_survives_partial_write_and_would_block() {
        let directory =
            std::env::temp_dir().join(format!("localbro-tls-unit-{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        let cert_path = directory.join("cert.pem");
        let key_path = directory.join("key.pem");
        let status = Command::new("openssl")
            .args([
                "req",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-days",
                "1",
                "-subj",
                "/CN=localhost",
                "-addext",
                "subjectAltName=DNS:localhost",
                "-addext",
                "basicConstraints=critical,CA:FALSE",
                "-keyout",
            ])
            .arg(&key_path)
            .arg("-out")
            .arg(&cert_path)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .unwrap();
        assert!(status.success());
        let cert_data = std::fs::read(&cert_path).unwrap();
        let key_data = std::fs::read(&key_path).unwrap();
        let cert = CertificateDer::pem_slice_iter(&cert_data)
            .next()
            .unwrap()
            .unwrap();
        let key = PrivateKeyDer::pem_slice_iter(&key_data)
            .next()
            .unwrap()
            .unwrap();
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let server_config = rustls::ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert.clone()], key)
            .unwrap();
        let mut roots = rustls::RootCertStore::empty();
        roots.add(cert).unwrap();
        let client_config = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let mut server = rustls::ServerConnection::new(Arc::new(server_config)).unwrap();
        let mut client = rustls::ClientConnection::new(
            Arc::new(client_config),
            ServerName::try_from("localhost").unwrap().to_owned(),
        )
        .unwrap();
        let mut client_hello = Vec::new();
        client.write_tls(&mut client_hello).unwrap();
        server.read_tls(&mut Cursor::new(client_hello)).unwrap();
        server.process_new_packets().unwrap();
        assert!(server.wants_write());
        let mut partial = PartialThenBlocked {
            bytes: Vec::new(),
            allow: 5,
        };
        drain_tls(&mut server, &mut partial).unwrap();
        assert_eq!(partial.bytes.len(), 5);
        assert!(
            server.wants_write(),
            "WouldBlock must retain unsent TLS records"
        );
        let mut remaining = Vec::new();
        drain_tls(&mut server, &mut remaining).unwrap();
        partial.bytes.extend_from_slice(&remaining);
        client.read_tls(&mut Cursor::new(partial.bytes)).unwrap();
        client.process_new_packets().unwrap();
        for _ in 0..8 {
            if client.wants_write() {
                let mut wire = Vec::new();
                client.write_tls(&mut wire).unwrap();
                server.read_tls(&mut Cursor::new(wire)).unwrap();
                server.process_new_packets().unwrap();
            }
            if server.wants_write() {
                let mut wire = Vec::new();
                drain_tls(&mut server, &mut wire).unwrap();
                client.read_tls(&mut Cursor::new(wire)).unwrap();
                client.process_new_packets().unwrap();
            }
            if !client.is_handshaking() && !server.is_handshaking() {
                break;
            }
        }
        assert!(!client.is_handshaking() && !server.is_handshaking());
        server
            .writer()
            .write_all(b"buffer survives backpressure")
            .unwrap();
        let mut partial = PartialThenBlocked {
            bytes: Vec::new(),
            allow: 7,
        };
        drain_tls(&mut server, &mut partial).unwrap();
        assert!(server.wants_write());
        let mut remaining = Vec::new();
        drain_tls(&mut server, &mut remaining).unwrap();
        partial.bytes.extend_from_slice(&remaining);
        client.read_tls(&mut Cursor::new(partial.bytes)).unwrap();
        client.process_new_packets().unwrap();
        let mut plaintext = vec![0; b"buffer survives backpressure".len()];
        client.reader().read_exact(&mut plaintext).unwrap();
        assert_eq!(plaintext, b"buffer survives backpressure");
        std::fs::remove_dir_all(directory).unwrap();
    }
}
