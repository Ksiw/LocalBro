use std::fmt::Display;
use std::io::{Error, ErrorKind};
use std::path::Path;

use bro_core::MqttError;

use super::{message, ConsoleText};

impl ConsoleText {
    pub(crate) fn english() -> &'static Self {
        static TEXT: std::sync::OnceLock<ConsoleText> = std::sync::OnceLock::new();
        TEXT.get_or_init(Self::default)
    }

    /// Keeps the original error and OS error number in the debug log.
    pub(crate) fn io_error(&self, error: &Error) -> &str {
        let kind = error.kind();
        log::debug!(target: "localbro::diagnostics", "I/O failure: {error} ({kind:?}, OS error {:?})", error.raw_os_error());
        match kind {
            ErrorKind::AddrInUse => &self.io_address_in_use,
            ErrorKind::AddrNotAvailable => &self.io_address_unavailable,
            ErrorKind::PermissionDenied => &self.io_permission_denied,
            ErrorKind::TimedOut | ErrorKind::WouldBlock => &self.io_timeout,
            ErrorKind::NotFound => &self.io_not_found,
            ErrorKind::ConnectionRefused => &self.io_connection_refused,
            ErrorKind::ConnectionReset
            | ErrorKind::ConnectionAborted
            | ErrorKind::BrokenPipe
            | ErrorKind::NotConnected => &self.io_connection_closed,
            ErrorKind::AlreadyExists => &self.io_already_exists,
            ErrorKind::InvalidInput | ErrorKind::InvalidData | ErrorKind::UnexpectedEof => {
                &self.io_invalid_data
            }
            _ => &self.io_failed,
        }
    }

    pub(crate) fn file_error(&self, operation: &str, path: &Path, error: &Error) -> String {
        format!(
            "{}: {}",
            message(operation, &path.to_string_lossy()),
            self.io_error(error)
        )
    }

    pub(crate) fn diagnostic(&self, translated: &str, error: impl Display) -> String {
        log::debug!(target: "localbro::diagnostics", "{error}");
        translated.to_string()
    }

    pub(crate) fn mqtt_error(&self, error: &MqttError) -> &str {
        log::debug!(target: "localbro::diagnostics", "MQTT failure: {error}");
        match error {
            MqttError::Io(_) => &self.io_failed,
            MqttError::Configuration(_) => &self.config_invalid,
            MqttError::AuthenticationFailed
            | MqttError::NotAuthorized
            | MqttError::BadUsernameOrPassword
            | MqttError::BadAuthenticationMethod => &self.mqtt_auth_failed,
            MqttError::Timeout | MqttError::KeepAliveTimeout | MqttError::MaxConnectTime => {
                &self.io_timeout
            }
            MqttError::ConnectionRefused(_) => &self.io_connection_refused,
            MqttError::ConnectionError(_) | MqttError::NotConnected => &self.mqtt_connection_failed,
            MqttError::ConnectionClosedByPeer | MqttError::ClientClosed => {
                &self.io_connection_closed
            }
            MqttError::ProtocolError(_)
            | MqttError::MalformedPacket(_)
            | MqttError::UnsupportedProtocolVersion => &self.mqtt_protocol_error,
            _ => &self.mqtt_other_error,
        }
    }
}
