//! `BrokerBackend` – thin IPC handle to the running broker daemon.

use std::path::PathBuf;

use crate::config::StandaloneBrokerConfig;
use crate::daemon_ctl::{send_request_unix, CtlRequest, CtlResponse};
use crate::i18n::ConsoleText;

pub struct BrokerBackend {
    pub(super) socket_path: PathBuf,
    pub(super) connected: bool,
    pub(super) running: bool,
}

impl BrokerBackend {
    pub fn is_connected(&self) -> bool {
        self.connected
    }

    pub fn is_running(&self) -> bool {
        self.connected && self.running
    }

    pub fn push_log(&self, _msg: String) {}

    pub fn sync_settings(
        &self,
        settings: &StandaloneBrokerConfig,
        text: &ConsoleText,
    ) -> Result<(), String> {
        if self.connected {
            match send_request_unix(
                &self.socket_path,
                &CtlRequest::SetSettings(Box::new(settings.clone())),
                text,
            )? {
                CtlResponse::Ok(_) => Ok(()),
                CtlResponse::Err(e) => Err(e),
                _ => Ok(()),
            }
        } else {
            Ok(())
        }
    }
}
