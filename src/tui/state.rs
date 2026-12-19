//! `TuiState` – the full runtime state of the TUI.

use std::collections::VecDeque;
use std::path::PathBuf;

use ratatui::layout::Rect;
use ratatui::widgets::ListState;

use crate::cat_pet::CatPet;
use crate::config::{save_standalone_config, StandaloneBrokerConfig};
use crate::daemon_ctl::{send_request_unix, spawn_daemon_and_wait, CtlRequest, CtlResponse};
use crate::file_picker::FilePickerState;
use crate::i18n::LangPack;
use crate::metrics::TelemetrySnapshot;

use super::backend::BrokerBackend;
use super::{ClickTarget, EditTarget, MouseAction, Tab};

pub struct TuiState {
    pub settings: StandaloneBrokerConfig,
    pub lang: LangPack,
    pub config_path: PathBuf,
    pub runtime_dir: PathBuf,
    pub socket_path: PathBuf,
    pub tab: Tab,
    pub server_row: usize,
    pub server_list_state: ListState,
    pub user_idx: usize,
    pub sysinfo_scroll: usize,
    pub console_scroll: usize,
    pub help_scroll: usize,
    pub editing: Option<(EditTarget, String)>,
    pub file_picker: Option<FilePickerState>,
    pub show_donate_modal: bool,
    pub show_quit_confirm: bool,
    pub show_kill_daemon_confirm: bool,
    pub should_quit: bool,
    pub cat: CatPet,
    pub console_input: String,
    pub console_history: Vec<String>,
    pub console_history_idx: Option<usize>,
    pub console_lines: VecDeque<String>,
    pub synced_controller_logs: usize,
    pub remote_settings_rev: u64,
    pub click_targets: Vec<ClickTarget>,
    pub status_line: String,
    stop_pending: bool,
    pub dirty: bool,
    pub metrics: TelemetrySnapshot,
}

impl TuiState {
    pub fn new(
        settings: StandaloneBrokerConfig,
        config_path: PathBuf,
        runtime_dir: PathBuf,
        socket_path: PathBuf,
        lang: LangPack,
    ) -> Self {
        let mut server_list_state = ListState::default();
        server_list_state.select(Some(1));
        let ready = lang.console_ready.clone();
        let status_ready = lang.status_ready.clone();
        Self {
            settings,
            lang,
            config_path,
            runtime_dir,
            socket_path,
            tab: Tab::SysInfo,
            server_row: 1,
            server_list_state,
            user_idx: 0,
            sysinfo_scroll: 0,
            console_scroll: 0,
            help_scroll: 0,
            editing: None,
            file_picker: None,
            show_donate_modal: false,
            show_quit_confirm: false,
            show_kill_daemon_confirm: false,
            should_quit: false,
            cat: CatPet::new(),
            console_input: String::new(),
            console_history: Vec::new(),
            console_history_idx: None,
            console_lines: VecDeque::from([ready]),
            synced_controller_logs: 0,
            remote_settings_rev: 0,
            click_targets: Vec::new(),
            status_line: status_ready,
            stop_pending: false,
            dirty: false,
            metrics: TelemetrySnapshot::default(),
        }
    }

    pub(crate) fn add_click_target(&mut self, rect: Rect, action: MouseAction) {
        self.click_targets.push(ClickTarget { rect, action });
    }

    pub(crate) fn push_console(&mut self, line: impl Into<String>) {
        let ts = now_hms();
        self.console_lines
            .push_back(format!("[{ts}] {}", line.into()));
        while self.console_lines.len() > 1000 {
            self.console_lines.pop_front();
        }
    }

    pub(super) fn report_action(&mut self, message: String) {
        self.push_console(&message);
        self.status_line = message;
    }

    pub(super) fn report_setting_edit(&mut self, setting: String) {
        self.dirty = true;
        self.report_action(format!(
            "{}: {setting}",
            self.lang.console_text.settings_pending
        ));
    }

    pub(super) fn sync_edit(&mut self, backend: &BrokerBackend, message: String) {
        self.dirty = true;
        if !backend.is_connected() {
            self.report_setting_edit(message);
            return;
        }
        match backend.sync_settings(&self.settings, &self.lang.console_text) {
            Ok(()) => self.report_action(message),
            Err(error) => self.report_setting_edit(error),
        }
    }

    pub(crate) fn set_language(&mut self, backend: &BrokerBackend, code: String, lang: LangPack) {
        self.lang = lang;
        self.settings.language = code;
        self.sync_edit(
            backend,
            format!(
                "{}: {}",
                self.lang.status_lang_loaded, self.settings.language
            ),
        );
    }

    pub(crate) fn poll_backend(&mut self, backend: &mut BrokerBackend) {
        if !backend.connected {
            return;
        }
        match send_request_unix(
            &backend.socket_path,
            &CtlRequest::GetState {
                since_log_seq: self.synced_controller_logs,
                known_settings_rev: self.remote_settings_rev,
            },
            &self.lang.console_text,
        ) {
            Ok(CtlResponse::State {
                running: r,
                settings,
                settings_rev,
                telemetry,
                new_logs,
                total_logs,
                last_error,
            }) => {
                let stopped = !r && (backend.running || self.stop_pending);
                if !r {
                    self.stop_pending = false;
                } else if !backend.running && !self.stop_pending {
                    self.status_line = self.lang.status_started.clone();
                }
                backend.running = r;
                if let Some(new_settings) = settings {
                    if !self.dirty && self.editing.is_none() {
                        if new_settings.language != self.settings.language {
                            if let Ok(pack) = LangPack::load(&new_settings.language) {
                                self.lang = pack;
                            }
                        }
                        self.settings = *new_settings;
                        self.remote_settings_rev = settings_rev;
                    }
                }
                self.metrics = *telemetry;
                for line in new_logs {
                    self.push_console(format!("[{}] {line}", self.lang.console_text.daemon_label));
                }
                self.synced_controller_logs = total_logs;
                if let Some(err) = last_error {
                    self.status_line = err;
                } else if stopped {
                    self.report_action(self.lang.status_stop.clone());
                }
            }
            Ok(CtlResponse::Err(e)) => self.status_line = e,
            Err(e) => {
                backend.connected = false;
                backend.running = false;
                self.status_line = e;
            }
            _ => {}
        }
    }

    pub(crate) fn start_broker(&mut self, backend: &mut BrokerBackend) {
        if !backend.connected {
            self.settings.auto_start = true;
            if let Err(e) =
                save_standalone_config(&self.config_path, &self.settings, &self.lang.console_text)
            {
                self.report_action(e);
                return;
            }
            match spawn_daemon_and_wait(
                &self.config_path,
                &self.socket_path,
                &self.lang.console_text,
            ) {
                Ok(live_sock) => {
                    backend.socket_path = live_sock;
                    backend.connected = true;
                    self.synced_controller_logs = 0;
                    self.remote_settings_rev = 0;
                    self.dirty = false;
                    self.report_action(self.lang.status_daemon_started.clone());
                    self.poll_backend(backend);
                }
                Err(e) => {
                    self.report_action(e);
                }
            }
            return;
        }
        if self.dirty {
            match send_request_unix(
                &backend.socket_path,
                &CtlRequest::SetSettings(Box::new(self.settings.clone())),
                &self.lang.console_text,
            ) {
                Ok(CtlResponse::Err(e)) | Err(e) => {
                    self.report_action(e);
                    return;
                }
                _ => {}
            }
        }
        match send_request_unix(
            &backend.socket_path,
            &CtlRequest::Start,
            &self.lang.console_text,
        ) {
            Ok(CtlResponse::Ok(_)) => {
                self.settings.auto_start = true;
                self.stop_pending = false;
                self.report_action(self.lang.status_started.clone());
            }
            Ok(CtlResponse::Err(e)) | Err(e) => self.report_action(e),
            _ => {}
        }
    }

    pub(crate) fn stop_broker(&mut self, backend: &mut BrokerBackend) {
        if !backend.connected {
            self.report_action(self.lang.status_stop.clone());
            return;
        }
        match send_request_unix(
            &backend.socket_path,
            &CtlRequest::Stop,
            &self.lang.console_text,
        ) {
            Ok(CtlResponse::Ok(_)) => {
                self.settings.auto_start = false;
                self.stop_pending = true;
                self.report_action(self.lang.console_text.stopping.clone());
            }
            Ok(CtlResponse::Err(e)) | Err(e) => self.report_action(e),
            _ => {}
        }
    }

    pub(crate) fn restart_broker(&mut self, backend: &mut BrokerBackend) {
        if !backend.connected {
            self.start_broker(backend);
            return;
        }
        if self.dirty {
            match send_request_unix(
                &backend.socket_path,
                &CtlRequest::SetSettings(Box::new(self.settings.clone())),
                &self.lang.console_text,
            ) {
                Ok(CtlResponse::Err(e)) | Err(e) => {
                    self.report_action(e);
                    return;
                }
                _ => {}
            }
        }
        match send_request_unix(
            &backend.socket_path,
            &CtlRequest::Restart,
            &self.lang.console_text,
        ) {
            Ok(CtlResponse::Ok(_)) => {
                self.stop_pending = false;
                self.report_action(self.lang.console_text.restarted.clone());
            }
            Ok(CtlResponse::Err(e)) | Err(e) => self.report_action(e),
            _ => {}
        }
    }

    pub(crate) fn shutdown_daemon(&mut self, backend: &mut BrokerBackend) -> bool {
        if !backend.connected {
            return true;
        }
        match send_request_unix(
            &backend.socket_path,
            &CtlRequest::Shutdown,
            &self.lang.console_text,
        ) {
            Ok(CtlResponse::Ok(_)) => {
                backend.connected = false;
                backend.running = false;
                self.synced_controller_logs = 0;
                let msg = self.lang.status_daemon_stopped.clone();
                self.report_action(msg);
                false
            }
            Ok(CtlResponse::Err(e)) | Err(e) => {
                self.report_action(e);
                false
            }
            _ => false,
        }
    }

    pub(crate) fn save_config(&mut self, backend: &BrokerBackend) {
        if !backend.connected {
            match save_standalone_config(&self.config_path, &self.settings, &self.lang.console_text)
            {
                Ok(()) => {
                    self.dirty = false;
                    let msg = format!("{}: {}", self.lang.status_saved, self.config_path.display());
                    self.report_action(msg);
                }
                Err(e) => {
                    self.report_action(e);
                }
            }
            return;
        }
        if let Err(e) = backend.sync_settings(&self.settings, &self.lang.console_text) {
            self.report_action(e);
            return;
        }
        match send_request_unix(
            &backend.socket_path,
            &CtlRequest::Save,
            &self.lang.console_text,
        ) {
            Ok(CtlResponse::Ok(msg)) => {
                self.dirty = false;
                self.report_action(msg);
            }
            Ok(CtlResponse::Err(e)) | Err(e) => self.report_action(e),
            _ => {}
        }
    }
}

fn now_hms() -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    #[cfg(unix)]
    {
        let t = secs as libc::time_t;
        let mut tm = std::mem::MaybeUninit::<libc::tm>::uninit();
        let ptr = unsafe { libc::localtime_r(&t, tm.as_mut_ptr()) };
        if !ptr.is_null() {
            let tm = unsafe { tm.assume_init() };
            return format!("{:02}:{:02}:{:02}", tm.tm_hour, tm.tm_min, tm.tm_sec);
        }
    }
    let day_secs = secs % 86_400;
    format!(
        "{:02}:{:02}:{:02}",
        day_secs / 3600,
        (day_secs % 3600) / 60,
        day_secs % 60
    )
}
