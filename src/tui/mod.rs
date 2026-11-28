//! Terminal user interface (TUI) state, event loop, and backend integration.

use std::collections::VecDeque;
use std::io;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use crossterm::event::{
    self, DisableBracketedPaste, DisableMouseCapture, EnableBracketedPaste, EnableMouseCapture,
    Event, KeyEventKind,
};
use crossterm::execute;
use crossterm::terminal::{
    disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen,
};
use ratatui::backend::CrosstermBackend;
use ratatui::layout::Rect;
use ratatui::widgets::ListState;
use ratatui::Terminal;

use crate::cat_pet::CatPet;
use crate::config::{build_mqtt5_config, save_standalone_config, StandaloneBrokerConfig};
use crate::daemon_ctl::{send_request_unix, CtlRequest, CtlResponse};
use crate::file_picker::FilePickerState;
use crate::i18n::LangPack;
use crate::metrics::{MetricsCollector, TelemetrySnapshot};
use crate::runner::BrokerController;
mod input;
mod render;
mod tabs;

pub(crate) use input::copy_to_terminal_clipboard;
pub(crate) use render::draw_tui_button;
pub(crate) use tabs::apply_path_choice;
use input::{handle_key, handle_mouse, handle_paste};
use render::draw_ui;

#[derive(Clone, Copy)]
pub(super) struct Theme {
    pub bg: Color,
    pub bg_selected: Color,
    pub bg_editing: Color,
    pub border: Color,
    pub border_active: Color,
    pub text_main: Color,
    pub text_dim: Color,
    pub text_light: Color,
    pub highlight: Color,
    pub red: Color,
}

use ratatui::style::Color;

pub(super) const THEME: Theme = Theme {
    bg: Color::Rgb(12, 18, 20),
    bg_selected: Color::Rgb(14, 52, 15),
    bg_editing: Color::Rgb(18, 60, 22),
    border: Color::Rgb(62, 92, 62),
    border_active: Color::Rgb(168, 224, 138),
    text_main: Color::Rgb(78, 154, 6),
    text_dim: Color::Rgb(55, 95, 45),
    text_light: Color::Rgb(132, 188, 118),
    highlight: Color::Rgb(168, 224, 138),
    red: Color::Rgb(210, 95, 95),
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Tab {
    SysInfo,
    Console,
    Users,
    Server,
    About,
    Help,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum EditTarget {
    MqttPort,
    WsPort,
    WssPort,
    StorageDir,
    TlsPort,
    TlsCert,
    TlsKey,
    TlsCa,
    BridgeHost,
    BridgePort,
    BridgeCa,
    BridgeClientId,
    BridgeUsername,
    BridgePassword,
    BridgeForwardTopic,
    BridgeSubTopic,
    NewUser,
    RenameUser(usize),
    UserPassword(usize),
    ImportUsers,
    LanguageFile,
}

#[derive(Clone, Copy)]
pub(super) enum MouseAction {
    SelectTab(Tab),
    ServerRow(usize),
    SelectUser(usize),
    PickerEntry(usize),
    PickerConfirmDir,
    PickerCancel,
    OpenDonateModal,
    DonateCopy,
    DonateClose,
    QuitApp,
    StartDaemon,
    OpenKillDaemonConfirm,
    QuitConfirmYes,
    QuitConfirmKillDaemon,
    QuitConfirmNo,
    KillDaemonConfirmYes,
    KillDaemonConfirmNo,
}

pub(super) struct ClickTarget {
    pub rect: Rect,
    pub action: MouseAction,
}

pub(super) enum BrokerBackend {
    Local {
        controller: BrokerController,
        collector: MetricsCollector,
    },
    Remote {
        socket_path: PathBuf,
        running: bool,
    },
}

impl BrokerBackend {
    pub fn is_remote(&self) -> bool {
        matches!(self, Self::Remote { .. })
    }

    pub fn is_running(&mut self) -> bool {
        match self {
            Self::Local { controller, .. } => controller.is_running(),
            Self::Remote { running, .. } => *running,
        }
    }

    pub fn push_log(&self, msg: String) {
        if let Self::Local { controller, .. } = self {
            controller.push_log(msg);
        }
    }

    pub fn sync_settings(&self, settings: &StandaloneBrokerConfig) -> Result<(), String> {
        if let Self::Remote { socket_path, .. } = self {
            match send_request_unix(socket_path, &CtlRequest::SetSettings(settings.clone()))? {
                CtlResponse::Ok(_) => Ok(()),
                CtlResponse::Err(e) => Err(e),
                _ => Ok(()),
            }
        } else {
            Ok(())
        }
    }
}

pub(super) struct TuiState {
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
    pub dirty: bool,
    pub metrics: TelemetrySnapshot,
}

impl TuiState {
    fn new(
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
            dirty: false,
            metrics: TelemetrySnapshot::default(),
        }
    }

    pub(super) fn add_click_target(&mut self, rect: Rect, action: MouseAction) {
        self.click_targets.push(ClickTarget { rect, action });
    }

    pub(super) fn push_console(&mut self, line: impl Into<String>) {
        let ts = now_hms();
        self.console_lines
            .push_back(format!("[{ts}] {}", line.into()));
        while self.console_lines.len() > 1000 {
            self.console_lines.pop_front();
        }
    }

    fn poll_backend(&mut self, backend: &mut BrokerBackend) {
        match backend {
            BrokerBackend::Local {
                controller,
                collector,
            } => {
                let stats = controller.stats();
                self.metrics = collector.sample(stats.as_deref());
                let (new_logs, total) = controller.logs_since(self.synced_controller_logs);
                if total > self.synced_controller_logs {
                    for line in new_logs {
                        self.push_console(format!("[broker] {line}"));
                    }
                    self.synced_controller_logs = total;
                }
                if let Some(err) = controller.last_error() {
                    self.status_line = err;
                }
            }
            BrokerBackend::Remote {
                socket_path,
                running,
            } => {
                match send_request_unix(
                    socket_path,
                    &CtlRequest::GetState {
                        since_log_seq: self.synced_controller_logs,
                        known_settings_rev: self.remote_settings_rev,
                    },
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
                        *running = r;
                        if let Some(new_settings) = settings {
                            if !self.dirty && self.editing.is_none() {
                                self.settings = new_settings;
                                self.remote_settings_rev = settings_rev;
                            }
                        }
                        self.metrics = telemetry;
                        for line in new_logs {
                            self.push_console(format!("[daemon] {line}"));
                        }
                        self.synced_controller_logs = total_logs;
                        if let Some(err) = last_error {
                            self.status_line = err;
                        }
                    }
                    Ok(CtlResponse::Err(e)) => self.status_line = e,
                    Err(e) => {
                        *running = false;
                        self.status_line = e;
                    }
                    _ => {}
                }
            }
        }
    }

    pub(super) fn start_broker(&mut self, backend: &mut BrokerBackend) {
        match backend {
            BrokerBackend::Local { controller, .. } => {
                match build_mqtt5_config(&self.settings, &self.runtime_dir) {
                    Ok(cfg) => match controller.start(cfg) {
                        Ok(()) => {
                            if !self.settings.auto_start {
                                self.settings.auto_start = true;
                                if !self.dirty {
                                    let _ = save_standalone_config(&self.config_path, &self.settings);
                                }
                            }
                            self.status_line = self.lang.status_started.clone();
                        }
                        Err(e) => {
                            controller.push_log(e.clone());
                            self.status_line = e;
                        }
                    },
                    Err(e) => {
                        controller.push_log(format!("{}: {e}", self.lang.status_config_error));
                        self.status_line = e;
                    }
                }
            }
            BrokerBackend::Remote { socket_path, .. } => {
                if self.dirty {
                    match send_request_unix(socket_path, &CtlRequest::SetSettings(self.settings.clone())) {
                        Ok(CtlResponse::Err(e)) => {
                            self.status_line = e;
                            return;
                        }
                        Err(e) => {
                            self.status_line = e;
                            return;
                        }
                        _ => {}
                    }
                }
                match send_request_unix(socket_path, &CtlRequest::Start) {
                    Ok(CtlResponse::Ok(_)) => {
                        self.settings.auto_start = true;
                        self.status_line = self.lang.status_started.clone();
                    }
                    Ok(CtlResponse::Err(e)) | Err(e) => self.status_line = e,
                    _ => {}
                }
            }
        }
    }

    pub(super) fn stop_broker(&mut self, backend: &mut BrokerBackend) {
        match backend {
            BrokerBackend::Local { controller, .. } => {
                controller.stop_nonblocking();
                if self.settings.auto_start {
                    self.settings.auto_start = false;
                    if !self.dirty {
                        let _ = save_standalone_config(&self.config_path, &self.settings);
                    }
                }
                self.status_line = self.lang.status_stop.clone();
            }
            BrokerBackend::Remote { socket_path, .. } => {
                match send_request_unix(socket_path, &CtlRequest::Stop) {
                    Ok(CtlResponse::Ok(_)) => {
                        self.settings.auto_start = false;
                        self.status_line = self.lang.status_stop.clone();
                    }
                    Ok(CtlResponse::Err(e)) | Err(e) => self.status_line = e,
                    _ => {}
                }
            }
        }
    }

    pub(super) fn restart_broker(&mut self, backend: &mut BrokerBackend) {
        match backend {
            BrokerBackend::Local { controller, .. } => {
                controller.stop();
                self.start_broker(backend);
            }
            BrokerBackend::Remote { socket_path, .. } => {
                if self.dirty {
                    match send_request_unix(socket_path, &CtlRequest::SetSettings(self.settings.clone())) {
                        Ok(CtlResponse::Err(e)) => {
                            self.status_line = e;
                            return;
                        }
                        Err(e) => {
                            self.status_line = e;
                            return;
                        }
                        _ => {}
                    }
                }
                match send_request_unix(socket_path, &CtlRequest::Restart) {
                    Ok(CtlResponse::Ok(_)) => self.status_line = self.lang.status_started.clone(),
                    Ok(CtlResponse::Err(e)) | Err(e) => self.status_line = e,
                    _ => {}
                }
            }
        }
    }

    pub(super) fn start_daemon(&mut self, backend: &mut BrokerBackend) {
        if let BrokerBackend::Local { controller, .. } = backend {
            if controller.is_running() {
                controller.stop();
            }
            if let Err(e) = save_standalone_config(&self.config_path, &self.settings) {
                self.push_console(e.clone());
                self.status_line = e;
                return;
            }
            match crate::daemon_ctl::spawn_daemon_and_wait(&self.config_path, &self.socket_path) {
                Ok(live_sock) => {
                    *backend = BrokerBackend::Remote {
                        socket_path: live_sock,
                        running: false,
                    };
                    self.synced_controller_logs = 0;
                    self.remote_settings_rev = 0;
                    self.dirty = false;
                    self.poll_backend(backend);
                    let msg = self.lang.status_daemon_started.clone();
                    self.push_console(msg.clone());
                    self.status_line = msg;
                }
                Err(e) => {
                    self.push_console(e.clone());
                    self.status_line = e;
                }
            }
        }
    }

    pub(super) fn shutdown_daemon(&mut self, backend: &mut BrokerBackend) -> bool {
        match backend {
            BrokerBackend::Local { .. } => true,
            BrokerBackend::Remote { socket_path, .. } => {
                match send_request_unix(socket_path, &CtlRequest::Shutdown) {
                    Ok(CtlResponse::Ok(_)) => {
                        match BrokerController::new() {
                            Ok(controller) => {
                                *backend = BrokerBackend::Local {
                                    controller,
                                    collector: MetricsCollector::new(),
                                };
                                self.synced_controller_logs = 0;
                                let msg = self.lang.status_daemon_stopped.clone();
                                self.push_console(msg.clone());
                                self.status_line = msg;
                            }
                            Err(e) => {
                                self.status_line = e.to_string();
                                return true;
                            }
                        }
                        false
                    }
                    Ok(CtlResponse::Err(e)) | Err(e) => {
                        self.push_console(e.clone());
                        self.status_line = e;
                        false
                    }
                    _ => false,
                }
            }
        }
    }

    pub(super) fn save_config(&mut self, backend: &BrokerBackend) {
        match backend {
            BrokerBackend::Local { controller, .. } => {
                match save_standalone_config(&self.config_path, &self.settings) {
                    Ok(()) => {
                        self.dirty = false;
                        let msg =
                            format!("{}: {}", self.lang.status_saved, self.config_path.display());
                        controller.push_log(msg.clone());
                        self.status_line = msg;
                    }
                    Err(e) => {
                        controller.push_log(e.clone());
                        self.status_line = e;
                    }
                }
            }
            BrokerBackend::Remote { socket_path, .. } => {
                if let Err(e) = backend.sync_settings(&self.settings) {
                    self.status_line = e;
                    return;
                }
                match send_request_unix(socket_path, &CtlRequest::Save) {
                    Ok(CtlResponse::Ok(msg)) => {
                        self.dirty = false;
                        self.status_line = msg;
                    }
                    Ok(CtlResponse::Err(e)) | Err(e) => self.status_line = e,
                    _ => {}
                }
            }
        }
    }
}

/// Runs the TUI in local mode, managing an in-process broker instance.
pub fn run_tui_local(
    settings: StandaloneBrokerConfig,
    config_path: PathBuf,
    runtime_dir: PathBuf,
    socket_path: PathBuf,
    lang: LangPack,
    autostart: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let controller = BrokerController::new()?;
    let collector = MetricsCollector::new();
    let mut backend = BrokerBackend::Local {
        controller,
        collector,
    };
    let mut state = TuiState::new(settings, config_path, runtime_dir, socket_path, lang);
    if autostart {
        state.start_broker(&mut backend);
    }
    run_tui_loop(&mut state, &mut backend)
}

/// Runs the TUI in remote mode, attached to a background daemon over IPC.
pub fn run_tui_remote(
    socket_path: PathBuf,
    config_path: PathBuf,
    lang: LangPack,
) -> Result<(), Box<dyn std::error::Error>> {
    let sock_for_state = socket_path.clone();
    let mut backend = BrokerBackend::Remote {
        socket_path,
        running: false,
    };
    let mut state = TuiState::new(
        StandaloneBrokerConfig::default(),
        config_path,
        std::env::temp_dir().join("localbro_runtime"),
        sock_for_state,
        lang,
    );
    state.poll_backend(&mut backend);
    state.status_line = state.lang.status_daemon_connected.clone();
    run_tui_loop(&mut state, &mut backend)
}

fn run_tui_loop(
    state: &mut TuiState,
    backend: &mut BrokerBackend,
) -> Result<(), Box<dyn std::error::Error>> {
    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(
        stdout,
        EnterAlternateScreen,
        EnableMouseCapture,
        EnableBracketedPaste
    )?;
    let backend_term = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend_term)?;

    let res = run_event_loop(&mut terminal, state, backend);

    disable_raw_mode()?;
    execute!(
        terminal.backend_mut(),
        LeaveAlternateScreen,
        DisableMouseCapture,
        DisableBracketedPaste
    )?;
    terminal.show_cursor()?;
    if let BrokerBackend::Local { controller, .. } = backend {
        controller.stop();
    }
    res?;
    Ok(())
}

fn run_event_loop(
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
    state: &mut TuiState,
    backend: &mut BrokerBackend,
) -> io::Result<()> {
    let mut last_tick = Instant::now() - Duration::from_secs(2);
    let mut last_cat_tick = Instant::now();
    let mut needs_redraw = true;

    loop {
        if last_tick.elapsed() >= Duration::from_secs(1) {
            state.poll_backend(backend);
            last_tick = Instant::now();
            needs_redraw = true;
        }

        let cat_interval = if state.cat.is_active_anim() {
            Duration::from_millis(250)
        } else {
            Duration::from_secs(1)
        };
        if last_cat_tick.elapsed() >= cat_interval {
            let size = terminal.size().unwrap_or_default();
            state
                .cat
                .tick(Rect::new(0, 0, size.width, size.height));
            last_cat_tick = Instant::now();
            needs_redraw = true;
        }

        if needs_redraw {
            terminal.draw(|f| draw_ui(f, state, backend))?;
            needs_redraw = false;
        }

        if event::poll(Duration::from_millis(100))? {
            match event::read()? {
                Event::Key(key) if key.kind == KeyEventKind::Press => {
                    if handle_key(key, state, backend) {
                        return Ok(());
                    }
                    needs_redraw = true;
                }
                Event::Paste(text) => {
                    handle_paste(&text, state);
                    needs_redraw = true;
                }
                Event::Mouse(mouse) => {
                    let size = terminal.size().unwrap_or_default();
                    let bounds = Rect::new(0, 0, size.width, size.height);
                    if !state.show_donate_modal
                        && !state.show_quit_confirm
                        && !state.show_kill_daemon_confirm
                        && state.file_picker.is_none()
                    {
                        let (cat_consumed, cat_redraw) = state.cat.handle_mouse(mouse, bounds);
                        if cat_redraw {
                            needs_redraw = true;
                        }
                        if cat_consumed {
                            continue;
                        }
                    }
                    if handle_mouse(mouse, state, backend) {
                        if state.should_quit {
                            return Ok(());
                        }
                        needs_redraw = true;
                    }
                }
                Event::Resize(_, _) => {
                    needs_redraw = true;
                }
                _ => {}
            }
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

pub(super) fn format_uptime(secs: u64) -> String {
    let h = secs / 3600;
    let m = (secs % 3600) / 60;
    let s = secs % 60;
    format!("{h:02}:{m:02}:{s:02}")
}

pub(super) fn format_bytes(bytes: u64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = KB * 1024.0;
    const GB: f64 = MB * 1024.0;
    let b = bytes as f64;
    if b >= GB {
        format!("{:.1}G", b / GB)
    } else if b >= MB {
        format!("{:.1}M", b / MB)
    } else if b >= KB {
        format!("{:.1}K", b / KB)
    } else {
        format!("{bytes}B")
    }
}
