use std::collections::VecDeque;
use std::io;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use crossterm::event::{
    self, DisableBracketedPaste, DisableMouseCapture, EnableBracketedPaste, EnableMouseCapture,
    Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers, MouseButton, MouseEvent, MouseEventKind,
};
use crossterm::execute;
use crossterm::terminal::{
    disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen,
};
use ratatui::backend::CrosstermBackend;
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::Style;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, BorderType, Borders, Clear, ListState, Paragraph};
use ratatui::{Frame, Terminal};

use crate::cat_pet::{copy_donate_wallet, draw_cat_and_bubble, draw_donate_modal, CatPet};
use crate::config::{
    build_mqtt5_config, save_standalone_config, BrokerBindMode, StandaloneBrokerConfig,
};
use crate::daemon_ctl::{send_request_unix, CtlRequest, CtlResponse};
use crate::file_picker::{
    activate_picker_entry, draw_file_picker_modal, handle_picker_key, FilePickerState,
};
use crate::i18n::LangPack;
use crate::metrics::{MetricsCollector, TelemetrySnapshot};
use crate::runner::BrokerController;
use crate::tui_tabs::{
    activate_server_row, draw_about_tab, draw_console_tab, draw_help_tab, draw_server_tab,
    draw_sysinfo_tab, draw_users_tab, handle_console_key, handle_help_key, handle_server_key,
    handle_sysinfo_key, handle_users_key,
};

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
                    let msg = "Фоновый демон запущен и подключён".to_string();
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
                                let msg = "Фоновый демон остановлен".to_string();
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
    state.status_line = "Подключено к фоновому демону LocalBro".to_string();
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

fn handle_paste(text: &str, state: &mut TuiState) {
    let clean: String = text.chars().filter(|c| *c != '\r' && *c != '\n').collect();
    if clean.is_empty() {
        return;
    }
    if let Some((_, buf)) = &mut state.editing {
        buf.push_str(&clean);
    } else if state.tab == Tab::Console {
        state.console_input.push_str(&clean);
    }
}

pub(super) fn copy_to_terminal_clipboard(text: &str) {
    use std::io::Write;
    let b64 = encode_base64(text.as_bytes());
    let mut out = io::stdout();
    let _ = write!(out, "\x1b]52;c;{b64}\x07");
    let _ = out.flush();
}

fn encode_base64(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = *chunk.get(1).unwrap_or(&0) as u32;
        let b2 = *chunk.get(2).unwrap_or(&0) as u32;
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((n >> 6) & 63) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(n & 63) as usize] as char
        } else {
            '='
        });
    }
    out
}

fn handle_mouse(mouse: MouseEvent, state: &mut TuiState, backend: &mut BrokerBackend) -> bool {
    match mouse.kind {
        MouseEventKind::Down(MouseButton::Left) => {
            let col = mouse.column;
            let row = mouse.row;
            let matched = state
                .click_targets
                .iter()
                .rev()
                .find(|t| {
                    col >= t.rect.x
                        && col < t.rect.x.saturating_add(t.rect.width)
                        && row >= t.rect.y
                        && row < t.rect.y.saturating_add(t.rect.height)
                })
                .map(|t| t.action);
            if let Some(action) = matched {
                state.editing = None;
                match action {
                    MouseAction::SelectTab(tab) => state.tab = tab,
                    MouseAction::ServerRow(idx) => {
                        state.server_row = idx;
                        state.server_list_state.select(Some(idx));
                        activate_server_row(state, backend);
                    }
                    MouseAction::SelectUser(idx) => state.user_idx = idx,
                    MouseAction::PickerEntry(idx) => activate_picker_entry(state, idx),
                    MouseAction::PickerConfirmDir => {
                        if let Some(picker) = state.file_picker.take() {
                            let chosen = picker.current_dir.display().to_string();
                            crate::tui_tabs::apply_path_choice(state, picker.target, chosen);
                        }
                    }
                    MouseAction::PickerCancel => {
                        state.file_picker = None;
                        state.status_line = state.lang.status_edit_cancelled.clone();
                    }
                    MouseAction::OpenDonateModal => {
                        state.cat.support_bubble_until = None;
                        state.show_donate_modal = true;
                    }
                    MouseAction::DonateCopy => copy_donate_wallet(state),
                    MouseAction::DonateClose => state.show_donate_modal = false,
                    MouseAction::QuitApp => state.should_quit = true,
                    MouseAction::StartDaemon => state.start_daemon(backend),
                    MouseAction::OpenKillDaemonConfirm => state.show_kill_daemon_confirm = true,
                    MouseAction::QuitConfirmYes => state.should_quit = true,
                    MouseAction::QuitConfirmKillDaemon => {
                        state.show_quit_confirm = false;
                        state.show_kill_daemon_confirm = true;
                    }
                    MouseAction::QuitConfirmNo => state.show_quit_confirm = false,
                    MouseAction::KillDaemonConfirmYes => {
                        if state.shutdown_daemon(backend) {
                            state.should_quit = true;
                        } else {
                            state.show_kill_daemon_confirm = false;
                        }
                    }
                    MouseAction::KillDaemonConfirmNo => state.show_kill_daemon_confirm = false,
                }
                return true;
            }
            false
        }
        MouseEventKind::ScrollUp => {
            if let Some(picker) = &mut state.file_picker {
                picker.move_up();
                return true;
            }
            match state.tab {
                Tab::Server => handle_server_key(KeyCode::Up, state, backend),
                Tab::Users => handle_users_key(KeyCode::Up, state, backend),
                Tab::SysInfo => handle_sysinfo_key(KeyCode::Up, state),
                Tab::Console => {
                    state.console_scroll = state.console_scroll.saturating_sub(3);
                }
                Tab::Help => handle_help_key(KeyCode::Up, state),
                Tab::About => return false,
            }
            true
        }
        MouseEventKind::ScrollDown => {
            if let Some(picker) = &mut state.file_picker {
                picker.move_down();
                return true;
            }
            match state.tab {
                Tab::Server => handle_server_key(KeyCode::Down, state, backend),
                Tab::Users => handle_users_key(KeyCode::Down, state, backend),
                Tab::SysInfo => handle_sysinfo_key(KeyCode::Down, state),
                Tab::Console => {
                    state.console_scroll = state
                        .console_scroll
                        .saturating_add(3)
                        .min(state.console_lines.len());
                }
                Tab::Help => handle_help_key(KeyCode::Down, state),
                Tab::About => return false,
            }
            true
        }
        _ => false,
    }
}

fn handle_key(key: KeyEvent, state: &mut TuiState, backend: &mut BrokerBackend) -> bool {
    if key.modifiers.contains(KeyModifiers::CONTROL) && key.code == KeyCode::Char('c') {
        return true;
    }

    if state.show_kill_daemon_confirm {
        match key.code {
            KeyCode::Enter | KeyCode::Char('y') | KeyCode::Char('Y') | KeyCode::Char('д') | KeyCode::Char('Д') => {
                if state.shutdown_daemon(backend) {
                    return true;
                }
                state.show_kill_daemon_confirm = false;
            }
            KeyCode::Esc | KeyCode::Char('n') | KeyCode::Char('N') | KeyCode::Char('н') | KeyCode::Char('Н') | KeyCode::Char('q') => {
                state.show_kill_daemon_confirm = false;
            }
            _ => {}
        }
        return false;
    }

    if state.show_quit_confirm {
        match key.code {
            KeyCode::Enter | KeyCode::Char('y') | KeyCode::Char('Y') | KeyCode::Char('д') | KeyCode::Char('Д') => {
                return true;
            }
            KeyCode::Char('k') | KeyCode::Char('K') | KeyCode::Char('л') | KeyCode::Char('Л')
                if backend.is_remote() =>
            {
                state.show_quit_confirm = false;
                state.show_kill_daemon_confirm = true;
            }
            KeyCode::Esc | KeyCode::Char('n') | KeyCode::Char('N') | KeyCode::Char('н') | KeyCode::Char('Н') | KeyCode::Char('q') => {
                state.show_quit_confirm = false;
            }
            _ => {}
        }
        return false;
    }

    if state.show_donate_modal {
        match key.code {
            KeyCode::Esc | KeyCode::Enter | KeyCode::Char('q') => state.show_donate_modal = false,
            KeyCode::Char('c') => copy_donate_wallet(state),
            _ => {}
        }
        return false;
    }

    if state.file_picker.is_some() {
        handle_picker_key(key.code, state);
        return false;
    }

    if let Some((target, mut buf)) = state.editing.take() {
        match key.code {
            KeyCode::Esc => state.status_line = state.lang.status_edit_cancelled.clone(),
            KeyCode::Enter => crate::tui_tabs::apply_edit(state, backend, target, buf),
            KeyCode::Backspace => {
                buf.pop();
                state.editing = Some((target, buf));
            }
            KeyCode::Char(c) => {
                buf.push(c);
                state.editing = Some((target, buf));
            }
            _ => state.editing = Some((target, buf)),
        }
        return false;
    }

    match key.code {
        KeyCode::F(1) => {
            state.tab = Tab::SysInfo;
            return false;
        }
        KeyCode::F(2) => {
            state.tab = Tab::Console;
            return false;
        }
        KeyCode::F(3) => {
            state.tab = Tab::Users;
            return false;
        }
        KeyCode::F(4) => {
            state.tab = Tab::Server;
            return false;
        }
        KeyCode::F(5) => {
            state.tab = Tab::About;
            return false;
        }
        KeyCode::F(6) => {
            state.tab = Tab::Help;
            return false;
        }
        _ => {}
    }

    if state.tab == Tab::Console {
        match key.code {
            KeyCode::Esc => return true,
            _ => {
                return handle_console_key(key, state, backend);
            }
        }
    }

    match key.code {
        KeyCode::Char('q') | KeyCode::Esc => return true,
        KeyCode::Char('K') | KeyCode::Char('Л') => {
            if backend.is_remote() {
                state.show_kill_daemon_confirm = true;
            } else {
                state.start_daemon(backend);
            }
        }
        KeyCode::Char('s') => state.save_config(backend),
        _ => match state.tab {
            Tab::Server => handle_server_key(key.code, state, backend),
            Tab::Users => handle_users_key(key.code, state, backend),
            Tab::SysInfo => handle_sysinfo_key(key.code, state),
            Tab::Help => handle_help_key(key.code, state),
            Tab::Console | Tab::About => {}
        },
    }
    false
}

fn draw_ui(f: &mut Frame, state: &mut TuiState, backend: &mut BrokerBackend) {
    state.click_targets.clear();
    let area = f.area();
    f.render_widget(Block::default().style(Style::default().bg(THEME.bg)), area);

    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),
            Constraint::Length(3),
            Constraint::Min(8),
            Constraint::Length(2),
        ])
        .split(area);

    draw_header(f, state, backend, chunks[0]);
    draw_metrics_bar(f, state, chunks[1]);

    match state.tab {
        Tab::SysInfo => draw_sysinfo_tab(f, state, backend, chunks[2]),
        Tab::Console => draw_console_tab(f, state, chunks[2]),
        Tab::Users => draw_users_tab(f, state, chunks[2]),
        Tab::Server => draw_server_tab(f, state, backend, chunks[2]),
        Tab::About => draw_about_tab(f, state, chunks[2]),
        Tab::Help => draw_help_tab(f, state, chunks[2]),
    }

    draw_footer(f, state, chunks[3]);

    if !state.show_donate_modal
        && !state.show_quit_confirm
        && !state.show_kill_daemon_confirm
        && state.file_picker.is_none()
    {
        draw_cat_and_bubble(f, state, area);
    }

    if state.file_picker.is_some() {
        draw_file_picker_modal(f, state, area);
    } else if state.show_kill_daemon_confirm {
        draw_kill_daemon_confirm_modal(f, state, backend, area);
    } else if state.show_quit_confirm {
        draw_quit_confirm_modal(f, state, backend, area);
    } else if state.show_donate_modal {
        draw_donate_modal(f, state, area);
    }
}

fn draw_header(f: &mut Frame, state: &mut TuiState, backend: &mut BrokerBackend, area: Rect) {
    let running = backend.is_running();
    let remote_tag = if backend.is_remote() { "[DAEMON] " } else { "" };
    let dirty_mark = if state.dirty { "*" } else { "" };
    let tabs_data = [
        (Tab::SysInfo, state.lang.tab_sysinfo.as_str()),
        (Tab::Console, state.lang.tab_console.as_str()),
        (Tab::Users, state.lang.tab_users.as_str()),
        (Tab::Server, state.lang.tab_settings.as_str()),
        (Tab::About, state.lang.tab_about.as_str()),
        (Tab::Help, state.lang.tab_help.as_str()),
    ];
    let tabs_total_w: u16 = tabs_data
        .iter()
        .map(|(_, title)| Span::raw(*title).width() as u16 + 2)
        .sum();
    let mut status_text = if running {
        format!(
            " {remote_tag}● {} | {} {}{} ",
            state.lang.status_running,
            state.lang.status_up,
            format_uptime(state.metrics.broker_uptime_secs),
            dirty_mark
        )
    } else {
        format!(" {remote_tag}● {}{} ", state.lang.status_stopped, dirty_mark)
    };
    let exit_clean = state
        .lang
        .btn_exit
        .trim()
        .trim_start_matches('[')
        .trim_end_matches(']')
        .trim();
    let exit_label = format!(" {exit_clean} ");
    let exit_inner_w = Span::raw(&exit_label).width() as u16;
    let exit_w = exit_inner_w + 2;
    let exit_x = area.right().saturating_sub(exit_w + 1);
    let daemon_label = if backend.is_remote() {
        state.lang.btn_kill_daemon.as_str()
    } else {
        state.lang.btn_start_daemon.as_str()
    };
    let daemon_inner_w = Span::raw(daemon_label).width() as u16;
    let daemon_w = daemon_inner_w + 2;
    let daemon_x = exit_x.saturating_sub(daemon_w + 1);
    if area.left() + 1 + tabs_total_w + (Span::raw(&status_text).width() as u16) + 1 >= daemon_x {
        status_text = if running {
            format!(" {remote_tag}● {}{} ", state.lang.status_running, dirty_mark)
        } else {
            format!(" {remote_tag}● {}{} ", state.lang.status_stopped, dirty_mark)
        };
    }
    if area.left() + 1 + tabs_total_w + (Span::raw(&status_text).width() as u16) + 1 >= daemon_x {
        status_text = if running {
            format!(" ● {}{} ", state.lang.status_running, dirty_mark)
        } else {
            format!(" ● {}{} ", state.lang.status_stopped, dirty_mark)
        };
    }
    let status_w = Span::raw(&status_text).width() as u16;
    let status_x = daemon_x.saturating_sub(status_w + 1);

    let border_style = Style::default().fg(THEME.border).bg(THEME.bg);
    let mut tab_rects = Vec::with_capacity(tabs_data.len());

    {
        let buf = f.buffer_mut();
        for x in area.left()..area.right() {
            buf.set_string(x, area.y + 2, "─", border_style);
        }

        let mut cur_x = area.left() + 1;
        for (tab, title) in tabs_data {
            let is_active = state.tab == tab;
            let disp_w = Span::raw(title).width() as u16;
            let tab_w = disp_w + 2;
            if cur_x + tab_w >= status_x {
                break;
            }

            let text_style = if is_active {
                Style::default().fg(THEME.highlight).bg(THEME.bg)
            } else {
                Style::default().fg(THEME.text_main).bg(THEME.bg)
            };

            buf.set_string(cur_x, area.y, "╭", border_style);
            for i in 1..=disp_w {
                buf.set_string(cur_x + i, area.y, "─", border_style);
            }
            buf.set_string(cur_x + disp_w + 1, area.y, "╮", border_style);

            buf.set_string(cur_x, area.y + 1, "│", border_style);
            buf.set_string(cur_x + 1, area.y + 1, title, text_style);
            buf.set_string(cur_x + disp_w + 1, area.y + 1, "│", border_style);

            if is_active {
                buf.set_string(cur_x, area.y + 2, "╯", border_style);
                for i in 1..=disp_w {
                    buf.set_string(cur_x + i, area.y + 2, " ", Style::default().bg(THEME.bg));
                }
                buf.set_string(cur_x + disp_w + 1, area.y + 2, "╰", border_style);
            } else {
                buf.set_string(cur_x, area.y + 2, "┴", border_style);
                for i in 1..=disp_w {
                    buf.set_string(cur_x + i, area.y + 2, "─", border_style);
                }
                buf.set_string(cur_x + disp_w + 1, area.y + 2, "┴", border_style);
            }

            tab_rects.push((Rect::new(cur_x, area.y, tab_w, 3), tab));
            cur_x = cur_x.saturating_add(tab_w);
        }

        let status_style = if running {
            Style::default().fg(THEME.highlight).bg(THEME.bg)
        } else {
            Style::default().fg(THEME.red).bg(THEME.bg)
        };
        buf.set_string(status_x, area.y + 1, &status_text, status_style);
        {
            let (d_label, d_fg) = if backend.is_remote() {
                (state.lang.btn_kill_daemon.as_str(), THEME.red)
            } else {
                (state.lang.btn_start_daemon.as_str(), THEME.highlight)
            };
            buf.set_string(daemon_x, area.y, "╭", border_style);
            for i in 1..=daemon_inner_w {
                buf.set_string(daemon_x + i, area.y, "─", border_style);
            }
            buf.set_string(daemon_x + daemon_inner_w + 1, area.y, "╮", border_style);
            buf.set_string(daemon_x, area.y + 1, "│", border_style);
            buf.set_string(
                daemon_x + 1,
                area.y + 1,
                d_label,
                Style::default().fg(d_fg).bg(THEME.bg),
            );
            buf.set_string(daemon_x + daemon_inner_w + 1, area.y + 1, "│", border_style);
            buf.set_string(daemon_x, area.y + 2, "┴", border_style);
            buf.set_string(daemon_x + daemon_inner_w + 1, area.y + 2, "┴", border_style);
        }
        buf.set_string(exit_x, area.y, "╭", border_style);
        for i in 1..=exit_inner_w {
            buf.set_string(exit_x + i, area.y, "─", border_style);
        }
        buf.set_string(exit_x + exit_inner_w + 1, area.y, "╮", border_style);
        buf.set_string(exit_x, area.y + 1, "│", border_style);
        buf.set_string(
            exit_x + 1,
            area.y + 1,
            &exit_label,
            Style::default().fg(THEME.text_light).bg(THEME.bg_selected),
        );
        buf.set_string(exit_x + exit_inner_w + 1, area.y + 1, "│", border_style);
        buf.set_string(exit_x, area.y + 2, "┴", border_style);
        buf.set_string(exit_x + exit_inner_w + 1, area.y + 2, "┴", border_style);
    }

    for (rect, tab) in tab_rects {
        state.add_click_target(rect, MouseAction::SelectTab(tab));
    }
    state.add_click_target(
        Rect::new(daemon_x, area.y, daemon_w, 3),
        if backend.is_remote() {
            MouseAction::OpenKillDaemonConfirm
        } else {
            MouseAction::StartDaemon
        },
    );
    state.add_click_target(
        Rect::new(exit_x, area.y, exit_w, 3),
        MouseAction::QuitApp,
    );
}

fn draw_metrics_bar(f: &mut Frame, state: &TuiState, area: Rect) {
    let m = &state.metrics;
    let bind_ip = match state.settings.bind_mode {
        BrokerBindMode::LocalOnly => "127.0.0.1",
        BrokerBindMode::LocalNetwork => "0.0.0.0",
    };
    let line = Line::from(vec![
        Span::styled(
            format!(" Bind: {bind_ip}:{} ", state.settings.mqtt_port),
            Style::default().fg(THEME.text_light),
        ),
        Span::styled(
            format!("| {}: ", state.lang.clients_label),
            Style::default().fg(THEME.text_dim),
        ),
        Span::styled(
            format!("{} (max {}, total {}) ", m.clients_now, m.clients_max, m.clients_total),
            Style::default().fg(THEME.highlight),
        ),
        Span::styled(
            format!("| {}: ", state.lang.speed_label),
            Style::default().fg(THEME.text_dim),
        ),
        Span::styled(
            format!("↓{:.0}/s ({}) ↑{:.0}/s ({}) ", m.in_per_sec, m.msgs_in, m.out_per_sec, m.msgs_out),
            Style::default().fg(THEME.text_main),
        ),
        Span::styled(
            format!("| {}: ", state.lang.traffic_label),
            Style::default().fg(THEME.text_dim),
        ),
        Span::styled(
            format!("↓{} ↑{}", format_bytes(m.bytes_in), format_bytes(m.bytes_out)),
            Style::default().fg(THEME.text_light),
        ),
    ]);
    let block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(THEME.border))
        .style(Style::default().bg(THEME.bg))
        .title(state.lang.telemetry_title.as_str());
    f.render_widget(Paragraph::new(line).block(block), area);
}

pub(super) fn draw_tui_button(f: &mut Frame, rect: Rect, raw_label: &str, primary: bool) {
    let clean = raw_label
        .trim()
        .trim_start_matches('[')
        .trim_end_matches(']')
        .trim();
    let (fg, bg, border_fg) = if primary {
        (THEME.highlight, THEME.bg_selected, THEME.border_active)
    } else {
        (THEME.text_light, THEME.bg, THEME.border)
    };
    let block = Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .style(Style::default().fg(border_fg).bg(bg));
    f.render_widget(
        Paragraph::new(Line::from(Span::styled(
            clean.to_string(),
            Style::default().fg(fg).bg(bg),
        )))
        .alignment(ratatui::layout::Alignment::Center)
        .block(block),
        rect,
    );
}

fn draw_two_button_confirm_modal(
    f: &mut Frame,
    state: &mut TuiState,
    area: Rect,
    width: u16,
    title: &str,
    prompt: &str,
    yes_label: &str,
    no_label: &str,
    yes_action: MouseAction,
    no_action: MouseAction,
    border_color: Color,
) {
    let prompt_lines = prompt.lines().count().max(2) as u16;
    let w = width.min(area.width.saturating_sub(4));
    let h = (prompt_lines + 6).min(area.height.saturating_sub(4));
    if w < 28 || h < 7 {
        return;
    }
    let x = area.x + (area.width.saturating_sub(w)) / 2;
    let y = area.y + (area.height.saturating_sub(h)) / 2;
    let popup = Rect::new(x, y, w, h);

    f.render_widget(Clear, popup);
    let block = Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .title(Span::styled(title, Style::default().fg(THEME.highlight)))
        .style(Style::default().bg(THEME.bg).fg(border_color));
    f.render_widget(block, popup);

    let inner = Layout::default()
        .direction(Direction::Vertical)
        .margin(1)
        .constraints([Constraint::Length(prompt_lines), Constraint::Length(3)])
        .split(popup);

    f.render_widget(
        Paragraph::new(prompt).style(Style::default().fg(THEME.text_light)),
        inner[0],
    );

    let btn_cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Percentage(48),
            Constraint::Length(2),
            Constraint::Percentage(48),
        ])
        .split(inner[1]);

    draw_tui_button(f, btn_cols[0], yes_label, true);
    draw_tui_button(f, btn_cols[2], no_label, false);

    state.add_click_target(btn_cols[0], yes_action);
    state.add_click_target(btn_cols[2], no_action);
}

fn draw_kill_daemon_confirm_modal(
    f: &mut Frame,
    state: &mut TuiState,
    backend: &mut BrokerBackend,
    area: Rect,
) {
    let title = state.lang.kill_daemon_confirm_title.clone();
    let prompt = if backend.is_running() {
        state.lang.kill_daemon_confirm_prompt.clone()
    } else {
        state.lang.kill_daemon_confirm_prompt_stopped.clone()
    };
    let yes = state.lang.quit_confirm_yes.clone();
    let no = state.lang.quit_confirm_no.clone();
    draw_two_button_confirm_modal(
        f,
        state,
        area,
        66,
        &title,
        &prompt,
        &yes,
        &no,
        MouseAction::KillDaemonConfirmYes,
        MouseAction::KillDaemonConfirmNo,
        THEME.red,
    );
}

fn draw_quit_confirm_modal(f: &mut Frame, state: &mut TuiState, backend: &BrokerBackend, area: Rect) {
    if !backend.is_remote() {
        let title = state.lang.quit_confirm_title.clone();
        let prompt = state.lang.quit_confirm_prompt.clone();
        let yes = state.lang.quit_confirm_yes.clone();
        let no = state.lang.quit_confirm_no.clone();
        draw_two_button_confirm_modal(
            f,
            state,
            area,
            46,
            &title,
            &prompt,
            &yes,
            &no,
            MouseAction::QuitConfirmYes,
            MouseAction::QuitConfirmNo,
            THEME.border_active,
        );
        return;
    }

    let w = 68.min(area.width.saturating_sub(4));
    let h = 8.min(area.height.saturating_sub(4));
    if w < 28 || h < 7 {
        return;
    }
    let x = area.x + (area.width.saturating_sub(w)) / 2;
    let y = area.y + (area.height.saturating_sub(h)) / 2;
    let popup = Rect::new(x, y, w, h);

    f.render_widget(Clear, popup);
    let block = Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .title(Span::styled(
            state.lang.quit_confirm_title.as_str(),
            Style::default().fg(THEME.highlight),
        ))
        .style(Style::default().bg(THEME.bg).fg(THEME.border_active));
    f.render_widget(block, popup);

    let inner = Layout::default()
        .direction(Direction::Vertical)
        .margin(1)
        .constraints([Constraint::Length(2), Constraint::Length(3)])
        .split(popup);

    f.render_widget(
        Paragraph::new(state.lang.quit_confirm_prompt.as_str())
            .style(Style::default().fg(THEME.text_light)),
        inner[0],
    );

    let btn_cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Percentage(31),
            Constraint::Length(1),
            Constraint::Percentage(37),
            Constraint::Length(1),
            Constraint::Percentage(31),
        ])
        .split(inner[1]);

    draw_tui_button(f, btn_cols[0], state.lang.quit_confirm_yes.as_str(), true);
    draw_tui_button(
        f,
        btn_cols[2],
        state.lang.quit_confirm_kill_daemon.as_str(),
        false,
    );
    draw_tui_button(f, btn_cols[4], state.lang.quit_confirm_no.as_str(), false);

    state.add_click_target(btn_cols[0], MouseAction::QuitConfirmYes);
    state.add_click_target(btn_cols[2], MouseAction::QuitConfirmKillDaemon);
    state.add_click_target(btn_cols[4], MouseAction::QuitConfirmNo);
}

fn draw_footer(f: &mut Frame, state: &TuiState, area: Rect) {
    let hints = match state.tab {
        Tab::Console => state.lang.hint_console.as_str(),
        Tab::Users => state.lang.hint_users.as_str(),
        Tab::SysInfo => state.lang.hint_sysinfo.as_str(),
        Tab::Server => state.lang.hint_server.as_str(),
        Tab::About => state.lang.hint_about.as_str(),
        Tab::Help => state.lang.hint_help.as_str(),
    };
    let text = vec![
        Line::from(Span::styled(
            format!(" {} ", state.status_line),
            Style::default().fg(THEME.highlight),
        )),
        Line::from(Span::styled(hints, Style::default().fg(THEME.text_dim))),
    ];
    f.render_widget(
        Paragraph::new(text).style(Style::default().bg(THEME.bg)),
        area,
    );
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
