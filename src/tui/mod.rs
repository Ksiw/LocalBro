//! Terminal user interface (TUI) – thin orchestrator.
//!
//! Sub-modules:
//! - [`backend`]    – `BrokerBackend` IPC handle
//! - [`state`]      – `TuiState` runtime state
//! - [`event_loop`] – the main terminal event loop
//! - [`render`]     – top-level frame drawing
//! - [`input`]      – keyboard / mouse / paste handling
//! - [`tabs`]       – per-tab draw functions

use std::io;
use std::path::PathBuf;

use crossterm::event::{
    DisableBracketedPaste, DisableMouseCapture, EnableBracketedPaste, EnableMouseCapture,
};
use crossterm::execute;
use crossterm::terminal::{
    disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen,
};
use ratatui::backend::CrosstermBackend;
use ratatui::layout::Rect;
use ratatui::Terminal;

use crate::config::StandaloneBrokerConfig;
use crate::daemon_ctl::{find_interactive_socket, require_live_socket};
use crate::i18n::LangPack;

mod backend;
mod event_loop;
mod input;
mod render;
mod render_modals;
mod state;
mod tabs;

pub(crate) use input::copy_to_terminal_clipboard;
pub(crate) use render::draw_tui_button;
pub(crate) use tabs::apply_path_choice;

pub(crate) use backend::BrokerBackend;
pub(crate) use state::TuiState;

// ── Shared types ──────────────────────────────────────────────────────────────

use ratatui::style::Color;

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
    MaxSubscriptionsPerClient,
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

// ── Utility formatting helpers ────────────────────────────────────────────────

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

// ── Public entry point ────────────────────────────────────────────────────────

/// Runs the TUI, attaching to a running daemon or managing it via IPC.
pub fn run_tui(
    settings: StandaloneBrokerConfig,
    config_path: PathBuf,
    runtime_dir: PathBuf,
    socket_path: PathBuf,
    lang: LangPack,
    attach_only: bool,
    explicit_language: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let live_sock = if attach_only {
        Some(require_live_socket(&socket_path, &lang.console_text)?)
    } else {
        find_interactive_socket(&socket_path, &lang.console_text)?
    };
    let connected = live_sock.is_some();
    let autostart = settings.auto_start;
    let mut backend = BrokerBackend {
        socket_path: live_sock.unwrap_or_else(|| socket_path.clone()),
        connected,
        running: false,
    };
    let requested_language =
        (connected && explicit_language).then(|| (settings.language.clone(), lang.clone()));
    let mut state = TuiState::new(settings, config_path, runtime_dir, socket_path, lang);
    if connected {
        state.poll_backend(&mut backend);
        state.status_line = state.lang.status_daemon_connected.clone();
        if let Some((code, lang)) = requested_language {
            state.set_language(&backend, code, lang);
        }
    } else if autostart {
        state.start_broker(&mut backend);
    }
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

    let res = event_loop::run_event_loop(&mut terminal, state, backend);

    disable_raw_mode()?;
    execute!(
        terminal.backend_mut(),
        LeaveAlternateScreen,
        DisableMouseCapture,
        DisableBracketedPaste
    )?;
    terminal.show_cursor()?;
    res?;
    Ok(())
}
