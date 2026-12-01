//! Keyboard, mouse, and bracketed-paste input handling for the TUI.

use std::io;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers, MouseButton, MouseEvent, MouseEventKind};

use crate::cat_pet::copy_donate_wallet;
use crate::file_picker::{activate_picker_entry, handle_picker_key};

use super::tabs::{
    activate_server_row, handle_console_key, handle_help_key, handle_server_key,
    handle_sysinfo_key, handle_users_key,
};
use super::{BrokerBackend, MouseAction, Tab, TuiState};

pub(super) fn handle_paste(text: &str, state: &mut TuiState) {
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

pub(crate) fn copy_to_terminal_clipboard(text: &str) {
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

pub(super) fn handle_mouse(
    mouse: MouseEvent,
    state: &mut TuiState,
    backend: &mut BrokerBackend,
) -> bool {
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
                    MouseAction::PickerEntry(idx) => activate_picker_entry(state, backend, idx),
                    MouseAction::PickerConfirmDir => {
                        if let Some(picker) = state.file_picker.take() {
                            let chosen = picker.current_dir.display().to_string();
                            super::tabs::apply_path_choice(state, backend, picker.target, chosen);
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
                    MouseAction::StartDaemon => state.start_broker(backend),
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

pub(super) fn handle_key(key: KeyEvent, state: &mut TuiState, backend: &mut BrokerBackend) -> bool {
    if key.modifiers.contains(KeyModifiers::CONTROL) && key.code == KeyCode::Char('c') {
        return true;
    }

    if state.show_kill_daemon_confirm {
        match key.code {
            KeyCode::Enter
            | KeyCode::Char('y')
            | KeyCode::Char('Y')
            | KeyCode::Char('д')
            | KeyCode::Char('Д') => {
                if state.shutdown_daemon(backend) {
                    return true;
                }
                state.show_kill_daemon_confirm = false;
            }
            KeyCode::Esc
            | KeyCode::Char('n')
            | KeyCode::Char('N')
            | KeyCode::Char('н')
            | KeyCode::Char('Н')
            | KeyCode::Char('q') => {
                state.show_kill_daemon_confirm = false;
            }
            _ => {}
        }
        return false;
    }

    if state.show_quit_confirm {
        match key.code {
            KeyCode::Enter
            | KeyCode::Char('y')
            | KeyCode::Char('Y')
            | KeyCode::Char('д')
            | KeyCode::Char('Д') => {
                return true;
            }
            KeyCode::Char('k') | KeyCode::Char('K') | KeyCode::Char('л') | KeyCode::Char('Л')
                if backend.is_connected() =>
            {
                state.show_quit_confirm = false;
                state.show_kill_daemon_confirm = true;
            }
            KeyCode::Esc
            | KeyCode::Char('n')
            | KeyCode::Char('N')
            | KeyCode::Char('н')
            | KeyCode::Char('Н')
            | KeyCode::Char('q') => {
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
        handle_picker_key(key.code, state, backend);
        return false;
    }

    if let Some((target, mut buf)) = state.editing.take() {
        match key.code {
            KeyCode::Esc => state.status_line = state.lang.status_edit_cancelled.clone(),
            KeyCode::Enter => super::tabs::apply_edit(state, backend, target, buf),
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
            if backend.is_connected() {
                state.show_kill_daemon_confirm = true;
            } else {
                state.start_broker(backend);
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
