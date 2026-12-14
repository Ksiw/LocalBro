//! Interactive console tab.

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::Style;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Paragraph, Wrap};
use ratatui::Frame;

use super::super::{BrokerBackend, TuiState, THEME};

fn password_prefix(input: &str) -> Option<&str> {
    let mut remaining = input.trim_start();
    let mut next_word = || {
        let end = remaining
            .find(char::is_whitespace)
            .unwrap_or(remaining.len());
        let (word, rest) = remaining.split_at(end);
        remaining = rest.trim_start();
        word
    };
    match (next_word(), next_word()) {
        ("user", "add" | "passwd") => {
            next_word();
        }
        ("set", "bridge_pass") => {}
        _ => return None,
    }
    (!remaining.is_empty()).then(|| &input[..input.len() - remaining.len()])
}

pub(in crate::tui) fn handle_console_key(
    key: KeyEvent,
    state: &mut TuiState,
    backend: &mut BrokerBackend,
) -> bool {
    if key.modifiers.contains(KeyModifiers::CONTROL) && key.code == KeyCode::Char('l') {
        state.console_lines.clear();
        state.console_scroll = 0;
        return false;
    }
    match key.code {
        KeyCode::Enter => {
            let cmd = state.console_input.trim().to_string();
            state.console_input.clear();
            state.console_history_idx = None;
            state.console_scroll = 0;
            if !cmd.is_empty() {
                if let Some(prefix) = password_prefix(&cmd) {
                    state.push_console(format!("> {prefix}********"));
                } else {
                    state.console_history.push(cmd.clone());
                    state.push_console(format!("> {cmd}"));
                }
                return crate::console_cmd::execute_console_command(&cmd, state, backend);
            }
        }
        KeyCode::PageUp => {
            state.console_scroll = state.console_scroll.saturating_sub(10);
        }
        KeyCode::PageDown => {
            state.console_scroll = state
                .console_scroll
                .saturating_add(10)
                .min(state.console_lines.len());
        }
        KeyCode::Tab => {
            let (completed, options) =
                crate::console_cmd::autocomplete_console(&state.console_input, &state.settings);
            state.console_input = completed;
            if let Some(opts) = options {
                state.console_scroll = 0;
                state.push_console(format!("  {}", opts.join("  ")));
            }
        }
        KeyCode::Backspace => {
            state.console_input.pop();
        }
        KeyCode::Up => {
            if !state.console_history.is_empty() {
                let next = match state.console_history_idx {
                    None => state.console_history.len() - 1,
                    Some(i) => i.saturating_sub(1),
                };
                state.console_history_idx = Some(next);
                state.console_input = state.console_history[next].clone();
            }
        }
        KeyCode::Down => {
            if let Some(i) = state.console_history_idx {
                if i + 1 < state.console_history.len() {
                    let next = i + 1;
                    state.console_history_idx = Some(next);
                    state.console_input = state.console_history[next].clone();
                } else {
                    state.console_history_idx = None;
                    state.console_input.clear();
                }
            }
        }
        KeyCode::Char(c) => state.console_input.push(c),
        _ => {}
    }
    false
}

pub(in crate::tui) fn draw_console_tab(f: &mut Frame, state: &TuiState, area: Rect) {
    let inner_width = area.width.saturating_sub(4).max(10) as usize;
    let input = &state.console_input;
    let prompt_text = match password_prefix(input) {
        Some(prefix) => {
            let mask = "*".repeat(input[prefix.len()..].chars().count());
            format!("> {prefix}{mask}_")
        }
        None => format!("> {input}_"),
    };
    let char_count = prompt_text.chars().count();
    let wrapped_lines = char_count.div_ceil(inner_width).max(1);
    let prompt_height = (wrapped_lines as u16 + 2).clamp(3, area.height.saturating_sub(4).max(3));

    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Length(prompt_height), Constraint::Min(3)])
        .split(area);

    let prompt_block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(THEME.border_active))
        .style(Style::default().bg(THEME.bg_editing))
        .title(state.lang.console_prompt_title.as_str());
    f.render_widget(
        Paragraph::new(prompt_text)
            .wrap(Wrap { trim: false })
            .style(Style::default().fg(THEME.highlight))
            .block(prompt_block),
        chunks[0],
    );

    let out_height = chunks[1].height.saturating_sub(2).max(1) as usize;
    let max_scroll = state.console_lines.len().saturating_sub(out_height);
    let scroll = state.console_scroll.min(max_scroll);
    let out_lines: Vec<Line> = state
        .console_lines
        .iter()
        .rev()
        .skip(scroll)
        .take(out_height)
        .map(|l| {
            Line::from(Span::styled(
                format!(" {l}"),
                Style::default().fg(THEME.text_light),
            ))
        })
        .collect();

    let scroll_tag = if scroll > 0 {
        format!(" [↓{scroll}]")
    } else {
        String::new()
    };
    let out_block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(THEME.border))
        .style(Style::default().bg(THEME.bg))
        .title(format!(
            "{}({}){} ",
            state.lang.console_output_title,
            state.console_lines.len(),
            scroll_tag
        ));
    f.render_widget(Paragraph::new(out_lines).block(out_block), chunks[1]);
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;
    use crate::config::{BrokerUser, StandaloneBrokerConfig};
    use crate::i18n::LangPack;

    #[test]
    fn password_commands_run_without_retaining_secrets() {
        let mut state = TuiState::new(
            StandaloneBrokerConfig {
                users: vec![BrokerUser {
                    username: "sensor".into(),
                    ..Default::default()
                }],
                ..Default::default()
            },
            PathBuf::new(),
            PathBuf::new(),
            PathBuf::new(),
            LangPack::en(),
        );
        let mut backend = BrokerBackend {
            socket_path: PathBuf::new(),
            connected: false,
            running: false,
        };
        let enter = KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE);
        for command in [
            "status",
            "user\u{2003}passwd  sensor  first-secret",
            "user add sensor2 second-secret",
            "set bridge_pass third-secret with spaces",
        ] {
            state.console_input = command.into();
            handle_console_key(enter, &mut state, &mut backend);
        }
        assert_eq!(state.console_history, ["status"]);
        assert!(state.settings.users.iter().all(BrokerUser::has_password));
        assert_eq!(state.settings.bridge.password, "third-secret with spaces");
        assert!(state
            .console_lines
            .iter()
            .all(|line| !line.contains("-secret")));
        assert!(state
            .console_lines
            .iter()
            .any(|line| line.contains("> set bridge_pass ********")));
    }
}
