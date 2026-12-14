//! Users and ACL management tab.

use crossterm::event::KeyCode;
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::Style;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, List, ListItem, Paragraph, Wrap};
use ratatui::Frame;

use crate::config::generate_device_key;
use crate::file_picker::FilePickerState;
use crate::i18n::message;

use super::super::{BrokerBackend, EditTarget, MouseAction, TuiState, THEME};

pub(in crate::tui) fn handle_users_key(
    code: KeyCode,
    state: &mut TuiState,
    backend: &BrokerBackend,
) {
    let len = state.settings.users.len();
    match code {
        KeyCode::Up | KeyCode::Char('k') => state.user_idx = state.user_idx.saturating_sub(1),
        KeyCode::Down | KeyCode::Char('j') => {
            if state.user_idx + 1 < len {
                state.user_idx += 1;
            }
        }
        KeyCode::Char('a') => state.editing = Some((EditTarget::NewUser, String::new())),
        KeyCode::Char('i') => {
            state.file_picker = Some(FilePickerState::open(EditTarget::ImportUsers, "", false));
        }
        KeyCode::Char('g') if len > 0 => {
            let key = generate_device_key();
            let user = &mut state.settings.users[state.user_idx];
            if let Err(e) = user.set_password(&key) {
                let text = &state.lang.console_text;
                state.report_action(text.diagnostic(&text.password_hash_failed, e));
                return;
            }
            let notice = format!("{} [{}]", state.lang.status_key_copied, user.username);
            state.sync_edit(backend, notice);
            crate::tui::copy_to_terminal_clipboard(&key);
            state.status_line.push_str(": ");
            state.status_line.push_str(&key);
        }
        KeyCode::Char('e') | KeyCode::Enter if len > 0 => {
            let name = state.settings.users[state.user_idx].username.clone();
            state.editing = Some((EditTarget::RenameUser(state.user_idx), name));
        }
        KeyCode::Char('p') if len > 0 => {
            state.editing = Some((EditTarget::UserPassword(state.user_idx), String::new()));
        }
        KeyCode::Char(' ') if len > 0 => {
            let user = &mut state.settings.users[state.user_idx];
            user.enabled = !user.enabled;
            let value = if user.enabled {
                &state.lang.users_active
            } else {
                &state.lang.users_disabled
            };
            let setting = format!(
                "{}: {} = {value}",
                user.username,
                state.lang.users_field_status.trim()
            );
            state.report_setting_edit(setting);
        }
        KeyCode::Char('r') if len > 0 => {
            let user = &mut state.settings.users[state.user_idx];
            user.can_read = !user.can_read;
            let value = if user.can_read {
                &state.lang.users_allowed
            } else {
                &state.lang.users_denied
            };
            let setting = format!(
                "{}: {} = {value}",
                user.username,
                state.lang.users_field_read.trim()
            );
            state.report_setting_edit(setting);
        }
        KeyCode::Char('w') if len > 0 => {
            let user = &mut state.settings.users[state.user_idx];
            user.can_write = !user.can_write;
            let value = if user.can_write {
                &state.lang.users_allowed
            } else {
                &state.lang.users_denied
            };
            let setting = format!(
                "{}: {} = {value}",
                user.username,
                state.lang.users_field_write.trim()
            );
            state.report_setting_edit(setting);
        }
        KeyCode::Char('d') if len > 0 => {
            let removed = state.settings.users.remove(state.user_idx);
            if state.user_idx >= state.settings.users.len() && state.user_idx > 0 {
                state.user_idx -= 1;
            }
            state.dirty = true;
            state.report_action(message(
                &state.lang.console_text.user_deleted,
                &removed.username,
            ));
        }
        _ => {}
    }
}

pub(in crate::tui) fn draw_users_tab(f: &mut Frame, state: &mut TuiState, area: Rect) {
    let cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(55), Constraint::Percentage(45)])
        .split(area);
    let l = &state.lang;

    let mut items: Vec<ListItem> = state
        .settings
        .users
        .iter()
        .enumerate()
        .map(|(idx, u)| {
            let selected = idx == state.user_idx;
            let bg = if selected {
                THEME.bg_selected
            } else {
                THEME.bg
            };
            let enabled = if u.enabled {
                &state.lang.on_label
            } else {
                &state.lang.off_label
            };
            let read = if u.can_read { "R" } else { "-" };
            let write = if u.can_write { "W" } else { "-" };
            let pwd = if !u.has_password() {
                l.users_no_password.as_str()
            } else {
                l.users_has_password.as_str()
            };
            let prefix = if selected { "▸ " } else { "  " };
            ListItem::new(Line::from(vec![
                Span::styled(
                    format!("{prefix}{:<20} ", u.username),
                    Style::default().fg(if selected {
                        THEME.highlight
                    } else {
                        THEME.text_light
                    }),
                ),
                Span::styled(
                    format!("[{enabled}] [{read}{write}] "),
                    Style::default().fg(THEME.text_main),
                ),
                Span::styled(pwd, Style::default().fg(THEME.text_dim)),
            ]))
            .style(Style::default().bg(bg))
        })
        .collect();

    if items.is_empty() {
        items.push(ListItem::new(Line::from(Span::styled(
            l.users_empty.as_str(),
            Style::default().fg(THEME.text_dim),
        ))));
    }

    if let Some((target, buf)) = &state.editing {
        let prompt = match target {
            EditTarget::NewUser => format!("{}: [{buf}_]", l.users_prompt_new),
            EditTarget::RenameUser(_) => format!("{}: [{buf}_]", l.users_prompt_rename),
            EditTarget::UserPassword(_) => {
                format!("{}: [{}_]", l.users_prompt_password, "*".repeat(buf.len()))
            }
            _ => String::new(),
        };
        if !prompt.is_empty() {
            items.push(
                ListItem::new(Line::from(Span::styled(
                    prompt,
                    Style::default().fg(THEME.highlight),
                )))
                .style(Style::default().bg(THEME.bg_editing)),
            );
        }
    }

    let left_block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(THEME.border_active))
        .style(Style::default().bg(THEME.bg))
        .title(format!(
            "{}({}) ",
            l.users_title,
            state.settings.users.len()
        ));
    f.render_widget(List::new(items).block(left_block), cols[0]);

    let mut details = Vec::new();
    details.push(Line::from(Span::styled(
        format!(
            "{}: {}",
            l.users_auth_mode,
            if state.settings.require_auth {
                &l.users_auth_req
            } else {
                &l.users_auth_anon
            }
        ),
        Style::default().fg(THEME.text_light),
    )));
    details.push(Line::from(""));

    if let Some(u) = state.settings.users.get(state.user_idx) {
        let perm = match (u.can_read, u.can_write) {
            (true, true) => "readwrite",
            (true, false) => "read",
            (false, true) => "write",
            (false, false) => "deny",
        };
        details.push(Line::from(Span::styled(
            format!("{:<14}: {}", l.users_field_login, u.username),
            Style::default().fg(THEME.highlight),
        )));
        details.push(Line::from(Span::styled(
            format!(
                "{:<14}: {}",
                l.users_field_status,
                if u.enabled {
                    &l.users_active
                } else {
                    &l.users_disabled
                }
            ),
            Style::default().fg(THEME.text_light),
        )));
        details.push(Line::from(Span::styled(
            format!(
                "{:<14}: {}",
                l.users_field_read,
                if u.can_read {
                    &l.users_allowed
                } else {
                    &l.users_denied
                }
            ),
            Style::default().fg(THEME.text_main),
        )));
        details.push(Line::from(Span::styled(
            format!(
                "{:<14}: {}",
                l.users_field_write,
                if u.can_write {
                    &l.users_allowed
                } else {
                    &l.users_denied
                }
            ),
            Style::default().fg(THEME.text_main),
        )));
        details.push(Line::from(Span::styled(
            format!(
                "{:<14}: {}",
                l.users_field_password,
                if !u.has_password() {
                    &l.users_pwd_missing
                } else {
                    &l.users_pwd_argon2
                }
            ),
            Style::default().fg(THEME.text_light),
        )));
        details.push(Line::from(""));
        details.push(Line::from(Span::styled(
            l.users_acl_rules.as_str(),
            Style::default().fg(THEME.text_dim),
        )));
        if u.enabled {
            let acl_name = u.username.split_whitespace().collect::<Vec<_>>().join("_");
            details.push(Line::from(Span::styled(
                format!("   user {acl_name} topic # permission {perm}"),
                Style::default().fg(THEME.text_light),
            )));
            if u.can_read {
                details.push(Line::from(Span::styled(
                    format!("   user {acl_name} topic $SYS/# permission read"),
                    Style::default().fg(THEME.text_light),
                )));
            }
        } else {
            details.push(Line::from(Span::styled(
                l.users_acl_disabled.as_str(),
                Style::default().fg(THEME.text_dim),
            )));
        }
    } else {
        details.push(Line::from(Span::styled(
            l.users_select_hint.as_str(),
            Style::default().fg(THEME.text_dim),
        )));
    }

    details.push(Line::from(""));
    let mut key_items: Vec<String> = Vec::new();
    for raw in [l.users_keys_1.as_str(), l.users_keys_2.as_str()] {
        let body = raw.split_once(':').map(|(_, rest)| rest).unwrap_or(raw);
        for part in body.split('|') {
            let trimmed = part.trim();
            if !trimmed.is_empty() {
                key_items.push(trimmed.to_string());
            }
        }
    }
    for pair in key_items.chunks(2) {
        let left = pair[0].as_str();
        let right = pair.get(1).map(String::as_str).unwrap_or("");
        details.push(Line::from(vec![
            Span::styled(
                format!(" {:<18}", left),
                Style::default().fg(THEME.text_main),
            ),
            Span::styled(
                if right.is_empty() {
                    String::new()
                } else {
                    format!("│ {right}")
                },
                Style::default().fg(THEME.text_dim),
            ),
        ]));
    }
    details.push(Line::from(""));
    details.push(Line::from(Span::styled(
        l.users_hint_import.as_str(),
        Style::default().fg(THEME.text_dim),
    )));
    details.push(Line::from(Span::styled(
        l.users_hint_merge.as_str(),
        Style::default().fg(THEME.text_dim),
    )));
    details.push(Line::from(Span::styled(
        l.users_hint_clipboard.as_str(),
        Style::default().fg(THEME.text_dim),
    )));

    let right_block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(THEME.border))
        .style(Style::default().bg(THEME.bg))
        .title(l.user_details_title.as_str());
    f.render_widget(
        Paragraph::new(details)
            .block(right_block)
            .wrap(Wrap { trim: false }),
        cols[1],
    );

    let visible_users = cols[0].height.saturating_sub(2) as usize;
    let list_x = cols[0].x.saturating_add(1);
    let list_w = cols[0].width.saturating_sub(2);
    for idx in 0..state.settings.users.len().min(visible_users) {
        state.add_click_target(
            Rect::new(list_x, cols[0].y + 1 + idx as u16, list_w, 1),
            MouseAction::SelectUser(idx),
        );
    }
}
