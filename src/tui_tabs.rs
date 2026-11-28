use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::Style;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, List, ListItem, Paragraph, Sparkline, Wrap};
use ratatui::Frame;

use crate::config::{
    generate_device_key, import_users_from_file, BrokerBindMode, BrokerBridgeProto, BrokerUser,
    StandaloneBrokerConfig,
};
use crate::file_picker::FilePickerState;
use crate::i18n::LangPack;
use crate::tui::{
    format_bytes, format_uptime, BrokerBackend, EditTarget, MouseAction, TuiState, THEME,
};

#[derive(Clone, Copy)]
enum ServerItemKind {
    Section,
    Action(usize),
}

// 5 заголовков секций + 34 настройки = 39 строк, сгруппированных по смыслу.
const SERVER_ITEMS: [ServerItemKind; 39] = [
    ServerItemKind::Section, // Управление и конфиг
    ServerItemKind::Action(0),
    ServerItemKind::Action(1),
    ServerItemKind::Action(2),
    ServerItemKind::Action(3),
    ServerItemKind::Action(4),
    ServerItemKind::Action(32), // Язык
    ServerItemKind::Action(33), // Внешний языковой пакет JSON
    ServerItemKind::Section, // Сеть и WebSocket
    ServerItemKind::Action(5),
    ServerItemKind::Action(6),
    ServerItemKind::Action(7),
    ServerItemKind::Action(8),
    ServerItemKind::Action(9),
    ServerItemKind::Action(10),
    ServerItemKind::Section, // Доступ и хранение
    ServerItemKind::Action(11),
    ServerItemKind::Action(12),
    ServerItemKind::Action(13),
    ServerItemKind::Section, // TLS (MQTTS)
    ServerItemKind::Action(14),
    ServerItemKind::Action(15),
    ServerItemKind::Action(16),
    ServerItemKind::Action(17),
    ServerItemKind::Action(18),
    ServerItemKind::Action(19),
    ServerItemKind::Action(20),
    ServerItemKind::Section, // Мост (Bridge)
    ServerItemKind::Action(21),
    ServerItemKind::Action(22),
    ServerItemKind::Action(23),
    ServerItemKind::Action(24),
    ServerItemKind::Action(25),
    ServerItemKind::Action(26),
    ServerItemKind::Action(27),
    ServerItemKind::Action(28),
    ServerItemKind::Action(29),
    ServerItemKind::Action(30),
    ServerItemKind::Action(31),
];

fn move_server_row(cur: usize, delta: isize) -> usize {
    let mut idx = cur as isize + delta;
    while idx >= 0 && (idx as usize) < SERVER_ITEMS.len() {
        if matches!(SERVER_ITEMS[idx as usize], ServerItemKind::Action(_)) {
            return idx as usize;
        }
        idx += if delta >= 0 { 1 } else { -1 };
    }
    cur
}

// ============================================================================
// Вкладка 1: Настройки брокера (ВСЕ, сгруппированные по секциям)
// ============================================================================

pub(super) fn handle_server_key(
    code: KeyCode,
    state: &mut TuiState,
    backend: &mut BrokerBackend,
) {
    match code {
        KeyCode::Up | KeyCode::Char('k') => {
            state.server_row = move_server_row(state.server_row, -1);
            state.server_list_state.select(Some(state.server_row));
        }
        KeyCode::Down | KeyCode::Char('j') => {
            state.server_row = move_server_row(state.server_row, 1);
            state.server_list_state.select(Some(state.server_row));
        }
        KeyCode::PageUp => {
            for _ in 0..6 {
                state.server_row = move_server_row(state.server_row, -1);
            }
            state.server_list_state.select(Some(state.server_row));
        }
        KeyCode::PageDown => {
            for _ in 0..6 {
                state.server_row = move_server_row(state.server_row, 1);
            }
            state.server_list_state.select(Some(state.server_row));
        }
        KeyCode::Char('e') => {
            if let Some(ServerItemKind::Action(act)) = SERVER_ITEMS.get(state.server_row).copied() {
                edit_server_action_inline(state, act);
            }
        }
        KeyCode::Enter | KeyCode::Char(' ') => activate_server_row(state, backend),
        _ => {}
    }
}

fn edit_server_action_inline(state: &mut TuiState, act: usize) {
    match act {
        13 => {
            state.editing = Some((
                EditTarget::StorageDir,
                state.settings.storage_dir.clone().unwrap_or_default(),
            ))
        }
        16 => state.editing = Some((EditTarget::TlsCert, state.settings.tls.certfile.clone())),
        17 => state.editing = Some((EditTarget::TlsKey, state.settings.tls.keyfile.clone())),
        18 => state.editing = Some((EditTarget::TlsCa, state.settings.tls.cacertfile.clone())),
        23 => state.editing = Some((EditTarget::BridgeCa, state.settings.bridge.ca_certfile.clone())),
        _ => {}
    }
}

pub(super) fn activate_server_row(state: &mut TuiState, backend: &mut BrokerBackend) {
    let Some(ServerItemKind::Action(action_id)) = SERVER_ITEMS.get(state.server_row).copied() else {
        return;
    };
    match action_id {
        0 => state.start_broker(backend),
        1 => state.stop_broker(backend),
        2 => state.restart_broker(backend),
        3 => state.save_config(backend),
        4 => {
            let users = state.settings.users.clone();
            let lang = state.settings.language.clone();
            state.settings = StandaloneBrokerConfig::default();
            state.settings.users = users;
            state.settings.language = lang;
            state.dirty = true;
            let _ = backend.sync_settings(&state.settings);
            state.status_line = state.lang.status_defaults.clone();
        }
        5 => {
            state.settings.bind_mode = match state.settings.bind_mode {
                BrokerBindMode::LocalOnly => BrokerBindMode::LocalNetwork,
                BrokerBindMode::LocalNetwork => BrokerBindMode::LocalOnly,
            };
            state.dirty = true;
        }
        6 => state.editing = Some((EditTarget::MqttPort, state.settings.mqtt_port.to_string())),
        7 => {
            state.settings.websocket_enabled = !state.settings.websocket_enabled;
            state.dirty = true;
        }
        8 => state.editing = Some((EditTarget::WsPort, state.settings.websocket_port.to_string())),
        9 => {
            state.settings.websocket_tls_enabled = !state.settings.websocket_tls_enabled;
            state.dirty = true;
        }
        10 => {
            state.editing = Some((
                EditTarget::WssPort,
                state.settings.websocket_tls_port.to_string(),
            ))
        }
        11 => {
            state.settings.require_auth = !state.settings.require_auth;
            state.dirty = true;
        }
        12 => {
            state.settings.persist_retained = !state.settings.persist_retained;
            state.dirty = true;
        }
        13 => {
            let init = state.settings.storage_dir.clone().unwrap_or_default();
            state.file_picker = Some(FilePickerState::open(EditTarget::StorageDir, &init, true));
        }
        14 => {
            state.settings.tls.enabled = !state.settings.tls.enabled;
            state.dirty = true;
        }
        15 => state.editing = Some((EditTarget::TlsPort, state.settings.tls.port.to_string())),
        16 => {
            state.file_picker = Some(FilePickerState::open(
                EditTarget::TlsCert,
                &state.settings.tls.certfile,
                false,
            ));
        }
        17 => {
            state.file_picker = Some(FilePickerState::open(
                EditTarget::TlsKey,
                &state.settings.tls.keyfile,
                false,
            ));
        }
        18 => {
            state.file_picker = Some(FilePickerState::open(
                EditTarget::TlsCa,
                &state.settings.tls.cacertfile,
                false,
            ));
        }
        19 => {
            state.settings.tls.verify_peer = !state.settings.tls.verify_peer;
            state.dirty = true;
        }
        20 => {
            state.settings.tls.fail_if_no_peer_cert = !state.settings.tls.fail_if_no_peer_cert;
            state.dirty = true;
        }
        21 => {
            state.settings.bridge.enabled = !state.settings.bridge.enabled;
            state.dirty = true;
        }
        22 => {
            state.settings.bridge.use_tls = !state.settings.bridge.use_tls;
            state.dirty = true;
        }
        23 => {
            state.file_picker = Some(FilePickerState::open(
                EditTarget::BridgeCa,
                &state.settings.bridge.ca_certfile,
                false,
            ));
        }
        24 => state.editing = Some((EditTarget::BridgeHost, state.settings.bridge.host.clone())),
        25 => {
            state.editing = Some((
                EditTarget::BridgePort,
                state.settings.bridge.port.to_string(),
            ))
        }
        26 => {
            state.settings.bridge.proto = match state.settings.bridge.proto {
                BrokerBridgeProto::Mqtt311 => BrokerBridgeProto::Mqtt5,
                BrokerBridgeProto::Mqtt5 => BrokerBridgeProto::Mqtt311,
            };
            state.dirty = true;
        }
        27 => {
            state.editing = Some((
                EditTarget::BridgeClientId,
                state.settings.bridge.client_id.clone(),
            ))
        }
        28 => {
            state.editing = Some((
                EditTarget::BridgeUsername,
                state.settings.bridge.username.clone(),
            ))
        }
        29 => {
            state.editing = Some((
                EditTarget::BridgePassword,
                state.settings.bridge.password.clone(),
            ))
        }
        30 => {
            state.editing = Some((
                EditTarget::BridgeForwardTopic,
                state.settings.bridge.forward_topic.clone(),
            ))
        }
        31 => {
            state.editing = Some((
                EditTarget::BridgeSubTopic,
                state.settings.bridge.subscription_topic.clone(),
            ))
        }
        32 => {
            let codes = LangPack::supported_codes();
            let cur_idx = codes
                .iter()
                .position(|c| c.eq_ignore_ascii_case(state.settings.language.trim()))
                .unwrap_or(codes.len() - 1);
            let next_code = codes[(cur_idx + 1) % codes.len()];
            if let Ok(pack) = LangPack::load(next_code) {
                state.lang = pack;
                state.settings.language = next_code.to_string();
                state.dirty = true;
                let _ = backend.sync_settings(&state.settings);
                state.status_line = format!("Language: {next_code}");
            }
        }
        33 => {
            state.file_picker = Some(FilePickerState::open(
                EditTarget::LanguageFile,
                &state.settings.language,
                false,
            ));
        }
        _ => {}
    }
}

pub(super) fn apply_path_choice(state: &mut TuiState, target: EditTarget, path: String) {
    match target {
        EditTarget::StorageDir => {
            state.settings.storage_dir = (!path.trim().is_empty()).then_some(path);
            state.dirty = true;
        }
        EditTarget::TlsCert => {
            state.settings.tls.certfile = path;
            state.dirty = true;
        }
        EditTarget::TlsKey => {
            state.settings.tls.keyfile = path;
            state.dirty = true;
        }
        EditTarget::TlsCa => {
            state.settings.tls.cacertfile = path;
            state.dirty = true;
        }
        EditTarget::BridgeCa => {
            state.settings.bridge.ca_certfile = path;
            state.dirty = true;
        }
        EditTarget::ImportUsers => match import_users_from_file(std::path::Path::new(&path), &mut state.settings.users) {
            Ok(count) => {
                state.dirty = true;
                state.status_line = format!("Импортировано пользователей: {count}");
            }
            Err(e) => state.status_line = e,
        },
        EditTarget::LanguageFile => match LangPack::load(&path) {
            Ok(pack) => {
                state.lang = pack;
                state.settings.language = path;
                state.dirty = true;
                state.status_line = "Языковой пакет загружен".to_string();
            }
            Err(e) => state.status_line = e,
        },
        _ => {}
    }
}

pub(super) fn draw_server_tab(
    f: &mut Frame,
    state: &mut TuiState,
    backend: &mut BrokerBackend,
    area: Rect,
) {
    let is_running = backend.is_running();
    let s = &state.settings;
    let l = &state.lang;
    let bind_str = match s.bind_mode {
        BrokerBindMode::LocalOnly => l.bind_local_only.clone(),
        BrokerBindMode::LocalNetwork => l.bind_local_network.clone(),
    };
    let proto_str = match s.bridge.proto {
        BrokerBridgeProto::Mqtt311 => "MQTT 3.1.1",
        BrokerBridgeProto::Mqtt5 => "MQTT 5.0",
    };

    enum Row<'a> {
        Section(&'a str),
        Field(&'a str, String, Option<EditTarget>, bool),
    }

    let rows: Vec<Row<'_>> = vec![
        Row::Section(&l.sec_control),
        Row::Field(
            &l.row_start,
            if is_running {
                l.row_start_running.clone()
            } else {
                l.row_start_hint.clone()
            },
            None,
            false,
        ),
        Row::Field(&l.row_stop, l.row_stop_hint.clone(), None, false),
        Row::Field(&l.row_restart, l.row_restart_hint.clone(), None, false),
        Row::Field(&l.row_save, state.config_path.display().to_string(), None, false),
        Row::Field(&l.row_reset, l.row_reset_hint.clone(), None, false),
        Row::Field(
            &l.row_language,
            format!("{} ({})", s.language, LangPack::supported_codes().join("/")),
            None,
            false,
        ),
        Row::Field(
            &l.row_language_file,
            if LangPack::supported_codes()
                .iter()
                .any(|c| c.eq_ignore_ascii_case(s.language.trim()))
            {
                "—".to_string()
            } else {
                s.language.clone()
            },
            Some(EditTarget::LanguageFile),
            true,
        ),
        Row::Section(&l.sec_network),
        Row::Field(&l.row_bind, bind_str, None, false),
        Row::Field(&l.row_mqtt_port, s.mqtt_port.to_string(), Some(EditTarget::MqttPort), false),
        Row::Field(&l.row_ws_enabled, toggle_str(l, s.websocket_enabled), None, false),
        Row::Field(&l.row_ws_port, s.websocket_port.to_string(), Some(EditTarget::WsPort), false),
        Row::Field(&l.row_wss_enabled, toggle_str(l, s.websocket_tls_enabled), None, false),
        Row::Field(&l.row_wss_port, s.websocket_tls_port.to_string(), Some(EditTarget::WssPort), false),
        Row::Section(&l.sec_access),
        Row::Field(
            &l.row_require_auth,
            if s.require_auth {
                l.auth_required_val.clone()
            } else {
                l.auth_anonymous_val.clone()
            },
            None,
            false,
        ),
        Row::Field(&l.row_persist_retained, toggle_str(l, s.persist_retained), None, false),
        Row::Field(
            &l.row_storage_dir,
            display_or_dash(s.storage_dir.as_deref().unwrap_or("")),
            Some(EditTarget::StorageDir),
            true,
        ),
        Row::Section(&l.sec_tls),
        Row::Field(&l.row_tls_enabled, toggle_str(l, s.tls.enabled), None, false),
        Row::Field(&l.row_tls_port, s.tls.port.to_string(), Some(EditTarget::TlsPort), false),
        Row::Field(&l.row_tls_cert, display_or_dash(&s.tls.certfile), Some(EditTarget::TlsCert), true),
        Row::Field(&l.row_tls_key, display_or_dash(&s.tls.keyfile), Some(EditTarget::TlsKey), true),
        Row::Field(&l.row_tls_ca, display_or_dash(&s.tls.cacertfile), Some(EditTarget::TlsCa), true),
        Row::Field(&l.row_tls_verify_peer, toggle_str(l, s.tls.verify_peer), None, false),
        Row::Field(&l.row_tls_fail_no_peer, toggle_str(l, s.tls.fail_if_no_peer_cert), None, false),
        Row::Section(&l.sec_bridge),
        Row::Field(&l.row_bridge_enabled, toggle_str(l, s.bridge.enabled), None, false),
        Row::Field(&l.row_bridge_tls, toggle_str(l, s.bridge.use_tls), None, false),
        Row::Field(&l.row_bridge_ca, display_or_dash(&s.bridge.ca_certfile), Some(EditTarget::BridgeCa), true),
        Row::Field(&l.row_bridge_host, display_or_dash(&s.bridge.host), Some(EditTarget::BridgeHost), false),
        Row::Field(&l.row_bridge_port, s.bridge.port.to_string(), Some(EditTarget::BridgePort), false),
        Row::Field(&l.row_bridge_proto, proto_str.to_string(), None, false),
        Row::Field(&l.row_bridge_client_id, display_or_dash(&s.bridge.client_id), Some(EditTarget::BridgeClientId), false),
        Row::Field(&l.row_bridge_username, display_or_dash(&s.bridge.username), Some(EditTarget::BridgeUsername), false),
        Row::Field(
            &l.row_bridge_password,
            if s.bridge.password.is_empty() {
                "—".to_string()
            } else {
                "********".to_string()
            },
            Some(EditTarget::BridgePassword),
            false,
        ),
        Row::Field(&l.row_bridge_fwd_topic, display_or_dash(&s.bridge.forward_topic), Some(EditTarget::BridgeForwardTopic), false),
        Row::Field(&l.row_bridge_sub_topic, display_or_dash(&s.bridge.subscription_topic), Some(EditTarget::BridgeSubTopic), false),
    ];

    let items: Vec<ListItem> = rows
        .into_iter()
        .enumerate()
        .map(|(idx, row)| match row {
            Row::Section(title) => ListItem::new(Line::from(Span::styled(
                format!(" {title}"),
                Style::default().fg(THEME.text_dim),
            )))
            .style(Style::default().bg(THEME.bg)),
            Row::Field(label, val, edit_target, has_browse) => {
                let selected = idx == state.server_row;
                let editing_val = state
                    .editing
                    .as_ref()
                    .and_then(|(t, buf)| (Some(*t) == edit_target).then_some(buf.as_str()));
                let shown_val = editing_val.unwrap_or(&val);
                let bg = if editing_val.is_some() {
                    THEME.bg_editing
                } else if selected {
                    THEME.bg_selected
                } else {
                    THEME.bg
                };
                let prefix = if selected { "▸ " } else { "  " };
                let mut spans = vec![
                    Span::styled(
                        format!("{prefix}{label:<34}"),
                        Style::default().fg(if selected { THEME.highlight } else { THEME.text_main }),
                    ),
                    Span::styled(
                        if editing_val.is_some() {
                            format!("[{shown_val}_]")
                        } else {
                            shown_val.to_string()
                        },
                        Style::default().fg(THEME.text_light),
                    ),
                ];
                if has_browse && editing_val.is_none() {
                    spans.push(Span::styled(
                        format!("  {}", l.browse_badge),
                        Style::default().fg(THEME.highlight),
                    ));
                }
                ListItem::new(Line::from(spans)).style(Style::default().bg(bg))
            }
        })
        .collect();

    let block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(THEME.border_active))
        .style(Style::default().bg(THEME.bg))
        .title(l.settings_title.as_str());
    f.render_stateful_widget(List::new(items).block(block), area, &mut state.server_list_state);

    let offset = state.server_list_state.offset();
    let visible_rows = area.height.saturating_sub(2) as usize;
    let inner_x = area.x.saturating_add(1);
    let inner_w = area.width.saturating_sub(2);
    for vis_idx in 0..visible_rows {
        let row_idx = offset + vis_idx;
        if row_idx >= SERVER_ITEMS.len() {
            break;
        }
        if matches!(SERVER_ITEMS[row_idx], ServerItemKind::Action(_)) {
            state.add_click_target(
                Rect::new(inner_x, area.y + 1 + vis_idx as u16, inner_w, 1),
                MouseAction::ServerRow(row_idx),
            );
        }
    }
}

// ============================================================================
// Вкладка 2: Настройка юзеров (полное управление + ACL)
// ============================================================================

pub(super) fn handle_users_key(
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
            if let Err(e) = state.settings.users[state.user_idx].set_password(&key) {
                state.status_line = e;
            } else {
                let name = state.settings.users[state.user_idx].username.clone();
                state.dirty = true;
                let _ = backend.sync_settings(&state.settings);
                crate::tui::copy_to_terminal_clipboard(&key);
                let msg = format!("Ключ для {name} (скопирован в буфер): {key}");
                backend.push_log(msg.clone());
                state.status_line = msg;
            }
        }
        KeyCode::Char('e') | KeyCode::Enter if len > 0 => {
            let name = state.settings.users[state.user_idx].username.clone();
            state.editing = Some((EditTarget::RenameUser(state.user_idx), name));
        }
        KeyCode::Char('p') if len > 0 => {
            state.editing = Some((EditTarget::UserPassword(state.user_idx), String::new()));
        }
        KeyCode::Char(' ') if len > 0 => {
            state.settings.users[state.user_idx].enabled =
                !state.settings.users[state.user_idx].enabled;
            state.dirty = true;
        }
        KeyCode::Char('r') if len > 0 => {
            state.settings.users[state.user_idx].can_read =
                !state.settings.users[state.user_idx].can_read;
            state.dirty = true;
        }
        KeyCode::Char('w') if len > 0 => {
            state.settings.users[state.user_idx].can_write =
                !state.settings.users[state.user_idx].can_write;
            state.dirty = true;
        }
        KeyCode::Char('d') if len > 0 => {
            let removed = state.settings.users.remove(state.user_idx);
            if state.user_idx >= state.settings.users.len() && state.user_idx > 0 {
                state.user_idx -= 1;
            }
            state.dirty = true;
            state.status_line = format!("{}: {}", state.lang.users_deleted, removed.username);
        }
        _ => {}
    }
}

pub(super) fn draw_users_tab(f: &mut Frame, state: &mut TuiState, area: Rect) {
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
            let bg = if selected { THEME.bg_selected } else { THEME.bg };
            let enabled = if u.enabled { "ON " } else { "OFF" };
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
                    Style::default().fg(if selected { THEME.highlight } else { THEME.text_light }),
                ),
                Span::styled(format!("[{enabled}] [{read}{write}] "), Style::default().fg(THEME.text_main)),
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
        .title(format!("{}({}) ", l.users_title, state.settings.users.len()));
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
                if u.enabled { &l.users_active } else { &l.users_disabled }
            ),
            Style::default().fg(THEME.text_light),
        )));
        details.push(Line::from(Span::styled(
            format!(
                "{:<14}: {}",
                l.users_field_read,
                if u.can_read { &l.users_allowed } else { &l.users_denied }
            ),
            Style::default().fg(THEME.text_main),
        )));
        details.push(Line::from(Span::styled(
            format!(
                "{:<14}: {}",
                l.users_field_write,
                if u.can_write { &l.users_allowed } else { &l.users_denied }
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
            Span::styled(format!(" {:<18}", left), Style::default().fg(THEME.text_main)),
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
        " Импорт ('i'): файл вида user:pass[:rw|r|w|deny] или JSON.",
        Style::default().fg(THEME.text_dim),
    )));
    details.push(Line::from(Span::styled(
        " Существующие юзеры НЕ затираются (обновляются по логину).",
        Style::default().fg(THEME.text_dim),
    )));
    details.push(Line::from(Span::styled(
        " Буфер: вставка Shift+Insert | выделение в терминале Shift+мышь.",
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

// ============================================================================
// Вкладка 3: ВСЯ системная информация брокеров
// ============================================================================

pub(super) fn handle_sysinfo_key(code: KeyCode, state: &mut TuiState) {
    match code {
        KeyCode::Up | KeyCode::Char('k') => state.sysinfo_scroll = state.sysinfo_scroll.saturating_sub(1),
        KeyCode::Down | KeyCode::Char('j') => state.sysinfo_scroll = state.sysinfo_scroll.saturating_add(1),
        _ => {}
    }
}

pub(super) fn draw_sysinfo_tab(
    f: &mut Frame,
    state: &TuiState,
    backend: &mut BrokerBackend,
    area: Rect,
) {
    let v_split = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Min(12), Constraint::Length(6)])
        .split(area);

    let cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(50), Constraint::Percentage(50)])
        .split(v_split[0]);

    let is_running = backend.is_running();
    let s = &state.settings;
    let l = &state.lang;
    let m = &state.metrics;
    let bind_ip = match s.bind_mode {
        BrokerBindMode::LocalOnly => "127.0.0.1",
        BrokerBindMode::LocalNetwork => "0.0.0.0",
    };
    let active_users = s.users.iter().filter(|u| u.enabled).count();
    let threads = std::thread::available_parallelism()
        .map(|n| n.get().to_string())
        .unwrap_or_else(|_| "?".to_string());

    let left_lines = vec![
        info_line(
            &l.sys_status,
            if is_running {
                &l.status_running
            } else {
                &l.status_stopped
            },
        ),
        info_line(
            &l.sys_uptime,
            &format!(
                "брокер {} | процесс {} | ОС {}",
                format_uptime(m.broker_uptime_secs),
                format_uptime(m.process_uptime_secs),
                format_uptime(m.os_uptime_secs),
            ),
        ),
        info_line(&l.sys_tcp, &format!("{bind_ip}:{}", s.mqtt_port)),
        info_line(
            &l.sys_ws,
            &if s.websocket_enabled {
                format!("{bind_ip}:{}", s.websocket_port)
            } else {
                l.off_label.clone()
            },
        ),
        info_line(
            &l.sys_tls,
            &if s.tls.enabled {
                format!("{bind_ip}:{} (verify_peer={})", s.tls.port, s.tls.verify_peer)
            } else {
                l.off_label.clone()
            },
        ),
        info_line(
            &l.sys_wss,
            &if s.tls.enabled && s.websocket_tls_enabled {
                format!("{bind_ip}:{}", s.websocket_tls_port)
            } else {
                l.off_label.clone()
            },
        ),
        info_line(
            &l.sys_bridge,
            &if s.bridge.enabled && !s.bridge.host.trim().is_empty() {
                format!("{}:{} ({:?})", s.bridge.host, s.bridge.port, s.bridge.proto)
            } else {
                l.off_label.clone()
            },
        ),
        info_line(
            &l.sys_auth,
            if s.require_auth {
                &l.auth_required_val
            } else {
                &l.auth_anonymous_val
            },
        ),
        info_line(
            &l.sys_users,
            &format!(
                "{active_users} {} / {} {}",
                l.sys_users_fmt_active,
                s.users.len(),
                l.sys_users_fmt_total
            ),
        ),
        info_line(
            &l.sys_retained,
            if s.persist_retained {
                &l.sys_retained_on
            } else {
                &l.off_label
            },
        ),
        info_line(&l.sys_config_file, &state.config_path.display().to_string()),
        info_line(&l.sys_runtime_dir, &state.runtime_dir.display().to_string()),
    ];

    let right_lines = vec![
        info_line(&l.sys_clients_now, &m.clients_now.to_string()),
        info_line(&l.sys_clients_max, &m.clients_max.to_string()),
        info_line(&l.sys_clients_total, &m.clients_total.to_string()),
        info_line(&l.sys_msgs_rx, &m.msgs_in.to_string()),
        info_line(&l.sys_msgs_tx, &m.msgs_out.to_string()),
        info_line(&l.sys_pub_rx, &m.publish_in.to_string()),
        info_line(&l.sys_pub_tx, &m.publish_out.to_string()),
        info_line(
            &l.sys_msg_rate,
            &format!("↓ {:.1} msg/s  |  ↑ {:.1} msg/s", m.in_per_sec, m.out_per_sec),
        ),
        info_line(
            &l.sys_traffic_rate,
            &format!(
                "↓ {}/s  |  ↑ {}/s",
                format_bytes(m.bytes_in_per_sec as u64),
                format_bytes(m.bytes_out_per_sec as u64)
            ),
        ),
        info_line(
            &l.sys_traffic_total,
            &format!("↓ {}  |  ↑ {}", format_bytes(m.bytes_in), format_bytes(m.bytes_out)),
        ),
        info_line(&l.sys_pid, &std::process::id().to_string()),
        info_line(
            &l.sys_platform,
            &format!(
                "{}/{} ({threads} {})",
                std::env::consts::OS,
                std::env::consts::ARCH,
                l.sys_threads
            ),
        ),
        info_line(
            &l.sys_version,
            &format!("LocalBro v{} (by MQTT Control RS)", env!("CARGO_PKG_VERSION")),
        ),
    ];

    let scroll = state.sysinfo_scroll as u16;
    let left_block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(THEME.border_active))
        .style(Style::default().bg(THEME.bg))
        .title(l.sysinfo_left_title.as_str());
    f.render_widget(
        Paragraph::new(left_lines).block(left_block).scroll((scroll, 0)),
        cols[0],
    );

    let right_block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(THEME.border))
        .style(Style::default().bg(THEME.bg))
        .title(l.sysinfo_right_title.as_str());
    f.render_widget(
        Paragraph::new(right_lines).block(right_block).scroll((scroll, 0)),
        cols[1],
    );

    // Нижний блок: 3 лёгких Sparkline-графика (CPU, RAM, Сеть/Msg)
    let chart_cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Percentage(33),
            Constraint::Percentage(33),
            Constraint::Percentage(34),
        ])
        .split(v_split[1]);

    let cpu_block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(THEME.border))
        .style(Style::default().bg(THEME.bg))
        .title(format!(
            " CPU: {:.1}% (proc {:.1}%) ",
            m.sys_cpu_pct, m.proc_cpu_pct
        ));
    f.render_widget(
        Sparkline::default()
            .block(cpu_block)
            .data(&m.cpu_history)
            .max(100)
            .style(Style::default().fg(THEME.highlight)),
        chart_cols[0],
    );

    let ram_block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(THEME.border))
        .style(Style::default().bg(THEME.bg))
        .title(format!(
            " RAM: {}/{} MB (proc {} MB) ",
            m.ram_used_mb, m.ram_total_mb, m.proc_ram_mb
        ));
    f.render_widget(
        Sparkline::default()
            .block(ram_block)
            .data(&m.ram_history)
            .max(100)
            .style(Style::default().fg(THEME.text_main)),
        chart_cols[1],
    );

    let net_block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(THEME.border))
        .style(Style::default().bg(THEME.bg))
        .title(format!(
            " Трафик: {:.0} msg/s | {:.1} KB/s ",
            m.in_per_sec + m.out_per_sec,
            (m.bytes_in_per_sec + m.bytes_out_per_sec) / 1024.0
        ));
    f.render_widget(
        Sparkline::default()
            .block(net_block)
            .data(&m.msg_rate_history)
            .style(Style::default().fg(THEME.highlight)),
        chart_cols[2],
    );
}

fn info_line<'a>(label: &str, value: &str) -> Line<'a> {
    Line::from(vec![
        Span::styled(format!(" {label:<22}: "), Style::default().fg(THEME.text_main)),
        Span::styled(value.to_string(), Style::default().fg(THEME.text_light)),
    ])
}

// ============================================================================
// Вкладка 4: Консоль (сверху растущая строка ввода, снизу строки идут вниз)
// ============================================================================

pub(super) fn handle_console_key(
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
                state.console_history.push(cmd.clone());
                state.push_console(format!("> {cmd}"));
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

pub(super) fn draw_console_tab(f: &mut Frame, state: &TuiState, area: Rect) {
    let inner_width = area.width.saturating_sub(4).max(10) as usize;
    let prompt_text = format!("> {}_", state.console_input);
    let char_count = prompt_text.chars().count();
    let wrapped_lines = char_count.div_ceil(inner_width).max(1);
    let prompt_height = (wrapped_lines as u16 + 2).clamp(3, area.height.saturating_sub(4).max(3));

    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Length(prompt_height), Constraint::Min(3)])
        .split(area);

    // Сверху строка консоли — растёт вниз при длинном вводе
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

    // Новые строки сверху (сразу под строкой ввода), старые уходят вниз
    let out_height = chunks[1].height.saturating_sub(2).max(1) as usize;
    let max_scroll = state.console_lines.len().saturating_sub(out_height);
    let scroll = state.console_scroll.min(max_scroll);
    let out_lines: Vec<Line> = state
        .console_lines
        .iter()
        .rev()
        .skip(scroll)
        .take(out_height)
        .map(|l| Line::from(Span::styled(format!(" {l}"), Style::default().fg(THEME.text_light))))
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

// ============================================================================
// Вкладка 5: О программе
// ============================================================================

pub(super) fn draw_about_tab(f: &mut Frame, state: &TuiState, area: Rect) {
    let lines = vec![
        Line::from(""),
        Line::from(Span::styled(
            format!("  LocalBro (localbro) v{} — by MQTT Control RS", env!("CARGO_PKG_VERSION")),
            Style::default().fg(THEME.highlight),
        )),
        Line::from(""),
        Line::from(Span::styled(
            "  Автор:    Ksiw (stewhiki@gmail.com)",
            Style::default().fg(THEME.text_light),
        )),
        Line::from(Span::styled(
            "  Лицензия: Freeware с указанием авторства",
            Style::default().fg(THEME.text_light),
        )),
        Line::from(Span::styled(
            "  Сторонние компоненты: см. THIRD_PARTY_NOTICES.txt (MIT / Apache-2.0 / BSD / ISC)",
            Style::default().fg(THEME.text_dim),
        )),
        Line::from(Span::styled(
            "  Основной проект (ядро распределённой автоматизации): https://t.me/mqtt_control_rs",
            Style::default().fg(THEME.text_main),
        )),
        Line::from(""),
        Line::from(Span::styled(
            "  Быстрый standalone MQTT 5.0 / 3.1.1 брокер со встроенным TUI и консолью.",
            Style::default().fg(THEME.text_light),
        )),
        Line::from(""),
        Line::from(Span::styled(
            "  Возможности:",
            Style::default().fg(THEME.highlight),
        )),
        Line::from(Span::styled(
            "   • Протоколы: MQTT 3.1.1, MQTT 5.0, QoS 0/1/2, retained persistence",
            Style::default().fg(THEME.text_light),
        )),
        Line::from(Span::styled(
            "   • Транспорты: TCP, WebSocket (/mqtt), TLS (MQTTS), WSS, Bridge",
            Style::default().fg(THEME.text_light),
        )),
        Line::from(Span::styled(
            "   • Безопасность: Argon2id хэши, ACL на топики, генерация ключей mcb_..., импорт/экспорт",
            Style::default().fg(THEME.text_light),
        )),
        Line::from(Span::styled(
            "   • Фоновый режим: localbro --headless (демон) и localbro --attach (подключение TUI по сокету)",
            Style::default().fg(THEME.text_light),
        )),
        Line::from(Span::styled(
            "   • Архитектура: многопоточный асинхронный движок (Tokio) с CLI/pipe-управлением (localbro ctl)",
            Style::default().fg(THEME.text_light),
        )),
        Line::from(Span::styled(
            "   • Языки: ru, en, zh, es, de, fr + внешние JSON-пакеты (--export-lang / --lang)",
            Style::default().fg(THEME.text_light),
        )),
    ];

    let block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(THEME.border_active))
        .style(Style::default().bg(THEME.bg))
        .title(state.lang.about_title.as_str());
    f.render_widget(Paragraph::new(lines).block(block), area);
}

// ============================================================================
// Вкладка 6: Помощь
// ============================================================================

pub(super) fn handle_help_key(key: KeyCode, state: &mut TuiState) {
    match key {
        KeyCode::Up | KeyCode::Char('k') => state.help_scroll = state.help_scroll.saturating_sub(1),
        KeyCode::Down | KeyCode::Char('j') => {
            let max_scroll = state.lang.help_lines.len().saturating_sub(5);
            if state.help_scroll < max_scroll {
                state.help_scroll += 1;
            }
        }
        KeyCode::PageUp => state.help_scroll = state.help_scroll.saturating_sub(8),
        KeyCode::PageDown => {
            let max_scroll = state.lang.help_lines.len().saturating_sub(5);
            state.help_scroll = state.help_scroll.saturating_add(8).min(max_scroll);
        }
        _ => {}
    }
}

pub(super) fn draw_help_tab(f: &mut Frame, state: &TuiState, area: Rect) {
    let lines: Vec<Line> = state
        .lang
        .help_lines
        .iter()
        .map(|l| {
            let is_heading = l.chars().next().is_some_and(|c| c.is_ascii_digit());
            let style = if is_heading {
                Style::default().fg(THEME.highlight)
            } else {
                Style::default().fg(THEME.text_light)
            };
            Line::from(Span::styled(format!("  {l}"), style))
        })
        .collect();

    let block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(THEME.border))
        .style(Style::default().bg(THEME.bg))
        .title(state.lang.help_title.as_str());

    f.render_widget(
        Paragraph::new(lines)
            .block(block)
            .scroll((state.help_scroll as u16, 0))
            .wrap(Wrap { trim: false }),
        area,
    );
}

// ============================================================================
// Применение инлайн-редактирования полей
// ============================================================================

pub(super) fn apply_edit(
    state: &mut TuiState,
    backend: &BrokerBackend,
    target: EditTarget,
    value: String,
) {
    let trimmed = value.trim();
    match target {
        EditTarget::MqttPort => parse_port(trimmed, &mut state.settings.mqtt_port, &mut state.dirty, &mut state.status_line, &state.lang),
        EditTarget::WsPort => parse_port(trimmed, &mut state.settings.websocket_port, &mut state.dirty, &mut state.status_line, &state.lang),
        EditTarget::WssPort => parse_port(trimmed, &mut state.settings.websocket_tls_port, &mut state.dirty, &mut state.status_line, &state.lang),
        EditTarget::TlsPort => parse_port(trimmed, &mut state.settings.tls.port, &mut state.dirty, &mut state.status_line, &state.lang),
        EditTarget::BridgePort => parse_port(trimmed, &mut state.settings.bridge.port, &mut state.dirty, &mut state.status_line, &state.lang),
        EditTarget::StorageDir => {
            state.settings.storage_dir = (!trimmed.is_empty()).then(|| trimmed.to_string());
            state.dirty = true;
        }
        EditTarget::TlsCert => {
            state.settings.tls.certfile = trimmed.to_string();
            state.dirty = true;
        }
        EditTarget::TlsKey => {
            state.settings.tls.keyfile = trimmed.to_string();
            state.dirty = true;
        }
        EditTarget::TlsCa => {
            state.settings.tls.cacertfile = trimmed.to_string();
            state.dirty = true;
        }
        EditTarget::BridgeCa => {
            state.settings.bridge.ca_certfile = trimmed.to_string();
            state.dirty = true;
        }
        EditTarget::BridgeHost => {
            state.settings.bridge.host = trimmed.to_string();
            state.dirty = true;
        }
        EditTarget::BridgeClientId => {
            state.settings.bridge.client_id = trimmed.to_string();
            state.dirty = true;
        }
        EditTarget::BridgeUsername => {
            state.settings.bridge.username = trimmed.to_string();
            state.dirty = true;
        }
        EditTarget::BridgePassword => {
            state.settings.bridge.password = value;
            state.dirty = true;
        }
        EditTarget::BridgeForwardTopic => {
            state.settings.bridge.forward_topic = trimmed.to_string();
            state.dirty = true;
        }
        EditTarget::BridgeSubTopic => {
            state.settings.bridge.subscription_topic = trimmed.to_string();
            state.dirty = true;
        }
        EditTarget::NewUser => {
            if !trimmed.is_empty() {
                state.settings.users.push(BrokerUser {
                    username: trimmed.to_string(),
                    ..Default::default()
                });
                state.user_idx = state.settings.users.len() - 1;
                state.dirty = true;
                backend.push_log(format!("+user {trimmed}"));
            }
        }
        EditTarget::RenameUser(idx) => {
            if !trimmed.is_empty() {
                if let Some(user) = state.settings.users.get_mut(idx) {
                    user.username = trimmed.to_string();
                    state.dirty = true;
                }
            }
        }
        EditTarget::UserPassword(idx) => {
            if let Some(user) = state.settings.users.get_mut(idx) {
                match user.set_password(&value) {
                    Ok(()) => {
                        state.dirty = true;
                        state.status_line =
                            format!("{} {}", state.lang.users_password_updated, user.username);
                    }
                    Err(e) => state.status_line = e,
                }
            }
        }
        EditTarget::ImportUsers => apply_path_choice(state, EditTarget::ImportUsers, value),
        EditTarget::LanguageFile => apply_path_choice(state, EditTarget::LanguageFile, value),
    }
    let _ = backend.sync_settings(&state.settings);
}

fn parse_port(raw: &str, target: &mut u16, dirty: &mut bool, status: &mut String, lang: &LangPack) {
    match raw.parse::<u16>() {
        Ok(p) if p > 0 => {
            *target = p;
            *dirty = true;
        }
        _ => *status = lang.err_bad_port.clone(),
    }
}

fn toggle_str(lang: &LangPack, v: bool) -> String {
    if v {
        format!("[x] {}", lang.on_label)
    } else {
        format!("[ ] {}", lang.off_label)
    }
}

fn display_or_dash(s: &str) -> String {
    if s.trim().is_empty() {
        "—".to_string()
    } else {
        s.to_string()
    }
}
