//! Server settings tab: row definitions, key handling, and action activation.

use crossterm::event::KeyCode;

use crate::config::{BrokerBindMode, BrokerBridgeProto, StandaloneBrokerConfig};
use crate::file_picker::FilePickerState;
use crate::i18n::LangPack;

use super::super::{BrokerBackend, EditTarget, TuiState};
use super::helpers::toggle_str;

#[derive(Clone, Copy)]
pub(super) enum ServerItemKind {
    Section,
    Action(usize),
}

pub(super) const SERVER_ITEMS: &[ServerItemKind] = &[
    ServerItemKind::Section, // Control and config
    ServerItemKind::Action(0),
    ServerItemKind::Action(1),
    ServerItemKind::Action(2),
    ServerItemKind::Action(3),
    ServerItemKind::Action(4),
    ServerItemKind::Action(32), // Language
    ServerItemKind::Action(33), // External language JSON pack
    ServerItemKind::Section,    // Network and WebSocket
    ServerItemKind::Action(5),
    ServerItemKind::Action(6),
    ServerItemKind::Action(7),
    ServerItemKind::Action(8),
    ServerItemKind::Action(9),
    ServerItemKind::Action(10),
    ServerItemKind::Section, // Access and storage
    ServerItemKind::Action(11),
    ServerItemKind::Action(34), // Subscription limit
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
    ServerItemKind::Section, // Bridge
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

pub(in crate::tui) fn handle_server_key(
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
        23 => {
            state.editing = Some((
                EditTarget::BridgeCa,
                state.settings.bridge.ca_certfile.clone(),
            ))
        }
        _ => {}
    }
}

pub(in crate::tui) fn activate_server_row(state: &mut TuiState, backend: &mut BrokerBackend) {
    let Some(ServerItemKind::Action(action_id)) = SERVER_ITEMS.get(state.server_row).copied()
    else {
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
            state.settings = StandaloneBrokerConfig {
                users,
                language: lang,
                ..Default::default()
            };
            state.sync_edit(backend, state.lang.status_defaults.clone());
        }
        5 => {
            state.settings.bind_mode = match state.settings.bind_mode {
                BrokerBindMode::LocalOnly => BrokerBindMode::LocalNetwork,
                BrokerBindMode::LocalNetwork => BrokerBindMode::LocalOnly,
            };
            let mode = match state.settings.bind_mode {
                BrokerBindMode::LocalOnly => &state.lang.bind_local_only,
                BrokerBindMode::LocalNetwork => &state.lang.bind_local_network,
            };
            state.report_setting_edit(format!("{} = {mode}", state.lang.row_bind));
        }
        6 => state.editing = Some((EditTarget::MqttPort, state.settings.mqtt_port.to_string())),
        7 => {
            state.settings.websocket_enabled = !state.settings.websocket_enabled;
            state.report_setting_edit(format!(
                "{} = {}",
                state.lang.row_ws_enabled,
                toggle_str(&state.lang, state.settings.websocket_enabled)
            ));
        }
        8 => {
            state.editing = Some((
                EditTarget::WsPort,
                state.settings.websocket_port.to_string(),
            ))
        }
        9 => {
            state.settings.websocket_tls_enabled = !state.settings.websocket_tls_enabled;
            state.report_setting_edit(format!(
                "{} = {}",
                state.lang.row_wss_enabled,
                toggle_str(&state.lang, state.settings.websocket_tls_enabled)
            ));
        }
        10 => {
            state.editing = Some((
                EditTarget::WssPort,
                state.settings.websocket_tls_port.to_string(),
            ))
        }
        11 => {
            state.settings.require_auth = !state.settings.require_auth;
            let auth = if state.settings.require_auth {
                &state.lang.auth_required_val
            } else {
                &state.lang.auth_anonymous_val
            };
            state.report_setting_edit(format!("{} = {auth}", state.lang.row_require_auth));
        }
        12 => {
            state.settings.persist_retained = !state.settings.persist_retained;
            state.report_setting_edit(format!(
                "{} = {}",
                state.lang.row_persist_retained,
                toggle_str(&state.lang, state.settings.persist_retained)
            ));
        }
        13 => {
            let init = state.settings.storage_dir.clone().unwrap_or_default();
            state.file_picker = Some(FilePickerState::open(EditTarget::StorageDir, &init, true));
        }
        34 => {
            state.editing = Some((
                EditTarget::MaxSubscriptionsPerClient,
                state.settings.max_subscriptions_per_client.to_string(),
            ));
        }
        14 => {
            state.settings.tls.enabled = !state.settings.tls.enabled;
            state.report_setting_edit(format!(
                "{} = {}",
                state.lang.row_tls_enabled,
                toggle_str(&state.lang, state.settings.tls.enabled)
            ));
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
            state.report_setting_edit(format!(
                "{} = {}",
                state.lang.row_tls_verify_peer,
                toggle_str(&state.lang, state.settings.tls.verify_peer)
            ));
        }
        20 => {
            state.settings.tls.fail_if_no_peer_cert = !state.settings.tls.fail_if_no_peer_cert;
            state.report_setting_edit(format!(
                "{} = {}",
                state.lang.row_tls_fail_no_peer,
                toggle_str(&state.lang, state.settings.tls.fail_if_no_peer_cert)
            ));
        }
        21 => {
            state.settings.bridge.enabled = !state.settings.bridge.enabled;
            state.report_setting_edit(format!(
                "{} = {}",
                state.lang.row_bridge_enabled,
                toggle_str(&state.lang, state.settings.bridge.enabled)
            ));
        }
        22 => {
            state.settings.bridge.use_tls = !state.settings.bridge.use_tls;
            state.report_setting_edit(format!(
                "{} = {}",
                state.lang.row_bridge_tls,
                toggle_str(&state.lang, state.settings.bridge.use_tls)
            ));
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
            let protocol = match state.settings.bridge.proto {
                BrokerBridgeProto::Mqtt311 => "MQTT 3.1.1",
                BrokerBridgeProto::Mqtt5 => "MQTT 5.0",
            };
            state.report_setting_edit(format!("{} = {protocol}", state.lang.row_bridge_proto));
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
                state.set_language(backend, next_code.to_string(), pack);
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

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use ratatui::{backend::TestBackend, Terminal};

    use super::*;
    use crate::tui::tabs::{apply_edit, draw_server_tab};

    #[test]
    fn subscription_limit_is_rendered_and_editable() {
        let mut state = TuiState::new(
            StandaloneBrokerConfig::default(),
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
        state.server_row = SERVER_ITEMS
            .iter()
            .position(|row| matches!(row, ServerItemKind::Action(34)))
            .expect("subscription limit row");
        state.server_list_state.select(Some(state.server_row));
        let mut terminal = Terminal::new(TestBackend::new(80, 25)).expect("test terminal");
        terminal
            .draw(|frame| draw_server_tab(frame, &mut state, &mut backend, frame.area()))
            .expect("draw server settings");
        let buffer = terminal.backend().buffer();
        let label_row = state.server_row as u16 + 1;
        let rendered_row: String = (0..80).map(|x| buffer[(x, label_row)].symbol()).collect();
        assert!(rendered_row.contains(&state.lang.row_max_subscriptions_per_client));
        assert!(rendered_row.contains("512"));

        handle_server_key(KeyCode::Enter, &mut state, &mut backend);
        let (target, value) = state.editing.take().expect("editing subscription limit");
        assert!(matches!(target, EditTarget::MaxSubscriptionsPerClient));
        assert_eq!(value, "512");
        apply_edit(&mut state, &backend, target, "-1".into());
        assert_eq!(state.settings.max_subscriptions_per_client, 512);
        assert!(!state.dirty);
        assert!(state
            .console_lines
            .back()
            .unwrap()
            .ends_with(&state.lang.err_bad_subscription_limit));
        apply_edit(&mut state, &backend, target, "1024".into());
        assert_eq!(state.settings.max_subscriptions_per_client, 1024);
        assert!(state.dirty);
        let expected = format!("{} = 1024", state.lang.row_max_subscriptions_per_client);
        assert!(state.console_lines.back().unwrap().ends_with(&expected));
        assert!(state.console_history.is_empty());
    }

    #[test]
    fn failed_sync_does_not_confirm_edit() {
        let mut state = TuiState::new(
            StandaloneBrokerConfig::default(),
            PathBuf::new(),
            PathBuf::new(),
            PathBuf::new(),
            LangPack::ru(),
        );
        let backend = BrokerBackend {
            socket_path: PathBuf::new(),
            connected: true,
            running: false,
        };
        apply_edit(&mut state, &backend, EditTarget::MqttPort, "1884".into());

        assert_eq!(state.settings.mqtt_port, 1884);
        assert!(state.dirty);
        assert_eq!(state.console_lines.len(), 2);
        let line = state.console_lines.back().unwrap();
        assert!(line.contains(&state.lang.console_text.settings_pending));
        assert!(!line.contains("1884"));
    }
}
