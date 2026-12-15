//! Server settings tab rendering.

use ratatui::layout::Rect;
use ratatui::style::Style;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, List, ListItem};
use ratatui::Frame;

use crate::config::{BrokerBindMode, BrokerBridgeProto};
use crate::i18n::LangPack;

use super::super::{BrokerBackend, EditTarget, MouseAction, TuiState, THEME};
use super::helpers::{display_or_dash, toggle_str};
use super::server::{ServerItemKind, SERVER_ITEMS};

pub(in crate::tui) fn draw_server_tab(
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
        Row::Field(
            &l.row_save,
            state.config_path.display().to_string(),
            None,
            false,
        ),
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
        Row::Field(
            &l.row_mqtt_port,
            s.mqtt_port.to_string(),
            Some(EditTarget::MqttPort),
            false,
        ),
        Row::Field(
            &l.row_ws_enabled,
            toggle_str(l, s.websocket_enabled),
            None,
            false,
        ),
        Row::Field(
            &l.row_ws_port,
            s.websocket_port.to_string(),
            Some(EditTarget::WsPort),
            false,
        ),
        Row::Field(
            &l.row_wss_enabled,
            toggle_str(l, s.websocket_tls_enabled),
            None,
            false,
        ),
        Row::Field(
            &l.row_wss_port,
            s.websocket_tls_port.to_string(),
            Some(EditTarget::WssPort),
            false,
        ),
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
        Row::Field(
            &l.row_max_subscriptions_per_client,
            s.max_subscriptions_per_client.to_string(),
            Some(EditTarget::MaxSubscriptionsPerClient),
            false,
        ),
        Row::Field(
            &l.row_persist_retained,
            toggle_str(l, s.persist_retained),
            None,
            false,
        ),
        Row::Field(
            &l.row_storage_dir,
            display_or_dash(s.storage_dir.as_deref().unwrap_or("")),
            Some(EditTarget::StorageDir),
            true,
        ),
        Row::Section(&l.sec_tls),
        Row::Field(
            &l.row_tls_enabled,
            toggle_str(l, s.tls.enabled),
            None,
            false,
        ),
        Row::Field(
            &l.row_tls_port,
            s.tls.port.to_string(),
            Some(EditTarget::TlsPort),
            false,
        ),
        Row::Field(
            &l.row_tls_cert,
            display_or_dash(&s.tls.certfile),
            Some(EditTarget::TlsCert),
            true,
        ),
        Row::Field(
            &l.row_tls_key,
            display_or_dash(&s.tls.keyfile),
            Some(EditTarget::TlsKey),
            true,
        ),
        Row::Field(
            &l.row_tls_ca,
            display_or_dash(&s.tls.cacertfile),
            Some(EditTarget::TlsCa),
            true,
        ),
        Row::Field(
            &l.row_tls_verify_peer,
            toggle_str(l, s.tls.verify_peer),
            None,
            false,
        ),
        Row::Field(
            &l.row_tls_fail_no_peer,
            toggle_str(l, s.tls.fail_if_no_peer_cert),
            None,
            false,
        ),
        Row::Section(&l.sec_bridge),
        Row::Field(
            &l.row_bridge_enabled,
            toggle_str(l, s.bridge.enabled),
            None,
            false,
        ),
        Row::Field(
            &l.row_bridge_tls,
            toggle_str(l, s.bridge.use_tls),
            None,
            false,
        ),
        Row::Field(
            &l.row_bridge_ca,
            display_or_dash(&s.bridge.ca_certfile),
            Some(EditTarget::BridgeCa),
            true,
        ),
        Row::Field(
            &l.row_bridge_host,
            display_or_dash(&s.bridge.host),
            Some(EditTarget::BridgeHost),
            false,
        ),
        Row::Field(
            &l.row_bridge_port,
            s.bridge.port.to_string(),
            Some(EditTarget::BridgePort),
            false,
        ),
        Row::Field(&l.row_bridge_proto, proto_str.to_string(), None, false),
        Row::Field(
            &l.row_bridge_client_id,
            display_or_dash(&s.bridge.client_id),
            Some(EditTarget::BridgeClientId),
            false,
        ),
        Row::Field(
            &l.row_bridge_username,
            display_or_dash(&s.bridge.username),
            Some(EditTarget::BridgeUsername),
            false,
        ),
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
        Row::Field(
            &l.row_bridge_fwd_topic,
            display_or_dash(&s.bridge.forward_topic),
            Some(EditTarget::BridgeForwardTopic),
            false,
        ),
        Row::Field(
            &l.row_bridge_sub_topic,
            display_or_dash(&s.bridge.subscription_topic),
            Some(EditTarget::BridgeSubTopic),
            false,
        ),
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
                        Style::default().fg(if selected {
                            THEME.highlight
                        } else {
                            THEME.text_main
                        }),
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
    f.render_stateful_widget(
        List::new(items).block(block),
        area,
        &mut state.server_list_state,
    );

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
