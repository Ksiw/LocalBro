//! Inline field editing and file-picker path application.

use std::num::NonZeroU16;
use std::path::Path;

use crate::config::{import_users_from_file, BrokerUser};
use crate::i18n::{message, LangPack};

use super::super::{BrokerBackend, EditTarget, TuiState};
use super::helpers::display_or_dash;

pub(crate) fn apply_path_choice(
    state: &mut TuiState,
    backend: &BrokerBackend,
    target: EditTarget,
    path: String,
) {
    match target {
        EditTarget::ImportUsers => match import_users(state, &path) {
            Ok(message) => state.report_setting_edit(message),
            Err(error) => state.report_action(error),
        },
        EditTarget::LanguageFile => change_language_file(state, backend, path),
        _ => {
            if let Some(setting) = set_path(state, target, path) {
                state.report_setting_edit(setting);
            }
        }
    }
}

pub(in crate::tui) fn apply_edit(
    state: &mut TuiState,
    backend: &BrokerBackend,
    target: EditTarget,
    value: String,
) {
    let trimmed = value.trim();
    let result = match target {
        EditTarget::MqttPort
        | EditTarget::WsPort
        | EditTarget::WssPort
        | EditTarget::TlsPort
        | EditTarget::BridgePort => {
            let Ok(port) = trimmed.parse::<NonZeroU16>() else {
                state.report_action(state.lang.err_bad_port.clone());
                return;
            };
            let (setting, label) = match target {
                EditTarget::MqttPort => (&mut state.settings.mqtt_port, &state.lang.row_mqtt_port),
                EditTarget::WsPort => (&mut state.settings.websocket_port, &state.lang.row_ws_port),
                EditTarget::WssPort => (
                    &mut state.settings.websocket_tls_port,
                    &state.lang.row_wss_port,
                ),
                EditTarget::TlsPort => (&mut state.settings.tls.port, &state.lang.row_tls_port),
                EditTarget::BridgePort => {
                    (&mut state.settings.bridge.port, &state.lang.row_bridge_port)
                }
                _ => unreachable!(),
            };
            *setting = port.get();
            Ok(format!("{label} = {port}"))
        }
        EditTarget::MaxSubscriptionsPerClient => match trimmed.parse::<usize>() {
            Ok(limit) => {
                state.settings.max_subscriptions_per_client = limit;
                Ok(format!(
                    "{} = {limit}",
                    state.lang.row_max_subscriptions_per_client
                ))
            }
            Err(_) => Err(state.lang.err_bad_subscription_limit.clone()),
        },
        EditTarget::StorageDir
        | EditTarget::TlsCert
        | EditTarget::TlsKey
        | EditTarget::TlsCa
        | EditTarget::BridgeCa => {
            let Some(setting) = set_path(state, target, trimmed.to_string()) else {
                return;
            };
            Ok(setting)
        }
        EditTarget::BridgeHost => {
            state.settings.bridge.host = trimmed.to_string();
            Ok(describe_setting(&state.lang.row_bridge_host, trimmed))
        }
        EditTarget::BridgeClientId => {
            state.settings.bridge.client_id = trimmed.to_string();
            Ok(describe_setting(&state.lang.row_bridge_client_id, trimmed))
        }
        EditTarget::BridgeUsername => {
            state.settings.bridge.username = trimmed.to_string();
            Ok(describe_setting(&state.lang.row_bridge_username, trimmed))
        }
        EditTarget::BridgePassword => {
            state.settings.bridge.password = value;
            Ok(state.lang.row_bridge_password.clone())
        }
        EditTarget::BridgeForwardTopic => {
            state.settings.bridge.forward_topic = trimmed.to_string();
            Ok(describe_setting(&state.lang.row_bridge_fwd_topic, trimmed))
        }
        EditTarget::BridgeSubTopic => {
            state.settings.bridge.subscription_topic = trimmed.to_string();
            Ok(describe_setting(&state.lang.row_bridge_sub_topic, trimmed))
        }
        EditTarget::NewUser if !trimmed.is_empty() => {
            state.settings.users.push(BrokerUser {
                username: trimmed.to_string(),
                ..Default::default()
            });
            state.user_idx = state.settings.users.len() - 1;
            Ok(message(&state.lang.console_text.user_added, trimmed))
        }
        EditTarget::RenameUser(idx) if !trimmed.is_empty() => {
            let Some(user) = state.settings.users.get_mut(idx) else {
                return;
            };
            let old_name = std::mem::replace(&mut user.username, trimmed.to_string());
            Ok(message(
                &state.lang.console_text.user_renamed,
                &format!("{old_name} → {trimmed}"),
            ))
        }
        EditTarget::UserPassword(idx) => {
            let Some(user) = state.settings.users.get_mut(idx) else {
                return;
            };
            match user.set_password(&value) {
                Ok(()) => Ok(format!(
                    "{} {}",
                    state.lang.users_password_updated, user.username
                )),
                Err(error) => {
                    let text = &state.lang.console_text;
                    Err(text.diagnostic(&text.password_hash_failed, error))
                }
            }
        }
        EditTarget::ImportUsers => import_users(state, &value),
        EditTarget::LanguageFile => {
            change_language_file(state, backend, value);
            return;
        }
        EditTarget::NewUser | EditTarget::RenameUser(_) => return,
    };
    match result {
        Ok(message) => state.sync_edit(backend, message),
        Err(error) => state.report_action(error),
    }
}

fn describe_setting(label: &str, value: &str) -> String {
    format!("{label} = {}", display_or_dash(value))
}

fn set_path(state: &mut TuiState, target: EditTarget, path: String) -> Option<String> {
    let (setting, label) = match target {
        EditTarget::StorageDir => {
            let message = describe_setting(&state.lang.row_storage_dir, &path);
            state.settings.storage_dir = (!path.trim().is_empty()).then_some(path);
            return Some(message);
        }
        EditTarget::TlsCert => (&mut state.settings.tls.certfile, &state.lang.row_tls_cert),
        EditTarget::TlsKey => (&mut state.settings.tls.keyfile, &state.lang.row_tls_key),
        EditTarget::TlsCa => (&mut state.settings.tls.cacertfile, &state.lang.row_tls_ca),
        EditTarget::BridgeCa => (
            &mut state.settings.bridge.ca_certfile,
            &state.lang.row_bridge_ca,
        ),
        _ => return None,
    };
    let message = describe_setting(label, &path);
    *setting = path;
    Some(message)
}

fn import_users(state: &mut TuiState, path: &str) -> Result<String, String> {
    let count = import_users_from_file(
        Path::new(path),
        &mut state.settings.users,
        &state.lang.console_text,
    )?;
    Ok(format!("{}: {count}", state.lang.status_users_imported))
}

fn change_language_file(state: &mut TuiState, backend: &BrokerBackend, path: String) {
    match LangPack::load_for(&path, &state.lang.console_text) {
        Ok(pack) => state.set_language(backend, path, pack),
        Err(e) => state.report_action(message(&state.lang.console_text.language_failed, &e)),
    }
}
