//! Inline field editing and file-picker path application.

use crate::config::{import_users_from_file, BrokerUser};
use crate::i18n::LangPack;

use super::super::{BrokerBackend, EditTarget, TuiState};

pub(crate) fn apply_path_choice(
    state: &mut TuiState,
    backend: &BrokerBackend,
    target: EditTarget,
    path: String,
) {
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
        EditTarget::ImportUsers => {
            match import_users_from_file(
                std::path::Path::new(&path),
                &mut state.settings.users,
                &state.lang.console_text,
            ) {
                Ok(count) => {
                    state.dirty = true;
                    state.status_line = format!("{}: {count}", state.lang.status_users_imported);
                }
                Err(e) => state.status_line = e,
            }
        }
        EditTarget::LanguageFile => match LangPack::load_for(&path, &state.lang.console_text) {
            Ok(pack) => state.set_language(backend, path, pack),
            Err(e) => {
                state.status_line =
                    crate::i18n::message(&state.lang.console_text.language_failed, &e)
            }
        },
        _ => {}
    }
}

pub(in crate::tui) fn apply_edit(
    state: &mut TuiState,
    backend: &BrokerBackend,
    target: EditTarget,
    value: String,
) {
    let trimmed = value.trim();
    match target {
        EditTarget::MqttPort => parse_port(
            trimmed,
            &mut state.settings.mqtt_port,
            &mut state.dirty,
            &mut state.status_line,
            &state.lang,
        ),
        EditTarget::MaxSubscriptionsPerClient => match trimmed.parse::<usize>() {
            Ok(limit) => {
                state.settings.max_subscriptions_per_client = limit;
                state.dirty = true;
            }
            Err(_) => state.status_line = state.lang.err_bad_subscription_limit.clone(),
        },
        EditTarget::WsPort => parse_port(
            trimmed,
            &mut state.settings.websocket_port,
            &mut state.dirty,
            &mut state.status_line,
            &state.lang,
        ),
        EditTarget::WssPort => parse_port(
            trimmed,
            &mut state.settings.websocket_tls_port,
            &mut state.dirty,
            &mut state.status_line,
            &state.lang,
        ),
        EditTarget::TlsPort => parse_port(
            trimmed,
            &mut state.settings.tls.port,
            &mut state.dirty,
            &mut state.status_line,
            &state.lang,
        ),
        EditTarget::BridgePort => parse_port(
            trimmed,
            &mut state.settings.bridge.port,
            &mut state.dirty,
            &mut state.status_line,
            &state.lang,
        ),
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
                    Err(e) => {
                        let text = &state.lang.console_text;
                        state.status_line = text.diagnostic(&text.password_hash_failed, e);
                    }
                }
            }
        }
        EditTarget::ImportUsers => {
            apply_path_choice(state, backend, EditTarget::ImportUsers, value)
        }
        EditTarget::LanguageFile => {
            apply_path_choice(state, backend, EditTarget::LanguageFile, value)
        }
    }
    let _ = backend.sync_settings(&state.settings, &state.lang.console_text);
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
