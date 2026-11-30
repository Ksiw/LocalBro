//! Core console command dispatcher for TUI and daemon IPC contexts.

use crate::config::StandaloneBrokerConfig;
use crate::daemon_ctl::DaemonSharedState;
use crate::i18n::LangPack;
use crate::metrics::TelemetrySnapshot;
use crate::tui::{format_bytes, format_uptime, BrokerBackend, TuiState};

use super::settings::{cmd_get, cmd_set};
use super::user::cmd_user;

pub(super) enum ConsoleAction {
    Start,
    Stop,
    Restart,
    Save,
    SyncSettings,
    Exit,
    Shutdown,
}

pub(super) struct ConsoleOutcome {
    pub(super) ok: bool,
    pub(super) lines: Vec<String>,
    pub(super) clear: bool,
    pub(super) dirty: bool,
    pub(super) action: Option<ConsoleAction>,
    pub(super) new_lang: Option<(String, LangPack)>,
}

impl ConsoleOutcome {
    pub(super) fn info(lines: Vec<String>) -> Self {
        Self {
            ok: true,
            lines,
            clear: false,
            dirty: false,
            action: None,
            new_lang: None,
        }
    }

    pub(super) fn err(msg: impl Into<String>) -> Self {
        Self {
            ok: false,
            lines: vec![msg.into()],
            clear: false,
            dirty: false,
            action: None,
            new_lang: None,
        }
    }
}

/// Executes a console command inside the TUI context and updates TUI/backend state.
pub(crate) fn execute_console_command(
    cmd: &str,
    state: &mut TuiState,
    backend: &mut BrokerBackend,
) -> bool {
    let outcome = exec_core(
        cmd,
        &mut state.settings,
        backend.is_running(),
        &state.metrics,
        &state.lang,
        &mut state.user_idx,
        true,
    );
    if outcome.clear {
        state.console_lines.clear();
    }
    if outcome.dirty {
        state.dirty = true;
    }
    if let Some((code, pack)) = outcome.new_lang {
        state.lang = pack;
        state.settings.language = code;
        state.dirty = true;
    }
    for line in outcome.lines {
        state.push_console(line);
    }
    if let Some(action) = outcome.action {
        match action {
            ConsoleAction::Start => state.start_broker(backend),
            ConsoleAction::Stop => state.stop_broker(backend),
            ConsoleAction::Restart => state.restart_broker(backend),
            ConsoleAction::Save => state.save_config(backend),
            ConsoleAction::SyncSettings => {
                let _ = backend.sync_settings(&state.settings);
            }
            ConsoleAction::Exit => return true,
            ConsoleAction::Shutdown => {
                if backend.is_connected() {
                    state.show_kill_daemon_confirm = true;
                    return false;
                }
                return true;
            }
        }
    }
    false
}

/// Executes a console command inside the headless daemon IPC context.
pub(crate) fn execute_daemon_command(
    cmd: &str,
    shared: &mut DaemonSharedState,
) -> (bool, Vec<String>) {
    let stats = shared.controller.stats();
    let metrics = shared.metrics.sample(stats.as_deref());
    let is_running = shared.controller.is_running();
    let mut user_idx = 0usize;

    let mut outcome = exec_core(
        cmd,
        &mut shared.settings,
        is_running,
        &metrics,
        &shared.lang,
        &mut user_idx,
        false,
    );
    if outcome.dirty {
        shared.settings_rev = shared.settings_rev.wrapping_add(1);
    }
    if let Some((code, pack)) = outcome.new_lang.take() {
        shared.lang = pack;
        shared.settings.language = code;
        shared.settings_rev = shared.settings_rev.wrapping_add(1);
    }
    if let Some(action) = outcome.action {
        match action {
            ConsoleAction::Start => match shared.start_broker() {
                Ok(()) => outcome
                    .lines
                    .push(format!("OK: {}", shared.lang.status_started)),
                Err(e) => {
                    outcome.ok = false;
                    outcome
                        .lines
                        .push(format!("{}: {e}", shared.lang.console_text.error));
                }
            },
            ConsoleAction::Stop => {
                shared.stop_broker();
                outcome
                    .lines
                    .push(format!("OK: {}", shared.lang.console_text.stopping));
            }
            ConsoleAction::Restart => match shared.restart_broker() {
                Ok(()) => outcome
                    .lines
                    .push(format!("OK: {}", shared.lang.console_text.restarted)),
                Err(e) => {
                    outcome.ok = false;
                    outcome
                        .lines
                        .push(format!("{}: {e}", shared.lang.console_text.error));
                }
            },
            ConsoleAction::Save => match shared.save_config() {
                Ok(()) => outcome.lines.push(format!(
                    "OK: {} {}",
                    shared.lang.status_saved,
                    shared.config_path.display()
                )),
                Err(e) => {
                    outcome.ok = false;
                    outcome
                        .lines
                        .push(format!("{}: {e}", shared.lang.console_text.error));
                }
            },
            ConsoleAction::SyncSettings => {}
            ConsoleAction::Exit | ConsoleAction::Shutdown => {
                shared.shutdown.notify_one();
                outcome
                    .lines
                    .push(format!("OK: {}", shared.lang.console_text.shutting_down));
            }
        }
    }
    (outcome.ok, outcome.lines)
}

pub(super) fn exec_core(
    cmd: &str,
    settings: &mut StandaloneBrokerConfig,
    is_running: bool,
    metrics: &TelemetrySnapshot,
    lang: &LangPack,
    user_idx: &mut usize,
    allow_clipboard: bool,
) -> ConsoleOutcome {
    let parts: Vec<&str> = cmd.split_whitespace().collect();
    let head = parts.first().copied().unwrap_or("");
    match head {
        "" => ConsoleOutcome::info(Vec::new()),
        "help" | "?" => ConsoleOutcome::info(lang.console_help_lines.clone()),
        "clear" | "cls" => {
            let mut out = ConsoleOutcome::info(Vec::new());
            out.clear = true;
            out
        }
        "start" => {
            let mut out = ConsoleOutcome::info(Vec::new());
            out.action = Some(ConsoleAction::Start);
            out
        }
        "stop" => {
            let mut out = ConsoleOutcome::info(Vec::new());
            out.action = Some(ConsoleAction::Stop);
            out
        }
        "restart" => {
            let mut out = ConsoleOutcome::info(Vec::new());
            out.action = Some(ConsoleAction::Restart);
            out
        }
        "save" => {
            let mut out = ConsoleOutcome::info(Vec::new());
            out.action = Some(ConsoleAction::Save);
            out
        }
        "exit" | "quit" => {
            let mut out = ConsoleOutcome::info(Vec::new());
            out.action = Some(ConsoleAction::Exit);
            out
        }
        "shutdown" => {
            let mut out = ConsoleOutcome::info(Vec::new());
            out.action = Some(ConsoleAction::Shutdown);
            out
        }
        "reset" => {
            let users = settings.users.clone();
            let lang_code = settings.language.clone();
            *settings = StandaloneBrokerConfig {
                users,
                language: lang_code,
                ..Default::default()
            };
            let mut out = ConsoleOutcome::info(vec![lang.status_defaults.clone()]);
            out.dirty = true;
            out.action = Some(ConsoleAction::SyncSettings);
            out
        }
        "status" => {
            let running = if is_running {
                &lang.status_running
            } else {
                &lang.status_stopped
            };
            ConsoleOutcome::info(vec![format!(
                "{running} (up {}) | MQTT: {} | WS: {} ({}) | TLS: {} ({}) | auth: {} | bridge: {}",
                format_uptime(metrics.broker_uptime_secs),
                settings.mqtt_port,
                settings.websocket_enabled,
                settings.websocket_port,
                settings.tls.enabled,
                settings.tls.port,
                settings.require_auth,
                settings.bridge.enabled,
            )])
        }
        "stats" => ConsoleOutcome::info(vec![format!(
            "{}: {} (max {}, total {}) | rx/tx: {}/{} ({:.0}/s, {:.0}/s) | ↓{} ↑{}",
            lang.clients_label,
            metrics.clients_now,
            metrics.clients_max,
            metrics.clients_total,
            metrics.msgs_in,
            metrics.msgs_out,
            metrics.in_per_sec,
            metrics.out_per_sec,
            format_bytes(metrics.bytes_in),
            format_bytes(metrics.bytes_out),
        )]),
        "config" => {
            let lines = serde_json::to_string_pretty(settings)
                .map(|j| j.lines().map(ToString::to_string).collect())
                .unwrap_or_default();
            ConsoleOutcome::info(lines)
        }
        "lang" => {
            let Some(spec) = parts.get(1).copied() else {
                return ConsoleOutcome::info(vec![format!(
                    "language = {} ({}: {})",
                    if settings.language.trim().is_empty() {
                        "en"
                    } else {
                        &settings.language
                    },
                    lang.console_text.builtin_languages,
                    LangPack::supported_codes().join(", ")
                )]);
            };
            match LangPack::load(spec) {
                Ok(pack) => {
                    let mut out = ConsoleOutcome::info(vec![format!("OK: language = {spec}")]);
                    out.new_lang = Some((spec.to_string(), pack));
                    out
                }
                Err(e) => ConsoleOutcome::err(e),
            }
        }
        "get" => cmd_get(&parts[1..], settings, lang),
        "set" => cmd_set(&parts[1..], settings, lang),
        "users" => cmd_user(&["list"], settings, lang, user_idx, allow_clipboard),
        "user" => cmd_user(&parts[1..], settings, lang, user_idx, allow_clipboard),
        other => ConsoleOutcome::err(format!("{other}: {}", lang.console_unknown_cmd)),
    }
}
