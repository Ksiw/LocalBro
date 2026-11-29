use std::path::Path;

use crate::config::{
    export_users_to_file, generate_device_key, import_users_from_file, BrokerBindMode,
    BrokerBridgeProto, BrokerUser, StandaloneBrokerConfig,
};
use crate::daemon_ctl::DaemonSharedState;
use crate::i18n::LangPack;
use crate::metrics::TelemetrySnapshot;
use crate::tui::{format_bytes, format_uptime, BrokerBackend, TuiState};

const CONSOLE_COMMANDS: &[&str] = &[
    "help", "clear", "cls", "start", "stop", "restart", "save", "reset", "status", "stats",
    "config", "lang", "get", "set", "users", "user", "exit", "quit", "shutdown",
];

const SETTING_KEYS: &[&str] = &[
    "bind", "port", "ws", "ws_port", "wss", "wss_port", "auth", "persist", "storage_dir",
    "tls", "tls_port", "tls_cert", "tls_key", "tls_ca", "tls_verify_peer", "tls_fail_no_peer",
    "bridge", "bridge_tls", "bridge_ca", "bridge_host", "bridge_port", "bridge_proto",
    "bridge_client_id", "bridge_user", "bridge_fwd", "bridge_sub", "lang",
];

const USER_SUBCOMMANDS: &[&str] = &[
    "list", "add", "del", "rm", "rename", "passwd", "genkey", "import", "export", "enable",
    "disable", "acl",
];

/// Autocompletes a console input string against commands, setting keys, user subcommands, and usernames.
pub(super) fn autocomplete_console(
    input: &str,
    settings: &StandaloneBrokerConfig,
) -> (String, Option<Vec<String>>) {
    let trailing_space = input.ends_with(' ');
    let words: Vec<&str> = input.split_whitespace().collect();
    let (head_prefix, arg_prefix, candidates): (&str, &str, Vec<String>) = if words.is_empty() {
        ("", "", CONSOLE_COMMANDS.iter().map(|s| (*s).to_string()).collect())
    } else if words.len() == 1 && !trailing_space {
        (
            "",
            words[0],
            CONSOLE_COMMANDS.iter().map(|s| (*s).to_string()).collect(),
        )
    } else if (words.len() == 1 && trailing_space) || (words.len() == 2 && !trailing_space) {
        let prefix = if trailing_space { "" } else { words[1] };
        let list = match words[0] {
            "get" | "set" => SETTING_KEYS.iter().map(|s| (*s).to_string()).collect(),
            "user" => USER_SUBCOMMANDS.iter().map(|s| (*s).to_string()).collect(),
            "lang" => LangPack::supported_codes()
                .iter()
                .map(|s| (*s).to_string())
                .collect(),
            _ => Vec::new(),
        };
        (words[0], prefix, list)
    } else if (words.len() == 2 && trailing_space) || (words.len() == 3 && !trailing_space) {
        let prefix = if trailing_space { "" } else { words[2] };
        let list = match (words[0], words[1]) {
            (
                "user",
                "del" | "rm" | "rename" | "passwd" | "genkey" | "enable" | "disable" | "acl",
            ) => settings.users.iter().map(|u| u.username.clone()).collect(),
            ("set", "bind") => vec!["local".to_string(), "network".to_string()],
            ("set", "bridge_proto") => vec!["311".to_string(), "5".to_string()],
            (
                "set",
                "ws" | "wss" | "auth" | "require_auth" | "persist" | "persist_retained" | "tls"
                | "tls_verify_peer" | "tls_fail_no_peer" | "bridge" | "bridge_tls",
            ) => vec!["on".to_string(), "off".to_string()],
            _ => Vec::new(),
        };
        (words[0], prefix, list)
    } else {
        return (input.to_string(), None);
    };

    let _ = head_prefix;
    let matches: Vec<String> = candidates
        .into_iter()
        .filter(|c| c.starts_with(arg_prefix))
        .collect();
    if matches.is_empty() {
        return (input.to_string(), None);
    }

    let base = if trailing_space {
        input.to_string()
    } else if let Some(idx) = input.rfind(arg_prefix) {
        input[..idx].to_string()
    } else {
        String::new()
    };

    if matches.len() == 1 {
        return (format!("{base}{} ", matches[0]), None);
    }

    let mut lcp = matches[0].clone();
    for m in &matches[1..] {
        let common_len = lcp
            .char_indices()
            .zip(m.chars())
            .take_while(|((_, a), b)| *a == *b)
            .last()
            .map(|((idx, ch), _)| idx + ch.len_utf8())
            .unwrap_or(0);
        lcp.truncate(common_len);
    }

    if lcp.len() > arg_prefix.len() {
        (format!("{base}{lcp}"), None)
    } else {
        (input.to_string(), Some(matches))
    }
}

enum ConsoleAction {
    Start,
    Stop,
    Restart,
    Save,
    SyncSettings,
    Exit,
    Shutdown,
}

struct ConsoleOutcome {
    ok: bool,
    lines: Vec<String>,
    clear: bool,
    dirty: bool,
    action: Option<ConsoleAction>,
    new_lang: Option<(String, LangPack)>,
}

impl ConsoleOutcome {
    fn info(lines: Vec<String>) -> Self {
        Self {
            ok: true,
            lines,
            clear: false,
            dirty: false,
            action: None,
            new_lang: None,
        }
    }

    fn err(msg: impl Into<String>) -> Self {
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
pub(super) fn execute_console_command(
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
pub(super) fn execute_daemon_command(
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
                Ok(()) => outcome.lines.push("OK: started".to_string()),
                Err(e) => {
                    outcome.ok = false;
                    outcome.lines.push(format!("Ошибка: {e}"));
                }
            },
            ConsoleAction::Stop => {
                shared.stop_broker();
                outcome.lines.push("OK: stopping".to_string());
            }
            ConsoleAction::Restart => match shared.restart_broker() {
                Ok(()) => outcome.lines.push("OK: restarted".to_string()),
                Err(e) => {
                    outcome.ok = false;
                    outcome.lines.push(format!("Ошибка: {e}"));
                }
            },
            ConsoleAction::Save => match shared.save_config() {
                Ok(()) => outcome
                    .lines
                    .push(format!("OK: saved {}", shared.config_path.display())),
                Err(e) => {
                    outcome.ok = false;
                    outcome.lines.push(format!("Ошибка: {e}"));
                }
            },
            ConsoleAction::SyncSettings => {}
            ConsoleAction::Exit | ConsoleAction::Shutdown => {
                shared.shutdown.notify_waiters();
                outcome.lines.push("OK: shutting down".to_string());
            }
        }
    }
    (outcome.ok, outcome.lines)
}

fn exec_core(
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
            *settings = StandaloneBrokerConfig::default();
            settings.users = users;
            settings.language = lang_code;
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
                    "language = {} (встроенные: {})",
                    settings.language,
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
        "get" => cmd_get(&parts[1..], settings),
        "set" => cmd_set(&parts[1..], settings),
        "users" => cmd_user(&["list"], settings, lang, user_idx, allow_clipboard),
        "user" => cmd_user(&parts[1..], settings, lang, user_idx, allow_clipboard),
        other => ConsoleOutcome::err(format!("{other}: {}", lang.console_unknown_cmd)),
    }
}

fn cmd_get(args: &[&str], s: &StandaloneBrokerConfig) -> ConsoleOutcome {
    let Some(&key) = args.first() else {
        return ConsoleOutcome::info(vec![format!("Ключи: {}", SETTING_KEYS.join(", "))]);
    };
    let val = match key {
        "bind" => format!("{:?}", s.bind_mode),
        "port" | "mqtt_port" => s.mqtt_port.to_string(),
        "ws" | "websocket" => s.websocket_enabled.to_string(),
        "ws_port" => s.websocket_port.to_string(),
        "wss" => s.websocket_tls_enabled.to_string(),
        "wss_port" => s.websocket_tls_port.to_string(),
        "auth" | "require_auth" => s.require_auth.to_string(),
        "persist" | "persist_retained" => s.persist_retained.to_string(),
        "storage_dir" => s.storage_dir.clone().unwrap_or_else(|| "<temp>".to_string()),
        "tls" => s.tls.enabled.to_string(),
        "tls_port" => s.tls.port.to_string(),
        "tls_cert" => s.tls.certfile.clone(),
        "tls_key" => s.tls.keyfile.clone(),
        "tls_ca" => s.tls.cacertfile.clone(),
        "tls_verify_peer" => s.tls.verify_peer.to_string(),
        "tls_fail_no_peer" => s.tls.fail_if_no_peer_cert.to_string(),
        "bridge" => s.bridge.enabled.to_string(),
        "bridge_tls" => s.bridge.use_tls.to_string(),
        "bridge_ca" => s.bridge.ca_certfile.clone(),
        "bridge_host" => s.bridge.host.clone(),
        "bridge_port" => s.bridge.port.to_string(),
        "bridge_proto" => format!("{:?}", s.bridge.proto),
        "bridge_client_id" => s.bridge.client_id.clone(),
        "bridge_user" => s.bridge.username.clone(),
        "bridge_fwd" => s.bridge.forward_topic.clone(),
        "bridge_sub" => s.bridge.subscription_topic.clone(),
        "lang" => s.language.clone(),
        _ => {
            return ConsoleOutcome::err(format!("Неизвестный ключ '{key}'. Введите 'get'."));
        }
    };
    ConsoleOutcome::info(vec![format!("{key} = {val}")])
}

fn cmd_set(args: &[&str], s: &mut StandaloneBrokerConfig) -> ConsoleOutcome {
    if args.len() < 2 {
        return ConsoleOutcome::err("Использование: set <key> <value>");
    }
    let key = args[0];
    let val = args[1..].join(" ");
    let err = match key {
        "bind" => match val.to_lowercase().as_str() {
            "local" | "localonly" | "127.0.0.1" => {
                s.bind_mode = BrokerBindMode::LocalOnly;
                None
            }
            "network" | "localnetwork" | "0.0.0.0" => {
                s.bind_mode = BrokerBindMode::LocalNetwork;
                None
            }
            _ => Some("Ожидается local | network"),
        },
        "port" | "mqtt_port" => parse_u16_into(&val, &mut s.mqtt_port),
        "ws" | "websocket" => parse_bool_into(&val, &mut s.websocket_enabled),
        "ws_port" => parse_u16_into(&val, &mut s.websocket_port),
        "wss" => parse_bool_into(&val, &mut s.websocket_tls_enabled),
        "wss_port" => parse_u16_into(&val, &mut s.websocket_tls_port),
        "auth" | "require_auth" => parse_bool_into(&val, &mut s.require_auth),
        "persist" | "persist_retained" => parse_bool_into(&val, &mut s.persist_retained),
        "storage_dir" => {
            s.storage_dir = (!matches!(val.as_str(), "" | "none" | "null")).then_some(val.clone());
            None
        }
        "tls" => parse_bool_into(&val, &mut s.tls.enabled),
        "tls_port" => parse_u16_into(&val, &mut s.tls.port),
        "tls_cert" => {
            s.tls.certfile = val.clone();
            None
        }
        "tls_key" => {
            s.tls.keyfile = val.clone();
            None
        }
        "tls_ca" => {
            s.tls.cacertfile = val.clone();
            None
        }
        "tls_verify_peer" => parse_bool_into(&val, &mut s.tls.verify_peer),
        "tls_fail_no_peer" => parse_bool_into(&val, &mut s.tls.fail_if_no_peer_cert),
        "bridge" => parse_bool_into(&val, &mut s.bridge.enabled),
        "bridge_tls" => parse_bool_into(&val, &mut s.bridge.use_tls),
        "bridge_ca" => {
            s.bridge.ca_certfile = val.clone();
            None
        }
        "bridge_host" => {
            s.bridge.host = val.clone();
            None
        }
        "bridge_port" => parse_u16_into(&val, &mut s.bridge.port),
        "bridge_proto" => match val.to_lowercase().as_str() {
            "311" | "3.1.1" | "mqtt311" => {
                s.bridge.proto = BrokerBridgeProto::Mqtt311;
                None
            }
            "5" | "5.0" | "mqtt5" => {
                s.bridge.proto = BrokerBridgeProto::Mqtt5;
                None
            }
            _ => Some("Ожидается 311 | 5"),
        },
        "bridge_client_id" => {
            s.bridge.client_id = val.clone();
            None
        }
        "bridge_user" => {
            s.bridge.username = val.clone();
            None
        }
        "bridge_pass" => {
            s.bridge.password = val.clone();
            None
        }
        "bridge_fwd" => {
            s.bridge.forward_topic = val.clone();
            None
        }
        "bridge_sub" => {
            s.bridge.subscription_topic = val.clone();
            None
        }
        _ => Some("Неизвестный ключ (введите 'get' для списка)"),
    };

    if let Some(msg) = err {
        ConsoleOutcome::err(format!("Ошибка: {msg}"))
    } else {
        let mut out = ConsoleOutcome::info(vec![format!(
            "OK: {key} = {val} (для применения: restart / save)"
        )]);
        out.dirty = true;
        out
    }
}

fn cmd_user(
    args: &[&str],
    s: &mut StandaloneBrokerConfig,
    lang: &LangPack,
    user_idx: &mut usize,
    allow_clipboard: bool,
) -> ConsoleOutcome {
    match args.first().copied().unwrap_or("list") {
        "list" => {
            if s.users.is_empty() {
                return ConsoleOutcome::info(vec![lang.console_no_users.clone()]);
            }
            let lines = s
                .users
                .iter()
                .map(|u| {
                    format!(
                        "  {} [{}] [R:{} W:{}] {}",
                        u.username,
                        if u.enabled { "on" } else { "off" },
                        u.can_read,
                        u.can_write,
                        if !u.has_password() {
                            "(no pass)"
                        } else {
                            "(argon2 hash)"
                        }
                    )
                })
                .collect();
            ConsoleOutcome::info(lines)
        }
        "add" => {
            let Some(&name) = args.get(1) else {
                return ConsoleOutcome::err("Использование: user add <name> [password]");
            };
            if s.users.iter().any(|u| u.username == name) {
                return ConsoleOutcome::err(format!("Пользователь '{name}' уже существует"));
            }
            let mut user = BrokerUser {
                username: name.to_string(),
                ..Default::default()
            };
            if let Some(&pass) = args.get(2) {
                if let Err(e) = user.set_password(pass) {
                    return ConsoleOutcome::err(format!("Ошибка: {e}"));
                }
            }
            s.users.push(user);
            let mut out = ConsoleOutcome::info(vec![format!("OK: добавлен пользователь '{name}'")]);
            out.dirty = true;
            out
        }
        "del" | "rm" => {
            let Some(&name) = args.get(1) else {
                return ConsoleOutcome::err("Использование: user del <name>");
            };
            let before = s.users.len();
            s.users.retain(|u| u.username != name);
            if s.users.len() < before {
                if *user_idx >= s.users.len() && *user_idx > 0 {
                    *user_idx -= 1;
                }
                let mut out = ConsoleOutcome::info(vec![format!("OK: удалён '{name}'")]);
                out.dirty = true;
                out
            } else {
                ConsoleOutcome::err(format!("Пользователь '{name}' не найден"))
            }
        }
        "rename" => {
            if args.len() < 3 {
                return ConsoleOutcome::err("Использование: user rename <old> <new>");
            }
            if let Some(u) = s.users.iter_mut().find(|u| u.username == args[1]) {
                u.username = args[2].to_string();
                let mut out = ConsoleOutcome::info(vec![format!("OK: {} -> {}", args[1], args[2])]);
                out.dirty = true;
                out
            } else {
                ConsoleOutcome::err(format!("Пользователь '{}' не найден", args[1]))
            }
        }
        "passwd" => {
            if args.len() < 3 {
                return ConsoleOutcome::err("Использование: user passwd <name> <password>");
            }
            if let Some(u) = s.users.iter_mut().find(|u| u.username == args[1]) {
                match u.set_password(args[2]) {
                    Ok(()) => {
                        let mut out = ConsoleOutcome::info(vec![format!(
                            "OK: Argon2-хэш обновлён для '{}'",
                            args[1]
                        )]);
                        out.dirty = true;
                        out
                    }
                    Err(e) => ConsoleOutcome::err(format!("Ошибка: {e}")),
                }
            } else {
                ConsoleOutcome::err(format!("Пользователь '{}' не найден", args[1]))
            }
        }
        "genkey" => {
            let Some(&name) = args.get(1) else {
                return ConsoleOutcome::err("Использование: user genkey <name> [r|w|rw]");
            };
            let (r, w) = match args.get(2).copied().unwrap_or("rw").to_lowercase().as_str() {
                "r" | "read" => (true, false),
                "w" | "write" => (false, true),
                "deny" | "-" => (false, false),
                _ => (true, true),
            };
            let key = generate_device_key();
            if let Some(u) = s.users.iter_mut().find(|u| u.username == name) {
                u.can_read = r;
                u.can_write = w;
                if let Err(e) = u.set_password(&key) {
                    return ConsoleOutcome::err(format!("Ошибка: {e}"));
                }
            } else {
                let mut u = BrokerUser {
                    username: name.to_string(),
                    can_read: r,
                    can_write: w,
                    ..Default::default()
                };
                if let Err(e) = u.set_password(&key) {
                    return ConsoleOutcome::err(format!("Ошибка: {e}"));
                }
                s.users.push(u);
            }
            if allow_clipboard {
                crate::tui::copy_to_terminal_clipboard(&key);
            }
            let mut out = ConsoleOutcome::info(vec![format!(
                "OK: {name} | ключ (показывается 1 раз): {key}"
            )]);
            out.dirty = true;
            out
        }
        "import" => {
            let Some(&path) = args.get(1) else {
                return ConsoleOutcome::err("Использование: user import <file>");
            };
            match import_users_from_file(Path::new(path), &mut s.users) {
                Ok(n) => {
                    let mut out =
                        ConsoleOutcome::info(vec![format!("OK: импортировано пользователей: {n}")]);
                    out.dirty = true;
                    out
                }
                Err(e) => ConsoleOutcome::err(format!("Ошибка: {e}")),
            }
        }
        "export" => {
            let Some(&path) = args.get(1) else {
                return ConsoleOutcome::err("Использование: user export <file>");
            };
            match export_users_to_file(Path::new(path), &s.users) {
                Ok(n) => ConsoleOutcome::info(vec![format!(
                    "OK: выгружено пользователей (с Argon2-хэшами): {n}"
                )]),
                Err(e) => ConsoleOutcome::err(format!("Ошибка: {e}")),
            }
        }
        "enable" | "disable" => {
            let Some(&name) = args.get(1) else {
                return ConsoleOutcome::err("Использование: user enable|disable <name>");
            };
            let flag = args[0] == "enable";
            if let Some(u) = s.users.iter_mut().find(|u| u.username == name) {
                u.enabled = flag;
                let mut out = ConsoleOutcome::info(vec![format!("OK: {name} enabled={flag}")]);
                out.dirty = true;
                out
            } else {
                ConsoleOutcome::err(format!("Пользователь '{name}' не найден"))
            }
        }
        "acl" => {
            if args.len() < 3 {
                return ConsoleOutcome::err("Использование: user acl <name> <r|w|rw|deny>");
            }
            let (r, w) = match args[2].to_lowercase().as_str() {
                "r" | "read" => (true, false),
                "w" | "write" => (false, true),
                "rw" | "readwrite" => (true, true),
                "deny" | "none" | "-" => (false, false),
                _ => return ConsoleOutcome::err("Права: r | w | rw | deny"),
            };
            if let Some(u) = s.users.iter_mut().find(|u| u.username == args[1]) {
                u.can_read = r;
                u.can_write = w;
                let mut out = ConsoleOutcome::info(vec![format!("OK: {} -> R:{r} W:{w}", args[1])]);
                out.dirty = true;
                out
            } else {
                ConsoleOutcome::err(format!("Пользователь '{}' не найден", args[1]))
            }
        }
        other => ConsoleOutcome::err(format!("Неизвестная подкоманда user '{other}'")),
    }
}

fn parse_u16_into(raw: &str, target: &mut u16) -> Option<&'static str> {
    match raw.parse::<u16>() {
        Ok(p) if p > 0 => {
            *target = p;
            None
        }
        _ => Some("Ожидается порт 1..65535"),
    }
}

fn parse_bool_into(raw: &str, target: &mut bool) -> Option<&'static str> {
    match raw.to_lowercase().as_str() {
        "1" | "true" | "on" | "yes" => {
            *target = true;
            None
        }
        "0" | "false" | "off" | "no" => {
            *target = false;
            None
        }
        _ => Some("Ожидается on|off (или true|false, 1|0)"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run_cmd(
        cmd: &str,
        settings: &mut StandaloneBrokerConfig,
        user_idx: &mut usize,
    ) -> ConsoleOutcome {
        let metrics = TelemetrySnapshot::default();
        let lang = LangPack::en();
        exec_core(cmd, settings, false, &metrics, &lang, user_idx, false)
    }

    #[test]
    fn autocomplete_commands_keys_and_users() {
        let mut cfg = StandaloneBrokerConfig::default();
        cfg.users.push(BrokerUser {
            username: "alice".into(),
            ..Default::default()
        });
        cfg.users.push(BrokerUser {
            username: "alex".into(),
            ..Default::default()
        });

        // Unique command prefix
        let (completed, list) = autocomplete_console("shut", &cfg);
        assert_eq!(completed, "shutdown ");
        assert!(list.is_none());

        // Ambiguous command prefix
        let (completed, list) = autocomplete_console("st", &cfg);
        assert_eq!(completed, "st");
        let list = list.expect("candidates");
        assert!(list.contains(&"start".to_string()));
        assert!(list.contains(&"stop".to_string()));
        assert!(list.contains(&"status".to_string()));
        assert!(list.contains(&"stats".to_string()));

        // Setting key prefix
        let (completed, _) = autocomplete_console("get ws_p", &cfg);
        assert_eq!(completed, "get ws_port ");

        // User subcommand + username
        let (completed, _) = autocomplete_console("user genk", &cfg);
        assert_eq!(completed, "user genkey ");

        let (completed, list) = autocomplete_console("user del al", &cfg);
        assert_eq!(completed, "user del al");
        let list = list.expect("user candidates");
        assert_eq!(list.len(), 2);
    }

    #[test]
    fn lifecycle_commands_produce_expected_actions() {
        let mut cfg = StandaloneBrokerConfig::default();
        let mut idx = 0;

        assert!(matches!(
            run_cmd("start", &mut cfg, &mut idx).action,
            Some(ConsoleAction::Start)
        ));
        assert!(matches!(
            run_cmd("stop", &mut cfg, &mut idx).action,
            Some(ConsoleAction::Stop)
        ));
        assert!(matches!(
            run_cmd("restart", &mut cfg, &mut idx).action,
            Some(ConsoleAction::Restart)
        ));
        assert!(matches!(
            run_cmd("shutdown", &mut cfg, &mut idx).action,
            Some(ConsoleAction::Shutdown)
        ));
        assert!(matches!(
            run_cmd("exit", &mut cfg, &mut idx).action,
            Some(ConsoleAction::Exit)
        ));
    }

    #[test]
    fn get_set_and_lang_commands() {
        let mut cfg = StandaloneBrokerConfig::default();
        let mut idx = 0;

        let out = run_cmd("get port", &mut cfg, &mut idx);
        assert!(out.ok);
        assert!(out.lines.iter().any(|l| l.contains("1883")));

        let out = run_cmd("set port 1884", &mut cfg, &mut idx);
        assert!(out.ok);
        assert!(out.dirty);
        assert_eq!(cfg.mqtt_port, 1884);

        let out = run_cmd("set port 0", &mut cfg, &mut idx);
        assert!(!out.ok);

        let out = run_cmd("set ws on", &mut cfg, &mut idx);
        assert!(out.ok);
        assert!(cfg.websocket_enabled);

        let out = run_cmd("lang ru", &mut cfg, &mut idx);
        assert!(out.ok);
        assert!(out.new_lang.is_some());
        assert_eq!(out.new_lang.unwrap().0, "ru");

        let out = run_cmd("lang /nonexistent_lang_12345.json", &mut cfg, &mut idx);
        assert!(!out.ok);
    }

    #[test]
    fn user_crud_and_acl_commands() {
        let mut cfg = StandaloneBrokerConfig::default();
        let mut idx = 0;

        let out = run_cmd("user add bob secret123", &mut cfg, &mut idx);
        assert!(out.ok);
        assert!(out.dirty);
        assert_eq!(cfg.users.len(), 1);
        assert_eq!(cfg.users[0].username, "bob");
        assert!(cfg.users[0].has_password());

        let out = run_cmd("user acl bob r", &mut cfg, &mut idx);
        assert!(out.ok);
        assert!(cfg.users[0].can_read);
        assert!(!cfg.users[0].can_write);

        let out = run_cmd("user disable bob", &mut cfg, &mut idx);
        assert!(out.ok);
        assert!(!cfg.users[0].enabled);

        let out = run_cmd("user enable bob", &mut cfg, &mut idx);
        assert!(out.ok);
        assert!(cfg.users[0].enabled);

        let out = run_cmd("user rename bob bobby", &mut cfg, &mut idx);
        assert!(out.ok);
        assert_eq!(cfg.users[0].username, "bobby");

        let out = run_cmd("user genkey dev1 rw", &mut cfg, &mut idx);
        assert!(out.ok);
        assert_eq!(cfg.users.len(), 2);
        assert!(out.lines.iter().any(|l| l.contains("mcb_")));

        let out = run_cmd("user del bobby", &mut cfg, &mut idx);
        assert!(out.ok);
        assert_eq!(cfg.users.len(), 1);
    }
}
