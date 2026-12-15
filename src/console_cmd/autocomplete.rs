//! Tab-autocompletion for interactive console commands, setting keys, and users.

use crate::config::StandaloneBrokerConfig;
use crate::i18n::LangPack;

pub(super) const CONSOLE_COMMANDS: &[&str] = &[
    "help", "clear", "cls", "start", "stop", "restart", "save", "reset", "status", "stats",
    "config", "lang", "get", "set", "users", "user", "exit", "quit", "shutdown",
];

pub(super) const SETTING_KEYS: &[&str] = &[
    "bind",
    "port",
    "ws",
    "ws_port",
    "wss",
    "wss_port",
    "auth",
    "persist",
    "storage_dir",
    "max_subscriptions_per_client",
    "tls",
    "tls_port",
    "tls_cert",
    "tls_key",
    "tls_ca",
    "tls_verify_peer",
    "tls_fail_no_peer",
    "bridge",
    "bridge_tls",
    "bridge_ca",
    "bridge_host",
    "bridge_port",
    "bridge_proto",
    "bridge_client_id",
    "bridge_user",
    "bridge_fwd",
    "bridge_sub",
    "lang",
];

const USER_SUBCOMMANDS: &[&str] = &[
    "list", "add", "del", "rm", "rename", "passwd", "genkey", "import", "export", "enable",
    "disable", "acl",
];

/// Autocompletes a console input string against commands, setting keys, user subcommands, and usernames.
pub(crate) fn autocomplete_console(
    input: &str,
    settings: &StandaloneBrokerConfig,
) -> (String, Option<Vec<String>>) {
    let trailing_space = input.ends_with(' ');
    let words: Vec<&str> = input.split_whitespace().collect();
    let (head_prefix, arg_prefix, candidates): (&str, &str, Vec<String>) = if words.is_empty() {
        (
            "",
            "",
            CONSOLE_COMMANDS.iter().map(|s| (*s).to_string()).collect(),
        )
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
