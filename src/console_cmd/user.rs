//! Console `user` subcommand handlers.

use std::path::Path;

use crate::config::{
    export_users_to_file, generate_device_key, import_users_from_file, BrokerUser,
    StandaloneBrokerConfig,
};
use crate::i18n::{message, LangPack};

use super::exec::ConsoleOutcome;

pub(super) fn cmd_user(
    args: &[&str],
    s: &mut StandaloneBrokerConfig,
    lang: &LangPack,
    user_idx: &mut usize,
    allow_clipboard: bool,
) -> ConsoleOutcome {
    let text = &lang.console_text;
    let usage = |syntax: &str| ConsoleOutcome::err(format!("{}: {syntax}", text.usage));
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
                        if u.enabled {
                            &lang.on_label
                        } else {
                            &lang.off_label
                        },
                        u.can_read,
                        u.can_write,
                        if !u.has_password() {
                            &lang.users_no_password
                        } else {
                            &lang.users_pwd_argon2
                        }
                    )
                })
                .collect();
            ConsoleOutcome::info(lines)
        }
        "add" => {
            let Some(&name) = args.get(1) else {
                return usage("user add <name> [password]");
            };
            if s.users.iter().any(|u| u.username == name) {
                return ConsoleOutcome::err(message(&text.user_exists, name));
            }
            let mut user = BrokerUser {
                username: name.to_string(),
                ..Default::default()
            };
            if let Some(&pass) = args.get(2) {
                if let Err(e) = user.set_password(pass) {
                    return ConsoleOutcome::err(text.diagnostic(&text.password_hash_failed, e));
                }
            }
            s.users.push(user);
            let mut out =
                ConsoleOutcome::info(vec![format!("OK: {}", message(&text.user_added, name))]);
            out.dirty = true;
            out
        }
        "del" | "rm" => {
            let Some(&name) = args.get(1) else {
                return usage("user del <name>");
            };
            let before = s.users.len();
            s.users.retain(|u| u.username != name);
            if s.users.len() < before {
                if *user_idx >= s.users.len() && *user_idx > 0 {
                    *user_idx -= 1;
                }
                let mut out = ConsoleOutcome::info(vec![format!(
                    "OK: {}",
                    message(&text.user_deleted, name)
                )]);
                out.dirty = true;
                out
            } else {
                ConsoleOutcome::err(message(&text.user_missing, name))
            }
        }
        "rename" => {
            if args.len() < 3 {
                return usage("user rename <old> <new>");
            }
            if let Some(u) = s.users.iter_mut().find(|u| u.username == args[1]) {
                u.username = args[2].to_string();
                let mut out = ConsoleOutcome::info(vec![format!("OK: {} -> {}", args[1], args[2])]);
                out.dirty = true;
                out
            } else {
                ConsoleOutcome::err(message(&text.user_missing, args[1]))
            }
        }
        "passwd" => {
            if args.len() < 3 {
                return usage("user passwd <name> <password>");
            }
            if let Some(u) = s.users.iter_mut().find(|u| u.username == args[1]) {
                match u.set_password(args[2]) {
                    Ok(()) => {
                        let mut out = ConsoleOutcome::info(vec![format!(
                            "OK: {}",
                            message(&text.user_hash_updated, args[1])
                        )]);
                        out.dirty = true;
                        out
                    }
                    Err(e) => ConsoleOutcome::err(text.diagnostic(&text.password_hash_failed, e)),
                }
            } else {
                ConsoleOutcome::err(message(&text.user_missing, args[1]))
            }
        }
        "genkey" => {
            let Some(&name) = args.get(1) else {
                return usage("user genkey <name> [r|w|rw]");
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
                    return ConsoleOutcome::err(text.diagnostic(&text.password_hash_failed, e));
                }
            } else {
                let mut u = BrokerUser {
                    username: name.to_string(),
                    can_read: r,
                    can_write: w,
                    ..Default::default()
                };
                if let Err(e) = u.set_password(&key) {
                    return ConsoleOutcome::err(text.diagnostic(&text.password_hash_failed, e));
                }
                s.users.push(u);
            }
            if allow_clipboard {
                crate::tui::copy_to_terminal_clipboard(&key);
            }
            let mut out =
                ConsoleOutcome::info(vec![format!("OK: {name} | {}: {key}", text.one_time_key)]);
            out.dirty = true;
            out
        }
        "import" => {
            let Some(&path) = args.get(1) else {
                return usage("user import <file>");
            };
            match import_users_from_file(Path::new(path), &mut s.users, text) {
                Ok(n) => {
                    let mut out = ConsoleOutcome::info(vec![format!(
                        "OK: {}",
                        message(&text.users_imported, &n.to_string())
                    )]);
                    out.dirty = true;
                    out
                }
                Err(e) => ConsoleOutcome::err(format!("{}: {e}", text.error)),
            }
        }
        "export" => {
            let Some(&path) = args.get(1) else {
                return usage("user export <file>");
            };
            match export_users_to_file(Path::new(path), &s.users, text) {
                Ok(n) => ConsoleOutcome::info(vec![format!(
                    "OK: {}",
                    message(&text.users_exported, &n.to_string())
                )]),
                Err(e) => ConsoleOutcome::err(format!("{}: {e}", text.error)),
            }
        }
        "enable" | "disable" => {
            let Some(&name) = args.get(1) else {
                return usage("user enable|disable <name>");
            };
            let flag = args[0] == "enable";
            if let Some(u) = s.users.iter_mut().find(|u| u.username == name) {
                u.enabled = flag;
                let mut out = ConsoleOutcome::info(vec![format!("OK: {name} enabled={flag}")]);
                out.dirty = true;
                out
            } else {
                ConsoleOutcome::err(message(&text.user_missing, name))
            }
        }
        "acl" => {
            if args.len() < 3 {
                return usage("user acl <name> <r|w|rw|deny>");
            }
            let (r, w) = match args[2].to_lowercase().as_str() {
                "r" | "read" => (true, false),
                "w" | "write" => (false, true),
                "rw" | "readwrite" => (true, true),
                "deny" | "none" | "-" => (false, false),
                _ => return ConsoleOutcome::err(message(&text.expected, "r | w | rw | deny")),
            };
            if let Some(u) = s.users.iter_mut().find(|u| u.username == args[1]) {
                u.can_read = r;
                u.can_write = w;
                let mut out = ConsoleOutcome::info(vec![format!("OK: {} -> R:{r} W:{w}", args[1])]);
                out.dirty = true;
                out
            } else {
                ConsoleOutcome::err(message(&text.user_missing, args[1]))
            }
        }
        other => ConsoleOutcome::err(message(&text.user_unknown_command, other)),
    }
}
