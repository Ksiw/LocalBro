//! User/ACL CRUD: Argon2id hashing, password file, ACL file, import/export.

use std::path::Path;

use super::{BrokerBridgeSettings, BrokerUser};
use crate::i18n::{message, ConsoleText};

pub fn render_password_file(users: &[BrokerUser], text: &ConsoleText) -> Result<String, String> {
    let mut out = String::new();
    for user in users.iter().filter(|u| u.enabled) {
        let username = user.username.trim();
        if username.is_empty() {
            continue;
        }
        let hash = if !user.password_hash.trim().is_empty() {
            user.password_hash.trim().to_string()
        } else {
            let password = user.password.trim();
            if password.is_empty() {
                continue;
            }
            mqtt5::broker::auth::PasswordAuthProvider::hash_password(password)
                .map_err(|e| text.diagnostic(&text.password_hash_failed, e))?
        };
        out.push_str(username);
        out.push(':');
        out.push_str(&hash);
        out.push('\n');
    }
    Ok(out)
}

pub fn import_users_from_file(
    path: &Path,
    users: &mut Vec<BrokerUser>,
    text: &ConsoleText,
) -> Result<usize, String> {
    let raw = std::fs::read_to_string(path)
        .map_err(|e| text.file_error(&text.file_read_failed, path, &e))?;
    let trimmed = raw.trim();
    if trimmed.starts_with('[') {
        let imported: Vec<BrokerUser> = serde_json::from_str(trimmed).map_err(|e| {
            text.diagnostic(&message(&text.invalid_json, &path.to_string_lossy()), e)
        })?;
        let mut count = 0;
        for mut u in imported {
            let name = u.username.trim().to_string();
            if name.is_empty() {
                continue;
            }
            u.username = name;
            if u.password_hash.is_empty() && !u.password.trim().is_empty() {
                let plain = u.password.clone();
                u.set_password(&plain)
                    .map_err(|e| text.diagnostic(&text.password_hash_failed, e))?;
            }
            upsert_user(users, u);
            count += 1;
        }
        return Ok(count);
    }

    let mut count = 0;
    for line in raw.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let mut parts = line.splitn(3, ':');
        let username = parts.next().unwrap_or("").trim();
        let secret = parts.next().unwrap_or("").trim();
        let acl = parts.next().unwrap_or("rw").trim().to_lowercase();
        if username.is_empty() || secret.is_empty() {
            continue;
        }
        let (can_read, can_write) = match acl.as_str() {
            "r" | "read" => (true, false),
            "w" | "write" => (false, true),
            "deny" | "none" | "-" => (false, false),
            _ => (true, true),
        };
        let mut u = BrokerUser {
            username: username.to_string(),
            enabled: true,
            can_read,
            can_write,
            ..Default::default()
        };
        if secret.starts_with("$argon2") {
            u.password_hash = secret.to_string();
        } else {
            u.set_password(secret)
                .map_err(|e| text.diagnostic(&text.password_hash_failed, e))?;
        }
        upsert_user(users, u);
        count += 1;
    }
    Ok(count)
}

pub fn export_users_to_file(
    path: &Path,
    users: &[BrokerUser],
    text: &ConsoleText,
) -> Result<usize, String> {
    let mut out = String::from("# username:argon2_hash:rw|r|w|deny\n");
    let mut count = 0;
    for u in users {
        let name = u.username.trim();
        if name.is_empty() {
            continue;
        }
        let hash = if !u.password_hash.trim().is_empty() {
            u.password_hash.trim().to_string()
        } else if !u.password.trim().is_empty() {
            mqtt5::broker::auth::PasswordAuthProvider::hash_password(u.password.trim())
                .map_err(|e| text.diagnostic(&text.password_hash_failed, e))?
        } else {
            continue;
        };
        let acl = match (u.can_read, u.can_write) {
            (true, true) => "rw",
            (true, false) => "r",
            (false, true) => "w",
            (false, false) => "deny",
        };
        out.push_str(&format!("{name}:{hash}:{acl}\n"));
        count += 1;
    }
    std::fs::write(path, out).map_err(|e| text.file_error(&text.file_write_failed, path, &e))?;
    Ok(count)
}

pub(super) fn upsert_user(users: &mut Vec<BrokerUser>, user: BrokerUser) {
    if let Some(existing) = users.iter_mut().find(|u| u.username == user.username) {
        *existing = user;
    } else {
        users.push(user);
    }
}

pub fn render_acl_file(
    users: &[BrokerUser],
    allow_anonymous: bool,
    bridge: &BrokerBridgeSettings,
) -> String {
    let mut rules = Vec::new();
    if bridge.enabled && !bridge.client_id.trim().is_empty() {
        rules.push(format!(
            "user {} topic # permission readwrite",
            acl_username(bridge.client_id.trim())
        ));
    }
    for user in users.iter().filter(|u| u.enabled) {
        let username = user.username.trim();
        if username.is_empty() {
            continue;
        }
        let username = acl_username(username);
        let permission = match (user.can_read, user.can_write) {
            (true, true) => "readwrite",
            (true, false) => "read",
            (false, true) => "write",
            (false, false) => "deny",
        };
        rules.push(format!("user {} topic # permission {permission}", username));
        if user.can_read {
            rules.push(format!("user {} topic $SYS/# permission read", username));
        }
    }
    if allow_anonymous {
        rules.push("user * topic # permission readwrite".to_string());
        rules.push("user * topic $SYS/# permission read".to_string());
    }
    rules.join("\n")
}

fn acl_username(username: &str) -> String {
    username.split_whitespace().collect::<Vec<_>>().join("_")
}
