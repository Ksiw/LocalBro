//! Broker configuration: types, loading, saving, validation.
//!
//! Sub-modules:
//! - [`mqtt_builder`] – builds a `bro_core::BrokerConfig` from [`StandaloneBrokerConfig`].
//! - [`users`] – user/ACL CRUD and password helpers.

use std::path::{Path, PathBuf};

use bro_core::broker::config::BrokerConfig;
use serde::{Deserialize, Serialize};

mod files;
pub mod mqtt_builder;
pub mod users;

#[cfg(test)]
mod tests;

// ── Re-exports so the rest of the crate still uses `crate::config::*` ──────
pub use mqtt_builder::{build_mqtt5_config, check_standalone_config, check_tls_config};
pub use users::{export_users_to_file, import_users_from_file};

// ── Serialization helpers (private but used across this module) ─────────────
pub(crate) fn default_language() -> String {
    "en".to_string()
}
pub(crate) fn default_true() -> bool {
    true
}
pub(crate) fn default_mqtt_port() -> u16 {
    1883
}
fn default_max_subscriptions_per_client() -> usize {
    512
}
pub(crate) fn default_ws_port() -> u16 {
    9001
}
pub(crate) fn default_wss_port() -> u16 {
    9443
}
pub(crate) fn default_tls_port() -> u16 {
    8883
}
pub(crate) fn default_bridge_client_id() -> String {
    "localbro_bridge".to_string()
}
pub(crate) fn default_bridge_forward_topic() -> String {
    "#".to_string()
}
pub(crate) fn default_bridge_sub_topic() -> String {
    "#".to_string()
}

// ── Types ───────────────────────────────────────────────────────────────────

/// Network interface binding mode for broker listeners.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, Default)]
pub enum BrokerBindMode {
    LocalOnly,
    #[default]
    LocalNetwork,
}

/// MQTT protocol version used for outbound bridge connections.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, Default)]
pub enum BrokerBridgeProto {
    #[default]
    Mqtt311,
    Mqtt5,
}

/// Configured broker user account with Argon2id password hash and read/write ACL flags.
#[derive(Serialize, Deserialize, Clone)]
pub struct BrokerUser {
    #[serde(default)]
    pub username: String,
    #[serde(default, skip_serializing)]
    pub password: String,
    #[serde(default)]
    pub password_hash: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_true")]
    pub can_read: bool,
    #[serde(default = "default_true")]
    pub can_write: bool,
}

impl Default for BrokerUser {
    fn default() -> Self {
        Self {
            username: String::new(),
            password: String::new(),
            password_hash: String::new(),
            enabled: true,
            can_read: true,
            can_write: true,
        }
    }
}

impl BrokerUser {
    pub fn has_password(&self) -> bool {
        !self.password_hash.trim().is_empty() || !self.password.trim().is_empty()
    }

    pub fn set_password(&mut self, plain: &str) -> Result<(), String> {
        let trimmed = plain.trim();
        if trimmed.is_empty() {
            self.password.clear();
            self.password_hash.clear();
            return Ok(());
        }
        let hash = bro_core::broker::auth::PasswordAuthProvider::hash_password(trimmed)
            .map_err(|e| e.to_string())?;
        self.password_hash = hash;
        self.password.clear();
        Ok(())
    }
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct BrokerTlsSettings {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_tls_port")]
    pub port: u16,
    #[serde(default)]
    pub certfile: String,
    #[serde(default)]
    pub keyfile: String,
    #[serde(default)]
    pub cacertfile: String,
    #[serde(default)]
    pub verify_peer: bool,
    #[serde(default)]
    pub fail_if_no_peer_cert: bool,
}

impl Default for BrokerTlsSettings {
    fn default() -> Self {
        Self {
            enabled: false,
            port: default_tls_port(),
            certfile: String::new(),
            keyfile: String::new(),
            cacertfile: String::new(),
            verify_peer: false,
            fail_if_no_peer_cert: false,
        }
    }
}

#[derive(Serialize, Deserialize, Clone)]
pub struct BrokerBridgeSettings {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub use_tls: bool,
    #[serde(default)]
    pub ca_certfile: String,
    #[serde(default)]
    pub host: String,
    #[serde(default = "default_mqtt_port")]
    pub port: u16,
    #[serde(default)]
    pub proto: BrokerBridgeProto,
    #[serde(default = "default_bridge_client_id")]
    pub client_id: String,
    #[serde(default)]
    pub username: String,
    #[serde(default)]
    pub password: String,
    #[serde(default = "default_bridge_forward_topic")]
    pub forward_topic: String,
    #[serde(default = "default_bridge_sub_topic")]
    pub subscription_topic: String,
}

impl Default for BrokerBridgeSettings {
    fn default() -> Self {
        Self {
            enabled: false,
            use_tls: false,
            ca_certfile: String::new(),
            host: String::new(),
            port: default_mqtt_port(),
            proto: BrokerBridgeProto::default(),
            client_id: default_bridge_client_id(),
            username: String::new(),
            password: String::new(),
            forward_topic: default_bridge_forward_topic(),
            subscription_topic: default_bridge_sub_topic(),
        }
    }
}

#[derive(Serialize, Deserialize, Clone)]
pub struct StandaloneBrokerConfig {
    #[serde(default = "default_language")]
    pub language: String,
    #[serde(default = "default_true")]
    pub auto_start: bool,
    #[serde(default)]
    pub bind_mode: BrokerBindMode,
    #[serde(default = "default_mqtt_port")]
    pub mqtt_port: u16,
    #[serde(default = "default_max_subscriptions_per_client")]
    pub max_subscriptions_per_client: usize,
    #[serde(default)]
    pub websocket_enabled: bool,
    #[serde(default = "default_ws_port")]
    pub websocket_port: u16,
    #[serde(default)]
    pub websocket_tls_enabled: bool,
    #[serde(default = "default_wss_port")]
    pub websocket_tls_port: u16,
    #[serde(default)]
    pub require_auth: bool,
    #[serde(default)]
    pub persist_retained: bool,
    #[serde(default)]
    pub storage_dir: Option<String>,
    #[serde(default)]
    pub tls: BrokerTlsSettings,
    #[serde(default)]
    pub bridge: BrokerBridgeSettings,
    #[serde(default)]
    pub users: Vec<BrokerUser>,
}

impl Default for StandaloneBrokerConfig {
    fn default() -> Self {
        Self {
            language: default_language(),
            auto_start: true,
            bind_mode: BrokerBindMode::LocalNetwork,
            mqtt_port: default_mqtt_port(),
            max_subscriptions_per_client: default_max_subscriptions_per_client(),
            websocket_enabled: false,
            websocket_port: default_ws_port(),
            websocket_tls_enabled: false,
            websocket_tls_port: default_wss_port(),
            require_auth: false,
            persist_retained: true,
            storage_dir: None,
            tls: BrokerTlsSettings::default(),
            bridge: BrokerBridgeSettings::default(),
            users: Vec::new(),
        }
    }
}

pub enum LoadedConfig {
    Standalone {
        settings: Box<StandaloneBrokerConfig>,
        path: Option<PathBuf>,
    },
    RawMqtt5(Box<BrokerConfig>),
}

/// Loads either a standalone JSON config or a raw `bro_core::BrokerConfig`.
pub fn load_config_file(
    path: &Path,
    text: &crate::i18n::ConsoleText,
) -> Result<LoadedConfig, String> {
    let raw = std::fs::read_to_string(path)
        .map_err(|e| text.file_error(&text.file_read_failed, path, &e))?;
    let val: serde_json::Value = serde_json::from_str(&raw).map_err(|e| {
        text.diagnostic(
            &crate::i18n::message(&text.invalid_json, &path.to_string_lossy()),
            e,
        )
    })?;

    // A raw bro_core::broker::BrokerConfig is also accepted (for example from mqtt_control_rs --managed).
    if val.get("bind_addresses").is_some() {
        let cfg: BrokerConfig =
            serde_json::from_value(val).map_err(|e| text.diagnostic(&text.config_invalid, e))?;
        return Ok(LoadedConfig::RawMqtt5(Box::new(cfg)));
    }

    let mut settings: StandaloneBrokerConfig =
        serde_json::from_value(val).map_err(|e| text.diagnostic(&text.config_invalid, e))?;
    for user in &mut settings.users {
        if user.password_hash.trim().is_empty() && !user.password.trim().is_empty() {
            let plain = user.password.clone();
            user.set_password(&plain)
                .map_err(|e| text.diagnostic(&text.password_hash_failed, e))?;
        }
    }
    Ok(LoadedConfig::Standalone {
        settings: Box::new(settings),
        path: Some(path.to_path_buf()),
    })
}

/// Persists a [`StandaloneBrokerConfig`] as pretty-printed JSON.
pub fn save_standalone_config(
    path: &Path,
    settings: &StandaloneBrokerConfig,
    text: &crate::i18n::ConsoleText,
) -> Result<(), String> {
    let json = serde_json::to_string_pretty(settings)
        .map_err(|e| text.diagnostic(&text.file_encode_failed, e))?;
    files::write_private_file(path, json.as_bytes())
        .map_err(|e| text.file_error(&text.file_write_failed, path, &e))
}

/// Validates [`StandaloneBrokerConfig`] fields (ports, TLS paths, bridge settings).
fn validate_settings(
    settings: &StandaloneBrokerConfig,
    text: &crate::i18n::ConsoleText,
) -> Result<(), String> {
    if settings.mqtt_port == 0 {
        return Err(text.mqtt_port_zero.clone());
    }
    if settings.websocket_enabled && settings.websocket_port == 0 {
        return Err(text.ws_port_zero.clone());
    }
    if settings.websocket_enabled && settings.websocket_port == settings.mqtt_port {
        return Err(text.port_conflict.clone());
    }
    if settings.tls.enabled {
        if settings.tls.port == 0 {
            return Err(text.tls_port_zero.clone());
        }
        if settings.tls.certfile.trim().is_empty() || settings.tls.keyfile.trim().is_empty() {
            return Err(text.tls_needs_keys.clone());
        }
        if settings.tls.verify_peer && settings.tls.cacertfile.trim().is_empty() {
            return Err(text.tls_needs_ca.clone());
        }
    }
    if settings.require_auth
        && !settings
            .users
            .iter()
            .any(|u| u.enabled && !u.username.trim().is_empty() && u.has_password())
    {
        return Err(text.auth_needs_user.clone());
    }
    Ok(())
}

/// Generates a random `mcb_`-prefixed 24-character device key.
pub fn generate_device_key() -> String {
    use rand::RngExt;
    const ALPHABET: &[u8] = b"ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz23456789";
    let mut rng = rand::rng();
    let mut out = String::from("mcb_");
    for _ in 0..24 {
        let idx = rng.random_range(0..ALPHABET.len());
        out.push(ALPHABET[idx] as char);
    }
    out
}
