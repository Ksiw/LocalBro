use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};

use mqtt5::broker::bridge::config::MqttVersion;
use mqtt5::broker::bridge::{BridgeConfig, BridgeDirection, BridgeProtocol};
use mqtt5::broker::config::{AuthConfig, BrokerConfig, StorageBackend, TlsConfig, WebSocketConfig};
use mqtt5::QoS;
use serde::{Deserialize, Serialize};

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
        let hash = mqtt5::broker::auth::PasswordAuthProvider::hash_password(trimmed)
            .map_err(|e| e.to_string())?;
        self.password_hash = hash;
        self.password.clear();
        Ok(())
    }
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
        settings: StandaloneBrokerConfig,
        path: Option<PathBuf>,
    },
    RawMqtt5(BrokerConfig),
}

/// Loads either a standalone JSON config or a raw `mqtt5::BrokerConfig`.
pub fn load_config_file(path: &Path) -> Result<LoadedConfig, String> {
    let raw = std::fs::read_to_string(path)
        .map_err(|e| format!("Не удалось прочитать конфиг {}: {e}", path.display()))?;
    let val: serde_json::Value = serde_json::from_str(&raw)
        .map_err(|e| format!("Ошибка разбора JSON в {}: {e}", path.display()))?;

    // Если передан готовый mqtt5::broker::BrokerConfig (например от mqtt_control_rs --managed)
    if val.get("bind_addresses").is_some() {
        let cfg: BrokerConfig = serde_json::from_value(val)
            .map_err(|e| format!("Ошибка разбора BrokerConfig: {e}"))?;
        return Ok(LoadedConfig::RawMqtt5(cfg));
    }

    let mut settings: StandaloneBrokerConfig = serde_json::from_value(val)
        .map_err(|e| format!("Ошибка разбора StandaloneBrokerConfig: {e}"))?;
    for user in &mut settings.users {
        if user.password_hash.trim().is_empty() && !user.password.trim().is_empty() {
            let plain = user.password.clone();
            user.set_password(&plain)?;
        }
    }
    Ok(LoadedConfig::Standalone {
        settings,
        path: Some(path.to_path_buf()),
    })
}

/// Persists a [`StandaloneBrokerConfig`] as pretty-printed JSON.
pub fn save_standalone_config(path: &Path, settings: &StandaloneBrokerConfig) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("Не удалось создать каталог {}: {e}", parent.display()))?;
        }
    }
    let json = serde_json::to_string_pretty(settings)
        .map_err(|e| format!("Ошибка сериализации конфига: {e}"))?;
    std::fs::write(path, json)
        .map_err(|e| format!("Не удалось записать {}: {e}", path.display()))
}

/// Validates [`StandaloneBrokerConfig`] fields (ports, TLS paths, bridge settings).
pub fn validate_settings(settings: &StandaloneBrokerConfig) -> Result<(), String> {
    if settings.mqtt_port == 0 {
        return Err("Порт MQTT не может быть 0".to_string());
    }
    if settings.websocket_enabled && settings.websocket_port == 0 {
        return Err("Порт WebSocket не может быть 0".to_string());
    }
    if settings.websocket_enabled && settings.websocket_port == settings.mqtt_port {
        return Err("Порт WebSocket не должен совпадать с портом MQTT".to_string());
    }
    if settings.tls.enabled {
        if settings.tls.port == 0 {
            return Err("Порт TLS не может быть 0".to_string());
        }
        if settings.tls.certfile.trim().is_empty() || settings.tls.keyfile.trim().is_empty() {
            return Err("Для TLS необходимо указать certfile и keyfile".to_string());
        }
        if settings.tls.verify_peer && settings.tls.cacertfile.trim().is_empty() {
            return Err("Для verify_peer необходимо указать cacertfile".to_string());
        }
    }
    if settings.require_auth
        && !settings
            .users
            .iter()
            .any(|u| u.enabled && !u.username.trim().is_empty() && u.has_password())
    {
        return Err(
            "При включённой авторизации нужен хотя бы один активный пользователь с паролем"
                .to_string(),
        );
    }
    Ok(())
}

/// Builds a validated `mqtt5::BrokerConfig`, writing runtime `passwords.txt` and `acl.txt`.
pub fn build_mqtt5_config(
    settings: &StandaloneBrokerConfig,
    runtime_dir: &Path,
) -> Result<BrokerConfig, String> {
    validate_settings(settings)?;
    std::fs::create_dir_all(runtime_dir)
        .map_err(|e| format!("Не удалось создать runtime-каталог: {e}"))?;

    let password_path = runtime_dir.join("passwords.txt");
    let acl_path = runtime_dir.join("acl.txt");
    let passwords = render_password_file(&settings.users)?;
    let allow_anonymous =
        !settings.require_auth && settings.users.iter().all(|user| !user.enabled);
    let acl = render_acl_file(&settings.users, !settings.require_auth, &settings.bridge);
    std::fs::write(&password_path, passwords)
        .map_err(|e| format!("Не удалось записать passwords.txt: {e}"))?;
    std::fs::write(&acl_path, acl)
        .map_err(|e| format!("Не удалось записать acl.txt: {e}"))?;

    let mut auth = if allow_anonymous {
        AuthConfig::new().with_allow_anonymous(true)
    } else {
        AuthConfig::new()
            .with_allow_anonymous(!settings.require_auth)
            .with_password_file(password_path)
            .with_acl_file(acl_path)
    };
    auth.rate_limit.enabled = false;

    let mut config = BrokerConfig {
        bind_addresses: vec![bind_address(&settings.bind_mode, settings.mqtt_port)],
        auth_config: auth,
        ..Default::default()
    };
    config.storage_config.backend = StorageBackend::Memory;
    config.storage_config.enable_persistence = settings.persist_retained;
    config.storage_config.persist_retained_only = true;
    if let Some(dir) = &settings.storage_dir {
        if !dir.trim().is_empty() {
            config.storage_config.base_dir = PathBuf::from(dir.trim());
        }
    } else {
        config.storage_config.base_dir = runtime_dir.join("storage");
    }

    if settings.websocket_enabled {
        config.websocket_config = Some(
            WebSocketConfig::new()
                .with_bind_address(bind_address(&settings.bind_mode, settings.websocket_port))
                .with_path("/mqtt"),
        );
    }

    if settings.tls.enabled {
        let mut tls = TlsConfig::new(
            settings.tls.certfile.trim().into(),
            settings.tls.keyfile.trim().into(),
        )
        .with_bind_address(bind_address(&settings.bind_mode, settings.tls.port))
        .with_require_client_cert(settings.tls.verify_peer && settings.tls.fail_if_no_peer_cert);
        if settings.tls.verify_peer {
            tls = tls.with_ca_file(settings.tls.cacertfile.trim().into());
        }
        config.tls_config = Some(tls);

        if settings.websocket_tls_enabled {
            config.websocket_tls_config = Some(
                WebSocketConfig::new()
                    .with_bind_address(bind_address(
                        &settings.bind_mode,
                        settings.websocket_tls_port,
                    ))
                    .with_path("/mqtt")
                    .with_tls(true),
            );
        }
    }

    if let Some(bridge) = broker_bridge_config(&settings.bridge) {
        config.bridges.push(bridge);
    }

    config.validate().map_err(|e| e.to_string())?;
    Ok(config)
}

fn bind_address(mode: &BrokerBindMode, port: u16) -> SocketAddr {
    let ip = match mode {
        BrokerBindMode::LocalOnly => IpAddr::V4(Ipv4Addr::LOCALHOST),
        BrokerBindMode::LocalNetwork => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
    };
    SocketAddr::new(ip, port)
}

fn broker_bridge_config(bridge: &BrokerBridgeSettings) -> Option<BridgeConfig> {
    if !bridge.enabled || bridge.host.trim().is_empty() {
        return None;
    }
    let mut config = BridgeConfig::new(
        "localbro_bridge",
        format!("{}:{}", bridge.host.trim(), bridge.port),
    );
    config.protocol = if bridge.use_tls {
        BridgeProtocol::Tls
    } else {
        BridgeProtocol::Tcp
    };
    config.use_tls = bridge.use_tls;
    if bridge.use_tls && !bridge.ca_certfile.trim().is_empty() {
        config.ca_file = Some(bridge.ca_certfile.trim().to_string());
    }
    config.protocol_version = match bridge.proto {
        BrokerBridgeProto::Mqtt311 => MqttVersion::V311,
        BrokerBridgeProto::Mqtt5 => MqttVersion::V50,
    };
    config.client_id = bridge.client_id.trim().to_string();
    if !bridge.username.trim().is_empty() {
        config.username = Some(bridge.username.trim().to_string());
    }
    if !bridge.password.trim().is_empty() {
        config.password = Some(bridge.password.trim().to_string());
    }
    config.clean_start = false;
    config.connection_retries = 2;

    if !bridge.forward_topic.trim().is_empty() {
        config = config.add_topic(
            bridge.forward_topic.trim(),
            BridgeDirection::Out,
            QoS::AtLeastOnce,
        );
    }
    if !bridge.subscription_topic.trim().is_empty() {
        config = config.add_topic(
            bridge.subscription_topic.trim(),
            BridgeDirection::In,
            QoS::AtLeastOnce,
        );
    }
    if config.topics.is_empty() {
        return None;
    }
    Some(config)
}

pub fn render_password_file(users: &[BrokerUser]) -> Result<String, String> {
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
                .map_err(|e| e.to_string())?
        };
        out.push_str(username);
        out.push(':');
        out.push_str(&hash);
        out.push('\n');
    }
    Ok(out)
}

pub fn import_users_from_file(path: &Path, users: &mut Vec<BrokerUser>) -> Result<usize, String> {
    let raw = std::fs::read_to_string(path)
        .map_err(|e| format!("Не удалось прочитать {}: {e}", path.display()))?;
    let trimmed = raw.trim();
    if trimmed.starts_with('[') {
        let imported: Vec<BrokerUser> = serde_json::from_str(trimmed)
            .map_err(|e| format!("Ошибка JSON в {}: {e}", path.display()))?;
        let mut count = 0;
        for mut u in imported {
            let name = u.username.trim().to_string();
            if name.is_empty() {
                continue;
            }
            u.username = name;
            if u.password_hash.is_empty() && !u.password.trim().is_empty() {
                let plain = u.password.clone();
                u.set_password(&plain)?;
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
            u.set_password(secret)?;
        }
        upsert_user(users, u);
        count += 1;
    }
    Ok(count)
}

pub fn export_users_to_file(path: &Path, users: &[BrokerUser]) -> Result<usize, String> {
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
                .map_err(|e| e.to_string())?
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
    std::fs::write(path, out)
        .map_err(|e| format!("Не удалось записать {}: {e}", path.display()))?;
    Ok(count)
}

fn upsert_user(users: &mut Vec<BrokerUser>, user: BrokerUser) {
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

fn default_language() -> String {
    "en".to_string()
}
fn default_true() -> bool {
    true
}
fn default_mqtt_port() -> u16 {
    1883
}
fn default_ws_port() -> u16 {
    9001
}
fn default_wss_port() -> u16 {
    9443
}
fn default_tls_port() -> u16 {
    8883
}
fn default_bridge_client_id() -> String {
    "localbro_bridge".to_string()
}
fn default_bridge_forward_topic() -> String {
    "#".to_string()
}
fn default_bridge_sub_topic() -> String {
    "#".to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("localbro_cfg_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    #[test]
    fn defaults_and_auto_start_serde_roundtrip() {
        let def = StandaloneBrokerConfig::default();
        assert!(def.auto_start);
        assert_eq!(def.language, "en");

        // Missing auto_start and language in JSON must use defaults (true and "en").
        let minimal: StandaloneBrokerConfig = serde_json::from_str("{}").expect("deserialize empty");
        assert!(minimal.auto_start);
        assert_eq!(minimal.language, "en");

        // Explicit auto_start=false must round-trip.
        let mut custom = StandaloneBrokerConfig::default();
        custom.auto_start = false;
        custom.language = "ru".into();
        let json = serde_json::to_string(&custom).expect("serialize");
        let back: StandaloneBrokerConfig = serde_json::from_str(&json).expect("deserialize");
        assert!(!back.auto_start);
        assert_eq!(back.language, "ru");
    }

    #[test]
    fn broker_user_password_hashing_acl_and_genkey() {
        let key = generate_device_key();
        assert!(key.starts_with("mcb_"));
        assert_eq!(key.len(), 28);

        let mut u = BrokerUser {
            username: "sensor1".into(),
            can_read: true,
            can_write: false,
            ..Default::default()
        };
        assert!(!u.has_password());
        u.set_password("secret-123").expect("hash password");
        assert!(u.has_password());
        assert!(u.password.is_empty());
        assert!(u.password_hash.starts_with("$argon2"));

        let pw_file = render_password_file(&[u.clone()]).expect("render password file");
        assert!(pw_file.contains("sensor1:$argon2"));

        let acl = render_acl_file(&[u], false, &BrokerBridgeSettings::default());
        assert!(acl.contains("user sensor1 topic # permission read"));
        assert!(!acl.contains("permission readwrite"));

        let mut u2 = BrokerUser {
            username: "admin".into(),
            can_read: true,
            can_write: true,
            ..Default::default()
        };
        u2.set_password("pw").expect("hash");
        let acl2 = render_acl_file(&[u2], false, &BrokerBridgeSettings::default());
        assert!(acl2.contains("user admin topic # permission readwrite"));
    }

    #[test]
    fn build_mqtt5_config_with_ws_tls_auth_and_bridge() {
        let dir = temp_dir("full");
        let cert = dir.join("cert.pem");
        let key = dir.join("key.pem");
        let ca = dir.join("ca.pem");
        std::fs::write(&cert, "dummy-cert").unwrap();
        std::fs::write(&key, "dummy-key").unwrap();
        std::fs::write(&ca, "dummy-ca").unwrap();

        let mut user = BrokerUser {
            username: "dev1".into(),
            ..Default::default()
        };
        user.set_password("pass123").unwrap();

        let mut cfg = StandaloneBrokerConfig::default();
        cfg.bind_mode = BrokerBindMode::LocalOnly;
        cfg.require_auth = true;
        cfg.users.push(user);
        cfg.websocket_enabled = true;
        cfg.websocket_port = 8083;
        cfg.websocket_tls_enabled = true;
        cfg.websocket_tls_port = 8084;
        cfg.tls = BrokerTlsSettings {
            enabled: true,
            port: 8883,
            certfile: cert.to_string_lossy().into(),
            keyfile: key.to_string_lossy().into(),
            cacertfile: ca.to_string_lossy().into(),
            verify_peer: true,
            fail_if_no_peer_cert: true,
        };
        cfg.bridge = BrokerBridgeSettings {
            enabled: true,
            host: "broker.example.com".into(),
            port: 1883,
            proto: BrokerBridgeProto::Mqtt5,
            client_id: "bridge-1".into(),
            ..Default::default()
        };

        let built = build_mqtt5_config(&cfg, &dir).expect("valid full config");
        assert_eq!(built.bind_addresses[0].port(), 1883);
        assert!(built.bind_addresses[0].ip().is_loopback());
        assert!(built.websocket_config.is_some());
        assert!(built.tls_config.is_some());
        assert!(built.websocket_tls_config.is_some());
        assert!(!built.auth_config.allow_anonymous);
        assert_eq!(built.bridges.len(), 1);
        assert!(dir.join("passwords.txt").exists());
        assert!(dir.join("acl.txt").exists());

        let _ = std::fs::remove_dir_all(&dir);
    }
}
