//! Tests for the config module.

use super::users::{render_acl_file, render_password_file};
use super::*;

fn temp_dir(name: &str) -> std::path::PathBuf {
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
    assert_eq!(def.bind_mode, BrokerBindMode::LocalNetwork);

    // Missing auto_start and language in JSON must use defaults (true and "en").
    let minimal: StandaloneBrokerConfig = serde_json::from_str("{}").expect("deserialize empty");
    assert!(minimal.auto_start);
    assert_eq!(minimal.language, "en");
    assert_eq!(minimal.bind_mode, BrokerBindMode::LocalNetwork);
    assert_eq!(minimal.max_subscriptions_per_client, 512);

    // Explicit auto_start=false must round-trip.
    let custom = StandaloneBrokerConfig {
        auto_start: false,
        language: "ru".into(),
        ..Default::default()
    };
    let json = serde_json::to_string(&custom).expect("serialize");
    let back: StandaloneBrokerConfig = serde_json::from_str(&json).expect("deserialize");
    assert!(!back.auto_start);
    assert_eq!(back.language, "ru");
}

#[test]
fn subscription_limit_reaches_broker_config() {
    for limit in [0, 1024] {
        let settings = StandaloneBrokerConfig {
            max_subscriptions_per_client: limit,
            persist_retained: false,
            ..Default::default()
        };
        let json = serde_json::to_string(&settings).expect("serialize");
        let loaded = serde_json::from_str(&json).expect("deserialize");
        let config = build_mqtt5_config(
            &loaded,
            Path::new("."),
            &crate::i18n::ConsoleText::default(),
        )
        .expect("build MQTT config");
        assert_eq!(config.max_subscriptions_per_client, limit);
    }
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

    let pw_file = render_password_file(&[u.clone()], &crate::i18n::ConsoleText::default())
        .expect("render password file");
    assert!(pw_file.contains("sensor1:$argon2"));

    let acl = render_acl_file(&[u], false);
    assert!(acl.contains("user sensor1 topic # permission read"));
    assert!(!acl.contains("permission readwrite"));

    let mut u2 = BrokerUser {
        username: "admin".into(),
        can_read: true,
        can_write: true,
        ..Default::default()
    };
    u2.set_password("pw").expect("hash");
    let acl2 = render_acl_file(&[u2], false);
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

    let cfg = StandaloneBrokerConfig {
        bind_mode: BrokerBindMode::LocalOnly,
        require_auth: true,
        users: vec![user],
        websocket_enabled: true,
        websocket_port: 8083,
        websocket_tls_enabled: true,
        websocket_tls_port: 8084,
        tls: BrokerTlsSettings {
            enabled: true,
            port: 8883,
            certfile: cert.to_string_lossy().into(),
            keyfile: key.to_string_lossy().into(),
            cacertfile: ca.to_string_lossy().into(),
            verify_peer: true,
            fail_if_no_peer_cert: true,
        },
        bridge: BrokerBridgeSettings {
            enabled: true,
            host: "broker.example.com".into(),
            port: 1883,
            proto: BrokerBridgeProto::Mqtt5,
            client_id: "bridge-1".into(),
            forward_topic: "sensors/#".into(),
            subscription_topic: "commands/#".into(),
            ..Default::default()
        },
        ..Default::default()
    };

    let error = check_standalone_config(&cfg, &crate::i18n::ConsoleText::default())
        .expect_err("invalid TLS certificate");
    assert_eq!(error, "Could not load the TLS certificate or key");
    std::fs::remove_file(cert).unwrap();
    let error = check_standalone_config(&cfg, &crate::i18n::ConsoleText::default())
        .expect_err("missing TLS certificate");
    assert_eq!(error, "Could not load the TLS certificate or key");
    assert!(!dir.join("passwords.txt").exists());
    let built = build_mqtt5_config(&cfg, &dir, &crate::i18n::ConsoleText::default())
        .expect("valid full config");
    assert_eq!(built.bind_addresses[0].port(), 1883);
    assert!(built.bind_addresses[0].ip().is_loopback());
    assert!(built.websocket_config.is_some());
    assert!(built.tls_config.is_some());
    assert!(built.websocket_tls_config.is_some());
    assert!(!built.auth_config.allow_anonymous);
    assert!(built.auth_config.rate_limit.enabled);
    assert_eq!(built.max_packet_size, 1024 * 1024);
    assert_eq!(built.max_subscriptions_per_client, 512);
    assert_eq!(built.max_retained_messages, 4096);
    assert_eq!(built.max_retained_message_size, 64 * 1024);
    assert_eq!(built.bridges.len(), 1);
    let local = built.bridges[0].local_username.as_deref().unwrap();
    let secret = built.bridges[0].local_password.as_deref().unwrap();
    let passwords = std::fs::read_to_string(dir.join("passwords.txt")).unwrap();
    assert!(passwords.contains(&format!("{local}:$argon2")));
    assert!(!passwords.contains(secret));
    let acl = std::fs::read_to_string(dir.join("acl.txt")).unwrap();
    assert!(!acl.contains("user bridge-1 "));
    assert!(acl.contains(&format!("assign {local} {local}")));
    assert!(acl.contains(&format!("role {local} topic sensors/# permission read")));
    assert!(acl.contains(&format!("role {local} topic commands/# permission write")));
    assert!(!acl.contains(&format!("role {local} topic # ")));
    assert!(dir.join("passwords.txt").exists());
    assert!(dir.join("acl.txt").exists());

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn saves_a_complete_private_config_on_replace() {
    let dir = temp_dir("save");
    let path = dir.join("broker.json");
    let mut settings = StandaloneBrokerConfig::default();
    save_standalone_config(&path, &settings, &crate::i18n::ConsoleText::default())
        .expect("write default config");
    settings.mqtt_port = 1889;
    save_standalone_config(&path, &settings, &crate::i18n::ConsoleText::default())
        .expect("replace config");
    let LoadedConfig::Standalone { settings, .. } =
        load_config_file(&path, &crate::i18n::ConsoleText::default()).expect("read config")
    else {
        panic!("expected standalone config");
    };
    assert_eq!(settings.mqtt_port, 1889);
    assert_eq!(std::fs::read_dir(&dir).expect("list directory").count(), 1);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let permissions = std::fs::metadata(&path)
            .expect("config metadata")
            .permissions();
        assert_eq!(permissions.mode() & 0o777, 0o600);
    }
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn websocket_ports_default_only_when_missing() {
    let empty: StandaloneBrokerConfig = serde_json::from_str("{}").unwrap();
    for config in [StandaloneBrokerConfig::default(), empty] {
        assert_eq!(config.websocket_port, 8083);
        assert_eq!(config.websocket_tls_port, 8084);
    }

    let saved: StandaloneBrokerConfig =
        serde_json::from_str(r#"{"websocket_port":9001,"websocket_tls_port":9443}"#).unwrap();
    assert_eq!(saved.websocket_port, 9001);
    assert_eq!(saved.websocket_tls_port, 9443);
}
