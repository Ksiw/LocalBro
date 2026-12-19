//! Builds a validated `bro_core::BrokerConfig` from [`StandaloneBrokerConfig`].

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};

use bro_core::broker::bridge::config::MqttVersion;
use bro_core::broker::bridge::{BridgeConfig, BridgeDirection, BridgeProtocol};
use bro_core::broker::config::{
    AuthConfig, BrokerConfig, StorageBackend, TlsConfig, WebSocketConfig,
};
use bro_core::broker::tls_acceptor::TlsAcceptorConfig;
use bro_core::{MqttError, QoS};

use super::{BrokerBindMode, BrokerBridgeProto, BrokerBridgeSettings, StandaloneBrokerConfig};
use crate::config::users::render_acl_file;
use crate::config::users::render_password_file;
use crate::config::validate_settings;
use crate::i18n::{message, ConsoleText};

/// Builds a validated `bro_core::BrokerConfig`, writing runtime `passwords.txt` and `acl.txt`.
pub fn build_mqtt5_config(
    settings: &StandaloneBrokerConfig,
    runtime_dir: &Path,
    text: &ConsoleText,
) -> Result<BrokerConfig, String> {
    build_config(settings, runtime_dir, true, text)
}

pub fn check_standalone_config(
    settings: &StandaloneBrokerConfig,
    text: &ConsoleText,
) -> Result<(), String> {
    let config = build_config(settings, Path::new("."), false, text)?;
    check_tls_config(&config, text)
}

pub fn check_tls_config(config: &BrokerConfig, text: &ConsoleText) -> Result<(), String> {
    bro_core::broker::reactor::MioBroker::validate(config)?;
    if let Some(tls) = &config.tls_config {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .map_err(|error| message(&text.runtime_failed, text.io_error(&error)))?;
        runtime
            .block_on(async {
                TlsAcceptorConfig::from_broker_config(tls)
                    .await?
                    .build_acceptor()?;
                Ok(())
            })
            .map_err(|error: MqttError| text.diagnostic(&text.tls_config_invalid, error))?;
    } else if config.websocket_tls_config.is_some() {
        return Err(text.wss_requires_tls.clone());
    }
    Ok(())
}

fn build_config(
    settings: &StandaloneBrokerConfig,
    runtime_dir: &Path,
    write_files: bool,
    text: &ConsoleText,
) -> Result<BrokerConfig, String> {
    validate_settings(settings, text)?;

    let password_path = runtime_dir.join("passwords.txt");
    let acl_path = runtime_dir.join("acl.txt");
    let allow_anonymous = !settings.require_auth && settings.users.iter().all(|user| !user.enabled);

    let mut bridge = broker_bridge_config(&settings.bridge);
    let mut auth = if allow_anonymous {
        AuthConfig::new().with_allow_anonymous(true)
    } else {
        let mut passwords = render_password_file(&settings.users, text)?;
        let mut acl = render_acl_file(&settings.users, !settings.require_auth);
        if let Some(bridge) = &mut bridge {
            provision_local_bridge(bridge, &mut passwords, &mut acl, text)?;
        }
        if write_files {
            super::files::write_private_file(&password_path, passwords.as_bytes())
                .map_err(|e| text.file_error(&text.file_write_failed, &password_path, &e))?;
            super::files::write_private_file(&acl_path, acl.as_bytes())
                .map_err(|e| text.file_error(&text.file_write_failed, &acl_path, &e))?;
        }
        AuthConfig::new()
            .with_allow_anonymous(!settings.require_auth)
            .with_password_file(password_path)
            .with_acl_file(acl_path)
    };
    auth.rate_limit.enabled = !allow_anonymous;

    let mut config = BrokerConfig {
        bind_addresses: vec![bind_address(&settings.bind_mode, settings.mqtt_port)],
        auth_config: auth,
        max_clients: 1_000_000,
        max_packet_size: 1024 * 1024,
        max_subscriptions_per_client: settings.max_subscriptions_per_client,
        max_retained_messages: 4096,
        max_retained_message_size: 64 * 1024,
        ..Default::default()
    };
    config.storage_config.backend = StorageBackend::Memory;
    config.storage_config.enable_persistence = settings.persist_retained;
    config.storage_config.persist_retained_only = true;
    config.storage_config.base_dir = settings
        .storage_dir
        .as_deref()
        .map(str::trim)
        .filter(|dir| !dir.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| runtime_dir.join("storage"));
    if write_files && settings.persist_retained {
        super::files::private_dir(&config.storage_config.base_dir)
            .map_err(|e| message(&text.storage_create_failed, text.io_error(&e)))?;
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

    if let Some(bridge) = bridge {
        config.bridges.push(bridge);
    }

    config
        .validate()
        .map_err(|error| text.mqtt_error(&error).to_string())?;
    Ok(config)
}

fn bind_address(mode: &BrokerBindMode, port: u16) -> SocketAddr {
    let ip = match mode {
        BrokerBindMode::LocalOnly => IpAddr::V4(Ipv4Addr::LOCALHOST),
        BrokerBindMode::LocalNetwork => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
    };
    SocketAddr::new(ip, port)
}

// Never grant local rights to a user just because their name matches a
// remote client ID. Only the hash of the per-start secret reaches disk.
fn provision_local_bridge(
    bridge: &mut BridgeConfig,
    passwords: &mut String,
    acl: &mut String,
    text: &ConsoleText,
) -> Result<(), String> {
    let name = format!("localbro_{}", super::generate_device_key());
    let secret = super::generate_device_key();
    for mapping in &bridge.topics {
        if mapping.pattern.chars().any(char::is_whitespace) {
            return Err("Bridge filter cannot contain whitespace in the ACL file".into());
        }
        let permission = match mapping.direction {
            BridgeDirection::In => "write",
            BridgeDirection::Out => "read",
            BridgeDirection::Both => "readwrite",
        };
        // Role grants combine when inbound and outbound filters overlap.
        acl.push_str(&format!(
            "\nrole {name} topic {} permission {permission}",
            mapping.pattern
        ));
    }
    acl.push_str(&format!("\nassign {name} {name}"));
    let hash = bro_core::broker::auth::PasswordAuthProvider::hash_password(&secret)
        .map_err(|e| text.diagnostic(&text.password_hash_failed, e))?;
    passwords.push_str(&format!("{name}:{hash}\n"));
    bridge.local_username = Some(name);
    bridge.local_password = Some(secret);
    Ok(())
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
