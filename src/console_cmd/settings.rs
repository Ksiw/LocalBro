//! Console `get` and `set` command handlers.

use crate::config::{BrokerBindMode, BrokerBridgeProto, StandaloneBrokerConfig};

use crate::i18n::{message, LangPack};

use super::autocomplete::SETTING_KEYS;
use super::exec::ConsoleOutcome;

pub(super) fn cmd_get(
    args: &[&str],
    s: &StandaloneBrokerConfig,
    lang: &LangPack,
) -> ConsoleOutcome {
    let Some(&key) = args.first() else {
        return ConsoleOutcome::info(vec![format!(
            "{}: {}",
            lang.console_text.keys,
            SETTING_KEYS.join(", ")
        )]);
    };
    let val = match key {
        "bind" => format!("{:?}", s.bind_mode),
        "port" | "mqtt_port" => s.mqtt_port.to_string(),
        "ws" | "websocket" => s.websocket_enabled.to_string(),
        "ws_port" => s.websocket_port.to_string(),
        "wss" => s.websocket_tls_enabled.to_string(),
        "wss_port" => s.websocket_tls_port.to_string(),
        "auth" | "require_auth" => s.require_auth.to_string(),
        "max_subscriptions_per_client" => s.max_subscriptions_per_client.to_string(),
        "persist" | "persist_retained" => s.persist_retained.to_string(),
        "storage_dir" => s
            .storage_dir
            .clone()
            .unwrap_or_else(|| "<temp>".to_string()),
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
            return ConsoleOutcome::err(message(&lang.console_text.unknown_key, key));
        }
    };
    ConsoleOutcome::info(vec![format!("{key} = {val}")])
}

pub(super) fn cmd_set(
    args: &[&str],
    s: &mut StandaloneBrokerConfig,
    lang: &LangPack,
) -> ConsoleOutcome {
    if args.len() < 2 {
        return ConsoleOutcome::err(format!("{}: set <key> <value>", lang.console_text.usage));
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
            _ => Some("local | network"),
        },
        "port" | "mqtt_port" => parse_u16_into(&val, &mut s.mqtt_port),
        "ws" | "websocket" => parse_bool_into(&val, &mut s.websocket_enabled),
        "ws_port" => parse_u16_into(&val, &mut s.websocket_port),
        "wss" => parse_bool_into(&val, &mut s.websocket_tls_enabled),
        "wss_port" => parse_u16_into(&val, &mut s.websocket_tls_port),
        "auth" | "require_auth" => parse_bool_into(&val, &mut s.require_auth),
        "max_subscriptions_per_client" => match val.parse::<usize>() {
            Ok(limit) => {
                s.max_subscriptions_per_client = limit;
                None
            }
            Err(_) => return ConsoleOutcome::err(lang.err_bad_subscription_limit.clone()),
        },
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
            _ => Some("311 | 5"),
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
        _ => return ConsoleOutcome::err(message(&lang.console_text.unknown_key, key)),
    };

    if let Some(msg) = err {
        ConsoleOutcome::err(message(&lang.console_text.expected, msg))
    } else {
        let display_value = if key == "bridge_pass" {
            "********"
        } else {
            &val
        };
        let mut out = ConsoleOutcome::info(vec![format!(
            "OK: {key} = {display_value} ({})",
            lang.console_text.apply_setting
        )]);
        out.dirty = true;
        out
    }
}

fn parse_u16_into(raw: &str, target: &mut u16) -> Option<&'static str> {
    match raw.parse::<u16>() {
        Ok(p) if p > 0 => {
            *target = p;
            None
        }
        _ => Some("1..65535"),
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
        _ => Some("on | off (true | false, 1 | 0)"),
    }
}
