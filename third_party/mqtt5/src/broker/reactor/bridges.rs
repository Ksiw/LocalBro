use crate::broker::bridge::config::MqttVersion;
use crate::broker::bridge::{BridgeConfig, BridgeDirection, LoopPrevention};
use crate::client::MqttClient;
use crate::packet::publish::PublishPacket;
use crate::types::{ConnectOptions, ProtocolVersion, PublishOptions, SubscribeOptions};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinHandle;

pub(super) fn spawn_bridges(local_addr: SocketAddr, bridges: Vec<BridgeConfig>) -> Vec<JoinHandle<()>> {
    bridges
        .into_iter()
        .map(|bridge| tokio::spawn(run_bridge(local_addr, bridge)))
        .collect()
}

async fn run_bridge(local_addr: SocketAddr, bridge: BridgeConfig) {
    let lp = Arc::new(LoopPrevention::new(
        bridge.loop_prevention_ttl,
        bridge.loop_prevention_cache_size,
    ));
    let local_client = Arc::new(MqttClient::new(format!(
        "localbro-bridge-local-{}",
        bridge.name
    )));
    let local_url = format!("mqtt://127.0.0.1:{}", local_addr.port());
    if let Err(e) = local_client.connect(&local_url).await {
        tracing::error!(bridge = %bridge.name, "Bridge local connect failed: {e}");
        return;
    }

    let remote_client = Arc::new(MqttClient::new(bridge.client_id.clone()));
    let mut opts = ConnectOptions::new(bridge.client_id.clone())
        .with_clean_start(bridge.clean_start)
        .with_keep_alive(Duration::from_secs(u64::from(bridge.keepalive)));
    opts.protocol_version = match bridge.protocol_version {
        MqttVersion::V31 | MqttVersion::V311 => ProtocolVersion::V311,
        MqttVersion::V50 => ProtocolVersion::V5,
    };
    if let Some(ref user) = bridge.username {
        opts = opts.with_credentials(
            user.clone(),
            bridge.password.as_deref().unwrap_or("").as_bytes().to_vec(),
        );
    }

    let connect_res = if bridge.use_tls {
        if let Some(ref ca_file) = bridge.ca_file {
            let addr_str = bridge
                .remote_address
                .strip_prefix("mqtts://")
                .or_else(|| bridge.remote_address.strip_prefix("ssl://"))
                .unwrap_or(&bridge.remote_address);
            let sock_addr: SocketAddr = match addr_str.parse() {
                Ok(a) => a,
                Err(e) => {
                    tracing::error!(bridge = %bridge.name, "Invalid bridge remote address: {e}");
                    return;
                }
            };
            let host = bridge
                .tls_server_name
                .as_deref()
                .unwrap_or_else(|| addr_str.split(':').next().unwrap_or("localhost"));
            let mut tls_cfg = crate::transport::tls::TlsConfig::new(sock_addr, host);
            if let Err(e) = tls_cfg.load_ca_cert_pem(ca_file) {
                tracing::error!(bridge = %bridge.name, "Bridge CA load failed: {e}");
                return;
            }
            remote_client.connect_with_tls_and_options(tls_cfg, opts).await
        } else {
            let scheme = if bridge.remote_address.contains("://") {
                bridge.remote_address.clone()
            } else {
                format!("mqtts://{}", bridge.remote_address)
            };
            remote_client.connect_with_options(&scheme, opts).await
        }
    } else {
        let scheme = if bridge.remote_address.contains("://") {
            bridge.remote_address.clone()
        } else {
            format!("mqtt://{}", bridge.remote_address)
        };
        remote_client.connect_with_options(&scheme, opts).await
    };

    if let Err(e) = connect_res {
        tracing::error!(bridge = %bridge.name, remote = %bridge.remote_address, "Bridge remote connect failed: {e}");
        return;
    }

    for mapping in &bridge.topics {
        let sub_opts = SubscribeOptions {
            qos: mapping.qos,
            no_local: true,
            ..Default::default()
        };

        if matches!(mapping.direction, BridgeDirection::In | BridgeDirection::Both) {
            let target = Arc::clone(&local_client);
            let lp_in = Arc::clone(&lp);
            let qos = mapping.qos;
            let _ = remote_client
                .subscribe_with_options(&mapping.pattern, sub_opts.clone(), move |msg| {
                    let pkt = PublishPacket::new(msg.topic.clone(), msg.payload.clone(), qos)
                        .with_retain(msg.retain);
                    let target = Arc::clone(&target);
                    let lp_in = Arc::clone(&lp_in);
                    tokio::spawn(async move {
                        if lp_in.check_message(&pkt).await {
                            let pub_opts = PublishOptions {
                                qos,
                                retain: pkt.retain,
                                ..Default::default()
                            };
                            let _ = target
                                .publish_with_options(&pkt.topic_name, pkt.payload, pub_opts)
                                .await;
                        }
                    });
                })
                .await;
        }

        if matches!(mapping.direction, BridgeDirection::Out | BridgeDirection::Both) {
            let target = Arc::clone(&remote_client);
            let lp_out = Arc::clone(&lp);
            let qos = mapping.qos;
            let _ = local_client
                .subscribe_with_options(&mapping.pattern, sub_opts, move |msg| {
                    let pkt = PublishPacket::new(msg.topic.clone(), msg.payload.clone(), qos)
                        .with_retain(msg.retain);
                    let target = Arc::clone(&target);
                    let lp_out = Arc::clone(&lp_out);
                    tokio::spawn(async move {
                        if lp_out.check_message(&pkt).await {
                            let pub_opts = PublishOptions {
                                qos,
                                retain: pkt.retain,
                                ..Default::default()
                            };
                            let _ = target
                                .publish_with_options(&pkt.topic_name, pkt.payload, pub_opts)
                                .await;
                        }
                    });
                })
                .await;
        }
    }

    std::future::pending::<()>().await;
}
