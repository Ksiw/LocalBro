use crate::broker::bridge::config::MqttVersion;
use crate::broker::bridge::{BridgeConfig, BridgeDirection, LoopPrevention};
use crate::client::MqttClient;
use crate::packet::publish::PublishPacket;
use crate::types::{ConnectOptions, ProtocolVersion, PublishOptions, SubscribeOptions};
use std::net::SocketAddr;
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::JoinSet;

pub(super) fn spawn_bridges(
    local_addr: SocketAddr,
    bridges: Vec<BridgeConfig>,
    stop: watch::Receiver<()>,
) -> JoinSet<()> {
    let mut tasks = JoinSet::new();
    for bridge in bridges {
        tasks.spawn(run_bridge(local_addr, bridge, stop.clone()));
    }
    tasks
}

const BRIDGE_QUEUE_CAPACITY: usize = 1024;
const INITIAL_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(30);

// Owned by the supervisor, so cancellation of a forwarding future does not
// lose either the head of the queue or later messages during reconnection.
struct Pipe {
    tx: tokio::sync::mpsc::Sender<PublishPacket>,
    rx: tokio::sync::mpsc::Receiver<PublishPacket>,
    pending: Option<PublishPacket>,
}

impl Pipe {
    fn new() -> Self {
        let (tx, rx) = tokio::sync::mpsc::channel(BRIDGE_QUEUE_CAPACITY);
        Self {
            tx,
            rx,
            pending: None,
        }
    }

    async fn attach(&self, source: &MqttClient) {
        source
            .inner
            .read()
            .await
            .callback_manager
            .bridge_sink
            .set(self.tx.clone())
            .expect("new bridge client");
    }

    async fn forward(
        &mut self,
        bridge: &BridgeConfig,
        inbound: bool,
        target: &MqttClient,
        seen_from_other: &LoopPrevention,
        record_for_other: &LoopPrevention,
    ) {
        let direction = if inbound { "in" } else { "out" };
        loop {
            if self.pending.is_none() {
                let Some(mut pkt) = self.rx.recv().await else {
                    return;
                };
                let Some(mapping) = bridge.topics.iter().find(|m| {
                    matches!(
                        (&m.direction, inbound),
                        (BridgeDirection::Both, _)
                            | (BridgeDirection::In, true)
                            | (BridgeDirection::Out, false)
                    ) && super::matches_filter(&m.pattern, &pkt.topic_name)
                }) else {
                    continue;
                };
                pkt.qos = mapping.qos;
                // Only a topic that can cross back can form a loop.
                let reversible = bridge.topics.iter().any(|m| {
                    matches!(
                        (&m.direction, inbound),
                        (BridgeDirection::Both, _)
                            | (BridgeDirection::Out, true)
                            | (BridgeDirection::In, false)
                    ) && super::matches_filter(&m.pattern, &pkt.topic_name)
                });
                self.pending = Some(pkt);
                if reversible {
                    let pkt_ref = self.pending.as_ref().unwrap();
                    if seen_from_other.is_loop(pkt_ref).await {
                        self.pending = None;
                        continue;
                    }
                    record_for_other.record_message(pkt_ref).await;
                }
            }
            let pkt = self.pending.as_ref().unwrap();
            let options = PublishOptions {
                qos: pkt.qos,
                retain: pkt.retain,
                ..Default::default()
            };
            let result = tokio::time::timeout(
                Duration::from_secs(30),
                target.publish_with_options(&pkt.topic_name, pkt.payload.clone(), options),
            )
            .await;
            match result {
                Ok(Ok(_)) => self.pending = None,
                failure => {
                    tracing::warn!(bridge = %bridge.name, direction, topic = %pkt.topic_name,
                        ?failure, "Bridge publish failed, retaining head for retry");
                    return;
                }
            }
        }
    }
}

async fn run_bridge(local_addr: SocketAddr, bridge: BridgeConfig, mut stop: watch::Receiver<()>) {
    let mut backoff = INITIAL_BACKOFF;
    let mut incoming = Pipe::new();
    let mut outgoing = Pipe::new();
    let lp_in = LoopPrevention::new(
        bridge.loop_prevention_ttl,
        bridge.loop_prevention_cache_size,
    );
    let lp_out = LoopPrevention::new(
        bridge.loop_prevention_ttl,
        bridge.loop_prevention_cache_size,
    );
    loop {
        let local = MqttClient::new(format!("localbro-bridge-local-{}", bridge.name));
        let remote = MqttClient::new(bridge.client_id.clone());
        incoming.attach(&remote).await;
        outgoing.attach(&local).await;
        let session = async {
            if !connect_clients(local_addr, &bridge, &local, &remote).await {
                return;
            }
            let started = tokio::time::Instant::now();
            let sub_fut = async {
                if !subscribe_clients(&bridge, &local, &remote).await {
                    return;
                }
                tracing::info!(bridge = %bridge.name, "Bridge subscriptions active");
                std::future::pending::<()>().await
            };
            tokio::select! {
                _ = sub_fut => (),
                _ = incoming.forward(&bridge, true, &local, &lp_out, &lp_in) => (),
                _ = outgoing.forward(&bridge, false, &remote, &lp_in, &lp_out) => (),
                _ = wait_for_disconnect(&local, &remote) => (),
            }
            if started.elapsed() >= MAX_BACKOFF {
                backoff = INITIAL_BACKOFF;
            }
        };
        let stopping = tokio::select! {
            _ = stop.changed() => true,
            _ = session => false,
        };
        let _ = tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(local.disconnect(), remote.disconnect())
        })
        .await;
        if stopping {
            return;
        }
        tracing::warn!(bridge = %bridge.name, delay_secs = backoff.as_secs(), "Bridge reconnecting");
        tokio::select! {
            _ = stop.changed() => return,
            _ = tokio::time::sleep(backoff) => (),
        }
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

async fn wait_for_disconnect(local: &MqttClient, remote: &MqttClient) {
    while local.is_connected().await && remote.is_connected().await {
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

async fn connect_clients(
    local_addr: SocketAddr,
    bridge: &BridgeConfig,
    local_client: &MqttClient,
    remote_client: &MqttClient,
) -> bool {
    let mut endpoint = local_addr;
    if endpoint.ip().is_unspecified() {
        endpoint.set_ip(if endpoint.is_ipv4() {
            std::net::Ipv4Addr::LOCALHOST.into()
        } else {
            std::net::Ipv6Addr::LOCALHOST.into()
        });
    }
    let local_url = format!("mqtt://{endpoint}");
    let mut local_opts = ConnectOptions::new(format!("localbro-bridge-local-{}", bridge.name))
        .with_clean_start(bridge.clean_start);
    if !bridge.clean_start {
        local_opts = local_opts.with_session_expiry_interval(u32::MAX);
    }
    local_opts.reconnect_config.enabled = false;
    if let Some(name) = &bridge.local_username {
        local_opts = local_opts.with_credentials(
            name.clone(),
            bridge
                .local_password
                .as_deref()
                .unwrap_or_default()
                .as_bytes()
                .to_vec(),
        );
    }
    if let Err(e) = local_client
        .connect_with_options(&local_url, local_opts)
        .await
    {
        tracing::error!(bridge = %bridge.name, "Bridge local connect failed: {e}");
        return false;
    }

    let mut opts = ConnectOptions::new(bridge.client_id.clone())
        .with_clean_start(bridge.clean_start)
        .with_keep_alive(Duration::from_secs(u64::from(bridge.keepalive)));
    opts.reconnect_config.enabled = false;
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
                    return false;
                }
            };
            let host = bridge
                .tls_server_name
                .as_deref()
                .unwrap_or_else(|| addr_str.split(':').next().unwrap_or("localhost"));
            let mut tls_cfg = crate::transport::tls::TlsConfig::new(sock_addr, host);
            if let Err(e) = tls_cfg.load_ca_cert_pem(ca_file) {
                tracing::error!(bridge = %bridge.name, "Bridge CA load failed: {e}");
                return false;
            }
            remote_client
                .connect_with_tls_and_options(tls_cfg, opts)
                .await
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
        return false;
    }

    // The supervisor owns the retry queue across client replacement.
    remote_client.set_queue_on_disconnect(false).await;
    local_client.set_queue_on_disconnect(false).await;
    true
}

async fn subscribe_clients(
    bridge: &BridgeConfig,
    local_client: &MqttClient,
    remote_client: &MqttClient,
) -> bool {
    for mapping in &bridge.topics {
        for (client, direction, enabled) in [
            (
                remote_client,
                "in",
                matches!(
                    mapping.direction,
                    BridgeDirection::In | BridgeDirection::Both
                ),
            ),
            (
                local_client,
                "out",
                matches!(
                    mapping.direction,
                    BridgeDirection::Out | BridgeDirection::Both
                ),
            ),
        ] {
            if !enabled {
                continue;
            }
            let options = SubscribeOptions {
                qos: mapping.qos,
                no_local: true,
                ..Default::default()
            };
            // The dedicated reader feeds Pipe directly, bypassing callback workers.
            if let Err(e) = client
                .subscribe_with_options_inline(&mapping.pattern, options, |_| {})
                .await
            {
                tracing::error!(bridge = %bridge.name, direction, pattern = %mapping.pattern,
                    "Bridge subscribe failed: {e}");
                return false;
            }
            tracing::info!(bridge = %bridge.name, direction, pattern = %mapping.pattern, "Bridge subscribed");
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::QoS;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn saturated_pipe_withholds_puback_until_space_is_available() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("mqtt://{}", listener.local_addr().unwrap());
        let source = MqttClient::new("pressure");
        let mut pipe = Pipe::new();
        pipe.attach(&source).await;
        for _ in 0..BRIDGE_QUEUE_CAPACITY {
            pipe.tx
                .try_send(PublishPacket::new("a", vec![1], QoS::AtMostOnce))
                .unwrap();
        }
        let server = async {
            let (mut peer, _) = listener.accept().await.unwrap();
            assert_eq!(peer.read_u8().await.unwrap(), 16);
            let mut body = vec![0; peer.read_u8().await.unwrap() as usize];
            peer.read_exact(&mut body).await.unwrap();
            peer.write_all(&[32, 2, 0, 0, 0x32, 6, 0, 1, b'a', 0, 1, b'x'])
                .await
                .unwrap();
            let mut ack = [0; 4];
            assert!(
                tokio::time::timeout(Duration::from_millis(150), peer.read_exact(&mut ack))
                    .await
                    .is_err()
            );
            pipe.rx.recv().await.unwrap();
            peer.read_exact(&mut ack).await.unwrap();
            assert_eq!(ack, [0x40, 2, 0, 1]);
            for _ in 1..BRIDGE_QUEUE_CAPACITY {
                pipe.rx.recv().await.unwrap();
            }
            assert_eq!(&pipe.rx.recv().await.unwrap().payload[..], b"x");
        };
        let mut opts = ConnectOptions::new("pressure");
        opts.protocol_version = ProtocolVersion::V311;
        tokio::time::timeout(Duration::from_secs(5), async {
            let (connected, ()) = tokio::join!(source.connect_with_options(&url, opts), server);
            connected.unwrap();
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn failed_publish_preserves_fifo_head() {
        let mut pipe = Pipe::new();
        let bridge = BridgeConfig::new("test", "unused").add_topic(
            "a",
            BridgeDirection::Out,
            QoS::AtLeastOnce,
        );
        for value in [1, 2] {
            pipe.tx
                .try_send(PublishPacket::new("a", vec![value], QoS::AtLeastOnce))
                .unwrap();
        }
        let target = MqttClient::new("unavailable");
        target.set_queue_on_disconnect(false).await;
        tokio::time::timeout(
            Duration::from_secs(2),
            pipe.forward(
                &bridge,
                false,
                &target,
                &LoopPrevention::default(),
                &LoopPrevention::default(),
            ),
        )
        .await
        .unwrap();
        assert_eq!(&pipe.pending.unwrap().payload[..], &[1]);
        assert_eq!(&pipe.rx.recv().await.unwrap().payload[..], &[2]);
    }
}
