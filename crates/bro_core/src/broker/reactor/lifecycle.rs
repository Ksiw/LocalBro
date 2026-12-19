use super::{SocketAddr, io, Arc, AtomicUsize, TcpListener, RouterState, MAX_INPUT_BUFFER, Duration, AtomicBool, retained, serve, bridges, Ordering};
#[cfg(feature = "security-preparation")]
use super::security;
use crate::broker::{config::BrokerConfig, sys_topics::BrokerStats};
use tokio::sync::{broadcast, watch};

#[derive(Debug)]
pub enum BindError {
    Io { addr: SocketAddr, source: io::Error },
    Config(String),
}

impl std::fmt::Display for BindError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io { addr, source } => write!(f, "{addr}: {source}"),
            Self::Config(msg) => f.write_str(msg),
        }
    }
}

impl std::error::Error for BindError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io { source, .. } => Some(source),
            Self::Config(_) => None,
        }
    }
}

#[derive(Default)]
#[expect(clippy::struct_excessive_bools, reason = "These are independent broker configuration switches")]
pub(super) struct Settings {
    pub stats: Option<Arc<BrokerStats>>,
    pub sockets: AtomicUsize,
    pub max_clients: usize,
    pub max_packet: usize,
    pub max_subscriptions: usize,
    pub max_retained: usize,
    pub max_retained_size: usize,
    pub mutex: bool,
    pub qos2: bool,
    pub mqtt5: bool,
    pub snapshot_dir: Option<std::path::PathBuf>,
    pub detect_ws: bool,
    pub ws_listener: Option<TcpListener>,
    pub wss_listener: Option<TcpListener>,
    pub bridges: Vec<crate::broker::bridge::BridgeConfig>,
    #[cfg(feature = "security-preparation")]
    pub tls_config: Option<crate::broker::config::TlsConfig>,
    #[cfg(feature = "security-preparation")]
    pub auth_config: crate::broker::config::AuthConfig,
}

impl Settings {
    pub fn check_retained(
        &self,
        router: &RouterState,
        topic: &str,
        bytes: usize,
    ) -> io::Result<()> {
        if (self.max_retained_size != 0 && bytes > self.max_retained_size)
            || (self.max_retained != 0
                && router.retained.len() >= self.max_retained
                && !router.retained.contains_key(topic))
        {
            return Err(io::Error::new(io::ErrorKind::OutOfMemory, "retained limit"));
        }
        Ok(())
    }
}

/// `LocalBro` MQTT 3.1.1 and MQTT 5 service with explicit readiness and shutdown.
pub struct MioBroker {
    #[cfg(feature = "security-preparation")]
    tls_socket: Option<TcpListener>,
    listener: Option<TcpListener>,
    settings: Option<Settings>,
    stats: Arc<BrokerStats>,
    shutdown: broadcast::Sender<()>,
    ready: watch::Sender<bool>,
}

impl MioBroker {
    /// # Errors
    /// The requested listener, authentication or persistence settings are unsupported.
    pub fn validate(config: &BrokerConfig) -> Result<(), String> {
        config.validate().map_err(|e| e.to_string())?;
        if config.bind_addresses.len() != 1 {
            return Err("Mio requires exactly one TCP listener".into());
        }
        let auth = &config.auth_config;
        match (&auth.password_file, &auth.acl_file) {
            (None, None) if auth.allow_anonymous => {}
            (Some(_), Some(_)) if cfg!(feature = "security-preparation") => {}
            _ => return Err(
                "Mio authentication requires both password and ACL files and security-preparation"
                    .into(),
            ),
        }
        for bridge in &config.bridges {
            if bridge
                .local_username
                .as_deref()
                .is_none_or(|name| name.trim().is_empty())
                && (!auth.allow_anonymous || bridge.local_password.is_some())
            {
                return Err(format!("Bridge {} requires local_username", bridge.name));
            }
        }
        for ws in [&config.websocket_config, &config.websocket_tls_config]
            .into_iter()
            .flatten()
        {
            if ws.bind_addresses.len() != 1 || ws.path != "/mqtt" || ws.subprotocol != "mqtt" {
                return Err(
                    "Mio requires one WebSocket address, /mqtt path and mqtt subprotocol".into(),
                );
            }
        }
        if config
            .websocket_config
            .as_ref()
            .is_some_and(|ws| ws.use_tls)
        {
            return Err("Use websocket_tls_config for encrypted WebSockets".into());
        }
        if config.websocket_tls_config.is_some()
            && (!cfg!(feature = "security-preparation") || config.tls_config.is_none())
        {
            return Err("WSS requires TLS configuration and security-preparation".into());
        }
        if config
            .tls_config
            .as_ref()
            .is_some_and(|tls| tls.bind_addresses.len() != 1)
        {
            return Err("Mio requires exactly one TLS listener".into());
        }
        if config.event_handler.is_some() {
            return Err("Mio does not support event handlers".into());
        }
        #[cfg(feature = "opentelemetry")]
        if config.opentelemetry_config.is_some() {
            return Err("Mio does not support telemetry".into());
        }
        // Reject non-default settings unless they are explicitly consumed by
        // the engine. Comparing keys also catches newly added configuration.
        let mut supported = BrokerConfig::default();
        supported.auth_config.rate_limit.enabled = false;
        supported.bind_addresses.clone_from(&config.bind_addresses);
        supported.max_clients = config.max_clients;
        supported.max_packet_size = config.max_packet_size;
        supported.max_retained_messages = config.max_retained_messages;
        supported.max_retained_message_size = config.max_retained_message_size;
        supported.max_subscriptions_per_client = config.max_subscriptions_per_client;
        supported.storage_config = config.storage_config.clone();
        #[cfg(feature = "security-preparation")]
        {
            supported.tls_config.clone_from(&config.tls_config);
            // Whitelist only what AuthSystem actually consumes. In particular,
            // accepting a JWT or SCRAM config here would bypass verification.
            supported.auth_config.allow_anonymous = auth.allow_anonymous;
            if let (Some(passwords), Some(acl)) = (&auth.password_file, &auth.acl_file) {
                supported.auth_config = supported
                    .auth_config
                    .with_password_file(passwords.clone())
                    .with_acl_file(acl.clone());
                supported.auth_config.rate_limit.enabled = true;
            } else {
                supported.auth_config.rate_limit.enabled = auth.rate_limit.enabled;
            }
        }
        supported.websocket_config.clone_from(&config.websocket_config);
        supported.websocket_tls_config.clone_from(&config.websocket_tls_config);
        supported.bridges.clone_from(&config.bridges);
        let actual = serde_json::to_value(config).map_err(|e| e.to_string())?;
        let expected = serde_json::to_value(supported).map_err(|e| e.to_string())?;
        for (key, value) in actual.as_object().ok_or("invalid broker settings")? {
            if expected.get(key) != Some(value) {
                return Err(format!("Mio does not support this setting: {key}"));
            }
        }
        Ok(())
    }

    /// # Errors
    /// Configuration validation, listener binding or snapshot setup fails.
    pub fn bind(config: BrokerConfig) -> Result<Self, BindError> {
        Self::validate(&config).map_err(BindError::Config)?;
        let address = config.bind_addresses[0];
        let listener = super::bind_listener(address).map_err(|source| BindError::Io {
            addr: address,
            source,
        })?;
        #[cfg(feature = "security-preparation")]
        let tls_socket = config
            .tls_config
            .as_ref()
            .map(|tls| {
                let addr = tls.bind_addresses[0];
                super::bind_listener(addr).map_err(|source| BindError::Io { addr, source })
            })
            .transpose()?;
        let stats = Arc::new(BrokerStats::new());
        let ws_listener = config
            .websocket_config
            .as_ref()
            .and_then(|ws| ws.bind_addresses.first().copied())
            .map(|addr| super::bind_listener(addr).map_err(|source| BindError::Io { addr, source }))
            .transpose()?;
        let secure_websocket = config
            .websocket_tls_config
            .as_ref()
            .and_then(|ws| ws.bind_addresses.first().copied())
            .map(|addr| super::bind_listener(addr).map_err(|source| BindError::Io { addr, source }))
            .transpose()?;
        let snapshot_dir = config
            .storage_config
            .enable_persistence
            .then(|| config.storage_config.base_dir.clone());
        let settings = Settings {
            stats: Some(stats.clone()),
            max_clients: config.max_clients,
            max_packet: config.max_packet_size.min(MAX_INPUT_BUFFER),
            max_subscriptions: config.max_subscriptions_per_client,
            max_retained: config.max_retained_messages,
            max_retained_size: config.max_retained_message_size,
            qos2: true,
            mqtt5: true,
            snapshot_dir,
            ws_listener,
            wss_listener: secure_websocket,
            bridges: config.bridges,
            #[cfg(feature = "security-preparation")]
            tls_config: config.tls_config,
            #[cfg(feature = "security-preparation")]
            auth_config: config.auth_config,
            ..Default::default()
        };
        Ok(Self {
            #[cfg(feature = "security-preparation")]
            tls_socket,
            listener: Some(listener),
            settings: Some(settings),
            stats,
            shutdown: broadcast::channel(1).0,
            ready: watch::channel(false).0,
        })
    }

    pub fn stats(&self) -> Arc<BrokerStats> {
        self.stats.clone()
    }
    pub fn ready_receiver(&self) -> watch::Receiver<bool> {
        self.ready.subscribe()
    }
    pub fn shutdown_sender(&self) -> broadcast::Sender<()> {
        self.shutdown.clone()
    }

    /// # Errors
    /// The broker has already run, or startup or the worker loop fails.
    pub async fn run(&mut self) -> io::Result<()> {
        struct Stop(Arc<AtomicBool>);
        impl Drop for Stop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Release);
            }
        }
        const DEFAULT_WORKERS: usize = 4;
        const SNAPSHOT_INTERVAL: Duration = Duration::from_secs(60);
        let mut shutdown = self.shutdown.subscribe();
        let listener = self
            .listener
            .take()
            .ok_or_else(|| io::Error::other("Mio already started"))?;
        let mut settings = self.settings.take().ok_or_else(|| io::Error::other("missing Mio settings"))?;
        let local_addr = listener.local_addr()?;
        let bridges = std::mem::take(&mut settings.bridges);
        let snapshot_dir = settings.snapshot_dir.take();
        #[cfg(feature = "security-preparation")]
        let tls_listener = if let Some(tls) = settings.tls_config.take() {
            let server_config = security::prepare_tls(&tls)
                .await
                .map_err(|e| io::Error::other(e.to_string()))?;
            let listener = self
                .tls_socket
                .take()
                .ok_or_else(|| io::Error::other("TLS listener missing"))?;
            Some((listener, Arc::new(server_config)))
        } else {
            None
        };
        #[cfg(feature = "security-preparation")]
        let auth = match (
            settings.auth_config.password_file.as_deref(),
            settings.auth_config.acl_file.as_deref(),
        ) {
            (Some(passwords), Some(acl)) => {
                let provider =
                    security::prepare_auth(passwords, acl, settings.auth_config.allow_anonymous)
                        .await
                        .map_err(|e| io::Error::other(e.to_string()))?;
                Some(security::AuthSystem::from_provider(
                    Arc::new(provider),
                    settings.auth_config.allow_anonymous,
                )?)
            }
            (None, None) if settings.auth_config.allow_anonymous => None,
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "incomplete MQTT authentication configuration",
                ))
            }
        };

        let workers = std::thread::available_parallelism().map_or(DEFAULT_WORKERS, usize::from);
        let ready = self.ready.clone();
        let stopping = Arc::new(AtomicBool::new(false));
        let flag = stopping.clone();
        let mut task = tokio::task::spawn_blocking(move || {
            let snapshot = snapshot_dir
                .as_deref()
                .map(|dir| {
                    retained::Snapshot::open(dir)
                        .map(|(snap, items)| (snap, items, SNAPSHOT_INTERVAL))
                })
                .transpose()?;
            serve(
                listener,
                workers,
                &flag,
                settings,
                snapshot,
                #[cfg(feature = "security-preparation")]
                auth,
                #[cfg(feature = "security-preparation")]
                tls_listener,
                |address| {
                    eprintln!("LocalBro engine=mio MQTT 3.1.1/5 TCP {address}");
                    ready.send_replace(true);
                },
            )
        });
        let (stop_bridges, stop_rx) = watch::channel(());
        let mut bridge_tasks = bridges::spawn_bridges(local_addr, bridges, &stop_rx);
        let guard = Stop(stopping);
        let result = tokio::select! {
            result=&mut task=>result,
            _=shutdown.recv()=>{drop(guard);task.await}
        };
        drop(stop_bridges);
        while let Some(join) = bridge_tasks.join_next().await {
            if let Err(error) = join {
                tracing::error!(%error, "Bridge task failed");
            }
        }
        self.ready.send_replace(false);
        result.map_err(io::Error::other)?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::config::WebSocketConfig;

    fn config() -> BrokerConfig {
        let mut config = BrokerConfig::default();
        config.bind_addresses = vec!["127.0.0.1:0".parse().unwrap()];
        config.auth_config.rate_limit.enabled = false;
        config.storage_config.enable_persistence = false;
        config
    }

    #[test]
    fn rejects_partial_auth_before_binding() {
        let mut c = config();
        assert!(MioBroker::validate(&c).is_ok());
        c.auth_config.auth_method = crate::broker::config::AuthMethod::Jwt;
        assert!(MioBroker::validate(&c).is_err());
        c.auth_config.auth_method = crate::broker::config::AuthMethod::None;
        c.auth_config.allow_anonymous = false;
        assert!(MioBroker::validate(&c).is_err());
        c.auth_config.allow_anonymous = true;
        c.auth_config.password_file = Some("users".into());
        assert!(MioBroker::validate(&c).is_err());
    }

    #[test]
    fn bind_reports_occupied_listener() {
        let busy = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = busy.local_addr().unwrap();
        let check = |c| match MioBroker::bind(c) {
            Err(BindError::Io {
                addr: failed,
                source,
            }) => {
                assert_eq!(failed, addr);
                assert_eq!(source.kind(), io::ErrorKind::AddrInUse);
            }
            Err(error) => panic!("{error}"),
            Ok(_) => panic!("accepted occupied port"),
        };
        let mut tcp = config();
        tcp.bind_addresses = vec![addr];
        check(tcp);
        let mut ws = config();
        ws.websocket_config = Some(WebSocketConfig::new().with_bind_address(addr));
        check(ws);
        #[cfg(feature = "security-preparation")]
        {
            use crate::broker::config::TlsConfig;
            let mut tls = config();
            let mut opts = TlsConfig::new("cert".into(), "key".into());
            opts.bind_addresses = vec![addr];
            tls.tls_config = Some(opts.clone());
            check(tls);
            let mut wss = config();
            opts.bind_addresses = wss.bind_addresses.clone();
            wss.tls_config = Some(opts);
            wss.websocket_tls_config = Some(
                WebSocketConfig::new()
                    .with_bind_address(addr)
                    .with_tls(true),
            );
            check(wss);
        }
    }

    #[tokio::test]
    async fn bridge_resubscribes_after_remote_eof_and_forwards_repeated_values() {
        use crate::broker::bridge::{config::MqttVersion, BridgeConfig, BridgeDirection};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::{TcpListener, TcpStream};
        async fn packet(s: &mut TcpStream, header: u8) -> Vec<u8> {
            assert_eq!(s.read_u8().await.unwrap(), header);
            let mut data = vec![0; s.read_u8().await.unwrap() as usize];
            s.read_exact(&mut data).await.unwrap();
            data
        }
        let remote = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut c = config();
        let mut bridge = BridgeConfig::new("test", remote.local_addr().unwrap().to_string())
            .add_topic("a", BridgeDirection::In, crate::QoS::AtLeastOnce);
        bridge.protocol_version = MqttVersion::V311;
        c.bridges.push(bridge);
        let mut broker = MioBroker::bind(c).unwrap();
        let addr = broker.listener.as_ref().unwrap().local_addr().unwrap();
        let stop = broker.shutdown_sender();
        let task = tokio::spawn(async move { broker.run().await });
        let result = tokio::time::timeout(Duration::from_secs(15), async {
            let mut sub = TcpStream::connect(addr).await.unwrap();
            sub.write_all(b"\x10\x0d\0\x04MQTT\x04\x02\0\0\0\x01s")
                .await
                .unwrap();
            assert_eq!(packet(&mut sub, 0x20).await, [0, 0]);
            sub.write_all(b"\x82\x06\0\x01\0\x01a\0").await.unwrap();
            assert_eq!(packet(&mut sub, 0x90).await, [0, 1, 0]);
            for _ in 0..2 {
                let (mut peer, _) = remote.accept().await.unwrap();
                packet(&mut peer, 0x10).await;
                peer.write_all(&[32, 2, 0, 0]).await.unwrap();
                let request = packet(&mut peer, 0x82).await;
                peer.write_all(&[0x90, 3, request[0], request[1], 1])
                    .await
                    .unwrap();
                for id in [1, 2] {
                    peer.write_all(&[0x32, 6, 0, 1, b'a', 0, id, b'x'])
                        .await
                        .unwrap();
                    assert_eq!(packet(&mut peer, 0x40).await, [0, id]);
                    assert_eq!(packet(&mut sub, 0x30).await, b"\0\x01ax");
                }
            }
        })
        .await;
        stop.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        result.unwrap();
    }

    #[tokio::test]
    async fn idle_ws_does_not_block_tcp_or_shutdown() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut c = config();
        c.websocket_config = Some(WebSocketConfig::new().with_bind_address(c.bind_addresses[0]));
        let mut broker = MioBroker::bind(c).unwrap();
        let address = broker.listener.as_ref().unwrap().local_addr().unwrap();
        let mut ready = broker.ready_receiver();
        let stop = broker.shutdown_sender();
        let task = tokio::spawn(async move { broker.run().await });
        let limit = Duration::from_secs(5);
        tokio::time::timeout(limit, ready.wait_for(|v| *v))
            .await
            .unwrap()
            .unwrap();
        let response = tokio::time::timeout(limit, async {
            let mut tcp = tokio::net::TcpStream::connect(address).await.unwrap();
            tcp.write_all(b"\x10\x0d\0\x04MQTT\x04\x02\0\0\0\x01a")
                .await
                .unwrap();
            let mut reply = [0; 4];
            tcp.read_exact(&mut reply).await.unwrap();
            reply
        })
        .await;
        stop.send(()).unwrap();
        tokio::time::timeout(limit, task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(response.unwrap(), [32, 2, 0, 0]);
        assert!(!*ready.borrow());
    }
}
