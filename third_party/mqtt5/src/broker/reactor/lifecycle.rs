use super::*;
use crate::broker::{config::BrokerConfig, sys_topics::BrokerStats};
use tokio::sync::{broadcast, watch};

#[derive(Default)]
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
    pub ws_listener: Option<TcpListener>,
    pub bridges: Vec<crate::broker::bridge::BridgeConfig>,
}

impl Settings {
    pub fn check_retained(&self, router:&RouterState, topic:&str, bytes:usize) -> io::Result<()> {
        if (self.max_retained_size != 0 && bytes > self.max_retained_size) ||
           (self.max_retained != 0 && router.retained.len() >= self.max_retained && !router.retained.contains_key(topic)) {
            return Err(io::Error::new(io::ErrorKind::OutOfMemory,"retained limit"));
        }
        Ok(())
    }
}

/// Development-only MQTT 3.1.1 engine. The product owns the socket, readiness
/// and shutdown channels. No signal handler or experiment environment is used.
pub struct MioBroker {
    listener: Option<TcpListener>,
    settings: Option<Settings>,
    stats: Arc<BrokerStats>,
    shutdown: broadcast::Sender<()>,
    ready: watch::Sender<bool>,
}

impl MioBroker {
    pub fn validate(config:&BrokerConfig) -> Result<(),String> {
        config.validate().map_err(|e|e.to_string())?;
        if config.bind_addresses.len()!=1 {return Err("Mio requires exactly one TCP listener".into());}
        if config.event_handler.is_some() {return Err("Mio does not support event handlers".into());}
        #[cfg(feature="opentelemetry")]
        if config.opentelemetry_config.is_some() {return Err("Mio does not support telemetry".into());}
        // Reject non-default settings unless they are explicitly consumed by
        // the engine. Comparing keys also catches newly added configuration.
        let mut supported = BrokerConfig::default();
        supported.auth_config.rate_limit.enabled=false;
        supported.bind_addresses.clone_from(&config.bind_addresses);
        supported.max_clients=config.max_clients;
        supported.max_packet_size=config.max_packet_size;
        supported.max_retained_messages=config.max_retained_messages;
        supported.max_retained_message_size=config.max_retained_message_size;
        supported.max_subscriptions_per_client=config.max_subscriptions_per_client;
        supported.storage_config=config.storage_config.clone();
        #[cfg(feature = "security-preparation")]
        {
            supported.tls_config = config.tls_config.clone();
            supported.auth_config = config.auth_config.clone();
        }
        supported.websocket_config = config.websocket_config.clone();
        supported.bridges = config.bridges.clone();
        let actual=serde_json::to_value(config).map_err(|e|e.to_string())?;
        let expected=serde_json::to_value(supported).map_err(|e|e.to_string())?;
        for (key,value) in actual.as_object().ok_or("invalid broker settings")? {
            if expected.get(key)!=Some(value) {
                return Err(format!("Mio does not support this setting: {key}"));
            }
        }
        Ok(())
    }

    pub fn bind(config:BrokerConfig) -> Result<Self,String> {
        Self::validate(&config)?;
        let address=config.bind_addresses[0];
        let listener=TcpListener::bind(address).map_err(|e|format!("Mio TCP {address}: {e}"))?;
        let stats=Arc::new(BrokerStats::new());
        let ws_listener = config
            .websocket_config
            .as_ref()
            .and_then(|ws| ws.bind_addresses.first().copied())
            .map(|addr| TcpListener::bind(addr).map_err(|e| format!("Mio WS {addr}: {e}")))
            .transpose()?;
        let snapshot_dir = config
            .storage_config
            .enable_persistence
            .then(|| config.storage_config.base_dir.clone());
        let settings=Settings {
            stats:Some(stats.clone()),
            max_clients:config.max_clients,
            max_packet:config.max_packet_size.min(MAX_INPUT_BUFFER),
            max_subscriptions:config.max_subscriptions_per_client,
            max_retained:config.max_retained_messages,
            max_retained_size:config.max_retained_message_size,
            qos2: true,
            mqtt5: true,
            snapshot_dir,
            ws_listener,
            bridges: config.bridges.clone(),
            ..Default::default()
        };
        Ok(Self {listener:Some(listener),settings:Some(settings),stats,shutdown:broadcast::channel(1).0,ready:watch::channel(false).0})
    }

    pub fn stats(&self)->Arc<BrokerStats> {self.stats.clone()}
    pub fn ready_receiver(&self)->watch::Receiver<bool> {self.ready.subscribe()}
    pub fn shutdown_sender(&self)->broadcast::Sender<()> {self.shutdown.clone()}

    pub async fn run(&mut self)->io::Result<()> {
        let mut shutdown=self.shutdown.subscribe();
        let listener=self.listener.take().ok_or_else(||io::Error::other("Mio already started"))?;
        let mut settings=self.settings.take().unwrap();
        let snapshot_dir = settings.snapshot_dir.take();
        let workers = std::thread::available_parallelism().map_or(4, |n| n.get().min(8));
        let ready=self.ready.clone();
        let stopping=Arc::new(AtomicBool::new(false));
        let flag=stopping.clone();
        let mut task=tokio::task::spawn_blocking(move || {
            let snapshot = snapshot_dir
                .as_deref()
                .map(|dir| {
                    retained::Snapshot::open(dir)
                        .map(|(snap, items)| (snap, items, Duration::from_secs(60)))
                })
                .transpose()?;
            serve(listener,workers,flag,settings,snapshot,
                #[cfg(feature="security-preparation")] None,
                #[cfg(feature="security-preparation")] None,
                |address| {
                    eprintln!("LocalBro engine=mio MQTT 3.1.1 TCP {address} (experimental)");
                    ready.send_replace(true);
                })
        });
        struct Stop(Arc<AtomicBool>);
        impl Drop for Stop {
            fn drop(&mut self) {self.0.store(true,Ordering::Release);}
        }
        let guard=Stop(stopping);
        let result=tokio::select! {
            result=&mut task=>result,
            _=shutdown.recv()=>{drop(guard);task.await}
        };
        self.ready.send_replace(false);
        result.map_err(io::Error::other)?
    }
}
