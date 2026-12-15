use super::{Arc, BrokerStats, MqttBroker};
use mqtt5::broker::reactor::MioBroker;
use tokio::sync::{broadcast, watch};

pub(crate) fn use_mio() -> Result<bool, String> {
    match std::env::var("LOCALBRO_ENGINE").as_deref() {
        Ok("tokio") | Err(std::env::VarError::NotPresent) => Ok(false),
        Ok("mio") => Ok(true),
        _ => Err("LOCALBRO_ENGINE must be tokio or mio".into()),
    }
}

pub(super) enum Engine {
    Tokio(Box<MqttBroker>),
    Mio(Box<MioBroker>),
}

impl Engine {
    pub fn stats(&self) -> Arc<BrokerStats> {
        match self {
            Self::Tokio(b) => b.stats(),
            Self::Mio(b) => b.stats(),
        }
    }
    pub fn ready_receiver(&self) -> watch::Receiver<bool> {
        match self {
            Self::Tokio(b) => b.ready_receiver(),
            Self::Mio(b) => b.ready_receiver(),
        }
    }
    pub fn shutdown_sender(&self) -> Option<broadcast::Sender<()>> {
        match self {
            Self::Tokio(b) => b.shutdown_sender(),
            Self::Mio(b) => Some(b.shutdown_sender()),
        }
    }
    pub async fn run(&mut self) -> mqtt5::Result<()> {
        match self {
            Self::Tokio(b) => b.run().await,
            Self::Mio(b) => b.run().await.map_err(Into::into),
        }
    }
}
