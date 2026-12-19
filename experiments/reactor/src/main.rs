use std::io;
use std::net::SocketAddr;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;

fn main() -> io::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    if args.len() > 5 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "usage: localbro-reactor-experiment [address] [workers] [retained_directory] [snapshot_interval_seconds]",
        ));
    }
    let address: SocketAddr = args
        .get(1)
        .map_or("0.0.0.0:22883", String::as_str)
        .parse()
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid address"))?;
    let count: usize = args
        .get(2)
        .map_or(Ok(4), |s| s.parse())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid worker count"))?;
    if count == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "worker count must be positive",
        ));
    }
    let snapshot = if let Some(directory) = args.get(3) {
        let interval = args
            .get(4)
            .map_or(Ok(600), |value| value.parse::<u64>())
            .map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidInput, "invalid snapshot interval")
            })?;
        if interval == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "snapshot interval must be positive",
            ));
        }
        Some((
            std::path::Path::new(directory),
            Duration::from_secs(interval),
        ))
    } else {
        None
    };
    let stopping = Arc::new(AtomicBool::new(false));
    signal_hook::flag::register(signal_hook::consts::SIGINT, Arc::clone(&stopping))?;
    signal_hook::flag::register(signal_hook::consts::SIGTERM, Arc::clone(&stopping))?;
    bro_core::broker::reactor::run_experiment(address, count, snapshot, stopping)
}
