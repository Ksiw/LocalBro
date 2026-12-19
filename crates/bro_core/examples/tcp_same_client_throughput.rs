use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use std::time::{Duration, Instant};

use bro_core::{broker::MqttBroker, ConnectOptions, MqttClient, PublishBatchItem};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("bro_core=warn")),
        )
        .try_init();
    let message_count = std::env::var("MQTT_BENCH_MESSAGES")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(10_000);
    let port = std::env::var("MQTT_BENCH_PORT")
        .ok()
        .and_then(|value| value.parse::<u16>().ok())
        .unwrap_or(18_886);
    let batch_size = std::env::var("MQTT_BENCH_BATCH_SIZE")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(1)
        .max(1);
    let broker = MqttBroker::bind(format!("127.0.0.1:{port}")).await?;
    tokio::spawn(async move {
        let mut broker = broker;
        let _ = broker.run().await;
    });
    tokio::time::sleep(Duration::from_millis(50)).await;

    let received = Arc::new(AtomicU64::new(0));
    let client = MqttClient::with_options(ConnectOptions::new("same-client-throughput"));
    client.connect(&format!("mqtt://127.0.0.1:{port}")).await?;
    let received_callback = Arc::clone(&received);
    client
        .subscribe("throughput/topic", move |_| {
            received_callback.fetch_add(1, Ordering::Relaxed);
        })
        .await?;

    let payload = vec![b'x'; 32];
    let started = Instant::now();
    for first_index in (0..message_count).step_by(batch_size) {
        let remaining = message_count.saturating_sub(first_index);
        let count = usize::try_from(remaining)
            .unwrap_or(usize::MAX)
            .min(batch_size);
        if batch_size == 1 {
            if let Err(error) = client.publish("throughput/topic", payload.clone()).await {
                eprintln!("publish failed at {first_index}: {error:?}");
                return Err(error.into());
            }
            continue;
        }
        let batch = (0..count)
            .map(|_| PublishBatchItem::new("throughput/topic", payload.clone()))
            .collect();
        if let Err(error) = client.publish_batch(batch).await {
            eprintln!("publish batch failed at {first_index}: {error:?}");
            return Err(error.into());
        }
    }
    let publish_elapsed = started.elapsed();

    tokio::time::timeout(Duration::from_secs(20), async {
        while received.load(Ordering::Relaxed) < message_count {
            tokio::task::yield_now().await;
        }
    })
    .await?;

    println!("published: {message_count}");
    println!("batch size: {batch_size}");
    println!("received: {}", received.load(Ordering::Relaxed));
    println!(
        "publish rate: {:.0} msg/s",
        message_count as f64 / publish_elapsed.as_secs_f64()
    );
    println!(
        "end-to-end rate: {:.0} msg/s",
        message_count as f64 / started.elapsed().as_secs_f64()
    );
    Ok(())
}
