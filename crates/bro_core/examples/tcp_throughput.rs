use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use std::time::{Duration, Instant};

use bro_core::{broker::MqttBroker, ConnectOptions, MqttClient};

const PORT: u16 = 18_885;
const MESSAGE_COUNT: u64 = 10_000;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let port = std::env::var("MQTT_BENCH_PORT")
        .ok()
        .and_then(|value| value.parse::<u16>().ok())
        .unwrap_or(PORT);
    let broker = MqttBroker::bind(format!("127.0.0.1:{port}")).await?;
    tokio::spawn(async move {
        let mut broker = broker;
        let _ = broker.run().await;
    });
    tokio::time::sleep(Duration::from_millis(50)).await;

    let payload_size = std::env::var("MQTT_BENCH_PAYLOAD_BYTES")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(32);
    let with_subscriber = std::env::var("MQTT_BENCH_NO_SUBSCRIBER").as_deref() != Ok("1");
    let subscriber_count = std::env::var("MQTT_BENCH_SUBSCRIBERS")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(1)
        .max(1);
    let payload = vec![b'x'; payload_size];
    let received = Arc::new(AtomicU64::new(0));
    let _subscribers = if with_subscriber {
        let mut subscribers = Vec::with_capacity(subscriber_count);
        for index in 0..subscriber_count {
            let subscriber = MqttClient::with_options(ConnectOptions::new(format!(
                "throughput-subscriber-{index}"
            )));
            subscriber
                .connect(&format!("mqtt://127.0.0.1:{port}"))
                .await?;
            let received_callback = Arc::clone(&received);
            subscriber
                .subscribe("throughput/topic", move |_| {
                    received_callback.fetch_add(1, Ordering::Relaxed);
                })
                .await?;
            subscribers.push(subscriber);
        }
        Some(subscribers)
    } else {
        None
    };

    let publisher = MqttClient::with_options(ConnectOptions::new("throughput-publisher"));
    publisher
        .connect(&format!("mqtt://127.0.0.1:{port}"))
        .await?;

    let started = Instant::now();
    for _ in 0..MESSAGE_COUNT {
        publisher
            .publish("throughput/topic", payload.clone())
            .await?;
    }
    let publish_elapsed = started.elapsed();

    let expected_messages = MESSAGE_COUNT * subscriber_count as u64;
    if with_subscriber {
        tokio::time::timeout(Duration::from_secs(20), async {
            while received.load(Ordering::Relaxed) < expected_messages {
                tokio::task::yield_now().await;
            }
        })
        .await?;
    }
    let end_to_end_elapsed = started.elapsed();

    println!("mqtt5 TCP throughput");
    println!("payload bytes: {payload_size}");
    println!("subscriber: {with_subscriber}");
    println!(
        "subscriber count: {}",
        if with_subscriber { subscriber_count } else { 0 }
    );
    println!("published: {MESSAGE_COUNT}");
    println!("received: {}", received.load(Ordering::Relaxed));
    println!(
        "publisher rate: {:.0} msg/s",
        MESSAGE_COUNT as f64 / publish_elapsed.as_secs_f64()
    );
    println!(
        "publish-to-all delivery rate: {:.0} msg/s",
        expected_messages as f64 / end_to_end_elapsed.as_secs_f64()
    );

    Ok(())
}
