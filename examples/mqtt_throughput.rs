//! Load generator for scripts/benchmark_mqtt.py.

use mqtt5::{ConnectOptions, MqttClient, ProtocolVersion, PublishBatchItem, QoS, SubscribeOptions};
use std::{
    sync::{
        atomic::{AtomicU64, Ordering::Relaxed},
        Arc,
    },
    time::Duration,
};
use tokio::{
    sync::Barrier,
    task::JoinSet,
    time::{sleep, sleep_until, timeout_at, Instant},
};

const PAIRS: usize = 64;
const BATCH_SIZE: usize = 512;
const PAYLOAD: &[u8] = b"payload";

struct Lane {
    publisher: MqttClient,
    subscriber: MqttClient,
    delivered: Arc<AtomicU64>,
    sent: AtomicU64,
    topic: String,
}

impl Lane {
    async fn connect(url: &str, index: usize) -> Self {
        let client = |role| {
            MqttClient::with_options(
                ConnectOptions::new(format!("{role}-{index}"))
                    .with_protocol_version(ProtocolVersion::V5)
                    .with_automatic_reconnect(false),
            )
        };
        let topic = format!("bench/tcp/{index}");
        let subscriber = client("sub");
        subscriber.connect(url).await.expect("subscriber connect");
        let delivered = Arc::new(AtomicU64::new(0));
        let counter = Arc::clone(&delivered);
        let (_, granted) = subscriber
            .subscribe_with_options_inline(&topic, SubscribeOptions::default(), move |_| {
                counter.fetch_add(1, Relaxed);
            })
            .await
            .expect("subscribe");
        assert_eq!(QoS::AtMostOnce, granted);
        let publisher = client("pub");
        publisher.connect(url).await.expect("publisher connect");
        Self {
            publisher,
            subscriber,
            delivered,
            sent: AtomicU64::new(0),
            topic,
        }
    }

    async fn publish(
        &self,
        mut scheduled: Instant,
        deadline: Instant,
        interval: Duration,
    ) -> Result<(), String> {
        let items = vec![PublishBatchItem::new(&self.topic, PAYLOAD.to_vec()); BATCH_SIZE];
        while scheduled < deadline {
            sleep_until(scheduled).await;
            if Instant::now() >= deadline {
                break;
            }
            timeout_at(
                deadline + Duration::from_secs(10),
                self.publisher.publish_batch(items.clone()),
            )
            .await
            .map_err(|_| format!("publication stalled on {}", self.topic))?
            .map_err(|error| error.to_string())?;
            self.sent.fetch_add(BATCH_SIZE as u64, Relaxed);
            scheduled = (scheduled + interval).max(Instant::now());
        }
        Ok(())
    }
}

fn counts(lanes: &[Arc<Lane>]) -> (u64, u64) {
    lanes.iter().fold((0, 0), |(sent, delivered), lane| {
        (
            sent + lane.sent.load(Relaxed),
            delivered + lane.delivered.load(Relaxed),
        )
    })
}

async fn phase(lanes: &[Arc<Lane>], secs: u64, rate: u64, measured: bool) {
    let interval = Duration::from_secs_f64((lanes.len() * BATCH_SIZE) as f64 / rate as f64);
    let start_gate = Arc::new(Barrier::new(lanes.len() + 1));
    let start = Instant::now() + Duration::from_millis(100);
    let deadline = start + Duration::from_secs(secs);
    let mut tasks = JoinSet::new();
    for (index, lane) in lanes.iter().enumerate() {
        let scheduled = start + interval.mul_f64(index as f64 / lanes.len() as f64);
        let lane = Arc::clone(lane);
        let start_gate = Arc::clone(&start_gate);
        tasks.spawn(async move {
            start_gate.wait().await;
            lane.publish(scheduled, deadline, interval).await
        });
    }
    let (sent_before, received_before) = counts(lanes);
    start_gate.wait().await;
    sleep_until(start).await;
    if measured {
        println!("MEASURE_START");
    }
    let mut elapsed = 0;
    let mut previous_sent = sent_before;
    let mut previous_delivered = received_before;
    let mut previous_time = start;
    let mut max_interval_gap = 0;
    while elapsed < secs {
        elapsed = std::cmp::min(elapsed + 15, secs);
        sleep_until(start + Duration::from_secs(elapsed)).await;
        let (sent, delivered) = counts(lanes);
        let sampled = Instant::now();
        if measured {
            println!(
                "sample_sec={elapsed} sent={} received={} interval_deliveries_per_second={:.0}",
                sent - sent_before,
                delivered - received_before,
                (delivered - previous_delivered) as f64 / (sampled - previous_time).as_secs_f64(),
            );
        }
        max_interval_gap =
            max_interval_gap.max(sent.saturating_sub(sent_before + delivered - received_before));
        previous_sent = sent;
        previous_delivered = delivered;
        previous_time = sampled;
    }
    if measured {
        println!("MEASURE_END");
    }
    let measured_received = previous_delivered - received_before;
    let seconds = (previous_time - start).as_secs_f64();
    while let Some(result) = tasks.join_next().await {
        result.unwrap().unwrap();
    }
    let mut previous = counts(lanes);
    let drains_started = Instant::now();
    let mut last_change = drains_started;
    while previous.0 != previous.1
        && last_change.elapsed() < Duration::from_secs(2)
        && drains_started.elapsed() < Duration::from_secs(10)
    {
        sleep(Duration::from_millis(100)).await;
        let current = counts(lanes);
        if current != previous {
            last_change = Instant::now();
        }
        previous = current;
    }
    let (sent, delivered) = (previous.0 - sent_before, previous.1 - received_before);
    if measured {
        let mismatched_pairs = lanes
            .iter()
            .filter(|lane| lane.sent.load(Relaxed) != lane.delivered.load(Relaxed))
            .count();
        println!(
            "RESULT seconds={seconds:.3} sent_per_second={:.0} deliveries_per_second={:.0} sent={sent} received_after_drain={delivered} unmatched={} mismatched_pairs={mismatched_pairs} max_interval_gap={max_interval_gap} drain_millis={}",
            (previous_sent - sent_before) as f64 / seconds,
            measured_received as f64 / seconds,
            i128::from(sent) - i128::from(delivered),
            drains_started.elapsed().as_millis()
        );
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 16)]
async fn main() {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [port, rate, seconds] = args.as_slice() else {
        eprintln!("Use scripts/benchmark_mqtt.py to run this benchmark.");
        std::process::exit(2);
    };
    let port: u16 = port.parse().expect("TCP port");
    let rate: std::num::NonZeroU64 = rate.parse().expect("positive send rate");
    let seconds: std::num::NonZeroU64 = seconds.parse().expect("positive duration");
    let url = format!("mqtt://127.0.0.1:{port}");
    let mut lanes = Vec::with_capacity(PAIRS);
    for index in 0..PAIRS {
        lanes.push(Arc::new(Lane::connect(&url, index).await));
    }
    phase(&lanes, 10, rate.get(), false).await;

    // Use fresh counters and connections for the measured phase.
    for lane in lanes.drain(..) {
        let _ = tokio::join!(lane.publisher.disconnect(), lane.subscriber.disconnect());
    }
    for index in PAIRS..2 * PAIRS {
        lanes.push(Arc::new(Lane::connect(&url, index).await));
    }
    phase(&lanes, seconds.get(), rate.get(), true).await;
}
