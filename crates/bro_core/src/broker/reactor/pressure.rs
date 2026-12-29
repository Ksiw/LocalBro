use super::{
    mpsc, routes, AtomicU64, AtomicUsize, Client, ClientId, Delivery, HashSet, Mutex, Ordering,
    Shared, Work, WorkerHandle, MAX_CLIENT_OUTPUT, WORK_QUEUE_CAPACITY,
};

#[derive(Default)]
pub(super) struct Metrics {
    timing: Mutex<routes::Timing>,
    pub received: AtomicU64,
    pub encoded: AtomicU64,
    pub written: AtomicU64,
    pub unsent: AtomicU64,
    pub output_drops: AtomicU64,
    pub batch_drops: AtomicU64,
    pub will_deferred: AtomicU64,
    pub will_requeued: AtomicU64,
    pub channel_drops: AtomicU64,
    pub missing_recipient: AtomicU64,
    pub takeovers: AtomicU64,
    pub takeover_closed: AtomicU64,
    pub takeover_gone: AtomicU64,
    pub takeover_peak: AtomicUsize,
    pub takeover_wake_errors: AtomicU64,
    pub pauses: AtomicU64,
    pub fanout_pauses: AtomicU64,
    pub required_retries: AtomicU64,
    pub required_full: AtomicU64,
    pub recipient_errors: AtomicU64,
    pub max_output: AtomicUsize,
    pub max_pending: AtomicUsize,
    pub max_batch: AtomicUsize,
    pub max_channel: AtomicUsize,
    slow: Mutex<HashSet<ClientId>>,
    slow_count: AtomicUsize,
}

fn peak(counter: &AtomicUsize, value: usize) {
    if value > counter.load(Ordering::Relaxed) {
        counter.fetch_max(value, Ordering::Relaxed);
    }
}

impl Metrics {
    pub fn observe_batch(&self, count: usize) {
        peak(&self.max_batch, count);
    }
    pub fn account(&self, client: &Client) {
        let mut total = self.timing.lock().unwrap();
        total.fast += client.timing.fast;
        total.locked += client.timing.locked;
        total.samples += client.timing.samples;
        total.nanos += client.timing.nanos;
        self.received.fetch_add(client.received, Ordering::Relaxed);
        self.encoded.fetch_add(client.encoded, Ordering::Relaxed);
        self.written
            .fetch_add(client.written_total, Ordering::Relaxed);
        self.unsent.fetch_add(
            (client.output.len() - client.written) as u64,
            Ordering::Relaxed,
        );
    }

    pub fn report(&self) {
        eprintln!(
            "takeover: queued={} closed={} already_gone={} peak_pending={} wake_errors={}",
            self.takeovers.load(Ordering::Relaxed),
            self.takeover_closed.load(Ordering::Relaxed),
            self.takeover_gone.load(Ordering::Relaxed),
            self.takeover_peak.load(Ordering::Relaxed),
            self.takeover_wake_errors.load(Ordering::Relaxed),
        );
        eprintln!(
            "delivery: required_retries={} required_queue_disconnects={} recipient_errors={}",
            self.required_retries.load(Ordering::Relaxed),
            self.required_full.load(Ordering::Relaxed),
            self.recipient_errors.load(Ordering::Relaxed)
        );
        eprintln!("qos0_fanout_pauses={}", self.fanout_pauses.load(Ordering::Relaxed));
        let t = self.timing.lock().unwrap();
        eprintln!(
            "routing: snapshot={} locked={} samples={} acquire_ns_total={}",
            t.fast, t.locked, t.samples, t.nanos
        );
        eprintln!(
            "traffic: qos0_received={} qos0_encoded={} written_bytes={} unsent_bytes={}",
            self.received.load(Ordering::Relaxed),
            self.encoded.load(Ordering::Relaxed),
            self.written.load(Ordering::Relaxed),
            self.unsent.load(Ordering::Relaxed)
        );
        eprintln!(
            "will: deferred={} requeued={}",
            self.will_deferred.load(Ordering::Relaxed),
            self.will_requeued.load(Ordering::Relaxed)
        );
        eprintln!("pressure: output_drops={} batch_drops={} channel_drops={} missing_recipient={} pauses={} max_output_bytes={} max_pending_messages={} max_batch_messages={} max_worker_batches={}",
            self.output_drops.load(Ordering::Relaxed), self.batch_drops.load(Ordering::Relaxed),
            self.channel_drops.load(Ordering::Relaxed), self.missing_recipient.load(Ordering::Relaxed),
            self.pauses.load(Ordering::Relaxed), self.max_output.load(Ordering::Relaxed),
            self.max_pending.load(Ordering::Relaxed), self.max_batch.load(Ordering::Relaxed),
            self.max_channel.load(Ordering::Relaxed));
    }

    pub fn observe(&self, id: ClientId, client: &mut Client) {
        let bytes = client.output.len() - client.written + client.pending_bytes;
        peak(&self.max_output, bytes);
        peak(&self.max_pending, client.pending.len());
        if !client.slow && bytes >= MAX_CLIENT_OUTPUT / 8 {
            let mut slow = self.slow.lock().unwrap();
            slow.insert(id);
            self.slow_count.store(slow.len(), Ordering::Release);
            client.slow = true;
        } else if client.slow && bytes <= MAX_CLIENT_OUTPUT / 16 {
            self.clear(id);
            client.slow = false;
        }
    }

    pub fn clear(&self, id: ClientId) {
        let mut slow = self.slow.lock().unwrap();
        slow.remove(&id);
        self.slow_count.store(slow.len(), Ordering::Release);
    }

    // Use the full route across workers. A cluster of slow clients on one
    // worker must not stall a publisher whose other recipients are healthy.
    pub fn fanout_overloaded(&self, subs: &[super::Subscription]) -> bool {
        self.slow_recipients(subs, subs.len() / 2 + 1)
    }

    fn slow_recipients(&self, subs: &[super::Subscription], threshold: usize) -> bool {
        if self.slow_count.load(Ordering::Acquire) < threshold {
            return false;
        }
        let slow = self.slow.lock().unwrap();
        subs.iter().filter(|sub| slow.contains(&sub.client)).nth(threshold - 1).is_some()
    }

    pub fn blocked(&self, worker: usize, batch: &[Delivery]) -> Option<usize> {
        if self.slow_count.load(Ordering::Acquire) == 0 {
            return None;
        }
        let slow = self.slow.lock().unwrap();
        batch
            .iter()
            .find_map(|d| d.blocked_token(|token| slow.contains(&ClientId { worker, token })))
    }
}

impl WorkerHandle {
    pub fn notify(&self) {
        if !self.notified.swap(true, Ordering::AcqRel) && self.wake.wake().is_err() {
            self.notified.store(false, Ordering::Release);
        }
    }

    // Count reserved delivery slots, including concurrent nonblocking sends.
    pub fn enqueue(
        &self,
        batch: Vec<Delivery>,
        metrics: &Metrics,
    ) -> Result<(), mpsc::TrySendError<Work>> {
        peak(&metrics.max_batch, batch.len());
        let depth = self.depth.fetch_add(1, Ordering::AcqRel) + 1;
        match self.sender.try_send(Work::Deliver(batch)) {
            Ok(()) => {
                peak(&metrics.max_channel, depth.min(WORK_QUEUE_CAPACITY));
                self.notify();
                Ok(())
            }
            Err(e) => {
                self.depth.fetch_sub(1, Ordering::AcqRel);
                Err(e)
            }
        }
    }
}

pub(super) struct Pause {
    pub worker: usize,
    pub slow_token: Option<usize>,
    pub fanout: Option<(super::Arc<[super::Subscription]>, std::time::Instant)>,
    pub retry: Vec<Delivery>,
}

impl Pause {
    pub fn waiting(&mut self, shared: &Shared) -> bool {
        if let Some((subs, deadline)) = &self.fanout {
            return std::time::Instant::now() < *deadline
                && shared.metrics.slow_recipients(subs, subs.len() / 4 + 1);
        }
        let dest = &shared.workers[self.worker];
        if dest.depth.load(Ordering::Acquire) > WORK_QUEUE_CAPACITY / 4 {
            return true;
        }
        if let Some(token) = self.slow_token {
            if shared.metrics.slow.lock().unwrap().contains(&ClientId {
                worker: self.worker,
                token,
            }) {
                return true;
            }
        }
        if !self.retry.is_empty() {
            let batch = std::mem::take(&mut self.retry);
            match dest.enqueue(batch, &shared.metrics) {
                Err(mpsc::TrySendError::Full(Work::Deliver(batch))) => {
                    self.retry = batch;
                    return true;
                }
                Err(mpsc::TrySendError::Disconnected(Work::Deliver(batch))) => {
                    shared.metrics.channel_drops.fetch_add(
                        batch.iter().map(Delivery::weight).sum::<usize>() as u64,
                        Ordering::Relaxed,
                    );
                }
                _ => {}
            }
        }
        false
    }
}

#[cfg(test)]
mod fanout_pressure_tests {
    use super::*;
    use super::super::Subscription;

    #[test]
    fn overload_counts_only_recipients_of_this_route_across_workers() {
        let subs: Vec<_> = (0..100).map(|index| Subscription {
            client: ClientId { worker: index / 10, token: index % 10 + 1 },
            qos: 0,
            no_local: false,
            retain_as_published: false,
            sub_id: 0,
            persistent_id: None,
            #[cfg(feature = "security-preparation")]
            principal: None,
        }).collect();
        let metrics = Metrics::default();
        for count in [1, 10, 50, 51, 100, 26, 25, 0] {
            let mut slow = metrics.slow.lock().unwrap();
            slow.clear();
            slow.extend(subs[..count].iter().map(|sub| sub.client));
            slow.extend((0..100).map(|token| ClientId { worker: 20, token }));
            metrics.slow_count.store(slow.len(), Ordering::Release);
            drop(slow);
            assert_eq!(metrics.fanout_overloaded(&subs), count > 50);
            assert_eq!(metrics.slow_recipients(&subs, subs.len() / 4 + 1), count > 25);
        }
    }
}
