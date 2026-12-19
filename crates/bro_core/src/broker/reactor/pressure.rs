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
    pub pauses: AtomicU64,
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
            "delivery: required_retries={} required_queue_disconnects={} recipient_errors={}",
            self.required_retries.load(Ordering::Relaxed),
            self.required_full.load(Ordering::Relaxed),
            self.recipient_errors.load(Ordering::Relaxed)
        );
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
    pub retry: Vec<Delivery>,
}

impl Pause {
    pub fn waiting(&mut self, shared: &Shared) -> bool {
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
