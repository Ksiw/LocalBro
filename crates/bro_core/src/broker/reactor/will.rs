//! Wills are owned by the router so takeover and deadline cancellation are atomic.
use super::{
    bytes_at, has_forbidden_topic_byte, io, masks, mpsc, route_to_subscriber, routes, str_at,
    varint_at, Arc, Batches, Client, ClientId, Delivery, Duration, HashMap, Instant, Ordering,
    Payload, RetainedMessage, RouterState, Shared, VecDeque, Work, MAX_BATCH_DELIVERIES,
    WORK_QUEUE_CAPACITY,
};
#[cfg(test)]
use super::{
    pressure, AtomicBool, AtomicUsize, DeliveryMeta, DeliveryTopic, Mutex, Poll, Settings, Waker,
    WorkerHandle, WAKE,
};

pub(super) struct Will {
    topic: Arc<str>,
    payload: Payload,
    qos: u8,
    retain: bool,
    delay: u32,
    expiry: Option<u32>,
    props: Option<Arc<[u8]>>,
    deadline: Option<Instant>,
    owner: ClientId,
    #[cfg(feature = "security-preparation")]
    principal: Option<Arc<str>>,
}

pub(super) fn parse(
    body: &[u8],
    pos: &mut usize,
    flags: u8,
    v5: bool,
    owner: ClientId,
) -> io::Result<Option<Will>> {
    if flags & 4 == 0 {
        return Ok(None);
    }
    let mut delay = None;
    let mut expiry = None;
    let mut raw_props = Vec::new();
    if v5 {
        let len = varint_at(body, pos)?;
        let end = pos.checked_add(len).ok_or(io::ErrorKind::InvalidData)?;
        let props = body.get(*pos..end).ok_or(io::ErrorKind::InvalidData)?;
        *pos = end;
        let mut i = 0;
        let mut seen = 0u8;
        while i < props.len() {
            let prop_id = varint_at(props, &mut i)?;
            match prop_id {
                0x18 => {
                    if delay.is_some() {
                        return Err(io::ErrorKind::InvalidData.into());
                    }
                    let bytes = props.get(i..i + 4).ok_or(io::ErrorKind::InvalidData)?;
                    delay = Some(u32::from_be_bytes(bytes.try_into().unwrap()));
                    i += 4;
                }
                0x02 => {
                    if expiry.is_some() {
                        return Err(io::ErrorKind::InvalidData.into());
                    }
                    let bytes = props.get(i..i + 4).ok_or(io::ErrorKind::InvalidData)?;
                    expiry = Some(u32::from_be_bytes(bytes.try_into().unwrap()));
                    i += 4;
                }
                0x01 => {
                    if seen & 1 != 0 {
                        return Err(io::ErrorKind::InvalidData.into());
                    }
                    seen |= 1;
                    let val = *props.get(i).ok_or(io::ErrorKind::InvalidData)?;
                    if val > 1 {
                        return Err(io::ErrorKind::InvalidData.into());
                    }
                    raw_props.extend_from_slice(&[0x01, val]);
                    i += 1;
                }
                0x03 | 0x08 => {
                    let bit = if prop_id == 0x03 { 2 } else { 4 };
                    if seen & bit != 0 {
                        return Err(io::ErrorKind::InvalidData.into());
                    }
                    seen |= bit;
                    let start = i;
                    let _ = str_at(props, &mut i)?;
                    raw_props.push(if prop_id == 3 { 3 } else { 8 });
                    raw_props.extend_from_slice(&props[start..i]);
                }
                0x09 => {
                    if seen & 8 != 0 {
                        return Err(io::ErrorKind::InvalidData.into());
                    }
                    seen |= 8;
                    let start = i;
                    let _ = bytes_at(props, &mut i)?;
                    raw_props.push(0x09);
                    raw_props.extend_from_slice(&props[start..i]);
                }
                0x26 => {
                    let start = i;
                    let _ = str_at(props, &mut i)?;
                    let _ = str_at(props, &mut i)?;
                    raw_props.push(0x26);
                    raw_props.extend_from_slice(&props[start..i]);
                }
                _ => return Err(io::ErrorKind::Unsupported.into()),
            }
        }
    }
    let topic = str_at(body, pos)?;
    if topic.is_empty() || has_forbidden_topic_byte(topic) {
        return Err(io::ErrorKind::InvalidData.into());
    }
    Ok(Some(Will {
        topic: Arc::from(topic),
        payload: Payload::from(bytes_at(body, pos)?),
        qos: (flags >> 3) & 3,
        retain: flags & 32 != 0,
        delay: delay.unwrap_or(0),
        expiry,
        props: (!raw_props.is_empty()).then(|| Arc::from(raw_props)),
        deadline: None,
        owner,
        #[cfg(feature = "security-preparation")]
        principal: None,
    }))
}

impl Will {
    #[cfg(feature = "security-preparation")]
    pub(super) fn authorize(&mut self, client: &Client, shared: &Shared) -> bool {
        self.principal.clone_from(&client.principal);
        self.allowed(shared)
    }
    #[cfg(feature = "security-preparation")]
    fn allowed(&self, shared: &Shared) -> bool {
        shared
            .auth
            .as_ref()
            .is_none_or(|auth| auth.authorize_publish(self.principal.as_deref(), &self.topic))
    }

    fn publish(self, router: &mut RouterState, shared: &Shared) {
        #[cfg(feature = "security-preparation")]
        if !self.allowed(shared) {
            return;
        }
        if self.retain {
            if self.payload.is_empty() {
                router.retained.remove(self.topic.as_ref());
            } else if shared
                .settings
                .check_retained(router, &self.topic, self.payload.len())
                .is_ok()
            {
                router.retained.insert(
                    self.topic.to_string(),
                    RetainedMessage {
                        qos: self.qos,
                        payload: self.payload.retained(),
                        expires_at: None,
                        props: None,
                    },
                );
            } else {
                shared.metrics.output_drops.fetch_add(1, Ordering::Relaxed);
                return;
            }
            router.retained_generation = router.retained_generation.wrapping_add(1);
        }
        let mut batches = Batches::new(shared.workers.len());
        let mut wake = masks::Workers::default();
        // The closing worker also has to wake if it owns persistent subscribers.
        let source = ClientId {
            worker: usize::MAX,
            token: 0,
        };
        let result = routes::visit_locked(
            shared.routes.as_ref(),
            router,
            &self.topic,
            |router, name, sub| {
                if sub.client == self.owner && sub.persistent_id.is_none() {
                    return Ok(());
                }
                let target = sub.client.worker;
                if batches.size(target) >= MAX_BATCH_DELIVERIES {
                    router
                        .wills
                        .send(shared, target, std::mem::take(&mut batches.queues[target]));
                }
                if route_to_subscriber(
                    router,
                    sub,
                    source,
                    name,
                    &self.payload,
                    self.qos,
                    false,
                    self.expiry
                        .map(|s| Instant::now() + Duration::from_secs(u64::from(s))),
                    self.props.clone(),
                    &mut batches,
                    shared,
                    None,
                    &mut wake,
                )
                .is_err()
                {
                    shared
                        .metrics
                        .recipient_errors
                        .fetch_add(1, Ordering::Relaxed);
                }
                Ok(())
            },
        );
        if result.is_err() {
            shared
                .metrics
                .recipient_errors
                .fetch_add(1, Ordering::Relaxed);
        }
        for (worker, queue) in batches.queues.into_iter().enumerate() {
            if !queue.is_empty() {
                router.wills.send(shared, worker, queue);
            }
        }
        for target in wake.iter() {
            let _ = shared.workers[target].wake.wake();
        }
    }
}

// Only undelivered worker batches are held here. Router lock serializes
// producers and retries. Never repeat the retained or offline writes.
const MAX_RETRY_BYTES: usize = 32 * 1024 * 1024;
const MAX_RETRY_ITEMS: usize = 65536;
#[derive(Default)]
pub(super) struct Wills {
    entries: HashMap<Arc<str>, Will>,
    deadlines: std::collections::BTreeSet<(Instant, Arc<str>)>,
    pending: HashMap<usize, VecDeque<(Vec<Delivery>, usize)>>,
    bytes: usize,
    items: usize,
}
impl Wills {
    fn send(&mut self, shared: &Shared, worker: usize, batch: Vec<Delivery>) {
        let dest = &shared.workers[worker];
        let n = batch.len();
        let batch = if self.pending.contains_key(&worker) {
            batch
        } else {
            match dest.enqueue(batch, &shared.metrics) {
                Ok(()) => return,
                Err(mpsc::TrySendError::Full(Work::Deliver(v))) => v,
                Err(_) => {
                    shared
                        .metrics
                        .channel_drops
                        .fetch_add(n as u64, Ordering::Relaxed);
                    return;
                }
            }
        };
        let cost = batch.capacity() * std::mem::size_of::<Delivery>()
            + batch
                .iter()
                .map(|d| d.payload.len() + d.topic.len())
                .sum::<usize>();
        if self.bytes + cost > MAX_RETRY_BYTES || self.items + n > MAX_RETRY_ITEMS {
            shared
                .metrics
                .channel_drops
                .fetch_add(n as u64, Ordering::Relaxed);
            return;
        }
        self.bytes += cost;
        self.items += n;
        shared
            .metrics
            .will_deferred
            .fetch_add(n as u64, Ordering::Relaxed);
        self.pending
            .entry(worker)
            .or_default()
            .push_back((batch, cost));
        if !dest.retry_will.swap(true, Ordering::Release) {
            let _ = dest.wake.wake();
        }
    }

    pub(super) fn retry(&mut self, shared: &Shared, worker: usize) {
        let dest = &shared.workers[worker];
        let queue = self.pending.get_mut(&worker).expect("pending Will worker");
        for _ in 0..WORK_QUEUE_CAPACITY {
            let Some((batch, cost)) = queue.pop_front() else {
                break;
            };
            let n = batch.len();
            match dest.enqueue(batch, &shared.metrics) {
                Ok(()) => {
                    shared
                        .metrics
                        .will_requeued
                        .fetch_add(n as u64, Ordering::Relaxed);
                }
                Err(mpsc::TrySendError::Full(Work::Deliver(v))) => {
                    queue.push_front((v, cost));
                    break;
                }
                Err(_) => {
                    shared
                        .metrics
                        .channel_drops
                        .fetch_add(n as u64, Ordering::Relaxed);
                }
            }
            self.bytes -= cost;
            self.items -= n;
        }
        if queue.is_empty() {
            self.pending.remove(&worker);
            dest.retry_will.store(false, Ordering::Release);
        } else {
            let _ = dest.wake.wake();
        }
    }
    pub(super) fn insert(&mut self, id: &str, will: Will) {
        self.entries.insert(Arc::from(id), will);
    }
    pub(super) fn cancel(&mut self, id: &str, owner: ClientId) {
        if self
            .entries
            .get(id)
            .is_some_and(|w| w.owner == owner && w.deadline.is_none())
        {
            self.entries.remove(id);
        }
    }
    fn take(&mut self, id: &str) -> Option<Will> {
        let (key, will) = self.entries.remove_entry(id)?;
        if let Some(deadline) = will.deadline {
            self.deadlines.remove(&(deadline, key));
        }
        Some(will)
    }
}

impl RouterState {
    pub(super) fn reconnect_will(&mut self, id: &str, resume: bool, shared: &Shared) {
        if let Some(will) = self.wills.take(id) {
            if !resume || will.delay == 0 {
                will.publish(self, shared);
            }
        }
    }
    pub(super) fn disconnect_will(&mut self, id: &str, expiry: u32, shared: &Shared) {
        let Some(will) = self.wills.entries.get_mut(id) else {
            return;
        };
        let wait = will.delay.min(expiry);
        if wait == 0 {
            self.wills.take(id).unwrap().publish(self, shared);
        } else {
            let at = Instant::now() + Duration::from_secs(wait.into());
            will.deadline = Some(at);
            self.wills.deadlines.insert((at, Arc::from(id)));
        }
    }
    pub(super) fn due_wills(&mut self, now: Instant, shared: &Shared) {
        while let Some((at, id)) = self.wills.deadlines.first() {
            if *at > now {
                break;
            }
            let id = id.clone();
            self.wills.take(&id).unwrap().publish(self, shared);
        }
    }
}

pub(super) fn normal_disconnect(client: &Client, id: ClientId, shared: &Shared) {
    if let Some(name) = &client.mqtt_id {
        shared.router.lock().unwrap().wills.cancel(name, id);
    }
}

#[cfg(test)]
#[test]
fn full_worker_retries_wills_in_order_without_repeating_accepted_batches() {
    let poll = Poll::new().unwrap();
    let (sender, receiver) = mpsc::sync_channel(1);
    let shared = Shared {
        settings: Settings::default(),
        routes: None,
        router: Mutex::new(RouterState::default()),
        workers: vec![WorkerHandle {
            sender,
            wake: Arc::new(Waker::new(poll.registry(), WAKE).unwrap()),
            connecting: AtomicUsize::new(0),
            depth: AtomicUsize::new(0),
            notified: AtomicBool::new(false),
            retry_will: AtomicBool::new(false),
            retry_qos2: AtomicBool::new(false),
            takeovers: Default::default(),
        }],
        metrics: pressure::Metrics::default(),
        experimental_qos2: true,
        experimental_mqtt5: false,
        has_shared_subs: std::sync::atomic::AtomicBool::new(false),
        #[cfg(feature = "security-preparation")]
        auth: None,
    };
    let make = |token| {
        vec![Delivery {
            token,
            topic: DeliveryTopic::from(&Arc::from("will")),
            payload: Payload::from(&b"hello"[..]),
            qos: 2,
            retain: false,
            meta: DeliveryMeta::new(None, 0, None, None),
            ack_index: 0,
        }]
    };
    let mut wills = Wills::default();
    for token in 1..=3 {
        wills.send(&shared, 0, make(token));
    }
    wills.retry(&shared, 0);
    assert_eq!(wills.items, 2);
    for token in 1..=3 {
        let Work::Deliver(batch) = receiver.try_recv().unwrap() else {
            panic!()
        };
        shared.workers[0].depth.fetch_sub(1, Ordering::Relaxed);
        assert_eq!(batch[0].token, token);
        if token != 3 {
            wills.retry(&shared, 0);
        }
    }
    assert!(receiver.try_recv().is_err());
    assert_eq!((wills.bytes, wills.items), (0, 0));
    assert!(!shared.workers[0].retry_will.load(Ordering::Acquire));
    assert_eq!(shared.metrics.will_requeued.load(Ordering::Relaxed), 2);
    shared.workers[0]
        .sender
        .try_send(Work::Shutdown)
        .unwrap();
    wills.bytes = MAX_RETRY_BYTES;
    wills.send(&shared, 0, make(4));
    assert!(wills.pending.is_empty());
    assert_eq!(shared.metrics.channel_drops.load(Ordering::Relaxed), 1);
}
