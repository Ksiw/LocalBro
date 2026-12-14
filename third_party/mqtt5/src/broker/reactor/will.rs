//! Wills are owned by the router so takeover and deadline cancellation are atomic.
use super::*;

pub(super) struct Will {
    topic: Arc<str>,
    payload: Payload,
    qos: u8,
    retain: bool,
    delay: u32,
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
    if v5 {
        let len = varint_at(body, pos)?;
        let end = pos.checked_add(len).ok_or(io::ErrorKind::InvalidData)?;
        let props = body.get(*pos..end).ok_or(io::ErrorKind::InvalidData)?;
        *pos = end;
        let mut i = 0;
        while i < props.len() {
            if varint_at(props, &mut i)? != 0x18 {
                return Err(io::ErrorKind::Unsupported.into());
            }
            if delay.is_some() {
                return Err(io::ErrorKind::InvalidData.into());
            }
            let bytes = props.get(i..i + 4).ok_or(io::ErrorKind::InvalidData)?;
            delay = Some(u32::from_be_bytes(bytes.try_into().unwrap()));
            i += 4;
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
        deadline: None,
        owner,
        #[cfg(feature = "security-preparation")]
        principal: None,
    }))
}

impl Will {
    #[cfg(feature = "security-preparation")]
    pub(super) fn authorize(&mut self, client: &Client, shared: &Shared) -> bool {
        self.principal = client.principal.clone();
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
                    send(shared, target, std::mem::take(&mut batches.queues[target]));
                }
                if route_to_subscriber(
                    router,
                    sub,
                    source,
                    name,
                    &self.payload,
                    self.qos,
                    false,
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
                send(shared, worker, queue);
            }
        }
        for target in wake.iter() {
            let _ = shared.workers[target].wake.wake();
        }
    }
}

fn send(shared: &Shared, worker: usize, queue: Vec<Delivery>) {
    let count = queue.len();
    if shared.workers[worker]
        .enqueue(queue, &shared.metrics)
        .is_err()
    {
        shared
            .metrics
            .channel_drops
            .fetch_add(count as u64, Ordering::Relaxed);
    }
}

#[derive(Default)]
pub(super) struct Wills {
    entries: HashMap<Arc<str>, Will>,
    deadlines: std::collections::BTreeSet<(Instant, Arc<str>)>,
}
impl Wills {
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
    if let Some(name) = &client.client_id {
        shared.router.lock().unwrap().wills.cancel(name, id);
    }
}
