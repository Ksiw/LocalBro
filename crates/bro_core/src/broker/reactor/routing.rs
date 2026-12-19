struct Batches {
    yield_after_frame: bool,
    qos2_targets: Vec<(DeliveryTopic, ClientId, u8, u32)>,
    extra: Vec<usize>,
    spare: Vec<Delivery>,
    queues: Vec<Vec<Delivery>>,
    active: masks::Workers,
    required: masks::Workers,
}

impl Batches {
    fn size(&self, worker: usize) -> usize {
        self.queues[worker].len() + self.extra[worker]
    }

    fn fits(&self, groups: &[Arc<fanout::Group>]) -> bool {
        groups.iter().all(|g| self.size(g.worker) + g.members.len() <= MAX_BATCH_DELIVERIES)
    }

    fn new(count: usize) -> Self {
        Self {
            yield_after_frame: false,
            qos2_targets: Vec::new(),
            extra: vec![0; count],
            spare: Vec::new(),
            queues: (0..count).map(|_| Vec::new()).collect(),
            active: masks::Workers::default(),
            required: masks::Workers::default(),
        }
    }

    // A queue is handed off whole. Only its last group member owns a
    // completion reference. The receiving worker publishes one result mask.
    fn push_single_qos1(
        &mut self,
        pending: &mut VecDeque<PendingAck>,
        source: usize,
        packet_id: u16,
        sub: &Subscription,
        topic: &Arc<str>,
        payload: &Payload,
    ) -> io::Result<()> {
        let worker = sub.client.worker;
        let queue = &mut self.queues[worker];
        if queue.len() + self.extra[worker] >= MAX_BATCH_DELIVERIES {
            return Err(io::ErrorKind::OutOfMemory.into());
        }
        let previous = queue
            .last_mut()
            .filter(|d| d.ack_index > 0 && d.ack_index < 64);
        let (index, completion) = match (previous, pending.back_mut()) {
            (Some(last), Some(ack))
                if last
                    .meta
                    .completion_ref()
                    .is_some_and(|c| std::ptr::eq(c, Arc::as_ptr(&ack.completion))) =>
            {
                ack.group.push(packet_id);
                (last.ack_index + 1, last.meta.take_completion())
            }
            _ => {
                let completion = Arc::new(PublishCompletion::new(source));
                let mut group = Vec::with_capacity(64);
                group.push(packet_id);
                pending.push_back(PendingAck {
                    packet_id,
                    group,
                    completion: completion.clone(),
                });
                (1, Some(completion))
            }
        };
        self.push(
            worker,
            Delivery {
                ack_index: index,
                token: sub.client.token,
                topic: topic.into(),
                payload: payload.clone(),
                qos: 1,
                retain: false,
                meta: DeliveryMeta::new(None, sub.sub_id, None, completion),
            },
        );
        Ok(())
    }

    fn receipt(&mut self, worker: usize, completion: &Arc<PublishCompletion>) -> Arc<PublishCompletion> {
        if let Some(last) = self.queues[worker].last_mut() {
            if last.ack_index == 0
                && last
                    .meta
                    .completion_ref()
                    .is_some_and(|c| std::ptr::eq(c, Arc::as_ptr(completion)))
            {
                last.ack_index = FANOUT_MORE;
                return last.meta.take_completion().unwrap();
            }
        }
        completion.add_delivery();
        completion.clone()
    }

    fn push(&mut self, worker: usize, delivery: Delivery) {
        let queue = &mut self.queues[worker];
        if queue.is_empty() {
            if queue.capacity() == 0 && self.spare.capacity() > 0 {
                *queue = std::mem::take(&mut self.spare);
            }
            self.active.mark(worker);
        }
        if delivery.qos > 0 || delivery.meta.has_completion() {
            self.required.mark(worker);
        }
        queue.push(delivery);
        // Keep headroom for the last publication's fanout. Never split a
        // publication or replay its already committed recipients.
        self.yield_after_frame |= queue.len() + self.extra[worker] >= MAX_BATCH_DELIVERIES / 2;
    }
}

#[expect(clippy::too_many_arguments, reason = "Keep borrowed wire fields and mutable delivery state separate")]
fn schedule_delivery(
    sub: &Subscription,
    topic: &Arc<str>,
    payload: &Payload,
    qos: u8,
    retain: bool,
    expiry: Option<u32>,
    props: Option<Arc<[u8]>>,
    batches: &mut Batches,
    shared: &Shared,
    completion: Option<&Arc<PublishCompletion>>,
) -> io::Result<()> {
    #[cfg(feature = "security-preparation")]
    if shared
        .auth
        .as_ref()
        .is_some_and(|auth| !auth.authorize_subscribe(sub.principal.as_deref(), topic))
    {
        return Ok(());
    }
    let effective_qos = qos.min(sub.qos);
    if batches.size(sub.client.worker) >= MAX_BATCH_DELIVERIES {
        if effective_qos == 0 {
            shared.metrics.batch_drops.fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }
        return Err(io::Error::new(
            io::ErrorKind::OutOfMemory,
            "delivery batch limit",
        ));
    }
    let completion = if effective_qos > 0 {
        completion.map(|c| batches.receipt(sub.client.worker, c))
    } else {
        None
    };
    batches.push(
        sub.client.worker,
        Delivery {
            ack_index: 0,
            token: sub.client.token,
            topic: topic.into(),
            payload: payload.clone(),
            qos: effective_qos,
            retain,
            meta: DeliveryMeta::new(expiry, sub.sub_id, props, completion),
        },
    );
    Ok(())
}

#[expect(clippy::too_many_arguments, reason = "Keep borrowed wire fields and mutable delivery state separate")]
fn route_to_subscriber(
    router: &mut RouterState,
    sub: &Subscription,
    source: ClientId,
    topic: &Arc<str>,
    payload: &Payload,
    qos: u8,
    retain: bool,
    expires_at: Option<Instant>,
    props: Option<Arc<[u8]>>,
    batches: &mut Batches,
    shared: &Shared,
    completion: Option<&Arc<PublishCompletion>>,
    wake_workers: &mut masks::Workers,
) -> io::Result<()> {
    #[cfg(feature = "security-preparation")]
    if shared
        .auth
        .as_ref()
        .is_some_and(|auth| !auth.authorize_subscribe(sub.principal.as_deref(), topic))
    {
        return Ok(());
    }
    if let Some(session_id) = &sub.persistent_id {
        if qos.min(sub.qos) >= 1 {
            let session = router
                .sessions
                .get_mut(session_id.as_ref())
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::NotFound, "persistent session missing")
                })?;
            session.enqueue(StoredMessage {
                sub_id: sub.sub_id,
                qos: qos.min(sub.qos),
                topic: Arc::clone(topic),
                payload: payload.clone(),
                retain,
                expires_at,
                props,
            })?;

            if let Some(active) = router.connections.get(session_id.as_ref()) {
                if *active != source {
                    wake_workers.mark(active.worker);
                }
            }
            return Ok(());
        }
        if router.connections.get(session_id.as_ref()) != Some(&sub.client) {
            return Ok(());
        }
    }
    let expiry = expires_at.map(remaining_expiry);
    schedule_delivery(
        sub, topic, payload, qos, retain, expiry, props, batches, shared, completion,
    )
}

fn register_qos2(
    incoming: &mut qos2::Incoming<Qos2Target>,
    packet_id: u16,
    dup: bool,
    message: qos2::Message,
    targets: HashSet<Qos2Target>,
) -> io::Result<bool> {
    let state = incoming.publish(packet_id, dup, message)?;
    if let Err(error) = incoming.release(packet_id, targets) {
        if state == qos2::PublishResult::New {
            incoming.discard_unreleased(packet_id)?;
        }
        return Err(error);
    }
    Ok(state == qos2::PublishResult::New)
}

/// Route opt-in `QoS` 2 deliveries. Transient recipients report completion from
/// their worker; persistent session queues are updated while holding router.
fn remaining_expiry(deadline: Instant) -> u32 {
    let left = deadline.saturating_duration_since(Instant::now());
    // A fresh one-second lifetime must not immediately become zero.
    u32::try_from(left.as_secs().saturating_add(u64::from(left.subsec_nanos() != 0))).unwrap_or(u32::MAX)
}

fn route_qos2_release(
    incoming: &mut qos2::Incoming<Qos2Target>,
    router: &mut RouterState,
    packet_id: u16,
    source: ClientId,
    shared: &Shared,
    finish: bool,
) -> io::Result<bool> {
    if !incoming.contains(packet_id) {
        return Ok(true);
    }
    for (target, accepted) in incoming.completed_receipts(packet_id) {
        // A failed transient delivery closes or has already lost that session.
        incoming.resolve(packet_id, &target, accepted || target.transient.is_some())?;
    }
    let message = incoming
        .message(packet_id)
        .ok_or(io::ErrorKind::NotFound)?
        .clone();
    let topic = message.topic;
    let payload = message.payload;
    for target in incoming.pending_targets(packet_id) {
        if !incoming.claim(packet_id, &target) {
            continue;
        }
        if let Some(session_id) = &target.session_id {
            let result = match router.sessions.get_mut(session_id.as_ref()) {
                Some(session) if session.generation == target.session_generation => session
                    .enqueue(StoredMessage {
                        sub_id: target.sub_id,
                        qos: target.qos,
                        topic: topic.clone(),
                        payload: payload.clone(),
                        retain: message.retain && target.retain_as_published,
                        expires_at: message.expires_at,
                        props: message.props.clone(),
                    }),
                _ => Ok(()),
            };
            incoming.resolve(packet_id, &target, result.is_ok())?;
            result?;
            if let Some(active) = router.connections.get(session_id.as_ref()) {
                if *active != source {
                    shared.workers[active.worker].wake.wake()?;
                }
            }
        } else if let Some(client) = target.transient {
            let completion = Arc::new(PublishCompletion::new(source.worker));
            let delivery = Delivery {
                ack_index: 0,
                token: client.token,
                topic: (&topic).into(),
                payload: payload.clone(),
                qos: target.qos,
                retain: message.retain && target.retain_as_published,
                meta: DeliveryMeta::new(
                    message.expires_at.map(remaining_expiry),
                    target.sub_id,
                    message.props.clone(),
                    Some(completion.clone()),
                ),
            };
            match shared.workers[client.worker].enqueue(vec![delivery], &shared.metrics) {
                Ok(()) => {
                    incoming.register_receipt(packet_id, target, completion)?;
                }
                Err(mpsc::TrySendError::Full(_)) => {
                    // Only this unsubmitted target returns to Pending. Keep
                    // processing incoming ACKs on the same connection.
                    incoming.resolve(packet_id, &target, false)?;
                    shared.metrics.required_retries.fetch_add(1, Ordering::Relaxed);
                    shared.workers[source.worker].retry_qos2.store(true, Ordering::Relaxed);
                    return Ok(false);
                }
                Err(mpsc::TrySendError::Disconnected(_)) => {
                    incoming.resolve(packet_id, &target, false)?;
                    return Err(io::ErrorKind::BrokenPipe.into());
                }
            }
        } else {
            return Err(io::ErrorKind::InvalidData.into());
        }
    }
    if incoming.can_complete(packet_id) {
        if finish {
            incoming.finish(packet_id)?;
        }
        Ok(true)
    } else {
        if incoming.retarget_receipts(packet_id, source.worker) {
            shared.workers[source.worker].wake.wake()?;
        }
        Ok(false)
    }
}

fn poll_qos2(
    client: &mut Client,
    id: ClientId,
    shared: &Shared,
    packet_id: u16,
    finish: bool,
) -> io::Result<bool> {
    if client.persistent_id.is_none() {
        if finish {
            if let Some(done) = client.incoming_qos2.finish_batch(packet_id)? {
                return Ok(done);
            }
        } else if let Some(ready) = client.incoming_qos2.batch_ready(packet_id) {
            return ready;
        }
    }
    let mut router = shared.router.lock().unwrap();
    if let Some(session_id) = &client.persistent_id {
        if router.connections.get(session_id.as_ref()) != Some(&id) {
            return Err(io::ErrorKind::ConnectionAborted.into());
        }
        let session = router
            .sessions
            .get_mut(session_id.as_ref())
            .ok_or(io::ErrorKind::NotFound)?;
        let mut incoming = std::mem::replace(
            &mut session.incoming_qos2,
            qos2::Incoming::new(MAX_SESSION_BYTES, MAX_PENDING_DELIVERIES),
        );
        let result = route_qos2_release(&mut incoming, &mut router, packet_id, id, shared, finish);
        router
            .sessions
            .get_mut(session_id.as_ref())
            .ok_or(io::ErrorKind::NotFound)?
            .incoming_qos2 = incoming;
        result
    } else {
        route_qos2_release(
            &mut client.incoming_qos2,
            &mut router,
            packet_id,
            id,
            shared,
            finish,
        )
    }
}

fn drive_pending_qos2(client: &mut Client, id: ClientId, shared: &Shared) -> io::Result<()> {
    while let Some(&packet_id) = client.pending_pubrec.front() {
        if !poll_qos2(client, id, shared, packet_id, false)? {
            return Ok(());
        }
        client.queue(&[0x50, 2, packet_id.to_be_bytes()[0], packet_id.to_be_bytes()[1]])?;
        client.pending_pubrec.pop_front();
    }
    client.serial_pubrec = false;
    while let Some(&packet_id) = client.pending_qos2.front() {
        if !poll_qos2(client, id, shared, packet_id, true)? {
            break;
        }
        client.queue(&[0x70, 2, packet_id.to_be_bytes()[0], packet_id.to_be_bytes()[1]])?;
        client.pending_qos2.pop_front();
        client.pending_rel_ids.remove(packet_id);
    }
    Ok(())
}

fn discard_session(router: &mut RouterState, session_id: &str, shared: &Shared) {
    let Some(session) = router.sessions.remove(session_id) else {
        return;
    };
    for filter in session.subscriptions.keys() {
        if let Some(subs) = router.subscriptions.get_mut(filter.as_ref()) {
            subs.retain(|sub| sub.persistent_id.as_deref() != Some(session_id));
            if subs.is_empty() {
                router.subscriptions.remove(filter.as_ref());
                if filter.contains(['#', '+']) {
                    router.wildcard_filters -= 1;
                }
            }
        }
    }
    if let Some(routes) = &shared.routes {
        routes.update(router, session.subscriptions.keys().map(AsRef::as_ref));
    }
}

