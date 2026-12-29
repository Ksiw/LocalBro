fn close_client(id: ClientId, client: &mut Client, poll: &Poll, shared: &Shared) {
    shared.settings.sockets.fetch_sub(1,Ordering::Relaxed);
    if client.connected {if let Some(stats)=&shared.settings.stats {stats.client_disconnected();}}
    shared.metrics.account(client);
    if client.slow {
        shared.metrics.clear(id);
    }
    for pause in client.pauses.drain(..) {
        shared
            .metrics
            .channel_drops
            .fetch_add(pause.retry.len() as u64, Ordering::Relaxed);
    }
    let _ = poll.registry().deregister(&mut client.stream.socket);
    let mut router = shared.router.lock().unwrap();
    if let Some(client_id) = &client.mqtt_id {
        if router.connections.get(client_id) == Some(&id) {
            router.connections.remove(client_id);
            router.disconnect_will(client_id, client.session_expiry, shared);
            if let Some(session_id) = &client.persistent_id {
                router.end_session(session_id, client.session_expiry, shared);
            }
            #[cfg(feature = "security-preparation")]
            router.principals.remove(client_id);
        }
    }
    if client.persistent_id.is_some() {
        return;
    }
    for topic in &client.subscriptions {
        if let Some((group, filter)) = parse_shared_filter(topic) {
            let key = (Arc::from(group), Arc::from(filter));
            if let Some(entry) = router.shared_subs.get_mut(&key) {
                entry.subs.retain(|sub| sub.client != id);
                if entry.subs.is_empty() {
                    router.shared_subs.remove(&key);
                }
            }
            shared
                .has_shared_subs
                .store(!router.shared_subs.is_empty(), Ordering::Relaxed);
        } else if let Some(list) = router.subscriptions.get_mut(topic.as_str()) {
            list.retain(|sub| sub.client != id);
            if list.is_empty() {
                router.subscriptions.remove(topic.as_str());
                if topic.contains(['#', '+']) {
                    router.wildcard_filters -= 1;
                }
            }
        }
    }
    if let Some(routes) = &shared.routes {
        routes.update(&router, client.subscriptions.iter().map(String::as_str));
    }
}

#[cold]
#[inline(never)]
fn ws_process_input(client: &mut Client) -> io::Result<bool> {
    let Some(ws_state) = client.ws.as_mut() else { return Ok(false); };
    if !ws_state.handshake_done {
        if let Some(resp) = ws::try_handshake(&mut ws_state.raw_in)? {
            client.output.extend_from_slice(&resp);
            ws_state.handshake_done = true;
            ws_state.framed_end = client.output.len();
        } else {
            return Ok(true);
        }
    }
    let mut pong = Vec::new();
    let closed = ws_state.decode_frames(&mut client.input, &mut pong)?;
    if !pong.is_empty() {
        // PONG is already a WS frame. Seal earlier MQTT output first.
        client.ws_frame_output();
        client.queue(&pong)?;
        if let Some(ws) = &mut client.ws { ws.framed_end = client.output.len(); }
    }
    if closed {
        return Err(io::ErrorKind::ConnectionAborted.into());
    }
    Ok(false)
}

#[expect(clippy::too_many_lines, reason = "Partial frame and backpressure exits share a single buffer commit")]
fn process_buffered_input(
    client: &mut Client,
    id: ClientId,
    shared: &Shared,
    batches: &mut Batches,
) -> io::Result<()> {
    batches.yield_after_frame = false;
    client.buffered_work = false;
    batches.active = masks::Workers::default();
    batches.required = masks::Workers::default();
    let mut wake_workers = masks::Workers::default();
    if client.ws.is_some() && ws_process_input(client)? {
        return Ok(());
    }
    // Keep the backing storage alive while handle_packet mutates the client.
    let mut input = std::mem::take(&mut client.input);
    // Keep counters local until the read batch is complete. Workers share BrokerStats.
    let mut received = 0u64;
    let mut received_bytes = 0usize;
    let mut consumed = 0;
    let mut outcome = Ok(());
    loop {
        #[cfg(feature = "security-preparation")]
        if client.auth_pending.is_some() {
            break;
        }
        match frame(&input[consumed..]) {
            Ok(Some((start, end))) => {
                if shared.settings.max_packet!=0 && end>shared.settings.max_packet {
                    outcome=Err(io::ErrorKind::InvalidData.into());break;
                }
                let header = input[consumed];
                let body = &input[consumed + start..consumed + end];
                let result =
                    handle_packet(client, id, header, body, shared, batches, &mut wake_workers);
                if header == 0x10 {
                    #[cfg(feature = "security-preparation")]
                    {
                        use zeroize::Zeroize;
                        input[consumed..consumed + end].zeroize();
                    }
                    #[cfg(not(feature = "security-preparation"))]
                    {
                        input[consumed..consumed + end].fill(0);
                    }
                }
                if let Err(error) = result {
                    outcome = Err(error);
                    break;
                }
                if header >> 4 == 3 {
                    received += 1;
                    received_bytes += end;
                }
                client.received += u64::from(header & 0xf6 == 0x30);
                consumed += end;
                if client.close_when_flushed {
                    break;
                }
                if batches.yield_after_frame && consumed < input.len() {
                    client.buffered_work = true;
                    break;
                }
            }
            Ok(None) => break,
            Err(error) => {
                outcome = Err(error);
                break;
            }
        }
    }
    if received != 0 {
        if let Some(stats) = &shared.settings.stats {
            stats.publish_batch_received(received, received_bytes);
        }
    }
    client.big_input |= input.len() >= LARGE_BUFFER;
    if consumed > 0 {
        input.drain(..consumed);
        client.last_activity = Instant::now();
    }
    client.input = input;
    for target in batches.active.iter() {
        let batch = std::mem::take(&mut batches.queues[target]);
        let required = batches.required.contains(target);
        let count = (batch.len() + std::mem::take(&mut batches.extra[target])) as u64;
        // Never suspend subscribers that may need to read acknowledgements.
        let can_retry = !client.needs_subscriber_acks
            && client.persistent_id.is_none()
            && !client.close_when_flushed;
        // Required deliveries already have an acknowledgement window.
        // Only pause those publishers when the channel actually fills.
        let can_pause = can_retry && !required;
        let worker = &shared.workers[target];
        let slow_token = if can_pause {
            shared.metrics.blocked(target, &batch)
        } else {
            None
        };
        let mut pause = pressure::Pause {
            worker: target,
            slow_token,
            fanout: None,
            retry: Vec::new(),
        };
        if slow_token.is_some() {
            pause.retry = batch;
            client.pauses.push(pause);
            continue;
        }
        // Leave local work in the scratch buffer until the source borrow ends.
        // A queued retry or delivery must never be overtaken.
        if target == id.worker && worker.depth.load(Ordering::Acquire) == 0 {
            batches.queues[target] = batch;
            continue;
        }
        match worker.enqueue(batch, &shared.metrics) {
            Ok(()) => {
                if can_pause && worker.depth.load(Ordering::Acquire) >= WORK_QUEUE_CAPACITY / 2 {
                    client.pauses.push(pause);
                }
            }
            Err(mpsc::TrySendError::Full(Work::Deliver(batch))) if can_retry => {
                // Keep the original completion objects. Until this exact batch
                // reaches dispatch, neither PUBACK nor PUBREC can pass it.
                if required {
                    shared.metrics.required_retries.fetch_add(1, Ordering::Relaxed);
                }
                pause.retry = batch;
                client.pauses.push(pause);
            }
            Err(error) if required => {
                let work = match error {
                    mpsc::TrySendError::Full(work) | mpsc::TrySendError::Disconnected(work) => work,
                };
                if let Work::Deliver(batch) = work {
                    for mut delivery in batch {
                        if let Some(completion) = delivery.meta.take_completion() {
                            completion.complete(false);
                        } else if delivery.qos == 0 {
                            shared.metrics.channel_drops.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
                shared.metrics.required_full.fetch_add(1, Ordering::Relaxed);
                outcome = Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "recipient worker queue full",
                ));
            }
            Err(_) => {
                shared
                    .metrics
                    .channel_drops
                    .fetch_add(count, Ordering::Relaxed);
            }
        }
    }
    if !client.pauses.is_empty() {
        shared.metrics.pauses.fetch_add(1, Ordering::Relaxed);
    }
    for target in wake_workers.iter() {
        let _ = shared.workers[target].wake.wake();
    }
    outcome
}

#[expect(clippy::too_many_lines, reason = "One batch owns its completion mask until the final flush")]
fn dispatch(
    defer_flush: Option<usize>,
    deliveries: &mut Vec<Delivery>,
    touched: &mut Vec<usize>,
    index: usize,
    clients: &mut Clients,
    poll: &Poll,
    shared: &Shared,
) {
    shared.metrics.observe_batch(deliveries.iter().map(Delivery::weight).sum());
    let mut ready_workers = masks::Workers::default();
    let mut accepted_mask = 0u64;
    let mut outcome = fanout::Outcome::default();
    // Reuse the lookup for each contiguous run. No sorting: wire order and
    // completion masks must follow the original batch, even across failures.
    let mut sent = 0u64;
    let mut sent_bytes = 0usize;
    let mut frames = fanout::Frames::default();
    let mut batch = deliveries.drain(..);
    while let Some(first) = batch.as_slice().first() {
        if matches!(first.topic, DeliveryTopic::Group(_)) {
            frames.dispatch(
                batch.next().unwrap(),
                clients,
                touched,
                poll,
                shared,
                &mut ready_workers,
            );
            continue;
        }
        let token = first.token;
        let mut recipient = clients.entries.get_mut(token);
        if let Some(client) = recipient.as_deref_mut() {
            if !client.needs_flush {
                client.needs_flush = true;
                touched.push(token);
            }
        }
        let failed = loop {
            let mut delivery = batch.next().unwrap();
            let ack_index = delivery.ack_index;
            let completion = delivery.meta.take_completion();
            let result = if let Some(client) = recipient.as_deref_mut() {
                let bytes = delivery.payload.len();
                let result = client.deliver(delivery, &shared.metrics);
                if result.is_ok() {
                    sent += 1;
                    sent_bytes += bytes;
                }
                Some(result)
            } else {
                if delivery.qos == 0 {
                    shared.metrics.missing_recipient.fetch_add(1, Ordering::Relaxed);
                }
                None
            };
            let accepted = matches!(result, Some(Ok(())));
            if ack_index == FANOUT_MORE || (ack_index == 0 && completion.is_some()) {
                outcome.record(result.as_ref());
            } else if ack_index != 0 && accepted {
                accepted_mask |= 1u64 << (ack_index - 1);
            }
            if let Some(completion) = completion {
                if ack_index != 0 {
                    completion.accepted.store(accepted_mask, Ordering::Relaxed);
                    accepted_mask = 0;
                }
                if completion.complete_worker(&std::mem::take(&mut outcome)) {
                    ready_workers.mark(completion.source_worker.load(Ordering::Acquire));
                }
            }
            if !accepted && recipient.is_some() {
                break true;
            }
            if batch.as_slice().first().is_none_or(|d| d.token != token) {
                break false;
            }
        };
        if failed {
            shared.metrics.recipient_errors.fetch_add(1, Ordering::Relaxed);
            if let Some(mut client) = clients.remove(token) {
                close_client(
                    ClientId {
                        worker: index,
                        token,
                    },
                    &mut client,
                    poll,
                    shared,
                );
            }
        }
    }
    if sent != 0 {
        if let Some(stats) = &shared.settings.stats {
            stats.publish_batch_sent(sent, sent_bytes);
        }
    }
    for source in ready_workers.iter() {
        if source != index {
            shared.workers[source].notify();
        }
    }

    for token in touched.drain(..) {
        let Some(client) = clients.entries.get_mut(token) else {
            continue;
        };
        client.needs_flush = false;
        let id = ClientId {
            worker: index,
            token,
        };
        shared.metrics.observe(id, client);
        // The event owner runs drive_client immediately after dispatch.
        // Send its local PUBLISH and PUBREC together in one socket write.
        if defer_flush == Some(token) {
            continue;
        }
        let failed = client
            .flush_ready_acks()
            .and_then(|()| client.flush())
            .is_err();
        client.track_buffers(token, &mut clients.large);
        if client.slow {
            shared.metrics.observe(id, client);
        }
        if failed {
            if let Some(mut client) = clients.remove(token) {
                close_client(id, &mut client, poll, shared);
            }
        }
    }
}

