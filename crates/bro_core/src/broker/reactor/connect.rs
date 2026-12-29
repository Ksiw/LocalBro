#[expect(clippy::too_many_lines, reason = "Session takeover and replay share one router transaction")]
fn finish_connect(
    client: &mut Client,
    id: ClientId,
    shared: &Shared,
    client_id: String,
    clean: bool,
    keepalive: Duration,
    #[allow(unused_mut)] mut will: Option<will::Will>,
) -> io::Result<()> {
    #[cfg(feature = "security-preparation")]
    if will.as_mut().is_some_and(|w| !w.authorize(client, shared)) {
        return reject_connect(client, 5, 0x87);
    }
    let mut router = shared.router.lock().unwrap();
    #[cfg(feature = "security-preparation")]
    if shared.auth.is_some() {
        let active_mismatch =
            router
                .principals
                .get(&client_id)
                .is_some_and(|(owner, generation)| {
                    owner != &client.principal || *generation > client.auth_generation
                });
        let session_mismatch = router
            .sessions
            .get(client_id.as_str())
            .is_some_and(|session| {
                session.principal != client.principal
                    || session.auth_generation > client.auth_generation
            });
        if active_mismatch || session_mismatch {
            drop(router);
            return reject_connect(client, 5, 0x87);
        }
    }
    if let Some(previous) = router.connections.get(&client_id).copied() {
        let target = &shared.workers[previous.worker];
        let mut pending = target.takeovers.lock().unwrap();
        // Holding the queue lock until wake succeeds lets us roll back on error.
        // The worker releases this lock before taking the router lock.
        if pending.is_empty() {
            if let Err(error) = target.wake.wake() {
                shared.metrics.takeover_wake_errors.fetch_add(1, Ordering::Relaxed);
                return Err(error);
            }
        }
        pending.push(previous.token);
        shared.metrics.takeovers.fetch_add(1, Ordering::Relaxed);
        shared.metrics.takeover_peak.fetch_max(pending.len(), Ordering::Relaxed);
    }
    // Clean Start controls resumption, not the lifetime of the new session.
    router.expire_due(Instant::now(), shared);
    router.cancel_expiry(&client_id);
    if clean || router.sessions.get(client_id.as_str()).is_some_and(|s| s.discard_on_close) {
        discard_session(&mut router, &client_id, shared);
    }
    let session_present = router.sessions.contains_key(client_id.as_str());
    router.reconnect_will(&client_id, session_present, shared);
    if !clean || (client.protocol == Protocol::V5 && client.session_expiry != 0) {
        let session_id: Arc<str> = Arc::from(client_id.as_str());
        if !router.sessions.contains_key(session_id.as_ref()) {
            router.next_session_generation = router
                .next_session_generation
                .checked_add(1)
                .ok_or(io::ErrorKind::OutOfMemory)?;
            let session = Session {
                generation: router.next_session_generation,
                #[cfg(feature = "security-preparation")]
                principal: client.principal.clone(),
                #[cfg(feature = "security-preparation")]
                auth_generation: client.auth_generation,
                ..Session::default()
            };
            router.sessions.insert(session_id.clone(), session);
        }
        #[cfg(feature = "security-preparation")]
        if shared.auth.is_some() {
            router
                .sessions
                .get_mut(session_id.as_ref())
                .unwrap()
                .auth_generation = client.auth_generation;
        }
        let session = router.sessions.get_mut(session_id.as_ref()).unwrap();
        session.discard_on_close = client.session_expiry == 0;
        client.subscriptions.extend(session.subscriptions.keys().map(std::string::ToString::to_string));
        client.needs_subscriber_acks = session.subscriptions.values().any(|&opts| (opts & 3) != 0);
        // Reconstruct send order only on reconnect, including after packet ID rollover.
        let mut replay: Vec<_> = session
            .inflight
            .iter()
            .map(|(&id, (seq, _))| (*seq, id))
            .collect();
        replay.sort_unstable();
        client.replay = replay.into_iter().map(|(_, id)| id).collect();
        let filters: Vec<_> = session.subscriptions.keys().cloned().collect();
        for filter in &filters {
            if let Some((group, sub_filter)) = parse_shared_filter(filter) {
                let key = (Arc::from(group), Arc::from(sub_filter));
                if let Some(entry) = router.shared_subs.get_mut(&key) {
                    for sub in &mut entry.subs {
                        if sub.persistent_id.as_deref() == Some(client_id.as_str()) {
                            sub.client = id;
                        }
                    }
                }
            } else if let Some(subs) = router.subscriptions.get_mut(filter) {
                for sub in subs {
                    if sub.persistent_id.as_deref() == Some(client_id.as_str()) {
                        sub.client = id;
                    }
                }
            }
        }
        if let Some(routes) = &shared.routes {
            routes.update(&router, filters.iter().map(AsRef::as_ref));
        }

        client.persistent_id = Some(session_id);
    }
    if let Some(will) = will { router.wills.insert(&client_id, will); }
    router.connections.insert(client_id.clone(), id);
    #[cfg(feature = "security-preparation")]
    if shared.auth.is_some() {
        router.principals.insert(
            client_id.clone(),
            (client.principal.clone(), client.auth_generation),
        );
    }
    drop(router);
    client.mqtt_id = Some(client_id);
    client.connected = true;
    if let Some(stats)=&shared.settings.stats {stats.client_connected();}
    client.keepalive = keepalive;
    client.last_activity = Instant::now();
    if client.protocol == Protocol::V5 {
        // MQTT 5 signals QoS 2 support by omitting Maximum QoS.
        let present = u8::from(session_present);
        if shared.experimental_qos2 {
            client.queue(&[0x20, 6, present, 0, 3, 0x22, 0, aliases::MAX])?;
        } else {
            client.queue(&[0x20, 8, present, 0, 5, 0x24, 1, 0x22, 0, aliases::MAX])?;
        }
    } else {
        client.queue(&[0x20, 2, u8::from(session_present), 0])?;
    }
    Ok(())
}

fn reject_v5(client: &mut Client, reason: u8, connecting: bool) -> io::Result<()> {
    if connecting {
        client.queue(&[0x20, 3, 0, reason, 0])?;
    } else {
        client.queue(&[0xe0, 2, reason, 0])?;
    }
    client.close_when_flushed = true;
    Ok(())
}

#[cfg(feature = "security-preparation")]
fn reject_connect(client: &mut Client, v3_code: u8, v5_reason: u8) -> io::Result<()> {
    if client.protocol == Protocol::V5 {
        reject_v5(client, v5_reason, true)
    } else {
        client.queue(&[0x20, 2, 0, v3_code])?;
        client.close_when_flushed = true;
        Ok(())
    }
}

fn unknown_pubrec(client: &mut Client, packet_id: u16, reason: u8) -> io::Result<()> {
    if client.protocol != Protocol::V5 {
        return Err(io::ErrorKind::InvalidData.into());
    }
    if reason < 0x80 {
        let [hi, lo] = packet_id.to_be_bytes();
        client.queue(&[0x62, 3, hi, lo, 0x92])?;
    }
    Ok(())
}

// Only plain, non-retained QoS 0. Aliases, other properties and cache
// misses follow the normal parser. Never cache authorization decisions.
#[inline]
fn cached_qos0(
    client: &mut Client,
    id: ClientId,
    body: &[u8],
    shared: &Shared,
    batches: &mut Batches,
) -> io::Result<bool> {
    let (Some(last), Some(routes), [hi, lo, rest @ ..]) =
        (&client.last_route, &shared.routes, body)
    else {
        return Ok(false);
    };
    let len = usize::from(u16::from_be_bytes([*hi, *lo]));
    let Some((topic, tail)) = rest.split_at_checked(len) else {
        return Ok(false);
    };
    let payload = if client.protocol == Protocol::V5 {
        let Some(data) = tail.strip_prefix(&[0]) else {
            return Ok(false);
        };
        data
    } else {
        tail
    };
    let Some(last) = routes.cached_publish(last, topic) else {
        return Ok(false);
    };
    let (name, subs) = (&last.name, last.subs.as_ref());
    #[cfg(feature = "security-preparation")]
    if let Some(auth) = &shared.auth {
        if !auth.authorize_publish(client.principal.as_deref(), name) {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
    }
    let payload = Payload::from(payload);
    #[cfg(feature = "security-preparation")]
    let unrestricted = shared.auth.is_none();
    #[cfg(not(feature = "security-preparation"))]
    let unrestricted = true;
    let has_local_skip = subs.iter().any(|sub| sub.no_local && sub.client == id);
    if unrestricted && !has_local_skip && !last.groups.is_empty() && batches.fits(&last.groups) {
        fanout::enqueue(batches, &last.groups, &payload, 0, None);
        // The current publication has already been scheduled. Pace future reads
        // only for ordinary publishers, so subscriber acknowledgements can flow.
        if client.pauses.is_empty()
            && !client.needs_subscriber_acks
            && client.persistent_id.is_none()
            && !client.close_when_flushed
            && shared.metrics.fanout_overloaded(subs)
        {
            client.pauses.push(pressure::Pause {
                worker: id.worker,
                slow_token: None,
                fanout: Some((last.subs.clone(), Instant::now() + Duration::from_millis(20))),
                retry: Vec::new(),
            });
            shared.metrics.fanout_pauses.fetch_add(1, Ordering::Relaxed);
        }
    } else {
        for sub in subs {
            if sub.no_local && sub.client == id {
                continue;
            }
            schedule_delivery(sub, name, &payload, 0, false, None, None, batches, shared, None)?;
        }
    }
    client.timing.fast += 1;
    Ok(true)
}

fn submit_qos2_batch(
    client: &mut Client,
    source: usize,
    packet_id: u16,
    message: qos2::Message,
    recipients: impl ExactSizeIterator<Item = (DeliveryTopic, ClientId, u8, u32)>,
    batches: &mut Batches,
) -> io::Result<()> {
    let completion = Arc::new(PublishCompletion::transient(source, recipients.len()));
    let payload = message.payload.clone();
    let expiry = message.expires_at.map(remaining_expiry);
    let props = message.props.clone();
    client.incoming_qos2.batch(
        packet_id,
        message,
        recipients.len(),
        completion.clone(),
    )?;
    if recipients.len() == 1 {
        // The initial count is already one. Move that receipt to the only
        // recipient instead of incrementing it and releasing the sender's share.
        let (topic, target, qos, sub_id) = recipients.into_iter().next().unwrap();
        batches.push(
            target.worker,
            Delivery {
                ack_index: 0,
                token: target.token,
                topic,
                payload,
                qos,
                retain: false,
                meta: DeliveryMeta::new(expiry, sub_id, props, Some(completion)),
            },
        );
        client.pending_pubrec.push_back(packet_id);
        return Ok(());
    }
    for (topic, target, qos, sub_id) in recipients {
        let receipt = batches.receipt(target.worker, &completion);
        batches.push(
            target.worker,
            Delivery {
                ack_index: 0,
                token: target.token,
                topic,
                payload: payload.clone(),
                qos,
                retain: false,
                meta: DeliveryMeta::new(expiry, sub_id, props.clone(), Some(receipt)),
            },
        );
    }
    completion.complete(true);
    client.pending_pubrec.push_back(packet_id);
    Ok(())
}

// Only fresh non-retained packets on a clean session. A miss must leave
// the packet ID unclaimed so the normal path can handle conflicts and DUP.
#[inline]
#[expect(clippy::too_many_lines, reason = "Keep the admission checks and acknowledgement policy together")]
fn cached_ack_publish(
    client: &mut Client,
    id: ClientId,
    header: u8,
    body: &[u8],
    shared: &Shared,
    batches: &mut Batches,
) -> io::Result<bool> {
    let source = id.worker;
    #[cfg(feature = "security-preparation")]
    if shared.auth.is_some() {
        return Ok(false);
    }
    if client.persistent_id.is_some() || (header == 0x34 && !shared.experimental_qos2) {
        return Ok(false);
    }
    let (Some(last), Some(routes), [hi, lo, rest @ ..]) =
        (&client.last_route, &shared.routes, body)
    else {
        return Ok(false);
    };
    let Some((topic, [a, b, tail @ ..])) =
        rest.split_at_checked(usize::from(u16::from_be_bytes([*hi, *lo])))
    else {
        return Ok(false);
    };
    let payload = if client.protocol == Protocol::V5 {
        let Some(data) = tail.strip_prefix(&[0]) else {
            return Ok(false);
        };
        data
    } else {
        tail
    };
    let Some(last) = routes.cached_publish(last, topic) else {
        return Ok(false);
    };
    let (name, subs) = (&last.name, last.subs.as_ref());
    let pid = u16::from_be_bytes([*a, *b]);
    if pid == 0 || (shared.experimental_qos2 && client.incoming_qos2.contains(pid)) {
        return Ok(false);
    }
    if subs.iter().any(|sub| sub.no_local && sub.client == id) {
        return Ok(false);
    }
    let [sub] = subs else {
        // No partial submission: on a full worker queue retry via normal routing.
        if subs.is_empty()
            || (!last.groups.is_empty() && !batches.fits(&last.groups))
            || (last.groups.is_empty()
                && subs
                    .iter()
                    .any(|sub| batches.size(sub.client.worker) + subs.len() > MAX_BATCH_DELIVERIES))
        {
            return Ok(false);
        }
        let qos2 = header == 0x34;
        let ends = if qos2 { last.qos2_ends } else { last.qos1_ends };
        if qos2 {
            if client.serial_pubrec
                || client.incoming_ids.contains(pid)
                || client.pending_pubrec.len() >= MAX_PENDING_DELIVERIES
            {
                return Ok(false);
            }
        } else if !client.incoming_ids.insert(pid) {
            return Ok(false);
        }
        let payload = Payload::from(payload);
        let completion = Arc::new(PublishCompletion {
            // All destinations are known before any batch leaves this worker.
            // No sender share is needed, even for QoS 1 downgraded to QoS 0.
            outstanding: AtomicUsize::new(last.completions[usize::from(qos2)]),
            ..PublishCompletion::transient(source, subs.len())
        });
        if qos2 {
            let message = qos2::Message {
                topic: name.clone(),
                payload: payload.clone(),
                retain: false,
                props: None,
                expires_at: None,
            };
            client
                .incoming_qos2
                .batch(pid, message, subs.len(), completion.clone())?;
        }
        if last.groups.is_empty() {
            // Preserve recipient order. dispatch folds FANOUT_MORE into the
            // single completion at the last acknowledged delivery on each worker.
            for (i, sub) in subs.iter().enumerate() {
                let end = ends & (1u128 << i) != 0;
                let more = !end && (qos2 || sub.qos != 0);
                batches.push(
                    sub.client.worker,
                    Delivery {
                        ack_index: if more { FANOUT_MORE } else { 0 },
                        token: sub.client.token,
                        topic: name.into(),
                        payload: payload.clone(),
                        qos: if qos2 { sub.qos } else { sub.qos.min(1) },
                        retain: false,
                        meta: DeliveryMeta::new(None, sub.sub_id, None, end.then(|| completion.clone())),
                    },
                );
            }
        } else {
            fanout::enqueue(
                batches,
                &last.groups,
                &payload,
                if qos2 { 2 } else { 1 },
                Some(&completion),
            );
        }
        if qos2 {
            client.pending_pubrec.push_back(pid);
        } else {
            client.pending_acks.push_back(PendingAck {
                group: Vec::new(),
                packet_id: pid,
                completion,
            });
            client.timing.fast += 1;
        }
        return Ok(true);
    };
    if header == 0x32 {
        if sub.qos == 0 || !client.incoming_ids.insert(pid) {
            return Ok(false);
        }
        batches.push_single_qos1(
            &mut client.pending_acks, source, pid, sub, name, &Payload::from(payload),
        )?;
        client.timing.fast += 1;
    } else {
        if client.serial_pubrec
            || client.incoming_ids.contains(pid)
            || client.pending_pubrec.len() >= MAX_PENDING_DELIVERIES
            || batches.size(sub.client.worker) >= MAX_BATCH_DELIVERIES
        {
            return Ok(false);
        }
        let message = qos2::Message {
            topic: name.clone(),
            payload: Payload::from(payload),
            retain: false,
            props: None,
            expires_at: None,
        };
        let target = (DeliveryTopic::from(name), sub.client, sub.qos, sub.sub_id);
        submit_qos2_batch(client, source, pid, message, std::iter::once(target), batches)?;
    }
    Ok(true)
}

