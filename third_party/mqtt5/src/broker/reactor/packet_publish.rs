
#[inline]
#[expect(clippy::too_many_lines, reason = "Keep routing and acknowledgement order visible during hot path review")]
fn handle_publish(
    client: &mut Client,
    id: ClientId,
    header: u8,
    body: &[u8],
    shared: &Shared,
    batches: &mut Batches,
    wake_workers: &mut masks::Workers,
) -> io::Result<()> {
    // Fast paths validate the generation on lookup. Drop stale plans on a miss.
    if let (Some(cache), Some(routes)) = (&client.last_route, &shared.routes) {
        if cache.stale(routes) { client.last_route = None; }
    }
    let v5 = client.protocol == Protocol::V5;
            let qos = (header >> 1) & 3;
            if v5 && qos == 2 && !shared.experimental_qos2 {
                return reject_v5(client, 0x9b, false);
            }
            if client.protocol == Protocol::V5 && qos == 0 && header & 8 != 0 {
                return reject_v5(client, 0x81, false);
            }
            if qos > 2 || (qos == 2 && !shared.experimental_qos2) {
                return Err(io::ErrorKind::InvalidData.into());
            }
            let mut pos = 0;
            let topic = str_at(body, &mut pos)?;
            let mut after_properties = pos;
            let (resolved, expiry, props) = if client.protocol == Protocol::V5 {
                if has_forbidden_topic_byte(topic) {
                    return reject_v5(client, 0x90, false);
                }
                if qos != 0 {
                    if body.get(pos..pos + 2).is_none_or(|pid| pid == [0, 0]) {
                        return reject_v5(client, 0x81, false);
                    }
                    after_properties += 2;
                }
                // A zero Property Length cannot define or reference a Topic Alias.
                if !topic.is_empty() && body.get(after_properties) == Some(&0) {
                    after_properties += 1;
                    (None, None, None)
                } else {
                    let aliases = client.aliases.as_mut().ok_or(io::ErrorKind::InvalidData)?;
                    match aliases.resolve(topic, body, &mut after_properties) {
                        Ok(res) => res,
                        Err(reason) => return reject_v5(client, reason, false),
                    }
                }
            } else {
                if topic.is_empty() || has_forbidden_topic_byte(topic) {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                (None, None, None)
            };
            let expires_at = expiry.map(|secs| Instant::now() + Duration::from_secs(u64::from(secs)));
            let topic = resolved.as_deref().unwrap_or(topic);
            #[cfg(feature = "security-preparation")]
            if let Some(auth) = &shared.auth {
                if !auth.authorize_publish(client.principal.as_deref(), topic) {
                    return Err(io::ErrorKind::PermissionDenied.into());
                }
            }
            if qos == 2 {
                let pair = body.get(pos..pos + 2).ok_or(io::ErrorKind::InvalidData)?;
                pos += 2;
                let packet_id = u16::from_be_bytes([pair[0], pair[1]]);
                if v5 {
                    pos = after_properties;
                    if client.incoming_ids.contains(packet_id) {
                        return client.queue(&[0x50, 3, pair[0], pair[1], 0x91]);
                    }
                }
                if packet_id == 0 || client.incoming_ids.contains(packet_id) {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                let message = qos2::Message {
                    topic: Arc::from(topic),
                    payload: Payload::from(&body[pos..]),
                    retain: header & 1 != 0,
                    props: props.clone(),
                    expires_at,
                };
                if client.pending_pubrec.len() >= MAX_PENDING_DELIVERIES {
                    return Err(io::Error::new(
                        io::ErrorKind::OutOfMemory,
                        "QoS 2 response queue limit",
                    ));
                }
                // Never submit a later batch ahead of an earlier serial delivery.
                if client.persistent_id.is_none() && !message.retain && !client.serial_pubrec {
                    let active = client.incoming_qos2.contains(packet_id);
                    if v5 && active && header & 8 == 0 {
                        return client.queue(&[0x50, 3, pair[0], pair[1], 0x91]);
                    }
                    if active && client.incoming_qos2.batch_ready(packet_id).is_some() {
                        client
                            .incoming_qos2
                            .publish(packet_id, header & 8 != 0, message)?;
                        client.pending_pubrec.push_back(packet_id);
                        return Ok(());
                    }
                    if let Some(routes) = shared
                        .routes
                        .as_ref()
                        .filter(|_| !active && !shared.has_shared_subs.load(Ordering::Acquire))
                    {
                        let mut recipients = std::mem::take(&mut batches.qos2_targets);
                        let clean = routes.visit_inner(topic, false, Some(&mut client.last_route), |name, sub, _| {
                            if sub.no_local && sub.client == id { return Ok(()); }
                            #[cfg(feature = "security-preparation")]
                            if shared.auth.as_ref().is_some_and(|auth| {
                                !auth.authorize_subscribe(sub.principal.as_deref(), topic)
                            }) {
                                return Ok(());
                            }
                            if recipients.len() >= MAX_PENDING_DELIVERIES {
                                return Err(io::ErrorKind::OutOfMemory.into());
                            }
                            recipients.push((name.into(), sub.client, sub.qos, sub.sub_id));
                            Ok(())
                        })?;
                        // Conservative upper bound, before committing any recipient.
                        if clean
                            && recipients.iter().all(|(_, target, _, _)| {
                                batches.size(target.worker) + recipients.len()
                                    <= MAX_BATCH_DELIVERIES
                            })
                        {
                            submit_qos2_batch(
                                client, id.worker, packet_id, message, recipients.drain(..), batches,
                            )?;
                            batches.qos2_targets = recipients;
                            return Ok(());
                        }
                    }
                }
                client.serial_pubrec = true;
                let mut router = shared.router.lock().unwrap();
                let exists = if let Some(session_id) = &client.persistent_id {
                    if router.connections.get(session_id.as_ref()) != Some(&id) {
                        return Err(io::ErrorKind::ConnectionAborted.into());
                    }
                    router
                        .sessions
                        .get(session_id.as_ref())
                        .ok_or(io::ErrorKind::NotFound)?
                        .incoming_qos2
                        .contains(packet_id)
                } else {
                    client.incoming_qos2.contains(packet_id)
                };
                if v5 && exists && header & 8 == 0 {
                    return client.queue(&[0x50, 3, pair[0], pair[1], 0x91]);
                }
                let mut matching = Vec::new();
                if !exists {
                    routes::visit_locked(
                        shared.routes.as_ref(),
                        &mut router,
                        topic,
                        |_, _, sub| {
                            if sub.no_local && sub.client == id { return Ok(()); }
                            #[cfg(feature = "security-preparation")]
                            if shared.auth.as_ref().is_some_and(|auth| {
                                !auth.authorize_subscribe(sub.principal.as_deref(), topic)
                            }) {
                                return Ok(());
                            }
                            if matching.len() >= MAX_PENDING_DELIVERIES {
                                return Err(io::Error::new(
                                    io::ErrorKind::OutOfMemory,
                                    "QoS 2 recipient limit",
                                ));
                            }
                            matching.push(sub.clone());
                            Ok(())
                        },
                    )?;
                    if !router.shared_subs.is_empty() {
                        for ((_, filter), group) in &mut router.shared_subs {
                            if !group.subs.is_empty() && matches_filter(filter, topic) {
                                let idx = group.next % group.subs.len();
                                group.next = group.next.wrapping_add(1);
                                let sub = &group.subs[idx];
                                if sub.no_local && sub.client == id {
                                    continue;
                                }
                                #[cfg(feature = "security-preparation")]
                                if shared.auth.as_ref().is_some_and(|auth| {
                                    !auth.authorize_subscribe(sub.principal.as_deref(), topic)
                                }) {
                                    continue;
                                }
                                if matching.len() >= MAX_PENDING_DELIVERIES {
                                    return Err(io::Error::new(
                                        io::ErrorKind::OutOfMemory,
                                        "QoS 2 recipient limit",
                                    ));
                                }
                                matching.push(sub.clone());
                            }
                        }
                    }
                }
                let targets: HashSet<_> = matching
                    .into_iter()
                    .map(|sub| {
                        if let Some(session_id) = sub.persistent_id.filter(|_| sub.qos > 0) {
                            let session_generation = router
                                .sessions
                                .get(session_id.as_ref())
                                .ok_or(io::ErrorKind::NotFound)?
                                .generation;
                            Ok(Qos2Target {
                                session_id: Some(session_id),
                                session_generation,
                                transient: None,
                                qos: sub.qos,
                                retain_as_published: sub.retain_as_published,
                                sub_id: sub.sub_id,
                            })
                        } else {
                            Ok(Qos2Target {
                                session_id: None,
                                session_generation: 0,
                                transient: Some(sub.client),
                                qos: sub.qos,
                                retain_as_published: sub.retain_as_published,
                                sub_id: sub.sub_id,
                            })
                        }
                    })
                    .collect::<io::Result<_>>()?;
                let retained_payload = (message.retain && !message.payload.is_empty())
                    .then(|| message.payload.retained());
                let first = if let Some(session_id) = &client.persistent_id {
                    let incoming = &mut router
                        .sessions
                        .get_mut(session_id.as_ref())
                        .ok_or(io::ErrorKind::NotFound)?
                        .incoming_qos2;
                    register_qos2(incoming, packet_id, header & 8 != 0, message, targets)?
                } else {
                    register_qos2(
                        &mut client.incoming_qos2,
                        packet_id,
                        header & 8 != 0,
                        message,
                        targets,
                    )?
                };
                if first && header & 1 != 0 {
                    router.retained_generation = router.retained_generation.wrapping_add(1);
                    if pos == body.len() {
                        router.retained.remove(topic);
                    } else {
                        shared.settings.check_retained(&router,topic,body.len()-pos)?;
                        router.retained.insert(
                            topic.to_owned(),
                            RetainedMessage {
                                payload: retained_payload.expect("nonempty retained publish"),
                                qos: 2,
                                expires_at,
                                props: props.clone(),
                            },
                        );
                    }
                }
                drop(router);
                client.pending_pubrec.push_back(packet_id);
                return Ok(());
            }
            let packet_id = if qos == 1 {
                let pair = body.get(pos..pos + 2).ok_or(io::ErrorKind::InvalidData)?;
                pos += 2;
                let packet_id = u16::from_be_bytes([pair[0], pair[1]]);
                if packet_id == 0 {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                if shared.experimental_qos2 {
                    let occupied = if let Some(session_id) = &client.persistent_id {
                        let router = shared.router.lock().unwrap();
                        if router.connections.get(session_id.as_ref()) != Some(&id) {
                            return Err(io::ErrorKind::ConnectionAborted.into());
                        }
                        router
                            .sessions
                            .get(session_id.as_ref())
                            .ok_or(io::ErrorKind::NotFound)?
                            .incoming_qos2
                            .contains(packet_id)
                    } else {
                        client.incoming_qos2.contains(packet_id)
                    };
                    if occupied && v5 {
                        return client.queue(&[0x40, 3, pair[0], pair[1], 0x91]);
                    }
                    if occupied {
                        return Err(io::ErrorKind::InvalidData.into());
                    }
                }
                if !client.incoming_ids.insert(packet_id) {
                    if header & 0x08 != 0 {
                        return Ok(());
                    }
                    return Err(io::ErrorKind::InvalidData.into());
                }
                Some(packet_id)
            } else {
                None
            };
            if client.protocol == Protocol::V5 {
                pos = after_properties;
            }
            let mut completion = None;
            let mut grouped = false;
            #[cfg(feature = "security-preparation")]
            let unrestricted = shared.auth.is_none();
            #[cfg(not(feature = "security-preparation"))]
            let unrestricted = true;
            let payload = Payload::from(&body[pos..]);
            let retain = (header & 1) != 0;
            let fast = if props.is_none() && expiry.is_none() && !shared.has_shared_subs.load(Ordering::Relaxed)
                && matches!((header & 1, &shared.routes), (0, Some(_)))
            {
                let routes = shared.routes.as_ref().unwrap();
                let mut last = client.last_route.take();
                let mut skipped_local = 0usize;
                let result = routes.visit_inner(topic, false, Some(&mut last), |name, sub, count| {
                    if sub.no_local && sub.client == id {
                        skipped_local += 1;
                        // Only scheduled deliveries acquire a completion share.
                        return Ok(());
                    }
                    if let Some(packet_id) = packet_id {
                        if count == 1 && sub.qos > 0 && unrestricted {
                            grouped = true;
                            return batches.push_single_qos1(
                                &mut client.pending_acks, id.worker, packet_id, sub, name, &payload,
                            );
                        }
                        completion.get_or_insert_with(|| {
                            Arc::new(PublishCompletion::transient(
                                id.worker,
                                count - skipped_local,
                            ))
                        });
                    }
                    schedule_delivery(
                        sub,
                        name,
                        &payload,
                        qos,
                        false,
                        None,
                        None,
                        batches,
                        shared,
                        completion.as_ref(),
                    )
                });
                client.last_route = last;
                result?
            } else {
                false
            };
            if fast {
                client.timing.fast += 1;
                if grouped {
                    return Ok(());
                }
                if packet_id.is_some() && completion.is_none() {
                    completion = Some(Arc::new(PublishCompletion::new(id.worker)));
                }
            } else {
                completion = packet_id.map(|_| Arc::new(PublishCompletion::new(id.worker)));
                let mut router = client.timing.acquire(&shared.router);
                if header & 1 != 0 {
                    router.retained_generation = router.retained_generation.wrapping_add(1);
                    if payload.is_empty() {
                        router.retained.remove(topic);
                    } else {
                        shared.settings.check_retained(&router,topic,body.len()-pos)?;
                        router.retained.insert(
                            topic.to_string(),
                            RetainedMessage {
                                payload: payload.retained(),
                                qos,
                                expires_at,
                                props: props.clone(),
                            },
                        );
                    }
                }
                if router.wildcard_filters == 0 {
                    if let Some((shared_topic, subs)) = router.subscriptions.get_key_value(topic) {
                        if subs.iter().any(|sub| sub.persistent_id.is_some()) {
                            let shared_topic = Arc::clone(shared_topic);
                            let subs = subs.clone();
                            for sub in &subs {
                                if sub.no_local && sub.client == id {
                                    continue;
                                }
                                route_to_subscriber(
                                    &mut router,
                                    sub,
                                    id,
                                    &shared_topic,
                                    &payload,
                                    qos,
                                    retain && sub.retain_as_published,
                                    expires_at,
                                    props.clone(),
                                    batches,
                                    shared,
                                    completion.as_ref(),
                                    wake_workers,
                                )?;
                            }
                        } else {
                            for sub in subs {
                                if sub.no_local && sub.client == id {
                                    continue;
                                }
                                schedule_delivery(
                                    sub,
                                    shared_topic,
                                    &payload,
                                    qos,
                                    retain && sub.retain_as_published,
                                    expires_at.map(|exp| {
                                        u32::try_from(exp.saturating_duration_since(Instant::now()).as_secs()).unwrap_or(u32::MAX)
                                    }),
                                    props.clone(),
                                    batches,
                                    shared,
                                    completion.as_ref(),
                                )?;
                            }
                        }
                    }
                } else {
                    routes::visit_locked(
                        shared.routes.as_ref(),
                        &mut router,
                        topic,
                        |router, name, sub| {
                            if sub.no_local && sub.client == id {
                                return Ok(());
                            }
                            route_to_subscriber(
                                router,
                                sub,
                                id,
                                name,
                                &payload,
                                qos,
                                retain && sub.retain_as_published,
                                expires_at,
                                props.clone(),
                                batches,
                                shared,
                                completion.as_ref(),
                                wake_workers,
                            )
                        },
                    )?;
                }
                if !router.shared_subs.is_empty() {
                    let mut picked = Vec::new();
                    for ((_, filter), group) in &mut router.shared_subs {
                        if !group.subs.is_empty() && matches_filter(filter, topic) {
                            let idx = group.next % group.subs.len();
                            group.next = group.next.wrapping_add(1);
                            picked.push(group.subs[idx].clone());
                        }
                    }
                    let shared_topic: Arc<str> = Arc::from(topic);
                    for sub in &picked {
                        route_to_subscriber(
                            &mut router,
                            sub,
                            id,
                            &shared_topic,
                            &payload,
                            qos,
                            retain && sub.retain_as_published,
                            expires_at,
                            props.clone(),
                            batches,
                            shared,
                            completion.as_ref(),
                            wake_workers,
                        )?;
                    }
                }
            }
            if let (Some(packet_id), Some(completion)) = (packet_id, completion) {
                completion.complete(true);
                client.pending_acks.push_back(PendingAck {
                    group: Vec::new(),
                    packet_id,
                    completion,
                });
            }

    Ok(())
}
