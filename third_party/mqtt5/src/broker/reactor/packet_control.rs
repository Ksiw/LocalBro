
#[expect(clippy::too_many_lines, reason = "Packet arms follow MQTT control packet order")]
fn handle_control(
    client: &mut Client,
    id: ClientId,
    header: u8,
    body: &[u8],
    shared: &Shared,
    batches: &mut Batches,
    wake_workers: &mut masks::Workers,
) -> io::Result<()> {
    let v5 = client.protocol == Protocol::V5;
    let ack_reason = if v5 && body.len() >= 3 { body[2] } else { 0 };
    match header >> 4 {
        4 if header == 0x40 && (body.len() == 2 || v5) => {
            let packet_id = u16::from_be_bytes([body[0], body[1]]);
            if packet_id == 0 {
                return Err(io::ErrorKind::InvalidData.into());
            }
            if let Some(session_id) = &client.persistent_id {
                let mut router = shared.router.lock().unwrap();
                if router.connections.get(session_id.as_ref()) != Some(&id) {
                    return Err(io::ErrorKind::ConnectionAborted.into());
                }
                if let Some(session) = router.sessions.get_mut(session_id.as_ref()) {
                    if session.active_ids.contains(packet_id)
                        && !session.qos2_ids.contains(packet_id)
                    {
                        session.acknowledge(packet_id);
                    }
                }
            } else if client.inflight.acknowledge(packet_id, 4, false) {
                client.drain_pending()?;
            }
        }
        5 if header == 0x50 && (body.len() == 2 || v5) && shared.experimental_qos2 => {
            let packet_id = u16::from_be_bytes([body[0], body[1]]);
            if packet_id == 0 {
                return Err(io::ErrorKind::InvalidData.into());
            }
            if let Some(session_id) = &client.persistent_id {
                let mut router = shared.router.lock().unwrap();
                if router.connections.get(session_id.as_ref()) != Some(&id) {
                    return Err(io::ErrorKind::ConnectionAborted.into());
                }
                let session = router
                    .sessions
                    .get_mut(session_id.as_ref())
                    .ok_or(io::ErrorKind::NotFound)?;
                if !session.qos2_ids.contains(packet_id) {
                    return unknown_pubrec(client, packet_id, ack_reason);
                }
                if ack_reason >= 0x80 {
                    session.acknowledge(packet_id);
                    return Ok(());
                }
                session.await_pubcomp.insert(packet_id);
            } else {
                if !client.inflight.acknowledge(packet_id, 5, ack_reason >= 0x80) {
                    return unknown_pubrec(client, packet_id, ack_reason);
                }
                if ack_reason >= 0x80 {
                    return client.drain_pending();
                }
            }
            client.queue(&[0x62, 2, body[0], body[1]])?;
        }
        7 if header == 0x70 && (body.len() == 2 || v5) && shared.experimental_qos2 => {
            let packet_id = u16::from_be_bytes([body[0], body[1]]);
            if packet_id == 0 {
                return Err(io::ErrorKind::InvalidData.into());
            }
            if let Some(session_id) = &client.persistent_id {
                let mut router = shared.router.lock().unwrap();
                if router.connections.get(session_id.as_ref()) != Some(&id) {
                    return Err(io::ErrorKind::ConnectionAborted.into());
                }
                let session = router
                    .sessions
                    .get_mut(session_id.as_ref())
                    .ok_or(io::ErrorKind::NotFound)?;
                if session.await_pubcomp.contains(packet_id) {
                    session.acknowledge(packet_id);
                }
            } else if client.inflight.acknowledge(packet_id, 7, false) {
                client.drain_pending()?;
            }
        }
        6 if header == 0x62 && (body.len() == 2 || v5) && shared.experimental_qos2 => {
            let packet_id = u16::from_be_bytes([body[0], body[1]]);
            if packet_id == 0 {
                return Err(io::ErrorKind::InvalidData.into());
            }
            if v5 {
                let known = if let Some(sid) = &client.persistent_id {
                    let router = shared.router.lock().unwrap();
                    if router.connections.get(sid.as_ref()) != Some(&id) {
                        return Err(io::ErrorKind::ConnectionAborted.into());
                    }
                    router.sessions.get(sid.as_ref()).is_some_and(|s| s.incoming_qos2.contains(packet_id))
                } else {
                    client.incoming_qos2.contains(packet_id)
                };
                if !known {
                    return client.queue(&[0x70, 3, body[0], body[1], 0x92]);
                }
            }
            // An outstanding PUBREL is already owned by drive_pending_qos2.
            // Never scan the queue or enqueue a second copy on retransmission.
            if client.pending_rel_ids.contains(packet_id) {
                return Ok(());
            }
            if poll_qos2(client, id, shared, packet_id, true)? {
                client.queue(&[0x70, 2, body[0], body[1]])?;
            } else if client.pending_rel_ids.insert(packet_id) {
                client.pending_qos2.push_back(packet_id);
            }
        }
        8 if header == 0x82 && body.len() >= 5 => {
            let pid = [body[0], body[1]];
            if pid == [0, 0] {
                return Err(io::ErrorKind::InvalidData.into());
            }
            let mut pos = 2;
            let mut sub_id = 0u32;
            if client.protocol == Protocol::V5 {
                let Ok(property_length) = varint_at(body, &mut pos) else {
                    return reject_v5(client, 0x81, false);
                };
                let Some(end) = pos.checked_add(property_length).filter(|&n| n <= body.len()) else {
                    return reject_v5(client, 0x81, false);
                };
                while pos < end {
                    let Ok(prop) = varint_at(&body[..end], &mut pos) else {
                        return reject_v5(client, 0x81, false);
                    };
                    if prop == 0x0b {
                        if sub_id != 0 {
                            return reject_v5(client, 0x82, false);
                        }
                        let Ok(val) = varint_at(&body[..end], &mut pos) else {
                            return reject_v5(client, 0x81, false);
                        };
                        if val == 0 {
                            return reject_v5(client, 0x82, false);
                        }
                        sub_id = u32::try_from(val).map_err(|_| io::ErrorKind::InvalidData)?;
                    } else {
                        return reject_v5(client, 0x83, false);
                    }
                }
                if pos == body.len() {
                    return reject_v5(client, 0x81, false);
                }
            }
            let mut granted = Vec::new();
            while pos < body.len() {
                let topic = string_at(body, &mut pos)?;
                let requested = *body.get(pos).ok_or(io::ErrorKind::InvalidData)?;
                pos += 1;
                let (no_local, retain_as_published, retain_handling, requested) =
                    if client.protocol == Protocol::V5 {
                        if requested & 0xc0 != 0 || requested & 3 == 3 || (requested >> 4) & 3 == 3 {
                            return reject_v5(client, 0x81, false);
                        }
                        if (requested & 0x04 != 0) && topic.starts_with("$share/") {
                            return reject_v5(client, 0x82, false);
                        }
                        (
                            (requested & 0x04) != 0,
                            (requested & 0x08) != 0,
                            (requested >> 4) & 3,
                            requested & 3,
                        )
                    } else {
                        (false, false, 0, requested)
                    };
                let requested = if v5 && !shared.experimental_qos2 {
                    requested.min(1)
                } else {
                    requested
                };
                if (shared.settings.max_subscriptions!=0 && !client.subscriptions.contains(&topic)
                    && client.subscriptions.len()>=shared.settings.max_subscriptions) || !valid_filter(&topic)
                    || requested > 2
                    || (requested == 2 && !shared.experimental_qos2)
                {
                    granted.push(if client.protocol == Protocol::V5 {
                        0x8f
                    } else {
                        0x80
                    });
                    continue;
                }
                #[cfg(feature = "security-preparation")]
                if let Some(auth) = &shared.auth {
                    if !auth.authorize_subscribe(client.principal.as_deref(), &topic) {
                        granted.push(0x80);
                        continue;
                    }
                }
                let existed_in_session = client.subscriptions.contains(&topic);
                let mut router = shared.router.lock().unwrap();
                let subscription = Subscription {
                    client: id,
                    qos: requested,
                    no_local,
                    retain_as_published,
                    sub_id,
                    #[cfg(feature = "security-preparation")]
                    principal: client.principal.clone(),
                    persistent_id: client.persistent_id.clone(),
                };
                if let Some((group, filter)) = parse_shared_filter(&topic) {
                    let entry = router
                        .shared_subs
                        .entry((Arc::from(group), Arc::from(filter)))
                        .or_default();
                    entry.subs.retain(|sub| sub.client != id);
                    entry.subs.push(subscription.clone());
                    shared.has_shared_subs.store(true, Ordering::Relaxed);
                } else {
                    let is_new_filter = !router.subscriptions.contains_key(topic.as_str());
                    let subs = router
                        .subscriptions
                        .entry(Arc::from(topic.as_str()))
                        .or_default();
                    subs.retain(|sub| sub.client != id);
                    subs.push(subscription.clone());
                    if is_new_filter && topic.contains(['#', '+']) {
                        router.wildcard_filters += 1;
                    }
                    if let Some(routes) = &shared.routes {
                        routes.update(&router, std::iter::once(topic.as_str()));
                    }
                }
                // Keep reading ACKs even after unsubscribe: sends may still be in flight.
                client.needs_subscriber_acks |= requested > 0;
                client.subscriptions.insert(topic.clone());
                if let Some(session_id) = &client.persistent_id {
                    let session =
                        router
                            .sessions
                            .get_mut(session_id.as_ref())
                            .ok_or_else(|| {
                                io::Error::new(
                                    io::ErrorKind::NotFound,
                                    "persistent session missing",
                                )
                            })?;
                    session.subscriptions.insert(
                        Arc::from(topic.as_str()),
                        requested
                            | (u8::from(no_local) << 2)
                            | (u8::from(retain_as_published) << 3),
                    );
                }
                let send_retained = !topic.starts_with("$share/")
                    && match retain_handling {
                        0 => true,
                        1 => !existed_in_session,
                        _ => false,
                    };
                if send_retained {
                    let now = Instant::now();
                    let retained: Vec<_> = router
                        .retained
                        .iter()
                        .filter(|(retained_topic, message)| {
                            message.expires_at.is_none_or(|exp| exp > now)
                                && matches_filter(&topic, retained_topic)
                        })
                        .map(|(retained_topic, message)| {
                            (
                                Arc::from(retained_topic.as_str()),
                                Payload::Shared(Arc::clone(&message.payload)),
                                message.qos,
                                message.expires_at,
                                message.props.clone(),
                            )
                        })
                        .collect();
                    for (retained_topic, payload, qos, expires_at, props) in retained {
                        route_to_subscriber(
                            &mut router,
                            &subscription,
                            id,
                            &retained_topic,
                            &payload,
                            qos,
                            true,
                            expires_at,
                            props,
                            batches,
                            shared,
                            None,
                            wake_workers,
                        )?;
                    }
                }
                granted.push(requested);
            }
            let mut response = vec![0x90];
            encode_length(
                2 + usize::from(client.protocol == Protocol::V5) + granted.len(),
                &mut response,
            );
            response.extend_from_slice(&pid);
            if client.protocol == Protocol::V5 {
                response.push(0);
            }
            response.extend_from_slice(&granted);
            client.queue(&response)?;
        }
        10 if header == 0xa2 && body.len() >= 5 => {
            let pid = [body[0], body[1]];
            if pid == [0, 0] {
                return Err(io::ErrorKind::InvalidData.into());
            }
            let mut pos = 2;
            let mut sub_id = 0u32;
            if client.protocol == Protocol::V5 {
                let Ok(property_length) = varint_at(body, &mut pos) else {
                    return reject_v5(client, 0x81, false);
                };
                let Some(end) = pos.checked_add(property_length).filter(|&n| n <= body.len()) else {
                    return reject_v5(client, 0x81, false);
                };
                while pos < end {
                    let Ok(prop) = varint_at(&body[..end], &mut pos) else {
                        return reject_v5(client, 0x81, false);
                    };
                    if prop == 0x0b {
                        if sub_id != 0 {
                            return reject_v5(client, 0x82, false);
                        }
                        let Ok(val) = varint_at(&body[..end], &mut pos) else {
                            return reject_v5(client, 0x81, false);
                        };
                        if val == 0 {
                            return reject_v5(client, 0x82, false);
                        }
                        sub_id = u32::try_from(val).map_err(|_| io::ErrorKind::InvalidData)?;
                    } else {
                        return reject_v5(client, 0x83, false);
                    }
                }
                if pos == body.len() {
                    return reject_v5(client, 0x81, false);
                }
            }
            let mut reasons = Vec::new();
            while pos < body.len() {
                let topic = string_at(body, &mut pos)?;
                let mut router = shared.router.lock().unwrap();
                if let Some(session_id) = &client.persistent_id {
                    if let Some(session) = router.sessions.get_mut(session_id.as_ref()) {
                        session.subscriptions.remove(topic.as_str());
                    }
                }
                if let Some((group, filter)) = parse_shared_filter(topic.as_str()) {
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
                if let Some(routes) = &shared.routes {
                    routes.update(&router, std::iter::once(topic.as_str()));
                }
                let existed = client.subscriptions.remove(&topic);
                reasons.push(if existed { 0 } else { 0x11 });
            }
            if client.protocol == Protocol::V5 {
                let mut response = vec![0xb0];
                encode_length(3 + reasons.len(), &mut response);
                response.extend_from_slice(&pid);
                response.push(0);
                response.extend_from_slice(&reasons);
                client.queue(&response)?;
            } else {
                client.queue(&[0xb0, 2, pid[0], pid[1]])?;
            }
        }
        12 if header == 0xc0 && body.is_empty() => client.queue(&[0xd0, 0])?,
        14 if header == 0xe0 && client.protocol == Protocol::V5 => {
            client.session_expiry = match expiry::disconnect(body, client.session_expiry) {
                Ok(seconds) => seconds,
                Err(reason) => return reject_v5(client, reason, false),
            };
            if body.first() != Some(&4) { will::normal_disconnect(client, id, shared); }
            return Err(io::ErrorKind::ConnectionAborted.into());
        }
        14 if header == 0xe0 && body.is_empty() => {
            will::normal_disconnect(client, id, shared);
            return Err(io::ErrorKind::ConnectionAborted.into())
        }
        _ => return Err(io::ErrorKind::InvalidData.into()),
    }
    Ok(())
}
