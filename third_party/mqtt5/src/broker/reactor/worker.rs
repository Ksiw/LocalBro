fn worker(
    index: usize,
    mut poll: Poll,
    receiver: mpsc::Receiver<Work>,
    shared: Arc<Shared>,
) -> io::Result<()> {
    let mut batches = Batches::new(shared.workers.len());
    let mut touched = Vec::new();
    let mut waiting = Vec::new();
    let mut events = Events::with_capacity(1024);
    let mut clients: HashMap<usize, Client> = HashMap::new();
    let mut next_token = 1usize;
    let mut buffer = vec![0u8; 64 * 1024];
    let mut paused = HashSet::<usize>::new();
    let mut last_keepalive_check = Instant::now();
    loop {
        // A paused socket may not get another edge. Re-arm it explicitly.
        // Only this worker sets and consumes its own retry flag. Coalesce
        // retries into one wake, including when no further socket data arrives.
        let own = &shared.workers[index];
        let retry = own.retry_qos2.load(Ordering::Relaxed);
        let timeout = if paused.is_empty() && !retry { 500 } else { 1 };
        poll.poll(&mut events, Some(Duration::from_millis(timeout)))?;
        if retry {
            own.retry_qos2.store(false, Ordering::Relaxed);
            if !events.iter().any(|event| event.token() == WAKE) {
                own.wake.wake()?;
            }
        }
        let mut resumed = Vec::new();
        for &token in &paused {
            if let Some(client) = clients.get_mut(&token) {
                client.pauses.retain_mut(|pause| pause.waiting(&shared));
                if !client.pauses.is_empty() {
                    continue;
                }
                poll.registry().reregister(
                    &mut client.stream.socket,
                    Token(token),
                    Interest::READABLE.add(Interest::WRITABLE),
                )?;
            }
            resumed.push(token);
        }
        for token in resumed {
            paused.remove(&token);
        }
        for event in &events {
            if event.token() == WAKE {
                // Re-arm before draining. A concurrent sender either published
                // before this acquire or will trigger the next poll.
                shared.workers[index].notified.swap(false, Ordering::AcqRel);
                let mut processed = 0;
                while let Ok(work) = receiver.try_recv() {
                    match work {
                        Work::Shutdown => {
                            for client in clients.values() {
                                shared.metrics.account(client);
                            }
                            return Ok(());
                        }
                        Work::Connect(stream, mode) => {
                            let token = next_token;
                            next_token = next_token.checked_add(1).ok_or_else(|| {
                                io::Error::other("connection token space exhausted")
                            })?;
                            let mut stream = TcpStream::from_std(stream);
                            poll.registry().register(
                                &mut stream,
                                Token(token),
                                Interest::READABLE.add(Interest::WRITABLE),
                            )?;
                            let websocket = mode.is_websocket();
                            match transport::Transport::new(stream, mode) {
                                Ok(transport) => {
                                    let settings=&shared.settings;
                                    let n=settings.sockets.fetch_add(1, Ordering::Relaxed);
                                    if settings.max_clients!=0 && n>=settings.max_clients {
                                        settings.sockets.fetch_sub(1,Ordering::Relaxed);
                                    } else {
                                        let mut client = Client::new(transport);
                                        if websocket { client.ws = Some(Box::default()); }
                                        clients.insert(token, client);
                                    }
                                }
                                Err(error) => eprintln!("TLS setup: {error}"),
                            }
                        }
                        Work::Disconnect(token) => {
                            if let Some(mut client) = clients.remove(&token) {
                                close_client(
                                    ClientId {
                                        worker: index,
                                        token,
                                    },
                                    &mut client,
                                    &poll,
                                    &shared,
                                );
                            }
                        }
                        #[cfg(feature = "security-preparation")]
                        Work::AuthCompleted(completion) => {
                            let token = completion.ticket.client.token;
                            if completion.ticket.client.worker != index {
                                continue;
                            }
                            let mut failed = false;
                            if let Some(client) = clients.get_mut(&token) {
                                let matches = client
                                    .auth_pending
                                    .as_ref()
                                    .is_some_and(|pending| pending.ticket == completion.ticket);
                                if matches {
                                    let pending = client.auth_pending.take().unwrap();
                                    if completion.accepted {
                                        client.principal = completion.user_id.map(Arc::from);
                                        client.auth_generation =
                                            completion.ticket.request_generation;
                                        let result = finish_connect(
                                            client,
                                            completion.ticket.client,
                                            &shared,
                                            pending.client_id,
                                            pending.clean,
                                            pending.keepalive,
                                            pending.will,
                                        )
                                        .and_then(|()| {
                                            if client.close_when_flushed {
                                                Ok(())
                                            } else {
                                                process_buffered_input(
                                                    client,
                                                    completion.ticket.client,
                                                    &shared,
                                                    &mut batches,
                                                )
                                            }
                                        })
                                        .and_then(|()| {
                                            drive_client(client, completion.ticket.client, &shared)
                                        });
                                        failed = result.is_err();
                                    } else {
                                        use zeroize::Zeroize;
                                        client.input.zeroize();
                                        let result = reject_connect(client, 5, 0x87)
                                            .and_then(|()| client.flush());
                                        failed = result.is_err();
                                    }
                                    if client.buffered_work || !client.pauses.is_empty() {
                                        paused.insert(token);
                                    }
                                    failed |= client.finished_after_eof();
                                    client.track_wake(token, &mut waiting);
                                }
                            }
                            if !batches.queues[index].is_empty() {
                                dispatch(
                                    &mut batches.queues[index],
                                    &mut touched,
                                    index,
                                    &mut clients,
                                    &poll,
                                    &shared,
                                );
                            }
                            if failed {
                                if let Some(mut client) = clients.remove(&token) {
                                    close_client(
                                        completion.ticket.client,
                                        &mut client,
                                        &poll,
                                        &shared,
                                    );
                                }
                            }
                        }
                        Work::Deliver(mut deliveries) => {
                            shared.workers[index].depth.fetch_sub(1, Ordering::AcqRel);
                            dispatch(
                                &mut deliveries,
                                &mut touched,
                                index,
                                &mut clients,
                                &poll,
                                &shared,
                            );
                            // A worker can reuse an incoming allocation for its next outgoing batch.
                            if deliveries.capacity() <= MAX_BATCH_DELIVERIES
                                && deliveries.capacity() > batches.spare.capacity()
                            {
                                batches.spare = deliveries;
                            }
                        }
                    }
                    processed += 1;
                    if processed == WORK_QUEUE_CAPACITY {
                        shared.workers[index].wake.wake()?;
                        break;
                    }
                }
                if own.retry_will.load(Ordering::Acquire) {
                    shared.router.lock().unwrap().wills.retry(&shared, index);
                }
                waiting.retain(|&token| {
                    let Some(client) = clients.get_mut(&token) else {
                        return false;
                    };
                    let id = ClientId {
                        worker: index,
                        token,
                    };
                    if drive_client(client, id, &shared).is_err() || client.finished_after_eof() {
                        if let Some(mut client) = clients.remove(&token) {
                            close_client(id, &mut client, &poll, &shared);
                        }
                        return false;
                    }
                    if client.slow {
                        shared.metrics.observe(id, client);
                    }
                    client.wake_tracked = client.needs_worker_wake();
                    client.wake_tracked
                });
                continue;
            }
            let token = event.token().0;
            let Some(client) = clients.get_mut(&token) else {
                continue;
            };
            let mut dead = event.is_error();
            // RDHUP can coexist with unread data spanning several read slices.
            let mut read_eof = client.read_eof;
            let mut read_limited = false;
            if (client.buffered_work || event.is_readable() || event.is_read_closed())
                && client.pauses.is_empty()
                && !dead
                && (!client.read_eof || client.buffered_work)
                && !client.close_when_flushed
            {
                // Process the buffered suffix first, even on a writable-only
                // rearm or after EOF. Resume reads after an incomplete frame.
                if client.buffered_work {
                    read_limited = !client.read_eof;
                }
                while !client.buffered_work {
                    let limit = READ_SLICE.saturating_sub(client.ws.as_ref().map_or(client.input.len(), |ws| ws.raw_in.len()));
                    let limit = if limit == 0 { READ_SLICE } else { limit };
                    match client.stream.read(&mut buffer[..limit]) {
                        Ok(0) => {
                            read_eof = true;
                            break;
                        }
                        Ok(n) => {
                            // Never feed a decoded MQTT suffix back to the WS decoder.
                            if shared.settings.detect_ws && !client.connected && client.ws.is_none()
                                && client.input.is_empty() && buffer[0] == b'G' {
                                client.ws = Some(Box::default());
                            }
                            #[cfg(feature = "security-preparation")]
                            let decoded = if client.ws.is_some() { client.input.len() } else { 0 };
                            let input = client.ws.as_mut().map_or(&mut client.input, |ws| &mut ws.raw_in);
                            input.extend_from_slice(&buffer[..n]);
                            #[cfg(feature = "security-preparation")]
                            if !client.connected {
                                use zeroize::Zeroize;
                                buffer[..n].zeroize();
                            }
                            #[cfg(feature = "security-preparation")]
                            if client.auth_pending.is_some() && decoded.saturating_add(input.len()) > 256 * 1024 {
                                dead = true;
                                break;
                            }
                            if input.len() > MAX_INPUT_BUFFER {
                                dead = true;
                                break;
                            }
                            if input.len() >= READ_SLICE {
                                read_limited = true;
                                break;
                            }
                        }
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                        Err(_) => {
                            dead = true;
                            break;
                        }
                    }
                }
                if !dead
                    && process_buffered_input(
                        client,
                        ClientId {
                            worker: index,
                            token,
                        },
                        &shared,
                        &mut batches,
                    )
                    .is_err()
                {
                    dead = true;
                }
            }
            if !batches.queues[index].is_empty() {
                dispatch(
                    &mut batches.queues[index],
                    &mut touched,
                    index,
                    &mut clients,
                    &poll,
                    &shared,
                );
            }
            let Some(client) = clients.get_mut(&token) else {
                continue;
            };
            if !dead
                && drive_client(
                    client,
                    ClientId {
                        worker: index,
                        token,
                    },
                    &shared,
                )
                .is_err()
            {
                dead = true;
            }
            if client.slow {
                shared.metrics.observe(
                    ClientId {
                        worker: index,
                        token,
                    },
                    client,
                );
            }
            if !client.pauses.is_empty() {
                paused.insert(token);
            }
            client.read_eof = read_eof;
            if client.finished_after_eof() {
                dead = true;
            }
            if !dead {
                client.track_wake(token, &mut waiting);
            }
            if !dead && (read_limited || client.buffered_work) && client.pauses.is_empty() {
                poll.registry().reregister(
                    &mut client.stream.socket,
                    Token(token),
                    Interest::READABLE.add(Interest::WRITABLE),
                )?;
            }
            if dead {
                if let Some(mut client) = clients.remove(&token) {
                    close_client(
                        ClientId {
                            worker: index,
                            token,
                        },
                        &mut client,
                        &poll,
                        &shared,
                    );
                }
            }
        }
        if last_keepalive_check.elapsed() >= Duration::from_millis(500) {
            let now = Instant::now();
            let expired: Vec<usize> = clients
                .iter_mut()
                .filter_map(|(&token, client)| {
                    client.release_buffers();
                    if let (Some(cache), Some(routes)) = (&client.last_route, &shared.routes) {
                        if cache.stale(routes) { client.last_route = None; }
                    }
                    client.expired(now).then_some(token)
                })
                .collect();
            for token in expired {
                if let Some(mut client) = clients.remove(&token) {
                    close_client(
                        ClientId {
                            worker: index,
                            token,
                        },
                        &mut client,
                        &poll,
                        &shared,
                    );
                }
            }
            if index == 0 {
                shared.router.lock().unwrap().expire_due(now, &shared);
            }
            last_keepalive_check = now;
        }
    }
}

mod lifecycle;
pub use lifecycle::{BindError, MioBroker};
use lifecycle::Settings;

