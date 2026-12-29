#[derive(Default)]
struct AcceptTiming {
    count: u64,
    total: Duration,
    max: Duration,
}

impl AcceptTiming {
    fn record(&mut self, queued: Instant) {
        let wait = queued.elapsed();
        self.count += 1;
        self.total += wait;
        self.max = self.max.max(wait);
    }

    fn report(&self, worker: usize) {
        if self.count > 0 {
            eprintln!(
                "accept: worker={worker} count={} mean_us={} max_us={}",
                self.count,
                self.total.as_micros() / u128::from(self.count),
                self.max.as_micros()
            );
        }
    }
}

struct WorkerState {
    accept_timing: AcceptTiming,
    clients: Clients,
    batches: Batches,
    touched: Vec<usize>,
    waiting: Vec<usize>,
    paused: HashSet<usize>,
    buffer: Vec<u8>,
}

fn worker(
    index: usize,
    mut poll: Poll,
    receiver: &mpsc::Receiver<Work>,
    shared: &Shared,
) -> io::Result<()> {
    let mut state = WorkerState {
        accept_timing: AcceptTiming::default(),
        clients: Clients::new(),
        batches: Batches::new(shared.workers.len()),
        touched: Vec::new(),
        waiting: Vec::new(),
        paused: HashSet::new(),
        buffer: vec![0; 64 * 1024],
    };
    let mut events = Events::with_capacity(1024);
    loop {
        // A paused socket may not get another edge. Re-arm it explicitly.
        // Only this worker sets and consumes its own retry flag. Coalesce
        // retries into one wake, including when no further socket data arrives.
        let own = &shared.workers[index];
        let retry = own.retry_qos2.load(Ordering::Relaxed);
        let timeout = if state.paused.is_empty() && !retry {
            state.clients.timers.until_tick(Instant::now())
        } else {
            Duration::from_millis(1)
        };
        poll.poll(&mut events, Some(timeout))?;
        if retry {
            own.retry_qos2.store(false, Ordering::Relaxed);
            if !events.iter().any(|event| event.token() == WAKE) {
                own.wake.wake()?;
            }
        }

        state.resume_paused(&poll, shared)?;
        for event in &events {
            if event.token() == WAKE {
                if state
                    .handle_wake(index, &poll, shared, receiver)?
                    .is_break()
                {
                    return Ok(());
                }
            } else {
                state.handle_socket(index, &poll, shared, event)?;
            }
        }
        let now = Instant::now();
        if state.clients.timers.until_tick(now).is_zero() {
            state.maintain(index, &poll, shared, now);
        }
    }
}

impl WorkerState {
    fn resume_paused(&mut self, poll: &Poll, shared: &Shared) -> io::Result<()> {
        let mut resumed = Vec::new();
        for &token in &self.paused {
            if let Some(client) = self.clients.entries.get_mut(token) {
                client.pauses.retain_mut(|pause| pause.waiting(shared));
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
            self.paused.remove(&token);
        }

        Ok(())
    }

    #[cfg(feature = "security-preparation")]
    fn finish_auth(
        &mut self,
        index: usize,
        poll: &Poll,
        shared: &Shared,
        completion: security::AuthCompletion,
    ) {
        let token = completion.ticket.client.token;
        let mut failed = false;
        if let Some(client) = self.clients.entries.get_mut(token) {
            let matches = client
                .auth_pending
                .as_ref()
                .is_some_and(|pending| pending.ticket == completion.ticket);
            if matches {
                let pending = client.auth_pending.take().unwrap();
                if completion.accepted {
                    client.principal = completion.user_id.map(Arc::from);
                    client.auth_generation = completion.ticket.request_generation;
                    let result = finish_connect(
                        client,
                        completion.ticket.client,
                        shared,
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
                                shared,
                                &mut self.batches,
                            )
                        }
                    })
                    .and_then(|()| drive_client(client, completion.ticket.client, shared));
                    failed = result.is_err();
                } else {
                    use zeroize::Zeroize;
                    client.input.zeroize();
                    let result = reject_connect(client, 5, 0x87).and_then(|()| client.flush());
                    failed = result.is_err();
                }
                if client.buffered_work || !client.pauses.is_empty() {
                    self.paused.insert(token);
                }
                if client.connected {
                    self.clients.timers.schedule(token, client);
                }
                client.track_buffers(token, &mut self.clients.large);
                failed |= client.finished_after_eof();
                client.track_wake(token, &mut self.waiting);
            }
        }
        self.dispatch_local(index, poll, shared, None);
        if failed {
            if let Some(mut client) = self.clients.remove(token) {
                close_client(completion.ticket.client, &mut client, poll, shared);
            }
        }
    }

    fn read_socket(
        client: &mut Client,
        buffer: &mut [u8],
        #[cfg(target_os = "linux")] event: &mio::event::Event,
        read_eof: &mut bool,
        detect_ws: bool,
    ) -> io::Result<bool> {
        if client.buffered_work {
            return Ok(!*read_eof);
        }
        loop {
            let limit = READ_SLICE.saturating_sub(
                client
                    .ws
                    .as_ref()
                    .map_or(client.input.len(), |ws| ws.raw_in.len()),
            );
            let limit = if limit == 0 { READ_SLICE } else { limit };
            match client.stream.read(&mut buffer[..limit]) {
                Ok(0) => {
                    *read_eof = true;
                    break;
                }
                Ok(n) => {
                    // Never feed a decoded MQTT suffix back to the WS decoder.
                    if detect_ws
                        && !client.connected
                        && client.ws.is_none()
                        && client.input.is_empty()
                        && buffer[0] == b'G'
                    {
                        client.ws = Some(Box::default());
                    }

                    #[cfg(feature = "security-preparation")]
                    let decoded = if client.ws.is_some() {
                        client.input.len()
                    } else {
                        0
                    };
                    let input = client
                        .ws
                        .as_mut()
                        .map_or(&mut client.input, |ws| &mut ws.raw_in);
                    input.extend_from_slice(&buffer[..n]);
                    #[cfg(feature = "security-preparation")]
                    if !client.connected {
                        use zeroize::Zeroize;
                        buffer[..n].zeroize();
                    }

                    #[cfg(feature = "security-preparation")]
                    if client.auth_pending.is_some()
                        && decoded.saturating_add(input.len()) > 256 * 1024
                    {
                        return Err(io::ErrorKind::InvalidData.into());
                    }
                    if input.len() > MAX_INPUT_BUFFER {
                        return Err(io::ErrorKind::InvalidData.into());
                    }
                    if input.len() >= READ_SLICE {
                        return Ok(true);
                    }
                    // Linux epoll(7): a short stream read drains the current edge.
                    // TLS can buffer plaintext. On RDHUP read through EOF.
                    #[cfg(target_os = "linux")]
                    if n < limit
                        && !event.is_read_closed()
                        && client.stream.reads_directly_from_tcp()
                    {
                        break;
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => {
                    return Err(e);
                }
            }
        }

        Ok(false)
    }

    fn register_connection(
        &mut self,
        stream: std::net::TcpStream,
        mode: TransportMode,
        poll: &Poll,
        shared: &Shared,
    ) -> io::Result<bool> {
        let stream = TcpStream::from_std(stream);
        let websocket = mode.is_websocket();
        match transport::Transport::new(stream, mode) {
            Ok(transport) => {
                let settings = &shared.settings;
                let n = settings.sockets.fetch_add(1, Ordering::Relaxed);
                if settings.max_clients != 0 && n >= settings.max_clients {
                    settings.sockets.fetch_sub(1, Ordering::Relaxed);
                } else {
                    let mut client = Client::new(transport);
                    if websocket {
                        client.ws = Some(Box::default());
                    }
                    let Ok(token) = self.clients.insert(client) else {
                        settings.sockets.fetch_sub(1, Ordering::Relaxed);
                        return Ok(false);
                    };
                    let client = self.clients.entries.get_mut(token).unwrap();
                    if let Err(error) = poll.registry().register(
                        &mut client.stream.socket,
                        Token(token),
                        Interest::READABLE.add(Interest::WRITABLE),
                    ) {
                        self.clients.remove(token);
                        settings.sockets.fetch_sub(1, Ordering::Relaxed);
                        return Err(error);
                    }
                }
            }
            Err(error) => eprintln!("TLS setup: {error}"),
        }
        Ok(true)
    }

    fn handle_wake(
        &mut self,
        index: usize,
        poll: &Poll,
        shared: &Shared,
        receiver: &mpsc::Receiver<Work>,
    ) -> io::Result<std::ops::ControlFlow<()>> {
        // Re-arm before draining. A concurrent sender either published
        // before this acquire or will trigger the next poll.
        shared.workers[index].notified.swap(false, Ordering::AcqRel);
        // Drain the snapshot first. Tokens include the slot generation, so a
        // delayed takeover cannot close a newer connection using the same slot.
        let displaced = std::mem::take(&mut *shared.workers[index].takeovers.lock().unwrap());
        for token in displaced {
            if let Some(mut client) = self.clients.remove(token) {
                close_client(ClientId { worker: index, token }, &mut client, poll, shared);
                shared.metrics.takeover_closed.fetch_add(1, Ordering::Relaxed);
            } else {
                shared.metrics.takeover_gone.fetch_add(1, Ordering::Relaxed);
            }
        }
        let mut processed = 0;
        while let Ok(work) = receiver.try_recv() {
            match work {
                Work::Shutdown => {
                    self.accept_timing.report(index);
                    for client in self.clients.entries.values() {
                        shared.metrics.account(client);
                    }
                    return Ok(std::ops::ControlFlow::Break(()));
                }
                Work::Connect(stream, mode, queued) => {
                    shared.workers[index]
                        .connecting
                        .fetch_sub(1, Ordering::Relaxed);
                    self.accept_timing.record(queued);
                    if !self.register_connection(stream, mode, poll, shared)? {
                        continue;
                    }
                }
                #[cfg(feature = "security-preparation")]
                Work::AuthCompleted(completion) => {
                    if completion.ticket.client.worker != index {
                        continue;
                    }
                    self.finish_auth(index, poll, shared, completion);
                }
                Work::Deliver(mut deliveries) => {
                    shared.workers[index].depth.fetch_sub(1, Ordering::AcqRel);
                    dispatch(
                        None,
                        &mut deliveries,
                        &mut self.touched,
                        index,
                        &mut self.clients,
                        poll,
                        shared,
                    );
                    // A worker can reuse an incoming allocation for its next outgoing batch.
                    if deliveries.capacity() <= MAX_BATCH_DELIVERIES
                        && deliveries.capacity() > self.batches.spare.capacity()
                    {
                        self.batches.spare = deliveries;
                    }
                }
            }
            processed += 1;
            if processed == WORK_QUEUE_CAPACITY {
                shared.workers[index].wake.wake()?;
                break;
            }
        }
        if shared.workers[index].retry_will.load(Ordering::Acquire) {
            shared.router.lock().unwrap().wills.retry(shared, index);
        }
        self.waiting.retain(|&token| {
            let Some(client) = self.clients.entries.get_mut(token) else {
                return false;
            };
            let id = ClientId {
                worker: index,
                token,
            };
            if drive_client(client, id, shared).is_err() || client.finished_after_eof() {
                if let Some(mut client) = self.clients.remove(token) {
                    close_client(id, &mut client, poll, shared);
                }
                return false;
            }
            if client.slow {
                shared.metrics.observe(id, client);
            }
            client.track_buffers(token, &mut self.clients.large);
            client.wake_tracked = client.needs_worker_wake();
            client.wake_tracked
        });

        Ok(std::ops::ControlFlow::Continue(()))
    }

    fn dispatch_local(
        &mut self,
        index: usize,
        poll: &Poll,
        shared: &Shared,
        defer_flush: Option<usize>,
    ) {
        if !self.batches.queues[index].is_empty() {
            dispatch(
                defer_flush,
                &mut self.batches.queues[index],
                &mut self.touched,
                index,
                &mut self.clients,
                poll,
                shared,
            );
        }
    }

    fn handle_socket(
        &mut self,
        index: usize,
        poll: &Poll,
        shared: &Shared,
        event: &mio::event::Event,
    ) -> io::Result<()> {
        let token = event.token().0;
        let id = ClientId {
            worker: index,
            token,
        };
        let Some(client) = self.clients.entries.get_mut(token) else {
            return Ok(());
        };
        let was_connected = client.connected;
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
            match Self::read_socket(
                client,
                &mut self.buffer,
                #[cfg(target_os = "linux")]
                event,
                &mut read_eof,
                shared.settings.detect_ws,
            ) {
                Ok(limited) => read_limited = limited,
                Err(_) => dead = true,
            }
            if !dead && process_buffered_input(client, id, shared, &mut self.batches).is_err() {
                dead = true;
            }
        }
        if !was_connected && client.connected {
            self.clients.timers.schedule(token, client);
        }
        self.dispatch_local(index, poll, shared, (!dead).then_some(token));
        let Some(client) = self.clients.entries.get_mut(token) else {
            return Ok(());
        };
        if !dead && drive_client(client, id, shared).is_err() {
            dead = true;
        }
        if client.slow {
            shared.metrics.observe(id, client);
        }
        if !client.pauses.is_empty() {
            self.paused.insert(token);
        }
        client.read_eof = read_eof;
        if client.finished_after_eof() {
            dead = true;
        }
        if !dead {
            client.track_buffers(token, &mut self.clients.large);
            client.track_wake(token, &mut self.waiting);
        }
        if !dead && (read_limited || client.buffered_work) && client.pauses.is_empty() {
            poll.registry().reregister(
                &mut client.stream.socket,
                Token(token),
                Interest::READABLE.add(Interest::WRITABLE),
            )?;
        }
        if dead {
            if let Some(mut client) = self.clients.remove(token) {
                close_client(id, &mut client, poll, shared);
            }
        }

        Ok(())
    }

    fn maintain(&mut self, index: usize, poll: &Poll, shared: &Shared, now: Instant) {
        self.clients.release_buffers();
        while let Some(due) = self.clients.timers.due(now) {
            for token in due {
                let Some(client) = self.clients.entries.get_mut(token) else {
                    continue;
                };
                if !client.expired(now) {
                    self.clients.timers.schedule(token, client);
                    continue;
                }
                if let Some(mut client) = self.clients.remove(token) {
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
        if index == 0 {
            shared.router.lock().unwrap().expire_due(now, shared);
        }
    }
}

mod lifecycle;
use lifecycle::Settings;
pub use lifecycle::{BindError, MioBroker};
