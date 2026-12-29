#[cfg(feature = "security-preparation")]
struct PendingConnect {
    will: Option<will::Will>,
    ticket: security::AuthTicket,
    client_id: String,
    clean: bool,
    keepalive: Duration,
}

#[expect(clippy::struct_excessive_bools, reason = "Independent readiness and protocol flags can be set simultaneously")]
struct Client {
    timing: routes::Timing,
    last_route: Option<routes::RouteCache>,
    timer_tick: u64,
    buffer_tracked: bool,
    big_input: bool,
    big_output: bool,
    stream: transport::Transport,
    input: Vec<u8>,
    output: Vec<u8>,
    written: usize,
    received: u64,
    encoded: u64,
    written_total: u64,
    connected: bool,
    protocol: Protocol,
    session_expiry: u32,
    v5_receive_maximum: u16,
    v5_max_packet_size: u32,
    aliases: Option<Box<aliases::Aliases>>,
    read_eof: bool,
    buffered_work: bool,
    slow: bool,
    needs_flush: bool,
    wake_tracked: bool,
    needs_subscriber_acks: bool,
    ws: Option<Box<ws::WsState>>,
    pauses: Vec<pressure::Pause>,
    close_when_flushed: bool,
    #[cfg(feature = "security-preparation")]
    auth_pending: Option<Box<PendingConnect>>,
    #[cfg(feature = "security-preparation")]
    principal: Option<Arc<str>>,
    #[cfg(feature = "security-preparation")]
    auth_generation: u64,
    mqtt_id: Option<String>,
    persistent_id: Option<Arc<str>>,
    replay: VecDeque<u16>,
    keepalive: Duration,
    last_activity: Instant,
    subscriptions: HashSet<String>,
    pending: DeliveryQueue,
    pending_bytes: usize,
    inflight: outgoing::Outgoing,
    incoming_ids: masks::PacketIds,
    incoming_qos2: qos2::Incoming<Qos2Target>,
    pending_acks: VecDeque<PendingAck>,
    pending_qos2: VecDeque<u16>,
    pending_rel_ids: masks::PacketIds,
    pending_pubrec: VecDeque<u16>,
    serial_pubrec: bool,
    next_id: u16,
}

// Separate rings give O(1) removal of the oldest QoS 0 even in mixed traffic.
// Sequence numbers restore arrival order when both rings contain messages.
#[derive(Default)]
struct DeliveryQueue {
    best_effort: VecDeque<(u64, Delivery)>,
    required: VecDeque<(u64, Delivery)>,
    sequence: u64,
}

impl DeliveryQueue {
    fn len(&self) -> usize { self.required.len() + self.best_effort.len() }
    fn is_empty(&self) -> bool { self.len() == 0 }

    fn push(&mut self, delivery: Delivery) {
        let queue = if delivery.qos == 0 { &mut self.best_effort } else { &mut self.required };
        queue.push_back((self.sequence, delivery));
        self.sequence += 1;
    }

    fn oldest(&mut self) -> &mut VecDeque<(u64, Delivery)> {
        match (self.best_effort.front(), self.required.front()) {
            (Some((first, _)), Some((second, _))) if first > second => &mut self.required,
            (None, _) => &mut self.required,
            _ => &mut self.best_effort,
        }
    }
}

impl Delivery {
    fn queue_size(&self) -> usize {
        // Include the maximum fixed header, packet ID and MQTT 5 property headers.
        26 + self.topic.len() + self.payload.len()
            + self.meta.v5().and_then(|m| m.props.as_ref()).map_or(0, |p| p.len())
    }
}

impl Client {
    fn new(stream: transport::Transport) -> Self {
        Self {
            stream,
            timing: routes::Timing::default(),
            last_route: None,
            timer_tick: 0,
            buffer_tracked: false,
            big_input: false,
            big_output: false,
            // Grow to actual traffic. Most subscribers only send short control frames.
            input: Vec::new(),
            output: Vec::new(),
            written: 0,
            received: 0,
            encoded: 0,
            written_total: 0,
            connected: false,
            protocol: Protocol::V311,
            session_expiry: u32::MAX,
            v5_receive_maximum: u16::MAX,
            v5_max_packet_size: u32::MAX,
            aliases: None,
            read_eof: false,
            buffered_work: false,
            slow: false,
            needs_flush: false,
            wake_tracked: false,
            needs_subscriber_acks: false,
            pauses: Vec::new(),
            close_when_flushed: false,
            #[cfg(feature = "security-preparation")]
            auth_pending: None,
            #[cfg(feature = "security-preparation")]
            principal: None,
            #[cfg(feature = "security-preparation")]
            auth_generation: 0,
            mqtt_id: None,
            persistent_id: None,
            replay: VecDeque::new(),
            keepalive: Duration::ZERO,
            last_activity: Instant::now(),
            subscriptions: HashSet::new(),
            pending: DeliveryQueue::default(),
            pending_bytes: 0,
            inflight: outgoing::Outgoing::default(),
            incoming_ids: masks::PacketIds::default(),
            incoming_qos2: qos2::Incoming::new(MAX_SESSION_BYTES, MAX_PENDING_DELIVERIES),
            pending_acks: VecDeque::new(),
            pending_qos2: VecDeque::new(),
            pending_rel_ids: masks::PacketIds::default(),
            pending_pubrec: VecDeque::new(),
            serial_pubrec: false,
            next_id: 1,
            ws: None,
        }
    }

    fn queue(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.prepare_output(bytes.len())?;
        self.output.extend_from_slice(bytes);
        Ok(())
    }

    fn prepare_output(&mut self, additional: usize) -> io::Result<()> {
        if self.written == self.output.len() {
            self.output.clear();
            if let Some(ws) = &mut self.ws { ws.framed_end = 0; }
            self.written = 0;
        }
        if self
            .output
            .len()
            .saturating_sub(self.written)
            .saturating_add(additional)
            > MAX_CLIENT_OUTPUT
        {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "client output limit",
            ));
        }
        if self.output.len().saturating_add(additional) > MAX_CLIENT_OUTPUT && self.written > 0 {
            if let Some(ws) = &mut self.ws {
                ws.framed_end = ws.framed_end.saturating_sub(self.written);
            }
            self.output.drain(..self.written);
            self.written = 0;
        }
        self.output.reserve(additional);
        Ok(())
    }

    fn can_queue_stored(&self, message: &StoredMessage) -> bool {
        self.output
            .len()
            .saturating_sub(self.written)
            .saturating_add(message.size())
            <= MAX_CLIENT_OUTPUT
    }

    fn queue_stored(
        &mut self,
        message: &StoredMessage,
        packet_id: u16,
        dup: bool,
    ) -> io::Result<()> {
        let flags =
            0x30 | (message.qos << 1) | if dup { 0x08 } else { 0 } | u8::from(message.retain);
        let expiry = message
            .expires_at
            .map(remaining_expiry);
        self.queue_publish_with_expiry(
            flags,
            message.topic.as_bytes(),
            Some(packet_id),
            &message.payload,
            expiry,
            message.sub_id,
            message.props.as_deref(),
        )
    }

    fn queue_publish(
        &mut self,
        flags: u8,
        topic: &[u8],
        packet_id: Option<u16>,
        payload: &[u8],
    ) -> io::Result<()> {
        let v5 = self.protocol == Protocol::V5;
        let alias = self.aliases.as_mut().and_then(|table| table.outgoing(topic));
        let topic = if matches!(alias, Some((_, false))) { &[][..] } else { topic };
        let len = 2
            + topic.len()
            + 2 * usize::from(packet_id.is_some())
            + usize::from(v5)
            + 3 * usize::from(alias.is_some())
            + payload.len();
        let length_bytes = match len {
            0..=127 => 1,
            128..=16383 => 2,
            16384..=2_097_151 => 3,
            _ => 4,
        };
        let total = 1 + length_bytes + len;
        if v5 && total > self.v5_max_packet_size as usize {
            return Ok(());
        }
        self.prepare_output(total)?;
        let out = &mut self.output;
        if len < 128 {
            out.extend_from_slice(&[flags, u8::try_from(len).map_err(|_| io::ErrorKind::InvalidData)?, 0, u8::try_from(topic.len()).map_err(|_| io::ErrorKind::InvalidData)?]);
        } else {
            out.push(flags);
            encode_length(len, out);
            out.extend_from_slice(&u16::try_from(topic.len()).map_err(|_| io::ErrorKind::InvalidData)?.to_be_bytes());
        }
        out.extend_from_slice(topic);
        if let Some(id) = packet_id {
            out.extend_from_slice(&id.to_be_bytes());
        }
        if let Some((id, _)) = alias {
            out.extend_from_slice(&[3, 0x23]);
            out.extend_from_slice(&id.to_be_bytes());
        } else if v5 {
            out.push(0);
        }
        out.extend_from_slice(payload);
        Ok(())
    }

    #[cold]
    fn ws_frame_output(&mut self) {
        if let Some(ws_state) = self.ws.as_mut().filter(|w| w.handshake_done) {
            if ws_state.framed_end > self.output.len() {
                ws_state.framed_end = self.written;
            }
            if self.written == self.output.len() {
                ws_state.framed_end = 0;
            } else if ws_state.framed_end < self.output.len() {
                let tail = self.output.split_off(ws_state.framed_end);
                ws::encode_frame(0x82, &tail, &mut self.output);
                ws_state.framed_end = self.output.len();
            }
        }
    }

    fn release_buffers(&mut self) {
        for (buf, used) in [(&mut self.input, &mut self.big_input), (&mut self.output, &mut self.big_output)] {
            if !std::mem::take(used) && buf.is_empty() && buf.capacity() >= LARGE_BUFFER {
                *buf = Vec::new();
            }
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        loop {
            if self.ws.is_some() {
                self.ws_frame_output();
            }
            self.big_output |= self.output.len() >= LARGE_BUFFER;
            while self.written < self.output.len() {
                match self.stream.write(&self.output[self.written..]) {
                    Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                    Ok(n) => {
                        self.written += n;
                        self.written_total += n as u64;
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => return self.stream.flush_encrypted(),
                    Err(e) => return Err(e),
                }
            }
            if self.written == self.output.len() {
                self.output.clear();
                if let Some(ws) = &mut self.ws { ws.framed_end = 0; }
                self.written = 0;
            }
            self.drain_pending()?;
            if self.output.is_empty() { break; }
        }
        self.stream.flush_encrypted()
    }

    fn deadline(&self) -> Option<Instant> {
        if !self.connected {
            Some(self.last_activity + CONNECT_TIMEOUT)
        } else if self.keepalive.is_zero() {
            None
        } else {
            Some(self.last_activity + self.keepalive + self.keepalive / 2)
        }
    }

    fn expired(&self, now: Instant) -> bool {
        self.deadline().is_some_and(|deadline| now > deadline)
    }

    // Only these clients can make progress without a socket event or a
    // direct delivery. Tokens include a generation and are never reused in this worker.
    fn needs_worker_wake(&self) -> bool {
        self.persistent_id.is_some()
            || !self.pending_acks.is_empty()
            || !self.pending_pubrec.is_empty()
            || !self.pending_qos2.is_empty()
            || self.read_eof
            || self.close_when_flushed
    }

    fn track_wake(&mut self, token: usize, waiting: &mut Vec<usize>) {
        if !self.wake_tracked && self.needs_worker_wake() {
            waiting.push(token);
            self.wake_tracked = true;
        }
    }

    fn finished_after_eof(&self) -> bool {
        #[cfg(feature = "security-preparation")]
        if self.auth_pending.is_some() {
            return false;
        }
        (self.read_eof || self.close_when_flushed)
            && !self.buffered_work
            && self.pauses.is_empty()
            && self.pending_acks.is_empty()
            && self.pending_qos2.is_empty()
            && self.pending_pubrec.is_empty()
            && self.written == self.output.len()
            && !self.stream.pending_encrypted()
    }

    fn flush_ready_acks(&mut self) -> io::Result<()> {
        while let Some(ack) = self.pending_acks.front() {
            if ack.completion.outstanding.load(Ordering::Acquire) != 0 {
                break;
            }
            if ack.completion.rejected() {
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "QoS 1 delivery was not accepted",
                ));
            }
            let ack = self.pending_acks.pop_front().unwrap();
            if ack.group.is_empty() {
                self.queue_puback(ack.packet_id)?;
            } else {
                let accepted = ack.completion.accepted.load(Ordering::Relaxed);
                for (index, packet_id) in ack.group.into_iter().enumerate() {
                    if accepted & (1u64 << index) == 0 {
                        return Err(io::Error::new(
                            io::ErrorKind::BrokenPipe,
                            "QoS 1 delivery was not accepted",
                        ));
                    }
                    self.queue_puback(packet_id)?;
                }
            }
        }
        Ok(())
    }

    fn queue_puback(&mut self, packet_id: u16) -> io::Result<()> {
        self.queue(&[0x40, 2, packet_id.to_be_bytes()[0], packet_id.to_be_bytes()[1]])?;
        self.incoming_ids.remove(packet_id);
        Ok(())
    }

    fn deliver(&mut self, delivery: Delivery, metrics: &pressure::Metrics) -> io::Result<()> {
        let size = delivery.queue_size();
        let output = self.output.len() - self.written;
        let available = MAX_CLIENT_OUTPUT.saturating_sub(output);
        while self.pending.len() >= MAX_PENDING_DELIVERIES || size + self.pending_bytes > available {
            if size <= available {
                if let Some((_, old)) = self.pending.best_effort.pop_front() {
                    self.pending_bytes -= old.queue_size();
                    metrics.output_drops.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
            }
            if delivery.qos == 0 {
                metrics.output_drops.fetch_add(1, Ordering::Relaxed);
                return Ok(());
            }
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "client delivery limit",
            ));
        }
        // Never bypass a queued message, even for QoS 0.
        if self.pending.is_empty() && (delivery.qos > 0 || output < MAX_CLIENT_OUTPUT / 8)
            && (delivery.qos == 0 || self.inflight.len() < usize::from(self.v5_receive_maximum))
        {
            return self.encode_delivery(&delivery);
        }
        self.pending_bytes += size;
        self.pending.push(delivery);
        if self.pending.len() > metrics.max_pending.load(Ordering::Relaxed) {
            metrics
                .max_pending
                .fetch_max(self.pending.len(), Ordering::Relaxed);
        }
        Ok(())
    }

    fn drain_pending(&mut self) -> io::Result<()> {
        while self.output.len() - self.written < MAX_CLIENT_OUTPUT / 8 {
            let queue = self.pending.oldest();
            let Some((_, delivery)) = queue.front() else { break };
            if delivery.qos > 0 && self.inflight.len() >= usize::from(self.v5_receive_maximum) {
                break;
            }
            let (_, delivery) = queue.pop_front().unwrap();
            self.pending_bytes -= delivery.queue_size();
            self.encode_delivery(&delivery)?;
        }
        Ok(())
    }

    fn encode_delivery(&mut self, delivery: &Delivery) -> io::Result<()> {
        let packet_id = if delivery.qos > 0 {
            let id = self
                .inflight
                .reserve(self.next_id, delivery.qos)
                .expect("receive window has room");
            self.next_id = if id == u16::MAX { 1 } else { id + 1 };
            Some(id)
        } else {
            None
        };
        let flags = 0x30 | (delivery.qos << 1) | u8::from(delivery.retain);
        if let Some(v5) = delivery.meta.v5() {
            self.queue_publish_with_expiry(
                flags,
                &delivery.topic,
                packet_id,
                &delivery.payload,
                v5.expiry,
                v5.sub_id,
                v5.props.as_deref(),
            )?;
        } else {
            self.queue_publish(flags, &delivery.topic, packet_id, &delivery.payload)?;
        }
        self.encoded += u64::from(delivery.qos == 0);
        Ok(())
    }
}

#[cfg(feature = "security-preparation")]
impl Drop for Client {
    fn drop(&mut self) {
        use zeroize::Zeroize;
        self.input.zeroize();
    }
}

