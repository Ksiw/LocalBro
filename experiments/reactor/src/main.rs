mod masks;
mod pressure;
#[allow(dead_code)]
mod qos2;
mod retained;
mod routes;
#[cfg(feature = "security-preparation")]
#[allow(dead_code)]
mod security;
mod transport;

use mio::net::TcpStream;
use mio::{Events, Interest, Poll, Token, Waker};
use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const WAKE: Token = Token(0);
const MAX_INPUT_BUFFER: usize = 16 * 1024 * 1024 + 5;
const READ_SLICE: usize = 64 * 1024;
const MAX_CLIENT_OUTPUT: usize = 4 * 1024 * 1024;
const MAX_PENDING_DELIVERIES: usize = 65_535;
const WORK_QUEUE_CAPACITY: usize = 64;
const MAX_BATCH_DELIVERIES: usize = 8192;
const MAX_SESSION_BYTES: usize = 4 * 1024 * 1024;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Protocol {
    V311,
    V5,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct ClientId {
    worker: usize,
    token: usize,
}

#[derive(Clone)]
struct Subscription {
    client: ClientId,
    qos: u8,
    #[cfg(feature = "security-preparation")]
    principal: Option<Arc<str>>,
    persistent_id: Option<Arc<str>>,
}

#[derive(Clone)]
struct StoredMessage {
    qos: u8,
    topic: Arc<str>,
    payload: Arc<[u8]>,
    retain: bool,
}

impl StoredMessage {
    fn size(&self) -> usize {
        9 + self.topic.len() + self.payload.len()
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct Qos2Target {
    session_id: Option<Arc<str>>,
    session_generation: u64,
    transient: Option<ClientId>,
    qos: u8,
}

struct Session {
    generation: u64,
    #[cfg(feature = "security-preparation")]
    principal: Option<Arc<str>>,
    #[cfg(feature = "security-preparation")]
    auth_generation: u64,
    subscriptions: HashMap<Arc<str>, u8>,
    incoming_qos2: qos2::Incoming<Qos2Target>,
    pending: VecDeque<StoredMessage>,
    inflight: VecDeque<(u16, StoredMessage)>,
    active_ids: HashSet<u16>,
    await_pubcomp: HashSet<u16>,
    next_id: u16,
    bytes: usize,
}

impl Default for Session {
    fn default() -> Self {
        Self {
            generation: 0,
            #[cfg(feature = "security-preparation")]
            principal: None,
            #[cfg(feature = "security-preparation")]
            auth_generation: 0,
            subscriptions: HashMap::new(),
            incoming_qos2: qos2::Incoming::new(MAX_SESSION_BYTES, MAX_PENDING_DELIVERIES),
            pending: VecDeque::new(),
            inflight: VecDeque::new(),
            active_ids: HashSet::new(),
            await_pubcomp: HashSet::new(),
            next_id: 1,
            bytes: 0,
        }
    }
}

impl Session {
    fn enqueue(&mut self, message: StoredMessage) -> io::Result<()> {
        let size = message.size();
        if self.bytes.saturating_add(size) > MAX_SESSION_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "persistent session queue limit",
            ));
        }
        self.bytes += size;
        self.pending.push_back(message);
        Ok(())
    }

    fn acknowledge(&mut self, packet_id: u16) {
        if let Some(position) = self.inflight.iter().position(|(id, _)| *id == packet_id) {
            let (_, message) = self.inflight.remove(position).unwrap();
            self.bytes -= message.size();
            self.active_ids.remove(&packet_id);
            self.await_pubcomp.remove(&packet_id);
        }
    }
}

struct Delivery {
    token: usize,
    topic: Arc<str>,
    payload: Arc<[u8]>,
    qos: u8,
    retain: bool,
    completion: Option<Arc<PublishCompletion>>,
}

#[derive(Debug)]
struct PublishCompletion {
    outstanding: AtomicUsize,
    failed: AtomicBool,
    source_worker: AtomicUsize,
}

impl PublishCompletion {
    fn new(source_worker: usize) -> Self {
        Self {
            outstanding: AtomicUsize::new(1),
            failed: AtomicBool::new(false),
            source_worker: AtomicUsize::new(source_worker),
        }
    }

    fn add_delivery(&self) {
        self.outstanding.fetch_add(1, Ordering::Relaxed);
    }

    fn complete(&self, accepted: bool) -> bool {
        if !accepted {
            self.failed.store(true, Ordering::Release);
        }
        self.outstanding.fetch_sub(1, Ordering::AcqRel) == 1
    }
}

struct PendingAck {
    packet_id: u16,
    completion: Arc<PublishCompletion>,
}

#[derive(Clone)]
struct RetainedMessage {
    payload: Arc<[u8]>,
    qos: u8,
}

#[derive(Default)]
struct RouterState {
    subscriptions: HashMap<Arc<str>, Vec<Subscription>>,
    retained: HashMap<String, RetainedMessage>,
    retained_generation: u64,
    connections: HashMap<String, ClientId>,
    #[cfg(feature = "security-preparation")]
    principals: HashMap<String, (Option<Arc<str>>, u64)>,
    sessions: HashMap<Arc<str>, Session>,
    wildcard_filters: usize,
    next_session_generation: u64,
}

enum Work {
    Shutdown,
    Connect(std::net::TcpStream, transport::TransportMode),
    Deliver(Vec<Delivery>),
    Disconnect(usize),
    #[cfg(feature = "security-preparation")]
    AuthCompleted(security::AuthCompletion),
}

struct WorkerHandle {
    depth: AtomicUsize,
    sender: mpsc::SyncSender<Work>,
    wake: Arc<Waker>,
}

struct Shared {
    routes: Option<routes::Routes>,
    router: Mutex<RouterState>,
    workers: Vec<WorkerHandle>,
    metrics: pressure::Metrics,
    overload_disconnects: AtomicU64,
    experimental_qos2: bool,
    experimental_mqtt5: bool,
    #[cfg(feature = "security-preparation")]
    auth: Option<Arc<security::AuthSystem>>,
}

#[cfg(feature = "security-preparation")]
struct PendingConnect {
    ticket: security::AuthTicket,
    client_id: String,
    clean: bool,
    keepalive: Duration,
}

struct Client {
    timing: routes::Timing,
    stream: transport::Transport,
    input: Vec<u8>,
    output: Vec<u8>,
    written: usize,
    received: u64,
    encoded: u64,
    written_total: u64,
    connected: bool,
    protocol: Protocol,
    v5_receive_maximum: u16,
    read_eof: bool,
    slow: bool,
    needs_subscriber_acks: bool,
    pauses: Vec<pressure::Pause>,
    close_when_flushed: bool,
    #[cfg(feature = "security-preparation")]
    auth_pending: Option<PendingConnect>,
    #[cfg(feature = "security-preparation")]
    principal: Option<Arc<str>>,
    #[cfg(feature = "security-preparation")]
    auth_generation: u64,
    client_id: Option<String>,
    persistent_id: Option<Arc<str>>,
    replay: VecDeque<u16>,
    keepalive: Duration,
    last_activity: Instant,
    subscriptions: HashSet<String>,
    pending: VecDeque<Delivery>,
    pending_bytes: usize,
    inflight: HashSet<u16>,
    incoming_ids: HashSet<u16>,
    incoming_qos2: qos2::Incoming<Qos2Target>,
    pending_acks: VecDeque<PendingAck>,
    pending_qos2: VecDeque<u16>,
    pending_pubrec: VecDeque<u16>,
    clean_qos2: HashSet<u16>,
    clean_await_pubcomp: HashSet<u16>,
    next_id: u16,
}

impl Client {
    fn new(stream: transport::Transport) -> Self {
        Self {
            stream,
            timing: routes::Timing::default(),
            input: Vec::with_capacity(16 * 1024),
            output: Vec::with_capacity(64 * 1024),
            written: 0,
            received: 0,
            encoded: 0,
            written_total: 0,
            connected: false,
            protocol: Protocol::V311,
            v5_receive_maximum: u16::MAX,
            read_eof: false,
            slow: false,
            needs_subscriber_acks: false,
            pauses: Vec::new(),
            close_when_flushed: false,
            #[cfg(feature = "security-preparation")]
            auth_pending: None,
            #[cfg(feature = "security-preparation")]
            principal: None,
            #[cfg(feature = "security-preparation")]
            auth_generation: 0,
            client_id: None,
            persistent_id: None,
            replay: VecDeque::new(),
            keepalive: Duration::ZERO,
            last_activity: Instant::now(),
            subscriptions: HashSet::new(),
            pending: VecDeque::new(),
            pending_bytes: 0,
            inflight: HashSet::new(),
            incoming_ids: HashSet::new(),
            incoming_qos2: qos2::Incoming::new(MAX_SESSION_BYTES, MAX_PENDING_DELIVERIES),
            pending_acks: VecDeque::new(),
            pending_qos2: VecDeque::new(),
            pending_pubrec: VecDeque::new(),
            clean_qos2: HashSet::new(),
            clean_await_pubcomp: HashSet::new(),
            next_id: 1,
        }
    }

    fn queue(&mut self, bytes: &[u8]) -> io::Result<()> {
        if self.written == self.output.len() {
            self.output.clear();
            self.written = 0;
        }
        if self
            .output
            .len()
            .saturating_sub(self.written)
            .saturating_add(bytes.len())
            > MAX_CLIENT_OUTPUT
        {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "client output limit",
            ));
        }
        if self.output.len().saturating_add(bytes.len()) > MAX_CLIENT_OUTPUT && self.written > 0 {
            self.output.drain(..self.written);
            self.written = 0;
        }
        self.output.extend_from_slice(bytes);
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
        let len = 2 + message.topic.len() + 2 + message.payload.len();
        let mut header = Vec::with_capacity(10 + message.topic.len());
        header.push(
            0x30 | (message.qos << 1) | if dup { 0x08 } else { 0 } | u8::from(message.retain),
        );
        encode_length(len, &mut header);
        header.extend_from_slice(&(message.topic.len() as u16).to_be_bytes());
        header.extend_from_slice(message.topic.as_bytes());
        header.extend_from_slice(&packet_id.to_be_bytes());
        self.queue(&header)?;
        self.queue(&message.payload)
    }

    fn flush(&mut self) -> io::Result<()> {
        while self.written < self.output.len() {
            match self.stream.write(&self.output[self.written..]) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(n) => {
                    self.written += n;
                    self.written_total += n as u64;
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => return Err(e),
            }
        }
        if self.written == self.output.len() {
            self.output.clear();
            self.written = 0;
        }
        self.stream.flush_encrypted()?;
        Ok(())
    }

    fn expired(&self, now: Instant) -> bool {
        let idle = now.duration_since(self.last_activity);
        if !self.connected {
            idle > CONNECT_TIMEOUT
        } else {
            !self.keepalive.is_zero() && idle > self.keepalive + self.keepalive / 2
        }
    }

    fn finished_after_eof(&self) -> bool {
        #[cfg(feature = "security-preparation")]
        if self.auth_pending.is_some() {
            return false;
        }
        (self.read_eof || self.close_when_flushed)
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
            if ack.completion.failed.load(Ordering::Acquire) {
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "QoS 1 delivery was not accepted",
                ));
            }
            let packet_id = ack.packet_id;
            self.queue(&[0x40, 2, (packet_id >> 8) as u8, packet_id as u8])?;
            self.pending_acks.pop_front();
            self.incoming_ids.remove(&packet_id);
        }
        Ok(())
    }

    fn deliver(&mut self, delivery: Delivery, shared: &Shared) -> io::Result<()> {
        let size = 9usize
            .saturating_add(delivery.topic.len())
            .saturating_add(delivery.payload.len());
        if self.pending.len() >= MAX_PENDING_DELIVERIES
            || self
                .output
                .len()
                .saturating_sub(self.written)
                .saturating_add(self.pending_bytes)
                .saturating_add(size)
                > MAX_CLIENT_OUTPUT
        {
            if delivery.qos == 0 {
                shared.metrics.output_drops.fetch_add(1, Ordering::Relaxed);
                return Ok(());
            }
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "client delivery limit",
            ));
        }
        self.pending_bytes += size;
        self.pending.push_back(delivery);
        if self.pending.len() > shared.metrics.max_pending.load(Ordering::Relaxed) {
            shared
                .metrics
                .max_pending
                .fetch_max(self.pending.len(), Ordering::Relaxed);
        }
        self.drain_pending()
    }

    fn drain_pending(&mut self) -> io::Result<()> {
        while let Some(delivery) = self.pending.front() {
            if delivery.qos > 0 && self.inflight.len() >= usize::from(self.v5_receive_maximum) {
                break;
            }
            let delivery = self.pending.pop_front().unwrap();
            self.pending_bytes -= 9 + delivery.topic.len() + delivery.payload.len();
            let packet_id = if delivery.qos > 0 {
                while self.inflight.contains(&self.next_id) {
                    self.next_id = if self.next_id == u16::MAX {
                        1
                    } else {
                        self.next_id + 1
                    };
                }
                let id = self.next_id;
                self.inflight.insert(id);
                if delivery.qos == 2 {
                    self.clean_qos2.insert(id);
                }
                self.next_id = if id == u16::MAX { 1 } else { id + 1 };
                Some(id)
            } else {
                None
            };
            let len = 2
                + delivery.topic.len()
                + usize::from(packet_id.is_some()) * 2
                + usize::from(self.protocol == Protocol::V5)
                + delivery.payload.len();
            let mut header = Vec::with_capacity(10 + delivery.topic.len());
            header.push(0x30 | (delivery.qos << 1) | u8::from(delivery.retain));
            encode_length(len, &mut header);
            header.extend_from_slice(&(delivery.topic.len() as u16).to_be_bytes());
            header.extend_from_slice(delivery.topic.as_bytes());
            if let Some(id) = packet_id {
                header.extend_from_slice(&id.to_be_bytes());
            }
            if self.protocol == Protocol::V5 {
                header.push(0);
            }
            self.queue(&header)?;
            self.queue(&delivery.payload)?;
            self.encoded += u64::from(delivery.qos == 0);
        }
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

fn pump_persistent(client: &mut Client, id: ClientId, shared: &Shared) -> io::Result<()> {
    let Some(session_id) = client.persistent_id.clone() else {
        return Ok(());
    };
    let mut router = shared.router.lock().unwrap();
    if router.connections.get(session_id.as_ref()) != Some(&id) {
        return Err(io::Error::new(
            io::ErrorKind::ConnectionAborted,
            "session taken over",
        ));
    }
    let Some(session) = router.sessions.get_mut(session_id.as_ref()) else {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "persistent session missing",
        ));
    };
    while let Some(&packet_id) = client.replay.front() {
        let Some((_, message)) = session.inflight.iter().find(|(id, _)| *id == packet_id) else {
            client.replay.pop_front();
            continue;
        };
        if session.await_pubcomp.contains(&packet_id) {
            client.queue(&[0x62, 2, (packet_id >> 8) as u8, packet_id as u8])?;
        } else {
            if !client.can_queue_stored(message) {
                return Ok(());
            }
            client.queue_stored(message, packet_id, true)?;
        }
        client.replay.pop_front();
    }
    while let Some(message) = session.pending.front() {
        if session.active_ids.len() == u16::MAX as usize || !client.can_queue_stored(message) {
            break;
        }
        while session.active_ids.contains(&session.next_id) {
            session.next_id = if session.next_id == u16::MAX {
                1
            } else {
                session.next_id + 1
            };
        }
        let packet_id = session.next_id;
        client.queue_stored(message, packet_id, false)?;
        let message = session.pending.pop_front().unwrap();
        session.active_ids.insert(packet_id);
        session.inflight.push_back((packet_id, message));
        session.next_id = if packet_id == u16::MAX {
            1
        } else {
            packet_id + 1
        };
    }
    Ok(())
}

fn drive_client(client: &mut Client, id: ClientId, shared: &Shared) -> io::Result<()> {
    client.flush_ready_acks()?;
    if !client.pending_pubrec.is_empty() || !client.pending_qos2.is_empty() {
        drive_pending_qos2(client, id, shared)?;
    }
    client.flush()?;
    if client.persistent_id.is_some() {
        pump_persistent(client, id, shared)?;
        client.flush()?;
    }
    Ok(())
}

fn encode_length(mut value: usize, out: &mut Vec<u8>) {
    loop {
        let mut byte = (value % 128) as u8;
        value /= 128;
        if value != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if value == 0 {
            break;
        }
    }
}

fn frame(data: &[u8]) -> io::Result<Option<(usize, usize)>> {
    if data.len() < 2 {
        return Ok(None);
    }
    let mut length = 0usize;
    let mut multiplier = 1usize;
    for i in 1..=4 {
        let Some(&byte) = data.get(i) else {
            return Ok(None);
        };
        length += usize::from(byte & 127) * multiplier;
        if byte & 128 == 0 {
            let start = i + 1;
            if length > 16 * 1024 * 1024 {
                return Err(io::ErrorKind::InvalidData.into());
            }
            return Ok((data.len() >= start + length).then_some((start, start + length)));
        }
        multiplier *= 128;
    }
    Err(io::ErrorKind::InvalidData.into())
}

fn str_at<'a>(data: &'a [u8], pos: &mut usize) -> io::Result<&'a str> {
    if *pos + 2 > data.len() {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let len = u16::from_be_bytes([data[*pos], data[*pos + 1]]) as usize;
    *pos += 2;
    let end = pos.checked_add(len).ok_or(io::ErrorKind::InvalidData)?;
    let bytes = data.get(*pos..end).ok_or(io::ErrorKind::InvalidData)?;
    let text = std::str::from_utf8(bytes).map_err(|_| io::ErrorKind::InvalidData)?;
    *pos = end;
    Ok(text)
}

fn varint_at(data: &[u8], pos: &mut usize) -> io::Result<usize> {
    let mut value = 0usize;
    let mut multiplier = 1usize;
    for index in 0..4 {
        let byte = *data.get(*pos).ok_or(io::ErrorKind::InvalidData)?;
        *pos += 1;
        value += usize::from(byte & 0x7f) * multiplier;
        if byte & 0x80 == 0 {
            if index > 0 && byte == 0 {
                return Err(io::ErrorKind::InvalidData.into());
            }
            return Ok(value);
        }
        multiplier *= 128;
    }
    Err(io::ErrorKind::InvalidData.into())
}

/// Only CONNECT properties whose semantics are fully met by this QoS 0/1 clean
/// subset are accepted. All others are rejected before session creation.
fn v5_connect_properties(data: &[u8], pos: &mut usize) -> io::Result<u16> {
    let length = varint_at(data, pos)?;
    let end = pos
        .checked_add(length)
        .filter(|&end| end <= data.len())
        .ok_or(io::ErrorKind::InvalidData)?;
    let mut seen = HashSet::new();
    let mut receive_maximum = u16::MAX;
    while *pos < end {
        let id = varint_at(&data[..end], pos)?;
        if !seen.insert(id) {
            return Err(io::ErrorKind::InvalidData.into());
        }
        match id {
            // Applies to outbound QoS 1 in-flight messages.
            0x21 => {
                let bytes = data
                    .get(*pos..*pos + 2)
                    .filter(|_| *pos + 2 <= end)
                    .ok_or(io::ErrorKind::InvalidData)?;
                receive_maximum = u16::from_be_bytes([bytes[0], bytes[1]]);
                if receive_maximum == 0 {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                *pos += 2;
            }
            // Topic Alias Maximum: this subset never sends topic aliases.
            0x22 => {
                if *pos + 2 > end {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                *pos += 2;
            }
            // Session Expiry: only zero is supported.
            0x11 => {
                let bytes = data
                    .get(*pos..*pos + 4)
                    .filter(|_| *pos + 4 <= end)
                    .ok_or(io::ErrorKind::InvalidData)?;
                if bytes != [0, 0, 0, 0] {
                    return Err(io::ErrorKind::Unsupported.into());
                }
                *pos += 4;
            }
            // We never send optional problem/response information.
            0x17 | 0x19 => {
                let value = *data
                    .get(*pos)
                    .filter(|_| *pos < end)
                    .ok_or(io::ErrorKind::InvalidData)?;
                if value > 1 {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                *pos += 1;
            }
            _ => return Err(io::ErrorKind::Unsupported.into()),
        }
    }
    Ok(receive_maximum)
}

fn bytes_at<'a>(data: &'a [u8], pos: &mut usize) -> io::Result<&'a [u8]> {
    if *pos + 2 > data.len() {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let len = u16::from_be_bytes([data[*pos], data[*pos + 1]]) as usize;
    *pos += 2;
    let end = pos.checked_add(len).ok_or(io::ErrorKind::InvalidData)?;
    let bytes = data.get(*pos..end).ok_or(io::ErrorKind::InvalidData)?;
    *pos = end;
    Ok(bytes)
}

fn string_at(data: &[u8], pos: &mut usize) -> io::Result<String> {
    Ok(str_at(data, pos)?.to_string())
}

fn valid_filter(filter: &str) -> bool {
    if filter.is_empty() || filter.contains('\0') {
        return false;
    }
    let mut levels = filter.split('/').peekable();
    while let Some(level) = levels.next() {
        if level.contains('#') && (level != "#" || levels.peek().is_some()) {
            return false;
        }
        if level.contains('+') && level != "+" {
            return false;
        }
    }
    true
}

fn matches_filter(filter: &str, topic: &str) -> bool {
    if topic.starts_with('$') && matches!(filter.as_bytes().first(), Some(b'#' | b'+')) {
        return false;
    }
    let mut levels = topic.split('/');
    for part in filter.split('/') {
        if part == "#" {
            return true;
        }
        let Some(level) = levels.next() else {
            return false;
        };
        if part != "+" && part != level {
            return false;
        }
    }
    levels.next().is_none()
}

fn schedule_delivery(
    sub: &Subscription,
    topic: &Arc<str>,
    payload: &Arc<[u8]>,
    qos: u8,
    retain: bool,
    batches: &mut [Vec<Delivery>],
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
    let batch = &mut batches[sub.client.worker];
    if batch.len() >= MAX_BATCH_DELIVERIES {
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
        completion.map(|completion| {
            completion.add_delivery();
            Arc::clone(completion)
        })
    } else {
        None
    };
    batch.push(Delivery {
        token: sub.client.token,
        topic: topic.clone(),
        payload: payload.clone(),
        qos: effective_qos,
        retain,
        completion,
    });
    Ok(())
}

fn route_to_subscriber(
    router: &mut RouterState,
    sub: &Subscription,
    source: ClientId,
    topic: &Arc<str>,
    payload: &Arc<[u8]>,
    qos: u8,
    retain: bool,
    batches: &mut [Vec<Delivery>],
    shared: &Shared,
    completion: Option<&Arc<PublishCompletion>>,
    wake_workers: &mut [bool],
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
                qos: qos.min(sub.qos),
                topic: Arc::clone(topic),
                payload: Arc::clone(payload),
                retain,
            })?;

            if let Some(active) = router.connections.get(session_id.as_ref()) {
                if *active != source {
                    wake_workers[active.worker] = true;
                }
            }
            return Ok(());
        }
        if router.connections.get(session_id.as_ref()) != Some(&sub.client) {
            return Ok(());
        }
    }
    schedule_delivery(
        sub, topic, payload, qos, retain, batches, shared, completion,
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

/// Route opt-in QoS 2 deliveries. Transient recipients report completion from
/// their worker; persistent session queues are updated while holding router.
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
    let topic: Arc<str> = Arc::from(message.topic.as_str());
    let payload: Arc<[u8]> = Arc::from(message.payload.as_slice());
    for target in incoming.pending_targets(packet_id) {
        if !incoming.claim(packet_id, &target) {
            continue;
        }
        if let Some(session_id) = &target.session_id {
            let result = match router.sessions.get_mut(session_id.as_ref()) {
                Some(session) if session.generation == target.session_generation => session
                    .enqueue(StoredMessage {
                        qos: target.qos,
                        topic: topic.clone(),
                        payload: payload.clone(),
                        retain: false,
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
                token: client.token,
                topic: topic.clone(),
                payload: payload.clone(),
                qos: target.qos,
                retain: false,
                completion: Some(completion.clone()),
            };
            match shared.workers[client.worker].enqueue(vec![delivery], &shared.metrics) {
                Ok(()) => {
                    incoming.register_receipt(packet_id, target, completion)?;
                }
                Err(_) => {
                    incoming.resolve(packet_id, &target, false)?;
                    return Err(io::Error::new(
                        io::ErrorKind::WouldBlock,
                        "QoS 2 recipient worker queue full",
                    ));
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
        client.queue(&[0x50, 2, (packet_id >> 8) as u8, packet_id as u8])?;
        client.pending_pubrec.pop_front();
    }
    while let Some(&packet_id) = client.pending_qos2.front() {
        if !poll_qos2(client, id, shared, packet_id, true)? {
            break;
        }
        client.queue(&[0x70, 2, (packet_id >> 8) as u8, packet_id as u8])?;
        client.pending_qos2.pop_front();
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

fn finish_connect(
    client: &mut Client,
    id: ClientId,
    shared: &Shared,
    client_id: String,
    clean: bool,
    keepalive: Duration,
) -> io::Result<()> {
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
            client.queue(&[0x20, 2, 0, 5])?;
            client.close_when_flushed = true;
            return Ok(());
        }
    }
    if let Some(previous) = router.connections.get(&client_id).copied() {
        let target = &shared.workers[previous.worker];
        target
            .sender
            .try_send(Work::Disconnect(previous.token))
            .map_err(|_| io::Error::new(io::ErrorKind::WouldBlock, "client takeover queue full"))?;
        target.wake.wake()?;
    }
    if clean {
        discard_session(&mut router, &client_id, shared);
    }
    let session_present = !clean && router.sessions.contains_key(client_id.as_str());
    if !clean {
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
        let session = router.sessions.get(session_id.as_ref()).unwrap();
        client.replay = session
            .inflight
            .iter()
            .map(|(packet_id, _)| *packet_id)
            .collect();
        let filters: Vec<_> = session.subscriptions.keys().cloned().collect();
        for filter in &filters {
            if let Some(subs) = router.subscriptions.get_mut(filter) {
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
    router.connections.insert(client_id.clone(), id);
    #[cfg(feature = "security-preparation")]
    if shared.auth.is_some() {
        router.principals.insert(
            client_id.clone(),
            (client.principal.clone(), client.auth_generation),
        );
    }
    drop(router);
    client.client_id = Some(client_id);
    client.connected = true;
    client.keepalive = keepalive;
    client.last_activity = Instant::now();
    if client.protocol == Protocol::V5 {
        // Maximum QoS = 1; this subset rejects unsupported properties.
        client.queue(&[0x20, 5, 0, 0, 2, 0x24, 1])?;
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

fn handle_packet(
    client: &mut Client,
    id: ClientId,
    header: u8,
    body: &[u8],
    shared: &Shared,
    batches: &mut [Vec<Delivery>],
    wake_workers: &mut [bool],
) -> io::Result<()> {
    let packet_type = header >> 4;
    if !client.connected && packet_type != 1 {
        return Err(io::ErrorKind::InvalidData.into());
    }
    match packet_type {
        1 => {
            if client.connected || header != 0x10 || body.len() < 10 || &body[..6] != b"\0\x04MQTT"
            {
                return Err(io::ErrorKind::InvalidData.into());
            }
            client.protocol = match body[6] {
                4 => Protocol::V311,
                5 if shared.experimental_mqtt5 => Protocol::V5,
                _ => return Err(io::ErrorKind::InvalidData.into()),
            };
            let flags = body[7];
            // Will is not implemented; validate reserved bits and password flag.
            if flags & 0x3d != 0 || (flags & 0x40 != 0 && flags & 0x80 == 0) {
                return Err(io::ErrorKind::InvalidData.into());
            }
            let mut pos = 10;
            if client.protocol == Protocol::V5 {
                // Nonzero properties and any credential/will/session options are
                // rejected rather than silently misinterpreted.
                if flags != 2 {
                    return reject_v5(client, 0x83, true);
                }
                #[cfg(feature = "security-preparation")]
                if shared.auth.is_some() {
                    return reject_v5(client, 0x83, true);
                }
                client.v5_receive_maximum = match v5_connect_properties(body, &mut pos) {
                    Ok(maximum) => maximum,
                    Err(error) => {
                        return reject_v5(
                            client,
                            if error.kind() == io::ErrorKind::Unsupported {
                                0x83
                            } else {
                                0x81
                            },
                            true,
                        )
                    }
                };
            }
            let mut client_id = string_at(body, &mut pos)?;
            if client_id.contains('\0') {
                return Err(io::ErrorKind::InvalidData.into());
            }
            let username = if flags & 0x80 != 0 {
                Some(string_at(body, &mut pos)?)
            } else {
                None
            };
            let password = if flags & 0x40 != 0 {
                Some(bytes_at(body, &mut pos)?)
            } else {
                None
            };
            if pos != body.len() {
                return Err(io::ErrorKind::InvalidData.into());
            }
            let clean = flags & 2 != 0;
            if client_id.is_empty() && client.protocol == Protocol::V5 {
                return reject_v5(client, 0x85, true);
            }
            if client_id.is_empty() && !clean {
                client.queue(&[0x20, 2, 0, 2])?;
                client.close_when_flushed = true;
                return Ok(());
            }
            if client_id.is_empty() {
                client_id = format!("\0{}:{}", id.worker, id.token);
            }
            let keepalive = Duration::from_secs(u64::from(u16::from_be_bytes([body[8], body[9]])));
            #[cfg(feature = "security-preparation")]
            if let Some(auth) = &shared.auth {
                let ticket = auth.ticket(id)?;
                let remote = client.stream.socket.peer_addr()?.ip();
                let request = security::AuthRequest {
                    ticket,
                    remote,
                    username,
                    password: password.map(|bytes| zeroize::Zeroizing::new(bytes.to_vec())),
                };
                let reply = shared.workers[id.worker].sender.clone();
                let wake = Arc::clone(&shared.workers[id.worker].wake);
                client.auth_pending = Some(PendingConnect {
                    ticket,
                    client_id,
                    clean,
                    keepalive,
                });
                if auth
                    .pool
                    .submit(
                        request,
                        Box::new(move |result| {
                            let _ = wake.wake();
                            if reply.send(Work::AuthCompleted(result)).is_ok() {
                                let _ = wake.wake();
                            }
                        }),
                    )
                    .is_err()
                {
                    client.auth_pending = None;
                    client.queue(&[0x20, 2, 0, 3])?;
                    client.close_when_flushed = true;
                }
                return Ok(());
            }
            let _ = (username, password);
            finish_connect(client, id, shared, client_id, clean, keepalive)?;
        }
        3 => {
            let qos = (header >> 1) & 3;
            if client.protocol == Protocol::V5 && qos == 2 {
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
            if topic.is_empty() || topic.contains(['#', '+', '\0']) {
                return Err(io::ErrorKind::InvalidData.into());
            }
            if client.protocol == Protocol::V5 && qos == 0 {
                let property_length = *body.get(pos).ok_or(io::ErrorKind::InvalidData)?;
                pos += 1;
                if property_length != 0 {
                    return reject_v5(client, 0x83, false);
                }
            }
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
                if packet_id == 0 || client.incoming_ids.contains(&packet_id) {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                let message = qos2::Message {
                    topic: topic.to_owned(),
                    payload: body[pos..].to_vec(),
                    retain: header & 1 != 0,
                };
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
                let mut matching: HashMap<ClientId, Subscription> = HashMap::new();
                if !exists {
                    for (filter, subscriptions) in &router.subscriptions {
                        if !matches_filter(filter, topic) {
                            continue;
                        }
                        for sub in subscriptions {
                            #[cfg(feature = "security-preparation")]
                            if shared.auth.as_ref().is_some_and(|auth| {
                                !auth.authorize_subscribe(sub.principal.as_deref(), topic)
                            }) {
                                continue;
                            }
                            matching
                                .entry(sub.client)
                                .and_modify(|current| current.qos = current.qos.max(sub.qos))
                                .or_insert_with(|| sub.clone());
                            if matching.len() > MAX_PENDING_DELIVERIES {
                                return Err(io::Error::new(
                                    io::ErrorKind::OutOfMemory,
                                    "QoS 2 recipient limit",
                                ));
                            }
                        }
                    }
                }
                let targets: HashSet<_> = matching
                    .into_values()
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
                            })
                        } else {
                            Ok(Qos2Target {
                                session_id: None,
                                session_generation: 0,
                                transient: Some(sub.client),
                                qos: sub.qos,
                            })
                        }
                    })
                    .collect::<io::Result<_>>()?;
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
                        router.retained.insert(
                            topic.to_owned(),
                            RetainedMessage {
                                payload: Arc::from(&body[pos..]),
                                qos: 2,
                            },
                        );
                    }
                }
                drop(router);
                if client.pending_pubrec.len() >= MAX_PENDING_DELIVERIES {
                    return Err(io::Error::new(
                        io::ErrorKind::OutOfMemory,
                        "QoS 2 response queue limit",
                    ));
                }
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
            if client.protocol == Protocol::V5 && qos == 1 {
                let property_length = *body.get(pos).ok_or(io::ErrorKind::InvalidData)?;
                pos += 1;
                if property_length != 0 {
                    return reject_v5(client, 0x83, false);
                }
            }
            let completion = packet_id.map(|_| Arc::new(PublishCompletion::new(id.worker)));
            let payload: Arc<[u8]> = Arc::from(&body[pos..]);
            let fast = if let (0, Some(routes)) = (header & 1, &shared.routes) {
                routes.visit(topic, |name, sub| {
                    schedule_delivery(
                        sub,
                        name,
                        &payload,
                        qos,
                        false,
                        batches,
                        shared,
                        completion.as_ref(),
                    )
                })?
            } else {
                false
            };
            if fast {
                client.timing.fast += 1;
            } else {
                let mut router = client.timing.acquire(&shared.router);
                if header & 1 != 0 {
                    router.retained_generation = router.retained_generation.wrapping_add(1);
                    if payload.is_empty() {
                        router.retained.remove(topic);
                    } else {
                        router.retained.insert(
                            topic.to_string(),
                            RetainedMessage {
                                payload: payload.clone(),
                                qos,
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
                                route_to_subscriber(
                                    &mut router,
                                    sub,
                                    id,
                                    &shared_topic,
                                    &payload,
                                    qos,
                                    false,
                                    batches,
                                    shared,
                                    completion.as_ref(),
                                    wake_workers,
                                )?;
                            }
                        } else {
                            for sub in subs {
                                schedule_delivery(
                                    sub,
                                    shared_topic,
                                    &payload,
                                    qos,
                                    false,
                                    batches,
                                    shared,
                                    completion.as_ref(),
                                )?;
                            }
                        }
                    }
                } else {
                    let shared_topic: Arc<str> = Arc::from(topic);
                    let mut matches: HashMap<ClientId, Subscription> = HashMap::new();
                    for (filter, subs) in &router.subscriptions {
                        if filter.as_ref() == topic
                            || (filter.contains(['+', '#']) && matches_filter(filter, topic))
                        {
                            for sub in subs {
                                matches
                                    .entry(sub.client)
                                    .and_modify(|value| value.qos = value.qos.max(sub.qos))
                                    .or_insert_with(|| sub.clone());
                            }
                        }
                    }
                    for sub in matches.values() {
                        route_to_subscriber(
                            &mut router,
                            sub,
                            id,
                            &shared_topic,
                            &payload,
                            qos,
                            false,
                            batches,
                            shared,
                            completion.as_ref(),
                            wake_workers,
                        )?;
                    }
                }
            }
            if let (Some(packet_id), Some(completion)) = (packet_id, completion) {
                client.pending_acks.push_back(PendingAck {
                    packet_id,
                    completion: Arc::clone(&completion),
                });
                completion.complete(true);
            }
        }
        4 if header == 0x40
            && (body.len() == 2 || (client.protocol == Protocol::V5 && body.len() >= 3)) =>
        {
            if client.protocol == Protocol::V5 && body.len() >= 3 {
                if !matches!(
                    body[2],
                    0x00 | 0x10 | 0x80 | 0x83 | 0x87 | 0x90 | 0x91 | 0x97 | 0x99
                ) {
                    return reject_v5(client, 0x81, false);
                }
                if body.len() >= 4 {
                    let mut pos = 3;
                    let properties = match varint_at(body, &mut pos) {
                        Ok(value) => value,
                        Err(_) => return reject_v5(client, 0x81, false),
                    };
                    if properties != 0 {
                        return reject_v5(client, 0x83, false);
                    }
                    if pos != body.len() {
                        return reject_v5(client, 0x81, false);
                    }
                }
            }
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
                    if session
                        .inflight
                        .iter()
                        .any(|(id, message)| *id == packet_id && message.qos == 1)
                    {
                        session.acknowledge(packet_id);
                    }
                }
            } else if !client.clean_qos2.contains(&packet_id) {
                client.inflight.remove(&packet_id);
                client.drain_pending()?;
            }
        }
        5 if header == 0x50 && body.len() == 2 && shared.experimental_qos2 => {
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
                if !session
                    .inflight
                    .iter()
                    .any(|(id, message)| *id == packet_id && message.qos == 2)
                {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                session.await_pubcomp.insert(packet_id);
            } else {
                if !client.clean_qos2.contains(&packet_id) {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                client.clean_await_pubcomp.insert(packet_id);
            }
            client.queue(&[0x62, 2, body[0], body[1]])?;
        }
        7 if header == 0x70 && body.len() == 2 && shared.experimental_qos2 => {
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
                if session.await_pubcomp.contains(&packet_id) {
                    session.acknowledge(packet_id);
                }
            } else if client.clean_await_pubcomp.remove(&packet_id) {
                client.clean_qos2.remove(&packet_id);
                client.inflight.remove(&packet_id);
                client.drain_pending()?;
            }
        }
        6 if header == 0x62 && body.len() == 2 && shared.experimental_qos2 => {
            let packet_id = u16::from_be_bytes([body[0], body[1]]);
            if packet_id == 0 {
                return Err(io::ErrorKind::InvalidData.into());
            }
            if poll_qos2(client, id, shared, packet_id, true)? {
                client.pending_qos2.retain(|&id| id != packet_id);
                client.queue(&[0x70, 2, body[0], body[1]])?;
            } else if !client.pending_qos2.contains(&packet_id) {
                client.pending_qos2.push_back(packet_id);
            }
        }
        8 if header == 0x82 && body.len() >= 5 => {
            let pid = [body[0], body[1]];
            if pid == [0, 0] {
                return Err(io::ErrorKind::InvalidData.into());
            }
            let mut pos = 2;
            if client.protocol == Protocol::V5 {
                let property_length = *body.get(pos).ok_or(io::ErrorKind::InvalidData)?;
                pos += 1;
                if property_length != 0 {
                    return reject_v5(client, 0x83, false);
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
                if client.protocol == Protocol::V5 {
                    if requested & 0xc0 != 0 || requested & 3 == 3 || (requested >> 4) & 3 == 3 {
                        return reject_v5(client, 0x81, false);
                    }
                    if requested & 0x3c != 0 {
                        granted.push(0x83);
                        continue;
                    }
                }
                let requested = if client.protocol == Protocol::V5 {
                    requested.min(1)
                } else {
                    requested
                };
                if !valid_filter(&topic)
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
                let mut router = shared.router.lock().unwrap();
                let is_new_filter = !router.subscriptions.contains_key(topic.as_str());
                let subs = router
                    .subscriptions
                    .entry(Arc::from(topic.as_str()))
                    .or_default();
                subs.retain(|sub| sub.client != id);
                subs.push(Subscription {
                    client: id,
                    qos: requested,
                    #[cfg(feature = "security-preparation")]
                    principal: client.principal.clone(),
                    persistent_id: client.persistent_id.clone(),
                });
                if is_new_filter && topic.contains(['#', '+']) {
                    router.wildcard_filters += 1;
                }
                if let Some(routes) = &shared.routes {
                    routes.update(&router, std::iter::once(topic.as_str()));
                }
                // Keep reading ACKs even after unsubscribe: sends may still be in flight.
                client.needs_subscriber_acks |= requested > 0;
                client.subscriptions.insert(topic.clone());
                let subscription = Subscription {
                    client: id,
                    qos: requested,
                    #[cfg(feature = "security-preparation")]
                    principal: client.principal.clone(),
                    persistent_id: client.persistent_id.clone(),
                };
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
                    session
                        .subscriptions
                        .insert(Arc::from(topic.as_str()), requested);
                }
                let retained: Vec<_> = router
                    .retained
                    .iter()
                    .filter(|(retained_topic, _)| matches_filter(&topic, retained_topic))
                    .map(|(retained_topic, message)| {
                        (
                            Arc::from(retained_topic.as_str()),
                            Arc::clone(&message.payload),
                            message.qos,
                        )
                    })
                    .collect();
                for (retained_topic, payload, qos) in retained {
                    route_to_subscriber(
                        &mut router,
                        &subscription,
                        id,
                        &retained_topic,
                        &payload,
                        qos,
                        true,
                        batches,
                        shared,
                        None,
                        wake_workers,
                    )?;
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
            if client.protocol == Protocol::V5 {
                let property_length = *body.get(pos).ok_or(io::ErrorKind::InvalidData)?;
                pos += 1;
                if property_length != 0 {
                    return reject_v5(client, 0x83, false);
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
                if let Some(list) = router.subscriptions.get_mut(topic.as_str()) {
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
        14 if header == 0xe0 && body.is_empty() => {
            return Err(io::ErrorKind::ConnectionAborted.into())
        }
        _ => return Err(io::ErrorKind::InvalidData.into()),
    }
    Ok(())
}

fn close_client(id: ClientId, client: &mut Client, poll: &Poll, shared: &Shared) {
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
    if let Some(client_id) = &client.client_id {
        if router.connections.get(client_id) == Some(&id) {
            router.connections.remove(client_id);
            #[cfg(feature = "security-preparation")]
            router.principals.remove(client_id);
        }
    }
    if client.persistent_id.is_some() {
        return;
    }
    for topic in &client.subscriptions {
        if let Some(list) = router.subscriptions.get_mut(topic.as_str()) {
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

fn process_buffered_input(client: &mut Client, id: ClientId, shared: &Shared) -> io::Result<()> {
    let mut batches: Vec<Vec<Delivery>> = (0..shared.workers.len()).map(|_| Vec::new()).collect();
    let mut wake_workers = vec![false; shared.workers.len()];
    let mut consumed = 0;
    let mut outcome = Ok(());
    loop {
        #[cfg(feature = "security-preparation")]
        if client.auth_pending.is_some() {
            break;
        }
        match frame(&client.input[consumed..]) {
            Ok(Some((start, end))) => {
                let header = client.input[consumed];
                let mut body = client.input[consumed + start..consumed + end].to_vec();
                let result = handle_packet(
                    client,
                    id,
                    header,
                    &body,
                    shared,
                    &mut batches,
                    &mut wake_workers,
                );
                if header == 0x10 {
                    #[cfg(feature = "security-preparation")]
                    {
                        use zeroize::Zeroize;
                        body.zeroize();
                        client.input[consumed..consumed + end].zeroize();
                    }
                    #[cfg(not(feature = "security-preparation"))]
                    {
                        body.fill(0);
                        client.input[consumed..consumed + end].fill(0);
                    }
                }
                if let Err(error) = result {
                    outcome = Err(error);
                    break;
                }
                client.received += u64::from(header & 0xf6 == 0x30);
                consumed += end;
                if client.close_when_flushed {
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
    if consumed > 0 {
        client.input.drain(..consumed);
        client.last_activity = Instant::now();
    }
    for (target, batch) in batches.into_iter().enumerate() {
        if batch.is_empty() {
            continue;
        }
        let required = batch.iter().any(|delivery| delivery.qos > 0);
        let count = batch.len() as u64;
        // Never suspend subscribers that may need to read acknowledgements.
        let can_pause = !required
            && !client.needs_subscriber_acks
            && client.persistent_id.is_none()
            && !client.close_when_flushed;
        let worker = &shared.workers[target];
        let slow_token = if can_pause {
            shared.metrics.blocked(target, &batch)
        } else {
            None
        };
        let mut pause = pressure::Pause {
            worker: target,
            slow_token,
            retry: Vec::new(),
        };
        if slow_token.is_some() {
            pause.retry = batch;
            client.pauses.push(pause);
            continue;
        }
        match worker.enqueue(batch, &shared.metrics) {
            Ok(()) => {
                if can_pause && worker.depth.load(Ordering::Acquire) >= WORK_QUEUE_CAPACITY / 2 {
                    client.pauses.push(pause);
                }
            }
            Err(mpsc::TrySendError::Full(Work::Deliver(batch))) if can_pause => {
                pause.retry = batch;
                client.pauses.push(pause);
            }
            Err(error) if required => {
                let work = match error {
                    mpsc::TrySendError::Full(work) | mpsc::TrySendError::Disconnected(work) => work,
                };
                if let Work::Deliver(batch) = work {
                    for delivery in batch {
                        if let Some(completion) = delivery.completion {
                            completion.complete(false);
                        } else if delivery.qos == 0 {
                            shared.metrics.channel_drops.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
                shared.overload_disconnects.fetch_add(1, Ordering::Relaxed);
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
    for (target, wake) in wake_workers.into_iter().enumerate() {
        if wake {
            let _ = shared.workers[target].wake.wake();
        }
    }
    outcome
}

fn worker(
    index: usize,
    mut poll: Poll,
    receiver: mpsc::Receiver<Work>,
    shared: Arc<Shared>,
) -> io::Result<()> {
    let mut events = Events::with_capacity(1024);
    let mut clients: HashMap<usize, Client> = HashMap::new();
    let mut next_token = 1usize;
    let mut buffer = vec![0u8; 64 * 1024];
    let mut paused = HashSet::<usize>::new();
    let mut last_keepalive_check = Instant::now();
    loop {
        // A paused socket may not get another edge. Re-arm it explicitly.
        let timeout = if paused.is_empty() { 500 } else { 1 };
        poll.poll(&mut events, Some(Duration::from_millis(timeout)))?;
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
                            match transport::Transport::new(stream, mode) {
                                Ok(transport) => {
                                    clients.insert(token, Client::new(transport));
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
                                        )
                                        .and_then(|()| {
                                            if client.close_when_flushed {
                                                Ok(())
                                            } else {
                                                process_buffered_input(
                                                    client,
                                                    completion.ticket.client,
                                                    &shared,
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
                                        let result =
                                            client.queue(&[0x20, 2, 0, 5]).and_then(|()| {
                                                client.close_when_flushed = true;
                                                client.flush()
                                            });
                                        failed = result.is_err();
                                    }
                                    if !client.pauses.is_empty() {
                                        paused.insert(token);
                                    }
                                    failed |= client.finished_after_eof();
                                }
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
                        Work::Deliver(deliveries) => {
                            shared.workers[index].depth.fetch_sub(1, Ordering::AcqRel);
                            let mut ready_workers = vec![false; shared.workers.len()];
                            for mut delivery in deliveries {
                                let token = delivery.token;
                                let completion = delivery.completion.take();
                                let accepted = if let Some(client) = clients.get_mut(&token) {
                                    client.deliver(delivery, &shared).is_ok()
                                } else {
                                    if delivery.qos == 0 {
                                        shared
                                            .metrics
                                            .missing_recipient
                                            .fetch_add(1, Ordering::Relaxed);
                                    }
                                    false
                                };
                                if let Some(completion) = completion {
                                    if completion.complete(accepted) {
                                        ready_workers
                                            [completion.source_worker.load(Ordering::Acquire)] =
                                            true;
                                    }
                                }
                                let failed = !accepted && clients.contains_key(&token);
                                if failed {
                                    shared.overload_disconnects.fetch_add(1, Ordering::Relaxed);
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
                            for (source, ready) in ready_workers.into_iter().enumerate() {
                                if ready && source != index {
                                    let _ = shared.workers[source].wake.wake();
                                }
                            }
                            let mut failed = Vec::new();
                            for (&token, client) in clients.iter_mut() {
                                shared.metrics.observe(
                                    ClientId {
                                        worker: index,
                                        token,
                                    },
                                    client,
                                );
                                if client
                                    .flush_ready_acks()
                                    .and_then(|()| client.flush())
                                    .is_err()
                                {
                                    failed.push(token);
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
                            }
                            for token in failed {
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
                    }
                    processed += 1;
                    if processed == WORK_QUEUE_CAPACITY {
                        shared.workers[index].wake.wake()?;
                        break;
                    }
                }
                let mut failed = Vec::new();
                for (&token, client) in &mut clients {
                    if drive_client(
                        client,
                        ClientId {
                            worker: index,
                            token,
                        },
                        &shared,
                    )
                    .is_err()
                        || client.finished_after_eof()
                    {
                        failed.push(token);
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
                }
                for token in failed {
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
            if (event.is_readable() || event.is_read_closed())
                && client.pauses.is_empty()
                && !dead
                && !client.read_eof
                && !client.close_when_flushed
            {
                loop {
                    let limit = READ_SLICE.saturating_sub(client.input.len());
                    let limit = if limit == 0 { READ_SLICE } else { limit };
                    match client.stream.read(&mut buffer[..limit]) {
                        Ok(0) => {
                            read_eof = true;
                            break;
                        }
                        Ok(n) => {
                            client.input.extend_from_slice(&buffer[..n]);
                            #[cfg(feature = "security-preparation")]
                            if !client.connected {
                                use zeroize::Zeroize;
                                buffer[..n].zeroize();
                            }
                            #[cfg(feature = "security-preparation")]
                            if client.auth_pending.is_some() && client.input.len() > 256 * 1024 {
                                dead = true;
                                break;
                            }
                            if client.input.len() > MAX_INPUT_BUFFER {
                                dead = true;
                                break;
                            }
                            if client.input.len() >= READ_SLICE {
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
                    )
                    .is_err()
                {
                    dead = true;
                }
            }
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
            if !dead && read_limited && client.pauses.is_empty() {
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
                .iter()
                .filter_map(|(&token, client)| client.expired(now).then_some(token))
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
            last_keepalive_check = now;
        }
    }
}

fn main() -> io::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    if args.len() > 5 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "usage: localbro-reactor-experiment [address] [workers] [retained_directory] [snapshot_interval_seconds]",
        ));
    }
    let address: SocketAddr = args
        .get(1)
        .map_or("0.0.0.0:22883", String::as_str)
        .parse()
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid address"))?;
    let count: usize = args
        .get(2)
        .map_or(Ok(4), |s| s.parse())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid worker count"))?;
    if count == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "worker count must be positive",
        ));
    }
    let snapshot = if let Some(directory) = args.get(3) {
        let interval = args
            .get(4)
            .map_or(Ok(600), |value| value.parse::<u64>())
            .map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidInput, "invalid snapshot interval")
            })?;
        if interval == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "snapshot interval must be positive",
            ));
        }
        let (snapshot, entries) = retained::Snapshot::open(std::path::Path::new(directory))?;
        Some((snapshot, entries, Duration::from_secs(interval)))
    } else {
        None
    };
    #[cfg(feature = "security-preparation")]
    let auth = security::AuthSystem::from_environment()?;
    #[cfg(not(feature = "security-preparation"))]
    if [
        "LOCALBRO_EXPERIMENTAL_AUTH",
        "LOCALBRO_AUTH_PASSWORDS",
        "LOCALBRO_AUTH_ACL",
        "LOCALBRO_AUTH_ALLOW_ANONYMOUS",
    ]
    .iter()
    .any(|name| std::env::var_os(name).is_some())
    {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "auth feature is not compiled",
        ));
    }
    #[cfg(feature = "security-preparation")]
    let tls_listener = security::listener_from_environment(auth.is_some())?;
    #[cfg(not(feature = "security-preparation"))]
    if [
        "LOCALBRO_EXPERIMENTAL_TLS_ANONYMOUS",
        "LOCALBRO_EXPERIMENTAL_TLS_AUTHENTICATED",
        "LOCALBRO_TLS_CERT",
        "LOCALBRO_TLS_KEY",
        "LOCALBRO_TLS_BIND",
        "LOCALBRO_TLS_CLIENT_CA",
        "LOCALBRO_TLS_REQUIRE_CLIENT_CERT",
    ]
    .iter()
    .any(|name| std::env::var_os(name).is_some())
    {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "TLS feature is not compiled",
        ));
    }
    let listener = TcpListener::bind(address)?;
    listener.set_nonblocking(true)?;
    let address = listener.local_addr()?;
    let stopping = Arc::new(AtomicBool::new(false));
    signal_hook::flag::register(signal_hook::consts::SIGINT, Arc::clone(&stopping))?;
    signal_hook::flag::register(signal_hook::consts::SIGTERM, Arc::clone(&stopping))?;
    let mut polls = Vec::with_capacity(count);
    let mut receivers = Vec::with_capacity(count);
    let mut workers = Vec::with_capacity(count);
    for _ in 0..count {
        let poll = Poll::new()?;
        let wake = Arc::new(Waker::new(poll.registry(), WAKE)?);
        let (sender, receiver) = mpsc::sync_channel(WORK_QUEUE_CAPACITY);
        polls.push(poll);
        receivers.push(receiver);
        workers.push(WorkerHandle {
            sender,
            wake,
            depth: AtomicUsize::new(0),
        });
    }
    let mut router = RouterState::default();
    let snapshot = snapshot.map(|(snapshot, entries, interval)| {
        router.retained = entries;
        (snapshot, interval)
    });
    let shared = Arc::new(Shared {
        routes: (std::env::var_os("LOCALBRO_ROUTER_MUTEX").is_none_or(|v| v != "1"))
            .then(routes::Routes::default),
        router: Mutex::new(router),
        workers,
        metrics: pressure::Metrics::default(),
        overload_disconnects: AtomicU64::new(0),
        experimental_qos2: std::env::var_os("LOCALBRO_EXPERIMENTAL_QOS2_INBOUND")
            .is_some_and(|value| value == "1"),
        experimental_mqtt5: std::env::var_os("LOCALBRO_EXPERIMENTAL_MQTT5")
            .is_some_and(|value| value == "1"),
        #[cfg(feature = "security-preparation")]
        auth,
    });
    let snapshot_thread =
        snapshot.map(|(snapshot, interval)| snapshot.run(Arc::clone(&shared), interval));
    {
        let shared = Arc::clone(&shared);
        thread::spawn(move || {
            let mut last = (0, 0);
            loop {
                thread::sleep(Duration::from_secs(1));
                let current = (
                    shared.metrics.output_drops.load(Ordering::Relaxed)
                        + shared.metrics.batch_drops.load(Ordering::Relaxed)
                        + shared.metrics.channel_drops.load(Ordering::Relaxed),
                    shared.overload_disconnects.load(Ordering::Relaxed),
                );
                if current != last {
                    eprintln!(
                        "overload: qos0_dropped={} disconnected={}",
                        current.0, current.1
                    );
                    last = current;
                }
            }
        });
    }
    let mut worker_threads = Vec::new();
    for (index, (poll, receiver)) in polls.into_iter().zip(receivers).enumerate() {
        let shared = Arc::clone(&shared);
        worker_threads.push(thread::spawn(move || {
            if let Err(error) = worker(index, poll, receiver, shared) {
                eprintln!("worker {index}: {error}");
            }
        }));
    }
    eprintln!("Experimental MQTT 3.1.1 reactor on {address}, {count} workers");
    #[cfg(feature = "security-preparation")]
    let tls_thread = tls_listener
        .map(|(listener, config)| -> io::Result<_> {
            let address = listener.local_addr()?;
            if shared.auth.is_some() {
                eprintln!("Experimental TLS listener on {address}; experimental authentication and ACL enabled");
            } else {
                eprintln!("Experimental TLS listener on {address}; anonymous, no authentication or ACL");
            }
            let shared = Arc::clone(&shared);
            let stopping = Arc::clone(&stopping);
            Ok(thread::spawn(move || {
                let mut next_worker = 0usize;
                while !stopping.load(Ordering::Relaxed) {
                    match listener.accept() {
                        Ok((stream, _)) => {
                            if stream.set_nonblocking(true).is_err()
                                || stream.set_nodelay(true).is_err()
                            {
                                continue;
                            }
                            let target = &shared.workers[next_worker % shared.workers.len()];
                            next_worker = next_worker.wrapping_add(1);
                            if target
                                .sender
                                .try_send(Work::Connect(
                                    stream,
                                    transport::TransportMode::Tls(Arc::clone(&config)),
                                ))
                                .is_ok()
                            {
                                let _ = target.wake.wake();
                            }
                        }
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(10))
                        }
                        Err(error) => eprintln!("TLS accept: {error}"),
                    }
                }
            }))
        })
        .transpose()?;
    let mut next_worker = 0usize;
    while !stopping.load(Ordering::Relaxed) {
        match listener.accept() {
            Ok((stream, _)) => {
                stream.set_nonblocking(true)?;
                stream.set_nodelay(true)?;
                let target = &shared.workers[next_worker % count];
                next_worker = next_worker.wrapping_add(1);
                if target
                    .sender
                    .try_send(Work::Connect(stream, transport::TransportMode::Plain))
                    .is_ok()
                {
                    target.wake.wake()?;
                }
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(10))
            }
            Err(error) => eprintln!("accept: {error}"),
        }
    }
    #[cfg(feature = "security-preparation")]
    if let Some(tls_thread) = tls_thread {
        let _ = tls_thread.join();
    }
    for worker in &shared.workers {
        if worker.sender.send(Work::Shutdown).is_ok() {
            let _ = worker.wake.wake();
        }
    }
    for worker in worker_threads {
        let _ = worker.join();
    }
    shared.metrics.report();
    if let Some((stop, handle)) = snapshot_thread {
        let _ = stop.send(());
        handle
            .join()
            .map_err(|_| io::Error::other("retained snapshot thread panicked"))??;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_client() -> Client {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let _peer = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (socket, _) = listener.accept().unwrap();
        socket.set_nonblocking(true).unwrap();
        Client::new(
            transport::Transport::new(TcpStream::from_std(socket), transport::TransportMode::Plain)
                .unwrap(),
        )
    }

    #[test]
    fn publisher_ack_waits_for_all_deliveries_and_propagates_failure() {
        let mut client = test_client();
        let completion = Arc::new(PublishCompletion::new(0));
        completion.add_delivery();
        completion.add_delivery();
        client.pending_acks.push_back(PendingAck {
            packet_id: 7,
            completion: Arc::clone(&completion),
        });
        client.incoming_ids.insert(7);
        completion.complete(true);
        completion.complete(true);
        client.flush_ready_acks().unwrap();
        assert!(client.output.is_empty());
        completion.complete(true);
        client.flush_ready_acks().unwrap();
        assert_eq!(client.output, [0x40, 2, 0, 7]);
        assert!(!client.incoming_ids.contains(&7));

        let failed = Arc::new(PublishCompletion::new(0));
        failed.add_delivery();
        client.pending_acks.push_back(PendingAck {
            packet_id: 8,
            completion: Arc::clone(&failed),
        });
        failed.complete(true);
        failed.complete(false);
        assert!(client.flush_ready_acks().is_err());
        assert_eq!(client.output, [0x40, 2, 0, 7]);
    }

    #[cfg(feature = "security-preparation")]
    #[test]
    fn delayed_auth_result_cannot_take_over_newer_connection_or_session() {
        let poll = Poll::new().unwrap();
        let wake = Arc::new(Waker::new(poll.registry(), WAKE).unwrap());
        let (sender, receiver) = mpsc::sync_channel(WORK_QUEUE_CAPACITY);
        let shared = Shared {
            routes: Some(routes::Routes::default()),
            router: Mutex::new(RouterState::default()),
            workers: vec![WorkerHandle {
                sender,
                wake,
                depth: AtomicUsize::new(0),
            }],
            metrics: pressure::Metrics::default(),
            overload_disconnects: AtomicU64::new(0),
            experimental_qos2: false,
            experimental_mqtt5: false,
            auth: Some(security::AuthSystem::test_instance()),
        };
        let mut current = test_client();
        current.principal = Some(Arc::from("alice"));
        current.auth_generation = 2;
        let current_id = ClientId {
            worker: 0,
            token: 2,
        };
        finish_connect(
            &mut current,
            current_id,
            &shared,
            "same-id".to_owned(),
            false,
            Duration::ZERO,
        )
        .unwrap();
        assert_eq!(current.output, [0x20, 2, 0, 0]);
        let mut old = test_client();
        old.principal = Some(Arc::from("alice"));
        old.auth_generation = 1;
        finish_connect(
            &mut old,
            ClientId {
                worker: 0,
                token: 1,
            },
            &shared,
            "same-id".to_owned(),
            true,
            Duration::ZERO,
        )
        .unwrap();
        assert_eq!(old.output, [0x20, 2, 0, 5]);
        assert!(old.close_when_flushed);
        assert!(
            receiver.try_recv().is_err(),
            "stale result must not disconnect current client"
        );
        assert_eq!(
            shared.router.lock().unwrap().connections.get("same-id"),
            Some(&current_id)
        );
        {
            let mut router = shared.router.lock().unwrap();
            router.connections.remove("same-id");
            router.principals.remove("same-id");
        }
        let mut old = test_client();
        old.principal = Some(Arc::from("alice"));
        old.auth_generation = 1;
        finish_connect(
            &mut old,
            ClientId {
                worker: 0,
                token: 3,
            },
            &shared,
            "same-id".to_owned(),
            true,
            Duration::ZERO,
        )
        .unwrap();
        assert_eq!(
            old.output,
            [0x20, 2, 0, 5],
            "persistent session must retain accepted generation"
        );
    }

    #[test]
    fn connect_timeout_and_keepalive_deadlines() {
        let mut client = test_client();
        let initial = client.last_activity;
        assert!(!client.expired(initial + Duration::from_secs(10)));
        assert!(client.expired(initial + Duration::from_secs(11)));
        client.connected = true;
        assert!(!client.expired(initial + Duration::from_secs(3600)));
        client.keepalive = Duration::from_secs(4);
        assert!(!client.expired(initial + Duration::from_secs(6)));
        assert!(client.expired(initial + Duration::from_secs(7)));
    }

    #[test]
    fn incomplete_and_malformed_frames_are_handled() {
        assert!(frame(&[0x30]).unwrap().is_none());
        assert!(frame(&[0x30, 0x80]).unwrap().is_none());
        assert!(frame(&[0x30, 0x80, 0x80, 0x80, 0x80]).is_err());
        assert_eq!(frame(&[0x30, 2, 1, 2, 3]).unwrap(), Some((2, 4)));
    }

    #[test]
    fn remaining_length_roundtrips_boundaries() {
        for len in [0, 127, 128, 16_383, 16_384] {
            let mut packet = vec![0x30];
            encode_length(len, &mut packet);
            let header = packet.len();
            packet.resize(header + len, 0);
            assert_eq!(frame(&packet).unwrap(), Some((header, header + len)));
        }
    }

    #[test]
    fn wildcard_filters_validate_and_match_mqtt_topics() {
        for filter in ["#", "+/temperature", "home/+/state", "home/#", "/+/"] {
            assert!(valid_filter(filter), "{filter}");
        }
        for filter in ["", "home/#/state", "home+", "home/foo#"] {
            assert!(!valid_filter(filter), "{filter}");
        }
        assert!(matches_filter("home/#", "home"));
        assert!(matches_filter("home/+/state", "home/kitchen/state"));
        assert!(!matches_filter("home/+/state", "home/kitchen/other"));
        assert!(!matches_filter("#", "$SYS/state"));
        assert!(matches_filter("$SYS/#", "$SYS/state"));
    }
}
