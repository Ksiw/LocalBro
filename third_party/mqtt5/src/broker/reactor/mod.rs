mod will;
mod ack;
mod aliases;
mod fanout;
mod outgoing;
mod expiry;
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
mod ws;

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
const LARGE_BUFFER: usize = 256 * 1024;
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
    no_local: bool,
    retain_as_published: bool,
    sub_id: u32,
    #[cfg(feature = "security-preparation")]
    principal: Option<Arc<str>>,
    persistent_id: Option<Arc<str>>,
}

#[derive(Clone)]
struct StoredMessage {
    qos: u8,
    topic: Arc<str>,
    payload: Payload,
    retain: bool,
    expires_at: Option<Instant>,
    props: Option<Arc<[u8]>>,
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
    deadline: Option<Instant>,
    discard_on_close: bool,
    generation: u64,
    #[cfg(feature = "security-preparation")]
    principal: Option<Arc<str>>,
    #[cfg(feature = "security-preparation")]
    auth_generation: u64,
    subscriptions: HashMap<Arc<str>, u8>,
    incoming_qos2: qos2::Incoming<Qos2Target>,
    pending: VecDeque<StoredMessage>,
    inflight: HashMap<u16, (u64, StoredMessage)>,
    send_sequence: u64,
    qos2_ids: masks::PacketIds,
    active_ids: masks::PacketIds,
    await_pubcomp: masks::PacketIds,
    next_id: u16,
    bytes: usize,
}

impl Default for Session {
    fn default() -> Self {
        Self {
            deadline: None,
            discard_on_close: false,
            generation: 0,
            #[cfg(feature = "security-preparation")]
            principal: None,
            #[cfg(feature = "security-preparation")]
            auth_generation: 0,
            subscriptions: HashMap::new(),
            incoming_qos2: qos2::Incoming::new(MAX_SESSION_BYTES, MAX_PENDING_DELIVERIES),
            pending: VecDeque::new(),
            inflight: HashMap::new(),
            send_sequence: 0,
            qos2_ids: masks::PacketIds::default(),
            active_ids: masks::PacketIds::default(),
            await_pubcomp: masks::PacketIds::default(),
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
        if let Some((_, message)) = self.inflight.remove(&packet_id) {
            self.qos2_ids.remove(&packet_id);
            self.bytes -= message.size();
            self.active_ids.remove(&packet_id);
            self.await_pubcomp.remove(&packet_id);
        }
    }
}

// A short payload travels in the batch itself. Large fanouts still share
// the same allocation for longer messages.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Payload {
    Inline { len: u8, data: [u8; 14] },
    Shared(Arc<[u8]>),
}

impl From<&[u8]> for Payload {
    fn from(bytes: &[u8]) -> Self {
        if bytes.len() > 14 {
            return Self::Shared(Arc::from(bytes));
        }
        let mut data = [0; 14];
        data[..bytes.len()].copy_from_slice(bytes);
        Self::Inline {
            len: bytes.len() as u8,
            data,
        }
    }
}

impl std::ops::Deref for Payload {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        match self {
            Self::Inline { len, data } => &data[..*len as usize],
            Self::Shared(bytes) => bytes,
        }
    }
}

impl Payload {
    fn retained(&self) -> Arc<[u8]> {
        match self {
            Self::Shared(bytes) => bytes.clone(),
            Self::Inline { .. } => Arc::from(&self[..]),
        }
    }
}

// Short topic names are cheaper to carry than a reference-count update on
// both sides of the worker channel. Longer names still share their storage.
enum DeliveryTopic {
    Group(Arc<fanout::Group>),
    Inline { len: u8, bytes: [u8; 14] },
    Shared(Arc<str>),
}

impl From<&Arc<str>> for DeliveryTopic {
    fn from(topic: &Arc<str>) -> Self {
        if topic.len() > 14 {
            return Self::Shared(topic.clone());
        }
        let mut bytes = [0; 14];
        bytes[..topic.len()].copy_from_slice(topic.as_bytes());
        Self::Inline { len: topic.len() as u8, bytes }
    }
}

impl std::ops::Deref for DeliveryTopic {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        match self {
            Self::Inline { len, bytes } => &bytes[..*len as usize],
            Self::Shared(topic) => topic.as_bytes(),
            Self::Group(g) => g.name.as_bytes(),
        }
    }
}

// 1..=64 identifies separate publications. This marker joins consecutive
// recipients of ONE publication in the same indivisible worker queue.
const FANOUT_MORE: u8 = u8::MAX;
struct V5Delivery {
    expiry: Option<u32>,
    sub_id: u32,
    props: Option<Arc<[u8]>>,
    completion: Option<Arc<PublishCompletion>>,
}

/// Compact 8-byte tagged pointer packing `Option<Arc<PublishCompletion>>` and `Option<Box<V5Delivery>>`.
/// - `None`: neither completion nor v5 metadata.
/// - `ptr` with bit 0 == 0: `Arc::into_raw(completion)` (no v5 metadata).
/// - `ptr` with bit 0 == 1: `Box::into_raw(Box::new(V5Delivery))` tagged with `| 1`.
struct DeliveryMeta(Option<std::ptr::NonNull<u8>>);

unsafe impl Send for DeliveryMeta {}
unsafe impl Sync for DeliveryMeta {}

impl DeliveryMeta {
    #[inline]
    fn new(
        expiry: Option<u32>,
        sub_id: u32,
        props: Option<Arc<[u8]>>,
        completion: Option<Arc<PublishCompletion>>,
    ) -> Self {
        if expiry.is_none() && sub_id == 0 && props.is_none() {
            let ptr = completion.map(|c| {
                let raw = Arc::into_raw(c) as *mut u8;
                debug_assert!((raw as usize) & 1 == 0);
                unsafe { std::ptr::NonNull::new_unchecked(raw) }
            });
            Self(ptr)
        } else {
            let boxed = Box::into_raw(Box::new(V5Delivery {
                expiry,
                sub_id,
                props,
                completion,
            })) as *mut u8;
            debug_assert!((boxed as usize) & 1 == 0);
            Self(Some(unsafe {
                std::ptr::NonNull::new_unchecked(boxed.map_addr(|a| a | 1))
            }))
        }
    }

    #[inline]
    fn v5(&self) -> Option<&V5Delivery> {
        let ptr = self.0?;
        if (ptr.as_ptr() as usize) & 1 != 0 {
            let real = ptr.as_ptr().map_addr(|a| a & !1) as *const V5Delivery;
            Some(unsafe { &*real })
        } else {
            None
        }
    }

    #[inline]
    fn has_completion(&self) -> bool {
        let Some(ptr) = self.0 else {
            return false;
        };
        if (ptr.as_ptr() as usize) & 1 == 0 {
            true
        } else {
            let real = ptr.as_ptr().map_addr(|a| a & !1) as *const V5Delivery;
            unsafe { (&*real).completion.is_some() }
        }
    }

    #[inline]
    fn completion_ref(&self) -> Option<&PublishCompletion> {
        let ptr = self.0?;
        if (ptr.as_ptr() as usize) & 1 == 0 {
            Some(unsafe { &*(ptr.as_ptr() as *const PublishCompletion) })
        } else {
            let real = ptr.as_ptr().map_addr(|a| a & !1) as *const V5Delivery;
            unsafe { (&*real).completion.as_deref() }
        }
    }

    #[inline]
    fn take_completion(&mut self) -> Option<Arc<PublishCompletion>> {
        let ptr = self.0?;
        if (ptr.as_ptr() as usize) & 1 == 0 {
            self.0 = None;
            Some(unsafe { Arc::from_raw(ptr.as_ptr() as *const PublishCompletion) })
        } else {
            let real = ptr.as_ptr().map_addr(|a| a & !1) as *mut V5Delivery;
            unsafe { (&mut *real).completion.take() }
        }
    }
}

impl Drop for DeliveryMeta {
    #[inline]
    fn drop(&mut self) {
        let Some(ptr) = self.0.take() else {
            return;
        };
        if (ptr.as_ptr() as usize) & 1 == 0 {
            unsafe { drop(Arc::from_raw(ptr.as_ptr() as *const PublishCompletion)) };
        } else {
            let real = ptr.as_ptr().map_addr(|a| a & !1) as *mut V5Delivery;
            unsafe { drop(Box::from_raw(real)) };
        }
    }
}

struct Delivery {
    ack_index: u8,
    token: usize,
    topic: DeliveryTopic,
    payload: Payload,
    qos: u8,
    retain: bool,
    meta: DeliveryMeta,
}

#[derive(Debug)]
struct PublishCompletion {
    accepted: AtomicU64,
    outstanding: AtomicUsize,
    failed: AtomicBool,
    transient_fanout: bool,
    isolated: AtomicBool,
    source_worker: AtomicUsize,
}

impl PublishCompletion {
    fn new(source_worker: usize) -> Self {
        Self {
            accepted: AtomicU64::new(0),
            outstanding: AtomicUsize::new(1),
            failed: AtomicBool::new(false),
            transient_fanout: false,
            isolated: AtomicBool::new(false),
            source_worker: AtomicUsize::new(source_worker),
        }
    }

    fn transient(source: usize, count: usize) -> Self {
        Self { transient_fanout: count > 1, ..Self::new(source) }
    }

    // Single-recipient QoS 1 uses accepted as a packet mask. Only a
    // multi-recipient clean route can reuse it as a successful-worker flag.
    fn complete_worker(&self, outcome: fanout::Outcome) -> bool {
        if self.transient_fanout {
            if outcome.delivered {
                self.accepted.store(1, Ordering::Relaxed);
            }
            if outcome.unavailable {
                self.isolated.store(true, Ordering::Relaxed);
            }
        }
        self.complete(!outcome.failed && (!outcome.unavailable || self.transient_fanout))
    }

    // Called after the acquire observing the final outstanding decrement.
    fn rejected(&self) -> bool {
        self.failed.load(Ordering::Acquire)
            || (self.transient_fanout && self.isolated.load(Ordering::Relaxed)
                && self.accepted.load(Ordering::Relaxed) == 0)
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
    group: Vec<u16>,
    packet_id: u16,
    completion: Arc<PublishCompletion>,
}

#[derive(Clone)]
struct RetainedMessage {
    payload: Arc<[u8]>,
    qos: u8,
    expires_at: Option<Instant>,
    props: Option<Arc<[u8]>>,
}

#[derive(Default)]
struct SharedGroup {
    subs: Vec<Subscription>,
    next: usize,
}

#[derive(Default)]
struct RouterState {
    wills: will::Wills,
    deadlines: std::collections::BTreeSet<(Instant, Arc<str>)>,
    subscriptions: HashMap<Arc<str>, Vec<Subscription>>,
    shared_subs: HashMap<(Arc<str>, Arc<str>), SharedGroup>,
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

// Keep adjacent workers in separate cache lines on ARM64.
#[repr(align(64))]
struct WorkerHandle {
    notified: AtomicBool,
    retry_will: AtomicBool,
    retry_qos2: AtomicBool,
    depth: AtomicUsize,
    sender: mpsc::SyncSender<Work>,
    wake: Arc<Waker>,
}

impl WorkerHandle {
    // Only the dedicated listener may wait for a slot. A full worker queue
    // must not silently discard an already accepted TCP connection.
    fn hand_off(&self, stream: std::net::TcpStream, mode: transport::TransportMode, stopping: &AtomicBool) {
        let mut work = Work::Connect(stream, mode);
        while !stopping.load(Ordering::Acquire) {
            match self.sender.try_send(work) {
                Ok(()) => {
                    self.notify();
                    return;
                }
                Err(mpsc::TrySendError::Full(pending)) => {
                    work = pending;
                    self.notify();
                    thread::sleep(Duration::from_millis(1));
                }
                Err(mpsc::TrySendError::Disconnected(_)) => return,
            }
        }
    }
}

struct Shared {
    settings: Settings,
    routes: Option<routes::Routes>,
    has_shared_subs: AtomicBool,
    router: Mutex<RouterState>,
    workers: Vec<WorkerHandle>,
    metrics: pressure::Metrics,
    experimental_qos2: bool,
    experimental_mqtt5: bool,
    #[cfg(feature = "security-preparation")]
    auth: Option<Arc<security::AuthSystem>>,
}

#[cfg(feature = "security-preparation")]
struct PendingConnect {
    will: Option<will::Will>,
    ticket: security::AuthTicket,
    client_id: String,
    clean: bool,
    keepalive: Duration,
}

struct Client {
    timing: routes::Timing,
    last_route: Option<routes::RouteCache>,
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

impl Client {
    fn new(stream: transport::Transport) -> Self {
        Self {
            stream,
            timing: routes::Timing::default(),
            last_route: None,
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
            client_id: None,
            persistent_id: None,
            replay: VecDeque::new(),
            keepalive: Duration::ZERO,
            last_activity: Instant::now(),
            subscriptions: HashSet::new(),
            pending: VecDeque::new(),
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
            .map(|exp| exp.saturating_duration_since(Instant::now()).as_secs() as u32);
        self.queue_publish_with_expiry(
            flags,
            message.topic.as_bytes(),
            Some(packet_id),
            &message.payload,
            expiry,
            0,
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
            16384..=2097151 => 3,
            _ => 4,
        };
        self.prepare_output(1 + length_bytes + len)?;
        let out = &mut self.output;
        if len < 128 {
            out.extend_from_slice(&[flags, len as u8, 0, topic.len() as u8]);
        } else {
            out.push(flags);
            encode_length(len, out);
            out.extend_from_slice(&(topic.len() as u16).to_be_bytes());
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
    #[inline(never)]
    fn queue_publish_with_expiry(
        &mut self,
        flags: u8,
        topic: &[u8],
        packet_id: Option<u16>,
        payload: &[u8],
        expiry: Option<u32>,
        sub_id: u32,
        props: Option<&[u8]>,
    ) -> io::Result<()> {
        let v5 = self.protocol == Protocol::V5;
        let alias = self.aliases.as_mut().and_then(|table| table.outgoing(topic));
        let topic = if matches!(alias, Some((_, false))) { &[][..] } else { topic };
        let sub_id_len = if v5 && sub_id != 0 {
            1 + match sub_id {
                0..=127 => 1,
                128..=16383 => 2,
                16384..=2097151 => 3,
                _ => 4,
            }
        } else {
            0
        };
        let extra_props = if v5 { props.map_or(0, <[u8]>::len) } else { 0 };
        let prop_len = 3 * usize::from(alias.is_some())
            + 5 * usize::from(v5 && expiry.is_some())
            + sub_id_len
            + extra_props;
        let prop_len_bytes = match prop_len {
            0..=127 => 1,
            128..=16383 => 2,
            16384..=2097151 => 3,
            _ => 4,
        };
        let len = 2
            + topic.len()
            + 2 * usize::from(packet_id.is_some())
            + if v5 { prop_len_bytes + prop_len } else { 0 }
            + payload.len();
        let length_bytes = match len {
            0..=127 => 1,
            128..=16383 => 2,
            16384..=2097151 => 3,
            _ => 4,
        };
        // Check the entire frame before writing even its first byte.
        self.prepare_output(1 + length_bytes + len)?;
        let out = &mut self.output;
        if len < 128 {
            // A one-byte Remaining Length also bounds the topic to 125 bytes.
            out.extend_from_slice(&[flags, len as u8, 0, topic.len() as u8]);
        } else {
            out.push(flags);
            encode_length(len, out);
            out.extend_from_slice(&(topic.len() as u16).to_be_bytes());
        }
        out.extend_from_slice(topic);
        if let Some(id) = packet_id {
            out.extend_from_slice(&id.to_be_bytes());
        }
        if v5 {
            if prop_len == 0 {
                out.push(0);
            } else {
                encode_length(prop_len, out);
                if let Some((id, _)) = alias {
                    out.push(0x23);
                    out.extend_from_slice(&id.to_be_bytes());
                }
                if let Some(secs) = expiry {
                    out.push(0x02);
                    out.extend_from_slice(&secs.to_be_bytes());
                }
                if sub_id != 0 {
                    out.push(0x0b);
                    encode_length(sub_id as usize, out);
                }
                if let Some(p) = props {
                    out.extend_from_slice(p);
                }
            }
        }
        out.extend_from_slice(payload);
        Ok(())
    }

    // Two maintenance passes without large traffic. Never discard a partial frame.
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

    // Only these clients can make progress without a socket event or a
    // direct delivery. Tokens are monotonic and never reused in this worker.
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
        self.queue(&[0x40, 2, (packet_id >> 8) as u8, packet_id as u8])?;
        self.incoming_ids.remove(&packet_id);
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
        // Never bypass a queued message, even for QoS 0.
        if self.pending.is_empty()
            && (delivery.qos == 0 || self.inflight.len() < usize::from(self.v5_receive_maximum))
        {
            return self.encode_delivery(delivery);
        }
        self.pending_bytes += size;
        self.pending.push_back(delivery);
        if self.pending.len() > shared.metrics.max_pending.load(Ordering::Relaxed) {
            shared
                .metrics
                .max_pending
                .fetch_max(self.pending.len(), Ordering::Relaxed);
        }
        Ok(())
    }

    fn drain_pending(&mut self) -> io::Result<()> {
        while let Some(delivery) = self.pending.front() {
            if delivery.qos > 0 && self.inflight.len() >= usize::from(self.v5_receive_maximum) {
                break;
            }
            let delivery = self.pending.pop_front().unwrap();
            self.pending_bytes -= 9 + delivery.topic.len() + delivery.payload.len();
            self.encode_delivery(delivery)?;
        }
        Ok(())
    }

    fn encode_delivery(&mut self, delivery: Delivery) -> io::Result<()> {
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
    let limit = usize::from(client.v5_receive_maximum);
    while let Some(&packet_id) = client.replay.front() {
        if session.inflight.len().saturating_sub(client.replay.len()) >= limit {
            return Ok(());
        }
        let Some((_, message)) = session.inflight.get(&packet_id) else {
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
    let now = Instant::now();
    while let Some(message) = session.pending.front() {
        if message.expires_at.is_some_and(|exp| exp <= now) {
            session.pending.pop_front();
            continue;
        }
        if session.inflight.len() >= limit || !client.can_queue_stored(message) {
            break;
        }
        let Some(packet_id) = session.active_ids.next_free(session.next_id) else {
            break;
        };
        client.queue_stored(message, packet_id, false)?;
        let message = session.pending.pop_front().unwrap();
        session.active_ids.insert(packet_id);
        if message.qos == 2 {
            session.qos2_ids.insert(packet_id);
        }
        session.send_sequence += 1;
        session
            .inflight
            .insert(packet_id, (session.send_sequence, message));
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

// str_at validates UTF-8. ASCII bytes cannot occur inside multibyte characters.
#[inline]
fn has_forbidden_topic_byte(topic: &str) -> bool {
    topic.bytes().any(|b| matches!(b, 0 | b'#' | b'+'))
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
fn v5_connect_properties(data: &[u8], pos: &mut usize) -> io::Result<(u16, u16, u32)> {
    let length = varint_at(data, pos)?;
    let end = pos
        .checked_add(length)
        .filter(|&end| end <= data.len())
        .ok_or(io::ErrorKind::InvalidData)?;
    let mut seen = HashSet::new();
    let mut receive_maximum = u16::MAX;
    let mut alias_maximum = 0;
    let mut expiry = 0;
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
            // Client limit for broker-to-client aliases.
            0x22 => {
                if *pos + 2 > end {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                alias_maximum = u16::from_be_bytes([data[*pos], data[*pos + 1]]);
                *pos += 2;
            }
            // Session Expiry Interval, in seconds.
            0x11 => {
                let bytes = data
                    .get(*pos..*pos + 4)
                    .filter(|_| *pos + 4 <= end)
                    .ok_or(io::ErrorKind::InvalidData)?;
                expiry = u32::from_be_bytes(bytes.try_into().unwrap());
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
    Ok((receive_maximum, alias_maximum, expiry))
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

fn parse_shared_filter(filter: &str) -> Option<(&str, &str)> {
    let rest = filter.strip_prefix("$share/")?;
    let (group, topic_filter) = rest.split_once('/')?;
    if group.is_empty() || group.contains(['+', '#', '\0']) || topic_filter.is_empty() {
        return None;
    }
    Some((group, topic_filter))
}

fn valid_filter(filter: &str) -> bool {
    if filter.starts_with("$share/") {
        return parse_shared_filter(filter).is_some_and(|(_, f)| valid_filter(f));
    }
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

struct Batches {
    yield_after_frame: bool,
    qos2_targets: Vec<(DeliveryTopic, ClientId, u8)>,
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
            active: Default::default(),
            required: Default::default(),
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
                meta: DeliveryMeta::new(None, 0, None, completion),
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
    let expiry = expires_at.map(|exp| exp.saturating_duration_since(Instant::now()).as_secs() as u32);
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
                        qos: target.qos,
                        topic: topic.clone(),
                        payload: payload.clone(),
                        retain: false,
                        expires_at: None,
                        props: None,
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
                retain: false,
                meta: DeliveryMeta::new(None, 0, None, Some(completion.clone())),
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
        client.queue(&[0x50, 2, (packet_id >> 8) as u8, packet_id as u8])?;
        client.pending_pubrec.pop_front();
    }
    client.serial_pubrec = false;
    while let Some(&packet_id) = client.pending_qos2.front() {
        if !poll_qos2(client, id, shared, packet_id, true)? {
            break;
        }
        client.queue(&[0x70, 2, (packet_id >> 8) as u8, packet_id as u8])?;
        client.pending_qos2.pop_front();
        client.pending_rel_ids.remove(&packet_id);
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
    #[allow(unused_mut)] mut will: Option<will::Will>,
) -> io::Result<()> {
    #[cfg(feature = "security-preparation")]
    if will.as_mut().is_some_and(|w| !w.authorize(client, shared)) {
        client.queue(&[0x20, 2, 0, 5])?;
        client.close_when_flushed = true;
        return Ok(());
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
        client.subscriptions.extend(session.subscriptions.keys().map(|s| s.to_string()));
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
    client.client_id = Some(client_id);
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
    recipients: impl ExactSizeIterator<Item = (DeliveryTopic, ClientId, u8)>,
    batches: &mut Batches,
) -> io::Result<()> {
    let completion = Arc::new(PublishCompletion::transient(source, recipients.len()));
    let payload = message.payload.clone();
    client.incoming_qos2.batch(
        packet_id,
        message,
        recipients.len(),
        completion.clone(),
    )?;
    if recipients.len() == 1 {
        // The initial count is already one. Move that receipt to the only
        // recipient instead of incrementing it and releasing the sender's share.
        let (topic, target, qos) = recipients.into_iter().next().unwrap();
        batches.push(
            target.worker,
            Delivery {
                ack_index: 0,
                token: target.token,
                topic,
                payload,
                qos,
                retain: false,
                meta: DeliveryMeta::new(None, 0, None, Some(completion)),
            },
        );
        client.pending_pubrec.push_back(packet_id);
        return Ok(());
    }
    for (topic, target, qos) in recipients {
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
                meta: DeliveryMeta::new(None, 0, None, Some(receipt)),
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
                || client.incoming_ids.contains(&pid)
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
            };
            client
                .incoming_qos2
                .batch(pid, message, subs.len(), completion.clone())?;
        }
        if !last.groups.is_empty() {
            fanout::enqueue(
                batches,
                &last.groups,
                &payload,
                if qos2 { 2 } else { 1 },
                Some(&completion),
            );
        } else {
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
                        meta: DeliveryMeta::new(None, 0, None, end.then(|| completion.clone())),
                    },
                );
            }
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
            || client.incoming_ids.contains(&pid)
            || client.pending_pubrec.len() >= MAX_PENDING_DELIVERIES
            || batches.size(sub.client.worker) >= MAX_BATCH_DELIVERIES
        {
            return Ok(false);
        }
        let message = qos2::Message {
            topic: name.clone(),
            payload: Payload::from(payload),
            retain: false,
        };
        let target = (DeliveryTopic::from(name), sub.client, sub.qos);
        submit_qos2_batch(client, source, pid, message, std::iter::once(target), batches)?;
    }
    Ok(true)
}

fn handle_packet(
    client: &mut Client,
    id: ClientId,
    header: u8,
    body: &[u8],
    shared: &Shared,
    batches: &mut Batches,
    wake_workers: &mut masks::Workers,
) -> io::Result<()> {
    let packet_type = header >> 4;
    if !client.connected && packet_type != 1 {
        return Err(io::ErrorKind::InvalidData.into());
    }
    if header == 0x30 && cached_qos0(client, id, body, shared, batches)? {
        return Ok(());
    }
    if matches!(header, 0x32 | 0x34)
        && cached_ack_publish(client, id, header, body, shared, batches)?
    {
        return Ok(());
    }
    let v5 = client.protocol == Protocol::V5;
    let ack_reason = if v5 && (4..=7).contains(&packet_type) {
        if header != [0x40, 0x50, 0x62, 0x70][usize::from(packet_type - 4)] {
            return reject_v5(client, 0x81, false);
        }
        if packet_type != 4 && !shared.experimental_qos2 {
            return reject_v5(client, 0x82, false);
        }
        match ack::reason(packet_type, body) {
            Ok(reason) => reason,
            Err(code) => return reject_v5(client, code, false),
        }
    } else {
        0
    };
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
            if flags & 1 != 0 || (flags & 4 == 0 && flags & 0x38 != 0)
                || flags & 0x18 == 0x18 || (flags & 0x40 != 0 && flags & 0x80 == 0) {
                return Err(io::ErrorKind::InvalidData.into());
            }
            let mut pos = 10;
            if client.protocol == Protocol::V5 {
                if flags & 0xc0 != 0 {
                    return reject_v5(client, 0x83, true);
                }
                #[cfg(feature = "security-preparation")]
                if shared.auth.is_some() {
                    return reject_v5(client, 0x83, true);
                }
                client.v5_receive_maximum = match v5_connect_properties(body, &mut pos) {
                    Ok((maximum, alias_maximum, expiry)) => {
                        client.session_expiry = expiry;
                        client.aliases = Some(Box::new(aliases::Aliases::new(alias_maximum)));
                        maximum
                    }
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
            let will = match will::parse(body, &mut pos, flags, client.protocol == Protocol::V5, id) {
                Ok(will) => will,
                Err(e) if client.protocol == Protocol::V5 => {
                    return reject_v5(client, if e.kind() == io::ErrorKind::Unsupported { 0x83 } else { 0x81 }, true);
                }
                Err(e) => return Err(e),
            };
            if flags & 0x18 == 0x10 && !shared.experimental_qos2 {
                if client.protocol == Protocol::V5 { return reject_v5(client, 0x9b, true); }
                return Err(io::ErrorKind::Unsupported.into());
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
                    will,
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
            finish_connect(client, id, shared, client_id, clean, keepalive, will)?;
        }
        3 => {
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
                    if client.incoming_ids.contains(&packet_id) {
                        return client.queue(&[0x50, 3, pair[0], pair[1], 0x91]);
                    }
                }
                if packet_id == 0 || client.incoming_ids.contains(&packet_id) {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                let message = qos2::Message {
                    topic: Arc::from(topic),
                    payload: Payload::from(&body[pos..]),
                    retain: header & 1 != 0,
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
                        .filter(|_| !active)
                    {
                        let mut recipients = std::mem::take(&mut batches.qos2_targets);
                        let clean = routes.visit_inner(topic, false, Some(&mut client.last_route), |name, sub, _| {
                            #[cfg(feature = "security-preparation")]
                            if shared.auth.as_ref().is_some_and(|auth| {
                                !auth.authorize_subscribe(sub.principal.as_deref(), topic)
                            }) {
                                return Ok(());
                            }
                            if recipients.len() >= MAX_PENDING_DELIVERIES {
                                return Err(io::ErrorKind::OutOfMemory.into());
                            }
                            recipients.push((name.into(), sub.client, sub.qos));
                            Ok(())
                        })?;
                        // Conservative upper bound, before committing any recipient.
                        if clean
                            && recipients.iter().all(|(_, target, _)| {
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
            let fast = if !shared.has_shared_subs.load(Ordering::Relaxed)
                && matches!((header & 1, &shared.routes), (0, Some(_)))
            {
                let routes = shared.routes.as_ref().unwrap();
                let mut last = client.last_route.take();
                let mut skipped_local = 0usize;
                let result = routes.visit_inner(topic, false, Some(&mut last), |name, sub, count| {
                    if sub.no_local && sub.client == id {
                        skipped_local += 1;
                        if let Some(c) = completion.as_ref() {
                            let c: &Arc<PublishCompletion> = c;
                            c.outstanding.fetch_sub(1, Ordering::Relaxed);
                        }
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
                                        exp.saturating_duration_since(Instant::now()).as_secs() as u32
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
        }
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
                    if session.active_ids.contains(&packet_id)
                        && !session.qos2_ids.contains(&packet_id)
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
                if !session.qos2_ids.contains(&packet_id) {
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
                if session.await_pubcomp.contains(&packet_id) {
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
            if client.pending_rel_ids.contains(&packet_id) {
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
                        sub_id = val as u32;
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
                        sub_id = val as u32;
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
    if let Some(client_id) = &client.client_id {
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

#[cold]
#[inline(never)]
fn ws_process_input(client: &mut Client) -> io::Result<bool> {
    if client.ws.is_none() {
        client.ws = Some(Box::new(ws::WsState::default()));
    }
    let ws_state = client.ws.as_mut().unwrap();
    ws_state.raw_in.extend_from_slice(&client.input);
    client.input.clear();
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
    let closed = ws::decode_frames(&mut ws_state.raw_in, &mut client.input, &mut pong)?;
    if !pong.is_empty() {
        client.output.extend_from_slice(&pong);
    }
    if closed {
        return Err(io::ErrorKind::ConnectionAborted.into());
    }
    Ok(false)
}

fn process_buffered_input(
    client: &mut Client,
    id: ClientId,
    shared: &Shared,
    batches: &mut Batches,
) -> io::Result<()> {
    batches.yield_after_frame = false;
    client.buffered_work = false;
    batches.active = Default::default();
    batches.required = Default::default();
    let mut wake_workers = masks::Workers::default();
    if client.ws.is_some() || (!client.connected && client.input.starts_with(b"GET ")) {
        if ws_process_input(client)? {
            return Ok(());
        }
    }
    // Keep the backing storage alive while handle_packet mutates the client.
    let mut input = std::mem::take(&mut client.input);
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
                if header >> 4 == 3 {if let Some(stats)=&shared.settings.stats {stats.publish_received(end);}}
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

fn dispatch(
    deliveries: &mut Vec<Delivery>,
    touched: &mut Vec<usize>,
    index: usize,
    clients: &mut HashMap<usize, Client>,
    poll: &Poll,
    shared: &Shared,
) {
    shared.metrics.observe_batch(deliveries.iter().map(Delivery::weight).sum());
    let mut ready_workers = masks::Workers::default();
    let mut accepted_mask = 0u64;
    let mut outcome = fanout::Outcome::default();
    // Reuse the lookup for each contiguous run. No sorting: wire order and
    // completion masks must follow the original batch, even across failures.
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
        let mut recipient = clients.get_mut(&token);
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
                let result = client.deliver(delivery, shared);
                if result.is_ok() {
                    if let Some(stats) = &shared.settings.stats {
                        stats.publish_sent(bytes);
                    }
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
                if completion.complete_worker(std::mem::take(&mut outcome)) {
                    ready_workers.mark(completion.source_worker.load(Ordering::Acquire));
                }
            }
            if !accepted && recipient.is_some() {
                break true;
            }
            if !batch.as_slice().first().is_some_and(|d| d.token == token) {
                break false;
            }
        };
        if failed {
            shared.metrics.recipient_errors.fetch_add(1, Ordering::Relaxed);
            if let Some(mut client) = clients.remove(&token) {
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
    for source in ready_workers.iter() {
        if source != index {
            shared.workers[source].notify();
        }
    }

    for token in touched.drain(..) {
        let Some(client) = clients.get_mut(&token) else {
            continue;
        };
        client.needs_flush = false;
        let id = ClientId {
            worker: index,
            token,
        };
        shared.metrics.observe(id, client);
        let failed = client
            .flush_ready_acks()
            .and_then(|()| client.flush())
            .is_err();
        if client.slow {
            shared.metrics.observe(id, client);
        }
        if failed {
            if let Some(mut client) = clients.remove(&token) {
                close_client(id, &mut client, poll, shared);
            }
        }
    }
}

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
                            match transport::Transport::new(stream, mode) {
                                Ok(transport) => {
                                    let settings=&shared.settings;
                                    let n=settings.sockets.fetch_add(1, Ordering::Relaxed);
                                    if settings.max_clients!=0 && n>=settings.max_clients {
                                        settings.sockets.fetch_sub(1,Ordering::Relaxed);
                                    } else {clients.insert(token, Client::new(transport));}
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
                                        let result =
                                            client.queue(&[0x20, 2, 0, 5]).and_then(|()| {
                                                client.close_when_flushed = true;
                                                client.flush()
                                            });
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
pub use lifecycle::MioBroker;
use lifecycle::Settings;

pub fn run_experiment(address: SocketAddr, count: usize, directory: Option<(&std::path::Path,Duration)>, stopping:Arc<AtomicBool>) -> io::Result<()> {
    let snapshot = if let Some((directory,interval)) = directory {
        let (snapshot, entries) = retained::Snapshot::open(directory)?;
        Some((snapshot,entries,interval))
    } else {None};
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
    let settings = Settings {
        qos2: std::env::var_os("LOCALBRO_EXPERIMENTAL_QOS2_INBOUND").is_some_and(|v|v=="1"),
        mqtt5: std::env::var_os("LOCALBRO_EXPERIMENTAL_MQTT5").is_some_and(|v|v=="1"),
        mutex: std::env::var_os("LOCALBRO_ROUTER_MUTEX").is_some_and(|v|v=="1"),
        ..Default::default()
    };
    serve(TcpListener::bind(address)?,count,stopping,settings,snapshot,
        #[cfg(feature="security-preparation")] auth,
        #[cfg(feature="security-preparation")] tls_listener,
        |address|eprintln!("Experimental MQTT 3.1.1 reactor on {address}, {count} workers"))
}

type SnapshotInput = (retained::Snapshot,HashMap<String,RetainedMessage>,Duration);

fn serve(listener:TcpListener, count:usize, stopping:Arc<AtomicBool>, settings:Settings, snapshot:Option<SnapshotInput>,
    #[cfg(feature="security-preparation")] auth:Option<Arc<security::AuthSystem>>,
    #[cfg(feature="security-preparation")] tls_listener:Option<(TcpListener,Arc<rustls::ServerConfig>)>,
    ready:impl FnOnce(SocketAddr)) -> io::Result<()> {
    if count==0 {return Err(io::ErrorKind::InvalidInput.into());}
    listener.set_nonblocking(true)?;
    let address=listener.local_addr()?;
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
            notified: AtomicBool::new(false),
            retry_will: AtomicBool::new(false),
            retry_qos2: AtomicBool::new(false),
        });
    }
    let mut router = RouterState::default();
    let snapshot = snapshot.map(|(snapshot, entries, interval)| {
        router.retained = entries;
        (snapshot, interval)
    });
    let shared = Arc::new(Shared {
        routes: (!settings.mutex).then(routes::Routes::default),
        router: Mutex::new(router),
        workers,
        metrics: pressure::Metrics::default(),
        experimental_qos2: settings.qos2,
        experimental_mqtt5: settings.mqtt5,
        has_shared_subs: AtomicBool::new(false),
        settings,
        #[cfg(feature = "security-preparation")]
        auth,
    });
    let mut worker_threads = Vec::new();
    let mut result = Ok(());
    for (index, (poll, receiver)) in polls.into_iter().zip(receivers).enumerate() {
        let shared = Arc::clone(&shared);
        match thread::Builder::new().name(format!("mqtt-mio-{index}"))
            .spawn(move || worker(index, poll, receiver, shared)) {
            Ok(handle) => worker_threads.push(handle),
            Err(error) => {result = Err(error); stopping.store(true,Ordering::Release); break;}
        }
    }
    let snapshot_thread = snapshot.map(|(snapshot, interval)| snapshot.run(Arc::clone(&shared), interval));
    if result.is_ok() {ready(address);}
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
                            target.hand_off(
                                stream,
                                transport::TransportMode::Tls(Arc::clone(&config)),
                                &stopping,
                            );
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
        if worker_threads.iter().any(thread::JoinHandle::is_finished) {
            result=Err(io::Error::other("Mio worker exited"));
            stopping.store(true,Ordering::Release);
            break;
        }
        match listener.accept() {
            Ok((stream, _)) => {
                if stream.set_nonblocking(true).is_err() || stream.set_nodelay(true).is_err() {continue;}
                let target = &shared.workers[next_worker % count];
                next_worker = next_worker.wrapping_add(1);
                target.hand_off(stream, transport::TransportMode::Plain, &stopping);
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
        match worker.join() {
            Ok(Ok(())) => (),
            Ok(Err(e)) => result=Err(e),
            Err(_) => result=Err(io::Error::other("Mio worker panicked")),
        }
    }
    shared.metrics.report();
    if let Some(stats)=&shared.settings.stats {stats.clients_connected.store(0, Ordering::Relaxed);}
    if let Some((stop, handle)) = snapshot_thread {
        let _ = stop.send(());
        handle
            .join()
            .map_err(|_| io::Error::other("retained snapshot thread panicked"))??;
    }

    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn publish_topic_bytes_match_character_check() {
        for c in (0..=127).map(char::from).chain(['温', '＋', '＃', '🚀']) {
            for topic in [format!("{c}/温"), format!("я/{c}/1"), format!("a/{c}")] {
                assert_eq!(has_forbidden_topic_byte(&topic), topic.contains(['#', '+', '\0']));
            }
        }
        // Empty MQTT 5 names still need Topic Alias resolution.
        assert!(!has_forbidden_topic_byte(""));
        let mut pos = 0;
        assert!(str_at(&[0, 2, 0xc0, 0x80], &mut pos).is_err());
    }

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
    fn oversized_buffers_release_only_after_idle_and_drain() {
        let mut c = test_client();
        c.input.reserve(LARGE_BUFFER);
        c.output.reserve(LARGE_BUFFER);
        c.big_input = true;
        c.big_output = true;
        c.release_buffers();
        assert!(c.input.capacity() >= LARGE_BUFFER);
        assert!(c.output.capacity() >= LARGE_BUFFER);
        c.input.extend_from_slice(&[0x30, 0x80]);
        c.output.extend_from_slice(&[0xd0, 0]);
        c.written = 1;
        c.release_buffers();
        assert_eq!(c.input, [0x30, 0x80]);
        assert_eq!(&c.output[c.written..], &[0]);
        c.input.clear();
        c.output.clear();
        c.written = 0;
        c.release_buffers();
        assert_eq!((c.input.capacity(), c.output.capacity()), (0, 0));
    }

    #[test]
    fn publish_prefix_at_single_byte_length_boundary() {
        let mut c = test_client();
        c.queue_publish(0x31, &[b'a'; 125], None, &[]).unwrap();
        assert_eq!(&c.output[..4], &[0x31, 127, 0, 125]);
        assert_eq!(c.output.len(), 129);
        c.protocol = Protocol::V5;
        c.queue_publish(0x30, &[b'b'; 125], None, &[]).unwrap();
        assert_eq!(&c.output[129..134], &[0x30, 0x80, 1, 0, 125]);
        assert_eq!(c.output.last(), Some(&0));
        assert_eq!(c.output.len(), 260);
    }

    #[test]
    fn direct_publish_encoding_checks_lengths_and_capacity() {
        let mut c = test_client();
        for len in [127, 128, 16383, 16384, 2097151, 2097152] {
            c.output.clear();
            c.queue_publish(0x32, b"a", Some(7), &vec![42; len - 5])
                .unwrap();
            let (start, end) = frame(&c.output).unwrap().unwrap();
            assert_eq!(end, c.output.len());
            assert_eq!(end - start, len);
            assert_eq!(&c.output[start..start + 5], &[0, 1, b'a', 0, 7]);
            assert!(c.output[start + 5..].iter().all(|&v| v == 42));
        }
        c.protocol = Protocol::V5;
        c.output.clear();
        c.queue_publish(0x30, b"a", None, b"z").unwrap();
        assert_eq!(c.output, [0x30, 5, 0, 1, b'a', 0, b'z']);
        c.output.resize(MAX_CLIENT_OUTPUT - 6, 0);
        assert!(c.queue_publish(0x30, b"a", None, b"z").is_err());
        assert_eq!(c.output.len(), MAX_CLIENT_OUTPUT - 6);
        c.written = 1;
        c.queue_publish(0x30, b"a", None, b"z").unwrap();
        assert_eq!(c.output.len(), MAX_CLIENT_OUTPUT);
        assert_eq!(c.written, 0);
    }

    #[test]
    fn serial_qos2_retries_only_the_target_that_did_not_fit() {
        let poll = Poll::new().unwrap();
        let (sender, receiver) = mpsc::sync_channel(1);
        let shared = Shared {
            settings: Settings::default(),
            routes: None,
            has_shared_subs: AtomicBool::new(false),
            router: Mutex::new(RouterState::default()),
            workers: vec![WorkerHandle {
                sender,
                wake: Arc::new(Waker::new(poll.registry(), WAKE).unwrap()),
                depth: AtomicUsize::new(0),
                notified: AtomicBool::new(false),
                retry_will: AtomicBool::new(false),
                retry_qos2: AtomicBool::new(false),
            }],
            metrics: pressure::Metrics::default(),
            experimental_qos2: true,
            experimental_mqtt5: false,
            #[cfg(feature = "security-preparation")]
            auth: None,
        };
        let source = ClientId { worker: 0, token: 1 };
        let mut incoming = qos2::Incoming::new(1024, 2);
        let targets = [2, 3].into_iter().map(|token| Qos2Target {
            session_id: None,
            session_generation: 0,
            transient: Some(ClientId { worker: 0, token }),
            qos: 2,
        }).collect();
        let message = qos2::Message {
            topic: Arc::from("a"),
            payload: Payload::from(&b"x"[..]),
            retain: false,
        };
        register_qos2(&mut incoming, 7, false, message, targets).unwrap();
        let mut router = RouterState::default();
        let mut drive = |finish| {
            route_qos2_release(&mut incoming, &mut router, 7, source, &shared, finish).unwrap()
        };
        let mut delivered = HashSet::new();
        for _ in 0..2 {
            assert!(!drive(false));
            let Work::Deliver(batch) = receiver.try_recv().unwrap() else { panic!() };
            shared.workers[0].depth.fetch_sub(1, Ordering::Relaxed);
            assert_eq!(batch.len(), 1);
            assert!(delivered.insert(batch[0].token));
            batch[0].meta.completion_ref().unwrap().complete(true);
        }
        assert!(shared.workers[0].retry_qos2.load(Ordering::Relaxed));
        assert_eq!(shared.metrics.required_retries.load(Ordering::Relaxed), 1);
        assert!(drive(false));
        assert!(drive(true));
        assert!(receiver.try_recv().is_err());
    }

    #[test]
    fn full_worker_retries_once_without_early_puback_or_pubrec() {
        for qos in [1, 2] {
            let poll = Poll::new().unwrap();
            let (sender, receiver) = mpsc::sync_channel(1);
            sender.send(Work::Disconnect(7)).unwrap();
            let mut router = RouterState::default();
            let target = ClientId { worker: 0, token: 2 };
            let source = ClientId { worker: 1, token: 1 };
            router.subscriptions.insert(Arc::from("a"), vec![Subscription {
                client: target,
                qos,
                no_local: false,
                retain_as_published: false,
                sub_id: 0,
                persistent_id: None,
                #[cfg(feature = "security-preparation")]
                principal: None,
            }]);
            let routes = routes::Routes::default();
            routes.update(&router, ["a"].into_iter());
            let shared = Shared {
            has_shared_subs: AtomicBool::new(false),
                settings: Settings::default(),
                routes: Some(routes),
                router: Mutex::new(router),
                workers: vec![WorkerHandle {
                    sender,
                    wake: Arc::new(Waker::new(poll.registry(), WAKE).unwrap()),
                    depth: AtomicUsize::new(0),
                    notified: AtomicBool::new(false),
                    retry_will: AtomicBool::new(false),
                    retry_qos2: AtomicBool::new(false),
                }],
                metrics: pressure::Metrics::default(),
                experimental_qos2: true,
                experimental_mqtt5: false,
                #[cfg(feature = "security-preparation")]
                auth: None,
            };
            let mut client = test_client();
            client.connected = true;
            client.input.extend_from_slice(&[0x30 | (qos << 1), 6, 0, 1, b'a', 0, 7, b'x']);
            process_buffered_input(&mut client, source, &shared, &mut Batches::new(2)).unwrap();
            assert_eq!(client.pauses.len(), 1);
            assert!(client.pauses[0].waiting(&shared));
            assert!(matches!(receiver.recv().unwrap(), Work::Disconnect(7)));
            assert!(!client.pauses[0].waiting(&shared));
            client.pauses.clear();
            let Work::Deliver(batch) = receiver.try_recv().unwrap() else { panic!() };
            assert_eq!(batch.len(), 1);
            assert_eq!(batch[0].token, target.token);
            assert!(receiver.try_recv().is_err());
            client.flush_ready_acks().unwrap();
            drive_pending_qos2(&mut client, source, &shared).unwrap();
            assert!(client.output.is_empty());
            let receipt = batch[0].meta.completion_ref().unwrap();
            receipt.accepted.store(1, Ordering::Relaxed);
            assert!(receipt.complete(true));
            client.flush_ready_acks().unwrap();
            drive_pending_qos2(&mut client, source, &shared).unwrap();
            assert_eq!(client.output, [if qos == 1 { 0x40 } else { 0x50 }, 2, 0, 7]);
        }
    }

    #[test]
    fn accepted_connection_survives_full_worker_queue() {
        let poll = Poll::new().unwrap();
        let (sender, receiver) = mpsc::sync_channel(1);
        sender.send(Work::Disconnect(5)).unwrap();
        let target = WorkerHandle {
            sender,
            wake: Arc::new(Waker::new(poll.registry(), WAKE).unwrap()),
            depth: AtomicUsize::new(0),
            notified: AtomicBool::new(false),
            retry_will: AtomicBool::new(false),
            retry_qos2: AtomicBool::new(false),
        };
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let peer = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (socket, _) = listener.accept().unwrap();
        let sender_thread = thread::spawn(move || {
            target.hand_off(socket, transport::TransportMode::Plain, &AtomicBool::new(false));
        });
        let mut events = Events::with_capacity(1);
        let mut poll = poll;
        poll.poll(&mut events, Some(Duration::from_secs(2))).unwrap();
        assert!(events.iter().any(|e| e.token() == WAKE));
        assert!(matches!(receiver.recv().unwrap(), Work::Disconnect(5)));
        let Work::Connect(received, _) = receiver.recv_timeout(Duration::from_secs(2)).unwrap() else {
            panic!("expected connection");
        };
        assert_eq!(received.peer_addr().unwrap(), peer.local_addr().unwrap());
        sender_thread.join().unwrap();
    }

    #[test]
    fn inline_topic_keeps_utf8_bytes_and_shares_long_names() {
        for name in ["a", "топик/123", "12345678901234", "123456789012345", "топик/температура"] {
            let topic: Arc<str> = Arc::from(name);
            let stored = DeliveryTopic::from(&topic);
            assert_eq!(&*stored, name.as_bytes());
            assert_eq!(Arc::strong_count(&topic), if name.len() <= 14 { 1 } else { 2 });
        }
    }

    #[test]
    fn payload_roundtrip_at_inline_boundary() {
        for n in [0, 1, 7, 13, 14, 15, 16, 1024] {
            let bytes: Vec<_> = (0..n).map(|i| i as u8).collect();
            let payload = Payload::from(bytes.as_slice());
            assert_eq!(&*payload.clone(), bytes.as_slice());
            assert_eq!(&*payload.retained(), bytes.as_slice());
            assert_eq!(matches!(payload, Payload::Inline { .. }), n <= 14);
        }
    }

    #[test]
    fn worker_masks_preserve_mixed_batch_requirements() {
        let mut batches = Batches::new(66);
        let delivery = |qos, completion| Delivery {
            ack_index: 0,
            token: 1,
            topic: (&Arc::<str>::from("a")).into(),
            payload: Payload::from(&b"x"[..]),
            qos,
            retain: false,
            v5: None,
            completion,
        };
        batches.push(64, delivery(0, None));
        batches.push(0, delivery(0, None));
        assert!(!batches.required.contains(64));
        batches.push(64, delivery(1, None));
        batches.push(64, delivery(0, None));
        batches.push(65, delivery(0, Some(Arc::new(PublishCompletion::new(0)))));
        assert_eq!(batches.active.iter().collect::<Vec<_>>(), [0, 64, 65]);
        assert_eq!(batches.required.iter().collect::<Vec<_>>(), [64, 65]);
        assert_eq!(batches.queues[64].len(), 3);
    }

    #[test]
    fn grouped_ack_masks_keep_order_and_stop_on_failed_bit() {
        let mut client = test_client();
        let mut batches = Batches::new(2);
        let sub = Subscription {
            client: ClientId {
                worker: 1,
                token: 77,
            },
            qos: 1,
            no_local: false,
            retain_as_published: false,
            sub_id: 0,
            persistent_id: None,
            #[cfg(feature = "security-preparation")]
            principal: None,
        };
        for id in 1..=67 {
            client.incoming_ids.insert(id);
            batches
                .push_single_qos1(
                    &mut client.pending_acks,
                    0,
                    id,
                    &sub,
                    &Arc::from("a"),
                    &Payload::from(&b"x"[..]),
                )
                .unwrap();
        }
        let queue = &batches.queues[1];
        assert_eq!(client.pending_acks.len(), 2);
        assert_eq!(queue.iter().filter(|d| d.meta.has_completion()).count(), 2);
        let second = queue[66].meta.completion_ref().unwrap();
        second.accepted.store(0b101, Ordering::Relaxed);
        second.complete(true);
        client.flush_ready_acks().unwrap();
        assert!(client.output.is_empty());
        let first = queue[63].meta.completion_ref().unwrap();
        first.accepted.store(u64::MAX, Ordering::Relaxed);
        first.complete(true);
        assert!(client.flush_ready_acks().is_err());
        assert_eq!(client.output.len(), 65 * 4);
        assert_eq!(&client.output[64 * 4..], &[0x40, 2, 0, 65]);
        assert!(client.incoming_ids.contains(&66));
        assert!(client.incoming_ids.contains(&67));
    }

    #[test]
    fn publisher_ack_waits_for_all_deliveries_and_propagates_failure() {
        let mut client = test_client();
        let completion = Arc::new(PublishCompletion::new(0));
        completion.add_delivery();
        completion.add_delivery();
        client.pending_acks.push_back(PendingAck {
            group: Vec::new(),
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
            group: Vec::new(),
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
            has_shared_subs: AtomicBool::new(false),
            settings:Settings::default(),
            routes: Some(routes::Routes::default()),
            router: Mutex::new(RouterState::default()),
            workers: vec![WorkerHandle {
                sender,
                wake,
                depth: AtomicUsize::new(0),
                notified: AtomicBool::new(false),
                retry_will: AtomicBool::new(false),
                retry_qos2: AtomicBool::new(false),
            }],
            metrics: pressure::Metrics::default(),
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
            None,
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
            None,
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
            None,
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

#[cfg(test)]
#[test]
fn hot_layout() {
    assert!(std::mem::align_of::<WorkerHandle>() >= 64);
    macro_rules! layout {
        ($($ty:ty),+) => {$(
            println!("{} size={} align={}", stringify!($ty), std::mem::size_of::<$ty>(), std::mem::align_of::<$ty>());
        )+};
    }
    layout!(Client, WorkerHandle, PublishCompletion, Delivery, Work, PendingAck, outgoing::Outgoing);
    println!("depth={} notified={} retry={}", std::mem::offset_of!(WorkerHandle, depth),
        std::mem::offset_of!(WorkerHandle, notified), std::mem::offset_of!(WorkerHandle, retry_qos2));
}
