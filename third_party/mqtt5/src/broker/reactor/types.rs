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
    sub_id: u32,
    qos: u8,
    topic: Arc<str>,
    payload: Payload,
    retain: bool,
    expires_at: Option<Instant>,
    props: Option<Arc<[u8]>>,
}

impl StoredMessage {
    fn size(&self) -> usize {
        9 + self.topic.len() + self.payload.len() + self.props.as_ref().map_or(0, |p| p.len())
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct Qos2Target {
    session_id: Option<Arc<str>>,
    session_generation: u64,
    transient: Option<ClientId>,
    qos: u8,
    retain_as_published: bool,
    sub_id: u32,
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
            self.qos2_ids.remove(packet_id);
            self.bytes -= message.size();
            self.active_ids.remove(packet_id);
            self.await_pubcomp.remove(packet_id);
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
            len: u8::try_from(bytes.len()).expect("inline payload length"),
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
        Self::Inline { len: u8::try_from(topic.len()).expect("inline topic length"), bytes }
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

const _: () = {
    fn require_send_sync<T: Send + Sync>() {}
    assert!(std::mem::align_of::<PublishCompletion>() >= 2);
    assert!(std::mem::align_of::<V5Delivery>() >= 2);
    let _ = require_send_sync::<(Arc<PublishCompletion>, Box<V5Delivery>)>;
};

/// Compact pointer-sized tagged pointer packing `Option<Arc<PublishCompletion>>` and `Option<Box<V5Delivery>>`.
/// - `None`: neither completion nor v5 metadata.
/// - `ptr` with bit 0 == 0: `Arc::into_raw(completion)` (no v5 metadata).
/// - `ptr` with bit 0 == 1: `Box::into_raw(Box::new(V5Delivery))` tagged with `| 1`.
struct DeliveryMeta(Option<std::ptr::NonNull<u8>>);

// SAFETY: the private pointer owns one Arc count or a unique Box. Both
// payloads are Send + Sync (checked above). Shared access only borrows;
// taking ownership requires &mut self and clears the corresponding slot.
unsafe impl Send for DeliveryMeta {}
// SAFETY: shared references expose only immutable borrows tied to self.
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
                // SAFETY: Arc::into_raw is non-null and aligned.
                unsafe { std::ptr::NonNull::new_unchecked(raw) }
            });
            Self(ptr)
        } else {
            let boxed = Box::into_raw(Box::new(V5Delivery {
                expiry,
                sub_id,
                props,
                completion,
            })).cast::<u8>();
            debug_assert!((boxed as usize) & 1 == 0);
            // SAFETY: Box::into_raw is non-null and setting bit zero preserves that.
            Self(Some(unsafe {
                std::ptr::NonNull::new_unchecked(boxed.map_addr(|a| a | 1))
            }))
        }
    }

    #[inline]
    fn v5(&self) -> Option<&V5Delivery> {
        let ptr = self.0?;
        if (ptr.as_ptr() as usize) & 1 != 0 {
            let real = ptr.cast::<V5Delivery>().as_ptr().map_addr(|a| a & !1);
            // SAFETY: clearing the tag restores the owned Box pointer.
            Some(unsafe { &*real })
        } else {
            None
        }
    }

    #[inline]
    fn has_completion(&self) -> bool {
        self.completion_ref().is_some()
    }

    #[inline]
    fn completion_ref(&self) -> Option<&PublishCompletion> {
        let ptr = self.0?;
        if (ptr.as_ptr() as usize) & 1 == 0 {
            // SAFETY: the untagged Arc count stays live for this borrow.
            Some(unsafe { &*(ptr.cast::<PublishCompletion>().as_ptr()) })
        } else {
            self.v5()?.completion.as_deref()
        }
    }

    #[inline]
    fn take_completion(&mut self) -> Option<Arc<PublishCompletion>> {
        let ptr = self.0?;
        if (ptr.as_ptr() as usize) & 1 == 0 {
            self.0 = None;
            // SAFETY: clearing self.0 transfers the sole owned count exactly once.
            Some(unsafe { Arc::from_raw(ptr.cast::<PublishCompletion>().as_ptr()) })
        } else {
            let real = ptr.cast::<V5Delivery>().as_ptr().map_addr(|a| a & !1);
            // SAFETY: exclusive access to the untagged Box through &mut self.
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
            // SAFETY: take removed the owned Arc count from self.
            unsafe { drop(Arc::from_raw(ptr.cast::<PublishCompletion>().as_ptr())) };
        } else {
            let real = ptr.cast::<V5Delivery>().as_ptr().map_addr(|a| a & !1);
            // SAFETY: restore the original unique Box pointer exactly once.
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
    fn complete_worker(&self, outcome: &fanout::Outcome) -> bool {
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

