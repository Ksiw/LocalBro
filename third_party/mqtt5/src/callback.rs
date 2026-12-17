use crate::error::Result;
use crate::packet::publish::PublishPacket;
#[cfg(feature = "opentelemetry")]
use crate::telemetry::propagation::UserProperty;
use crate::validation::strip_shared_subscription_prefix;
use parking_lot::Mutex;
use std::collections::hash_map::DefaultHasher;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc, OnceLock};

const DISPATCH_QUEUE_CAPACITY: usize = 65_536;
const MAX_DISPATCH_WORKERS: usize = 8;

struct CallbackDispatchPool {
    senders: Box<[mpsc::SyncSender<DispatchItem>]>,
}

impl CallbackDispatchPool {
    fn new() -> Self {
        let worker_count = std::thread::available_parallelism()
            .map_or(1, std::num::NonZeroUsize::get)
            .min(MAX_DISPATCH_WORKERS);
        let queue_capacity = (DISPATCH_QUEUE_CAPACITY / worker_count).max(1);
        let mut senders = Vec::with_capacity(worker_count);
        for worker_idx in 0..worker_count {
            let (sender, receiver) = mpsc::sync_channel(queue_capacity);
            let _ = std::thread::Builder::new()
                .name(format!("mqtt5-callback-dispatch-{worker_idx}"))
                .spawn(move || {
                    while let Ok(item) = receiver.recv() {
                        CallbackManager::run_dispatch_item(item);
                    }
                });
            senders.push(sender);
        }
        Self {
            senders: senders.into_boxed_slice(),
        }
    }

    fn sender_for(&self, topic: &str) -> &mpsc::SyncSender<DispatchItem> {
        let mut hasher = DefaultHasher::new();
        topic.hash(&mut hasher);
        let index = hasher.finish() as usize % self.senders.len();
        &self.senders[index]
    }
}

/// Type alias for publish callback functions
pub type PublishCallback = Arc<dyn Fn(PublishPacket) + Send + Sync>;

/// Type alias for callback ID
pub type CallbackId = u64;

/// Entry storing callback with metadata
#[derive(Clone)]
pub(crate) struct CallbackEntry {
    id: CallbackId,
    callback: PublishCallback,
    topic_filter: String,
    dispatch_inline: bool,
}

struct DispatchItem {
    callbacks: DispatchCallbacks,
    message: PublishPacket,
    #[cfg(feature = "opentelemetry")]
    user_props: Vec<UserProperty>,
}

enum DispatchCallbacks {
    One(PublishCallback),
    Many(Vec<PublishCallback>),
}

/// Manages message callbacks for topic subscriptions
pub struct CallbackManager {
    // Dedicated bridge readers apply backpressure before acknowledging input.
    #[cfg(feature = "reactor")]
    pub(crate) bridge_sink: OnceLock<tokio::sync::mpsc::Sender<PublishPacket>>,
    /// Callbacks indexed by topic filter for exact matches
    exact_callbacks: Arc<Mutex<HashMap<String, Vec<CallbackEntry>>>>,
    /// Callbacks for wildcard subscriptions
    wildcard_callbacks: Arc<Mutex<Vec<CallbackEntry>>>,
    /// Registry of all callbacks by ID for restoration
    callback_registry: Arc<Mutex<HashMap<CallbackId, CallbackEntry>>>,
    /// Next callback ID
    next_id: Arc<AtomicU64>,
    /// Шардированный пул одного MQTT-клиента, создаётся при первой доставке.
    dispatch_pool: OnceLock<CallbackDispatchPool>,
    dropped_dispatches: AtomicU64,
}

impl CallbackManager {
    /// Creates a new callback manager
    #[must_use]
    pub fn new() -> Self {
        Self {
            exact_callbacks: Arc::new(Mutex::new(HashMap::new())),
            wildcard_callbacks: Arc::new(Mutex::new(Vec::new())),
            callback_registry: Arc::new(Mutex::new(HashMap::new())),
            next_id: Arc::new(AtomicU64::new(1)),
            #[cfg(feature = "reactor")]
            bridge_sink: OnceLock::new(),
            dispatch_pool: OnceLock::new(),
            dropped_dispatches: AtomicU64::new(0),
        }
    }

    fn dispatch_pool(&self) -> &CallbackDispatchPool {
        self.dispatch_pool.get_or_init(CallbackDispatchPool::new)
    }

    #[cfg(feature = "opentelemetry")]
    fn run_dispatch_item(item: DispatchItem) {
        use crate::telemetry::propagation;
        propagation::with_remote_context(&item.user_props, || {
            let span = tracing::info_span!(
                "message_received",
                topic = %item.message.topic_name,
                qos = ?item.message.qos,
                payload_size = item.message.payload.len(),
                retain = item.message.retain,
            );
            let _enter = span.enter();
            Self::run_callbacks(item.callbacks, item.message);
        });
    }

    #[cfg(not(feature = "opentelemetry"))]
    fn run_dispatch_item(item: DispatchItem) {
        Self::run_callbacks(item.callbacks, item.message);
    }

    fn run_callbacks(callbacks: DispatchCallbacks, message: PublishPacket) {
        match callbacks {
            DispatchCallbacks::One(callback) => callback(message),
            DispatchCallbacks::Many(callbacks) => {
                let mut callbacks = callbacks.into_iter().peekable();
                while let Some(callback) = callbacks.next() {
                    if callbacks.peek().is_some() {
                        callback(message.clone());
                    } else {
                        callback(message);
                        break;
                    }
                }
            }
        }
    }

    /// # Errors
    ///
    /// Currently infallible but returns Result for API stability.
    pub fn register_with_id(
        &self,
        topic_filter: &str,
        callback: PublishCallback,
    ) -> Result<CallbackId> {
        self.register_with_dispatch_mode(topic_filter, callback, false)
    }

    pub(crate) fn register_inline_with_id(
        &self,
        topic_filter: &str,
        callback: PublishCallback,
    ) -> Result<CallbackId> {
        self.register_with_dispatch_mode(topic_filter, callback, true)
    }

    fn register_with_dispatch_mode(
        &self,
        topic_filter: &str,
        callback: PublishCallback,
        dispatch_inline: bool,
    ) -> Result<CallbackId> {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);

        let entry = CallbackEntry {
            id,
            callback,
            topic_filter: topic_filter.to_string(),
            dispatch_inline,
        };

        self.callback_registry.lock().insert(id, entry.clone());

        self.register_internal(topic_filter, entry);

        Ok(id)
    }

    /// # Errors
    ///
    /// Returns an error if the topic filter is invalid.
    pub fn register(&self, topic_filter: &str, callback: PublishCallback) -> Result<CallbackId> {
        self.register_with_id(topic_filter, callback)
    }

    fn register_internal(&self, topic_filter: &str, entry: CallbackEntry) {
        let actual_filter = strip_shared_subscription_prefix(topic_filter).to_string();

        if actual_filter.contains('+') || actual_filter.contains('#') {
            let mut wildcards = self.wildcard_callbacks.lock();
            wildcards.push(entry);
        } else {
            let mut exact = self.exact_callbacks.lock();
            exact.entry(actual_filter).or_default().push(entry);
        }
    }

    fn get_callback(&self, id: CallbackId) -> Option<CallbackEntry> {
        self.callback_registry.lock().get(&id).cloned()
    }

    #[must_use]
    pub fn restore_callback(&self, id: CallbackId) -> bool {
        if let Some(entry) = self.get_callback(id) {
            let topic_filter = &entry.topic_filter;
            let actual_filter = strip_shared_subscription_prefix(topic_filter).to_string();

            let already_registered = if actual_filter.contains('+') || actual_filter.contains('#') {
                let wildcards = self.wildcard_callbacks.lock();
                wildcards.iter().any(|e| e.id == id)
            } else {
                let exact = self.exact_callbacks.lock();
                exact
                    .get(&actual_filter)
                    .is_some_and(|entries| entries.iter().any(|e| e.id == id))
            };

            if !already_registered {
                let topic_filter = entry.topic_filter.clone();
                self.register_internal(&topic_filter, entry);
            }
            true
        } else {
            false
        }
    }

    #[must_use]
    pub fn unregister(&self, topic_filter: &str) -> bool {
        let actual_filter = strip_shared_subscription_prefix(topic_filter);

        let mut registry = self.callback_registry.lock();
        let registry_count_before = registry.len();
        registry.retain(|_, entry| entry.topic_filter != topic_filter);
        let removed_from_registry = registry.len() < registry_count_before;
        drop(registry);

        let removed_from_callbacks = if actual_filter.contains('+') || actual_filter.contains('#') {
            let mut wildcards = self.wildcard_callbacks.lock();
            let count_before = wildcards.len();
            wildcards.retain(|entry| entry.topic_filter != topic_filter);
            wildcards.len() < count_before
        } else {
            let mut exact = self.exact_callbacks.lock();
            exact.remove(actual_filter).is_some()
        };

        removed_from_registry || removed_from_callbacks
    }

    /// # Errors
    ///
    /// Currently infallible but returns Result for API stability.
    pub fn dispatch(&self, message: &PublishPacket) -> Result<()> {
        let mut first_callback = None;
        let mut additional_callbacks = Vec::new();
        let mut first_inline_callback = None;
        let mut additional_inline_callbacks = Vec::new();

        {
            let exact = self.exact_callbacks.lock();
            if let Some(entries) = exact.get(&message.topic_name) {
                for entry in entries {
                    if entry.dispatch_inline {
                        if first_inline_callback.is_none() {
                            first_inline_callback = Some(entry.callback.clone());
                        } else {
                            additional_inline_callbacks.push(entry.callback.clone());
                        }
                    } else if first_callback.is_none() {
                        first_callback = Some(entry.callback.clone());
                    } else {
                        additional_callbacks.push(entry.callback.clone());
                    }
                }
            }
        }

        {
            let wildcards = self.wildcard_callbacks.lock();
            for entry in wildcards.iter() {
                let match_filter = strip_shared_subscription_prefix(&entry.topic_filter);
                if crate::topic_matching::matches(&message.topic_name, match_filter) {
                    if entry.dispatch_inline {
                        if first_inline_callback.is_none() {
                            first_inline_callback = Some(entry.callback.clone());
                        } else {
                            additional_inline_callbacks.push(entry.callback.clone());
                        }
                    } else if first_callback.is_none() {
                        first_callback = Some(entry.callback.clone());
                    } else {
                        additional_callbacks.push(entry.callback.clone());
                    }
                }
            }
        }

        if let Some(callback) = first_inline_callback {
            callback(message.clone());
        }
        for callback in additional_inline_callbacks {
            callback(message.clone());
        }

        let Some(first_callback) = first_callback else {
            return Ok(());
        };
        let callbacks = if additional_callbacks.is_empty() {
            DispatchCallbacks::One(first_callback)
        } else {
            additional_callbacks.insert(0, first_callback);
            DispatchCallbacks::Many(additional_callbacks)
        };

        #[cfg(feature = "opentelemetry")]
        let user_props = {
            use crate::telemetry::propagation;
            propagation::extract_user_properties(&message.properties)
        };

        let item = DispatchItem {
            callbacks,
            message: message.clone(),
            #[cfg(feature = "opentelemetry")]
            user_props,
        };

        match self
            .dispatch_pool()
            .sender_for(&item.message.topic_name)
            .try_send(item)
        {
            Ok(()) => {}
            Err(mpsc::TrySendError::Full(item)) if item.message.qos == crate::QoS::AtMostOnce => {
                self.dropped_dispatches.fetch_add(1, Ordering::Relaxed);
            }
            Err(mpsc::TrySendError::Full(item) | mpsc::TrySendError::Disconnected(item)) => {
                Self::run_dispatch_item(item)
            }
        }

        Ok(())
    }

    #[must_use]
    pub fn callback_count(&self) -> usize {
        self.callback_registry.lock().len()
    }

    #[must_use]
    pub fn dropped_dispatch_count(&self) -> u64 {
        self.dropped_dispatches.load(Ordering::Relaxed)
    }

    pub fn clear(&self) {
        self.exact_callbacks.lock().clear();
        self.wildcard_callbacks.lock().clear();
        self.callback_registry.lock().clear();
    }
}

impl Default for CallbackManager {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Properties;
    use crate::QoS;
    use std::sync::atomic::{AtomicU32, Ordering};

    #[test]
    fn inline_callback_runs_before_dispatch_returns() {
        let manager = CallbackManager::new();
        let counter = Arc::new(AtomicU32::new(0));
        let counter_for_callback = Arc::clone(&counter);
        manager
            .register_inline_with_id(
                "test/inline",
                Arc::new(move |_| {
                    counter_for_callback.fetch_add(1, Ordering::Relaxed);
                }),
            )
            .expect("register inline callback");
        let message = PublishPacket {
            topic_name: "test/inline".to_string(),
            packet_id: None,
            payload: vec![1, 2, 3].into(),
            qos: QoS::AtMostOnce,
            retain: false,
            dup: false,
            properties: Properties::default(),
            protocol_version: 5,
            stream_id: None,
        };

        manager
            .dispatch(&message)
            .expect("dispatch inline callback");

        assert_eq!(counter.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn test_exact_match_callback() {
        let manager = CallbackManager::new();
        let counter = Arc::new(AtomicU32::new(0));
        let counter_clone = Arc::clone(&counter);

        let callback: PublishCallback = Arc::new(move |_msg| {
            counter_clone.fetch_add(1, Ordering::Relaxed);
        });

        manager.register("test/topic", callback).unwrap();

        let message = PublishPacket {
            topic_name: "test/topic".to_string(),
            packet_id: None,
            payload: vec![1, 2, 3].into(),
            qos: QoS::AtMostOnce,
            retain: false,
            dup: false,
            properties: Properties::default(),
            protocol_version: 5,
            stream_id: None,
        };

        manager.dispatch(&message).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        assert_eq!(counter.load(Ordering::Relaxed), 1);

        let message2 = PublishPacket {
            topic_name: "test/other".to_string(),
            ..message.clone()
        };

        manager.dispatch(&message2).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        assert_eq!(counter.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn qos0_dispatch_queue_is_bounded() {
        let manager = CallbackManager::new();
        let callback_started = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let release_callback = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let started_for_callback = Arc::clone(&callback_started);
        let release_for_callback = Arc::clone(&release_callback);
        manager
            .register(
                "test/topic",
                Arc::new(move |_| {
                    started_for_callback.store(true, Ordering::Release);
                    while !release_for_callback.load(Ordering::Acquire) {
                        std::thread::yield_now();
                    }
                }),
            )
            .expect("register callback");
        let message = PublishPacket {
            topic_name: "test/topic".to_string(),
            packet_id: None,
            payload: Vec::new().into(),
            qos: QoS::AtMostOnce,
            retain: false,
            dup: false,
            properties: Properties::default(),
            protocol_version: 5,
            stream_id: None,
        };

        manager.dispatch(&message).expect("start callback worker");
        while !callback_started.load(Ordering::Acquire) {
            std::thread::yield_now();
        }
        for _ in 0..=DISPATCH_QUEUE_CAPACITY {
            manager.dispatch(&message).expect("dispatch message");
        }

        assert!(manager.dropped_dispatch_count() > 0);
        release_callback.store(true, Ordering::Release);
    }

    #[tokio::test]
    async fn test_wildcard_callback() {
        let manager = CallbackManager::new();
        let counter = Arc::new(AtomicU32::new(0));
        let counter_clone = Arc::clone(&counter);

        let callback: PublishCallback = Arc::new(move |_msg| {
            counter_clone.fetch_add(1, Ordering::Relaxed);
        });

        manager.register("test/+/topic", callback).unwrap();

        let message1 = PublishPacket {
            topic_name: "test/foo/topic".to_string(),
            packet_id: None,
            payload: vec![].into(),
            qos: QoS::AtMostOnce,
            retain: false,
            dup: false,
            properties: Properties::default(),
            protocol_version: 5,
            stream_id: None,
        };

        manager.dispatch(&message1).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        assert_eq!(counter.load(Ordering::Relaxed), 1);
        let message2 = PublishPacket {
            topic_name: "test/bar/topic".to_string(),
            ..message1.clone()
        };

        manager.dispatch(&message2).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        assert_eq!(counter.load(Ordering::Relaxed), 2);

        let message3 = PublishPacket {
            topic_name: "test/topic".to_string(),
            ..message1.clone()
        };

        manager.dispatch(&message3).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        assert_eq!(counter.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn test_multiple_callbacks() {
        let manager = CallbackManager::new();
        let counter1 = Arc::new(AtomicU32::new(0));
        let counter2 = Arc::new(AtomicU32::new(0));

        let counter1_clone = Arc::clone(&counter1);
        let callback1: PublishCallback = Arc::new(move |_msg| {
            counter1_clone.fetch_add(1, Ordering::Relaxed);
        });

        let counter2_clone = Arc::clone(&counter2);
        let callback2: PublishCallback = Arc::new(move |_msg| {
            counter2_clone.fetch_add(2, Ordering::Relaxed);
        });

        // Register both callbacks for same topic
        manager.register("test/topic", callback1).unwrap();
        manager.register("test/topic", callback2).unwrap();

        let message = PublishPacket {
            topic_name: "test/topic".to_string(),
            packet_id: None,
            payload: vec![].into(),
            qos: QoS::AtMostOnce,
            retain: false,
            dup: false,
            properties: Properties::default(),
            protocol_version: 5,
            stream_id: None,
        };

        manager.dispatch(&message).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;

        assert_eq!(counter1.load(Ordering::Relaxed), 1);
        assert_eq!(counter2.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn test_unregister() {
        let manager = CallbackManager::new();
        let counter = Arc::new(AtomicU32::new(0));
        let counter_clone = Arc::clone(&counter);

        let callback: PublishCallback = Arc::new(move |_msg| {
            counter_clone.fetch_add(1, Ordering::Relaxed);
        });

        manager.register("test/topic", callback).unwrap();

        let message = PublishPacket {
            topic_name: "test/topic".to_string(),
            packet_id: None,
            payload: vec![].into(),
            qos: QoS::AtMostOnce,
            retain: false,
            dup: false,
            properties: Properties::default(),
            protocol_version: 5,
            stream_id: None,
        };

        manager.dispatch(&message).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        assert_eq!(counter.load(Ordering::Relaxed), 1);

        let _ = manager.unregister("test/topic");
        manager.dispatch(&message).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        assert_eq!(counter.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn test_callback_count() {
        let manager = CallbackManager::new();

        assert_eq!(manager.callback_count(), 0);

        let callback: PublishCallback = Arc::new(|_msg| {});

        manager.register("test/exact", callback.clone()).unwrap();
        assert_eq!(manager.callback_count(), 1);

        manager
            .register("test/+/wildcard", callback.clone())
            .unwrap();
        assert_eq!(manager.callback_count(), 2);

        manager.register("test/exact", callback).unwrap();
        assert_eq!(manager.callback_count(), 3); // Multiple callbacks for same topic

        manager.clear();
        assert_eq!(manager.callback_count(), 0);
    }

    #[tokio::test]
    async fn test_shared_subscription_callback() {
        let manager = CallbackManager::new();
        let counter = Arc::new(AtomicU32::new(0));
        let counter_clone = Arc::clone(&counter);

        let callback: PublishCallback = Arc::new(move |_msg| {
            counter_clone.fetch_add(1, Ordering::Relaxed);
        });

        manager
            .register("$share/workers/tasks/#", callback)
            .unwrap();

        let message = PublishPacket {
            topic_name: "tasks/job1".to_string(),
            packet_id: None,
            payload: vec![1, 2, 3].into(),
            qos: QoS::AtMostOnce,
            retain: false,
            dup: false,
            properties: Properties::default(),
            protocol_version: 5,
            stream_id: None,
        };

        manager.dispatch(&message).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        assert_eq!(counter.load(Ordering::Relaxed), 1);

        let message2 = PublishPacket {
            topic_name: "tasks/job2".to_string(),
            ..message.clone()
        };

        manager.dispatch(&message2).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        assert_eq!(counter.load(Ordering::Relaxed), 2);

        let message3 = PublishPacket {
            topic_name: "other/topic".to_string(),
            ..message.clone()
        };

        manager.dispatch(&message3).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        assert_eq!(counter.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn test_dispatch_does_not_block_on_slow_callback() {
        let manager = CallbackManager::new();
        let started = Arc::new(AtomicU32::new(0));
        let started_clone = Arc::clone(&started);

        let callback: PublishCallback = Arc::new(move |_msg| {
            started_clone.fetch_add(1, Ordering::SeqCst);
            std::thread::sleep(std::time::Duration::from_millis(100));
        });

        manager.register("test/topic", callback).unwrap();

        let message = PublishPacket {
            topic_name: "test/topic".to_string(),
            packet_id: None,
            payload: vec![].into(),
            qos: QoS::AtMostOnce,
            retain: false,
            dup: false,
            properties: Properties::default(),
            protocol_version: 5,
            stream_id: None,
        };

        let start = std::time::Instant::now();
        manager.dispatch(&message).unwrap();
        let dispatch_time = start.elapsed();

        assert!(
            dispatch_time < std::time::Duration::from_millis(50),
            "dispatch should return immediately, took {dispatch_time:?}"
        );

        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        assert_eq!(started.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_dispatch_handles_multiple_concurrent_callbacks() {
        let manager = CallbackManager::new();
        let counter = Arc::new(AtomicU32::new(0));

        for i in 0..5 {
            let counter_clone = Arc::clone(&counter);
            let callback: PublishCallback = Arc::new(move |_msg| {
                counter_clone.fetch_add(1, Ordering::SeqCst);
            });
            let topic = format!("test/topic{i}");
            manager.register(&topic, callback).unwrap();
        }

        let wildcard_counter = Arc::clone(&counter);
        let wildcard_callback: PublishCallback = Arc::new(move |_msg| {
            wildcard_counter.fetch_add(10, Ordering::SeqCst);
        });
        manager.register("test/#", wildcard_callback).unwrap();

        let message = PublishPacket {
            topic_name: "test/topic0".to_string(),
            packet_id: None,
            payload: vec![].into(),
            qos: QoS::AtMostOnce,
            retain: false,
            dup: false,
            properties: Properties::default(),
            protocol_version: 5,
            stream_id: None,
        };

        manager.dispatch(&message).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;

        assert_eq!(counter.load(Ordering::SeqCst), 11);
    }
}
