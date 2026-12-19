//! In-memory storage backend for MQTT broker (testing only)
//!
//! Provides volatile storage for development and testing scenarios.

#[cfg(not(target_arch = "wasm32"))]
use super::retained_snapshot::RetainedSnapshot;
use super::{
    ClientSession, InflightDirection, InflightMessage, QueuedMessage, RetainedMessage,
    StorageBackend,
};
use crate::error::Result;
use crate::packet::publish::PublishPacket;
use crate::validation::topic_matches_filter;
use parking_lot::{Mutex, RwLock};
use std::collections::HashMap;
#[cfg(not(target_arch = "wasm32"))]
use std::path::Path;
use std::sync::Arc;
use tracing::debug;

type InflightMap = HashMap<String, HashMap<(u16, InflightDirection), InflightMessage>>;
pub(super) type RetainedMap = HashMap<String, Arc<RetainedMessage>>;

#[derive(Debug)]
pub struct MemoryBackend {
    retained: Arc<RwLock<RetainedMap>>,
    sessions: Arc<Mutex<HashMap<String, ClientSession>>>,
    queues: Arc<Mutex<HashMap<String, Vec<QueuedMessage>>>>,
    inflight: Arc<Mutex<InflightMap>>,
    #[cfg(not(target_arch = "wasm32"))]
    retained_snapshot: Option<RetainedSnapshot>,
}

impl MemoryBackend {
    /// Create new memory storage backend
    #[must_use]
    pub fn new() -> Self {
        Self {
            retained: Arc::new(RwLock::new(HashMap::new())),
            sessions: Arc::new(Mutex::new(HashMap::new())),
            queues: Arc::new(Mutex::new(HashMap::new())),
            inflight: Arc::new(Mutex::new(HashMap::new())),
            #[cfg(not(target_arch = "wasm32"))]
            retained_snapshot: None,
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    /// # Errors
    /// The retained snapshot cannot be loaded.
    pub async fn with_retained_snapshot(base_dir: &Path) -> Result<Self> {
        let (snapshot, messages) = RetainedSnapshot::load(&base_dir.join("retained")).await?;
        let mut backend = Self::new();
        *backend.retained.write() = messages
            .into_iter()
            .map(|(topic, message)| (topic, Arc::new(message)))
            .collect();
        backend.retained_snapshot = Some(snapshot);
        Ok(backend)
    }

    /// # Errors
    /// The retained snapshot cannot be written.
    pub async fn flush_retained(&self) -> Result<()> {
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(snapshot) = &self.retained_snapshot {
            snapshot.flush(&self.retained).await?;
        }
        Ok(())
    }

    pub(crate) fn retained_publish_packets(&self, topic_filter: &str) -> Vec<PublishPacket> {
        self.retained
            .read()
            .iter()
            .filter(|(topic, message)| {
                topic_matches_filter(topic, topic_filter) && !message.is_expired()
            })
            .map(|(_, message)| message.to_publish_packet())
            .collect()
    }

    pub(crate) fn retained_count(&self) -> usize {
        self.retained.read().len()
    }

    pub(crate) fn has_retained_message(&self, topic: &str) -> bool {
        self.retained.read().contains_key(topic)
    }
}

impl Default for MemoryBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl StorageBackend for MemoryBackend {
    fn store_retained_message(
        &self,
        topic: &str,
        message: RetainedMessage,
    ) -> impl std::future::Future<Output = Result<()>> {
        let mut retained = self.retained.write();
        retained.insert(topic.to_string(), Arc::new(message));
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(snapshot) = &self.retained_snapshot {
            snapshot.mark_dirty();
        }
        debug!("Stored retained message for topic: {}", topic);
        std::future::ready(Ok(()))
    }

    async fn get_retained_message(&self, topic: &str) -> Result<Option<RetainedMessage>> {
        let message = {
            let retained = self.retained.read();
            retained.get(topic).map(|message| message.as_ref().clone())
        };

        if let Some(ref msg) = message {
            if msg.is_expired() {
                self.remove_retained_message(topic).await?;
                return Ok(None);
            }
        }

        Ok(message)
    }

    fn remove_retained_message(
        &self,
        topic: &str,
    ) -> impl std::future::Future<Output = Result<()>> {
        let mut retained = self.retained.write();
        #[cfg(not(target_arch = "wasm32"))]
        let removed = retained.remove(topic).is_some();
        #[cfg(target_arch = "wasm32")]
        retained.remove(topic);
        #[cfg(not(target_arch = "wasm32"))]
        if removed {
            if let Some(snapshot) = &self.retained_snapshot {
                snapshot.mark_dirty();
            }
        }
        debug!("Removed retained message for topic: {}", topic);
        std::future::ready(Ok(()))
    }

    fn get_retained_messages(
        &self,
        topic_filter: &str,
    ) -> impl std::future::Future<Output = Result<Vec<(String, RetainedMessage)>>> {
        let retained = self.retained.read();
        let mut messages = Vec::new();

        for (topic, message) in retained.iter() {
            if topic_matches_filter(topic, topic_filter) && !message.is_expired() {
                messages.push((topic.clone(), message.as_ref().clone()));
            }
        }

        std::future::ready(Ok(messages))
    }

    fn store_session(
        &self,
        session: ClientSession,
    ) -> impl std::future::Future<Output = Result<()>> {
        let client_id = session.client_id.clone();
        let mut sessions = self.sessions.lock();
        sessions.insert(client_id.clone(), session);
        debug!("Stored session for client: {}", client_id);
        std::future::ready(Ok(()))
    }

    async fn get_session(&self, client_id: &str) -> Result<Option<ClientSession>> {
        let session = {
            let sessions = self.sessions.lock();
            sessions.get(client_id).cloned()
        };

        if let Some(ref sess) = session {
            if sess.is_expired() {
                self.remove_session(client_id).await?;
                return Ok(None);
            }
        }

        Ok(session)
    }

    fn remove_session(&self, client_id: &str) -> impl std::future::Future<Output = Result<()>> {
        let mut sessions = self.sessions.lock();
        sessions.remove(client_id);
        debug!("Removed session for client: {}", client_id);
        std::future::ready(Ok(()))
    }

    fn queue_message(
        &self,
        message: QueuedMessage,
    ) -> impl std::future::Future<Output = Result<()>> {
        let mut queues = self.queues.lock();
        let queue = queues.entry(message.client_id.clone()).or_default();
        queue.push(message.clone());
        debug!("Queued message for client: {}", message.client_id);
        std::future::ready(Ok(()))
    }

    fn get_queued_messages(
        &self,
        client_id: &str,
    ) -> impl std::future::Future<Output = Result<Vec<QueuedMessage>>> {
        let queues = self.queues.lock();
        std::future::ready(if let Some(messages) = queues.get(client_id) {
            let mut valid_messages = Vec::new();
            for message in messages {
                if !message.is_expired() {
                    valid_messages.push(message.clone());
                }
            }
            Ok(valid_messages)
        } else {
            Ok(Vec::new())
        })
    }

    fn remove_queued_messages(
        &self,
        client_id: &str,
    ) -> impl std::future::Future<Output = Result<()>> {
        let mut queues = self.queues.lock();
        queues.remove(client_id);
        debug!("Removed all queued messages for client: {}", client_id);
        std::future::ready(Ok(()))
    }

    fn store_inflight_message(
        &self,
        message: InflightMessage,
    ) -> impl std::future::Future<Output = Result<()>> {
        let mut inflight = self.inflight.lock();
        let entries = inflight.entry(message.client_id.clone()).or_default();
        let key = (message.packet_id, message.direction);
        entries.insert(key, message);
        std::future::ready(Ok(()))
    }

    fn get_inflight_messages(
        &self,
        client_id: &str,
    ) -> impl std::future::Future<Output = Result<Vec<InflightMessage>>> {
        let inflight = self.inflight.lock();
        std::future::ready(Ok(inflight
            .get(client_id)
            .map(|entries| {
                entries
                    .values()
                    .filter(|e| !e.is_expired())
                    .cloned()
                    .collect()
            })
            .unwrap_or_default()))
    }

    fn remove_inflight_message(
        &self,
        client_id: &str,
        packet_id: u16,
        direction: InflightDirection,
    ) -> impl std::future::Future<Output = Result<()>> {
        let mut inflight = self.inflight.lock();
        if let Some(entries) = inflight.get_mut(client_id) {
            entries.remove(&(packet_id, direction));
            if entries.is_empty() {
                inflight.remove(client_id);
            }
        }
        std::future::ready(Ok(()))
    }

    fn remove_all_inflight_messages(
        &self,
        client_id: &str,
    ) -> impl std::future::Future<Output = Result<()>> {
        let mut inflight = self.inflight.lock();
        inflight.remove(client_id);
        std::future::ready(Ok(()))
    }

    fn cleanup_expired(&self) -> impl std::future::Future<Output = Result<()>> {
        let mut removed_count = 0;

        {
            let mut retained = self.retained.write();
            let original_len = retained.len();
            retained.retain(|_, message| {
                if message.is_expired() {
                    removed_count += 1;
                    false
                } else {
                    true
                }
            });
            #[cfg(not(target_arch = "wasm32"))]
            if retained.len() != original_len {
                if let Some(snapshot) = &self.retained_snapshot {
                    snapshot.mark_dirty();
                }
            }
            #[cfg(target_arch = "wasm32")]
            let _ = original_len;
        }

        {
            let mut sessions = self.sessions.lock();
            sessions.retain(|_, session| {
                if session.is_expired() {
                    removed_count += 1;
                    false
                } else {
                    true
                }
            });
        }

        {
            let mut queues = self.queues.lock();
            for queue in queues.values_mut() {
                let original_len = queue.len();
                queue.retain(|message| !message.is_expired());
                removed_count += original_len - queue.len();
            }
            queues.retain(|_, queue| !queue.is_empty());
        }

        {
            let mut inflight = self.inflight.lock();
            for entries in inflight.values_mut() {
                let original_len = entries.len();
                entries.retain(|_, entry| !entry.is_expired());
                removed_count += original_len - entries.len();
            }
            inflight.retain(|_, entries| !entries.is_empty());
        }

        if removed_count > 0 {
            debug!("Cleaned up {} expired storage entries", removed_count);
        }

        std::future::ready(Ok(()))
    }
}
