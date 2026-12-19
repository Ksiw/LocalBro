use super::memory_backend::RetainedMap;
use super::RetainedMessage;
use crate::error::{MqttError, Result};
use parking_lot::{Mutex, RwLock};
use serde::ser::SerializeMap;
use serde::Serializer;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::Mutex as AsyncMutex;
use tracing::warn;

#[cfg(test)]
#[path = "retained_snapshot_tests.rs"]
mod tests;

#[derive(Serialize, Deserialize)]
struct SnapshotFile {
    generation: u64,
    messages: HashMap<String, RetainedMessage>,
}

#[derive(Serialize)]
struct SnapshotFileRef<'a> {
    generation: u64,
    #[serde(serialize_with = "serialize_messages")]
    messages: &'a RetainedMap,
}

fn serialize_messages<S>(
    messages: &RetainedMap,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error>
where
    S: Serializer,
{
    let mut map = serializer.serialize_map(Some(messages.len()))?;
    for (topic, message) in messages {
        map.serialize_entry(topic, message.as_ref())?;
    }
    map.end()
}

#[derive(Debug)]
struct SnapshotState {
    generation: u64,
    saved_generation: u64,
    active_slot: usize,
}

#[derive(Debug)]
pub(super) struct RetainedSnapshot {
    directory: PathBuf,
    state: Arc<Mutex<SnapshotState>>,
    flush_lock: AsyncMutex<()>,
}

impl RetainedSnapshot {
    pub(super) async fn load(directory: &Path) -> Result<(Self, HashMap<String, RetainedMessage>)> {
        tokio::fs::create_dir_all(directory)
            .await
            .map_err(|error| {
                MqttError::Io(format!("Failed to create retained directory: {error}"))
            })?;
        let mut newest: Option<(usize, SnapshotFile)> = None;
        let mut invalid_snapshot = None;
        for slot in 0..2 {
            let path = Self::slot_path(directory, slot);
            match tokio::fs::read(&path).await {
                Ok(bytes) => {
                    let snapshot: SnapshotFile = match serde_json::from_slice(&bytes) {
                        Ok(snapshot) => snapshot,
                        Err(error) => {
                            warn!("Invalid retained snapshot {}: {error}", path.display());
                            invalid_snapshot = Some(format!(
                                "Invalid retained snapshot {}: {error}",
                                path.display()
                            ));
                            continue;
                        }
                    };
                    if newest
                        .as_ref()
                        .is_none_or(|(_, current)| snapshot.generation > current.generation)
                    {
                        newest = Some((slot, snapshot));
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(MqttError::Io(format!(
                        "Failed to read retained snapshot: {error}"
                    )))
                }
            }
        }
        if newest.is_none() {
            if let Some(error) = invalid_snapshot {
                return Err(MqttError::Configuration(error));
            }
        }
        let (active_slot, mut snapshot) = newest.unwrap_or((
            0,
            SnapshotFile {
                generation: 0,
                messages: HashMap::new(),
            },
        ));
        for message in snapshot.messages.values_mut() {
            message.recompute_expiry();
        }
        let original_len = snapshot.messages.len();
        snapshot.messages.retain(|_, message| !message.is_expired());
        let generation = snapshot
            .generation
            .wrapping_add(u64::from(snapshot.messages.len() != original_len));
        let snapshot_store = Self {
            directory: directory.to_path_buf(),
            state: Arc::new(Mutex::new(SnapshotState {
                generation,
                saved_generation: snapshot.generation,
                active_slot,
            })),
            flush_lock: AsyncMutex::new(()),
        };
        Ok((snapshot_store, snapshot.messages))
    }

    pub(super) fn mark_dirty(&self) {
        let mut state = self.state.lock();
        state.generation = state.generation.wrapping_add(1);
    }

    pub(super) async fn flush(&self, retained: &Arc<RwLock<RetainedMap>>) -> Result<()> {
        let _guard = self.flush_lock.lock().await;
        let retained = Arc::clone(retained);
        let state = Arc::clone(&self.state);
        let directory = self.directory.clone();
        tokio::task::spawn_blocking(move || {
            let (generation, messages, slot) = {
                let messages = retained.read();
                let state = state.lock();
                if state.generation == state.saved_generation {
                    return Ok(());
                }
                (state.generation, messages.clone(), 1 - state.active_slot)
            };
            let path = Self::slot_path(&directory, slot);
            let temp_path = path.with_extension("tmp");
            let file = std::fs::File::create(&temp_path).map_err(|error| {
                MqttError::Io(format!("Failed to create retained snapshot: {error}"))
            })?;
            let mut writer = BufWriter::new(file);
            serde_json::to_writer(
                &mut writer,
                &SnapshotFileRef {
                    generation,
                    messages: &messages,
                },
            )
            .map_err(|error| {
                MqttError::Io(format!("Failed to write retained snapshot: {error}"))
            })?;
            writer.flush().map_err(|error| {
                MqttError::Io(format!("Failed to flush retained snapshot: {error}"))
            })?;
            writer.get_ref().sync_data().map_err(|error| {
                MqttError::Io(format!("Failed to sync retained snapshot: {error}"))
            })?;
            drop(writer);
            // Второй слот остаётся целым, если процесс завершится между удалением и переименованием.
            match std::fs::remove_file(&path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(MqttError::Io(format!(
                        "Failed to replace retained snapshot: {error}"
                    )))
                }
            }
            std::fs::rename(&temp_path, &path).map_err(|error| {
                MqttError::Io(format!("Failed to publish retained snapshot: {error}"))
            })?;
            #[cfg(unix)]
            std::fs::File::open(&directory)
                .and_then(|directory| directory.sync_all())
                .map_err(|error| {
                    MqttError::Io(format!("Failed to sync retained directory: {error}"))
                })?;
            let mut state = state.lock();
            state.saved_generation = generation;
            state.active_slot = slot;
            Ok(())
        })
        .await
        .map_err(|error| MqttError::Io(format!("Retained snapshot task failed: {error}")))?
    }

    fn slot_path(directory: &Path, slot: usize) -> PathBuf {
        directory.join(if slot == 0 {
            "snapshot-a.json"
        } else {
            "snapshot-b.json"
        })
    }
}
