use super::*;
use crate::broker::storage::{ClientSession, MemoryBackend, StorageBackend};
use crate::packet::publish::PublishPacket;
use crate::QoS;

#[tokio::test]
async fn retained_snapshot_writes_only_on_flush_and_does_not_restore_sessions() {
    let directory = tempfile::tempdir().unwrap();
    let backend = MemoryBackend::with_retained_snapshot(directory.path())
        .await
        .unwrap();
    let packet = PublishPacket::new("state/lamp", &b"on"[..], QoS::AtLeastOnce);
    backend
        .store_retained_message("state/lamp", RetainedMessage::new(packet))
        .await
        .unwrap();
    backend
        .store_session(ClientSession::new("device", true, None))
        .await
        .unwrap();

    assert!(!directory.path().join("retained/snapshot-b.json").exists());
    backend.flush_retained().await.unwrap();
    assert!(directory.path().join("retained/snapshot-b.json").exists());

    let restored = MemoryBackend::with_retained_snapshot(directory.path())
        .await
        .unwrap();
    let message = restored
        .get_retained_message("state/lamp")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&message.payload[..], b"on");
    assert!(restored.get_session("device").await.unwrap().is_none());
}

#[tokio::test]
async fn newer_snapshot_replaces_older_and_retained_clear_survives_restart() {
    let directory = tempfile::tempdir().unwrap();
    let backend = MemoryBackend::with_retained_snapshot(directory.path())
        .await
        .unwrap();
    let packet = PublishPacket::new("state/lamp", &b"on"[..], QoS::AtLeastOnce);
    backend
        .store_retained_message("state/lamp", RetainedMessage::new(packet))
        .await
        .unwrap();
    backend.flush_retained().await.unwrap();
    backend.remove_retained_message("state/lamp").await.unwrap();
    backend.flush_retained().await.unwrap();

    let restored = MemoryBackend::with_retained_snapshot(directory.path())
        .await
        .unwrap();
    assert!(restored
        .get_retained_message("state/lamp")
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn unchanged_retained_does_not_write_another_snapshot() {
    let directory = tempfile::tempdir().unwrap();
    let backend = MemoryBackend::with_retained_snapshot(directory.path())
        .await
        .unwrap();
    let packet = PublishPacket::new("state/lamp", &b"on"[..], QoS::AtLeastOnce);
    backend
        .store_retained_message("state/lamp", RetainedMessage::new(packet))
        .await
        .unwrap();
    backend.flush_retained().await.unwrap();
    backend.flush_retained().await.unwrap();

    assert!(!directory.path().join("retained/snapshot-a.json").exists());
}

#[tokio::test]
async fn expired_retained_is_not_restored_after_restart() {
    let directory = tempfile::tempdir().unwrap();
    let backend = MemoryBackend::with_retained_snapshot(directory.path())
        .await
        .unwrap();
    let mut packet = PublishPacket::new("state/lamp", &b"on"[..], QoS::AtLeastOnce);
    packet.properties.set_message_expiry_interval(10);
    let mut message = RetainedMessage::new(packet);
    message.stored_at_secs -= 20;
    backend
        .store_retained_message("state/lamp", message)
        .await
        .unwrap();
    backend.flush_retained().await.unwrap();

    let restored = MemoryBackend::with_retained_snapshot(directory.path())
        .await
        .unwrap();
    assert!(restored
        .get_retained_message("state/lamp")
        .await
        .unwrap()
        .is_none());
}
