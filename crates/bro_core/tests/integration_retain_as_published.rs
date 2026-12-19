use bro_core::broker::router::MessageRouter;
use bro_core::packet::publish::PublishPacket;
use bro_core::time::Duration;
use bro_core::types::ProtocolVersion;
use bro_core::QoS;
use std::sync::Arc;

use tokio::time::timeout;

#[tokio::test]
async fn test_retain_as_published_false_clears_retain_flag() {
    let router = Arc::new(MessageRouter::new());

    let (tx, rx) = flume::bounded(10);
    let (dtx, _drx) = tokio::sync::oneshot::channel();

    router
        .register_client("subscriber".to_string(), tx, dtx)
        .await;

    router
        .subscribe(
            "subscriber".to_string(),
            "test/topic".to_string(),
            QoS::AtMostOnce,
            None,
            false,
            false,
            0,
            ProtocolVersion::V5,
            false,
            None,
        )
        .await
        .unwrap();

    let mut packet = PublishPacket::new(
        "test/topic".to_string(),
        &b"test message"[..],
        QoS::AtMostOnce,
    );
    packet.retain = true;
    router.route_message(&packet, Some("publisher")).await;

    let received = timeout(Duration::from_millis(100), rx.recv_async())
        .await
        .expect("timeout")
        .expect("message");
    assert!(!received.publish.retain, "retain flag should be cleared");
}

#[tokio::test]
async fn test_retain_as_published_true_preserves_retain_flag() {
    let router = Arc::new(MessageRouter::new());

    let (tx, rx) = flume::bounded(10);
    let (dtx, _drx) = tokio::sync::oneshot::channel();

    router
        .register_client("subscriber".to_string(), tx, dtx)
        .await;

    router
        .subscribe(
            "subscriber".to_string(),
            "test/topic".to_string(),
            QoS::AtMostOnce,
            None,
            false,
            true,
            0,
            ProtocolVersion::V5,
            false,
            None,
        )
        .await
        .unwrap();

    let mut packet = PublishPacket::new(
        "test/topic".to_string(),
        &b"test message"[..],
        QoS::AtMostOnce,
    );
    packet.retain = true;
    router.route_message(&packet, Some("publisher")).await;

    let received = timeout(Duration::from_millis(100), rx.recv_async())
        .await
        .expect("timeout")
        .expect("message");
    assert!(received.publish.retain, "retain flag should be preserved");
}
