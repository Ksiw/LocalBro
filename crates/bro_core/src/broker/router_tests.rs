use super::*;

#[tokio::test]
async fn exact_subscription_does_not_hide_message_from_wildcard_subscriber() {
    let router = MessageRouter::new();
    let (explorer_tx, explorer_rx) = flume::bounded(1);
    let (pilot_tx, pilot_rx) = flume::bounded(1);
    let (explorer_disconnect, _explorer_disconnected) = tokio::sync::oneshot::channel();
    let (pilot_disconnect, _pilot_disconnected) = tokio::sync::oneshot::channel();
    router
        .register_client("explorer".to_string(), explorer_tx, explorer_disconnect)
        .await;
    router
        .register_client("pilot".to_string(), pilot_tx, pilot_disconnect)
        .await;

    for (client, filter) in [("explorer", "#"), ("pilot", "Звук")] {
        router
            .subscribe(
                client.to_string(),
                filter.to_string(),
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
            .expect("subscribe");
    }

    router
        .route_message(
            &PublishPacket::new("Звук", &b"1"[..], QoS::AtMostOnce),
            None,
        )
        .await;

    assert_eq!(
        pilot_rx
            .try_recv()
            .expect("pilot message")
            .publish
            .topic_name,
        "Звук"
    );
    assert_eq!(
        explorer_rx
            .try_recv()
            .expect("explorer message")
            .publish
            .topic_name,
        "Звук"
    );
}

#[tokio::test]
async fn exact_subscription_respects_no_local() {
    let router = MessageRouter::new();
    let (sender, receiver) = flume::bounded(1);
    let (disconnect, _disconnected) = tokio::sync::oneshot::channel();
    router
        .register_client("publisher".to_string(), sender, disconnect)
        .await;
    router
        .subscribe(
            "publisher".to_string(),
            "Звук".to_string(),
            QoS::AtMostOnce,
            None,
            true,
            false,
            0,
            ProtocolVersion::V5,
            false,
            None,
        )
        .await
        .expect("subscribe");

    router
        .route_message_local_only(
            &PublishPacket::new("Звук", &b"1"[..], QoS::AtMostOnce),
            Some("publisher"),
        )
        .await;

    assert!(receiver.try_recv().is_err());

    router
        .route_message_local_only(
            &PublishPacket::new("Звук", &b"2"[..], QoS::AtMostOnce),
            Some("other"),
        )
        .await;
    let received = receiver.try_recv().expect("message from other client");
    assert_eq!(&received.publish.payload[..], b"2");
}

#[tokio::test]
async fn direct_delivery_records_latency_with_one_client() {
    let router = MessageRouter::new();
    let (sender, receiver) = flume::bounded(128);
    let (disconnect, _disconnected) = tokio::sync::oneshot::channel();
    router
        .register_client("listener".to_string(), sender, disconnect)
        .await;
    router
        .subscribe(
            "listener".to_string(),
            "Звук".to_string(),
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
        .expect("subscribe");

    let publish = PublishPacket::new("Звук", &b"1"[..], QoS::AtMostOnce);
    for _ in 0..65 {
        router.route_message_local_only(&publish, None).await;
    }

    let stats = router.fanout_stats();
    assert_eq!(receiver.len(), 65);
    assert_eq!(stats.queued, 65);
    assert!(stats.latency_samples >= 2);
    assert!(stats.latency_avg_ns > 0);
}

#[tokio::test]
async fn exact_and_root_wildcard_deliver_once_to_same_client() {
    let router = MessageRouter::new();
    let (sender, receiver) = flume::bounded(2);
    let (disconnect, _disconnected) = tokio::sync::oneshot::channel();
    router
        .register_client("listener".to_string(), sender, disconnect)
        .await;
    for filter in ["Звук", "#"] {
        router
            .subscribe(
                "listener".to_string(),
                filter.to_string(),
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
            .expect("subscribe");
    }

    router
        .route_message_local_only(
            &PublishPacket::new("Звук", &b"1"[..], QoS::AtMostOnce),
            None,
        )
        .await;

    assert_eq!(receiver.len(), 1);
}

#[tokio::test]
async fn root_wildcard_without_exact_subscription_delivers_message() {
    let router = MessageRouter::new();
    let (sender, receiver) = flume::bounded(1);
    let (disconnect, _disconnected) = tokio::sync::oneshot::channel();
    router
        .register_client("listener".to_string(), sender, disconnect)
        .await;
    router
        .subscribe(
            "listener".to_string(),
            "#".to_string(),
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
        .expect("subscribe");

    router
        .route_message_local_only(
            &PublishPacket::new("Звук", &b"1"[..], QoS::AtMostOnce),
            None,
        )
        .await;

    assert_eq!(
        receiver.try_recv().expect("message").publish.topic_name,
        "Звук"
    );
}

#[tokio::test]
async fn root_wildcard_without_exact_subscription_respects_no_local() {
    let router = MessageRouter::new();
    let (sender, receiver) = flume::bounded(1);
    let (disconnect, _disconnected) = tokio::sync::oneshot::channel();
    router
        .register_client("publisher".to_string(), sender, disconnect)
        .await;
    router
        .subscribe(
            "publisher".to_string(),
            "#".to_string(),
            QoS::AtMostOnce,
            None,
            true,
            false,
            0,
            ProtocolVersion::V5,
            false,
            None,
        )
        .await
        .expect("subscribe");

    router
        .route_message_local_only(
            &PublishPacket::new("Звук", &b"1"[..], QoS::AtMostOnce),
            Some("publisher"),
        )
        .await;

    assert!(receiver.try_recv().is_err());
}

#[tokio::test]
async fn root_wildcard_does_not_hide_special_exact_subscription() {
    let router = MessageRouter::new();
    let (wildcard_tx, wildcard_rx) = flume::bounded(1);
    let (exact_tx, exact_rx) = flume::bounded(1);
    let (wildcard_disconnect, _wildcard_disconnected) = tokio::sync::oneshot::channel();
    let (exact_disconnect, _exact_disconnected) = tokio::sync::oneshot::channel();
    router
        .register_client("wildcard".to_string(), wildcard_tx, wildcard_disconnect)
        .await;
    router
        .register_client("exact".to_string(), exact_tx, exact_disconnect)
        .await;
    for (client, filter, no_local) in [("wildcard", "#", false), ("exact", "Звук", true)] {
        router
            .subscribe(
                client.to_string(),
                filter.to_string(),
                QoS::AtMostOnce,
                None,
                no_local,
                false,
                0,
                ProtocolVersion::V5,
                false,
                None,
            )
            .await
            .expect("subscribe");
    }

    router
        .route_message_local_only(
            &PublishPacket::new("Звук", &b"1"[..], QoS::AtMostOnce),
            Some("other"),
        )
        .await;

    assert_eq!(wildcard_rx.len(), 1);
    assert_eq!(exact_rx.len(), 1);
}

#[tokio::test]
async fn reused_client_slot_does_not_replace_another_subscriber() {
    let router = MessageRouter::new();
    let mut receivers = HashMap::new();
    for client in ["first", "removed", "listener"] {
        let (sender, receiver) = flume::bounded(1);
        let (disconnect, _disconnected) = tokio::sync::oneshot::channel();
        router
            .register_client(client.to_string(), sender, disconnect)
            .await;
        receivers.insert(client, receiver);
    }
    router
        .subscribe(
            "listener".to_string(),
            "#".to_string(),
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
        .expect("subscribe");
    router.unregister_client("removed").await;

    let (new_sender, new_receiver) = flume::bounded(1);
    let (disconnect, _disconnected) = tokio::sync::oneshot::channel();
    router
        .register_client("new".to_string(), new_sender, disconnect)
        .await;
    router
        .route_message_local_only(
            &PublishPacket::new("Звук", &b"1"[..], QoS::AtMostOnce),
            None,
        )
        .await;

    assert_eq!(receivers["listener"].len(), 1);
    assert!(new_receiver.try_recv().is_err());
}

#[tokio::test]
async fn special_root_wildcard_keeps_no_local_rule() {
    let router = MessageRouter::new();
    let (publisher_tx, publisher_rx) = flume::bounded(2);
    let (listener_tx, listener_rx) = flume::bounded(2);
    let (publisher_disconnect, _publisher_disconnected) = tokio::sync::oneshot::channel();
    let (listener_disconnect, _listener_disconnected) = tokio::sync::oneshot::channel();
    router
        .register_client("publisher".to_string(), publisher_tx, publisher_disconnect)
        .await;
    router
        .register_client("listener".to_string(), listener_tx, listener_disconnect)
        .await;
    for (client, filter, no_local) in [("publisher", "#", true), ("listener", "Звук", false)] {
        router
            .subscribe(
                client.to_string(),
                filter.to_string(),
                QoS::AtMostOnce,
                None,
                no_local,
                false,
                0,
                ProtocolVersion::V5,
                false,
                None,
            )
            .await
            .expect("subscribe");
    }

    router
        .route_message_local_only(
            &PublishPacket::new("Звук", &b"1"[..], QoS::AtMostOnce),
            Some("publisher"),
        )
        .await;

    assert!(publisher_rx.try_recv().is_err());
    assert_eq!(listener_rx.len(), 1);
}

#[tokio::test]
async fn memory_storage_is_the_only_retained_set() {
    let storage = Arc::new(DynamicStorage::Memory(
        crate::broker::storage::MemoryBackend::new(),
    ));
    let router = MessageRouter::with_storage(Arc::clone(&storage));
    router.initialize().await.unwrap();

    let publish = PublishPacket::new("state/lamp", &b"on"[..], QoS::AtLeastOnce).with_retain(true);
    router.route_message_local_only(&publish, None).await;

    assert!(router.retained_messages.read().await.is_empty());
    assert!(router.has_retained_message("state/lamp").await);
    assert_eq!(router.retained_count().await, 1);
    assert_eq!(
        &router.get_retained_messages("state/#").await[0].payload[..],
        b"on"
    );

    let clear = PublishPacket::new("state/lamp", &b""[..], QoS::AtLeastOnce).with_retain(true);
    router.route_message_local_only(&clear, None).await;
    assert!(!router.has_retained_message("state/lamp").await);
    assert_eq!(router.retained_count().await, 0);
}

#[tokio::test]
async fn memory_storage_preloaded_retained_is_visible_without_router_copy() {
    let storage = Arc::new(DynamicStorage::Memory(
        crate::broker::storage::MemoryBackend::new(),
    ));
    storage
        .store_retained_message(
            "state/lamp",
            RetainedMessage::new(
                PublishPacket::new("state/lamp", &b"on"[..], QoS::AtLeastOnce).with_retain(true),
            ),
        )
        .await
        .unwrap();
    let router = MessageRouter::with_storage(storage);
    router.initialize().await.unwrap();

    assert!(router.retained_messages.read().await.is_empty());
    assert_eq!(router.get_retained_messages("state/#").await.len(), 1);
}

#[tokio::test]
async fn fast_qos0_handles_mqtt311_and_falls_back_for_mixed_versions() {
    let router = MessageRouter::new();
    let (tx311, rx311) = flume::bounded(4);
    let (tx5, rx5) = flume::bounded(4);
    let (disconnect311, _) = tokio::sync::oneshot::channel();
    let (disconnect5, _) = tokio::sync::oneshot::channel();
    router
        .register_client("v311".into(), tx311, disconnect311)
        .await;
    router.register_client("v5".into(), tx5, disconnect5).await;

    router
        .subscribe(
            "v311".into(),
            "sensor".into(),
            QoS::AtMostOnce,
            None,
            false,
            false,
            0,
            ProtocolVersion::V311,
            false,
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        router
            .exact_bitmasks
            .load()
            .get("sensor")
            .unwrap()
            .protocol_version,
        4
    );

    let mut publish = PublishPacket::new("sensor", &b"x"[..], QoS::AtMostOnce);
    publish.protocol_version = 4;
    router.route_message(&publish, None).await;
    assert_eq!(rx311.try_recv().unwrap().publish.protocol_version, 4);

    router
        .subscribe(
            "v5".into(),
            "sensor".into(),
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
    assert!(router.exact_bitmasks.load().get("sensor").is_none());
    router.route_message(&publish, None).await;
    assert_eq!(rx311.try_recv().unwrap().publish.protocol_version, 4);
    assert_eq!(rx5.try_recv().unwrap().publish.protocol_version, 5);
}
