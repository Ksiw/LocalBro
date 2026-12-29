use super::*;
#[cfg(test)]
mod tests {
    use super::tests_a::test_client;
    use super::*;

    #[test]
    fn delivery_meta_owns_one_completion_until_take_or_drop() {
        for sub_id in [0, 1] {
            let done = Arc::new(PublishCompletion::new(0));
            let make = || DeliveryMeta::new(None, sub_id, None, Some(done.clone()));
            let pending = make();
            assert_eq!(Arc::strong_count(&done), 2);
            drop(pending);
            assert_eq!(Arc::strong_count(&done), 1);

            let mut meta = make();
            assert!(meta.has_completion());
            let taken = meta.take_completion().unwrap();
            assert!(Arc::ptr_eq(&done, &taken));
            assert!(!meta.has_completion());
            assert!(meta.take_completion().is_none());
            assert_eq!(meta.v5().map(|v| v.sub_id), (sub_id != 0).then_some(sub_id));
            drop(meta);
            assert_eq!(Arc::strong_count(&done), 2);
            drop(taken);
            assert_eq!(Arc::strong_count(&done), 1);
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
            meta: DeliveryMeta::new(None, 0, None, completion),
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
        assert!(client.incoming_ids.contains(66));
        assert!(client.incoming_ids.contains(67));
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
        assert!(!client.incoming_ids.contains(7));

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
            settings: Settings::default(),
            routes: Some(routes::Routes::default()),
            router: Mutex::new(RouterState::default()),
            workers: vec![WorkerHandle {
                sender,
                wake,
                connecting: AtomicUsize::new(0),
                depth: AtomicUsize::new(0),
                notified: AtomicBool::new(false),
                retry_will: AtomicBool::new(false),
                retry_qos2: AtomicBool::new(false),
                takeovers: Default::default(),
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
    layout!(
        Client,
        WorkerHandle,
        PublishCompletion,
        Delivery,
        Work,
        PendingAck,
        outgoing::Outgoing
    );
    println!(
        "depth={} notified={} retry={}",
        std::mem::offset_of!(WorkerHandle, depth),
        std::mem::offset_of!(WorkerHandle, notified),
        std::mem::offset_of!(WorkerHandle, retry_qos2)
    );
}
