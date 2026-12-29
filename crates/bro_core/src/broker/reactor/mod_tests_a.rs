use super::*;

#[test]
fn publish_topic_bytes_match_character_check() {
    for c in (0..=127).map(char::from).chain(['温', '＋', '＃', '🚀']) {
        for topic in [format!("{c}/温"), format!("я/{c}/1"), format!("a/{c}")] {
            assert_eq!(
                has_forbidden_topic_byte(&topic),
                topic.contains(['#', '+', '\0'])
            );
        }
    }
    // Empty MQTT 5 names still need Topic Alias resolution.
    assert!(!has_forbidden_topic_byte(""));
    let mut pos = 0;
    assert!(str_at(&[0, 2, 0xc0, 0x80], &mut pos).is_err());
}

pub(super) fn test_client() -> Client {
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
            connecting: AtomicUsize::new(0),
            depth: AtomicUsize::new(0),
            notified: AtomicBool::new(false),
            retry_will: AtomicBool::new(false),
            retry_qos2: AtomicBool::new(false),
            takeovers: Default::default(),
        }],
        metrics: pressure::Metrics::default(),
        experimental_qos2: true,
        experimental_mqtt5: false,
        #[cfg(feature = "security-preparation")]
        auth: None,
    };
    let source = ClientId {
        worker: 0,
        token: 1,
    };
    let mut incoming = qos2::Incoming::new(1024, 2);
    let targets = [2, 3]
        .into_iter()
        .map(|token| Qos2Target {
            session_id: None,
            session_generation: 0,
            transient: Some(ClientId { worker: 0, token }),
            qos: 2,
            retain_as_published: false,
            sub_id: 0,
        })
        .collect();
    let message = qos2::Message {
        topic: Arc::from("a"),
        payload: Payload::from(&b"x"[..]),
        retain: false,
        props: None,
        expires_at: None,
    };
    register_qos2(&mut incoming, 7, false, message, targets).unwrap();
    let mut router = RouterState::default();
    let mut drive = |finish| {
        route_qos2_release(&mut incoming, &mut router, 7, source, &shared, finish).unwrap()
    };
    let mut delivered = HashSet::new();
    for _ in 0..2 {
        assert!(!drive(false));
        let Work::Deliver(batch) = receiver.try_recv().unwrap() else {
            panic!()
        };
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
        sender.send(Work::Shutdown).unwrap();
        let mut router = RouterState::default();
        let target = ClientId {
            worker: 0,
            token: 2,
        };
        let source = ClientId {
            worker: 1,
            token: 1,
        };
        router.subscriptions.insert(
            Arc::from("a"),
            vec![Subscription {
                client: target,
                qos,
                no_local: false,
                retain_as_published: false,
                sub_id: 0,
                persistent_id: None,
                #[cfg(feature = "security-preparation")]
                principal: None,
            }],
        );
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
                connecting: AtomicUsize::new(0),
                depth: AtomicUsize::new(0),
                notified: AtomicBool::new(false),
                retry_will: AtomicBool::new(false),
                retry_qos2: AtomicBool::new(false),
                takeovers: Default::default(),
            }],
            metrics: pressure::Metrics::default(),
            experimental_qos2: true,
            experimental_mqtt5: false,
            #[cfg(feature = "security-preparation")]
            auth: None,
        };
        let mut client = test_client();
        client.connected = true;
        client
            .input
            .extend_from_slice(&[0x30 | (qos << 1), 6, 0, 1, b'a', 0, 7, b'x']);
        process_buffered_input(&mut client, source, &shared, &mut Batches::new(2)).unwrap();
        assert_eq!(client.pauses.len(), 1);
        assert!(client.pauses[0].waiting(&shared));
        assert!(matches!(receiver.recv().unwrap(), Work::Shutdown));
        assert!(!client.pauses[0].waiting(&shared));
        client.pauses.clear();
        let Work::Deliver(batch) = receiver.try_recv().unwrap() else {
            panic!()
        };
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

fn accept_target(poll: &Poll, sender: mpsc::SyncSender<Work>) -> WorkerHandle {
    WorkerHandle {
        sender,
        wake: Arc::new(Waker::new(poll.registry(), WAKE).unwrap()),
        connecting: AtomicUsize::new(0),
        depth: AtomicUsize::new(0),
        notified: AtomicBool::new(false),
        retry_will: AtomicBool::new(false),
        retry_qos2: AtomicBool::new(false),
        takeovers: Default::default(),
    }
}

#[test]
fn connection_selection_balances_both_queues_and_rotates_ties() {
    let polls = [Poll::new().unwrap(), Poll::new().unwrap()];
    let workers = polls
        .each_ref()
        .map(|poll| accept_target(poll, mpsc::sync_channel(1).0));
    assert_eq!(least_queued(&workers, 1), 1);
    workers[1].connecting.store(1, Ordering::Relaxed);
    assert_eq!(least_queued(&workers, 1), 0);
    workers[0].depth.store(2, Ordering::Relaxed);
    assert_eq!(least_queued(&workers, 0), 1);
    workers[1].depth.store(1, Ordering::Relaxed);
    assert_eq!(least_queued(&workers, 0), 0);
}

#[test]
fn accepted_connection_skips_full_worker() {
    let poll = Poll::new().unwrap();
    let other = Poll::new().unwrap();
    let (busy, backlog) = mpsc::sync_channel(1);
    let (free, receiver) = mpsc::sync_channel(1);
    busy.send(Work::Shutdown).unwrap();
    let workers = [accept_target(&poll, busy), accept_target(&other, free)];
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let peer = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (socket, _) = listener.accept().unwrap();
    let stopping = Arc::new(AtomicBool::new(false));
    let stop = Arc::clone(&stopping);
    let sender = thread::spawn(move || {
        hand_off(&workers, &mut 0, socket, TransportMode::Plain, &stop);
    });
    let received = receiver.recv_timeout(Duration::from_secs(2));
    stopping.store(true, Ordering::Release);
    sender.join().unwrap();
    assert!(matches!(backlog.try_recv(), Ok(Work::Shutdown)));
    let Work::Connect(socket, _, _) = received.unwrap() else {
        panic!("expected connection");
    };
    assert_eq!(socket.peer_addr().unwrap(), peer.local_addr().unwrap());
}

#[test]
fn accepted_connection_survives_full_worker_queue() {
    let poll = Poll::new().unwrap();
    let (sender, receiver) = mpsc::sync_channel(1);
    sender.send(Work::Shutdown).unwrap();
    let target = accept_target(&poll, sender);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let peer = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (socket, _) = listener.accept().unwrap();
    let sender_thread = thread::spawn(move || {
        hand_off(
            &[target],
            &mut 0,
            socket,
            transport::TransportMode::Plain,
            &AtomicBool::new(false),
        );
    });
    let mut events = Events::with_capacity(1);
    let mut poll = poll;
    poll.poll(&mut events, Some(Duration::from_secs(2)))
        .unwrap();
    assert!(events.iter().any(|e| e.token() == WAKE));
    assert!(matches!(receiver.recv().unwrap(), Work::Shutdown));
    let Work::Connect(received, _, _) = receiver.recv_timeout(Duration::from_secs(2)).unwrap()
    else {
        panic!("expected connection");
    };
    assert_eq!(received.peer_addr().unwrap(), peer.local_addr().unwrap());
    sender_thread.join().unwrap();
}

#[test]
fn inline_topic_keeps_utf8_bytes_and_shares_long_names() {
    for name in [
        "a",
        "топик/123",
        "12345678901234",
        "123456789012345",
        "топик/температура",
    ] {
        let topic: Arc<str> = Arc::from(name);
        let stored = DeliveryTopic::from(&topic);
        assert_eq!(&*stored, name.as_bytes());
        assert_eq!(
            Arc::strong_count(&topic),
            if name.len() <= 14 { 1 } else { 2 }
        );
    }
}

#[test]
fn plain_client_keeps_optional_handshakes_out_of_line() {
    // Guard the per-slot cost even in builds with TLS and authentication.
    assert!(std::mem::size_of::<Client>() <= 1024);
}

#[test]
fn full_subscriber_queue_evicts_oldest_qos0_and_preserves_order() {
    fn message(id: u8, qos: u8) -> Delivery {
        Delivery {
            token: 1, ack_index: 0, topic: (&Arc::<str>::from("x")).into(),
            payload: Payload::from(&[id][..]), qos, retain: false,
            meta: DeliveryMeta::new(None, 0, None, None),
        }
    }
    let mut c = test_client();
    let metrics = pressure::Metrics::default();
    let size = message(0, 0).queue_size();
    // Simulate partially written bytes plus four queue slots of byte budget.
    c.output.resize(MAX_CLIENT_OUTPUT - 4 * size + 1, 0xaa);
    c.written = 1;
    c.v5_receive_maximum = 0;
    for (id, qos) in [(1, 1), (2, 0), (3, 2), (4, 0), (5, 0)] {
        c.deliver(message(id, qos), &metrics).unwrap();
    }
    assert_eq!(metrics.output_drops.load(Ordering::Relaxed), 1);
    assert_eq!(c.pending_bytes, 4 * size);
    assert!(c.output.iter().all(|&b| b == 0xaa));
    for expected in [1, 3, 4, 5] {
        let (_, delivery) = c.pending.oldest().pop_front().unwrap();
        assert_eq!(&delivery.payload[..], &[expected]);
    }
}

#[test]
fn takeover_succeeds_with_full_worker_channel() {
    let poll = Poll::new().unwrap();
    let (sender, receiver) = mpsc::sync_channel(1);
    sender.send(Work::Shutdown).unwrap();
    let shared = Shared {
        settings: Settings::default(),
        routes: None,
        has_shared_subs: AtomicBool::new(false),
        router: Mutex::new(RouterState::default()),
        workers: vec![accept_target(&poll, sender)],
        metrics: pressure::Metrics::default(),
        experimental_qos2: false,
        experimental_mqtt5: false,
        #[cfg(feature = "security-preparation")]
        auth: None,
    };
    for token in 1..=WORK_QUEUE_CAPACITY + 1 {
        let name = format!("sensor-{token}");
        let old = ClientId { worker: 0, token };
        shared.router.lock().unwrap().connections.insert(name.clone(), old);
        let new = ClientId { worker: 0, token: token + 10000 };
        let mut client = test_client();
        finish_connect(&mut client, new, &shared, name.clone(), true, Duration::ZERO, None).unwrap();
        assert_eq!(client.output, [0x20, 2, 0, 0]);
        assert_eq!(shared.router.lock().unwrap().connections[&name], new);
    }
    assert_eq!(*shared.workers[0].takeovers.lock().unwrap(),
        (1..=WORK_QUEUE_CAPACITY + 1).collect::<Vec<_>>());
    assert!(matches!(receiver.try_recv(), Ok(Work::Shutdown)));
}

#[test]
#[ignore = "manual loopback takeover load test, requires a raised file descriptor limit"]
fn takeover_loopback_storm() {
    let stopping = AtomicBool::new(false);
    let (tx, rx) = mpsc::channel();
    thread::scope(|scope| {
        scope.spawn(|| {
            serve(bind_listener("127.0.0.1:0".parse().unwrap()).unwrap(), 4,
                &stopping, Settings::default(), None,
                #[cfg(feature = "security-preparation")]
                None,
                #[cfg(feature = "security-preparation")]
                None,
                |addr| tx.send(addr).unwrap()).unwrap();
        });
        struct Stop<'a>(&'a AtomicBool);
        impl Drop for Stop<'_> {
            fn drop(&mut self) { self.0.store(true, Ordering::Release); }
        }
        let _stop = Stop(&stopping);
        let addr = rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let wave = |count: usize| {
            let mut sockets = Vec::with_capacity(count);
            for i in 0..count {
                let mut stream = std::net::TcpStream::connect(addr).unwrap();
                stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
                let mut packet = vec![0x10, 16, 0, 4, b'M', b'Q', b'T', b'T', 4, 2, 0, 0, 0, 4];
                packet.extend_from_slice(format!("{i:04}").as_bytes());
                stream.write_all(&packet).unwrap();
                sockets.push(stream);
            }
            for stream in &mut sockets {
                let mut ack = [0; 4];
                stream.read_exact(&mut ack).unwrap();
                assert_eq!(ack, [0x20, 2, 0, 0]);
            }
            sockets
        };
        for (count, repeats) in [(500, 50), (2000, 1), (5000, 1)] {
            let mut old = wave(count);
            for _ in 0..repeats {
                let mut new = wave(count);
                for stream in &mut old {
                    assert_eq!(stream.read(&mut [0]).unwrap(), 0);
                }
                for stream in &mut new {
                    stream.write_all(&[0xc0, 0]).unwrap();
                    let mut pong = [0; 2];
                    stream.read_exact(&mut pong).unwrap();
                    assert_eq!(pong, [0xd0, 0]);
                }
                old = new;
            }
            eprintln!("verified {repeats} waves of {count} replacements");
        }
    });
}
