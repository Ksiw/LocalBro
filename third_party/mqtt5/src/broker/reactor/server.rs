use transport::TransportMode;
/// # Errors
/// The snapshot, listener or reactor cannot be initialized or run.
#[expect(clippy::needless_pass_by_value, reason = "Preserve the public entry point taking an owned shutdown handle")]
pub fn run_experiment(
    address: SocketAddr,
    count: usize,
    directory: Option<(&std::path::Path, Duration)>,
    stopping: Arc<AtomicBool>,
) -> io::Result<()> {
    let snapshot = if let Some((directory, interval)) = directory {
        let (snapshot, entries) = retained::Snapshot::open(directory)?;
        Some((snapshot, entries, interval))
    } else {
        None
    };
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
        detect_ws: true,
        qos2: std::env::var_os("LOCALBRO_EXPERIMENTAL_QOS2_INBOUND").is_some_and(|v| v == "1"),
        mqtt5: std::env::var_os("LOCALBRO_EXPERIMENTAL_MQTT5").is_some_and(|v| v == "1"),
        mutex: std::env::var_os("LOCALBRO_ROUTER_MUTEX").is_some_and(|v| v == "1"),
        ..Default::default()
    };
    #[cfg(feature = "security-preparation")]
    let tls_address = tls_listener.as_ref().map(|(socket, _)| socket.local_addr()).transpose()?;
    serve(
        TcpListener::bind(address)?,
        count,
        &stopping,
        settings,
        snapshot,
        #[cfg(feature = "security-preparation")]
        auth,
        #[cfg(feature = "security-preparation")]
        tls_listener,
        |address| {
            eprintln!("Experimental MQTT 3.1.1 reactor on {address}, {count} workers");
            #[cfg(feature = "security-preparation")]
            if let Some(tls) = tls_address {
                eprintln!("Experimental TLS listener on {tls}; ready");
            }
        },
    )
}

type SnapshotInput = (
    retained::Snapshot,
    HashMap<String, RetainedMessage>,
    Duration,
);

#[cfg_attr(feature = "security-preparation", expect(clippy::too_many_arguments, reason = "Secure listeners add two optional startup parameters"))]
#[expect(clippy::too_many_lines, reason = "Listener setup and worker shutdown share resource ownership")]
fn serve(
    listener: TcpListener,
    count: usize,
    stopping: &AtomicBool,
    mut settings: Settings,
    snapshot: Option<SnapshotInput>,
    #[cfg(feature = "security-preparation")] auth: Option<Arc<security::AuthSystem>>,
    #[cfg(feature = "security-preparation")] tls_listener: Option<(
        TcpListener,
        Arc<rustls::ServerConfig>,
    )>,
    ready: impl FnOnce(SocketAddr),
) -> io::Result<()> {
    if count == 0 {
        return Err(io::ErrorKind::InvalidInput.into());
    }

    let address = listener.local_addr()?;
    let mut listeners = vec![(listener, TransportMode::Plain)];
    if let Some(ws) = settings.ws_listener.take() {
        listeners.push((ws, TransportMode::WebSocket));
    }
    #[cfg(feature = "security-preparation")]
    if let Some((tls, config)) = tls_listener {
        if let Some(wss) = settings.wss_listener.take() {
            listeners.push((wss, TransportMode::SecureWebSocket(config.clone())));
        }
        listeners.push((tls, TransportMode::Tls(config)));
    }
    if settings.wss_listener.is_some() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "WSS requires TLS",
        ));
    }
    for (listener, _) in &listeners {
        listener.set_nonblocking(true)?;
    }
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
        match thread::Builder::new()
            .name(format!("mqtt-mio-{index}"))
            .spawn(move || worker(index, poll, &receiver, &shared))
        {
            Ok(handle) => worker_threads.push(handle),
            Err(error) => {
                result = Err(error);
                stopping.store(true, Ordering::Release);
                break;
            }
        }
    }
    let snapshot_thread =
        snapshot.map(|(snapshot, interval)| snapshot.run(Arc::clone(&shared), interval));
    if result.is_ok() {
        ready(address);
    }
    let mut next_worker = 0usize;
    let mut last_sys = Instant::now();
    while !stopping.load(Ordering::Relaxed) {
        if shared.settings.stats.is_some() && last_sys.elapsed() >= Duration::from_secs(10) {
            publish_sys_topics(&shared);
            last_sys = Instant::now();
        }
        if worker_threads.iter().any(thread::JoinHandle::is_finished) {
            result = Err(io::Error::other("Mio worker exited"));
            stopping.store(true, Ordering::Release);
            break;
        }
        // A busy listener must not starve other transports or shutdown.
        let mut accepted = false;
        for (socket, mode) in &listeners {
            match socket.accept() {
                Ok((stream, _)) => {
                    accepted = true;
                    if stream.set_nonblocking(true).is_err() || stream.set_nodelay(true).is_err() {
                        continue;
                    }
                    shared.workers[next_worker % count].hand_off(stream, mode.clone(), stopping);
                    next_worker = next_worker.wrapping_add(1);
                }
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                    ) => {}
                Err(e) => eprintln!("Mio accept: {e}"),
            }
        }
        if !accepted {
            thread::sleep(Duration::from_millis(10));
        }
    }
    for worker in &shared.workers {
        if worker.sender.send(Work::Shutdown).is_ok() {
            let _ = worker.wake.wake();
        }
    }
    for worker in worker_threads {
        match worker.join() {
            Ok(Ok(())) => (),
            Ok(Err(e)) => result = Err(e),
            Err(_) => result = Err(io::Error::other("Mio worker panicked")),
        }
    }
    shared.metrics.report();
    if let Some(stats) = &shared.settings.stats {
        stats.clients_connected.store(0, Ordering::Relaxed);
    }
    if let Some((stop, handle)) = snapshot_thread {
        let _ = stop.send(());
        handle
            .join()
            .map_err(|_| io::Error::other("retained snapshot thread panicked"))??;
    }

    result
}

fn publish_sys_topics(shared: &Shared) {
    let Some(stats) = &shared.settings.stats else {
        return;
    };
    let entries = [
        (
            "$SYS/broker/version",
            format!("mqtt5-mio/{}", env!("CARGO_PKG_VERSION")),
        ),
        (
            "$SYS/broker/uptime",
            format!("{} seconds", stats.uptime_seconds()),
        ),
        (
            "$SYS/broker/clients/connected",
            stats.clients_connected.load(Ordering::Relaxed).to_string(),
        ),
        (
            "$SYS/broker/messages/received",
            stats.messages_received.load(Ordering::Relaxed).to_string(),
        ),
        (
            "$SYS/broker/messages/sent",
            stats.messages_sent.load(Ordering::Relaxed).to_string(),
        ),
    ];
    let mut router = shared.router.lock().unwrap();
    for (topic, value) in entries {
        router.retained.insert(
            topic.to_string(),
            RetainedMessage {
                payload: Arc::from(value.as_bytes()),
                qos: 0,
                expires_at: None,
                props: None,
            },
        );
    }
}
