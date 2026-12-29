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
        bind_listener(address)?,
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
    let mut accept_poll = Poll::new()?;
    let mut events = Events::with_capacity(listeners.len());
    let mut sockets = Vec::with_capacity(listeners.len());
    for (listener, mode) in listeners {
        listener.set_nonblocking(true)?;
        let mut socket = mio::net::TcpListener::from_std(listener);
        accept_poll.registry().register(&mut socket, Token(sockets.len()), Interest::READABLE)?;
        sockets.push((socket, mode));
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
            connecting: AtomicUsize::new(0),
            depth: AtomicUsize::new(0),
            notified: AtomicBool::new(false),
            retry_will: AtomicBool::new(false),
            retry_qos2: AtomicBool::new(false),
            takeovers: Default::default(),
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
        for (socket, mode) in &sockets {
            match socket.accept() {
                Ok((stream, _)) => {
                    accepted = true;
                    if stream.set_nodelay(true).is_err() {
                        continue;
                    }
                    hand_off(&shared.workers, &mut next_worker, stream.into(), mode.clone(), stopping);
                }
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                    ) => {}
                Err(e) => eprintln!("Mio accept: {e}"),
            }
        }
        // Drain all listeners before waiting for another readiness edge.
        // The timeout bounds shutdown latency when the server is idle.
        if !accepted {
            if let Err(error) = accept_poll.poll(&mut events, Some(Duration::from_millis(10))) {
                if error.kind() != io::ErrorKind::Interrupted {
                    result = Err(error);
                    break;
                }
            }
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

fn bind_listener(address: SocketAddr) -> io::Result<TcpListener> {
    use socket2::{Domain, Protocol, Socket, Type};

    // Allow bursts of completed handshakes while the accept loop is busy.
    const LISTEN_BACKLOG: i32 = 4096;
    let socket = Socket::new(Domain::for_address(address), Type::STREAM, Some(Protocol::TCP))?;
    #[cfg(not(windows))]
    socket.set_reuse_address(true)?;
    socket.bind(&address.into())?;
    socket.listen(LISTEN_BACKLOG)?;
    Ok(socket.into())
}

// Preserve round-robin order on ties. These are scheduling hints only:
// try_send remains authoritative even when a worker drains during the scan.
fn least_queued(workers: &[WorkerHandle], start: usize) -> usize {
    let mut best = start;
    let mut lowest = usize::MAX;
    for offset in 0..workers.len() {
        let index = (start + offset) % workers.len();
        let worker = &workers[index];
        let queued = worker.connecting.load(Ordering::Relaxed) + worker.depth.load(Ordering::Relaxed);
        if queued < lowest {
            best = index;
            lowest = queued;
            if lowest == 0 {
                break;
            }
        }
    }
    best
}

// Only wait when every worker queue is full.
fn hand_off(
    workers: &[WorkerHandle],
    next: &mut usize,
    stream: std::net::TcpStream,
    mode: TransportMode,
    stopping: &AtomicBool,
) {
    let mut work = Work::Connect(stream, mode, Instant::now());
    while !stopping.load(Ordering::Acquire) {
        *next = least_queued(workers, *next);
        for _ in 0..workers.len() {
            let worker = &workers[*next];
            *next = (*next + 1) % workers.len();
            // Reserve before sending: the receiver can run before try_send returns.
            worker.connecting.fetch_add(1, Ordering::Relaxed);
            match worker.sender.try_send(work) {
                Ok(()) => {
                    worker.notify();
                    return;
                }
                Err(mpsc::TrySendError::Full(pending)) => {
                    worker.connecting.fetch_sub(1, Ordering::Relaxed);
                    work = pending;
                    worker.notify();
                }
                Err(mpsc::TrySendError::Disconnected(_)) => {
                    worker.connecting.fetch_sub(1, Ordering::Relaxed);
                    return;
                }
            }
        }
        thread::sleep(Duration::from_millis(1));
    }
}
