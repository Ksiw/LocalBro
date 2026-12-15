pub fn run_experiment(address: SocketAddr, count: usize, directory: Option<(&std::path::Path,Duration)>, stopping:Arc<AtomicBool>) -> io::Result<()> {
    let snapshot = if let Some((directory,interval)) = directory {
        let (snapshot, entries) = retained::Snapshot::open(directory)?;
        Some((snapshot,entries,interval))
    } else {None};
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
        qos2: std::env::var_os("LOCALBRO_EXPERIMENTAL_QOS2_INBOUND").is_some_and(|v|v=="1"),
        mqtt5: std::env::var_os("LOCALBRO_EXPERIMENTAL_MQTT5").is_some_and(|v|v=="1"),
        mutex: std::env::var_os("LOCALBRO_ROUTER_MUTEX").is_some_and(|v|v=="1"),
        ..Default::default()
    };
    serve(TcpListener::bind(address)?,count,stopping,settings,snapshot,
        #[cfg(feature="security-preparation")] auth,
        #[cfg(feature="security-preparation")] tls_listener,
        |address|eprintln!("Experimental MQTT 3.1.1 reactor on {address}, {count} workers"))
}

type SnapshotInput = (retained::Snapshot,HashMap<String,RetainedMessage>,Duration);

fn serve(listener:TcpListener, count:usize, stopping:Arc<AtomicBool>, settings:Settings, snapshot:Option<SnapshotInput>,
    #[cfg(feature="security-preparation")] auth:Option<Arc<security::AuthSystem>>,
    #[cfg(feature="security-preparation")] tls_listener:Option<(TcpListener,Arc<rustls::ServerConfig>)>,
    ready:impl FnOnce(SocketAddr)) -> io::Result<()> {
    if count==0 {return Err(io::ErrorKind::InvalidInput.into());}
    listener.set_nonblocking(true)?;
    let address=listener.local_addr()?;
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
        match thread::Builder::new().name(format!("mqtt-mio-{index}"))
            .spawn(move || worker(index, poll, receiver, shared)) {
            Ok(handle) => worker_threads.push(handle),
            Err(error) => {result = Err(error); stopping.store(true,Ordering::Release); break;}
        }
    }
    let snapshot_thread = snapshot.map(|(snapshot, interval)| snapshot.run(Arc::clone(&shared), interval));
    if result.is_ok() {ready(address);}
    #[cfg(feature = "security-preparation")]
    let tls_thread = tls_listener
        .map(|(listener, config)| -> io::Result<_> {
            let address = listener.local_addr()?;
            if shared.auth.is_some() {
                eprintln!("Experimental TLS listener on {address}; experimental authentication and ACL enabled");
            } else {
                eprintln!("Experimental TLS listener on {address}; anonymous, no authentication or ACL");
            }
            let shared = Arc::clone(&shared);
            let stopping = Arc::clone(&stopping);
            Ok(thread::spawn(move || {
                let mut next_worker = 0usize;
                while !stopping.load(Ordering::Relaxed) {
                    match listener.accept() {
                        Ok((stream, _)) => {
                            if stream.set_nonblocking(true).is_err()
                                || stream.set_nodelay(true).is_err()
                            {
                                continue;
                            }
                            let target = &shared.workers[next_worker % shared.workers.len()];
                            next_worker = next_worker.wrapping_add(1);
                            target.hand_off(
                                stream,
                                transport::TransportMode::Tls(Arc::clone(&config)),
                                &stopping,
                            );
                        }
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(10))
                        }
                        Err(error) => eprintln!("TLS accept: {error}"),
                    }
                }
            }))
        })
        .transpose()?;
    let ws_listener = shared.settings.ws_listener.as_ref().and_then(|l| l.try_clone().ok());
    let mut next_worker = 0usize;
    let mut last_sys = Instant::now();
    while !stopping.load(Ordering::Relaxed) {
        if shared.settings.stats.is_some() && last_sys.elapsed() >= Duration::from_secs(10) {
            publish_sys_topics(&shared);
            last_sys = Instant::now();
        }
        if let Some(ws_l) = &ws_listener {
            while let Ok((stream, _)) = ws_l.accept() {
                if stream.set_nonblocking(true).is_ok() && stream.set_nodelay(true).is_ok() {
                    let target = &shared.workers[next_worker % count];
                    next_worker = next_worker.wrapping_add(1);
                    target.hand_off(stream, transport::TransportMode::Plain, &stopping);
                }
            }
        }
        if worker_threads.iter().any(thread::JoinHandle::is_finished) {
            result=Err(io::Error::other("Mio worker exited"));
            stopping.store(true,Ordering::Release);
            break;
        }
        match listener.accept() {
            Ok((stream, _)) => {
                if stream.set_nonblocking(true).is_err() || stream.set_nodelay(true).is_err() {continue;}
                let target = &shared.workers[next_worker % count];
                next_worker = next_worker.wrapping_add(1);
                target.hand_off(stream, transport::TransportMode::Plain, &stopping);
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(10))
            }
            Err(error) => eprintln!("accept: {error}"),
        }
    }
    #[cfg(feature = "security-preparation")]
    if let Some(tls_thread) = tls_thread {
        let _ = tls_thread.join();
    }
    for worker in &shared.workers {
        if worker.sender.send(Work::Shutdown).is_ok() {
            let _ = worker.wake.wake();
        }
    }
    for worker in worker_threads {
        match worker.join() {
            Ok(Ok(())) => (),
            Ok(Err(e)) => result=Err(e),
            Err(_) => result=Err(io::Error::other("Mio worker panicked")),
        }
    }
    shared.metrics.report();
    if let Some(stats)=&shared.settings.stats {stats.clients_connected.store(0, Ordering::Relaxed);}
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
        ("$SYS/broker/version", format!("mqtt5-mio/{}", env!("CARGO_PKG_VERSION"))),
        ("$SYS/broker/uptime", format!("{} seconds", stats.uptime_seconds())),
        ("$SYS/broker/clients/connected", stats.clients_connected.load(Ordering::Relaxed).to_string()),
        ("$SYS/broker/messages/received", stats.messages_received.load(Ordering::Relaxed).to_string()),
        ("$SYS/broker/messages/sent", stats.messages_sent.load(Ordering::Relaxed).to_string()),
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

