use super::*;
use crate::config::StandaloneBrokerConfig;
use crate::i18n::LangPack;
use crate::metrics::MetricsCollector;
use crate::runner::BrokerController;

#[test]
fn replaces_stale_token_and_requires_it_for_control() {
    let dir = std::env::temp_dir().join(format!("localbro-test-{}", generate_device_key()));
    fs::create_dir(&dir).expect("create test directory");
    let path = dir.join("localbro.ctl");
    fs::write(&path, "old plaintext token").expect("write legacy token");
    let token = generate_device_key();
    publish_token(&path, &token).expect("replace legacy token");
    let persisted = read_token(&path).expect("decrypt token");
    assert!(persisted == token);
    assert_ne!(
        fs::read(&path).expect("read encrypted file"),
        token.as_bytes()
    );

    let listener = bind_control(SocketAddr::new(CONTROL_ADDR.ip(), 0)).expect("bind control port");
    let addr = listener.local_addr().expect("local address");
    assert!(bind_control(addr).is_err());

    let state = Mutex::new(DaemonSharedState {
        controller: BrokerController::new(&crate::i18n::LangPack::default()).expect("controller"),
        settings: StandaloneBrokerConfig::default(),
        settings_rev: 1,
        lang: LangPack::en(),
        config_path: dir.join("broker.json"),
        runtime_dir: dir.clone(),
        metrics: MetricsCollector::new(),
        shutdown: Arc::new(tokio::sync::Notify::new()),
    });
    let server = thread::spawn(move || {
        for _ in 0..2 {
            let (stream, _) = listener.accept().expect("accept client");
            handle_connection(stream, &token, &state).expect("respond to client");
        }
    });

    let text = crate::i18n::ConsoleText::default();
    let rejected = send_request(addr, "old plaintext token", &CtlRequest::Shutdown, &text)
        .expect("receive rejection");
    let accepted = send_request(addr, &persisted, &CtlRequest::Ping, &text).expect("receive pong");
    server.join().expect("join test server");
    fs::remove_dir_all(dir).expect("remove test directory");
    assert!(matches!(rejected, CtlResponse::Err(message) if message == text.control_invalid_token));
    assert!(matches!(accepted, CtlResponse::Pong));
}
