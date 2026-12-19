//! Tests for `BrokerController` and broker lifecycle.

use std::time::Duration;

use crate::config::build_mqtt5_config;
use crate::config::{BrokerBindMode, StandaloneBrokerConfig};
use crate::runner::{BrokerController, MAX_LOG_LINES};

#[test]
fn ring_buffer_log_overflow_and_since() {
    let ctrl = BrokerController::new(&crate::i18n::LangPack::default()).expect("controller");
    let total_pushed = MAX_LOG_LINES + 50;
    for i in 0..total_pushed {
        ctrl.push_log(format!("line-{i}"));
    }

    let (all, total) = ctrl.logs_since(0);
    assert_eq!(total, total_pushed);
    assert_eq!(all.len(), MAX_LOG_LINES);
    assert_eq!(all.first().map(String::as_str), Some("line-50"));
    assert_eq!(
        all.last().map(String::as_str),
        Some(format!("line-{}", total_pushed - 1).as_str())
    );

    let (tail, total2) = ctrl.logs_since(total - 5);
    assert_eq!(total2, total);
    assert_eq!(tail.len(), 5);
    assert_eq!(tail[0], format!("line-{}", total_pushed - 5));

    let (empty, total3) = ctrl.logs_since(total);
    assert_eq!(total3, total);
    assert!(empty.is_empty());
}

#[test]
fn broker_controller_start_is_running_and_stop_on_ephemeral_port() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let port = listener.local_addr().expect("local addr").port();
    drop(listener);

    let runtime_dir = std::env::temp_dir().join(format!(
        "localbro_runner_test_{}_{}",
        std::process::id(),
        port
    ));
    let cfg = StandaloneBrokerConfig {
        bind_mode: BrokerBindMode::LocalOnly,
        mqtt_port: port,
        ..Default::default()
    };
    let mqtt5_cfg = build_mqtt5_config(&cfg, &runtime_dir, &crate::i18n::ConsoleText::default())
        .expect("build mqtt5 config");

    let mut ctrl = BrokerController::new(&crate::i18n::LangPack::default()).expect("controller");
    assert!(!ctrl.is_running());

    ctrl.start(mqtt5_cfg).expect("start broker");
    assert!(ctrl.is_running());

    // Wait briefly for broker socket to become reachable.
    let addr = format!("127.0.0.1:{port}");
    let mut connected = false;
    for _ in 0..40 {
        if std::net::TcpStream::connect(&addr).is_ok() {
            connected = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(connected, "broker should accept TCP connections on {addr}");

    ctrl.stop();
    assert!(!ctrl.is_running());
    assert!(ctrl.last_error().is_none());

    let mqtt5_cfg = build_mqtt5_config(&cfg, &runtime_dir, &crate::i18n::ConsoleText::default())
        .expect("rebuild MQTT config");
    ctrl.start(mqtt5_cfg).expect("restart broker");
    ctrl.stop();
    assert!(!ctrl.is_running());
    assert!(ctrl.last_error().is_none());

    let _ = std::fs::remove_dir_all(&runtime_dir);
}

#[test]
fn unrequested_broker_exit_is_reported_as_failure() {
    let mut ctrl = BrokerController::new(&crate::i18n::LangPack::default()).expect("controller");
    let (stop_tx, _stop_rx) = tokio::sync::oneshot::channel();
    let worker = std::thread::spawn(|| {});
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while !worker.is_finished() && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(worker.is_finished());
    ctrl.stop_tx = Some(stop_tx);
    ctrl.running_task = Some(worker);

    assert!(!ctrl.is_running());
    assert!(ctrl.last_error().is_some());
}

#[test]
fn occupied_mqtt_port_is_reported_in_the_selected_language() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("reserve port");
    let addr = listener.local_addr().expect("reserved address");
    let lang = crate::i18n::LangPack::ru();
    let mut controller = BrokerController::new(&lang).expect("controller");

    let config = bro_core::broker::config::BrokerConfig::default().with_bind_address(addr);
    let error = controller
        .start(config)
        .expect_err("port is already occupied");

    assert!(error.contains(&addr.to_string()), "{error}");
    assert!(
        error.contains(&lang.console_text.io_address_in_use),
        "{error}"
    );
    for code in ["en", "zh", "es", "de", "fr", "ru"] {
        let pack = crate::i18n::LangPack::load(code).unwrap();
        controller.set_language(&pack);
        let status = controller.status_error().unwrap();
        assert!(status.contains(&addr.to_string()), "{status}");
        assert!(
            status.contains(&pack.console_text.io_address_in_use),
            "{status}"
        );
    }
    assert!(!controller.is_running());
}
