//! Tests for daemon IPC (Unix socket only).

use std::io::Write;
use std::os::unix::fs::DirBuilderExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::sync::{Arc, Mutex};

use crate::config::StandaloneBrokerConfig;
use crate::daemon_ctl::{
    send_request_unix, spawn_unix_control_server, CtlRequest, CtlResponse, DaemonSharedState,
};
use crate::i18n::LangPack;
use crate::metrics::MetricsCollector;
use crate::runner::BrokerController;

#[test]
fn unix_ipc_roundtrip_ping_settings_state_exec_and_shutdown() {
    let base = std::env::temp_dir().join(format!(
        "localbro_ipc_test_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&base)
        .expect("create private temp dir");
    let sock_path = base.join("ctl.sock");
    let cfg_path = base.join("broker.json");
    let runtime_dir = base.join("rt");

    let text = crate::i18n::ConsoleText::default();
    let controller = BrokerController::new(&crate::i18n::LangPack::default()).expect("controller");
    let shutdown = Arc::new(tokio::sync::Notify::new());
    let shared = Arc::new(Mutex::new(DaemonSharedState {
        controller,
        settings: StandaloneBrokerConfig::default(),
        settings_rev: 1,
        lang: LangPack::en(),
        config_path: cfg_path,
        runtime_dir,
        metrics: MetricsCollector::new(),
        shutdown: Arc::clone(&shutdown),
    }));

    drop(UnixListener::bind(&sock_path).expect("create stale socket"));
    let _server = spawn_unix_control_server(sock_path.clone(), Arc::clone(&shared), &text)
        .expect("spawn unix control server");

    assert!(spawn_unix_control_server(sock_path.clone(), Arc::clone(&shared), &text).is_err());
    let mut stalled = UnixStream::connect(&sock_path).expect("connect incomplete request");
    stalled.write_all(b"\"Ping").expect("send partial request");
    let ping = send_request_unix(&sock_path, &CtlRequest::Ping, &text).expect("ping");
    assert!(matches!(ping, CtlResponse::Pong));
    drop(stalled);

    let updated = StandaloneBrokerConfig {
        mqtt_port: 1889,
        language: "ru".to_string(),
        ..Default::default()
    };
    let set_resp = send_request_unix(
        &sock_path,
        &CtlRequest::SetSettings(Box::new(updated)),
        &text,
    )
    .expect("set settings");
    assert!(matches!(set_resp, CtlResponse::Ok(_)));

    let state_resp = send_request_unix(
        &sock_path,
        &CtlRequest::GetState {
            since_log_seq: 0,
            known_settings_rev: 1,
        },
        &text,
    )
    .expect("get state");
    match state_resp {
        CtlResponse::State {
            running,
            settings,
            settings_rev,
            ..
        } => {
            assert!(!running);
            assert_eq!(settings_rev, 2);
            let s = settings.expect("updated settings returned");
            assert_eq!(s.mqtt_port, 1889);
            assert_eq!(s.language, "ru");
        }
        _ => panic!("expected CtlResponse::State"),
    }

    let exec_resp = send_request_unix(&sock_path, &CtlRequest::Exec("get port".to_string()), &text)
        .expect("exec");
    match exec_resp {
        CtlResponse::Exec { ok, lines } => {
            assert!(ok);
            assert!(lines.iter().any(|l| l.contains("1889")));
        }
        _ => panic!("expected CtlResponse::Exec"),
    }

    let set_limit = CtlRequest::Exec("set max_subscriptions_per_client 1024".into());
    let response =
        send_request_unix(&sock_path, &set_limit, &text).expect("set subscription limit");
    assert!(matches!(response, CtlResponse::Exec { ok: true, .. }));
    let get_limit = CtlRequest::Exec("get max_subscriptions_per_client".into());
    let response =
        send_request_unix(&sock_path, &get_limit, &text).expect("get subscription limit");
    assert!(matches!(response, CtlResponse::Exec { ok: true, lines }
        if lines == ["max_subscriptions_per_client = 1024"]));
    let response =
        send_request_unix(&sock_path, &CtlRequest::Save, &text).expect("save subscription limit");
    assert!(matches!(response, CtlResponse::Ok(_)));
    let config =
        crate::config::load_config_file(&base.join("broker.json"), &text).expect("read config");
    assert!(
        matches!(config, crate::config::LoadedConfig::Standalone { settings, .. }
        if settings.max_subscriptions_per_client == 1024)
    );

    let shutdown_resp =
        send_request_unix(&sock_path, &CtlRequest::Shutdown, &text).expect("shutdown");
    assert!(matches!(shutdown_resp, CtlResponse::Ok(_)));

    let _ = std::fs::remove_dir_all(&base);
}
