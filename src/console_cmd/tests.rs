use super::autocomplete::autocomplete_console;
use super::exec::{exec_core, ConsoleAction, ConsoleOutcome};
use crate::config::{BrokerUser, StandaloneBrokerConfig};
use crate::i18n::LangPack;
use crate::metrics::TelemetrySnapshot;

fn run_cmd(
    cmd: &str,
    settings: &mut StandaloneBrokerConfig,
    user_idx: &mut usize,
) -> ConsoleOutcome {
    let metrics = TelemetrySnapshot::default();
    let lang = LangPack::en();
    exec_core(cmd, settings, false, &metrics, &lang, user_idx, false)
}

#[test]
fn autocomplete_commands_keys_and_users() {
    let mut cfg = StandaloneBrokerConfig::default();
    cfg.users.push(BrokerUser {
        username: "alice".into(),
        ..Default::default()
    });
    cfg.users.push(BrokerUser {
        username: "alex".into(),
        ..Default::default()
    });

    // Unique command prefix
    let (completed, list) = autocomplete_console("shut", &cfg);
    assert_eq!(completed, "shutdown ");
    assert!(list.is_none());

    // Ambiguous command prefix
    let (completed, list) = autocomplete_console("st", &cfg);
    assert_eq!(completed, "st");
    let list = list.expect("candidates");
    assert!(list.contains(&"start".to_string()));
    assert!(list.contains(&"stop".to_string()));
    assert!(list.contains(&"status".to_string()));
    assert!(list.contains(&"stats".to_string()));

    // Setting key prefix
    let (completed, _) = autocomplete_console("get ws_p", &cfg);
    assert_eq!(completed, "get ws_port ");
    let (completed, _) = autocomplete_console("set max_sub", &cfg);
    assert_eq!(completed, "set max_subscriptions_per_client ");

    // User subcommand + username
    let (completed, _) = autocomplete_console("user genk", &cfg);
    assert_eq!(completed, "user genkey ");

    let (completed, list) = autocomplete_console("user del al", &cfg);
    assert_eq!(completed, "user del al");
    let list = list.expect("user candidates");
    assert_eq!(list.len(), 2);
}

#[test]
fn lifecycle_commands_produce_expected_actions() {
    let mut cfg = StandaloneBrokerConfig::default();
    let mut idx = 0;

    assert!(matches!(
        run_cmd("start", &mut cfg, &mut idx).action,
        Some(ConsoleAction::Start)
    ));
    assert!(matches!(
        run_cmd("stop", &mut cfg, &mut idx).action,
        Some(ConsoleAction::Stop)
    ));
    assert!(matches!(
        run_cmd("restart", &mut cfg, &mut idx).action,
        Some(ConsoleAction::Restart)
    ));
    assert!(matches!(
        run_cmd("shutdown", &mut cfg, &mut idx).action,
        Some(ConsoleAction::Shutdown)
    ));
    assert!(matches!(
        run_cmd("exit", &mut cfg, &mut idx).action,
        Some(ConsoleAction::Exit)
    ));
}

#[test]
fn get_set_and_lang_commands() {
    let mut cfg = StandaloneBrokerConfig::default();
    let mut idx = 0;

    let out = run_cmd("get port", &mut cfg, &mut idx);
    assert!(out.ok);
    assert!(out.lines.iter().any(|l| l.contains("1883")));

    let out = run_cmd("set port 1884", &mut cfg, &mut idx);
    assert!(out.ok);
    assert!(out.dirty);
    assert_eq!(cfg.mqtt_port, 1884);

    let out = run_cmd("set port 0", &mut cfg, &mut idx);
    assert!(!out.ok);

    let out = run_cmd("get max_subscriptions_per_client", &mut cfg, &mut idx);
    assert_eq!(out.lines, ["max_subscriptions_per_client = 512"]);
    let out = run_cmd("set max_subscriptions_per_client 0", &mut cfg, &mut idx);
    assert!(out.ok && out.dirty);
    assert_eq!(cfg.max_subscriptions_per_client, 0);
    let out = run_cmd("set max_subscriptions_per_client -1", &mut cfg, &mut idx);
    assert!(!out.ok);
    assert_eq!(cfg.max_subscriptions_per_client, 0);
    let out = run_cmd("help", &mut cfg, &mut idx);
    assert!(out
        .lines
        .iter()
        .any(|line| line.contains("set max_subscriptions_per_client")));

    let out = run_cmd("set ws on", &mut cfg, &mut idx);
    assert!(out.ok);
    assert!(cfg.websocket_enabled);

    let out = run_cmd("lang ru", &mut cfg, &mut idx);
    assert!(out.ok);
    let (code, _) = out.new_lang.expect("new_lang");
    assert_eq!(code, "ru");

    let out = run_cmd("lang /nonexistent_lang_12345.json", &mut cfg, &mut idx);
    assert!(!out.ok);
}

#[test]
fn console_commands_use_the_active_language_pack() {
    let cases = [
        ("en", "Usage", "Unknown"),
        ("ru", "Использование", "Неизвестный"),
        ("zh", "用法", "未知"),
        ("es", "Uso", "desconocida"),
        ("de", "Verwendung", "Unbekannter"),
        ("fr", "Utilisation", "inconnue"),
    ];
    for (code, usage, unknown) in cases {
        let lang = LangPack::load(code).unwrap();
        let mut settings = StandaloneBrokerConfig::default();
        let metrics = TelemetrySnapshot::default();
        let mut user_idx = 0;
        let mut command = |cmd| {
            exec_core(
                cmd,
                &mut settings,
                false,
                &metrics,
                &lang,
                &mut user_idx,
                false,
            )
        };
        for cmd in ["user add", "set port"] {
            let output = command(cmd);
            assert!(!output.ok);
            assert!(output.lines[0].starts_with(usage), "{code}: {cmd}");
        }
        assert!(
            command("get invalid_key").lines[0].contains(unknown),
            "{code}"
        );
        assert!(
            command("user add alice").lines[0].contains("alice"),
            "{code}"
        );
        assert!(!command("user add alice").ok, "{code}");
    }
}

#[test]
fn user_crud_and_acl_commands() {
    let mut cfg = StandaloneBrokerConfig::default();
    let mut idx = 0;

    let out = run_cmd("user add bob secret123", &mut cfg, &mut idx);
    assert!(out.ok);
    assert!(out.dirty);
    assert_eq!(cfg.users.len(), 1);
    assert_eq!(cfg.users[0].username, "bob");
    assert!(cfg.users[0].has_password());

    let out = run_cmd("user acl bob r", &mut cfg, &mut idx);
    assert!(out.ok);
    assert!(cfg.users[0].can_read);
    assert!(!cfg.users[0].can_write);

    let out = run_cmd("user disable bob", &mut cfg, &mut idx);
    assert!(out.ok);
    assert!(!cfg.users[0].enabled);

    let out = run_cmd("user enable bob", &mut cfg, &mut idx);
    assert!(out.ok);
    assert!(cfg.users[0].enabled);

    let out = run_cmd("user rename bob bobby", &mut cfg, &mut idx);
    assert!(out.ok);
    assert_eq!(cfg.users[0].username, "bobby");

    let out = run_cmd("user genkey dev1 rw", &mut cfg, &mut idx);
    assert!(out.ok);
    assert_eq!(cfg.users.len(), 2);
    assert!(out.lines.iter().any(|l| l.contains("mcb_")));

    let out = run_cmd("user del bobby", &mut cfg, &mut idx);
    assert!(out.ok);
    assert_eq!(cfg.users.len(), 1);
}
