mod cat_pet;
mod config;
mod console_cmd;
mod daemon_ctl;
mod file_picker;
mod i18n;
mod metrics;
mod runner;
mod tui;
mod tui_tabs;

use std::error::Error;
use std::io::{BufRead, IsTerminal, Write};
use std::path::PathBuf;

use config::{load_config_file, save_standalone_config, LoadedConfig, StandaloneBrokerConfig};
use daemon_ctl::{default_socket_path, find_live_socket, send_request_unix, CtlRequest, CtlResponse};
use runner::{run_daemon_with_control, run_headless};

const DEFAULT_CONFIG_NAME: &str = "broker.json";

fn print_help() {
    println!(
        "LocalBro (localbro) v{} — быстрый standalone MQTT 5.0 / 3.1.1 брокер с TUI (by MQTT Control RS)

Использование:
  localbro [ОПЦИИ] [CONFIG_PATH]
  localbro ctl [--socket <PATH>] [--json] <КОМАНДА... | ->

Опции:
  --config <PATH>      Путь к JSON-конфигу (по умолчанию ./broker.json)
  --tui                Запустить TUI (локально или подключиться к работающему демону)
  --attach             Подключить TUI к уже запущенному фоновому демону
  --local              Принудительно запустить локальный TUI (не подключаться к демону)
  --socket <PATH>      Путь к сокету управления демоном
  --headless           Запустить фоновый демон без TUI (с сокетом управления)
  --managed            Управляемый режим для запуска из mqtt_control_rs
  ctl <CMD... | ->     Выполнить консольную команду в работающем демоне (- = читать из stdin)
  --json               Вывод ответа ctl в формате JSON
  --init [PATH]        Создать стартовый конфиг (по умолчанию ./broker.json) и выйти
  --check [PATH]       Проверить конфиг и выйти
  --lang <CODE|FILE>   Язык (ru, en, zh, es, de, fr) или путь к JSON-файлу
  --export-lang <PATH> Выгрузить шаблон языкового пакета в JSON и выйти
  -h, --help           Показать справку
  -V, --version     Показать версию",
        env!("CARGO_PKG_VERSION")
    );
}

enum Mode {
    Auto,
    Tui,
    Headless,
    Managed,
}

fn main() -> Result<(), Box<dyn Error>> {
    let mut args = std::env::args().skip(1).peekable();
    let mut config_path: Option<PathBuf> = None;
    let mut mode = Mode::Auto;
    let mut init_mode = false;
    let mut check_mode = false;
    let mut attach_mode = false;
    let mut local_mode = false;
    let mut socket_path: Option<PathBuf> = None;
    let mut lang_override: Option<String> = None;
    let mut export_lang_path: Option<PathBuf> = None;
    let mut ctl_mode = false;
    let mut ctl_json = false;
    let mut ctl_args: Vec<String> = Vec::new();

    while let Some(arg) = args.next() {
        if ctl_mode {
            match arg.as_str() {
                "--socket" => {
                    let p = args.next().ok_or("После --socket нужно указать путь")?;
                    socket_path = Some(PathBuf::from(p));
                }
                "--json" => ctl_json = true,
                _ => ctl_args.push(arg),
            }
            continue;
        }
        match arg.as_str() {
            "-h" | "--help" => {
                print_help();
                return Ok(());
            }
            "-V" | "--version" => {
                println!("LocalBro (localbro) {} (by MQTT Control RS)", env!("CARGO_PKG_VERSION"));
                return Ok(());
            }
            "ctl" | "--ctl" => ctl_mode = true,
            "--json" => ctl_json = true,
            "--config" | "-c" => {
                let p = args.next().ok_or("После --config нужно указать путь")?;
                config_path = Some(PathBuf::from(p));
            }
            "--tui" => mode = Mode::Tui,
            "--attach" => {
                mode = Mode::Tui;
                attach_mode = true;
            }
            "--local" => {
                mode = Mode::Tui;
                local_mode = true;
            }
            "--socket" => {
                let p = args.next().ok_or("После --socket нужно указать путь")?;
                socket_path = Some(PathBuf::from(p));
            }
            "--headless" => mode = Mode::Headless,
            "--managed" => mode = Mode::Managed,
            "--lang" => {
                let l = args.next().ok_or("После --lang нужно указать ru|en|PATH")?;
                lang_override = Some(l);
            }
            "--export-lang" => {
                let p = args.next().ok_or("После --export-lang нужно указать путь")?;
                export_lang_path = Some(PathBuf::from(p));
            }
            "--init" => {
                init_mode = true;
                if let Some(next) = args.peek() {
                    if !next.starts_with('-') {
                        config_path = Some(PathBuf::from(args.next().unwrap()));
                    }
                }
            }
            "--check" => {
                check_mode = true;
                if let Some(next) = args.peek() {
                    if !next.starts_with('-') {
                        config_path = Some(PathBuf::from(args.next().unwrap()));
                    }
                }
            }
            other if !other.starts_with('-') && config_path.is_none() => {
                config_path = Some(PathBuf::from(other));
            }
            other => return Err(format!("Неизвестный аргумент: {other}").into()),
        }
    }

    if let Some(path) = export_lang_path {
        let pack = i18n::LangPack::load(lang_override.as_deref().unwrap_or("en"))?;
        pack.export(&path)?;
        println!("Языковой пакет сохранён: {}", path.display());
        return Ok(());
    }

    if init_mode {
        let target = config_path.unwrap_or_else(|| PathBuf::from(DEFAULT_CONFIG_NAME));
        let default_cfg = StandaloneBrokerConfig::default();
        save_standalone_config(&target, &default_cfg)?;
        println!("Создан конфиг брокера: {}", target.display());
        return Ok(());
    }

    let resolved_path = config_path.unwrap_or_else(|| PathBuf::from(DEFAULT_CONFIG_NAME));
    let runtime_dir = std::env::temp_dir().join("localbro_runtime");
    let socket_path = socket_path.unwrap_or_else(default_socket_path);

    if ctl_mode {
        return run_ctl(&socket_path, &ctl_args, ctl_json);
    }

    if check_mode {
        match load_config_file(&resolved_path)? {
            LoadedConfig::Standalone { settings, .. } => {
                let _ = config::build_mqtt5_config(&settings, &runtime_dir)?;
            }
            LoadedConfig::RawMqtt5(cfg) => {
                cfg.validate()?;
            }
        }
        println!("Конфиг валиден: {}", resolved_path.display());
        return Ok(());
    }

    let use_tui = match mode {
        Mode::Tui => true,
        Mode::Headless | Mode::Managed => false,
        Mode::Auto => std::io::stdin().is_terminal() && std::io::stdout().is_terminal(),
    };
    let managed = matches!(mode, Mode::Managed);

    if !use_tui {
        env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info"))
            .try_init()
            .ok();
        if managed {
            let mqtt5_cfg = match load_config_file(&resolved_path)? {
                LoadedConfig::Standalone { settings, .. } => {
                    config::build_mqtt5_config(&settings, &runtime_dir)?
                }
                LoadedConfig::RawMqtt5(cfg) => cfg,
            };
            return run_headless(mqtt5_cfg, true);
        }
        let settings = if resolved_path.exists() {
            match load_config_file(&resolved_path)? {
                LoadedConfig::Standalone { settings, .. } => settings,
                LoadedConfig::RawMqtt5(cfg) => return run_headless(cfg, false),
            }
        } else {
            StandaloneBrokerConfig::default()
        };
        return run_daemon_with_control(settings, resolved_path, runtime_dir, socket_path);
    }

    let lang_from_cfg = if resolved_path.exists() {
        match load_config_file(&resolved_path)? {
            LoadedConfig::Standalone { settings, .. } => Some(settings.language),
            LoadedConfig::RawMqtt5(cfg) if !attach_mode && !local_mode => {
                return run_headless(cfg, false);
            }
            LoadedConfig::RawMqtt5(_) => None,
        }
    } else {
        None
    };

    if !local_mode {
        if let Some(live_sock) = find_live_socket(&socket_path) {
            let lang = i18n::LangPack::load(
                lang_override
                    .as_deref()
                    .or(lang_from_cfg.as_deref())
                    .unwrap_or("en"),
            )?;
            return tui::run_tui_remote(live_sock, resolved_path, lang);
        }
    }
    if attach_mode {
        return Err(format!(
            "Фоновый демон LocalBro не найден (проверены {} и /run/localbro/localbro.sock)",
            socket_path.display()
        )
        .into());
    }

    let (settings, save_path) = if resolved_path.exists() {
        match load_config_file(&resolved_path)? {
            LoadedConfig::Standalone { settings, path } => {
                (settings, path.unwrap_or(resolved_path))
            }
            LoadedConfig::RawMqtt5(cfg) => {
                return run_headless(cfg, false);
            }
        }
    } else {
        (StandaloneBrokerConfig::default(), resolved_path)
    };

    let lang = i18n::LangPack::load(lang_override.as_deref().unwrap_or(&settings.language))?;
    let autostart = settings.auto_start;
    tui::run_tui_local(settings, save_path, runtime_dir, socket_path, lang, autostart)
}

fn run_ctl(
    preferred_sock: &PathBuf,
    ctl_args: &[String],
    json_out: bool,
) -> Result<(), Box<dyn Error>> {
    let sock = find_live_socket(preferred_sock).ok_or_else(|| {
        format!(
            "Фоновый демон LocalBro не найден (проверены {} и /run/localbro/localbro.sock)",
            preferred_sock.display()
        )
    })?;

    let send_one = |cmd: &str| -> Result<bool, Box<dyn Error>> {
        let resp = send_request_unix(&sock, &CtlRequest::Exec(cmd.to_string()))
            .map_err(|e| std::io::Error::other(e))?;
        match resp {
            CtlResponse::Exec { ok, lines } => {
                if json_out {
                    let obj = serde_json::json!({ "ok": ok, "lines": lines });
                    println!("{obj}");
                } else {
                    for line in &lines {
                        println!("{line}");
                    }
                }
                let _ = std::io::stdout().flush();
                Ok(ok)
            }
            CtlResponse::Err(e) => Err(e.into()),
            _ => Err("Неожиданный ответ демона".into()),
        }
    };

    if ctl_args.is_empty() || (ctl_args.len() == 1 && ctl_args[0] == "-") {
        let stdin = std::io::stdin();
        for line in stdin.lock().lines() {
            let cmd = line?;
            let trimmed = cmd.trim();
            if trimmed.is_empty() {
                continue;
            }
            let _ = send_one(trimmed)?;
            if matches!(trimmed, "exit" | "quit" | "shutdown") {
                break;
            }
        }
        return Ok(());
    }

    let cmd = ctl_args.join(" ");
    let ok = send_one(&cmd)?;
    if !ok {
        return Err("Команда завершилась с ошибкой".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::config::{build_mqtt5_config, StandaloneBrokerConfig};

    #[test]
    fn default_standalone_config_builds_valid_mqtt5_config() {
        let dir = std::env::temp_dir().join("mqtt_control_broker_test_default");
        let cfg = StandaloneBrokerConfig::default();
        let built = build_mqtt5_config(&cfg, &dir).expect("valid default config");
        assert_eq!(built.bind_addresses.len(), 1);
        assert_eq!(built.bind_addresses[0].port(), 1883);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
