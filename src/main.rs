mod cat_pet;
mod config;
mod console_cmd;
mod daemon_ctl;
mod file_picker;
mod i18n;
mod metrics;
mod runner;
mod tui;

use std::error::Error;
use std::io::{BufRead, IsTerminal, Write};
use std::path::{Path, PathBuf};

use config::{load_config_file, save_standalone_config, LoadedConfig, StandaloneBrokerConfig};
use daemon_ctl::{
    default_socket_path, require_live_socket, send_request_unix, CtlRequest, CtlResponse,
};
use i18n::{message, LangPack};
use runner::{run_daemon_with_control, run_headless};

const DEFAULT_CONFIG_NAME: &str = "broker.json";

fn default_config_path() -> PathBuf {
    #[cfg(windows)]
    if let Some(local_app_data) = std::env::var_os("LOCALAPPDATA") {
        return PathBuf::from(local_app_data)
            .join("LocalBro")
            .join(DEFAULT_CONFIG_NAME);
    }
    PathBuf::from(DEFAULT_CONFIG_NAME)
}

fn cli_language(explicit: Option<&str>, config: Option<&Path>) -> Result<LangPack, String> {
    let path = config
        .map(Path::to_path_buf)
        .unwrap_or_else(default_config_path);
    #[derive(serde::Deserialize)]
    struct LanguageSetting {
        language: Option<String>,
    }
    let spec = std::fs::read_to_string(path)
        .ok()
        .and_then(|json| serde_json::from_str::<LanguageSetting>(&json).ok())
        .and_then(|setting| setting.language);
    let configured = spec
        .as_deref()
        .and_then(|value| LangPack::load(value).ok())
        .unwrap_or_default();
    match explicit {
        Some(spec) => LangPack::load_for(spec, &configured.console_text),
        None => Ok(configured),
    }
}

enum Mode {
    Auto,
    Tui,
    Headless,
    Managed,
}

fn main() -> std::process::ExitCode {
    match run() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            std::process::ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), Box<dyn Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info"))
        .try_init()
        .ok();

    let mut args = std::env::args().skip(1).peekable();
    let mut config_path: Option<PathBuf> = None;
    let mut mode = Mode::Auto;
    let mut init_mode = false;
    let mut check_mode = false;
    let mut attach_mode = false;
    let mut socket_path: Option<PathBuf> = None;
    let mut lang_override: Option<String> = None;
    let mut export_lang_path: Option<PathBuf> = None;
    let mut ctl_mode = false;
    let mut ctl_json = false;
    let mut help = false;
    let mut version = false;
    let mut ctl_args: Vec<String> = Vec::new();

    while let Some(arg) = args.next() {
        let missing_value = |option: &str| {
            let lang =
                cli_language(lang_override.as_deref(), config_path.as_deref()).unwrap_or_default();
            message(&lang.console_text.missing_value, option)
        };
        if ctl_mode {
            match arg.as_str() {
                "--socket" => {
                    let p = args.next().ok_or_else(|| missing_value("--socket"))?;
                    socket_path = Some(PathBuf::from(p));
                }
                "--json" => ctl_json = true,
                _ => ctl_args.push(arg),
            }
            continue;
        }
        match arg.as_str() {
            "-h" | "--help" => help = true,
            "-V" | "--version" => version = true,
            "ctl" | "--ctl" => ctl_mode = true,
            "--json" => ctl_json = true,
            "--config" | "-c" => {
                let p = args.next().ok_or_else(|| missing_value("--config"))?;
                config_path = Some(PathBuf::from(p));
            }
            "--tui" => mode = Mode::Tui,
            "--attach" => {
                mode = Mode::Tui;
                attach_mode = true;
            }
            "--socket" => {
                let p = args.next().ok_or_else(|| missing_value("--socket"))?;
                socket_path = Some(PathBuf::from(p));
            }
            "--headless" => mode = Mode::Headless,
            "--managed" => mode = Mode::Managed,
            "--lang" => {
                let l = args.next().ok_or_else(|| missing_value("--lang"))?;
                lang_override = Some(l);
            }
            "--export-lang" => {
                let p = args.next().ok_or_else(|| missing_value("--export-lang"))?;
                export_lang_path = Some(PathBuf::from(p));
            }
            "--init" => {
                init_mode = true;
                if let Some(next) = args.peek() {
                    if !next.starts_with('-') {
                        if let Some(p) = args.next() {
                            config_path = Some(PathBuf::from(p));
                        }
                    }
                }
            }
            "--check" => {
                check_mode = true;
                if let Some(next) = args.peek() {
                    if !next.starts_with('-') {
                        if let Some(p) = args.next() {
                            config_path = Some(PathBuf::from(p));
                        }
                    }
                }
            }
            other if !other.starts_with('-') && config_path.is_none() => {
                config_path = Some(PathBuf::from(other));
            }
            other => {
                let lang = cli_language(lang_override.as_deref(), config_path.as_deref())
                    .unwrap_or_default();
                return Err(message(&lang.console_text.unknown_argument, other).into());
            }
        }
    }

    let lang = cli_language(lang_override.as_deref(), config_path.as_deref())?;
    let text = &lang.console_text;
    if help {
        println!(
            "LocalBro (localbro) v{} — {}",
            env!("CARGO_PKG_VERSION"),
            text.cli_help
        );
        return Ok(());
    }
    if version {
        println!(
            "LocalBro (localbro) {} ({})",
            env!("CARGO_PKG_VERSION"),
            text.version_credit
        );
        return Ok(());
    }
    if let Some(path) = export_lang_path {
        lang.export(&path)
            .map_err(|e| message(&text.language_failed, &e))?;
        println!("{}", message(&text.language_saved, &path.to_string_lossy()));
        return Ok(());
    }

    if init_mode {
        let target = config_path.unwrap_or_else(default_config_path);
        let default_cfg = StandaloneBrokerConfig::default();
        save_standalone_config(&target, &default_cfg, text)
            .map_err(|e| message(&text.configuration_failed, &e))?;
        println!(
            "{}",
            message(&text.config_created, &target.to_string_lossy())
        );
        return Ok(());
    }

    let resolved_path = config_path.unwrap_or_else(default_config_path);
    let runtime_dir = if let Some(state_dir) = std::env::var_os("STATE_DIRECTORY") {
        PathBuf::from(state_dir).join("data")
    } else {
        let mut path = resolved_path.as_os_str().to_os_string();
        path.push(".localbro");
        PathBuf::from(path)
    };
    let socket_path = socket_path.unwrap_or_else(default_socket_path);

    if ctl_mode {
        return run_ctl(&socket_path, &ctl_args, ctl_json, &lang);
    }

    if check_mode {
        let check = || -> Result<(), Box<dyn Error>> {
            match load_config_file(&resolved_path, text)
                .map_err(|e| message(&text.configuration_failed, &e))?
            {
                LoadedConfig::Standalone { settings, .. } => {
                    config::check_standalone_config(&settings, text)?
                }
                LoadedConfig::RawMqtt5(cfg) => {
                    cfg.validate()
                        .map_err(|error| text.mqtt_error(&error).to_string())?;
                    config::check_tls_config(&cfg, text)?;
                }
            }
            Ok(())
        };
        check().map_err(|e| message(&text.configuration_failed, &e.to_string()))?;
        println!(
            "{}",
            message(&text.config_valid, &resolved_path.to_string_lossy())
        );
        return Ok(());
    }

    let use_tui = match mode {
        Mode::Tui => true,
        Mode::Headless | Mode::Managed => false,
        Mode::Auto => std::io::stdin().is_terminal() && std::io::stdout().is_terminal(),
    };
    let managed = matches!(mode, Mode::Managed);

    if !use_tui {
        if managed {
            let mqtt5_cfg = match load_config_file(&resolved_path, text)
                .map_err(|e| message(&text.configuration_failed, &e))?
            {
                LoadedConfig::Standalone { settings, .. } => {
                    config::build_mqtt5_config(&settings, &runtime_dir, text)
                        .map_err(|error| message(&text.configuration_failed, &error))?
                }
                LoadedConfig::RawMqtt5(cfg) => *cfg,
            };
            return run_headless(mqtt5_cfg, true, &lang);
        }
        let mut settings = if resolved_path.exists() {
            match load_config_file(&resolved_path, text)
                .map_err(|e| message(&text.configuration_failed, &e))?
            {
                LoadedConfig::Standalone { settings, .. } => *settings,
                LoadedConfig::RawMqtt5(cfg) => return run_headless(*cfg, false, &lang),
            }
        } else {
            StandaloneBrokerConfig::default()
        };
        if let Some(language) = lang_override {
            settings.language = language;
        }
        return run_daemon_with_control(settings, resolved_path, runtime_dir, socket_path, lang);
    }

    let (mut settings, save_path) = if resolved_path.exists() {
        match load_config_file(&resolved_path, text)
            .map_err(|e| message(&text.configuration_failed, &e))?
        {
            LoadedConfig::Standalone { settings, path } => {
                (*settings, path.unwrap_or(resolved_path))
            }
            LoadedConfig::RawMqtt5(cfg) if !attach_mode => {
                return run_headless(*cfg, false, &lang);
            }
            LoadedConfig::RawMqtt5(_) => (StandaloneBrokerConfig::default(), resolved_path),
        }
    } else {
        (StandaloneBrokerConfig::default(), resolved_path)
    };

    let explicit_language = lang_override.is_some();
    if let Some(language) = lang_override {
        settings.language = language;
    }
    tui::run_tui(
        settings,
        save_path,
        runtime_dir,
        socket_path,
        lang,
        attach_mode,
        explicit_language,
    )
}

fn run_ctl(
    preferred_sock: &Path,
    ctl_args: &[String],
    json_out: bool,
    lang: &LangPack,
) -> Result<(), Box<dyn Error>> {
    let text = &lang.console_text;
    let sock = require_live_socket(preferred_sock, text)?;

    let send_one = |cmd: &str| -> Result<bool, Box<dyn Error>> {
        let resp = send_request_unix(&sock, &CtlRequest::Exec(cmd.to_string()), text)?;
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
            _ => Err(text.unexpected_response.clone().into()),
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
        return Err(text.command_failed.clone().into());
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
        let built = build_mqtt5_config(&cfg, &dir, &crate::i18n::ConsoleText::default())
            .expect("valid default config");
        assert_eq!(built.bind_addresses.len(), 1);
        assert_eq!(built.bind_addresses[0].to_string(), "127.0.0.1:1883");
        assert_eq!(built.storage_config.base_dir, dir.join("storage"));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
