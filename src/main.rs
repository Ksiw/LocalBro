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
use daemon_ctl::{default_socket_path, find_live_socket, send_request_unix, CtlRequest, CtlResponse};
use runner::{run_daemon_with_control, run_headless};

const DEFAULT_CONFIG_NAME: &str = "broker.json";

fn default_config_path() -> PathBuf {
    #[cfg(windows)]
    if let Some(local_app_data) = std::env::var_os("LOCALAPPDATA") {
        return PathBuf::from(local_app_data).join("LocalBro").join(DEFAULT_CONFIG_NAME);
    }
    PathBuf::from(DEFAULT_CONFIG_NAME)
}


fn print_help() {
    println!(
        "LocalBro (localbro) v{} — a fast standalone MQTT 5.0 / 3.1.1 broker with a TUI (by MQTT Control RS)

Usage:
  localbro [OPTIONS] [CONFIG_PATH]
  localbro ctl [--socket <PATH>] [--json] <COMMAND... | ->

Options:
  --config <PATH>      Path to the JSON config (default: ./broker.json on Unix)
  --tui                Run the TUI (connect to or manage the daemon)
  --attach             Attach the TUI to a running daemon
  --socket <PATH>      Path to the daemon control socket
  --headless           Run the daemon without the TUI (with a control socket)
  --managed            Managed mode for launching from mqtt_control_rs
  ctl <CMD... | ->     Run a command in the daemon (- reads stdin)
  --json               Print ctl responses as JSON
  --init [PATH]        Create a default config and exit
  --check [PATH]       Check the config and exit
  --lang <CODE|FILE>   TUI/daemon language (en, ru, zh, es, de, fr) or JSON file
  --export-lang <PATH> Export a language pack to JSON and exit
  -h, --help           Show help
  -V, --version     Show version

Subscriptions per client:
  localbro ctl get max_subscriptions_per_client
  localbro ctl set max_subscriptions_per_client 512
  0 means unlimited. Use ctl save to store the limit and ctl restart to apply it.",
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
                    let p = args.next().ok_or("--socket requires a path")?;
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
                let p = args.next().ok_or("--config requires a path")?;
                config_path = Some(PathBuf::from(p));
            }
            "--tui" => mode = Mode::Tui,
            "--attach" => {
                mode = Mode::Tui;
                attach_mode = true;
            }
            "--socket" => {
                let p = args.next().ok_or("--socket requires a path")?;
                socket_path = Some(PathBuf::from(p));
            }
            "--headless" => mode = Mode::Headless,
            "--managed" => mode = Mode::Managed,
            "--lang" => {
                let l = args.next().ok_or("--lang requires a language code or JSON path")?;
                lang_override = Some(l);
            }
            "--export-lang" => {
                let p = args.next().ok_or("--export-lang requires a path")?;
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
            other => return Err(format!("Unknown argument: {other}").into()),
        }
    }

    if let Some(path) = export_lang_path {
        let pack = i18n::LangPack::load(lang_override.as_deref().unwrap_or("en"))?;
        pack.export(&path)?;
        println!("Language pack saved: {}", path.display());
        return Ok(());
    }

    if init_mode {
        let target = config_path.unwrap_or_else(default_config_path);
        let default_cfg = StandaloneBrokerConfig::default();
        save_standalone_config(&target, &default_cfg)?;
        println!("Broker config created: {}", target.display());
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
        return run_ctl(&socket_path, &ctl_args, ctl_json);
    }

    if check_mode {
        match load_config_file(&resolved_path)? {
            LoadedConfig::Standalone { settings, .. } => config::check_standalone_config(&settings)?,
            LoadedConfig::RawMqtt5(cfg) => {
                cfg.validate()?;
                config::check_tls_config(&cfg)?;
            }
        }
        println!("Config is valid: {}", resolved_path.display());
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
                LoadedConfig::RawMqtt5(cfg) => *cfg,
            };
            return run_headless(mqtt5_cfg, true);
        }
        let mut settings = if resolved_path.exists() {
            match load_config_file(&resolved_path)? {
                LoadedConfig::Standalone { settings, .. } => *settings,
                LoadedConfig::RawMqtt5(cfg) => return run_headless(*cfg, false),
            }
        } else {
            StandaloneBrokerConfig::default()
        };
        if let Some(language) = lang_override {
            i18n::LangPack::load(&language)?;
            settings.language = language;
        }
        return run_daemon_with_control(settings, resolved_path, runtime_dir, socket_path);
    }

    let (mut settings, save_path) = if resolved_path.exists() {
        match load_config_file(&resolved_path)? {
            LoadedConfig::Standalone { settings, path } => {
                (*settings, path.unwrap_or(resolved_path))
            }
            LoadedConfig::RawMqtt5(cfg) if !attach_mode => {
                return run_headless(*cfg, false);
            }
            LoadedConfig::RawMqtt5(_) => (StandaloneBrokerConfig::default(), resolved_path),
        }
    } else {
        (StandaloneBrokerConfig::default(), resolved_path)
    };

    if let Some(language) = lang_override {
        settings.language = language;
    }
    let lang = i18n::LangPack::load(&settings.language)?;
    let autostart = settings.auto_start;
    tui::run_tui(
        settings,
        save_path,
        runtime_dir,
        socket_path,
        lang,
        autostart,
        attach_mode,
    )
}

fn run_ctl(
    preferred_sock: &Path,
    ctl_args: &[String],
    json_out: bool,
) -> Result<(), Box<dyn Error>> {
    let sock = find_live_socket(preferred_sock).ok_or_else(|| {
        format!(
            "LocalBro daemon not found (checked {} and /run/localbro/localbro.sock)",
            preferred_sock.display()
        )
    })?;

    let send_one = |cmd: &str| -> Result<bool, Box<dyn Error>> {
        let resp = send_request_unix(&sock, &CtlRequest::Exec(cmd.to_string()))
            .map_err(std::io::Error::other)?;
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
            _ => Err("Unexpected response from the daemon".into()),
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
        return Err("Command failed".into());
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
        assert_eq!(built.bind_addresses[0].to_string(), "127.0.0.1:1883");
        assert_eq!(built.storage_config.base_dir, dir.join("storage"));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
