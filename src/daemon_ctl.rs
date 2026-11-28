use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::config::{build_mqtt5_config, save_standalone_config, StandaloneBrokerConfig};
use crate::i18n::LangPack;
use crate::metrics::{MetricsCollector, TelemetrySnapshot};
use crate::runner::BrokerController;

#[derive(Serialize, Deserialize)]
pub enum CtlRequest {
    Ping,
    GetState {
        since_log_seq: usize,
        known_settings_rev: u64,
    },
    Start,
    Stop,
    Restart,
    Save,
    Shutdown,
    SetSettings(StandaloneBrokerConfig),
    Exec(String),
}

#[derive(Serialize, Deserialize)]
pub enum CtlResponse {
    Pong,
    State {
        running: bool,
        settings: Option<StandaloneBrokerConfig>,
        settings_rev: u64,
        telemetry: TelemetrySnapshot,
        new_logs: Vec<String>,
        total_logs: usize,
        last_error: Option<String>,
    },
    Ok(String),
    Err(String),
    Exec {
        ok: bool,
        lines: Vec<String>,
    },
}

pub fn default_socket_path() -> PathBuf {
    #[cfg(unix)]
    {
        let uid = unsafe { libc::getuid() };
        PathBuf::from(format!("/tmp/localbro-{uid}.sock"))
    }
    #[cfg(not(unix))]
    {
        std::env::temp_dir().join("localbro.ctl")
    }
}

pub fn find_live_socket(preferred: &Path) -> Option<PathBuf> {
    if daemon_is_alive(preferred) {
        return Some(preferred.to_path_buf());
    }
    #[cfg(unix)]
    {
        let sys_sock = Path::new("/run/localbro/localbro.sock");
        if preferred != sys_sock && daemon_is_alive(sys_sock) {
            return Some(sys_sock.to_path_buf());
        }
    }
    None
}

pub struct DaemonSharedState {
    pub controller: BrokerController,
    pub settings: StandaloneBrokerConfig,
    pub settings_rev: u64,
    pub lang: LangPack,
    pub config_path: PathBuf,
    pub runtime_dir: PathBuf,
    pub metrics: MetricsCollector,
    pub shutdown: Arc<tokio::sync::Notify>,
}

impl DaemonSharedState {
    pub fn start_broker(&mut self) -> Result<(), String> {
        let cfg = build_mqtt5_config(&self.settings, &self.runtime_dir)?;
        self.controller.start(cfg)?;
        if !self.settings.auto_start {
            self.settings.auto_start = true;
            self.settings_rev = self.settings_rev.wrapping_add(1);
            let _ = self.save_config();
        }
        Ok(())
    }

    pub fn stop_broker(&mut self) {
        self.controller.stop_nonblocking();
        if self.settings.auto_start {
            self.settings.auto_start = false;
            self.settings_rev = self.settings_rev.wrapping_add(1);
            let _ = self.save_config();
        }
    }

    pub fn restart_broker(&mut self) -> Result<(), String> {
        self.controller.stop();
        self.start_broker()
    }

    pub fn save_config(&self) -> Result<(), String> {
        save_standalone_config(&self.config_path, &self.settings)
    }

    pub fn handle_request(&mut self, req: CtlRequest) -> CtlResponse {
        match req {
            CtlRequest::Ping => CtlResponse::Pong,
            CtlRequest::GetState {
                since_log_seq,
                known_settings_rev,
            } => {
                let stats = self.controller.stats();
                let telemetry = self.metrics.sample(stats.as_deref());
                let (new_logs, total_logs) = self.controller.logs_since(since_log_seq);
                let settings = (known_settings_rev != self.settings_rev)
                    .then(|| self.settings.clone());
                CtlResponse::State {
                    running: self.controller.is_running(),
                    settings,
                    settings_rev: self.settings_rev,
                    telemetry,
                    new_logs,
                    total_logs,
                    last_error: self.controller.last_error(),
                }
            }
            CtlRequest::Start => match self.start_broker() {
                Ok(()) => CtlResponse::Ok("started".to_string()),
                Err(e) => CtlResponse::Err(e),
            },
            CtlRequest::Stop => {
                self.stop_broker();
                CtlResponse::Ok("stopping".to_string())
            }
            CtlRequest::Restart => match self.restart_broker() {
                Ok(()) => CtlResponse::Ok("restarted".to_string()),
                Err(e) => CtlResponse::Err(e),
            },
            CtlRequest::Save => match self.save_config() {
                Ok(()) => CtlResponse::Ok(format!("saved: {}", self.config_path.display())),
                Err(e) => CtlResponse::Err(e),
            },
            CtlRequest::SetSettings(new_settings) => {
                if new_settings.language != self.settings.language {
                    if let Ok(pack) = LangPack::load(&new_settings.language) {
                        self.lang = pack;
                    }
                }
                self.settings = new_settings;
                self.settings_rev = self.settings_rev.wrapping_add(1);
                CtlResponse::Ok("settings updated".to_string())
            }
            CtlRequest::Exec(cmd) => {
                let (ok, lines) = crate::console_cmd::execute_daemon_command(&cmd, self);
                CtlResponse::Exec { ok, lines }
            }
            CtlRequest::Shutdown => {
                self.shutdown.notify_waiters();
                CtlResponse::Ok("shutting down".to_string())
            }
        }
    }
}

pub fn spawn_daemon_and_wait(config_path: &Path, socket_path: &Path) -> Result<PathBuf, String> {
    let exe = std::env::current_exe().map_err(|e| format!("current_exe: {e}"))?;
    let mut cmd = std::process::Command::new(exe);
    cmd.arg("--headless")
        .arg("--config")
        .arg(config_path)
        .arg("--socket")
        .arg(socket_path)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const DETACHED_PROCESS: u32 = 0x00000008;
        const CREATE_NO_WINDOW: u32 = 0x08000000;
        cmd.creation_flags(DETACHED_PROCESS | CREATE_NO_WINDOW);
    }
    let mut child = cmd
        .spawn()
        .map_err(|e| format!("Не удалось запустить демон: {e}"))?;
    for _ in 0..60 {
        if let Some(live_sock) = find_live_socket(socket_path) {
            return Ok(live_sock);
        }
        if let Some(status) = child
            .try_wait()
            .map_err(|e| format!("Ошибка ожидания демона: {e}"))?
        {
            return Err(format!("Демон завершился до запуска сокета (код {status})"));
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    Err("Таймаут ожидания запуска фонового демона".to_string())
}

#[cfg(unix)]
pub fn daemon_is_alive(socket_path: &Path) -> bool {
    if !socket_path.exists() {
        return false;
    }
    send_request_unix(socket_path, &CtlRequest::Ping)
        .is_ok_and(|r| matches!(r, CtlResponse::Pong))
}

#[cfg(not(unix))]
const WIN_CTL_ADDR: &str = "127.0.0.1:19883";

#[cfg(not(unix))]
pub fn daemon_is_alive(socket_path: &Path) -> bool {
    send_request_unix(socket_path, &CtlRequest::Ping)
        .is_ok_and(|r| matches!(r, CtlResponse::Pong))
}

#[cfg(unix)]
pub fn send_request_unix(socket_path: &Path, req: &CtlRequest) -> Result<CtlResponse, String> {
    use std::os::unix::net::UnixStream;
    let mut stream = UnixStream::connect(socket_path)
        .map_err(|e| format!("Не удалось подключиться к сокету демона: {e}"))?;
    let _ = stream.set_read_timeout(Some(Duration::from_secs(3)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(3)));
    let payload = serde_json::to_string(req).map_err(|e| e.to_string())?;
    stream
        .write_all(format!("{payload}\n").as_bytes())
        .map_err(|e| format!("Ошибка записи в сокет: {e}"))?;
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader
        .read_line(&mut line)
        .map_err(|e| format!("Ошибка чтения ответа демона: {e}"))?;
    serde_json::from_str(line.trim()).map_err(|e| format!("Ошибка разбора ответа демона: {e}"))
}

#[cfg(not(unix))]
pub fn send_request_unix(token_path: &Path, req: &CtlRequest) -> Result<CtlResponse, String> {
    use std::net::TcpStream;
    let token = std::fs::read_to_string(token_path).unwrap_or_default();
    let mut stream = TcpStream::connect(WIN_CTL_ADDR)
        .map_err(|e| format!("Не удалось подключиться к демону ({WIN_CTL_ADDR}): {e}"))?;
    let _ = stream.set_read_timeout(Some(Duration::from_secs(3)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(3)));
    let payload = serde_json::to_string(&(token.trim(), req)).map_err(|e| e.to_string())?;
    stream
        .write_all(format!("{payload}\n").as_bytes())
        .map_err(|e| format!("Ошибка записи в канал управления: {e}"))?;
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader
        .read_line(&mut line)
        .map_err(|e| format!("Ошибка чтения ответа демона: {e}"))?;
    serde_json::from_str(line.trim()).map_err(|e| format!("Ошибка разбора ответа демона: {e}"))
}

#[cfg(unix)]
pub fn spawn_unix_control_server(
    socket_path: PathBuf,
    shared: Arc<Mutex<DaemonSharedState>>,
) -> Result<std::thread::JoinHandle<()>, String> {
    use std::ffi::CString;
    use std::os::unix::net::UnixListener;

    if socket_path.exists() {
        if daemon_is_alive(&socket_path) {
            return Err(format!(
                "Демон LocalBro уже запущен ({})",
                socket_path.display()
            ));
        }
        let _ = std::fs::remove_file(&socket_path);
    }

    let listener = UnixListener::bind(&socket_path)
        .map_err(|e| format!("Не удалось создать сокет {}: {e}", socket_path.display()))?;
    if let Ok(c_path) = CString::new(socket_path.to_string_lossy().as_bytes()) {
        unsafe {
            libc::chmod(c_path.as_ptr(), 0o600);
        }
    }

    let handle = std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else {
                break;
            };
            let mut reader = BufReader::new(stream.try_clone().unwrap_or_else(|_| panic!("clone")));
            let mut line = String::new();
            if reader.read_line(&mut line).is_ok() && !line.trim().is_empty() {
                let resp = match serde_json::from_str::<CtlRequest>(line.trim()) {
                    Ok(req) => match shared.lock() {
                        Ok(mut guard) => guard.handle_request(req),
                        Err(_) => CtlResponse::Err("daemon lock poisoned".to_string()),
                    },
                    Err(e) => CtlResponse::Err(format!("bad request: {e}")),
                };
                if let Ok(json) = serde_json::to_string(&resp) {
                    let _ = stream.write_all(format!("{json}\n").as_bytes());
                }
            }
        }
    });
    Ok(handle)
}

#[cfg(not(unix))]
pub fn spawn_unix_control_server(
    token_path: PathBuf,
    shared: Arc<Mutex<DaemonSharedState>>,
) -> Result<std::thread::JoinHandle<()>, String> {
    use std::net::TcpListener;
    if daemon_is_alive(&token_path) {
        return Err(format!("Демон LocalBro уже запущен ({WIN_CTL_ADDR})"));
    }
    let token = crate::config::generate_device_key();
    if let Some(parent) = token_path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    std::fs::write(&token_path, &token)
        .map_err(|e| format!("Не удалось записать токен управления: {e}"))?;
    let listener = TcpListener::bind(WIN_CTL_ADDR)
        .map_err(|e| format!("Не удалось открыть локальный порт {WIN_CTL_ADDR}: {e}"))?;
    let handle = std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else {
                break;
            };
            let Ok(cloned) = stream.try_clone() else {
                continue;
            };
            let mut reader = BufReader::new(cloned);
            let mut line = String::new();
            if reader.read_line(&mut line).is_ok() && !line.trim().is_empty() {
                let resp = match serde_json::from_str::<(String, CtlRequest)>(line.trim()) {
                    Ok((req_tok, req)) if req_tok == token => match shared.lock() {
                        Ok(mut guard) => guard.handle_request(req),
                        Err(_) => CtlResponse::Err("daemon lock poisoned".to_string()),
                    },
                    Ok(_) => CtlResponse::Err("invalid control token".to_string()),
                    Err(e) => CtlResponse::Err(format!("bad request: {e}")),
                };
                if let Ok(json) = serde_json::to_string(&resp) {
                    let _ = stream.write_all(format!("{json}\n").as_bytes());
                }
            }
        }
    });
    Ok(handle)
}
