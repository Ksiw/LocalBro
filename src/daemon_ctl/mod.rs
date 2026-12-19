#[cfg(unix)]
use std::io::Write;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::sync::Arc;
#[cfg(unix)]
use std::sync::Mutex;
use std::time::Duration;

use serde::{Deserialize, Serialize};

mod transport;

#[cfg(windows)]
mod windows;
#[cfg(windows)]
pub use windows::{send_request_unix, spawn_unix_control_server};

use crate::config::{build_mqtt5_config, save_standalone_config, StandaloneBrokerConfig};
use crate::i18n::{message, ConsoleText, LangPack};
use crate::metrics::{MetricsCollector, TelemetrySnapshot};
use crate::runner::BrokerController;

#[cfg(unix)]
const SYSTEM_CONTROL_SOCKET: &str = "/run/localbro/localbro.sock";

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
    SetSettings(Box<StandaloneBrokerConfig>),
    Exec(String),
}

#[derive(Serialize, Deserialize)]
pub enum CtlResponse {
    Pong,
    State {
        running: bool,
        settings: Option<Box<StandaloneBrokerConfig>>,
        settings_rev: u64,
        telemetry: Box<TelemetrySnapshot>,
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
        unix_socket_dir().join("control.sock")
    }
    #[cfg(not(unix))]
    {
        std::env::var_os("LOCALAPPDATA")
            .map(PathBuf::from)
            .unwrap_or_else(std::env::temp_dir)
            .join("LocalBro")
            .join("localbro.ctl")
    }
}

#[cfg(unix)]
fn unix_socket_dir() -> PathBuf {
    let uid = unsafe { libc::geteuid() };
    std::env::var_os("XDG_RUNTIME_DIR")
        .filter(|value| Path::new(value).is_absolute())
        .map(|base| PathBuf::from(base).join("localbro"))
        .unwrap_or_else(|| PathBuf::from(format!("/tmp/localbro-{uid}")))
}

pub fn find_live_socket(preferred: &Path) -> Option<PathBuf> {
    if daemon_is_alive(preferred) {
        return Some(preferred.to_path_buf());
    }
    #[cfg(unix)]
    {
        let sys_sock = Path::new(SYSTEM_CONTROL_SOCKET);
        if preferred != sys_sock && daemon_is_alive(sys_sock) {
            return Some(sys_sock.to_path_buf());
        }
    }
    None
}

pub fn require_live_socket(preferred: &Path, text: &ConsoleText) -> Result<PathBuf, String> {
    if let Some(path) = find_interactive_socket(preferred, text)? {
        return Ok(path);
    }
    match send_request_unix(preferred, &CtlRequest::Ping, text)
        .map_err(|error| format!("{}: {error}", preferred.display()))?
    {
        CtlResponse::Pong => Ok(preferred.to_path_buf()),
        CtlResponse::Err(error) => Err(error),
        _ => Err(text.unexpected_response.clone()),
    }
}

pub(crate) fn find_interactive_socket(
    preferred: &Path,
    text: &ConsoleText,
) -> Result<Option<PathBuf>, String> {
    let found = find_live_socket(preferred);
    #[cfg(unix)]
    if found.is_none() && preferred == default_socket_path() {
        use std::io::ErrorKind;
        use std::os::unix::net::UnixStream;

        if let Err(error) = UnixStream::connect(SYSTEM_CONTROL_SOCKET) {
            if error.kind() == ErrorKind::PermissionDenied {
                let reason = message(&text.control_connect_failed, text.io_error(&error));
                return Err(format!("{SYSTEM_CONTROL_SOCKET}: {reason}"));
            }
        }
    }
    #[cfg(not(unix))]
    let _ = text;
    Ok(found)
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
    pub(crate) fn update_language(&mut self, language: LangPack) {
        self.controller.set_language(&language);
        self.lang = language;
    }

    pub fn start_broker(&mut self) -> Result<(), String> {
        let cfg = build_mqtt5_config(&self.settings, &self.runtime_dir, &self.lang.console_text)
            .map_err(|error| message(&self.lang.console_text.configuration_failed, &error))?;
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
        save_standalone_config(&self.config_path, &self.settings, &self.lang.console_text)
            .map_err(|error| message(&self.lang.console_text.configuration_failed, &error))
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
                    .then(|| Box::new(self.settings.clone()));
                CtlResponse::State {
                    running: self.controller.is_running(),
                    settings,
                    settings_rev: self.settings_rev,
                    telemetry: Box::new(telemetry),
                    new_logs,
                    total_logs,
                    last_error: self.controller.status_error(),
                }
            }
            CtlRequest::Start => match self.start_broker() {
                Ok(()) => CtlResponse::Ok(self.lang.status_started.clone()),
                Err(e) => CtlResponse::Err(e),
            },
            CtlRequest::Stop => {
                self.stop_broker();
                CtlResponse::Ok(self.lang.console_text.stopping.clone())
            }
            CtlRequest::Restart => match self.restart_broker() {
                Ok(()) => CtlResponse::Ok(self.lang.console_text.restarted.clone()),
                Err(e) => CtlResponse::Err(e),
            },
            CtlRequest::Save => match self.save_config() {
                Ok(()) => CtlResponse::Ok(format!(
                    "{}: {}",
                    self.lang.status_saved,
                    self.config_path.display()
                )),
                Err(e) => CtlResponse::Err(e),
            },
            CtlRequest::SetSettings(new_settings) => {
                if new_settings.language != self.settings.language {
                    match LangPack::load_for(&new_settings.language, &self.lang.console_text) {
                        Ok(pack) => self.update_language(pack),
                        Err(error) => {
                            return CtlResponse::Err(message(
                                &self.lang.console_text.language_failed,
                                &error,
                            ))
                        }
                    }
                }
                self.settings = *new_settings;
                self.settings_rev = self.settings_rev.wrapping_add(1);
                CtlResponse::Ok(self.lang.console_text.settings_updated.clone())
            }
            CtlRequest::Exec(cmd) => {
                let (ok, lines) = crate::console_cmd::execute_daemon_command(&cmd, self);
                CtlResponse::Exec { ok, lines }
            }
            CtlRequest::Shutdown => {
                self.shutdown.notify_one();
                CtlResponse::Ok(self.lang.console_text.shutting_down.clone())
            }
        }
    }
}

pub fn spawn_daemon_and_wait(
    config_path: &Path,
    socket_path: &Path,
    text: &ConsoleText,
) -> Result<PathBuf, String> {
    let exe =
        std::env::current_exe().map_err(|e| message(&text.binary_failed, text.io_error(&e)))?;
    let mut cmd = std::process::Command::new(exe);
    cmd.arg("--headless")
        .arg("--config")
        .arg(config_path)
        .arg("--socket")
        .arg(socket_path)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped());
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
        .map_err(|e| message(&text.daemon_start_failed, text.io_error(&e)))?;
    let startup_output = child.stderr.take().map(|stderr| {
        std::thread::spawn(move || {
            let mut last_line = None;
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                log::debug!(target: "localbro::diagnostics", "Daemon: {line}");
                if !line.trim().is_empty() {
                    last_line = Some(line);
                }
            }
            last_line
        })
    });
    for _ in 0..60 {
        if let Some(live_sock) = find_live_socket(socket_path) {
            return Ok(live_sock);
        }
        if let Some(status) = child
            .try_wait()
            .map_err(|e| message(&text.daemon_wait_failed, text.io_error(&e)))?
        {
            if let Some(detail) = startup_output
                .and_then(|output| output.join().ok())
                .flatten()
            {
                return Err(detail);
            }
            let code = status
                .code()
                .map_or_else(|| "—".to_string(), |code| code.to_string());
            return Err(text.diagnostic(&message(&text.daemon_early_exit, &code), status));
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    Err(text.daemon_start_timeout.clone())
}

pub fn daemon_is_alive(socket_path: &Path) -> bool {
    send_request_unix(socket_path, &CtlRequest::Ping, ConsoleText::english())
        .is_ok_and(|r| matches!(r, CtlResponse::Pong))
}

#[cfg(unix)]
pub fn send_request_unix(
    socket_path: &Path,
    req: &CtlRequest,
    text: &ConsoleText,
) -> Result<CtlResponse, String> {
    use std::os::unix::net::UnixStream;
    let stream = UnixStream::connect(socket_path)
        .map_err(|error| message(&text.control_connect_failed, text.io_error(&error)))?;
    let _ = stream.set_read_timeout(Some(transport::IO_TIMEOUT));
    let _ = stream.set_write_timeout(Some(transport::IO_TIMEOUT));
    transport::exchange(stream, req, text)
}

#[cfg(unix)]
pub fn spawn_unix_control_server(
    socket_path: PathBuf,
    shared: Arc<Mutex<DaemonSharedState>>,
    text: &ConsoleText,
) -> Result<std::thread::JoinHandle<()>, String> {
    use std::fs::{self, DirBuilder, OpenOptions, Permissions};
    use std::io;
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::{
        DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt,
    };
    use std::os::unix::net::{UnixListener, UnixStream};

    let start = || -> io::Result<_> {
        let parent = socket_path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let default_dir = unix_socket_dir();
        if parent == default_dir {
            DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(parent)?;
            let meta = fs::symlink_metadata(parent)?;
            if !meta.is_dir()
                || meta.uid() != unsafe { libc::geteuid() }
                || meta.mode() & 0o077 != 0
            {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "unsafe control directory",
                ));
            }
        }
        if fs::metadata(parent)?.mode() & 0o022 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "control directory is writable by other users",
            ));
        }
        let mut lock_path = socket_path.as_os_str().to_os_string();
        lock_path.push(".lock");
        let lock = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(lock_path)?;
        // Hold the lock through the entire listener lifetime, including stale socket cleanup.
        if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::WouldBlock {
                return Err(io::Error::new(io::ErrorKind::AddrInUse, error));
            }
            return Err(error);
        }

        match fs::symlink_metadata(&socket_path) {
            Ok(meta) if meta.file_type().is_socket() => match UnixStream::connect(&socket_path) {
                Err(err) if err.kind() == io::ErrorKind::ConnectionRefused => {
                    fs::remove_file(&socket_path)?
                }
                _ => {
                    return Err(io::Error::new(
                        io::ErrorKind::AddrInUse,
                        "control socket already in use",
                    ))
                }
            },
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "control path is not a socket",
                ))
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) => return Err(err),
        }
        let listener = UnixListener::bind(&socket_path)?;
        if let Err(err) = fs::set_permissions(&socket_path, Permissions::from_mode(0o600)) {
            let _ = fs::remove_file(&socket_path);
            return Err(err);
        }
        Ok((listener, lock))
    };
    let (listener, lock) = start()
        .map_err(|error| text.file_error(&text.control_open_failed, &socket_path, &error))?;

    Ok(std::thread::spawn(move || {
        let _lock = lock;
        transport::serve_connections(listener.incoming(), move |mut stream| {
            let request = transport::read_request(BufReader::new(&stream), |timeout| {
                stream.set_read_timeout(Some(timeout))
            });
            let Ok(request) = request else { return };
            let request = serde_json::from_slice::<CtlRequest>(&request);
            let response = match shared.lock() {
                Ok(mut guard) => match request {
                    Ok(req) => guard.handle_request(req),
                    Err(error) => {
                        let text = &guard.lang.console_text;
                        CtlResponse::Err(text.diagnostic(&text.control_invalid_request, error))
                    }
                },
                Err(error) => {
                    let guard = error.into_inner();
                    CtlResponse::Err(guard.lang.console_text.daemon_state_failed.clone())
                }
            };
            if stream
                .set_write_timeout(Some(transport::IO_TIMEOUT))
                .is_ok()
                && serde_json::to_writer(&mut stream, &response).is_ok()
            {
                let _ = stream.write_all(b"\n");
            }
        });
    }))
}

#[cfg(all(test, unix))]
mod tests;
