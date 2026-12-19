use bro_core::broker::reactor::MioBroker;
use std::collections::VecDeque;
use std::error::Error;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, RwLock};
use std::thread::JoinHandle;
use std::time::Duration;

use bro_core::broker::config::BrokerConfig;
use bro_core::broker::sys_topics::BrokerStats;

use crate::config::{build_mqtt5_config, StandaloneBrokerConfig};
use crate::daemon_ctl::{spawn_unix_control_server, DaemonSharedState};
use crate::i18n::{message, ConsoleText, LangPack};
use crate::metrics::MetricsCollector;

const MAX_LOG_LINES: usize = 300;

use bro_core::broker::reactor::BindError;

fn start_error(err: &BindError, text: &ConsoleText) -> String {
    match err {
        BindError::Io { addr, source } => {
            let reason = text.io_error(source);
            message(&text.bind_failed, &format!("{addr}: {reason}"))
        }
        BindError::Config(msg) => message(&text.broker_start_failed, msg),
    }
}

enum StartMode {
    Manual,
    Automatic,
}

pub struct BrokerController {
    runtime: tokio::runtime::Runtime,
    language: Arc<RwLock<LangPack>>,
    running_task: Option<JoinHandle<()>>,
    stop_tx: Option<tokio::sync::oneshot::Sender<()>>,
    stats: Option<Arc<BrokerStats>>,
    logs: Arc<Mutex<(VecDeque<String>, usize)>>,
    bind_error: Option<BindError>,
    last_error: Arc<Mutex<Option<String>>>,
}

impl BrokerController {
    pub fn new(lang: &LangPack) -> Result<Self, String> {
        let runtime = tokio::runtime::Runtime::new().map_err(|e| {
            message(
                &lang.console_text.runtime_failed,
                lang.console_text.io_error(&e),
            )
        })?;
        Ok(Self {
            runtime,
            language: Arc::new(RwLock::new(lang.clone())),
            running_task: None,
            stop_tx: None,
            stats: None,
            logs: Arc::new(Mutex::new((VecDeque::with_capacity(MAX_LOG_LINES), 0))),
            bind_error: None,
            last_error: Arc::new(Mutex::new(None)),
        })
    }

    pub fn set_language(&self, lang: &LangPack) {
        *self
            .language
            .write()
            .unwrap_or_else(|error| error.into_inner()) = lang.clone();
    }

    pub fn push_log(&self, msg: impl Into<String>) {
        if let Ok(mut guard) = self.logs.lock() {
            let (logs, total) = &mut *guard;
            if logs.len() >= MAX_LOG_LINES {
                logs.pop_front();
            }
            logs.push_back(msg.into());
            *total += 1;
        }
    }

    pub fn logs_since(&self, since_seq: usize) -> (Vec<String>, usize) {
        let Ok(guard) = self.logs.lock() else {
            return (Vec::new(), since_seq);
        };
        let (logs, total) = &*guard;
        if *total <= since_seq {
            return (Vec::new(), *total);
        }
        let available = logs.len();
        let first_seq = total.saturating_sub(available);
        let skip = since_seq.saturating_sub(first_seq);
        let new_lines = logs.iter().skip(skip).cloned().collect();
        (new_lines, *total)
    }

    pub fn last_error(&self) -> Option<String> {
        self.last_error.lock().ok().and_then(|e| e.clone())
    }

    pub fn is_running(&mut self) -> bool {
        if let Some(handle) = &self.running_task {
            if handle.is_finished() {
                if let Some(h) = self.running_task.take() {
                    self.join_broker(h);
                }
                if self.stop_tx.take().is_some() && self.last_error().is_none() {
                    let lang = self
                        .language
                        .read()
                        .unwrap_or_else(|error| error.into_inner());
                    self.record_failure(&lang.console_text.broker_unexpected);
                }
                self.stats = None;
                return false;
            }
            return true;
        }
        false
    }

    pub fn stats(&mut self) -> Option<Arc<BrokerStats>> {
        if self.is_running() {
            self.stats.clone()
        } else {
            None
        }
    }

    pub fn start(&mut self, config: BrokerConfig) -> Result<(), String> {
        self.start_with_policy(config, StartMode::Manual)
    }

    pub fn status_error(&self) -> Option<String> {
        self.last_error().or_else(|| {
            let err = self.bind_error.as_ref()?;
            let lang = self.language.read().unwrap_or_else(|e| e.into_inner());
            Some(start_error(err, &lang.console_text))
        })
    }

    fn start_with_policy(&mut self, config: BrokerConfig, mode: StartMode) -> Result<(), String> {
        self.bind_error = None;
        let Err(err) = self.try_start(config) else {
            return Ok(());
        };
        let busy = matches!(&err, BindError::Io { source, .. }
            if source.kind() == std::io::ErrorKind::AddrInUse);
        let lang = self.language.read().unwrap_or_else(|e| e.into_inner());
        let reason = start_error(&err, &lang.console_text);
        if busy {
            self.bind_error = Some(err);
            self.push_log(reason.clone());
            if matches!(mode, StartMode::Automatic) {
                eprintln!("{reason}");
                return Ok(());
            }
        }
        Err(reason)
    }

    fn try_start(&mut self, config: BrokerConfig) -> Result<(), BindError> {
        if self.is_running() {
            if self.stop_tx.is_some() {
                return Ok(());
            }
            self.stop();
        }
        if let Ok(mut err) = self.last_error.lock() {
            *err = None;
        }
        let bind_desc = config
            .bind_addresses
            .iter()
            .map(|a| a.to_string())
            .collect::<Vec<_>>()
            .join(", ");

        let text = self
            .language
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .console_text
            .clone();
        let (mut broker, shutdown_tx, mut ready_rx, stats) = self.runtime.block_on(async {
            let broker = MioBroker::bind(config)?;
            let shutdown_tx = broker.shutdown_sender();
            let ready_rx = broker.ready_receiver();
            let stats = broker.stats();
            Ok::<_, BindError>((broker, shutdown_tx, ready_rx, stats))
        })?;

        self.stats = Some(stats);
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
        self.stop_tx = Some(stop_tx);
        self.push_log(message(&text.starting_broker, &bind_desc));
        let language = Arc::clone(&self.language);

        let logs = Arc::clone(&self.logs);
        let last_error = Arc::clone(&self.last_error);
        let rt_handle = self.runtime.handle().clone();
        let handle = std::thread::spawn(move || {
            rt_handle.block_on(async move {
                let stop_when_ready = async {
                    if ready_rx.wait_for(|ready| *ready).await.is_err() {
                        return;
                    }
                    let ready = {
                        let lang = language.read().unwrap_or_else(|error| error.into_inner());
                        message(&lang.console_text.broker_ready, &bind_desc)
                    };
                    if let Ok(mut guard) = logs.lock() {
                        if guard.0.len() >= MAX_LOG_LINES {
                            guard.0.pop_front();
                        }
                        guard.0.push_back(ready);
                        guard.1 += 1;
                    }
                    if stop_rx.await.is_ok() {
                        let _ = shutdown_tx.send(());
                    }
                };
                let run = broker.run();
                tokio::pin!(run);
                let run_res = tokio::select! {
                    result = &mut run => result,
                    () = stop_when_ready => run.await,
                };
                if let Err(err) = run_res {
                    let msg = {
                        let lang = language.read().unwrap_or_else(|error| error.into_inner());
                        message(
                            &lang.console_text.broker_failed,
                            lang.console_text.io_error(&err),
                        )
                    };
                    if let Ok(mut e) = last_error.lock() {
                        *e = Some(msg.clone());
                    }
                    if let Ok(mut guard) = logs.lock() {
                        if guard.0.len() >= MAX_LOG_LINES {
                            guard.0.pop_front();
                        }
                        guard.0.push_back(msg);
                        guard.1 += 1;
                    }
                } else {
                    let stopped = language
                        .read()
                        .unwrap_or_else(|error| error.into_inner())
                        .status_stop
                        .clone();
                    if let Ok(mut guard) = logs.lock() {
                        if guard.0.len() >= MAX_LOG_LINES {
                            guard.0.pop_front();
                        }
                        guard.0.push_back(stopped);
                        guard.1 += 1;
                    }
                }
            });
        });

        self.running_task = Some(handle);
        Ok(())
    }

    pub fn stop_nonblocking(&mut self) {
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(());
        }
    }

    pub fn stop(&mut self) {
        self.stop_nonblocking();
        if let Some(handle) = self.running_task.take() {
            self.join_broker(handle);
        }
        self.stats = None;
    }

    fn join_broker(&self, handle: JoinHandle<()>) {
        if handle.join().is_err() {
            let lang = self
                .language
                .read()
                .unwrap_or_else(|error| error.into_inner());
            self.record_failure(&lang.console_text.broker_panicked);
        }
    }

    fn record_failure(&self, message: &str) {
        self.push_log(message);
        if let Ok(mut error) = self.last_error.lock() {
            *error = Some(message.to_string());
        }
    }
}

impl Drop for BrokerController {
    fn drop(&mut self) {
        self.stop();
    }
}

pub fn run_daemon_with_control(
    settings: StandaloneBrokerConfig,
    config_path: PathBuf,
    runtime_dir: PathBuf,
    socket_path: PathBuf,
    lang: LangPack,
) -> Result<(), Box<dyn Error>> {
    #[cfg(windows)]
    hide_console_window();

    let text = lang.console_text.clone();
    let mut controller = BrokerController::new(&lang)?;
    if settings.auto_start {
        let cfg = build_mqtt5_config(&settings, &runtime_dir, &text)
            .map_err(|error| message(&text.configuration_failed, &error))?;
        // Keep control available when an operator needs to change a busy port.
        controller.start_with_policy(cfg, StartMode::Automatic)?;
    } else {
        controller.push_log(text.autostart_disabled.clone());
    }

    let shutdown = Arc::new(tokio::sync::Notify::new());
    let shared = Arc::new(Mutex::new(DaemonSharedState {
        controller,
        settings,
        settings_rev: 1,
        lang,
        config_path,
        runtime_dir,
        metrics: MetricsCollector::new(),
        shutdown: Arc::clone(&shutdown),
    }));

    let _ctl_thread = spawn_unix_control_server(socket_path.clone(), Arc::clone(&shared), &text)?;

    let rt = tokio::runtime::Runtime::new()
        .map_err(|error| message(&text.runtime_failed, text.io_error(&error)))?;
    let broker_failure = rt.block_on(async {
        let broker_failed = async {
            let mut interval = tokio::time::interval(Duration::from_millis(250));
            loop {
                interval.tick().await;
                if let Ok(mut guard) = shared.try_lock() {
                    if !guard.controller.is_running() {
                        if let Some(error) = guard.controller.last_error() {
                            break Some(error);
                        }
                    }
                }
            }
        };
        tokio::select! {
            _ = wait_for_stop(false) => None,
            _ = shutdown.notified() => None,
            error = broker_failed => error,
        }
    });

    let result = shared
        .lock()
        .map_err(|_| text.daemon_state_failed)
        .map(|mut guard| {
            guard.controller.is_running();
            guard.controller.stop();
            guard.controller.last_error()
        });
    #[cfg(unix)]
    let _ = std::fs::remove_file(&socket_path);
    if let Some(error) = broker_failure.or(result?) {
        return Err(error.into());
    }
    Ok(())
}

pub fn run_headless(
    config: BrokerConfig,
    managed: bool,
    lang: &LangPack,
) -> Result<(), Box<dyn Error>> {
    let text = &lang.console_text;
    if managed {
        install_parent_death_signal()
            .map_err(|error| message(&text.broker_start_failed, text.io_error(&error)))?;
    }
    let runtime = tokio::runtime::Runtime::new()
        .map_err(|error| message(&text.runtime_failed, text.io_error(&error)))?;
    runtime.block_on(async move {
        let mut broker = MioBroker::bind(config).map_err(|err| start_error(&err, text))?;
        let shutdown_tx = broker.shutdown_sender();
        let mut ready_rx = broker.ready_receiver();
        let stop_task = tokio::spawn(async move {
            wait_for_stop(managed).await;
            while !*ready_rx.borrow() {
                if ready_rx.changed().await.is_err() {
                    return;
                }
            }
            let _ = shutdown_tx.send(());
        });
        let result = broker.run().await;
        stop_task.abort();
        result.map_err(|error| message(&text.broker_failed, text.io_error(&error)))?;
        Ok::<(), Box<dyn Error>>(())
    })
}

async fn wait_for_stop(managed: bool) {
    tokio::select! {
        _ = wait_for_parent(managed) => {}
        _ = wait_for_ctrl_c() => {}
        _ = wait_for_terminate() => {}
    }
}

async fn wait_for_parent(managed: bool) {
    if !managed {
        std::future::pending::<()>().await;
    }
    let (tx, rx) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        use std::io::Read;
        let mut byte = [0_u8; 1];
        let _ = std::io::stdin().read(&mut byte);
        let _ = tx.send(());
    });
    let _ = rx.await;
}

async fn wait_for_ctrl_c() {
    if tokio::signal::ctrl_c().await.is_err() {
        std::future::pending::<()>().await;
    }
}

#[cfg(unix)]
async fn wait_for_terminate() {
    if let Ok(mut signal) =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
    {
        let _ = signal.recv().await;
    } else {
        std::future::pending::<()>().await;
    }
}

#[cfg(not(unix))]
async fn wait_for_terminate() {
    std::future::pending::<()>().await;
}

#[cfg(unix)]
fn install_parent_death_signal() -> std::io::Result<()> {
    let parent_pid = unsafe { libc::getppid() };
    let result = unsafe { libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGTERM) };
    if result != 0 {
        return Err(std::io::Error::last_os_error());
    }
    if unsafe { libc::getppid() } != parent_pid {
        std::process::exit(0);
    }
    Ok(())
}

#[cfg(not(unix))]
fn install_parent_death_signal() -> std::io::Result<()> {
    Ok(())
}

#[cfg(windows)]
fn hide_console_window() {
    extern "system" {
        fn FreeConsole() -> i32;
    }
    unsafe {
        let _ = FreeConsole();
    }
}

#[cfg(test)]
mod tests;
