use std::collections::VecDeque;
use std::error::Error;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use mqtt5::broker::config::BrokerConfig;
use mqtt5::broker::sys_topics::BrokerStats;
use mqtt5::broker::MqttBroker;

use crate::config::{build_mqtt5_config, StandaloneBrokerConfig};
use crate::daemon_ctl::{spawn_unix_control_server, DaemonSharedState};
use crate::metrics::MetricsCollector;

const MAX_LOG_LINES: usize = 300;

pub struct BrokerController {
    runtime: tokio::runtime::Runtime,
    running_task: Option<JoinHandle<()>>,
    stop_tx: Option<tokio::sync::oneshot::Sender<()>>,
    stats: Option<Arc<BrokerStats>>,
    logs: Arc<Mutex<(VecDeque<String>, usize)>>,
    last_error: Arc<Mutex<Option<String>>>,
}

impl BrokerController {
    pub fn new() -> Result<Self, String> {
        let runtime = tokio::runtime::Runtime::new()
            .map_err(|e| format!("Не удалось создать tokio runtime: {e}"))?;
        Ok(Self {
            runtime,
            running_task: None,
            stop_tx: None,
            stats: None,
            logs: Arc::new(Mutex::new((VecDeque::with_capacity(MAX_LOG_LINES), 0))),
            last_error: Arc::new(Mutex::new(None)),
        })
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
                    self.record_failure("MQTT-брокер неожиданно остановился");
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

        let (mut broker, shutdown_tx, mut ready_rx, stats) = self
            .runtime
            .block_on(async move {
                let broker = MqttBroker::with_config(config)
                    .await
                    .map_err(|e| format!("Ошибка запуска брокера: {e}"))?;
                let shutdown_tx = broker
                    .shutdown_sender()
                    .ok_or_else(|| "shutdown_sender недоступен".to_string())?;
                let ready_rx = broker.ready_receiver();
                let stats = broker.stats();
                Ok::<_, String>((broker, shutdown_tx, ready_rx, stats))
            })?;

        self.stats = Some(stats);
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
        self.stop_tx = Some(stop_tx);
        self.push_log(format!("Брокер запускается на [{bind_desc}]..."));

        let logs = Arc::clone(&self.logs);
        let last_error = Arc::clone(&self.last_error);
        let rt_handle = self.runtime.handle().clone();
        let handle = std::thread::spawn(move || {
            rt_handle.block_on(async move {
                let stop_when_ready = async {
                    if ready_rx.wait_for(|ready| *ready).await.is_err() {
                        return;
                    }
                    if let Ok(mut guard) = logs.lock() {
                        if guard.0.len() >= MAX_LOG_LINES {
                            guard.0.pop_front();
                        }
                        guard.0.push_back(format!("Брокер готов и принимает подключения ({bind_desc})"));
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
                    let msg = format!("Брокер остановлен с ошибкой: {err}");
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
                } else if let Ok(mut guard) = logs.lock() {
                    if guard.0.len() >= MAX_LOG_LINES {
                        guard.0.pop_front();
                    }
                    guard.0.push_back("Брокер остановлен".to_string());
                    guard.1 += 1;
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
            self.record_failure("Поток MQTT-брокера аварийно завершился");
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
) -> Result<(), Box<dyn Error>> {
    #[cfg(windows)]
    hide_console_window();

    let mut controller = BrokerController::new()?;
    if settings.auto_start {
        let cfg = build_mqtt5_config(&settings, &runtime_dir)?;
        controller.start(cfg)?;
    } else {
        controller.push_log("Брокер не запущен автоматически (auto_start=false)".to_string());
    }

    let lang = crate::i18n::LangPack::load(&settings.language)
        .unwrap_or_else(|_| crate::i18n::LangPack::load("en").expect("builtin en lang"));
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

    let _ctl_thread = spawn_unix_control_server(socket_path.clone(), Arc::clone(&shared))?;

    let rt = tokio::runtime::Runtime::new()?;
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
        .map_err(|_| "Не удалось получить состояние MQTT-брокера")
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

pub fn run_headless(config: BrokerConfig, managed: bool) -> Result<(), Box<dyn Error>> {
    if managed {
        install_parent_death_signal()?;
    }
    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async move {
        let mut broker = MqttBroker::with_config(config).await?;
        let shutdown_tx = broker
            .shutdown_sender()
            .ok_or("broker shutdown unavailable")?;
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
        result?;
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
