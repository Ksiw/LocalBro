//! Experimental opt-in TLS and authentication using LocalBro's security providers.
//! Neither the feature nor the listeners are enabled by default. ACL files are
//! loaded at startup; changes require restart. mTLS verifies a client certificate
//! but does not map it to an MQTT user. This code is not production-ready.
use mqtt5::broker::acl::AclManager;
use mqtt5::broker::auth::{ComprehensiveAuthProvider, PasswordAuthProvider};
use mqtt5::broker::config::TlsConfig;
use mqtt5::broker::tls_acceptor::TlsAcceptorConfig;
use std::path::Path;

/// Build the identical server TLS settings used by the existing broker.
pub(crate) async fn prepare_tls(config: &TlsConfig) -> mqtt5::Result<rustls::ServerConfig> {
    TlsAcceptorConfig::from_broker_config(config)
        .await?
        .build_server_config()
}

/// Load both password and ACL files. Failure of either file fails closed.
pub(crate) async fn prepare_auth(
    passwords: &Path,
    acl: &Path,
    allow_anonymous: bool,
) -> mqtt5::Result<ComprehensiveAuthProvider> {
    // The upstream parser skips malformed lines. Read once, validate, and
    // populate the same upstream ACL manager to avoid validation/load races.
    use mqtt5::broker::acl::{AclRule, Permission};
    let contents = std::fs::read_to_string(acl)
        .map_err(|error| mqtt5::MqttError::Configuration(format!("failed to read ACL: {error}")))?;
    let manager = AclManager::new();
    let mut assignments = Vec::new();
    for (index, line) in contents.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let fields: Vec<_> = line.split_whitespace().collect();
        let invalid =
            || mqtt5::MqttError::Configuration(format!("invalid ACL rule on line {}", index + 1));
        match fields.as_slice() {
            [kind @ ("user" | "role"), name, "topic", filter, "permission", permission]
                if !name.is_empty() && super::valid_filter(filter) =>
            {
                let permission = permission.parse::<Permission>().map_err(|_| invalid())?;
                if *kind == "user" {
                    manager
                        .add_rule(AclRule::new(*name, *filter, permission))
                        .await;
                } else {
                    manager.add_role_rule(name, *filter, permission).await?;
                }
            }
            ["assign", username, role] if !username.is_empty() && !role.is_empty() => {
                assignments.push(((*username).to_owned(), (*role).to_owned(), index + 1));
            }
            _ => return Err(invalid()),
        }
    }
    for (username, role, line) in assignments {
        manager.assign_role(&username, &role).await.map_err(|_| {
            mqtt5::MqttError::Configuration(format!("invalid ACL assignment on line {line}"))
        })?;
    }
    let passwords = PasswordAuthProvider::from_file(passwords)
        .await?
        .with_anonymous(allow_anonymous);
    let acl = manager;
    Ok(ComprehensiveAuthProvider::with_providers(passwords, acl))
}

/// Opt-in TLS listener. Anonymous and authenticated policies require distinct
/// explicit flags so encryption cannot be mistaken for authorization.
pub(crate) fn listener_from_environment(
    auth_enabled: bool,
) -> std::io::Result<Option<(std::net::TcpListener, std::sync::Arc<rustls::ServerConfig>)>> {
    use std::io;
    let configured = [
        "LOCALBRO_EXPERIMENTAL_TLS_ANONYMOUS",
        "LOCALBRO_EXPERIMENTAL_TLS_AUTHENTICATED",
        "LOCALBRO_TLS_CERT",
        "LOCALBRO_TLS_KEY",
        "LOCALBRO_TLS_BIND",
        "LOCALBRO_TLS_CLIENT_CA",
        "LOCALBRO_TLS_REQUIRE_CLIENT_CERT",
    ]
    .iter()
    .any(|name| std::env::var_os(name).is_some());
    if !configured {
        return Ok(None);
    }
    let anonymous = std::env::var_os("LOCALBRO_EXPERIMENTAL_TLS_ANONYMOUS");
    let authenticated = std::env::var_os("LOCALBRO_EXPERIMENTAL_TLS_AUTHENTICATED");
    if auth_enabled {
        if authenticated.as_deref() != Some(std::ffi::OsStr::new("1")) || anonymous.is_some() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "authenticated TLS requires LOCALBRO_EXPERIMENTAL_TLS_AUTHENTICATED=1 and forbids anonymous TLS flag"));
        }
    } else if anonymous.as_deref() != Some(std::ffi::OsStr::new("1")) || authenticated.is_some() {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "TLS has no authentication or ACL; explicit LOCALBRO_EXPERIMENTAL_TLS_ANONYMOUS=1 is required"));
    }
    let cert = std::env::var_os("LOCALBRO_TLS_CERT").ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidInput, "LOCALBRO_TLS_CERT is required")
    })?;
    let key = std::env::var_os("LOCALBRO_TLS_KEY").ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidInput, "LOCALBRO_TLS_KEY is required")
    })?;
    let address: std::net::SocketAddr = std::env::var("LOCALBRO_TLS_BIND")
        .unwrap_or_else(|_| "127.0.0.1:28883".to_owned())
        .parse()
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid LOCALBRO_TLS_BIND"))?;
    let mut config = TlsConfig::new(cert.into(), key.into());
    if let Some(ca) = std::env::var_os("LOCALBRO_TLS_CLIENT_CA") {
        config = config.with_ca_file(ca.into());
    }
    if let Some(value) = std::env::var_os("LOCALBRO_TLS_REQUIRE_CLIENT_CERT") {
        if value != "0" && value != "1" {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "LOCALBRO_TLS_REQUIRE_CLIENT_CERT must be 0 or 1",
            ));
        }
        config = config.with_require_client_cert(value == "1");
    }
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let config = runtime
        .block_on(prepare_tls(&config))
        .map_err(io::Error::other)?;
    let listener = std::net::TcpListener::bind(address)?;
    listener.set_nonblocking(true)?;
    Ok(Some((listener, std::sync::Arc::new(config))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[tokio::test]
    async fn existing_argon2_and_acl_provider_is_fail_closed() {
        let directory =
            std::env::temp_dir().join(format!("localbro-security-test-{}", std::process::id()));
        fs::create_dir_all(&directory).unwrap();
        let passwords = directory.join("passwords.txt");
        let acl = directory.join("acl.txt");
        let hash = PasswordAuthProvider::hash_password("correct-horse").unwrap();
        fs::write(&passwords, format!("alice:{hash}\n")).unwrap();
        fs::write(&acl, "# generated ACL\n\nuser alice topic allowed/# permission readwrite\nrole reader topic role/# permission read\nassign bob reader\n").unwrap();
        let provider = prepare_auth(&passwords, &acl, false).await.unwrap();
        assert!(provider
            .password_provider()
            .verify_user_password("alice", "correct-horse"));
        assert!(!provider
            .password_provider()
            .verify_user_password("alice", "wrong"));
        assert!(!provider
            .password_provider()
            .verify_user_password("unknown", "correct-horse"));
        assert!(
            provider
                .acl_manager()
                .check_publish(Some("alice"), "allowed/test")
                .await
        );
        assert!(
            provider
                .acl_manager()
                .check_subscribe(Some("alice"), "allowed/test")
                .await
        );
        assert!(
            !provider
                .acl_manager()
                .check_publish(Some("alice"), "forbidden/test")
                .await
        );
        assert!(
            !provider
                .acl_manager()
                .check_subscribe(None, "allowed/test")
                .await
        );
        assert!(
            provider
                .acl_manager()
                .check_subscribe(Some("bob"), "role/test")
                .await
        );
        assert!(
            !provider
                .acl_manager()
                .check_publish(Some("bob"), "role/test")
                .await
        );
        assert!(
            prepare_auth(&passwords, &directory.join("missing-acl"), false)
                .await
                .is_err()
        );
        assert!(
            prepare_auth(&directory.join("missing-passwords"), &acl, false)
                .await
                .is_err()
        );
        fs::write(
            &acl,
            "user alice topic # permission readwrite\nuser alice topic secret permission\n",
        )
        .unwrap();
        let error = prepare_auth(&passwords, &acl, false).await.unwrap_err();
        assert!(
            error.to_string().contains("line 2"),
            "malformed deny must fail closed with line number: {error}"
        );
        fs::remove_dir_all(directory).unwrap();
    }
}

/// Correlation must include both the worker's monotonic connection token and
/// a distinct request generation. Results that do not match the still-pending
/// request must be discarded by the reactor.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct AuthTicket {
    pub(crate) client: super::ClientId,
    pub(crate) request_generation: u64,
}

pub(crate) struct AuthRequest {
    pub(crate) ticket: AuthTicket,
    pub(crate) remote: std::net::IpAddr,
    pub(crate) username: Option<String>,
    pub(crate) password: Option<zeroize::Zeroizing<Vec<u8>>>,
}

#[derive(Debug)]
pub(crate) struct AuthCompletion {
    pub(crate) ticket: AuthTicket,
    pub(crate) user_id: Option<String>,
    pub(crate) accepted: bool,
}

type Verification = dyn Fn(&AuthRequest) -> (bool, Option<String>) + Send + Sync + 'static;
type CompletionCallback = Box<dyn FnOnce(AuthCompletion) + Send + 'static>;
struct AuthJob {
    request: AuthRequest,
    complete: CompletionCallback,
}

/// Fixed-size verifier pool. Slow Argon2 work never runs on a reactor thread.
/// Submission is nonblocking and fails closed when the queue is full.
pub(crate) struct AuthPool {
    jobs: std::sync::mpsc::SyncSender<AuthJob>,
}
impl AuthPool {
    pub(crate) fn new(
        provider: std::sync::Arc<ComprehensiveAuthProvider>,
        allow_anonymous: bool,
        workers: usize,
        queue: usize,
    ) -> std::io::Result<Self> {
        let config = mqtt5::broker::config::RateLimitConfig::default();
        let limiter = std::sync::Arc::new(mqtt5::broker::auth::AuthRateLimiter::new(
            config.max_attempts,
            config.window_secs,
            config.lockout_secs,
        ));
        let weak_limiter = std::sync::Arc::downgrade(&limiter);
        std::thread::Builder::new()
            .name("localbro-auth-cleanup".to_owned())
            .spawn(move || loop {
                std::thread::sleep(std::time::Duration::from_secs(60));
                match weak_limiter.upgrade() {
                    Some(limiter) => limiter.cleanup_expired(),
                    None => break,
                }
            })?;
        let verifier: std::sync::Arc<Verification> = std::sync::Arc::new(move |request| {
            let username = request.username.as_deref();
            if username.is_none() && request.password.is_none() {
                return (allow_anonymous, None);
            }
            if !limiter.check_rate_limit_with_username(request.remote, username) {
                return (false, None);
            }
            let outcome = match (username, request.password.as_ref()) {
                (Some(user), Some(password)) => {
                    // Passwords are binary on the wire. The existing store
                    // hashes UTF-8 text; never repair invalid bytes into a
                    // different accepted password via lossy conversion.
                    let accepted = std::str::from_utf8(password).ok().is_some_and(|password| {
                        provider
                            .password_provider()
                            .verify_user_password_blocking(user, password)
                    });
                    (accepted, accepted.then(|| user.to_owned()))
                }
                _ => (false, None),
            };
            limiter.record_attempt_with_username(request.remote, username, outcome.0);
            outcome
        });
        Self::start(verifier, workers, queue)
    }

    fn start(
        verifier: std::sync::Arc<Verification>,
        workers: usize,
        capacity: usize,
    ) -> std::io::Result<Self> {
        if workers == 0 || capacity == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "auth pool sizes must be positive",
            ));
        }
        let (send, receive) = std::sync::mpsc::sync_channel::<AuthJob>(capacity);
        let receive = std::sync::Arc::new(std::sync::Mutex::new(receive));
        for index in 0..workers {
            let receive = receive.clone();
            let verifier = verifier.clone();
            std::thread::Builder::new()
                .name(format!("localbro-auth-{index}"))
                .spawn(move || loop {
                    let job = match receive.lock() {
                        Ok(queue) => queue.recv(),
                        Err(_) => return,
                    };
                    let Ok(job) = job else {
                        return;
                    };
                    let (accepted, user_id) = verifier(&job.request);
                    let completion = AuthCompletion {
                        ticket: job.request.ticket,
                        accepted,
                        user_id,
                    };
                    // Password is zeroized as request is dropped before callback.
                    drop(job.request);
                    (job.complete)(completion);
                })?;
        }
        Ok(Self { jobs: send })
    }

    pub(crate) fn submit(
        &self,
        request: AuthRequest,
        complete: CompletionCallback,
    ) -> std::io::Result<()> {
        self.jobs
            .try_send(AuthJob { request, complete })
            .map_err(|error| {
                let kind = match error {
                    std::sync::mpsc::TrySendError::Full(_) => std::io::ErrorKind::WouldBlock,
                    std::sync::mpsc::TrySendError::Disconnected(_) => {
                        std::io::ErrorKind::BrokenPipe
                    }
                };
                std::io::Error::new(kind, "auth verifier queue unavailable")
            })
    }
}

#[cfg(test)]
mod pool_tests {
    use super::*;
    use std::sync::{mpsc, Arc, Condvar, Mutex};
    use std::time::Duration;
    fn request(token: usize, generation: u64) -> AuthRequest {
        AuthRequest {
            ticket: AuthTicket {
                client: super::super::ClientId { worker: 1, token },
                request_generation: generation,
            },
            remote: "127.0.0.1".parse().unwrap(),
            username: Some("alice".to_owned()),
            password: Some(zeroize::Zeroizing::new(b"secret".to_vec())),
        }
    }
    #[test]
    fn bounded_queue_rejects_without_blocking_and_preserves_tickets() {
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let (started_tx, started_rx) = mpsc::channel();
        let gate_for_verify = gate.clone();
        let verifier: Arc<Verification> = Arc::new(move |_| {
            let _ = started_tx.send(());
            let (lock, wake) = &*gate_for_verify;
            let guard = lock.lock().unwrap();
            drop(wake.wait_while(guard, |open| !*open).unwrap());
            (true, Some("alice".to_owned()))
        });
        let pool = AuthPool::start(verifier, 1, 1).unwrap();
        let (done_tx, done_rx) = mpsc::channel();
        for (token, generation) in [(10, 1), (11, 2)] {
            let done = done_tx.clone();
            pool.submit(
                request(token, generation),
                Box::new(move |result| {
                    done.send(result).unwrap();
                }),
            )
            .unwrap();
            if token == 10 {
                started_rx.recv_timeout(Duration::from_secs(2)).unwrap();
            }
        }
        let error = pool.submit(request(12, 3), Box::new(|_| {})).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock);
        {
            let (lock, wake) = &*gate;
            *lock.lock().unwrap() = true;
            wake.notify_all();
        }
        let first = done_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let second = done_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert!(first.accepted && second.accepted);
        assert_eq!(first.ticket, request(10, 1).ticket);
        assert_eq!(second.ticket, request(11, 2).ticket);
        assert_ne!(first.ticket, request(10, 99).ticket);
        assert_ne!(first.ticket, request(11, 1).ticket);
    }
    #[test]
    fn invalid_utf8_password_is_not_replaced_with_a_valid_password() {
        let provider = Arc::new(ComprehensiveAuthProvider::new());
        provider
            .password_provider()
            .add_user("alice", "\u{fffd}")
            .unwrap();
        let pool = AuthPool::new(provider, false, 1, 2).unwrap();
        let submit = |password: Vec<u8>, generation: u64| {
            let (send, recv) = mpsc::channel();
            let mut req = request(1, generation);
            req.password = Some(zeroize::Zeroizing::new(password));
            pool.submit(
                req,
                Box::new(move |result| {
                    send.send(result).unwrap();
                }),
            )
            .unwrap();
            recv.recv_timeout(Duration::from_secs(5)).unwrap().accepted
        };
        assert!(!submit(vec![0xff], 1));
        assert!(submit("\u{fffd}".as_bytes().to_vec(), 2));
    }

    #[test]
    fn anonymous_success_does_not_reset_failed_password_rate_limit() {
        let provider = Arc::new(ComprehensiveAuthProvider::new());
        provider
            .password_provider()
            .add_user("good", "valid-password")
            .unwrap();
        let pool = AuthPool::new(provider, true, 1, 2).unwrap();
        let submit = |request: AuthRequest| {
            let (send, recv) = mpsc::channel();
            pool.submit(
                request,
                Box::new(move |result| {
                    send.send(result).unwrap();
                }),
            )
            .unwrap();
            recv.recv_timeout(Duration::from_secs(5)).unwrap()
        };
        for generation in 1..=5 {
            let mut bad = request(1, generation);
            bad.username = Some("unknown-user".to_owned());
            assert!(!submit(bad).accepted);
        }
        let mut anonymous = request(2, 6);
        anonymous.username = None;
        anonymous.password = None;
        assert!(submit(anonymous).accepted);
        let mut good = request(3, 7);
        good.username = Some("good".to_owned());
        good.password = Some(zeroize::Zeroizing::new(b"valid-password".to_vec()));
        assert!(
            !submit(good).accepted,
            "anonymous success must not reset IP rate limit"
        );
    }
}

pub(crate) struct AuthSystem {
    pub(crate) provider: std::sync::Arc<ComprehensiveAuthProvider>,
    pub(crate) pool: AuthPool,
    next_generation: std::sync::atomic::AtomicU64,
}
impl AuthSystem {
    #[cfg(test)]
    pub(crate) fn test_instance() -> std::sync::Arc<Self> {
        let provider = std::sync::Arc::new(ComprehensiveAuthProvider::new());
        let pool = AuthPool::new(provider.clone(), false, 1, 1).unwrap();
        std::sync::Arc::new(Self {
            provider,
            pool,
            next_generation: std::sync::atomic::AtomicU64::new(1),
        })
    }
    pub(crate) fn from_environment() -> std::io::Result<Option<std::sync::Arc<Self>>> {
        use std::io;
        let names = [
            "LOCALBRO_EXPERIMENTAL_AUTH",
            "LOCALBRO_AUTH_PASSWORDS",
            "LOCALBRO_AUTH_ACL",
            "LOCALBRO_AUTH_ALLOW_ANONYMOUS",
        ];
        if !names.iter().any(|name| std::env::var_os(name).is_some()) {
            return Ok(None);
        }
        if std::env::var_os("LOCALBRO_EXPERIMENTAL_AUTH").is_none_or(|v| v != "1") {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "experimental auth requires LOCALBRO_EXPERIMENTAL_AUTH=1",
            ));
        }
        let passwords = std::env::var_os("LOCALBRO_AUTH_PASSWORDS").ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "LOCALBRO_AUTH_PASSWORDS is required",
            )
        })?;
        let acl = std::env::var_os("LOCALBRO_AUTH_ACL").ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "LOCALBRO_AUTH_ACL is required")
        })?;
        let allow = match std::env::var_os("LOCALBRO_AUTH_ALLOW_ANONYMOUS") {
            None => false,
            Some(value) if value == "0" => false,
            Some(value) if value == "1" => true,
            Some(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "LOCALBRO_AUTH_ALLOW_ANONYMOUS must be 0 or 1",
                ))
            }
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let provider = std::sync::Arc::new(
            runtime
                .block_on(prepare_auth(Path::new(&passwords), Path::new(&acl), allow))
                .map_err(io::Error::other)?,
        );
        let pool = AuthPool::new(provider.clone(), allow, 2, 64)?;
        Ok(Some(std::sync::Arc::new(Self {
            provider,
            pool,
            next_generation: std::sync::atomic::AtomicU64::new(1),
        })))
    }

    pub(crate) fn ticket(&self, client: super::ClientId) -> std::io::Result<AuthTicket> {
        use std::sync::atomic::Ordering;
        let request_generation = self
            .next_generation
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
                value.checked_add(1)
            })
            .map_err(|_| std::io::Error::other("auth generation exhausted"))?;
        Ok(AuthTicket {
            client,
            request_generation,
        })
    }

    pub(crate) fn authorize_publish(&self, user: Option<&str>, topic: &str) -> bool {
        futures::executor::block_on(self.provider.acl_manager().check_publish(user, topic))
    }
    pub(crate) fn authorize_subscribe(&self, user: Option<&str>, filter: &str) -> bool {
        futures::executor::block_on(self.provider.acl_manager().check_subscribe(user, filter))
    }
}
