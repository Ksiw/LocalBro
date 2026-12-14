use super::*;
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
