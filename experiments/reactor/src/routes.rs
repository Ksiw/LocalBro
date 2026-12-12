use super::*;
use arc_swap::ArcSwap;
use std::hash::{BuildHasher, RandomState};

// None means at least one persistent recipient needs the live session table.
type Shard = HashMap<Arc<str>, Option<Arc<[Subscription]>>>;

#[derive(Clone)]
struct Snapshot {
    shards: [Arc<Shard>; 64],
    masks: Option<Arc<masks::Masks>>,
}

impl Default for Snapshot {
    fn default() -> Self {
        Self {
            shards: std::array::from_fn(|_| Arc::default()),
            masks: None,
        }
    }
}

const CACHE_SIZE: usize = 256;
struct Cached {
    version: std::sync::Weak<Snapshot>,
    name: Arc<str>,
    recipients: Arc<[Subscription]>,
}

thread_local! {
    static CACHE: std::cell::RefCell<Vec<Option<Cached>>> =
        std::cell::RefCell::new((0..CACHE_SIZE).map(|_|None).collect());
}

#[derive(Default)]
pub(super) struct Routes {
    hash: RandomState,
    current: ArcSwap<Snapshot>,
}

impl Routes {
    fn shard(&self, topic: &str) -> usize {
        self.hash.hash_one(topic) as usize % 64
    }

    // Writers hold the router mutex. Publish all affected filters together.
    pub fn update<'a>(&self, router: &RouterState, filters: impl Iterator<Item = &'a str>) {
        let mut next = None;
        let mut changes = Vec::new();
        for filter in filters {
            let snapshot = next.get_or_insert_with(|| (**self.current.load()).clone());
            if filter.contains(['+', '#']) {
                changes.push(filter);
                continue;
            }
            let shard = Arc::make_mut(&mut snapshot.shards[self.shard(filter)]);
            if let Some((topic, subs)) = router.subscriptions.get_key_value(filter) {
                let exact = subs
                    .iter()
                    .all(|sub| sub.persistent_id.is_none())
                    .then(|| Arc::from(subs.as_slice()));
                shard.insert(topic.clone(), exact);
            } else {
                shard.remove(filter);
            }
        }
        if let Some(mut snapshot) = next {
            if !changes.is_empty() {
                snapshot.masks = if router.wildcard_filters != 0 {
                    let mut masks = snapshot.masks.take().unwrap_or_default();
                    Arc::make_mut(&mut masks).update(router, &changes);
                    Some(masks)
                } else {
                    None
                };
            }
            self.current.store(Arc::new(snapshot));
        }
    }

    pub fn visit(
        &self,
        topic: &str,
        mut schedule: impl FnMut(&Arc<str>, &Subscription) -> io::Result<()>,
    ) -> io::Result<bool> {
        let snapshot = self.current.load();
        let exact = match snapshot.shards[self.shard(topic)].get_key_value(topic) {
            Some((_, None)) => return Ok(false),
            Some((name, Some(subs))) => Some((name, subs.as_ref())),
            None => None,
        };
        if let Some(masks) = &snapshot.masks {
            let slot = self.hash.hash_one(topic) as usize % CACHE_SIZE;
            let (name, recipients) = CACHE.with(|cache| {
                let mut cache = cache.borrow_mut();
                let entry = &mut cache[slot];
                if let Some(cached) = entry {
                    if cached.version.as_ptr() == Arc::as_ptr(&snapshot) && &*cached.name == topic {
                        return (cached.name.clone(), cached.recipients.clone());
                    }
                }
                let (name, subs) = exact.map_or_else(
                    || (Arc::from(topic), &[][..]),
                    |(name, subs)| (name.clone(), subs),
                );
                let recipients: Arc<[Subscription]> = masks.resolve(topic, subs).into();
                // A weak reference pins the allocation identity, not the old route table.
                if name.len() <= 1024 && recipients.len() <= 128 {
                    *entry = Some(Cached {
                        version: Arc::downgrade(&snapshot),
                        name: name.clone(),
                        recipients: recipients.clone(),
                    });
                }
                (name, recipients)
            });
            // Persistent deliveries still need live session state. Decide before
            // scheduling any recipient, otherwise the fallback would duplicate sends.
            if recipients.iter().any(|s| s.persistent_id.is_some()) {
                return Ok(false);
            }
            for sub in recipients.iter() {
                schedule(&name, sub)?;
            }
        } else if let Some((name, subs)) = exact {
            for sub in subs {
                schedule(name, sub)?;
            }
        }
        Ok(true)
    }
}

#[derive(Default)]
pub(super) struct Timing {
    pub fast: u64,
    pub locked: u64,
    pub samples: u64,
    pub nanos: u64,
}

impl Timing {
    pub fn acquire<'a>(
        &mut self,
        router: &'a Mutex<RouterState>,
    ) -> std::sync::MutexGuard<'a, RouterState> {
        self.locked += 1;
        if self.locked % 1024 != 0 {
            return router.lock().unwrap();
        }
        let start = Instant::now();
        let guard = router.lock().unwrap();
        self.nanos += start.elapsed().as_nanos() as u64;
        self.samples += 1;
        guard
    }
}
