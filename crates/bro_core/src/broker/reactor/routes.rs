use super::{
    fanout, io, masks, matches_filter, Arc, AtomicU64, ClientId, HashMap, Instant, Mutex, Ordering,
    RouterState, Subscription, MAX_PENDING_DELIVERIES,
};
use std::hash::{BuildHasher, RandomState};
use std::sync::{atomic::AtomicBool, RwLock};

struct Exact {
    plan: std::sync::OnceLock<Arc<LastRoute>>,
    persistent: bool,
    subs: Arc<[Subscription]>,
}

#[derive(Default)]
struct Index {
    exact: HashMap<Arc<str>, Arc<Exact>>,
    masks: Option<Arc<masks::Masks>>,
    // A thread-local match can also depend on an absent exact subscription.
    version: Arc<()>,
}

const CACHE_SIZE: usize = 256;
struct Cached {
    version: std::sync::Weak<()>,
    name: Arc<str>,
    recipients: Arc<[Subscription]>,
    plan: Option<Arc<LastRoute>>,
}

thread_local! {
    static CACHE: std::cell::RefCell<Vec<Option<Cached>>> =
        std::cell::RefCell::new((0..CACHE_SIZE).map(|_|None).collect());
}

// Routes are immutable. Keep only the plans, never a whole snapshot.
pub(super) struct RouteCache {
    generation: u64,
    entries: Vec<Arc<LastRoute>>,
    eviction: u32,
    misses: u8,
}

fn capacity() -> usize {
    static LIMIT: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *LIMIT.get_or_init(
        || match std::env::var("LOCALBRO_MIO_ROUTE_CACHE").as_deref() {
            Ok("1") => 1,
            Ok("4") => 4,
            Ok("8") => 8,
            Ok("16") => 16,
            _ => 32,
        },
    )
}

impl RouteCache {
    fn insert(slot: &mut Option<Self>, generation: u64, plan: Arc<LastRoute>) {
        let cache = slot.get_or_insert_with(|| Self {
            generation,
            entries: Vec::with_capacity(1),
            eviction: 0,
            misses: 0,
        });
        if generation != cache.generation {
            cache.entries.clear();
            cache.eviction = 0;
            cache.misses = 0;
            cache.generation = generation;
        }
        cache
            .entries
            .retain(|route| !route.invalid.load(Ordering::Acquire));
        // Expand only on repeated misses at the current capacity. A change
        // of routing generation starts a fresh observation window.
        let window = match cache.misses {
            0..=7 => 8,
            8..=23 => 16,
            _ => 32,
        };
        let limit = capacity().min(window);
        if cache.entries.len() == limit && limit < capacity() {
            cache.misses += 1;
        }
        if cache.entries.len() < limit {
            cache.entries.push(plan);
        } else {
            // FIFO would miss every publication in a cycle longer than the cache.
            // Mix the eviction index without hashing the topic a second time.
            cache.eviction = cache
                .eviction
                .wrapping_mul(1_664_525)
                .wrapping_add(1_013_904_223);
            let victim = ((cache.eviction >> 16) as usize) & (limit - 1);
            cache.entries[victim] = plan;
        }
    }

    #[inline]
    fn find(&self, generation: u64, topic: &[u8]) -> Option<&LastRoute> {
        if generation != self.generation {
            return None;
        }
        self.entries
            .iter()
            .find(|r| r.name.as_bytes() == topic && !r.invalid.load(Ordering::Acquire))
            .map(Arc::as_ref)
    }

    pub(super) fn stale(&self, routes: &Routes) -> bool {
        self.generation != routes.generation.load(Ordering::Acquire)
    }
}

pub(super) struct LastRoute {
    invalid: AtomicBool,
    pub(super) name: Arc<str>,
    pub(super) subs: Arc<[Subscription]>,
    pub(super) completions: [usize; 2],
    // One terminal recipient per worker, separately for each ACK policy.
    pub(super) groups: Box<[Arc<fanout::Group>]>,
    pub(super) qos1_ends: u128,
    pub(super) qos2_ends: u128,
}

impl LastRoute {
    fn new(name: Arc<str>, subs: Arc<[Subscription]>) -> Self {
        let groups = fanout::plan(&name, &subs);
        let (mut qos1_ends, mut qos2_ends) = (0, 0);
        if subs.len() > 1 && groups.is_empty() {
            let mut seen1 = masks::Workers::default();
            let mut seen2 = masks::Workers::default();
            for (i, sub) in subs.iter().enumerate().rev() {
                let worker = sub.client.worker;
                if !seen2.contains(worker) {
                    seen2.mark(worker);
                    qos2_ends |= 1u128 << i;
                }
                // QoS 1 publishers do not wait for downgraded QoS 0 deliveries.
                if sub.qos != 0 && !seen1.contains(worker) {
                    seen1.mark(worker);
                    qos1_ends |= 1u128 << i;
                }
            }
        }
        Self {
            invalid: AtomicBool::new(false),
            completions: if groups.is_empty() {
                [
                    qos1_ends.count_ones() as usize,
                    qos2_ends.count_ones() as usize,
                ]
            } else {
                [groups.iter().filter(|g| g.qos1_ack).count(), groups.len()]
            },
            groups,
            name,
            subs,
            qos1_ends,
            qos2_ends,
        }
    }
}

#[derive(Default)]
pub(super) struct Routes {
    generation: AtomicU64,
    hash: RandomState,
    index: RwLock<Index>,
}

impl Routes {
    // Writers hold the router mutex. Readers release this lock before scheduling.
    pub fn update<'a>(&self, router: &RouterState, mut filters: impl Iterator<Item = &'a str>) {
        let Some(first) = filters.next() else { return };
        let mut index = self.index.write().unwrap();
        let mut changes = Vec::new();
        for filter in std::iter::once(first).chain(filters) {
            if filter.contains(['+', '#']) {
                changes.push(filter);
                continue;
            }
            if let Some(old) = index.exact.remove(filter) {
                if let Some(plan) = old.plan.get() {
                    plan.invalid.store(true, Ordering::Release);
                }
            }
            if let Some((topic, subs)) = router.subscriptions.get_key_value(filter) {
                index.exact.insert(
                    topic.clone(),
                    Arc::new(Exact {
                        plan: std::sync::OnceLock::new(),
                        persistent: subs.iter().any(|s| s.persistent_id.is_some()),
                        subs: Arc::from(subs.as_slice()),
                    }),
                );
            }
        }
        // Combined exact + wildcard matches are not owned by a single Exact.
        if !changes.is_empty() || index.masks.is_some() {
            if router.wildcard_filters == 0 {
                index.masks = None;
            } else if !changes.is_empty() {
                let masks = index.masks.get_or_insert_with(Arc::default);
                Arc::make_mut(masks).update(router, &changes);
            }
            index.version = Arc::new(());
            self.generation.fetch_add(1, Ordering::Release);
        }
    }

    #[cfg(test)]
    pub fn visit(
        &self,
        topic: &str,
        mut schedule: impl FnMut(&Arc<str>, &Subscription) -> io::Result<()>,
    ) -> io::Result<bool> {
        self.visit_inner(topic, false, None, |name, sub, _| schedule(name, sub))
    }

    // LastRoute is populated only after validating a PUBLISH name. Exact
    // byte equality therefore also validates UTF-8 and the topic syntax.
    #[inline]
    pub(super) fn cached_publish<'a>(
        &self,
        cache: &'a RouteCache,
        topic: &[u8],
    ) -> Option<&'a LastRoute> {
        cache.find(self.generation.load(Ordering::Acquire), topic)
    }

    pub(super) fn visit_inner(
        &self,
        topic: &str,
        locked: bool,
        last: Option<&mut Option<RouteCache>>,
        mut schedule: impl FnMut(&Arc<str>, &Subscription, usize) -> io::Result<()>,
    ) -> io::Result<bool> {
        if let Some(cache) = last.as_deref().and_then(Option::as_ref) {
            if let Some(route) = self.cached_publish(cache, topic.as_bytes()) {
                for sub in route.subs.iter() {
                    schedule(&route.name, sub, route.subs.len())?;
                }
                return Ok(true);
            }
        }
        let index = self.index.read().unwrap();
        let generation = self.generation.load(Ordering::Acquire);
        let exact = index.exact.get_key_value(topic);
        if !locked && exact.is_some_and(|(_, entry)| entry.persistent) {
            return Ok(false);
        }
        if let Some(masks) = index.masks.clone() {
            let version = index.version.clone();
            let exact = exact.map(|(name, entry)| (name.clone(), entry.clone()));
            drop(index);
            let slot =
                usize::try_from(self.hash.hash_one(topic) % CACHE_SIZE as u64).unwrap_or_default();
            let (name, recipients, plan) = CACHE.with(|cache| {
                let mut cache = cache.borrow_mut();
                let entry = &mut cache[slot];
                if let Some(cached) = entry {
                    if cached.version.as_ptr() == Arc::as_ptr(&version) && &*cached.name == topic {
                        return (
                            cached.name.clone(),
                            cached.recipients.clone(),
                            cached.plan.clone(),
                        );
                    }
                }
                let (name, subs) = exact.as_ref().map_or_else(
                    || (Arc::from(topic), &[][..]),
                    |(name, entry)| (name.clone(), entry.subs.as_ref()),
                );
                let recipients: Arc<[Subscription]> = masks.resolve(topic, subs).into();
                let plan = (last.is_some()
                    && name.len() <= 1024
                    && recipients.len() <= MAX_PENDING_DELIVERIES
                    && !recipients.iter().any(|s| s.persistent_id.is_some()))
                .then(|| Arc::new(LastRoute::new(name.clone(), recipients.clone())));
                // A weak reference pins the allocation identity, not the old route table.
                if name.len() <= 1024 && recipients.len() <= 128 {
                    *entry = Some(Cached {
                        version: Arc::downgrade(&version),
                        name: name.clone(),
                        recipients: recipients.clone(),
                        plan: plan.clone(),
                    });
                }
                (name, recipients, plan)
            });
            // Persistent deliveries still need live session state. Decide before
            // scheduling any recipient, otherwise the fallback would duplicate sends.
            if !locked && recipients.iter().any(|s| s.persistent_id.is_some()) {
                return Ok(false);
            }
            if let Some(slot) = last {
                if name.len() <= 1024 && recipients.len() <= MAX_PENDING_DELIVERIES {
                    let plan = plan.unwrap_or_else(|| {
                        Arc::new(LastRoute::new(name.clone(), recipients.clone()))
                    });
                    RouteCache::insert(slot, generation, plan);
                }
            }
            for sub in recipients.iter() {
                schedule(&name, sub, recipients.len())?;
            }
        } else if let Some((name, entry)) = exact {
            // Install the plan under the read lock so removal cannot miss it.
            let subs = entry.subs.clone();
            let name = name.clone();
            if let Some(slot) = last {
                if name.len() <= 1024 && subs.len() <= MAX_PENDING_DELIVERIES {
                    let plan = entry
                        .plan
                        .get_or_init(|| Arc::new(LastRoute::new(name.clone(), subs.clone())));
                    RouteCache::insert(slot, generation, plan.clone());
                }
            }
            drop(index);
            for sub in subs.iter() {
                schedule(&name, sub, subs.len())?;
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
        if !self.locked.is_multiple_of(1024) {
            return router.lock().unwrap();
        }
        let start = Instant::now();
        let guard = router.lock().unwrap();
        self.nanos = self
            .nanos
            .saturating_add(u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX));
        self.samples += 1;
        guard
    }
}

// Reload under the writer lock so reconnects cannot leave stale session targets.
pub(super) fn visit_locked(
    index: Option<&Routes>,
    router: &mut RouterState,
    topic: &str,
    mut deliver: impl FnMut(&mut RouterState, &Arc<str>, &Subscription) -> io::Result<()>,
) -> io::Result<()> {
    if let Some(index) = index {
        index.visit_inner(topic, true, None, |name, sub, _| deliver(router, name, sub))?;
        return Ok(());
    }
    // Reference matcher for LOCALBRO_ROUTER_MUTEX=1.
    let mut matches = HashMap::<ClientId, Subscription>::new();
    for (filter, subs) in &router.subscriptions {
        if matches_filter(filter, topic) {
            for sub in subs {
                matches
                    .entry(sub.client)
                    .and_modify(|s| {
                        s.qos = s.qos.max(sub.qos);
                        s.no_local &= sub.no_local;
                        s.retain_as_published |= sub.retain_as_published;
                        if s.sub_id == 0 {
                            s.sub_id = sub.sub_id;
                        }
                    })
                    .or_insert_with(|| sub.clone());
            }
        }
    }
    let name = Arc::from(topic);
    for sub in matches.values() {
        deliver(router, &name, sub)?;
    }
    Ok(())
}

#[cfg(test)]
mod cache_tests {
    use super::*;

    #[test]
    fn alternating_topics_grow_with_misses_and_reset_on_change() {
        let mut cache = None;
        let names: Vec<_> = (0..32)
            .map(|i| Arc::new(LastRoute::new(Arc::from(format!("a/{i}")), Arc::from([]))))
            .collect();
        for name in names.iter().cycle().take(32 * 5) {
            if cache
                .as_ref()
                .and_then(|c: &RouteCache| c.find(1, name.name.as_bytes()))
                .is_none()
            {
                RouteCache::insert(&mut cache, 1, name.clone());
            }
        }
        let old = cache.as_ref().unwrap();
        assert_eq!(old.entries.len(), capacity());
        if capacity() == 32 {
            assert!(names
                .iter()
                .all(|n| old.find(1, n.name.as_bytes()).is_some()));
        }
        assert!(old.find(2, b"a/0").is_none());
        RouteCache::insert(&mut cache, 2, names[0].clone());
        assert_eq!(cache.unwrap().entries.len(), 1);
    }

    #[test]
    fn wide_plan_shared_until_generation_changes() {
        let index = Routes::default();
        let mut router = RouterState::default();
        let subs: Vec<_> = (0..1024)
            .map(|i| Subscription {
                client: ClientId {
                    worker: i % 65,
                    token: i + 1,
                },
                qos: if i % 65 == 64 { 0 } else { 1 },
                no_local: false,
                retain_as_published: false,
                sub_id: 0,
                persistent_id: None,
                #[cfg(feature = "security-preparation")]
                principal: None,
            })
            .collect();
        router.subscriptions.insert(Arc::from("wide"), subs);
        index.update(&router, ["wide"].into_iter());
        let mut caches = [None, None];
        for cache in &mut caches {
            assert!(index
                .visit_inner("wide", false, Some(cache), |_, _, _| Ok(()))
                .unwrap());
        }
        let first = caches[0].as_ref().unwrap();
        let second = caches[1].as_ref().unwrap();
        let plan = index.cached_publish(first, b"wide").unwrap();
        assert_eq!(plan.completions, [64, 65]);
        assert_eq!(
            plan.groups.iter().map(|g| g.members.len()).sum::<usize>(),
            1024
        );
        assert!(std::ptr::eq(
            plan,
            index.cached_publish(second, b"wide").unwrap()
        ));
        router.subscriptions.remove("wide");
        index.update(&router, ["wide"].into_iter());
        assert!(index.cached_publish(first, b"wide").is_none());
        assert!(index.cached_publish(second, b"wide").is_none());
    }
}
