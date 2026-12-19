//! Per-worker timers and deferred buffer reclamation.
use super::{Client, Duration, HashMap, HashSet, Instant, LARGE_BUFFER};

const TICK_MS: u64 = 500;

pub(super) struct Clients {
    pub(super) entries: super::slots::Slots,
    pub(super) timers: Timers,
    pub(super) large: Vec<usize>,
}

impl Clients {
    pub(super) fn new() -> Self {
        Self {
            entries: super::slots::Slots::default(),
            timers: Timers::new(Instant::now()),
            large: Vec::new(),
        }
    }

    pub(super) fn insert(&mut self, client: Client) -> std::io::Result<usize> {
        let token = self.entries.insert(client)?;
        self.timers
            .schedule(token, self.entries.get_mut(token).unwrap());
        Ok(token)
    }

    pub(super) fn remove(&mut self, token: usize) -> Option<Client> {
        let client = self.entries.remove(token)?;
        self.timers.cancel(token, client.timer_tick);
        Some(client)
    }

    pub(super) fn release_buffers(&mut self) {
        // Closed tokens are never reused. Forget them on the next tick.
        self.large.retain(|token| {
            let Some(client) = self.entries.get_mut(*token) else {
                return false;
            };
            client.release_buffers();
            client.buffer_tracked = client.has_large_buffers();
            client.buffer_tracked
        });
    }
}

impl Client {
    fn has_large_buffers(&self) -> bool {
        self.input.capacity() >= LARGE_BUFFER || self.output.capacity() >= LARGE_BUFFER
    }

    pub(super) fn track_buffers(&mut self, token: usize, large: &mut Vec<usize>) {
        if !self.buffer_tracked && self.has_large_buffers() {
            self.buffer_tracked = true;
            large.push(token);
        }
    }
}

// Sparse timing wheel. Absolute ticks avoid collisions across revolutions.
// Only occupied slots allocate storage. Tick zero denotes a disabled timer.
pub(super) struct Timers {
    start: Instant,
    cursor: u64,
    slots: HashMap<u64, HashSet<usize>>,
}

impl Timers {
    fn new(start: Instant) -> Self {
        Self {
            start,
            cursor: 0,
            slots: HashMap::new(),
        }
    }

    fn tick(&self, now: Instant) -> u64 {
        let elapsed = now.saturating_duration_since(self.start);
        elapsed.as_secs() * (1000 / TICK_MS) + u64::from(elapsed.subsec_millis()) / TICK_MS
    }

    fn cancel(&mut self, token: usize, tick: u64) {
        if let Some(slot) = self.slots.get_mut(&tick) {
            slot.remove(&token);
            if slot.is_empty() {
                self.slots.remove(&tick);
            }
        }
    }

    pub(super) fn schedule(&mut self, token: usize, client: &mut Client) {
        self.cancel(token, client.timer_tick);
        client.timer_tick = 0;
        if let Some(deadline) = client.deadline() {
            // Expiry is strictly after the deadline, even at a tick boundary.
            let tick = (self.tick(deadline) + 1).max(self.cursor + 1);
            self.slots.entry(tick).or_default().insert(token);
            client.timer_tick = tick;
        }
    }

    pub(super) fn until_tick(&self, now: Instant) -> Duration {
        (self.start + Duration::from_millis((self.cursor + 1) * TICK_MS))
            .saturating_duration_since(now)
    }

    pub(super) fn due(&mut self, now: Instant) -> Option<HashSet<usize>> {
        let end = self.tick(now);
        while self.cursor < end {
            self.cursor += 1;
            if let Some(slot) = self.slots.remove(&self.cursor) {
                return Some(slot);
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests_a::test_client;
    use super::*;

    #[test]
    fn deadlines_follow_activity_and_cancel_on_disconnect() {
        let client = test_client();
        let start = client.last_activity;
        let mut clients = Clients::new();
        clients.timers = Timers::new(start);
        assert_eq!(clients.insert(client).unwrap(), 1);
        let c = clients.entries.get_mut(1).unwrap();
        c.connected = true;
        c.keepalive = Duration::from_secs(2);
        clients.timers.schedule(1, c);
        assert_eq!(clients.timers.slots.len(), 1);
        c.last_activity += Duration::from_secs(2);
        assert!(clients.timers.due(start + Duration::from_secs(3)).is_none());
        let now = start + Duration::from_millis(3500);
        assert!(clients.timers.due(now).unwrap().contains(&1));
        assert!(!c.expired(now));
        clients.timers.schedule(1, c);
        assert!(clients.timers.due(start + Duration::from_secs(5)).is_none());
        let late = start + Duration::from_secs(6);
        assert!(clients.timers.due(late).unwrap().contains(&1));
        assert!(c.expired(late));
        c.keepalive = Duration::from_secs(65535);
        clients.timers.schedule(1, c);
        clients.remove(1);
        assert!(clients.timers.slots.is_empty());
    }

    #[test]
    fn disabled_keepalive_and_oversized_buffers_are_independent() {
        let mut clients = Clients::new();
        let token = clients.insert(test_client()).unwrap();
        let c = clients.entries.get_mut(token).unwrap();
        c.connected = true;
        c.keepalive = Duration::ZERO;
        clients.timers.schedule(token, c);
        assert!(clients.timers.slots.is_empty());
        c.track_buffers(token, &mut clients.large);
        assert!(clients.large.is_empty());
        c.output.reserve(LARGE_BUFFER);
        c.output.push(1);
        c.track_buffers(token, &mut clients.large);
        c.track_buffers(token, &mut clients.large);
        clients.release_buffers();
        assert_eq!(clients.large, [token]);
        clients.entries.get_mut(token).unwrap().output.clear();
        clients.release_buffers();
        assert!(clients.large.is_empty());
        assert_eq!(clients.entries.get_mut(token).unwrap().output.capacity(), 0);
    }
}
