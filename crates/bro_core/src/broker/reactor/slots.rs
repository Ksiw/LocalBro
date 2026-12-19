//! Worker-local storage. The low bits select a slot, the high bits identify
//! its incarnation. Delayed socket events and queued deliveries retain both.
use super::Client;
use std::io;

const PAGE: usize = 64;
#[cfg(target_pointer_width = "64")]
const STRIDE: usize = 1 << 32;
#[cfg(target_pointer_width = "32")]
const STRIDE: usize = 1 << 20;

struct Slot {
    token: usize,
    client: Option<Client>,
}

#[derive(Default)]
pub(super) struct Slots {
    // Growing the outer vector moves page descriptors only.
    pages: Vec<Vec<Slot>>,
    free: Vec<usize>,
}

impl Slots {
    fn slot(&mut self, index: usize) -> Option<&mut Slot> {
        self.pages.get_mut(index / PAGE)?.get_mut(index % PAGE)
    }

    fn index(token: usize) -> usize {
        // Reserve zero for the worker waker.
        token.wrapping_sub(1) % STRIDE
    }

    pub(super) fn insert(&mut self, client: Client) -> io::Result<usize> {
        if let Some(index) = self.free.pop() {
            let slot = self.slot(index).expect("free slot belongs to this worker");
            debug_assert!(slot.client.is_none());
            slot.client = Some(client);
            return Ok(slot.token);
        }
        if self.pages.last().is_none_or(|page| page.len() == PAGE) {
            if self.pages.len() >= STRIDE / PAGE {
                return Err(io::Error::other("worker client slots exhausted"));
            }
            self.pages.push(Vec::with_capacity(PAGE));
        }
        let base = (self.pages.len() - 1) * PAGE;
        let page = self.pages.last_mut().unwrap();
        let token = base + page.len() + 1;
        page.push(Slot {
            token,
            client: Some(client),
        });
        Ok(token)
    }

    #[inline]
    pub(super) fn get_mut(&mut self, token: usize) -> Option<&mut Client> {
        let slot = self.slot(Self::index(token))?;
        if slot.token != token {
            return None;
        }
        slot.client.as_mut()
    }

    pub(super) fn remove(&mut self, token: usize) -> Option<Client> {
        let index = Self::index(token);
        let slot = self.slot(index)?;
        if slot.token != token {
            return None;
        }
        let client = slot.client.take()?;
        // Retire exhausted slots permanently rather than wrapping a generation.
        if let Some(next) = token.checked_add(STRIDE).filter(|&n| n != usize::MAX) {
            slot.token = next;
            self.free.push(index);
        }
        Some(client)
    }

    pub(super) fn values(&self) -> impl Iterator<Item = &Client> {
        self.pages
            .iter()
            .flatten()
            .filter_map(|slot| slot.client.as_ref())
    }
}

#[cfg(test)]
mod tests {
    use super::{Slots, PAGE, STRIDE};
    use crate::broker::reactor::tests_a::test_client;

    #[test]
    fn stale_events_cannot_reach_replacement_clients() {
        let mut slots = Slots::default();
        for i in 1..=PAGE + 1 {
            assert_eq!(slots.insert(test_client()).unwrap(), i);
        }
        for old in [1, PAGE, PAGE + 1] {
            let client = slots.remove(old).unwrap();
            let new = slots.insert(client).unwrap();
            assert_eq!(new, old + STRIDE);
            assert!(slots.get_mut(old).is_none());
            assert!(slots.remove(old).is_none());
            assert!(slots.get_mut(new).is_some());
        }
        assert!(slots.get_mut(0).is_none());
        assert_eq!(slots.values().count(), PAGE + 1);
    }
}
