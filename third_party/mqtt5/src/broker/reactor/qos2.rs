//! In-memory QoS 2 receive state machine used by the opt-in experimental path.
//!
//! It tracks routing independently for each target, including work submitted to
//! another worker. The caller must preserve this state across reconnections and
//! resolve every submitted delivery before acknowledging completion.
use super::PublishCompletion;
use std::collections::HashMap;
use std::hash::Hash;
use std::io;
use std::sync::atomic::Ordering;
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Message {
    pub topic: Arc<str>,
    pub payload: super::Payload,
    pub retain: bool,
}

impl Message {
    fn size(&self) -> usize {
        self.topic
            .len()
            .saturating_add(self.payload.len())
            .saturating_add(9)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PublishResult {
    New,
    Duplicate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TargetState {
    Pending,
    InFlight,
    Accepted,
}

#[derive(Debug)]
enum Phase<T> {
    AwaitRelease,
    // Clean sessions have no durable targets to retry. One completion covers
    // the whole fanout, while the stored message still validates duplicates.
    Batch(Arc<PublishCompletion>, usize),
    Routing(Box<Routing<T>>),
}

// Only serial routing tracks per-target retries. Keep its two maps out
// of every slot in the hot packet ID window.
#[derive(Debug)]
struct Routing<T> {
    targets: HashMap<T, TargetState>,
    pending: usize,
    remaining: usize,
    receipts: HashMap<T, Arc<PublishCompletion>>,
}

#[derive(Debug)]
struct Entry<T> {
    message: Message,
    phase: Phase<T>,
}

// Sequential packet IDs map directly to a power-of-two window. Grow only
// on collision, so one inflight message needs just one slot. Arbitrary IDs
// and larger windows remain valid through the overflow map.
#[derive(Debug)]
struct IdWindow<V> {
    slots: Vec<Option<(u16, V)>>,
    overflow: HashMap<u16, V>,
}

impl<V> IdWindow<V> {
    fn new() -> Self {
        Self {
            slots: Vec::new(),
            overflow: HashMap::new(),
        }
    }

    fn index(&self, id: u16) -> usize {
        usize::from(id) & self.slots.len().wrapping_sub(1)
    }

    // The caller has already ruled out a duplicate ID.
    fn insert(&mut self, id: u16, value: V) {
        if self.slots.is_empty() {
            self.slots.push(Some((id, value)));
            return;
        }
        let mut index = self.index(id);
        while self.slots[index].is_some() {
            let width = self.slots.len();
            if width == 64 {
                self.overflow.insert(id, value);
                return;
            }
            self.slots.resize_with(width * 2, || None);
            for i in 0..width {
                if self.slots[i]
                    .as_ref()
                    .is_some_and(|(key, _)| self.index(*key) != i)
                {
                    self.slots[i + width] = self.slots[i].take();
                }
            }
            index = self.index(id);
        }
        self.slots[index] = Some((id, value));
    }

    fn get(&self, id: &u16) -> Option<&V> {
        match self.slots.get(self.index(*id)) {
            Some(Some((key, value))) if key == id => Some(value),
            _ => self.overflow.get(id),
        }
    }

    fn get_mut(&mut self, id: &u16) -> Option<&mut V> {
        let index = self.index(*id);
        match self.slots.get_mut(index) {
            Some(Some((key, value))) if key == id => Some(value),
            _ => self.overflow.get_mut(id),
        }
    }

    fn remove(&mut self, id: &u16) -> Option<V> {
        let index = self.index(*id);
        if let Some(slot) = self.slots.get_mut(index) {
            if slot.as_ref().is_some_and(|(key, _)| key == id) {
                return slot.take().map(|(_, value)| value);
            }
        }
        self.overflow.remove(id)
    }
}

/// Owned by a persistent session, not a TCP connection.  The caller must keep
/// it alive when that connection is replaced and serialize access to it.
#[derive(Debug)]
pub(crate) struct Incoming<T> {
    entries: IdWindow<Entry<T>>,
    bytes: usize,
    max_bytes: usize,
    max_targets: usize,
    target_slots: usize,
}

// The final decrement publishes all recipient failures. Do not confuse
// a finished batch with a successful one, even on an early PUBREL.
fn batch_accepted(receipt: &PublishCompletion) -> io::Result<bool> {
    if receipt.outstanding.load(Ordering::Acquire) != 0 {
        return Ok(false);
    }
    if receipt.rejected() {
        return Err(io::Error::new(
            io::ErrorKind::BrokenPipe,
            "QoS 2 delivery was not accepted",
        ));
    }
    Ok(true)
}

impl<T: Eq + Hash + Clone> Incoming<T> {
    pub fn new(max_bytes: usize, max_targets: usize) -> Self {
        Self {
            entries: IdWindow::new(),
            bytes: 0,
            max_bytes,
            max_targets,
            target_slots: 0,
        }
    }

    /// Store first PUBLISH before PUBREC. Duplicate PUBLISH is acknowledged
    /// without replacing the stored message or scheduling delivery again.
    pub fn publish(&mut self, id: u16, dup: bool, message: Message) -> io::Result<PublishResult> {
        self.insert(id, dup, message, Phase::AwaitRelease)
    }

    fn insert(
        &mut self,
        id: u16,
        dup: bool,
        message: Message,
        phase: Phase<T>,
    ) -> io::Result<PublishResult> {
        if id == 0 {
            return Err(io::ErrorKind::InvalidData.into());
        }
        if let Some(entry) = self.entries.get(&id) {
            if !dup || entry.message != message {
                return Err(io::ErrorKind::InvalidData.into());
            }
            return Ok(PublishResult::Duplicate);
        }
        let size = message.size();
        // A new nonzero u16 already implies fewer than 65535 live IDs.
        if self.bytes.saturating_add(size) > self.max_bytes {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "QoS 2 receive limit",
            ));
        }
        self.entries.insert(id, Entry { message, phase });
        self.bytes += size;
        Ok(PublishResult::New)
    }

    pub fn discard_unreleased(&mut self, id: u16) -> io::Result<()> {
        let entry = self.entries.get(&id).ok_or(io::ErrorKind::InvalidInput)?;
        if !matches!(entry.phase, Phase::AwaitRelease) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let entry = self.entries.remove(&id).unwrap();
        self.bytes -= entry.message.size();
        Ok(())
    }

    /// Initialize a fixed recipient set only once. Later PUBREL retries must
    /// never rebuild it, since some recipients may already have accepted it.
    /// Returns false for an unknown id, for which MQTT 3.1.1 replies PUBCOMP.
    pub fn release(&mut self, id: u16, targets: impl IntoIterator<Item = T>) -> io::Result<bool> {
        if id == 0 {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let Some(entry) = self.entries.get_mut(&id) else {
            return Ok(false);
        };
        if matches!(entry.phase, Phase::AwaitRelease) {
            let mut states = HashMap::new();
            for target in targets {
                if !states.contains_key(&target)
                    && self.target_slots.saturating_add(states.len()) == self.max_targets
                {
                    return Err(io::Error::new(
                        io::ErrorKind::OutOfMemory,
                        "QoS 2 recipient limit",
                    ));
                }
                states.insert(target, TargetState::Pending);
            }
            self.target_slots += states.len();
            entry.phase = Phase::Routing(Box::new(Routing {
                receipts: HashMap::new(),
                pending: states.len(),
                remaining: states.len(),
                targets: states,
            }));
        }
        Ok(true)
    }

    pub fn batch(
        &mut self,
        id: u16,
        message: Message,
        count: usize,
        receipt: Arc<PublishCompletion>,
    ) -> io::Result<()> {
        if self.target_slots.saturating_add(count) > self.max_targets {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "QoS 2 recipient limit",
            ));
        }
        self.insert(id, false, message, Phase::Batch(receipt, count))?;
        self.target_slots += count;
        Ok(())
    }

    pub fn batch_ready(&self, id: u16) -> Option<io::Result<bool>> {
        match &self.entries.get(&id)?.phase {
            Phase::Batch(receipt, _) => Some(batch_accepted(receipt)),
            _ => None,
        }
    }

    pub fn contains(&self, id: u16) -> bool {
        self.entries.get(&id).is_some()
    }

    pub fn message(&self, id: u16) -> Option<&Message> {
        self.entries.get(&id).map(|entry| &entry.message)
    }

    fn routing_mut(&mut self, id: u16) -> Option<&mut Routing<T>> {
        match &mut self.entries.get_mut(&id)?.phase {
            Phase::Routing(r) => Some(r),
            _ => None,
        }
    }

    pub fn pending_targets(&self, id: u16) -> Vec<T> {
        match self.entries.get(&id).map(|entry| &entry.phase) {
            Some(Phase::Routing(r)) if r.pending != 0 => r
                .targets
                .iter()
                .filter_map(|(target, state)| {
                    (*state == TargetState::Pending).then_some(target.clone())
                })
                .collect(),
            _ => Vec::new(),
        }
    }

    /// A target may be claimed once; concurrent retries cannot submit another
    /// delivery while the first one's outcome remains unresolved.
    pub fn claim(&mut self, id: u16, target: &T) -> bool {
        let Some(Routing {
            targets, pending, ..
        }) = self.routing_mut(id)
        else {
            return false;
        };
        let Some(state) = targets.get_mut(target) else {
            return false;
        };
        if *state != TargetState::Pending {
            return false;
        }
        *pending -= 1;
        *state = TargetState::InFlight;
        true
    }

    pub fn register_receipt(
        &mut self,
        id: u16,
        target: T,
        receipt: Arc<PublishCompletion>,
    ) -> io::Result<()> {
        let Some(Routing {
            targets, receipts, ..
        }) = self.routing_mut(id)
        else {
            return Err(io::ErrorKind::InvalidInput.into());
        };
        if targets.get(&target) != Some(&TargetState::InFlight) || receipts.contains_key(&target) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        receipts.insert(target, receipt);
        Ok(())
    }

    /// A racing completion must wake the current owner after reconnect.
    pub fn retarget_receipts(&self, id: u16, worker: usize) -> bool {
        let Some(Phase::Routing(entry)) = self.entries.get(&id).map(|e| &e.phase) else {
            return false;
        };
        let mut completed = false;
        for receipt in entry.receipts.values() {
            receipt.source_worker.store(worker, Ordering::Release);
            completed |= receipt.outstanding.load(Ordering::Acquire) == 0;
        }
        completed
    }

    pub fn completed_receipts(&mut self, id: u16) -> Vec<(T, bool)> {
        let mut completed = Vec::new();
        if let Some(entry) = self.routing_mut(id) {
            entry.receipts.retain(|target, receipt| {
                if receipt.outstanding.load(Ordering::Acquire) != 0 {
                    return true;
                }
                completed.push((target.clone(), !receipt.failed.load(Ordering::Acquire)));
                false
            });
        }
        completed
    }

    /// Only an authoritative failure may be retried. An unknown outcome must
    /// remain InFlight until resolved; treating it as failure risks duplicates.
    pub fn resolve(&mut self, id: u16, target: &T, accepted: bool) -> io::Result<()> {
        let Some(Routing {
            targets,
            pending,
            remaining,
            ..
        }) = self.routing_mut(id)
        else {
            return Err(io::ErrorKind::InvalidInput.into());
        };
        let state = targets.get_mut(target).ok_or(io::ErrorKind::InvalidInput)?;
        if *state != TargetState::InFlight {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        *state = if accepted {
            *remaining -= 1;
            TargetState::Accepted
        } else {
            *pending += 1;
            TargetState::Pending
        };
        Ok(())
    }

    pub fn can_complete(&self, id: u16) -> bool {
        match self.entries.get(&id).map(|entry| &entry.phase) {
            Some(Phase::Batch(receipt, _)) => matches!(batch_accepted(receipt), Ok(true)),
            Some(Phase::Routing(r)) => r.remaining == 0,
            _ => false,
        }
    }

    // A repeated PUBREL after completion needs only PUBCOMP. For a live
    // batch, use direct slots for the common sequential window.
    pub fn finish_batch(&mut self, id: u16) -> io::Result<Option<bool>> {
        let Some(entry) = self.entries.get(&id) else {
            return Ok(Some(true));
        };
        let Phase::Batch(receipt, count) = &entry.phase else {
            return Ok(None);
        };
        if !batch_accepted(receipt)? {
            return Ok(Some(false));
        }
        self.target_slots -= *count;
        self.bytes -= self.entries.remove(&id).unwrap().message.size();
        Ok(Some(true))
    }

    /// Finish only after routing has succeeded for every target. Unknown id is
    /// handled separately by release() for duplicate PUBREL after PUBCOMP.
    pub fn finish(&mut self, id: u16) -> io::Result<()> {
        if !self.can_complete(id) {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let entry = self.entries.remove(&id).unwrap();
        self.bytes -= entry.message.size();
        self.target_slots -= match entry.phase {
            Phase::Routing(r) => r.targets.len(),
            Phase::Batch(_, count) => count,
            Phase::AwaitRelease => unreachable!(),
        };
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn msg(data: &[u8]) -> Message {
        Message {
            topic: Arc::from("a/b"),
            payload: data.into(),
            retain: false,
        }
    }

    #[test]
    fn batch_waits_for_last_recipient_and_releases_capacity() {
        let mut session = Incoming::<u8>::new(1024, 2);
        let done = Arc::new(PublishCompletion::new(0));
        done.add_delivery();
        session.batch(1, msg(b"a"), 2, done.clone()).unwrap();
        assert_eq!(
            session.publish(1, true, msg(b"a")).unwrap(),
            PublishResult::Duplicate
        );
        assert!(session.batch(2, msg(b"b"), 1, done.clone()).is_err());
        done.complete(true);
        assert!(session.finish(1).is_err());
        assert_eq!(session.batch_ready(1).transpose().unwrap(), Some(false));
        done.complete(true);
        assert_eq!(session.batch_ready(1).transpose().unwrap(), Some(true));
        session.finish(1).unwrap();
        session.batch(2, msg(b"b"), 2, done).unwrap();
        session.finish(2).unwrap();
    }

    #[test]
    fn failed_batch_cannot_ack_or_finish() {
        let mut session = Incoming::<u8>::new(1024, 2);
        let receipt = Arc::new(PublishCompletion::new(0));
        receipt.add_delivery();
        session.batch(1, msg(b"x"), 2, receipt.clone()).unwrap();
        receipt.complete(false);
        assert!(!session.batch_ready(1).unwrap().unwrap());
        receipt.complete(true);
        assert!(session.batch_ready(1).unwrap().is_err());
        assert!(session.finish_batch(1).is_err());
        assert!(!session.can_complete(1));
        assert!(session.contains(1));
    }

    #[test]
    fn colliding_incoming_ids_remain_distinct_when_reused() {
        let mut session = Incoming::<u8>::new(4096, 8);
        for id in [1, 65, 129, 65535] {
            session.publish(id, false, msg(&id.to_be_bytes())).unwrap();
        }
        session.discard_unreleased(1).unwrap();
        assert!(!session.contains(1));
        session.publish(1, false, msg(b"new")).unwrap();
        for id in [65u16, 129, 65535] {
            assert!(session.contains(id));
            assert!(session.publish(id, true, msg(b"new")).is_err());
            assert_eq!(
                session.publish(id, true, msg(&id.to_be_bytes())).unwrap(),
                PublishResult::Duplicate
            );
            session.discard_unreleased(id).unwrap();
            assert!(!session.contains(id));
        }
        assert_eq!(session.message(1), Some(&msg(b"new")));
    }

    #[test]
    fn direct_window_preserves_collisions_through_growth_and_reuse() {
        let mut window = IdWindow::new();
        let ids = [65535, 1, 65, 129, 257, 63, 64, 128, 1024];
        for (i, id) in ids.into_iter().enumerate() {
            window.insert(id, i);
            for (j, key) in ids[..=i].iter().enumerate() {
                assert_eq!(window.get(key), Some(&j));
            }
        }
        for id in ids {
            *window.get_mut(&id).unwrap() += 1;
        }
        for (i, id) in ids.into_iter().enumerate() {
            assert_eq!(window.remove(&id), Some(i + 1));
            assert!(window.get(&id).is_none());
            window.insert(id, i);
        }
        for (i, id) in ids.into_iter().enumerate().rev() {
            assert_eq!(window.remove(&id), Some(i));
        }
        assert!(window.overflow.is_empty());
    }

    #[test]
    fn batch_pubrel_waits_repeats_and_reuses_ids() {
        let mut session = Incoming::<u8>::new(16, 1);
        for id in [1, 63, 64, 65, 1023, 1024, 65535, 1] {
            let done = Arc::new(PublishCompletion::new(0));
            session.batch(id, msg(b"x"), 1, done.clone()).unwrap();
            assert_eq!(session.finish_batch(id).unwrap(), Some(false));
            assert!(session.contains(id));
            done.complete(true);
            assert_eq!(session.finish_batch(id).unwrap(), Some(true));
            assert_eq!(session.finish_batch(id).unwrap(), Some(true));
            assert!(!session.contains(id));
            assert_eq!((session.bytes, session.target_slots), (0, 0));
        }
    }

    #[test]
    fn fanout_retry_counts_only_unique_unresolved_targets() {
        let mut session = Incoming::<u16>::new(1024, 129);
        session.publish(7, false, msg(b"x")).unwrap();
        session.release(7, (0..129).chain([64, 128])).unwrap();
        assert_eq!(session.finish_batch(7).unwrap(), None);
        for i in 0..129 {
            assert!(session.claim(7, &i));
            session.resolve(7, &i, i != 64).unwrap();
            assert!(session.resolve(7, &i, true).is_err());
        }
        assert_eq!(session.pending_targets(7), [64]);
        assert!(session.claim(7, &64));
        assert!(session.pending_targets(7).is_empty());
        assert!(!session.can_complete(7));
        session.resolve(7, &64, true).unwrap();
        session.finish(7).unwrap();
        assert_eq!(session.target_slots, 0);
    }

    #[test]
    fn release_masks_survive_rollback_and_reuse() {
        let mut session = Incoming::<u8>::new(4096, 8);
        let ids = [1, 63, 64, 65, 1023, 1024, 65535];
        for id in ids {
            session.publish(id, false, msg(b"x")).unwrap();
            assert!(session.contains(id));
        }
        for id in ids.into_iter().rev() {
            session.discard_unreleased(id).unwrap();
            assert!(!session.contains(id));
            session.publish(id, false, msg(b"y")).unwrap();
            assert!(session.release(id, []).unwrap());
            session.finish(id).unwrap();
            assert!(!session.contains(id));
            assert!(!session.release(id, []).unwrap());
        }
    }

    #[test]
    fn duplicate_and_reconnect_preserve_recipient_progress() {
        let mut session = Incoming::<&str>::new(1024, 8);
        assert_eq!(
            session.publish(7, false, msg(b"x")).unwrap(),
            PublishResult::New
        );
        assert_eq!(
            session.publish(7, true, msg(b"x")).unwrap(),
            PublishResult::Duplicate
        );
        assert!(session.publish(7, true, msg(b"different")).is_err());
        assert!(session.release(7, ["one", "two"]).unwrap());
        assert!(session.claim(7, &"one"));
        session.resolve(7, &"one", true).unwrap();
        assert!(session.claim(7, &"two"));
        session.resolve(7, &"two", false).unwrap();
        // Simulate reconnect: the session state survives, while a fresh route
        // lookup might now include different subscribers.
        assert!(session.release(7, ["one", "two", "three"]).unwrap());
        assert!(!session.claim(7, &"one"));
        assert!(!session.claim(7, &"three"));
        assert!(session.claim(7, &"two"));
        assert!(!session.claim(7, &"two"));
        assert!(!session.can_complete(7));
        session.resolve(7, &"two", true).unwrap();
        assert!(session.can_complete(7));
        session.finish(7).unwrap();
        assert!(!session.release(7, []).unwrap());
        assert_eq!(
            session.publish(7, false, msg(b"new")).unwrap(),
            PublishResult::New
        );
    }

    #[test]
    fn capacity_and_failed_recipient_reservation_do_not_change_state() {
        let mut session = Incoming::<u8>::new(13, 1);
        assert!(session.publish(0, false, msg(b"x")).is_err());
        assert_eq!(
            session.publish(1, false, msg(b"x")).unwrap(),
            PublishResult::New
        );
        assert!(session.publish(2, false, msg(b"x")).is_err());
        assert!(session.release(1, [1, 2]).is_err());
        assert!(session.release(1, [1]).unwrap());
        assert!(session.claim(1, &1));
        assert!(session.finish(1).is_err());
        assert!(session.resolve(1, &2, true).is_err());
        session.resolve(1, &1, true).unwrap();
        session.finish(1).unwrap();
        assert_eq!(
            session.publish(2, false, msg(b"x")).unwrap(),
            PublishResult::New
        );
    }

    #[test]
    fn empty_target_set_completes_and_inflight_cannot_be_reclaimed() {
        let mut session = Incoming::<u8>::new(100, 4);
        session.publish(1, false, msg(b"x")).unwrap();
        session.release(1, []).unwrap();
        assert!(session.can_complete(1));
        session.finish(1).unwrap();
        session.publish(2, false, msg(b"x")).unwrap();
        session.release(2, [1]).unwrap();
        assert!(session.claim(2, &1));
        assert!(!session.claim(2, &1));
        assert!(!session.can_complete(2));
    }
    #[test]
    fn completion_after_takeover_wakes_current_worker() {
        let mut session = Incoming::<u8>::new(100, 4);
        session.publish(1, false, msg(b"x")).unwrap();
        session.release(1, [7]).unwrap();
        assert!(session.claim(1, &7));
        let receipt = Arc::new(PublishCompletion::new(1));
        session.register_receipt(1, 7, receipt.clone()).unwrap();
        assert!(!session.retarget_receipts(1, 2));
        assert_eq!(receipt.source_worker.load(Ordering::Acquire), 2);
        assert!(receipt.complete(true));
        assert!(session.retarget_receipts(1, 3));
        assert_eq!(session.completed_receipts(1), [(7, true)]);
        session.resolve(1, &7, true).unwrap();
        session.finish(1).unwrap();
    }
}
