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
    pub topic: String,
    pub payload: Vec<u8>,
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
    Routing(HashMap<T, TargetState>),
}

#[derive(Debug)]
struct Entry<T> {
    message: Message,
    phase: Phase<T>,
}

/// Owned by a persistent session, not a TCP connection.  The caller must keep
/// it alive when that connection is replaced and serialize access to it.
#[derive(Debug)]
pub(crate) struct Incoming<T> {
    entries: HashMap<u16, Entry<T>>,
    bytes: usize,
    max_bytes: usize,
    max_targets: usize,
    target_slots: usize,
    receipts: HashMap<(u16, T), Arc<PublishCompletion>>,
}

impl<T: Eq + Hash + Clone> Incoming<T> {
    pub fn new(max_bytes: usize, max_targets: usize) -> Self {
        Self {
            entries: HashMap::new(),
            bytes: 0,
            max_bytes,
            max_targets,
            target_slots: 0,
            receipts: HashMap::new(),
        }
    }

    /// Store first PUBLISH before PUBREC. Duplicate PUBLISH is acknowledged
    /// without replacing the stored message or scheduling delivery again.
    pub fn publish(&mut self, id: u16, dup: bool, message: Message) -> io::Result<PublishResult> {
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
        if self.entries.len() >= u16::MAX as usize
            || self.bytes.saturating_add(size) > self.max_bytes
        {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "QoS 2 receive limit",
            ));
        }
        self.entries.insert(
            id,
            Entry {
                message,
                phase: Phase::AwaitRelease,
            },
        );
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
            entry.phase = Phase::Routing(states);
        }
        Ok(true)
    }

    pub fn contains(&self, id: u16) -> bool {
        self.entries.contains_key(&id)
    }

    pub fn message(&self, id: u16) -> Option<&Message> {
        self.entries.get(&id).map(|entry| &entry.message)
    }

    pub fn pending_targets(&self, id: u16) -> Vec<T> {
        match self.entries.get(&id) {
            Some(Entry {
                phase: Phase::Routing(targets),
                ..
            }) => targets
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
        let Some(Entry {
            phase: Phase::Routing(targets),
            ..
        }) = self.entries.get_mut(&id)
        else {
            return false;
        };
        let Some(state) = targets.get_mut(target) else {
            return false;
        };
        if *state != TargetState::Pending {
            return false;
        }
        *state = TargetState::InFlight;
        true
    }

    pub fn register_receipt(
        &mut self,
        id: u16,
        target: T,
        receipt: Arc<PublishCompletion>,
    ) -> io::Result<()> {
        let Some(Entry {
            phase: Phase::Routing(targets),
            ..
        }) = self.entries.get(&id)
        else {
            return Err(io::ErrorKind::InvalidInput.into());
        };
        if targets.get(&target) != Some(&TargetState::InFlight)
            || self.receipts.contains_key(&(id, target.clone()))
        {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        self.receipts.insert((id, target), receipt);
        Ok(())
    }

    /// After reconnect, completions must wake the current owner. A completion
    /// racing this update is reported so the current worker can self-wake.
    pub fn retarget_receipts(&self, id: u16, worker: usize) -> bool {
        let mut completed = false;
        for ((packet_id, _), receipt) in &self.receipts {
            if *packet_id == id {
                receipt.source_worker.store(worker, Ordering::Release);
                completed |= receipt.outstanding.load(Ordering::Acquire) == 0;
            }
        }
        completed
    }

    pub fn completed_receipts(&mut self, id: u16) -> Vec<(T, bool)> {
        let completed: Vec<_> = self
            .receipts
            .iter()
            .filter_map(|((packet_id, target), receipt)| {
                (*packet_id == id && receipt.outstanding.load(Ordering::Acquire) == 0)
                    .then(|| (target.clone(), !receipt.failed.load(Ordering::Acquire)))
            })
            .collect();
        for (target, _) in &completed {
            self.receipts.remove(&(id, target.clone()));
        }
        completed
    }

    /// Only an authoritative failure may be retried. An unknown outcome must
    /// remain InFlight until resolved; treating it as failure risks duplicates.
    pub fn resolve(&mut self, id: u16, target: &T, accepted: bool) -> io::Result<()> {
        let Some(Entry {
            phase: Phase::Routing(targets),
            ..
        }) = self.entries.get_mut(&id)
        else {
            return Err(io::ErrorKind::InvalidInput.into());
        };
        let state = targets.get_mut(target).ok_or(io::ErrorKind::InvalidInput)?;
        if *state != TargetState::InFlight {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        *state = if accepted {
            TargetState::Accepted
        } else {
            TargetState::Pending
        };
        Ok(())
    }

    pub fn can_complete(&self, id: u16) -> bool {
        match self.entries.get(&id) {
            Some(Entry {
                phase: Phase::Routing(targets),
                ..
            }) => targets
                .values()
                .all(|state| *state == TargetState::Accepted),
            _ => false,
        }
    }

    /// Finish only after routing has succeeded for every target. Unknown id is
    /// handled separately by release() for duplicate PUBREL after PUBCOMP.
    pub fn finish(&mut self, id: u16) -> io::Result<()> {
        if !self.can_complete(id) {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let entry = self.entries.remove(&id).unwrap();
        self.bytes -= entry.message.size();
        if let Phase::Routing(targets) = entry.phase {
            self.target_slots -= targets.len();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn msg(data: &[u8]) -> Message {
        Message {
            topic: "a/b".to_owned(),
            payload: data.to_vec(),
            retain: false,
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
