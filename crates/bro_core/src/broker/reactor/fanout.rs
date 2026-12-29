//! Worker-local recipient lists for repeatedly published, non-retained topics.
use super::{
    close_client, encode_length, io, masks, Arc, Batches, Client, ClientId, Clients, Delivery,
    DeliveryMeta, DeliveryTopic, HashMap, Ordering, Payload, Poll, Protocol, PublishCompletion,
    Shared, Subscription, MAX_CLIENT_OUTPUT,
};

// Fold required recipients locally before publishing one worker result.
// A stale token can remain in queued batches after the socket was evicted.
#[derive(Default)]
pub(super) struct Outcome {
    pub delivered: bool,
    pub unavailable: bool,
    pub failed: bool,
}

impl Outcome {
    pub fn record(&mut self, result: Option<&io::Result<()>>) {
        match result {
            Some(Ok(())) => self.delivered = true,
            None => self.unavailable = true,
            Some(Err(e)) if e.kind() == io::ErrorKind::OutOfMemory => self.unavailable = true,
            Some(Err(_)) => self.failed = true,
        }
    }
}

pub(super) struct Group {
    pub worker: usize,
    pub name: Arc<str>,
    pub members: Vec<(usize, u8)>,
    pub qos1_ack: bool,
}

pub(super) fn plan(name: &Arc<str>, subs: &[Subscription]) -> Box<[Arc<Group>]> {
    if subs.len() < 9 || subs.iter().any(|sub| sub.sub_id != 0) {
        return Box::default();
    }
    let mut groups = HashMap::new();
    for sub in subs {
        let worker = sub.client.worker;
        let group = groups.entry(worker).or_insert_with(|| Group {
            worker,
            name: name.clone(),
            members: Vec::new(),
            qos1_ack: false,
        });
        group.members.push((sub.client.token, sub.qos));
        group.qos1_ack |= sub.qos > 0;
    }
    groups.into_values().map(Arc::new).collect()
}

impl Delivery {
    pub(super) fn weight(&self) -> usize {
        match &self.topic {
            DeliveryTopic::Group(g) => g.members.len(),
            _ => 1,
        }
    }

    pub(super) fn blocked_token(&self, mut blocked: impl FnMut(usize) -> bool) -> Option<usize> {
        if self.qos == 0 { return None; }
        match &self.topic {
            DeliveryTopic::Group(g) => g.members.iter().map(|m| m.0).find(|&t| blocked(t)),
            _ => blocked(self.token).then_some(self.token),
        }
    }
}

pub(super) fn enqueue(
    batches: &mut Batches,
    groups: &[Arc<Group>],
    payload: &Payload,
    qos: u8,
    completion: Option<&Arc<PublishCompletion>>,
) {
    for group in groups {
        let required = qos == 2 || (qos == 1 && group.qos1_ack);
        batches.extra[group.worker] += group.members.len() - 1;
        batches.push(
            group.worker,
            Delivery {
                token: 0, // Reserved: worker client tokens start at one.
                topic: DeliveryTopic::Group(group.clone()),
                payload: payload.clone(),
                qos: if required { qos } else { 0 },
                retain: false,
                ack_index: 0,
                meta: DeliveryMeta::new(
                    None,
                    0,
                    None,
                    if required { completion.cloned() } else { None },
                ),
            },
        );
    }
}

// Reuse the exact output of the normal encoder within one publication only.
// An alias-capable connection needs its own stateful encoder.
#[derive(Default)]
pub(super) struct Frames {
    wire: [Vec<u8>; 2],
}

impl Frames {
    fn send(
        &mut self,
        client: &mut Client,
        group: &Group,
        payload: &Payload,
        shared: &Shared,
    ) -> io::Result<()> {
        let v5 = client.protocol == Protocol::V5;
        let frame = &mut self.wire[usize::from(v5)];
        let len = 2 + group.name.len() + usize::from(v5) + payload.len();
        if client.output.len().saturating_sub(client.written) + 9 + group.name.len() + payload.len()
            > MAX_CLIENT_OUTPUT
        {
            shared.metrics.output_drops.fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }
        if frame.is_empty() {
            frame.push(0x30);
            encode_length(len, frame);
            frame.extend_from_slice(
                &u16::try_from(group.name.len())
                    .map_err(|_| io::ErrorKind::InvalidData)?
                    .to_be_bytes(),
            );
            frame.extend_from_slice(group.name.as_bytes());
            if v5 {
                frame.push(0);
            }
            frame.extend_from_slice(payload);
        }
        client.queue(frame)?;
        client.encoded += 1;
        Ok(())
    }

    pub(super) fn dispatch(
        &mut self,
        mut delivery: Delivery,
        clients: &mut Clients,
        touched: &mut Vec<usize>,
        poll: &Poll,
        shared: &Shared,
        ready: &mut masks::Workers,
    ) {
        let DeliveryTopic::Group(group) = delivery.topic else {
            unreachable!()
        };
        for frame in &mut self.wire {
            frame.clear();
        }
        let mut sent = 0usize;
        let mut outcome = Outcome::default();
        for &(token, max_qos) in &group.members {
            let qos = delivery.qos.min(max_qos);
            let required = delivery.qos == 2 || qos > 0;
            let Some(client) = clients.entries.get_mut(token) else {
                if qos == 0 {
                    shared
                        .metrics
                        .missing_recipient
                        .fetch_add(1, Ordering::Relaxed);
                }
                outcome.unavailable |= required;
                continue;
            };
            if !client.needs_flush {
                client.needs_flush = true;
                touched.push(token);
            }
            let result = if qos == 0
                && client.output.len() - client.written < MAX_CLIENT_OUTPUT / 8
                && client.pending.is_empty()
                && !client
                    .aliases
                    .as_ref()
                    .is_some_and(|a| a.can_alias(group.name.len()))
            {
                self.send(client, &group, &delivery.payload, shared)
            } else {
                client.deliver(
                    Delivery {
                        token,
                        qos,
                        topic: (&group.name).into(),
                        payload: delivery.payload.clone(),
                        retain: false,
                        meta: DeliveryMeta::new(None, 0, None, None),
                        ack_index: 0,
                    },
                    &shared.metrics,
                )
            };
            if required {
                outcome.record(Some(&result));
            }
            if result.is_ok() {
                sent += 1;
            } else {
                shared
                    .metrics
                    .recipient_errors
                    .fetch_add(1, Ordering::Relaxed);
                if let Some(mut c) = clients.remove(token) {
                    close_client(
                        ClientId {
                            worker: group.worker,
                            token,
                        },
                        &mut c,
                        poll,
                        shared,
                    );
                }
            }
        }
        if sent != 0 {
            if let Some(stats) = &shared.settings.stats {
                stats.publish_batch_sent(sent as u64, sent * delivery.payload.len());
            }
        }
        if let Some(c) = delivery.meta.take_completion() {
            if c.complete_worker(&outcome) {
                ready.mark(c.source_worker.load(Ordering::Acquire));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::MAX_BATCH_DELIVERIES;
    use super::*;

    #[test]
    fn group_limits_and_backpressure_count_every_recipient() {
        let subs: Vec<_> = (1..=128)
            .map(|token| Subscription {
                client: ClientId { worker: 64, token },
                qos: 0,
                no_local: false,
                retain_as_published: false,
                sub_id: 0,
                persistent_id: None,
                #[cfg(feature = "security-preparation")]
                principal: None,
            })
            .collect();
        let groups = plan(&Arc::from("a/f"), &subs);
        assert_eq!(groups.len(), 1);
        let mut batches = Batches::new(65);
        let data = Payload::from(&b"payload"[..]);
        for _ in 0..MAX_BATCH_DELIVERIES / subs.len() {
            assert!(batches.fits(&groups));
            enqueue(&mut batches, &groups, &data, 0, None);
        }
        assert_eq!(batches.size(64), MAX_BATCH_DELIVERIES);
        assert!(!batches.fits(&groups));
        assert!(batches.yield_after_frame);
        assert!(!batches.required.contains(64));
        let work = &batches.queues[64][0];
        assert_eq!(work.weight(), 128);
        assert_eq!(work.blocked_token(|token| token == 127), None);
    }
}

#[test]
fn isolation_requires_a_survivor_and_never_masks_other_errors() {
    for (delivered, failed) in [(false, false), (true, false), (true, true)] {
        let receipt = PublishCompletion::transient(0, 2);
        receipt.add_delivery();
        assert!(!receipt.complete_worker(&Outcome {
            unavailable: true,
            ..Outcome::default()
        }));
        assert!(receipt.complete_worker(&Outcome {
            delivered,
            failed,
            unavailable: !delivered
        }));
        assert_eq!(receipt.rejected(), !delivered || failed);
    }
}
