//! One bit per distinct wildcard filter, shared by all its subscribers. Exact topics stay in the direct index.
use super::*;

#[derive(Default)]
struct Level {
    literal: HashMap<Box<str>, u64>,
    plus: u64,
    rest: u64,
    end: u64,
}

// A client has an entry only in blocks containing its subscriptions.
// QoS 0 is implicit in the membership word.
struct ClientMask {
    sub: Subscription,
    membership: u64,
    qos1: u64,
    qos2: u64,
    no_local: u64,
    retain_as_published: u64,
}

#[derive(Default)]
struct Block {
    names: Vec<Arc<str>>,
    levels: Vec<Level>,
    clients: Vec<ClientMask>,
    recipients: Vec<Vec<usize>>,
}

impl Block {
    fn compile(filters: &[(&Arc<str>, &Vec<Subscription>)]) -> Self {
        let mut block = Self::default();
        let mut slots = HashMap::new();
        for (index, (filter, subs)) in filters.iter().enumerate() {
            block.names.push(Arc::clone(filter));
            let bit = 1u64 << index;
            let mut recipients = Vec::with_capacity(subs.len());
            for sub in subs.iter() {
                let slot = *slots.entry(sub.client).or_insert_with(|| {
                    block.clients.push(ClientMask {
                        sub: sub.clone(),
                        membership: 0,
                        qos1: 0,
                        qos2: 0,
                        no_local: 0,
                        retain_as_published: 0,
                    });
                    block.clients.len() - 1
                });
                let client = &mut block.clients[slot];
                client.membership |= bit;
                match sub.qos {
                    1 => client.qos1 |= bit,
                    2 => client.qos2 |= bit,
                    _ => {}
                }
                if sub.no_local {
                    client.no_local |= bit;
                }
                if sub.retain_as_published {
                    client.retain_as_published |= bit;
                }
                recipients.push(slot);
            }
            block.recipients.push(recipients);
            for (i, part) in filter.split('/').map(Some).chain([None]).enumerate() {
                if i == block.levels.len() {
                    block.levels.push(Level::default());
                }
                let level = &mut block.levels[i];
                match part {
                    Some("#") => {
                        level.rest |= bit;
                        break;
                    }
                    Some("+") => level.plus |= bit,
                    Some(name) => *level.literal.entry(name.into()).or_default() |= bit,
                    None => level.end |= bit,
                }
            }
        }
        block
    }

    fn matching(&self, topic: &str) -> u64 {
        let mut active = u64::MAX;
        let mut matched = 0;
        for (i, part) in topic.split('/').map(Some).chain([None]).enumerate() {
            let Some(level) = self.levels.get(i) else {
                break;
            };
            let system = i == 0 && topic.starts_with('$');
            if !system {
                matched |= active & level.rest;
            }
            let Some(name) = part else {
                return matched | (active & level.end);
            };
            let literal = level.literal.get(name).copied().unwrap_or(0);
            active &= if system {
                literal
            } else {
                literal | level.plus
            };
            if active == 0 {
                break;
            }
        }
        matched
    }

    fn collect(&self, topic: &str, out: &mut HashMap<ClientId, Subscription>) {
        let hits = self.matching(topic);
        let mut bits = hits;
        while bits != 0 {
            let index = bits.trailing_zeros() as usize;
            bits &= bits - 1;
            for &slot in &self.recipients[index] {
                let client = &self.clients[slot];
                // Process each recipient once per block, at its first matching bit.
                if (client.membership & hits).trailing_zeros() as usize != index {
                    continue;
                }
                let qos = if client.qos2 & hits != 0 {
                    2
                } else {
                    u8::from(client.qos1 & hits != 0)
                };
                let no_local = (client.no_local & hits) == (client.membership & hits);
                let retain_as_published = (client.retain_as_published & hits) != 0;
                out.entry(client.sub.client)
                    .and_modify(|s| {
                        s.qos = s.qos.max(qos);
                        s.no_local &= no_local;
                        s.retain_as_published |= retain_as_published;
                        if s.sub_id == 0 {
                            s.sub_id = client.sub.sub_id;
                        }
                    })
                    .or_insert_with(|| Subscription {
                        qos,
                        no_local,
                        retain_as_published,
                        ..client.sub.clone()
                    });
            }
        }
    }
}

#[derive(Default, Clone)]
pub(super) struct Masks {
    blocks: Vec<Arc<Block>>,
    first: HashMap<Arc<str>, Vec<usize>>,
    any: Vec<usize>,
}

impl Masks {
    // Change only affected blocks. Every block owns at most 64 distinct
    // filters, regardless of the number of subscribers to those filters.
    pub fn update(&mut self, router: &RouterState, changes: &[&str]) {
        let mut dirty = HashSet::new();
        let mut added = Vec::new();
        for &name in changes {
            let prefix = name.split('/').next().unwrap();
            let candidates = if matches!(prefix, "+" | "#") {
                &self.any[..]
            } else {
                self.first.get(prefix).map_or(&[][..], Vec::as_slice)
            };
            if let Some(&index) = candidates
                .iter()
                .find(|&&i| self.blocks[i].names.iter().any(|f| &**f == name))
            {
                dirty.insert(index);
            } else if let Some((key, _)) = router.subscriptions.get_key_value(name) {
                added.push(key.clone());
            }
        }
        for (index, block) in self.blocks.iter_mut().enumerate() {
            if !dirty.contains(&index) && (added.is_empty() || block.names.len() == 64) {
                continue;
            }
            let mut filters: Vec<_> = block
                .names
                .iter()
                .filter_map(|f| router.subscriptions.get_key_value(f))
                .collect();
            while filters.len() < 64 {
                let Some(name) = added.pop() else {
                    break;
                };
                filters.push(router.subscriptions.get_key_value(&name).unwrap());
            }
            *block = Arc::new(Block::compile(&filters));
        }
        self.blocks.retain(|b| !b.names.is_empty());
        for chunk in added.chunks(64) {
            let filters: Vec<_> = chunk
                .iter()
                .map(|name| router.subscriptions.get_key_value(name).unwrap())
                .collect();
            self.blocks.push(Arc::new(Block::compile(&filters)));
        }
        self.first.clear();
        self.any.clear();
        for (i, block) in self.blocks.iter().enumerate() {
            for filter in &block.names {
                let first = filter.split('/').next().unwrap();
                let list = if matches!(first, "+" | "#") {
                    &mut self.any
                } else {
                    self.first.entry(first.into()).or_default()
                };
                if list.last() != Some(&i) {
                    list.push(i);
                }
            }
        }
    }

    #[cfg(test)]
    fn compile(router: &RouterState) -> Self {
        let mut masks = Self::default();
        masks.update(
            router,
            &router
                .subscriptions
                .keys()
                .map(AsRef::as_ref)
                .collect::<Vec<_>>(),
        );
        masks
    }

    pub fn resolve(&self, topic: &str, exact: &[Subscription]) -> Vec<Subscription> {
        let mut out = HashMap::new();
        for sub in exact {
            out.insert(sub.client, sub.clone());
        }
        let first = topic.split('/').next().unwrap();
        let literal = self.first.get(first).map_or(&[][..], Vec::as_slice);
        for &i in literal {
            self.blocks[i].collect(topic, &mut out);
        }
        if !topic.starts_with('$') {
            for &i in &self.any {
                if literal.binary_search(&i).is_err() {
                    self.blocks[i].collect(topic, &mut out);
                }
            }
        }
        out.into_values().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn packet_ids_cover_all_pages_and_reuse() {
        let mut ids = PacketIds::default();
        for id in 1..=u16::MAX {
            assert!(ids.insert(id));
            assert!(!ids.insert(id));
        }
        assert_eq!(ids.len(), 65535);
        for id in (1..=u16::MAX).rev() {
            assert!(ids.contains(&id));
            assert!(ids.remove(&id));
            assert!(!ids.remove(&id));
        }
        assert_eq!(ids.len(), 0);
        assert!(ids.insert(1));
        assert!(ids.insert(65535));
        assert!(!ids.contains(&1024));
    }

    fn sub(token: usize, qos: u8) -> Subscription {
        Subscription {
            client: ClientId { worker: 0, token },
            qos,
            no_local: false,
            retain_as_published: false,
            sub_id: 0,
            persistent_id: None,
            #[cfg(feature = "security-preparation")]
            principal: None,
        }
    }

    #[test]
    fn filter_and_recipient_counts_cross_word_boundaries_independently() {
        for width in [1, 63, 64, 65, 128, 129] {
            let mut router = RouterState::default();
            for i in 0..width {
                router
                    .subscriptions
                    .insert(Arc::from(format!("site/{i}/+")), vec![sub(0, 2)]);
            }
            router
                .subscriptions
                .insert(Arc::from("site/#"), (0..width).map(|i| sub(i, 0)).collect());
            let masks = Masks::compile(&router);
            for i in 0..=width {
                let topic = format!("site/{i}/data");
                let mut got = masks.resolve(&topic, &[sub(0, 1)]);
                got.sort_by_key(|s| s.client.token);
                assert_eq!(got.len(), width);
                for (token, recipient) in got.iter().enumerate() {
                    assert_eq!(recipient.client.token, token);
                    let expected = if token == 0 {
                        1 + u8::from(i < width)
                    } else {
                        0
                    };
                    assert_eq!(recipient.qos, expected);
                }
            }
        }
    }

    #[test]
    fn mask_matches_reference_and_merges_qos() {
        let mut router = RouterState::default();
        let filters = [
            "#", "+", "a/#", "a/+", "+/b", "a/+/c", "$SYS/#", "/+", "+/+/+", "+/#", "a//+",
        ];
        for (i, filter) in filters.iter().enumerate() {
            router
                .subscriptions
                .insert(Arc::from(*filter), vec![sub(i, (i % 3) as u8)]);
        }
        let masks = Masks::compile(&router);
        for topic in [
            "a", "a/b", "a/b/c", "a//c", "a/", "/", "/b", "a/b/c/d", "$SYS", "$SYS/b", "$other",
            "猫/b",
        ] {
            let mut got: Vec<_> = masks
                .resolve(topic, &[])
                .iter()
                .map(|s| s.client.token)
                .collect();
            got.sort_unstable();
            let expected = filters
                .iter()
                .enumerate()
                .filter_map(|(i, f)| matches_filter(f, topic).then_some(i))
                .collect::<Vec<_>>();
            assert_eq!(got, expected, "{topic}");
        }
        router
            .subscriptions
            .insert(Arc::from("a/+"), vec![sub(0, 2)]);
        let masks = Masks::compile(&router);
        let qos: Vec<_> = masks
            .resolve("a/b", &[sub(0, 1)])
            .iter()
            .filter(|s| s.client.token == 0)
            .map(|s| s.qos)
            .collect();
        assert_eq!(qos, [2]);
    }

    #[test]
    fn many_clients_share_a_filter_and_one_client_spans_blocks() {
        let mut router = RouterState::default();
        router
            .subscriptions
            .insert(Arc::from("#"), (0..1024).map(|i| sub(i, 0)).collect());
        for i in 0..512 {
            router
                .subscriptions
                .insert(Arc::from(format!("site/{i:03}/+")), vec![sub(0, 1)]);
        }
        router.wildcard_filters = router.subscriptions.len();
        let index = routes::Routes::default();
        index.update(&router, router.subscriptions.keys().map(AsRef::as_ref));
        for topic in ["site/000/data", "site/064/data", "site/511/data"] {
            let mut recipients = HashMap::new();
            assert!(index
                .visit(topic, |_, s| {
                    assert_eq!(recipients.insert(s.client, s.qos), None);
                    Ok(())
                })
                .unwrap());
            assert_eq!(recipients.len(), 1024);
            assert_eq!(recipients[&sub(0, 0).client], 1);
        }
    }

    #[test]
    fn last_exact_route_invalidates_on_replacement_removal_and_topic_change() {
        let mut router = RouterState::default();
        let index = routes::Routes::default();
        let mut last = None;
        let mut visit = |topic| {
            let mut got = Vec::new();
            let fast = index
                .visit_inner(topic, false, Some(&mut last), |name, sub, count| {
                    assert_eq!(name.as_ref(), topic);
                    assert_eq!(count, 1);
                    got.push((sub.client.token, sub.qos));
                    Ok(())
                })
                .unwrap();
            (fast, got)
        };
        for token in [1, 2] {
            router
                .subscriptions
                .insert(Arc::from("a"), vec![sub(token, 1)]);
            index.update(&router, ["a"].into_iter());
            assert_eq!(visit("a"), (true, vec![(token, 1)]));
            assert_eq!(visit("a"), (true, vec![(token, 1)]));
            assert_eq!(visit("b"), (true, vec![]));
        }
        router.subscriptions.get_mut("a").unwrap()[0].persistent_id = Some(Arc::from("s"));
        index.update(&router, ["a"].into_iter());
        assert_eq!(visit("a"), (false, vec![]));
        router.subscriptions.remove("a");
        index.update(&router, ["a"].into_iter());
        assert_eq!(visit("a"), (true, vec![]));
    }

    #[test]
    fn cached_route_tracks_qos_replacement_removal_and_persistent_fallback() {
        let mut router = RouterState::default();
        let index = routes::Routes::default();
        let mut last = None;
        let mut visit = |topic: &str| {
            let mut recipients = Vec::new();
            let fast = index
                .visit_inner(topic, false, Some(&mut last), |_, s, _| {
                    recipients.push((s.client.token, s.qos));
                    Ok(())
                })
                .unwrap();
            (fast, recipients)
        };
        router.wildcard_filters = 1;
        router
            .subscriptions
            .insert(Arc::from("site/#"), vec![sub(1, 0)]);
        index.update(&router, std::iter::once("site/#"));
        assert_eq!(visit("site/a"), (true, vec![(1, 0)]));
        assert_eq!(visit("site/a"), (true, vec![(1, 0)]));
        router.subscriptions.get_mut("site/#").unwrap()[0].qos = 1;
        index.update(&router, std::iter::once("site/#"));
        assert_eq!(visit("site/a"), (true, vec![(1, 1)]));
        let mut persistent = sub(2, 1);
        persistent.persistent_id = Some(Arc::from("offline"));
        router
            .subscriptions
            .insert(Arc::from("+/a"), vec![persistent]);
        router.wildcard_filters += 1;
        index.update(&router, std::iter::once("+/a"));
        assert_eq!(visit("site/a"), (false, vec![]));
        router
            .subscriptions
            .insert(Arc::from("site/a"), vec![sub(1, 2)]);
        index.update(&router, std::iter::once("site/a"));
        for routes in [Some(&index), None] {
            let mut got = Vec::new();
            routes::visit_locked(routes, &mut router, "site/a", |_, _, s| {
                got.push((s.client.token, s.qos, s.persistent_id.is_some()));
                Ok(())
            })
            .unwrap();
            got.sort();
            assert_eq!(got, [(1, 2, false), (2, 1, true)]);
        }
        router.subscriptions.remove("site/a");
        index.update(&router, std::iter::once("site/a"));
        assert_eq!(visit("site/b"), (true, vec![(1, 1)]));
        router.subscriptions.remove("site/#");
        router.wildcard_filters -= 1;
        index.update(&router, std::iter::once("site/#"));
        assert_eq!(visit("site/b"), (true, vec![]));
        router.subscriptions.remove("+/a");
        router.wildcard_filters = 0;
        index.update(&router, std::iter::once("+/a"));
        assert_eq!(visit("site/a"), (true, vec![]));
    }
}

pub(super) use crate::broker::client_handler::packet_ids::PacketIds;

// Keep the first 64 workers inline. Higher indices allocate only when used.
#[derive(Default)]
pub(super) struct Workers {
    first: u64,
    extra: Vec<u64>,
}

impl Workers {
    pub fn mark(&mut self, worker: usize) {
        let bit = 1u64 << (worker % 64);
        if worker < 64 {
            self.first |= bit;
        } else {
            let index = worker / 64 - 1;
            if index >= self.extra.len() {
                self.extra.resize(index + 1, 0);
            }
            self.extra[index] |= bit;
        }
    }

    pub fn contains(&self, worker: usize) -> bool {
        let word = if worker < 64 {
            self.first
        } else {
            self.extra.get(worker / 64 - 1).copied().unwrap_or(0)
        };
        word & (1 << (worker % 64)) != 0
    }

    pub fn iter(&self) -> impl Iterator<Item = usize> + '_ {
        std::iter::once(self.first)
            .chain(self.extra.iter().copied())
            .enumerate()
            .flat_map(|(i, mut word)| {
                std::iter::from_fn(move || {
                    if word == 0 {
                        return None;
                    }
                    let index = word.trailing_zeros() as usize;
                    word &= word - 1;
                    Some(64 * i + index)
                })
            })
    }
}

#[cfg(test)]
mod selection_tests {
    use super::*;
    #[test]
    fn workers_are_unique_across_word_boundaries() {
        let mut workers = Workers::default();
        assert_eq!(workers.iter().next(), None);
        for w in [129, 64, 0, 63, 64, 65, 255] {
            workers.mark(w);
        }
        assert_eq!(
            workers.iter().collect::<Vec<_>>(),
            [0, 63, 64, 65, 129, 255]
        );
        for i in 0..320 {
            assert_eq!(workers.contains(i), workers.iter().any(|w| w == i));
        }
    }

    #[test]
    fn next_packet_skips_full_words_and_wraps() {
        let mut ids = PacketIds::default();
        for id in 1..=u16::MAX {
            ids.insert(id);
        }
        assert_eq!(ids.next_free(1), None);
        ids.remove(&63);
        assert_eq!(ids.next_free(64), Some(63));
        ids.remove(&1024);
        assert_eq!(ids.next_free(64), Some(1024));
        ids.remove(&65535);
        assert_eq!(ids.next_free(65534), Some(65535));
        assert_eq!(ids.next_free(1), Some(63));
        assert_eq!(ids.reserve(0), Some(63));
        assert_eq!(ids.reserve(63), Some(1024));
        assert_eq!(ids.reserve(1024), Some(65535));
        assert_eq!(ids.reserve(1), None);
    }
}
