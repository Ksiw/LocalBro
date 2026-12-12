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
                out.entry(client.sub.client)
                    .and_modify(|s| s.qos = s.qos.max(qos))
                    .or_insert_with(|| Subscription {
                        qos,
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

    fn sub(token: usize, qos: u8) -> Subscription {
        Subscription {
            client: ClientId { worker: 0, token },
            qos,
            persistent_id: None,
            #[cfg(feature = "security-preparation")]
            principal: None,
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
    fn cached_route_tracks_qos_replacement_removal_and_persistent_fallback() {
        let mut router = RouterState::default();
        let index = routes::Routes::default();
        let visit = |topic: &str| {
            let mut recipients = Vec::new();
            let fast = index
                .visit(topic, |_, s| {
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
