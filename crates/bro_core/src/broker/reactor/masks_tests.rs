use super::super::{matches_filter, routes};
use super::*;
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
            assert!(ids.contains(id));
            assert!(ids.remove(id));
            assert!(!ids.remove(id));
        }
        assert_eq!(ids.len(), 0);
        assert!(ids.insert(1));
        assert!(ids.insert(65535));
        assert!(!ids.contains(1024));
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
    fn unrelated_exact_update_preserves_cached_plan_until_wildcard_change() {
        let mut router = RouterState::default();
        let index = routes::Routes::default();
        let mut last = None;
        router.subscriptions.insert(Arc::from("a"), vec![sub(1, 1)]);
        index.update(&router, std::iter::once("a"));
        index
            .visit_inner("a", false, Some(&mut last), |_, _, _| Ok(()))
            .unwrap();
        let cache = last.as_ref().unwrap();
        router.subscriptions.insert(Arc::from("b"), vec![sub(2, 0)]);
        index.update(&router, std::iter::once("b"));
        assert!(index.cached_publish(cache, b"a").is_some());
        router.wildcard_filters = 1;
        router.subscriptions.insert(Arc::from("#"), vec![sub(3, 0)]);
        index.update(&router, std::iter::once("#"));
        assert!(index.cached_publish(cache, b"a").is_none());
        let mut tokens = Vec::new();
        index
            .visit_inner("a", false, Some(&mut last), |_, s, _| {
                tokens.push(s.client.token);
                Ok(())
            })
            .unwrap();
        tokens.sort_unstable();
        assert_eq!(tokens, [1, 3]);
        router.wildcard_filters = 0;
        router.subscriptions.remove("#");
        index.update(&router, std::iter::once("#"));
        assert!(index.cached_publish(last.as_ref().unwrap(), b"a").is_none());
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

// Keep the first 64 workers inline. Higher indices allocate only when used.
