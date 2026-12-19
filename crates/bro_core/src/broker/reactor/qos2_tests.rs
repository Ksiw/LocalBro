use super::*;
#[cfg(test)]
mod tests {
    use super::*;
    fn msg(data: &[u8]) -> Message {
        Message {
            topic: Arc::from("a/b"),
            payload: data.into(),
            retain: false,
            props: None,
            expires_at: None,
        }
    }

    #[test]
    fn duplicate_keeps_original_expiry() {
        let mut incoming = Incoming::<u8>::new(1024, 2);
        let mut first = msg(b"payload");
        let deadline = Instant::now() + std::time::Duration::from_secs(5);
        first.expires_at = Some(deadline);
        incoming.publish(1, false, first.clone()).unwrap();
        first.expires_at = Some(deadline + std::time::Duration::from_secs(1));
        assert_eq!(
            incoming.publish(1, true, first).unwrap(),
            PublishResult::Duplicate
        );
        assert_eq!(incoming.message(1).unwrap().expires_at, Some(deadline));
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
                assert_eq!(window.get(*key), Some(&j));
            }
        }
        for id in ids {
            *window.get_mut(id).unwrap() += 1;
        }
        for (i, id) in ids.into_iter().enumerate() {
            assert_eq!(window.remove(id), Some(i + 1));
            assert!(window.get(id).is_none());
            window.insert(id, i);
        }
        for (i, id) in ids.into_iter().enumerate().rev() {
            assert_eq!(window.remove(id), Some(i));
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
