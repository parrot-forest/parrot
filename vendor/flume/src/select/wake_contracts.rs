// SPDX-License-Identifier: AGPL-3.0-only
use super::*;

#[test]
fn stolen_receive_rearms_once_and_last_sender_delivers() {
    let (tx, rx) = bounded(1);
    let mut selector = Selector::new().recv(&rx, |result| result);
    let receive = &mut selector.selections[0];
    assert!(!receive.init());
    let (sent, delayed) = tx.try_send_deferred(1);
    sent.unwrap();
    assert_eq!(rx.try_recv(), Ok(1));
    assert!(!receive.poll());
    assert!(!receive.poll());
    drop(delayed);
    assert_eq!(selector.signalled.lock().pop_front(), Some(0));

    tx.send(2).unwrap();
    assert_eq!(
        selector.signalled.lock().pop_front(),
        Some(0),
        "next value must wake the selector"
    );
    drop(tx);
    assert!(
        selector.signalled.lock().is_empty(),
        "no duplicate registration"
    );
    assert!(receive.poll());
    assert_eq!(receive.finish(), Ok(2));
    receive.deinit();
    assert_eq!(rx.try_recv(), Err(TryRecvError::Disconnected));
}

// Publish immediately after the real receive arm's speculative empty poll.
// Both notifications are queued on the selector thread before it can park.
struct AfterPoll<'a, T, F> {
    inner: Box<dyn Selection<'a, T> + 'a>,
    action: Option<F>,
}

// Run only after all arms have registered, independent of the random start.
fn after_registration<'a, T: 'a>(
    mut selector: Selector<'a, T>,
    action: impl FnOnce() + 'a,
) -> Selector<'a, T> {
    let inner = selector.selections.pop().unwrap();
    selector.selections.push(Box::new(AfterPoll {
        inner,
        action: Some(action),
    }));
    selector
}

fn mapper_observes_transferred_notification(prequeued: bool) {
    let (tx, rx) = bounded(1);
    let (ready, input) = bounded(1);
    let mut sibling = Selector::new().recv(&rx, |value| value);
    let tokens = sibling.signalled.clone();
    let selector = Selector::new()
        .recv(&input, |value| {
            assert_eq!(value, Ok(42));
            if !prequeued {
                tx.try_send(73).unwrap();
            }
            // A mapper is allowed to wait for a sibling. The losing arm must
            // have transferred or released the notification before entry.
            assert_eq!(tokens.lock().pop_front(), Some(0), "mapper blocks sibling");
            value
        })
        .recv(&rx, |_| panic!("losing mapper"));
    let selector = after_registration(selector, || {
        sibling.selections[0].init();
        ready.try_send(42).unwrap();
        if prequeued {
            tx.try_send(73).unwrap();
        }
    });
    assert_eq!(selector.wait_timeout(Duration::from_secs(2)), Ok(Ok(42)));
    assert_eq!(sibling.wait_timeout(Duration::ZERO), Ok(Ok(73)));
    assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
}

#[test]
fn choice_transfers_queued_wake_before_mapper() {
    mapper_observes_transferred_notification(true);
}

#[test]
fn choice_reentrant_send_reaches_sibling_before_mapper_returns() {
    mapper_observes_transferred_notification(false);
}

#[test]
fn choice_only_one_queued_sender_can_commit() {
    for cap in [0, 1] {
        let (a, first) = bounded(cap);
        let (b, second) = bounded(cap);
        if cap == 1 {
            a.try_send(0).unwrap();
            b.try_send(0).unwrap();
        }
        let selector = Selector::new()
            .send(&a, 11, |r| r.map(|_| 11))
            .send(&b, 22, |r| r.map(|_| 22));
        let selector = after_registration(selector, || {
            if cap == 1 {
                assert_eq!(first.try_recv(), Ok(0));
                assert_eq!(second.try_recv(), Ok(0));
            }
            assert_eq!(first.try_recv(), Ok(11));
            assert_eq!(
                second.try_recv(),
                Err(TryRecvError::Empty),
                "two sends committed"
            );
        });
        assert_eq!(selector.wait_timeout(Duration::from_secs(2)), Ok(Ok(11)));
        assert_eq!(second.try_recv(), Err(TryRecvError::Empty));
    }
}

#[test]
fn choice_mapper_cannot_take_losing_send() {
    let (tx, rx) = bounded(0);
    let (ready, input) = bounded(1);
    let selector = Selector::new()
        .send(&tx, 12, |_| panic!("losing mapper"))
        .recv(&input, |value| {
            assert_eq!(
                rx.try_recv(),
                Err(TryRecvError::Empty),
                "mapper claimed losing send"
            );
            value
        });
    let selector = after_registration(selector, || ready.try_send(42).unwrap());
    assert_eq!(selector.wait_timeout(Duration::from_secs(2)), Ok(Ok(42)));
}

#[test]
fn choice_mapper_panic_cannot_leave_phantom_receiver() {
    let (tx, rx) = bounded(0);
    let (ready, input) = bounded(1);
    let selector = Selector::new()
        .recv(&rx, |_| panic!("losing mapper"))
        .recv(&input, |value| {
            assert_eq!(value, Ok(42));
            panic!("winning mapper")
        });
    let selector = after_registration(selector, || ready.try_send(42).unwrap());
    let error = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _: Result<(), _> = selector.wait_timeout(Duration::from_secs(2));
    }))
    .unwrap_err();
    assert_eq!(error.downcast_ref::<&str>(), Some(&"winning mapper"));
    assert_eq!(
        tx.try_send(8),
        Err(TrySendError::Full(8)),
        "phantom rendezvous"
    );
    assert!(wait_lock(&rx.shared.chan).waiting.is_empty());
}

#[test]
fn choice_cannot_rendezvous_with_itself() {
    let (tx, rx) = bounded(0);
    let selector = Selector::new().send(&tx, 17, |_| 1).recv(&rx, |_| 2);
    assert_eq!(
        selector.wait_timeout(Duration::ZERO),
        Err(SelectError::Timeout),
        "self matching"
    );
    assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
    assert_eq!(tx.try_send(8), Err(TrySendError::Full(8)));
}

#[test]
fn choice_zero_capacity_only_accepts_one_handoff() {
    let (a, first) = bounded(0);
    let (b, second) = bounded(0);
    let selector = Selector::new().recv(&first, |r| r).recv(&second, |r| r);
    let selector = after_registration(selector, || {
        a.try_send(11).unwrap();
        assert_eq!(
            b.try_send(22),
            Err(TrySendError::Full(22)),
            "two rendezvous accepted"
        );
    });
    assert_eq!(selector.wait_timeout(Duration::from_secs(2)), Ok(Ok(11)));
    assert_eq!(second.try_recv(), Err(TryRecvError::Empty));
}

#[test]
fn choice_buffered_receivers_cannot_promote_both_offers() {
    let (tx, rx) = bounded(2);
    tx.try_send(1).unwrap();
    tx.try_send(2).unwrap();
    let selector = Selector::new()
        .send(&tx, 11, |r| r.map(|_| 11))
        .send(&tx, 22, |r| r.map(|_| 22));
    let selector = after_registration(selector, || {
        assert!(rx.drain().eq([1, 2]));
        assert_eq!(rx.len(), 1, "two offers promoted by a single refill");
    });
    let selected = selector
        .wait_timeout(Duration::from_secs(2))
        .unwrap()
        .unwrap();
    assert_eq!(rx.try_recv(), Ok(selected));
    assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
}

#[test]
fn choice_timeout_withdraws_every_offer() {
    let (a, first) = bounded(0);
    let (b, second) = bounded(1);
    b.try_send(5).unwrap();
    assert_eq!(
        Selector::new()
            .send(&a, 11, |_| 11)
            .send(&b, 22, |_| 22)
            .wait_timeout(Duration::ZERO),
        Err(SelectError::Timeout)
    );
    assert_eq!(first.try_recv(), Err(TryRecvError::Empty));
    assert_eq!(second.try_recv(), Ok(5));
    assert_eq!(second.try_recv(), Err(TryRecvError::Empty));
    for rx in [first, second] {
        assert!(wait_lock(&rx.shared.chan)
            .sending
            .as_ref()
            .unwrap()
            .1
            .is_empty());
    }
}

#[test]
fn choice_expired_deadline_observes_deferred_handoff() {
    let (tx, rx) = bounded(0);
    let mut delayed = None;
    let selector = after_registration(Selector::new().recv(&rx, |r| r), || {
        let (result, wakes) = tx.try_send_deferred(71);
        result.unwrap();
        delayed = Some(wakes);
    });
    assert_eq!(selector.wait_timeout(Duration::ZERO), Ok(Ok(71)));
    drop(delayed);
    assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
}

#[test]
fn choice_crossed_selectors_commit_one_matching_pair() {
    let (a, first) = bounded(0);
    let (b, second) = bounded(0);
    let rounds = if cfg!(miri) { 2 } else { 128 };
    std::thread::scope(|scope| {
        let peer = scope.spawn(|| {
            (0..rounds)
                .map(|i| {
                    Selector::new()
                        .recv(&first, |r| r.unwrap())
                        .send(&b, 2 * i + 1, |r| {
                            r.unwrap();
                            2 * i + 1
                        })
                        .wait_timeout(Duration::from_secs(5))
                        .unwrap()
                })
                .collect::<Vec<_>>()
        });
        let local = (0..rounds)
            .map(|i| {
                Selector::new()
                    .send(&a, 2 * i, |r| {
                        r.unwrap();
                        2 * i
                    })
                    .recv(&second, |r| r.unwrap())
                    .wait_timeout(Duration::from_secs(5))
                    .unwrap()
            })
            .collect::<Vec<_>>();
        assert_eq!(local, peer.join().unwrap());
        for (i, value) in local.into_iter().enumerate() {
            assert_eq!(value / 2, i, "cross-round delivery");
        }
    });
    assert_eq!(first.try_recv(), Err(TryRecvError::Empty));
    assert_eq!(second.try_recv(), Err(TryRecvError::Empty));
}

impl<'a, T, F: FnOnce()> Selection<'a, T> for AfterPoll<'a, T, F> {
    fn init(&mut self) -> bool {
        self.inner.init()
    }
    fn poll(&mut self) -> bool {
        let result = self.inner.poll();
        if let Some(action) = self.action.take() {
            assert!(!result);
            action();
        }
        result
    }
    fn finish(&mut self) -> T {
        self.inner.finish()
    }
    fn deinit(&mut self) {
        self.inner.deinit();
    }
}

#[test]
fn queued_ready_arm_is_dispatched_after_a_stale_token() {
    let (tx1, rx1) = bounded(1);
    let (tx2, rx2) = bounded(1);
    let mut selector = Selector::new().recv(&rx1, |r| r).recv(&rx2, |r| r);
    let tokens = selector.signalled.clone();
    let inner = selector.selections.pop().unwrap();
    selector.selections.push(Box::new(AfterPoll {
        inner,
        action: Some(|| {
            tx1.send(11).unwrap();
            tx2.send(22).unwrap();
            assert_eq!(rx1.try_recv(), Ok(11));
        }),
    }));
    // The deadline bounds a broken implementation. Polling every arm at the
    // deadline can also find 22, but leaves its notification unconsumed.
    assert_eq!(selector.wait_timeout(Duration::from_secs(3)), Ok(Ok(22)));
    assert!(
        tokens.lock().is_empty(),
        "ready token was stranded until deadline"
    );
}
