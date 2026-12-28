//! Deterministic tests for the semaphore contract.
//!
//! Every scenario is driven by polling the future by hand with a controlled
//! waker, so there is no dependence on thread scheduling or wall-clock timing.

use mini_rt_proto::semaphore::{Closed, Semaphore};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::Duration;

struct CountWake {
    count: AtomicUsize,
}

impl Wake for CountWake {
    fn wake(self: Arc<Self>) {
        self.count.fetch_add(1, Ordering::SeqCst);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.count.fetch_add(1, Ordering::SeqCst);
    }
}

fn counting_waker() -> (Waker, Arc<CountWake>) {
    let inner = Arc::new(CountWake {
        count: AtomicUsize::new(0),
    });
    let waker = Waker::from(Arc::clone(&inner));
    (waker, inner)
}

fn noop_waker() -> Waker {
    struct Noop;
    impl Wake for Noop {
        fn wake(self: Arc<Self>) {}
    }
    Waker::from(Arc::new(Noop))
}

fn poll_once<F: Future>(fut: Pin<&mut F>, waker: &Waker) -> Poll<F::Output> {
    let mut cx = Context::from_waker(waker);
    fut.poll(&mut cx)
}

fn pending(fut: Pin<&mut impl Future>, waker: &Waker) {
    let out = poll_once(fut, waker);
    assert!(out.is_pending(), "expected Pending");
}

#[test]
fn basic_acquire_and_release() {
    let sem = Arc::new(Semaphore::new(2));
    let noop = noop_waker();

    let mut first = Box::pin(sem.acquire(2));
    let permit = match poll_once(first.as_mut(), &noop) {
        Poll::Ready(Ok(p)) => p,
        other => panic!("expected permit, got {other:?}"),
    };
    assert_eq!(sem.available_permits(), 0);
    drop(permit);
    assert_eq!(sem.available_permits(), 2);

    let mut second = Box::pin(sem.acquire(1));
    let permit2 = match poll_once(second.as_mut(), &noop) {
        Poll::Ready(Ok(p)) => p,
        other => panic!("expected permit, got {other:?}"),
    };
    assert_eq!(sem.available_permits(), 1);

    let mut blocked = Box::pin(sem.acquire(2));
    pending(blocked.as_mut(), &noop);

    drop(permit2);
    assert_eq!(sem.available_permits(), 0);
    assert!(matches!(
        poll_once(blocked.as_mut(), &noop),
        Poll::Ready(Ok(_))
    ));
}

#[test]
fn cancel_before_grant_does_not_leak() {
    let sem = Arc::new(Semaphore::new(1));
    let noop = noop_waker();

    let held = match poll_once(Box::pin(sem.acquire(1)).as_mut(), &noop) {
        Poll::Ready(Ok(p)) => p,
        other => panic!("expected permit, got {other:?}"),
    };

    let mut queued = Box::pin(sem.acquire(1));
    pending(queued.as_mut(), &noop);
    drop(queued);
    drop(held);

    let mut next = Box::pin(sem.acquire(1));
    assert!(
        matches!(poll_once(next.as_mut(), &noop), Poll::Ready(Ok(_))),
        "permit leaked: a fresh acquire is still pending after cancel"
    );
}

#[test]
fn cancel_after_grant_returns_permits() {
    let sem = Arc::new(Semaphore::new(1));
    let noop = noop_waker();

    let held = match poll_once(Box::pin(sem.acquire(1)).as_mut(), &noop) {
        Poll::Ready(Ok(p)) => p,
        other => panic!("expected permit, got {other:?}"),
    };

    let mut granted = Box::pin(sem.acquire(1));
    pending(granted.as_mut(), &noop);
    drop(held); // waiter is granted and woken
    drop(granted); // cancelled before it ever observes the grant

    let mut next = Box::pin(sem.acquire(1));
    assert!(
        matches!(poll_once(next.as_mut(), &noop), Poll::Ready(Ok(_))),
        "granted permit was not returned when the future was dropped"
    );
}

#[test]
fn new_acquire_cannot_barge_past_queued_waiter() {
    let sem = Arc::new(Semaphore::new(2));
    let noop = noop_waker();

    let mut big = Box::pin(sem.acquire(3));
    pending(big.as_mut(), &noop); // needs 3, queued at the head

    let mut small = Box::pin(sem.acquire(1));
    pending(small.as_mut(), &noop);
    assert!(
        poll_once(small.as_mut(), &noop).is_pending(),
        "a small request must not take the 2 free permits while a waiter is queued"
    );
}

#[test]
fn granted_permit_is_handed_to_the_next_waiter_on_cancel() {
    let sem = Arc::new(Semaphore::new(0));
    let (wa, ca) = counting_waker();
    let (wb, cb) = counting_waker();

    let mut first = Box::pin(sem.acquire(1));
    pending(first.as_mut(), &wa);
    let mut second = Box::pin(sem.acquire(1));
    pending(second.as_mut(), &wb);

    sem.add_permits(1);
    assert_eq!(ca.count.load(Ordering::SeqCst), 1);
    assert_eq!(cb.count.load(Ordering::SeqCst), 0);

    drop(first); // cancel the granted head; permit must move to `second`
    assert_eq!(cb.count.load(Ordering::SeqCst), 1);

    assert!(matches!(
        poll_once(second.as_mut(), &wb),
        Poll::Ready(Ok(_))
    ));
}

#[test]
fn close_drains_waiters_and_zeroes_pool() {
    let sem = Arc::new(Semaphore::new(2));
    let noop = noop_waker();

    let held = match poll_once(Box::pin(sem.acquire(1)).as_mut(), &noop) {
        Poll::Ready(Ok(p)) => p,
        other => panic!("expected permit, got {other:?}"),
    };

    let mut queued = Box::pin(sem.acquire(2));
    pending(queued.as_mut(), &noop);

    sem.close();
    assert_eq!(sem.available_permits(), 0);
    assert!(sem.is_closed());

    assert!(matches!(
        poll_once(queued.as_mut(), &noop),
        Poll::Ready(Err(Closed))
    ));

    let mut after = Box::pin(sem.acquire(1));
    assert!(matches!(
        poll_once(after.as_mut(), &noop),
        Poll::Ready(Err(Closed))
    ));

    sem.add_permits(5);
    assert_eq!(sem.available_permits(), 0);

    drop(held);
    assert_eq!(sem.available_permits(), 0);
}

#[test]
fn close_still_honours_already_granted_waiter() {
    let sem = Arc::new(Semaphore::new(1));
    let noop = noop_waker();

    let held = match poll_once(Box::pin(sem.acquire(1)).as_mut(), &noop) {
        Poll::Ready(Ok(p)) => p,
        other => panic!("expected permit, got {other:?}"),
    };

    let mut granted = Box::pin(sem.acquire(1));
    pending(granted.as_mut(), &noop);
    drop(held);

    sem.close();
    match poll_once(granted.as_mut(), &noop) {
        Poll::Ready(Ok(permit)) => {
            drop(permit);
            assert_eq!(sem.available_permits(), 0);
        }
        other => panic!("granted waiter must still resolve Ok, got {other:?}"),
    }
}

#[test]
fn close_wakes_waiters_with_the_external_thread_safe_waker() {
    let sem = Arc::new(Semaphore::new(0));
    let (waker, count) = counting_waker();

    let mut queued = Box::pin(sem.acquire(1));
    pending(queued.as_mut(), &waker);

    sem.close();
    assert_eq!(count.count.load(Ordering::SeqCst), 1);
    assert!(matches!(
        poll_once(queued.as_mut(), &waker),
        Poll::Ready(Err(Closed))
    ));
}

#[test]
fn close_does_not_call_wakers_while_holding_the_lock() {
    struct Reentrant {
        sem: Arc<Semaphore>,
    }
    impl Wake for Reentrant {
        fn wake(self: Arc<Self>) {
            let _ = self.sem.available_permits();
        }
    }

    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let sem = Arc::new(Semaphore::new(0));
        let waker = Waker::from(Arc::new(Reentrant { sem: Arc::clone(&sem) }));
        let mut queued = Box::pin(sem.acquire(1));
        pending(queued.as_mut(), &waker);
        sem.close();
        let resolved = matches!(
            poll_once(queued.as_mut(), &waker),
            Poll::Ready(Err(Closed))
        );
        let _ = tx.send(resolved);
    });

    match rx.recv_timeout(Duration::from_secs(2)) {
        Ok(true) => {}
        Ok(false) => panic!("waiter was not resolved with Err(Closed)"),
        Err(_) => panic!("close() called a waker while holding the internal lock"),
    }
}

#[test]
fn permit_release_does_not_call_wakers_while_holding_the_lock() {
    struct Reentrant {
        sem: Arc<Semaphore>,
    }
    impl Wake for Reentrant {
        fn wake(self: Arc<Self>) {
            let _ = self.sem.available_permits();
        }
    }

    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let sem = Arc::new(Semaphore::new(1));
        let waker = Waker::from(Arc::new(Reentrant { sem: Arc::clone(&sem) }));
        let noop = noop_waker();
        let held = match poll_once(Box::pin(sem.acquire(1)).as_mut(), &noop) {
            Poll::Ready(Ok(p)) => p,
            _ => unreachable!(),
        };
        let mut queued = Box::pin(sem.acquire(1));
        pending(queued.as_mut(), &waker);
        drop(held);
        let resolved = matches!(
            poll_once(queued.as_mut(), &waker),
            Poll::Ready(Ok(_))
        );
        let _ = tx.send(resolved);
    });

    match rx.recv_timeout(Duration::from_secs(2)) {
        Ok(true) => {}
        Ok(false) => panic!("waiter was not granted after release"),
        Err(_) => panic!("Permit::drop called a waker while holding the internal lock"),
    }
}
