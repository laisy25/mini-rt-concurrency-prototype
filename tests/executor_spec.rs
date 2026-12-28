//! Deterministic tests for the executor's wake coalescing rules.

use mini_rt_proto::executor::Executor;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

struct SelfWake {
    polls: u32,
    done: Arc<AtomicBool>,
}

impl Future for SelfWake {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.polls += 1;
        if self.polls == 1 {
            // This is the classic self-wake: the task re-arms itself from
            // inside the poll that is currently running.
            cx.waker().wake_by_ref();
            Poll::Pending
        } else {
            self.done.store(true, Ordering::SeqCst);
            Poll::Ready(())
        }
    }
}

#[test]
fn self_wake_from_poll_is_not_lost() {
    let executor = Executor::new();
    let done = Arc::new(AtomicBool::new(false));
    let handle = executor.spawn(SelfWake {
        polls: 0,
        done: Arc::clone(&done),
    });

    executor.run_until_idle();

    assert!(
        done.load(Ordering::SeqCst),
        "task self-woke during poll and was never polled again"
    );
    assert!(handle.is_finished());
}

struct WaitForFlag {
    waker: Arc<Mutex<Option<Waker>>>,
    ready: Arc<AtomicBool>,
    done: Arc<AtomicBool>,
}

impl Future for WaitForFlag {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.ready.load(Ordering::SeqCst) {
            self.done.store(true, Ordering::SeqCst);
            Poll::Ready(())
        } else {
            *self.waker.lock().unwrap() = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}

#[test]
fn wake_from_another_thread_reschedules() {
    let executor = Executor::new();
    let waker = Arc::new(Mutex::new(None));
    let ready = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicBool::new(false));

    let handle = executor.spawn(WaitForFlag {
        waker: Arc::clone(&waker),
        ready: Arc::clone(&ready),
        done: Arc::clone(&done),
    });

    executor.run_until_idle();
    assert!(!handle.is_finished());

    let ready2 = Arc::clone(&ready);
    let waker2 = Arc::clone(&waker);
    let worker = std::thread::spawn(move || {
        ready2.store(true, Ordering::SeqCst);
        let w = waker2.lock().unwrap().take().expect("waker registered");
        w.wake();
    });
    worker.join().unwrap();

    executor.run_until_idle();
    assert!(done.load(Ordering::SeqCst));
    assert!(handle.is_finished());
}
