// Buggy implementation shipped in the task repo (for differential testing).
//
// Defects:
//  1. `Acquire` has no `Drop`, so a cancelled waiter is never unlinked and a
//     granted-but-never-polled future leaks its permits.
//  2. `acquire` takes available permits even when other waiters are queued
//     (barging / FIFO violation); a small request can starve an older large one.
//  3. `close` wakes drained waiters while still holding the internal mutex,
//     so a waker that re-enters the semaphore deadlocks; `close` also leaves
//     stale `available_permits()`.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Closed;

pub struct Semaphore {
    inner: Mutex<Inner>,
}

struct Inner {
    permits: usize,
    closed: bool,
    next_id: u64,
    waiters: VecDeque<Waiter>,
    granted: HashMap<u64, usize>,
}

struct Waiter {
    id: u64,
    need: usize,
    waker: Option<Waker>,
}

impl Semaphore {
    pub fn new(permits: usize) -> Self {
        Self {
            inner: Mutex::new(Inner {
                permits,
                closed: false,
                next_id: 0,
                waiters: VecDeque::new(),
                granted: HashMap::new(),
            }),
        }
    }

    pub fn available_permits(&self) -> usize {
        self.inner.lock().unwrap().permits
    }

    pub fn is_closed(&self) -> bool {
        self.inner.lock().unwrap().closed
    }

    pub fn acquire(self: &Arc<Self>, n: usize) -> Acquire {
        assert!(n > 0, "acquire(0) is not supported");
        Acquire {
            sem: Arc::clone(self),
            need: n,
            id: None,
        }
    }

    pub fn add_permits(&self, n: usize) {
        let wakers = {
            let mut inner = self.inner.lock().unwrap();
            if inner.closed {
                return;
            }
            inner.permits = inner.permits.saturating_add(n);
            dispatch(&mut inner)
        };
        for w in wakers {
            w.wake();
        }
    }

    pub fn close(&self) {
        let mut inner = self.inner.lock().unwrap();
        if inner.closed {
            return;
        }
        inner.closed = true;
        let waiters: Vec<Waiter> = inner.waiters.drain(..).collect();
        // Called while `inner` is still locked.
        for w in waiters {
            if let Some(waker) = w.waker {
                waker.wake();
            }
        }
    }
}

pub struct Acquire {
    sem: Arc<Semaphore>,
    need: usize,
    id: Option<u64>,
}

impl Future for Acquire {
    type Output = Result<Permit, Closed>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let sem = Arc::clone(&self.sem);
        let mut inner = sem.inner.lock().unwrap();

        if let Some(id) = self.id {
            if let Some(n) = inner.granted.remove(&id) {
                self.id = None;
                let sem = Arc::clone(&self.sem);
                return Poll::Ready(Ok(Permit { sem, permits: n }));
            }
        }

        if inner.closed {
            return Poll::Ready(Err(Closed));
        }

        // BUG: ignores queued waiters (`inner.waiters` may be non-empty).
        if inner.permits >= self.need {
            inner.permits -= self.need;
            let sem = Arc::clone(&self.sem);
            return Poll::Ready(Ok(Permit {
                sem,
                permits: self.need,
            }));
        }

        if let Some(id) = self.id {
            if let Some(w) = inner.waiters.iter_mut().find(|w| w.id == id) {
                w.waker = Some(cx.waker().clone());
            } else {
                inner.waiters.push_back(Waiter {
                    id,
                    need: self.need,
                    waker: Some(cx.waker().clone()),
                });
            }
        } else {
            let id = inner.next_id;
            inner.next_id += 1;
            inner.waiters.push_back(Waiter {
                id,
                need: self.need,
                waker: Some(cx.waker().clone()),
            });
            self.id = Some(id);
        }
        Poll::Pending
    }
}

pub struct Permit {
    sem: Arc<Semaphore>,
    permits: usize,
}

impl Permit {
    pub fn permits(&self) -> usize {
        self.permits
    }
}

impl std::fmt::Debug for Permit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Permit")
            .field("permits", &self.permits)
            .finish()
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        let sem = Arc::clone(&self.sem);
        let wakers = {
            let mut inner = sem.inner.lock().unwrap();
            if inner.closed {
                Vec::new()
            } else {
                inner.permits += self.permits;
                dispatch(&mut inner)
            }
        };
        for w in wakers {
            w.wake();
        }
    }
}

fn dispatch(inner: &mut Inner) -> Vec<Waker> {
    let mut wakers = Vec::new();
    while let Some(front) = inner.waiters.front() {
        if front.need > inner.permits {
            break;
        }
        let waiter = inner.waiters.pop_front().unwrap();
        inner.permits -= waiter.need;
        inner.granted.insert(waiter.id, waiter.need);
        if let Some(w) = waiter.waker {
            wakers.push(w);
        }
    }
    wakers
}
