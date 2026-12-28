// Reference implementation of the cancellation-safe, FIFO fair semaphore.
//
// Contract:
//  - `acquire(n)` with n >= 1.
//  - Strict FIFO among waiters; a fresh acquirer may not barge past a queue,
//    even when its own `n` currently fits in `permits`.
//  - Dropping an `Acquire` future in *any* state is safe: a queued waiter is
//    unlinked; a waiter that was already granted permits returns them and the
//    queue is re-dispatched.
//  - `close()` drains every not-yet-granted waiter with `Err(Closed)`, zeroes
//    the pool and refuses future permits. Futures that were already granted
//    still resolve to `Ok(Permit)` when polled.
//  - No waker is invoked while the internal mutex is held, so wakers may
//    re-enter the semaphore (e.g. call `available_permits()` or `add_permits`).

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
    /// Waiters that were granted permits and only need to be polled once.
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
            completed: false,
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
        let wakers = {
            let mut inner = self.inner.lock().unwrap();
            if inner.closed {
                return;
            }
            inner.closed = true;
            inner.permits = 0;
            inner
                .waiters
                .drain(..)
                .filter_map(|w| w.waker)
                .collect::<Vec<_>>()
        };
        for w in wakers {
            w.wake();
        }
    }
}

pub struct Acquire {
    sem: Arc<Semaphore>,
    need: usize,
    id: Option<u64>,
    completed: bool,
}

impl Future for Acquire {
    type Output = Result<Permit, Closed>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let sem = Arc::clone(&self.sem);
        let mut inner = sem.inner.lock().unwrap();

        if let Some(id) = self.id {
            if let Some(n) = inner.granted.remove(&id) {
                self.id = None;
                self.completed = true;
                let sem = Arc::clone(&self.sem);
                return Poll::Ready(Ok(Permit { sem, permits: n }));
            }
            if inner.closed {
                if let Some(pos) = inner.waiters.iter().position(|w| w.id == id) {
                    inner.waiters.remove(pos);
                }
                self.id = None;
                self.completed = true;
                return Poll::Ready(Err(Closed));
            }
            // Still queued: refresh the waker. The entry must exist; if it does
            // not (defensive), re-enqueue at the back would violate FIFO, so
            // this path is considered unreachable and we fail loudly instead.
            match inner.waiters.iter_mut().find(|w| w.id == id) {
                Some(w) => {
                    if !w.waker.as_ref().map_or(false, |old| old.will_wake(cx.waker())) {
                        w.waker = Some(cx.waker().clone());
                    }
                    return Poll::Pending;
                }
                None => {
                    // The entry was removed by close (handled above) or by a
                    // previous drop (impossible: the future would be gone).
                    self.id = None;
                    self.completed = true;
                    return Poll::Ready(Err(Closed));
                }
            }
        }

        if inner.closed {
            self.completed = true;
            return Poll::Ready(Err(Closed));
        }

        // Fair fast path: only when nobody is queued.
        if inner.waiters.is_empty() && inner.permits >= self.need {
            inner.permits -= self.need;
            self.completed = true;
            let sem = Arc::clone(&self.sem);
            return Poll::Ready(Ok(Permit {
                sem,
                permits: self.need,
            }));
        }

        let id = inner.next_id;
        inner.next_id += 1;
        inner.waiters.push_back(Waiter {
            id,
            need: self.need,
            waker: Some(cx.waker().clone()),
        });
        self.id = Some(id);
        Poll::Pending
    }
}

impl Drop for Acquire {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        let sem = Arc::clone(&self.sem);
        let wakers = {
            let mut inner = sem.inner.lock().unwrap();
            let mut wakers = Vec::new();
            if let Some(id) = self.id.take() {
                if let Some(n) = inner.granted.remove(&id) {
                    if !inner.closed {
                        inner.permits += n;
                    }
                } else if let Some(pos) = inner.waiters.iter().position(|w| w.id == id) {
                    inner.waiters.remove(pos);
                }
            }
            if !inner.closed {
                // Removing a queued head can unblock a later, smaller waiter.
                wakers = dispatch(&mut inner);
            }
            wakers
        };
        for w in wakers {
            w.wake();
        }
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
