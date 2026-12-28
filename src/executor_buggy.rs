// Buggy executor shipped in the task repo.
//
// Defect: the task is polled while `scheduled` is still `true`. A waker that
// fires from inside `poll` (a self-wake) is therefore coalesced into the
// currently-running poll, and after the poll returns `Pending` the flag is
// cleared with nothing left in the queue: the wake-up is lost.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll, Wake, Waker};

pub struct Executor {
    queue: Arc<Mutex<VecDeque<Arc<Task>>>>,
}

impl Executor {
    pub fn new() -> Self {
        Self {
            queue: Arc::new(Mutex::new(VecDeque::new())),
        }
    }

    pub fn spawn<F>(&self, fut: F) -> JoinHandle
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let done = Arc::new(AtomicBool::new(false));
        let task = Arc::new(Task {
            future: Mutex::new(Some(Box::pin(fut))),
            scheduled: AtomicBool::new(true),
            queue: Arc::downgrade(&self.queue),
            done: Arc::clone(&done),
        });
        self.queue.lock().unwrap().push_back(task);
        JoinHandle { done }
    }

    pub fn run_until_idle(&self) {
        loop {
            let task = self.queue.lock().unwrap().pop_front();
            let Some(task) = task else { break };

            let mut slot = task.future.lock().unwrap();
            if let Some(fut) = slot.as_mut() {
                let waker = Waker::from(Arc::clone(&task));
                let mut cx = Context::from_waker(&waker);
                match fut.as_mut().poll(&mut cx) {
                    Poll::Ready(()) => {
                        *slot = None;
                        task.done.store(true, Ordering::Release);
                    }
                    Poll::Pending => {
                        // BUG: any self-wake emitted during the poll above was
                        // coalesced because `scheduled` was still true.
                        task.scheduled.store(false, Ordering::Release);
                    }
                }
            }
        }
    }
}

impl Default for Executor {
    fn default() -> Self {
        Self::new()
    }
}

pub struct JoinHandle {
    done: Arc<AtomicBool>,
}

impl JoinHandle {
    pub fn is_finished(&self) -> bool {
        self.done.load(Ordering::Acquire)
    }
}

struct Task {
    future: Mutex<Option<Pin<Box<dyn Future<Output = ()> + Send>>>>,
    scheduled: AtomicBool,
    queue: Weak<Mutex<VecDeque<Arc<Task>>>>,
    done: Arc<AtomicBool>,
}

impl Wake for Task {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if !self.scheduled.swap(true, Ordering::AcqRel) {
            if let Some(queue) = self.queue.upgrade() {
                queue.lock().unwrap().push_back(Arc::clone(self));
            }
        }
    }
}
