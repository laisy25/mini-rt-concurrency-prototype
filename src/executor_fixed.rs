// Reference single-threaded executor with the self-wake race fixed.
//
// Scheduling rule: `scheduled` means "currently in the ready queue *or* being
// polled". The executor clears it when it dequeues a task, before polling, so
// a waker invoked from inside `poll` (or from another thread) re-enqueues the
// task. Waking while the task still sits in the queue is coalesced.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Wake, Waker};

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

    /// Poll ready tasks until the queue is empty.
    ///
    /// A task that is waiting on an external event simply stays pending; it
    /// will be re-queued by its waker when the event arrives.
    pub fn run_until_idle(&self) {
        loop {
            let task = {
                let mut queue = self.queue.lock().unwrap();
                match queue.pop_front() {
                    Some(task) => {
                        // Clear before polling: a self-wake during poll must
                        // re-enqueue instead of being coalesced away.
                        task.scheduled.store(false, Ordering::Release);
                        Some(task)
                    }
                    None => None,
                }
            };
            let Some(task) = task else { break };

            let mut slot = task.future.lock().unwrap();
            if let Some(fut) = slot.as_mut() {
                let waker = Waker::from(Arc::clone(&task));
                let mut cx = Context::from_waker(&waker);
                if fut.as_mut().poll(&mut cx).is_ready() {
                    *slot = None;
                    task.done.store(true, Ordering::Release);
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
