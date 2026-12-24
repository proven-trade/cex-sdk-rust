//! Queues between one session and many consumers.
//!
//! Some venues allow only one connection per key, so several event streams
//! share it. Each gets a queue of its own, and a slow consumer loses only its
//! own events.

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};

use cex_core::{Error, GapReason};
use futures_util::Stream;

struct State<T> {
    events: VecDeque<T>,
    capacity: usize,
    make_gap: fn(GapReason) -> T,
    /// Events are discarded until the consumer has emptied the queue.
    lagged: bool,
    /// The connection is interrupted.
    down: bool,
    error: Option<Error>,
    ended: bool,
    waker: Option<Waker>,
}

impl<T> State<T> {
    fn push(&mut self, event: T) {
        if self.lagged || self.ended {
            return;
        }
        if self.events.len() == self.capacity {
            self.lagged = true;
        } else {
            self.events.push_back(event);
        }
    }

    fn next(&mut self) -> Option<Result<T, Error>> {
        if let Some(event) = self.events.pop_front() {
            return Some(Ok(event));
        }
        if std::mem::take(&mut self.lagged) {
            if self.down {
                // The original report may have been discarded.
                let event = (self.make_gap)(GapReason::Disconnected);
                self.events.push_back(event);
            }
            return Some(Ok((self.make_gap)(GapReason::Lagged)));
        }
        self.error.take().map(Err)
    }
}

type Shared<T> = Arc<Mutex<State<T>>>;

fn lock<T>(shared: &Shared<T>) -> MutexGuard<'_, State<T>> {
    shared.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Creates a queue for `capacity` events, at least one. `make_gap` turns a gap
/// into an event.
pub fn channel<T>(capacity: usize, make_gap: fn(GapReason) -> T) -> (Sender<T>, Receiver<T>) {
    let shared = Arc::new(Mutex::new(State {
        events: VecDeque::new(),
        capacity: capacity.max(1),
        make_gap,
        lagged: false,
        down: false,
        error: None,
        ended: false,
        waker: None,
    }));
    (Sender(shared.clone()), Receiver(shared))
}

/// The session's end of a queue. The consumer's stream ends when it is
/// dropped.
pub struct Sender<T>(Shared<T>);

impl<T> Sender<T> {
    fn change(&self, change: impl FnOnce(&mut State<T>)) {
        let waker = {
            let mut state = lock(&self.0);
            change(&mut state);
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// Queues an event. If the consumer is too slow, this and all later events
    /// are discarded until it has caught up, which it sees as
    /// [`GapReason::Lagged`].
    pub fn send(&self, event: T) {
        self.change(|state| state.push(event));
    }

    /// Queues a gap. Repeated interruptions, and the end of one that the
    /// consumer never had, are left out.
    pub fn gap(&self, reason: GapReason) {
        self.change(|state| {
            let down = match reason {
                GapReason::Disconnected => true,
                GapReason::Reconnected => false,
                _ => return state.push((state.make_gap)(reason)),
            };
            if state.down != down {
                state.down = down;
                state.push((state.make_gap)(reason));
            }
        });
    }

    /// Ends the stream with an error once the consumer has read the rest.
    pub fn end(&self, error: Error) {
        self.change(|state| {
            if !state.ended {
                state.ended = true;
                state.error = Some(error);
            }
        });
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        self.change(|state| state.ended = true);
    }
}

/// The consumer's end of a queue.
pub struct Receiver<T>(Shared<T>);

impl<T> Stream for Receiver<T> {
    type Item = Result<T, Error>;

    fn poll_next(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut state = lock(&self.0);
        match state.next() {
            Some(item) => Poll::Ready(Some(item)),
            None if state.ended => Poll::Ready(None),
            None => {
                state.waker = Some(context.waker().clone());
                Poll::Pending
            }
        }
    }
}
