//! Where a handler and its host meet at a persist (entity §6).
//!
//! The handler and the host take turns on one task. A [`Persist`] leaves the
//! events and the state in the [`Meeting`] and suspends; the host takes them,
//! commits, and answers with the folded state. The host never answers a batch
//! that did not commit: it drops the handler instead.

use std::future::Future;
use std::pin::Pin;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use crate::entity::Entity;

/// What a handler that waits on a persist hands its host.
pub(crate) struct Persisting<G: Entity> {
    pub(crate) events: Vec<G::Event>,
    pub(crate) state: G::State,
    /// A handler can wait inside a set of futures that polls only what was
    /// woken. `None` once the host found that this wakes only itself.
    pub(crate) waker: Option<Waker>,
}

enum Turn<G: Entity> {
    /// No persist waits, or the host has it.
    Idle,
    Asked(Persisting<G>),
    Answered(G::State),
    /// A persist was dropped before it ended.
    Abandoned,
}

pub(crate) struct Meeting<G: Entity>(Mutex<Turn<G>>);

impl<G: Entity> Default for Meeting<G> {
    fn default() -> Meeting<G> {
        Meeting(Mutex::new(Turn::Idle))
    }
}

impl<G: Entity> Meeting<G> {
    fn turn(&self) -> MutexGuard<'_, Turn<G>> {
        self.0.lock().expect("persist turn lock")
    }

    pub(crate) fn abandoned(&self) -> bool {
        matches!(*self.turn(), Turn::Abandoned)
    }

    /// Take the persist the handler waits on, if any.
    pub(crate) fn asked(&self) -> Option<Persisting<G>> {
        let mut turn = self.turn();
        match std::mem::replace(&mut *turn, Turn::Idle) {
            Turn::Asked(persisting) => Some(persisting),
            other => {
                *turn = other;
                None
            }
        }
    }

    /// Hand the folded state back: the batch committed.
    pub(crate) fn answer(&self, state: G::State) {
        *self.turn() = Turn::Answered(state);
    }
}

/// One persist, from [`EntityCtx::persist`](crate::EntityCtx::persist).
pub(crate) struct Persist<'a, G: Entity> {
    state: &'a mut Option<G::State>,
    meeting: &'a Meeting<G>,
    /// `None` once the host was asked.
    events: Option<Vec<G::Event>>,
    done: bool,
}

impl<'a, G: Entity> Persist<'a, G> {
    pub(crate) fn new(
        state: &'a mut Option<G::State>,
        meeting: &'a Meeting<G>,
        events: Vec<G::Event>,
    ) -> Persist<'a, G> {
        Persist {
            state,
            meeting,
            events: Some(events),
            done: false,
        }
    }
}

/// It holds its events by value and pins none of them.
impl<G: Entity> Unpin for Persist<'_, G> {}

impl<G: Entity> Future for Persist<'_, G> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        if let Some(events) = this.events.take() {
            // Before the lock, which `drop` takes again if this panics.
            let state = this.state.take().expect("a leaked persist has the state");
            *this.meeting.turn() = Turn::Asked(Persisting {
                events,
                state,
                waker: Some(cx.waker().clone()),
            });
            return Poll::Pending;
        }
        let mut turn = this.meeting.turn();
        match std::mem::replace(&mut *turn, Turn::Idle) {
            Turn::Answered(state) => {
                *this.state = Some(state);
                this.done = true;
                Poll::Ready(())
            }
            // Polled again before the host took it, under another waker.
            Turn::Asked(mut persisting) => {
                persisting.waker = Some(cx.waker().clone());
                *turn = Turn::Asked(persisting);
                Poll::Pending
            }
            other => {
                *turn = other;
                Poll::Pending
            }
        }
    }
}

impl<G: Entity> Drop for Persist<'_, G> {
    /// A persist dropped early gives the state back, for what the handler does
    /// until it next suspends, and tells the host to run it no further. The
    /// host drops one too, with the handler of a batch that did not commit, and
    /// holds the state then.
    fn drop(&mut self) {
        if self.done {
            return;
        }
        let mut turn = self.meeting.turn();
        match std::mem::replace(&mut *turn, Turn::Abandoned) {
            Turn::Asked(Persisting { state, .. }) | Turn::Answered(state) => {
                *self.state = Some(state);
            }
            Turn::Idle | Turn::Abandoned => {}
        }
    }
}
