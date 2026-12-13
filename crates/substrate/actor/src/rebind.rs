//! Rebinding a decoded `ActorRef` to the system that decoded it (actor §3.2).
//!
//! A reference travels as its id alone, so decoding one needs a system from
//! somewhere. Each decode site names it with [`with_decoding_system`].
//! Decoding is synchronous, so a thread-local holds the system and never
//! spans an `.await`.

use std::any::Any;
use std::cell::RefCell;

use crate::system::ActorSystem;

thread_local! {
    /// The systems decoding on this thread, innermost last. `dyn Any`, so one
    /// stack serves every system type.
    static DECODING: RefCell<Vec<Box<dyn Any>>> = const { RefCell::new(Vec::new()) };
}

/// Runs `f` with `system` as the one a reference decoded inside it binds to.
pub(crate) fn with_decoding_system<S: ActorSystem, R>(system: &S, f: impl FnOnce() -> R) -> R {
    // A guard, so a panic in `f` still pops.
    struct Pop;
    impl Drop for Pop {
        fn drop(&mut self) {
            DECODING.with(|stack| stack.borrow_mut().pop());
        }
    }
    DECODING.with(|stack| stack.borrow_mut().push(Box::new(system.clone())));
    let _pop = Pop;
    f()
}

/// The innermost decoding system, if there is one and it is an `S`.
pub(crate) fn decoding_system<S: ActorSystem>() -> Option<S> {
    DECODING.with(|stack| stack.borrow().last()?.downcast_ref::<S>().cloned())
}
