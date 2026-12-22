//! Linearizability: could a history clients observed have come from some
//! sequential order of a reference model?

use std::collections::HashSet;
use std::fmt;
use std::fmt::Debug;
use std::hash::Hash;
use std::sync::Arc;
use std::sync::Mutex;

/// A deterministic sequential object that a history is checked against.
pub trait Model {
    type State: Clone + Eq + Hash;
    type Op: Clone + Debug;
    type Ret: Clone + Eq + Debug;

    fn init() -> Self::State;

    fn step(state: &Self::State, op: &Self::Op) -> (Self::State, Self::Ret);
}

enum Mark<M: Model> {
    Invoke(M::Op),
    /// `Some` with what the client saw; `None` if the outcome is unknown.
    Ok(usize, Option<M::Ret>),
    /// The operation certainly had no effect.
    Fail(usize),
}

/// An in-flight operation of a [`History`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OpId(usize);

/// What clients observed, in the order calls were made and returned. Clones
/// share one log.
pub struct History<M: Model>(Arc<Mutex<Vec<Mark<M>>>>);

impl<M: Model> Clone for History<M> {
    fn clone(&self) -> Self {
        History(Arc::clone(&self.0))
    }
}

impl<M: Model> Default for History<M> {
    fn default() -> Self {
        History(Arc::default())
    }
}

impl<M: Model> History<M> {
    pub fn new() -> History<M> {
        History::default()
    }

    pub fn invoke(&self, op: M::Op) -> OpId {
        let mut marks = self.lock();
        marks.push(Mark::Invoke(op));
        OpId(marks.len() - 1)
    }

    /// The call returned `ret`.
    pub fn ok(&self, id: OpId, ret: M::Ret) {
        self.lock().push(Mark::Ok(id.0, Some(ret)));
    }

    /// The outcome is unknown, as after a timeout: it may or may not have
    /// taken effect. An operation never completed counts the same.
    pub fn info(&self, id: OpId) {
        self.lock().push(Mark::Ok(id.0, None));
    }

    /// The operation certainly had no effect.
    pub fn fail(&self, id: OpId) {
        self.lock().push(Mark::Fail(id.0));
    }

    /// How many operations returned to their client. A history without any is
    /// linearizable whatever the object did.
    pub fn answered(&self) -> usize {
        let returned = |mark: &&Mark<M>| matches!(mark, Mark::Ok(_, Some(_)));
        self.lock().iter().filter(returned).count()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<Mark<M>>> {
        self.0.lock().expect("history mutex poisoned")
    }
}

impl<M: Model> fmt::Display for History<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (at, mark) in self.lock().iter().enumerate() {
            match mark {
                Mark::Invoke(op) => writeln!(f, "  {at:>3} op{at:<3} invoke {op:?}")?,
                Mark::Ok(id, Some(ret)) => writeln!(f, "  {at:>3} op{id:<3} ok     {ret:?}")?,
                Mark::Ok(id, None) => writeln!(f, "  {at:>3} op{id:<3} info   (unknown outcome)")?,
                Mark::Fail(id) => writeln!(f, "  {at:>3} op{id:<3} fail   (no effect)")?,
            }
        }
        Ok(())
    }
}

/// An operation as the search sees it: an unknown outcome completes at
/// `usize::MAX`, so it may take effect at any later point, or never.
struct Op<M: Model> {
    op: M::Op,
    ret: Option<M::Ret>,
    invoked: usize,
    completed: usize,
}

/// The search keeps its linearized set in a `u128`.
const MAX_HISTORY: usize = 128;

/// Decide `history` against `M` by the Wing & Gong search. The search is
/// exponential in concurrent operations, so keep histories small.
pub fn check_linearizable<M: Model>(history: &History<M>) -> Result<(), String> {
    let ops: Vec<Op<M>> = {
        let marks = history.lock();
        marks
            .iter()
            .enumerate()
            .filter_map(|(id, mark)| match mark {
                Mark::Invoke(op) => Some((id, op)),
                _ => None,
            })
            .filter_map(|(id, op)| {
                let end = marks.iter().enumerate().find_map(|(at, mark)| match mark {
                    Mark::Ok(of, ret) if *of == id => Some(Some((at, ret.clone()))),
                    Mark::Fail(of) if *of == id => Some(None),
                    _ => None,
                });
                let (completed, ret) = match end {
                    Some(None) => return None,
                    Some(Some((at, Some(ret)))) => (at, Some(ret)),
                    Some(Some((_, None))) | None => (usize::MAX, None),
                };
                Some(Op {
                    op: op.clone(),
                    ret,
                    invoked: id,
                    completed,
                })
            })
            .collect()
    };
    assert!(
        ops.len() <= MAX_HISTORY,
        "a history of {} operations exceeds {MAX_HISTORY}; check it in chunks",
        ops.len(),
    );
    if search::<M>(&ops, 0, M::init(), &mut HashSet::new()) {
        Ok(())
    } else {
        Err(format!(
            "no sequential order explains these {} operations:\n{history}",
            ops.len()
        ))
    }
}

/// Can the operations not in `done` be linearized from `state`? Only an
/// operation invoked before the earliest outstanding completion can go next.
fn search<M: Model>(
    ops: &[Op<M>],
    done: u128,
    state: M::State,
    dead: &mut HashSet<(u128, M::State)>,
) -> bool {
    let open = |i: &usize| done & (1 << i) == 0;
    let Some(first_end) = (0..ops.len())
        .filter(open)
        .map(|i| ops[i].completed)
        .filter(|&end| end != usize::MAX)
        .min()
    else {
        // Only unknown outcomes are left, and none of them has to happen.
        return true;
    };
    if dead.contains(&(done, state.clone())) {
        return false;
    }
    for i in (0..ops.len()).filter(open) {
        if ops[i].invoked >= first_end {
            continue;
        }
        let (next, ret) = M::step(&state, &ops[i].op);
        if ops[i].ret.as_ref().is_none_or(|seen| *seen == ret)
            && search::<M>(ops, done | 1 << i, next, dead)
        {
            return true;
        }
    }
    dead.insert((done, state));
    false
}

/// A read, write, and compare-and-set register of `i64`.
pub struct Register;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RegisterOp {
    Read,
    Write(i64),
    /// If the value is the first, set it to the second.
    Cas(i64, i64),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RegisterRet {
    Read(i64),
    WriteOk,
    /// Whether it swapped.
    Cas(bool),
}

impl Model for Register {
    type State = i64;
    type Op = RegisterOp;
    type Ret = RegisterRet;

    fn init() -> i64 {
        0
    }

    fn step(state: &i64, op: &RegisterOp) -> (i64, RegisterRet) {
        match *op {
            RegisterOp::Read => (*state, RegisterRet::Read(*state)),
            RegisterOp::Write(v) => (v, RegisterRet::WriteOk),
            RegisterOp::Cas(old, new) if *state == old => (new, RegisterRet::Cas(true)),
            RegisterOp::Cas(..) => (*state, RegisterRet::Cas(false)),
        }
    }
}

/// A counter. Add is not idempotent, so an add applied twice is caught.
pub struct Counter;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CounterOp {
    Add(i64),
    Read,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CounterRet {
    AddOk,
    Read(i64),
}

impl Model for Counter {
    type State = i64;
    type Op = CounterOp;
    type Ret = CounterRet;

    fn init() -> i64 {
        0
    }

    fn step(state: &i64, op: &CounterOp) -> (i64, CounterRet) {
        match *op {
            CounterOp::Add(d) => (*state + d, CounterRet::AddOk),
            CounterOp::Read => (*state, CounterRet::Read(*state)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use RegisterOp::*;

    /// Run a script of register calls: `(op, Some(ret))` invokes and
    /// completes; `(op, None)` only invokes. `Done(i, ret)` completes the
    /// `i`th invoked call, `ret` `None` meaning unknown.
    enum Step {
        Call(RegisterOp, RegisterRet),
        Start(RegisterOp),
        Done(usize, Option<RegisterRet>),
    }
    use Step::*;

    fn linearizable(script: Vec<Step>) -> bool {
        let h: History<Register> = History::new();
        let mut started = Vec::new();
        for step in script {
            match step {
                Call(op, ret) => {
                    let id = h.invoke(op);
                    h.ok(id, ret);
                }
                Start(op) => started.push(h.invoke(op)),
                Done(i, Some(ret)) => h.ok(started[i], ret),
                Done(i, None) => h.info(started[i]),
            }
        }
        check_linearizable(&h).is_ok()
    }

    #[test]
    fn sequential_histories() {
        assert!(linearizable(vec![]));
        assert!(linearizable(vec![
            Call(Write(1), RegisterRet::WriteOk),
            Call(Read, RegisterRet::Read(1))
        ]));
        // A read wholly after a write misses it.
        assert!(!linearizable(vec![
            Call(Write(1), RegisterRet::WriteOk),
            Call(Read, RegisterRet::Read(0))
        ]));
        assert!(linearizable(vec![
            Call(Write(1), RegisterRet::WriteOk),
            Call(Cas(1, 2), RegisterRet::Cas(true)),
            Call(Cas(1, 3), RegisterRet::Cas(false)),
            Call(Read, RegisterRet::Read(2)),
        ]));
        assert!(!linearizable(vec![Call(Cas(1, 2), RegisterRet::Cas(true))]));
    }

    #[test]
    fn concurrency_allows_either_order() {
        // Two reads during a write may see before and after it.
        assert!(linearizable(vec![
            Start(Write(1)),
            Call(Read, RegisterRet::Read(0)),
            Call(Read, RegisterRet::Read(1)),
            Done(0, Some(RegisterRet::WriteOk)),
        ]));
        // But never after, then before.
        assert!(!linearizable(vec![
            Start(Write(1)),
            Call(Read, RegisterRet::Read(1)),
            Call(Read, RegisterRet::Read(0)),
            Done(0, Some(RegisterRet::WriteOk)),
        ]));
    }

    #[test]
    fn an_unknown_outcome_may_or_may_not_have_happened() {
        let read = |v| {
            vec![
                Start(Write(7)),
                Done(0, None),
                Call(Read, RegisterRet::Read(v)),
            ]
        };
        assert!(linearizable(read(0)));
        assert!(linearizable(read(7)));
        assert!(!linearizable(read(3)));
    }

    #[test]
    fn a_counter_catches_an_add_applied_twice() {
        let h: History<Counter> = History::new();
        let (a, b) = (h.invoke(CounterOp::Add(1)), h.invoke(CounterOp::Add(1)));
        h.ok(a, CounterRet::AddOk);
        h.ok(b, CounterRet::AddOk);
        let read = h.invoke(CounterOp::Read);
        h.ok(read, CounterRet::Read(2));
        assert!(check_linearizable(&h).is_ok());
        let read = h.invoke(CounterOp::Read);
        h.ok(read, CounterRet::Read(3));
        assert!(check_linearizable(&h).is_err());
    }
}
