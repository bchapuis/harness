//! The crate-root example's `Account` on the clustered `SimNode`, shared by the
//! cluster suites.

use actor_core::Manifest;
use actor_core::Message;
use actor_simulation::SimNode;
use entity::Entity;
use entity::EntityCtx;
use entity::EntityHandler;
use serde::Deserialize;
use serde::Serialize;

#[derive(Default)]
pub struct Account;

#[derive(Default, Serialize, Deserialize)]
pub struct Balance {
    pub cents: i64,
}

#[derive(Serialize, Deserialize)]
pub enum Ledger {
    Deposited(u64),
    Withdrew(u64),
}

/// An application error: it lives inside `M::Reply`, never in `EntityError` (§4.2).
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Overdraft;

impl Entity for Account {
    type System = SimNode;
    type State = Balance;
    type Event = Ledger;
    type Facets = ();
    const ENTITY_TYPE: &'static str = "bank.Account";

    fn apply(state: &mut Balance, event: &Ledger) {
        match event {
            Ledger::Deposited(n) => state.cents += *n as i64,
            Ledger::Withdrew(n) => state.cents -= *n as i64,
        }
    }

    fn register(r: &mut entity::EntityRegistry<Self>) {
        r.accept::<Deposit>();
        r.accept::<Withdraw>();
        r.accept::<ReadBalance>();
    }
}

/// Replies with the post-command balance.
#[derive(Clone, Serialize, Deserialize)]
pub struct Deposit {
    pub cents: u64,
}
impl Message for Deposit {
    type Reply = i64;
    const MANIFEST: Manifest = Manifest::new("bank.Deposit");
}
impl EntityHandler<Deposit> for Account {
    async fn handle(
        &self,
        state: &Balance,
        msg: Deposit,
        _ctx: &EntityCtx<Self>,
    ) -> (Vec<Ledger>, i64) {
        let cents = state.cents + msg.cents as i64;
        (vec![Ledger::Deposited(msg.cents)], cents)
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Withdraw {
    pub cents: u64,
}
impl Message for Withdraw {
    type Reply = Result<i64, Overdraft>;
    const MANIFEST: Manifest = Manifest::new("bank.Withdraw");
}
impl EntityHandler<Withdraw> for Account {
    async fn handle(
        &self,
        state: &Balance,
        msg: Withdraw,
        _ctx: &EntityCtx<Self>,
    ) -> (Vec<Ledger>, Result<i64, Overdraft>) {
        if (state.cents as u64) < msg.cents {
            return (vec![], Err(Overdraft));
        }
        let cents = state.cents - msg.cents as i64;
        (vec![Ledger::Withdrew(msg.cents)], Ok(cents))
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct ReadBalance;
impl Message for ReadBalance {
    type Reply = i64;
    const MANIFEST: Manifest = Manifest::new("bank.ReadBalance");
}
impl EntityHandler<ReadBalance> for Account {
    async fn handle(
        &self,
        state: &Balance,
        _msg: ReadBalance,
        _ctx: &EntityCtx<Self>,
    ) -> (Vec<Ledger>, i64) {
        (vec![], state.cents)
    }
}
