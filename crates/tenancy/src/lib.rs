//! The tenancy directory (edge spec §3.3): one entity per principal, recording
//! which entities that principal owns so the edge can list them.
//!
//! The entity layer knows only opaque names. A [`Directory`] is keyed by
//! principal id, and its journal holds each owned [`EntityName`] with a display
//! label. Its commands are [`Record`], [`Forget`], and [`ListByType`].
//!
//! It is an index, not an authorization boundary: it never reaches into the
//! entities it names, and a reference to it is an in-cluster capability, not a
//! tenant credential. The label is the caller's. It must not mirror the named
//! entity's live state, which would drift from it.

use std::collections::BTreeMap;
use std::marker::PhantomData;

use actor_core::Manifest;
use actor_core::Message;
use entity::Entity;
use entity::EntityCtx;
use entity::EntityHandler;
use entity::EntityName;
use entity::EntityRegistry;
use entity::EntitySystem;
use serde::Deserialize;
use serde::Serialize;

/// A principal's directory, generic over the system that hosts it.
pub struct Directory<S>(PhantomData<fn() -> S>);

// Not derived: a derive would demand `S: Default`.
impl<S> Default for Directory<S> {
    fn default() -> Self {
        Directory(PhantomData)
    }
}

/// The directory's state: each owned name and its label.
#[derive(Default, Clone, Debug, Serialize, Deserialize)]
pub struct Ownership(BTreeMap<EntityName, String>);

/// The directory's journal record.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Change {
    /// The principal owns this name under this label.
    Put(EntityName, String),
    /// The principal no longer owns this name.
    Forgotten(EntityName),
}

impl<S: EntitySystem> Entity for Directory<S> {
    type System = S;
    type State = Ownership;
    type Event = Change;
    type Facets = ();
    const ENTITY_TYPE: &'static str = "tenancy.Directory";

    fn apply(state: &mut Ownership, event: &Change) {
        match event {
            Change::Put(name, label) => {
                state.0.insert(name.clone(), label.clone());
            }
            Change::Forgotten(name) => {
                state.0.remove(name);
            }
        }
    }

    fn register(r: &mut EntityRegistry<Self>) {
        r.accept::<Record>();
        r.accept::<Forget>();
        r.accept::<ListByType>();
    }
}

/// Record that the principal owns `name` under `label`, or relabel a name it
/// already owns. Recording a held name under the same label commits nothing.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Record {
    pub name: EntityName,
    pub label: String,
}
impl Message for Record {
    type Reply = Recorded;
    const MANIFEST: Manifest = Manifest::new("tenancy.Record");
}

/// What a [`Record`] did. Only `Unchanged` commits nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Recorded {
    Created,
    Updated,
    Unchanged,
}

/// Drop `name` from the index, replying whether it was held. Forgetting an
/// absent name commits nothing. The entity the name addresses is untouched.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Forget {
    pub name: EntityName,
}
impl Message for Forget {
    type Reply = bool;
    const MANIFEST: Manifest = Manifest::new("tenancy.Forget");
}

/// The principal's entries of one entity type, in key order. Commits nothing.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ListByType {
    pub entity_type: String,
}
impl Message for ListByType {
    type Reply = Vec<Entry>;
    const MANIFEST: Manifest = Manifest::new("tenancy.ListByType");
}

/// One owned entity and its label.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub name: EntityName,
    pub label: String,
}

impl<S: EntitySystem> EntityHandler<Record> for Directory<S> {
    async fn handle(
        &self,
        state: &Ownership,
        msg: Record,
        _: &EntityCtx<Self>,
    ) -> (Vec<Change>, Recorded) {
        let outcome = match state.0.get(&msg.name) {
            None => Recorded::Created,
            Some(label) if *label != msg.label => Recorded::Updated,
            Some(_) => return (Vec::new(), Recorded::Unchanged),
        };
        (vec![Change::Put(msg.name, msg.label)], outcome)
    }
}

impl<S: EntitySystem> EntityHandler<Forget> for Directory<S> {
    async fn handle(
        &self,
        state: &Ownership,
        msg: Forget,
        _: &EntityCtx<Self>,
    ) -> (Vec<Change>, bool) {
        if state.0.contains_key(&msg.name) {
            (vec![Change::Forgotten(msg.name)], true)
        } else {
            (Vec::new(), false)
        }
    }
}

impl<S: EntitySystem> EntityHandler<ListByType> for Directory<S> {
    async fn handle(
        &self,
        state: &Ownership,
        msg: ListByType,
        _: &EntityCtx<Self>,
    ) -> (Vec<Change>, Vec<Entry>) {
        // A principal owns few entities, so a scan is enough.
        let entries = state
            .0
            .iter()
            .filter(|(name, _)| name.entity_type() == msg.entity_type)
            .map(|(name, label)| Entry {
                name: name.clone(),
                label: label.clone(),
            })
            .collect();
        (Vec::new(), entries)
    }
}
