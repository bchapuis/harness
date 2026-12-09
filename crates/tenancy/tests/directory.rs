//! The directory's contract (edge §3.3) on the single-node `Local` tier,
//! through the public `EntityRef` API.

use std::time::Duration;

use actor_core::LocalSystemBuilder;
use actor_simulation::Simulation;
use entity::EntityConfig;
use entity::EntityExt;
use entity::EntityName;
use tenancy::Directory;
use tenancy::Forget;
use tenancy::ListByType;
use tenancy::Record;
use tenancy::Recorded;

fn record(entity_type: &str, key: &str, label: &str) -> Record {
    Record {
        name: EntityName::new(entity_type, key),
        label: label.into(),
    }
}

fn list(entity_type: &str) -> ListByType {
    ListByType {
        entity_type: entity_type.into(),
    }
}

#[test]
fn records_lists_by_type_and_forgets() {
    let sim = Simulation::new(0);
    let system = LocalSystemBuilder::new(sim.clock(), sim.entropy(), sim.spawner()).build();
    let directories = system.entities::<Directory<_>>(EntityConfig::default());
    // One directory per principal: the principal id is the entity key.
    let dir = directories.entity("alice");

    sim.block_on(async move {
        let first = record("app.Session", "s/1", "first");
        assert_eq!(dir.ask(first.clone()).await.unwrap(), Recorded::Created);
        assert_eq!(dir.ask(first).await.unwrap(), Recorded::Unchanged);
        let renamed = record("app.Session", "s/1", "renamed");
        assert_eq!(dir.ask(renamed).await.unwrap(), Recorded::Updated);

        for other in [
            record("app.Session", "s/0", "zeroth"),
            record("app.Repo", "r/1", "a repo"),
        ] {
            dir.ask(other).await.unwrap();
        }

        // Only the named type, in key order, each with its label.
        let sessions = dir.ask(list("app.Session")).await.unwrap();
        let view: Vec<_> = sessions
            .iter()
            .map(|e| (e.name.key(), e.label.as_str()))
            .collect();
        assert_eq!(view, [("s/0", "zeroth"), ("s/1", "renamed")]);
        assert_eq!(dir.ask(list("app.Repo")).await.unwrap().len(), 1);
        assert!(dir.ask(list("app.Other")).await.unwrap().is_empty());

        // Forgetting replies whether the name was held.
        let name = EntityName::new("app.Session", "s/0");
        assert!(dir.ask(Forget { name: name.clone() }).await.unwrap());
        assert!(!dir.ask(Forget { name }).await.unwrap());
        assert_eq!(dir.ask(list("app.Session")).await.unwrap().len(), 1);
    });
}

#[test]
fn the_index_survives_hibernation() {
    let sim = Simulation::new(7);
    let system = LocalSystemBuilder::new(sim.clock(), sim.entropy(), sim.spawner()).build();
    let directories = system.entities::<Directory<_>>(EntityConfig {
        idle_after: Duration::from_millis(10),
        snapshot_every: 2,
        ..EntityConfig::default()
    });
    let dir = directories.entity("bob");

    sim.block_on(async move {
        for (key, label) in [("x", "one"), ("y", "two"), ("z", "three")] {
            dir.ask(record("app.Repo", key, label)).await.unwrap();
        }
    });
    // Past the idle window: the entity snapshots and stops.
    sim.run();

    // A fresh reference activates it again from the snapshot and the journal.
    let dir = directories.entity("bob");
    let repos = sim.block_on(async move { dir.ask(list("app.Repo")).await.unwrap() });
    let view: Vec<_> = repos
        .iter()
        .map(|e| (e.name.key(), e.label.as_str()))
        .collect();
    assert_eq!(view, [("x", "one"), ("y", "two"), ("z", "three")]);
}
