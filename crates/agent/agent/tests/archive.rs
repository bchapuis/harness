//! Archiving an agent (agent §4.5): it ends every turn that has not
//! ended, refuses new ones until it is unarchived, and keeps its records.

mod support;

use std::time::Duration;

use actor::ActorSystem;
use actor::Clock;
use agent::AgentId;
use agent::ArchiveError;
use agent::KindId;
use agent::PromptError;
use agent::RunError;
use agent::SubmitError;

use support::*;

const fn secs(n: u64) -> Duration {
    Duration::from_secs(n)
}

fn kinds() -> agent::Kinds {
    solo(worker().entity(idle(AWAKE)))
}

/// §4.5: an archived agent rejects a new turn as a value and still answers
/// an ended one and serves its records; an archive and an unarchive each
/// journal once however often they are asked; an unarchived agent runs again.
#[test]
fn an_archived_agent_refuses_new_turns_until_it_is_unarchived() {
    let records = scenario(83, |system| async move {
        let model = ScriptedModel::steps(vec![]);
        let agent_system = agent_system(&system, &kinds(), model, ScriptedSandboxes::echo());
        let agent = agent_system
            .agent(KindId::new("worker"), AgentId::new("s"))
            .unwrap();
        agent.prompt(turn("t-1", "one")).await.unwrap().unwrap();

        assert_eq!(agent.archive().await.unwrap(), Ok(()));
        assert_eq!(agent.archive().await.unwrap(), Ok(()));
        let refused = agent.prompt(turn("t-2", "two")).await;
        assert_eq!(refused, Err(PromptError::Rejected(SubmitError::Archived)));
        let first = agent.prompt(turn("t-1", "one")).await.unwrap().unwrap();
        assert_eq!(first.content(), "done");
        let archived = journal(&agent).await;
        assert_eq!(shape(&archived).last(), Some(&"archived"));

        assert_eq!(agent.unarchive().await.unwrap(), Ok(()));
        assert_eq!(agent.unarchive().await.unwrap(), Ok(()));
        let second = agent.prompt(turn("t-2", "two")).await.unwrap().unwrap();
        assert_eq!(second.content(), "done");
        journal(&agent).await
    });

    assert_eq!(
        shape(&records),
        [
            "created",
            "turn",
            "started",
            "model",
            "ended",
            "archived",
            "unarchived",
            "turn",
            "started",
            "model",
            "ended"
        ],
        "{records:#?}",
    );
}

/// §4.5, on a timeline of 60 s tool calls. t=0: turn A starts, and its call
/// opens the sandbox. t=1: B is accepted behind it. t=5: the archive ends A
/// and B `Canceled` in one batch with its own record, and the sandbox is
/// released at once, long before the agent would idle out.
#[test]
fn an_archive_ends_the_live_run_and_the_queue_and_releases_the_sandbox() {
    let sandboxes = ScriptedSandboxes::echo();
    let seen = sandboxes.clone();
    let records = scenario(89, |system| async move {
        let clock = system.clock().clone();
        let sandboxes = sandboxes.delay(clock.clone(), secs(60));
        let agent_system = agent_system(&system, &kinds(), one_call_per_turn(), sandboxes);
        let agent = agent_system
            .agent(KindId::new("worker"), AgentId::new("s"))
            .unwrap();

        let queued = async {
            clock.sleep(secs(1)).await;
            agent.prompt(turn("t-b", "b")).await
        };
        let archive = async {
            clock.sleep(secs(5)).await;
            assert_eq!(agent.archive().await.unwrap(), Ok(()));
            clock.sleep(secs(1)).await;
            assert_eq!((seen.seen().opened, seen.seen().released), (1, 1));
        };
        let (a, b, ()) = futures::join!(agent.prompt(turn("t-a", "a")), queued, archive);
        assert_eq!(a.unwrap(), Err(RunError::Canceled));
        assert_eq!(b.unwrap(), Err(RunError::Canceled));
        // The call the archive interrupted lands on an agent with no run.
        clock.sleep(secs(120)).await;
        journal(&agent).await
    });

    assert_eq!(
        shape(&records),
        [
            "created", "turn", "started", "model", "tier", "turn", "ended", "ended", "archived"
        ],
        "{records:#?}",
    );
}

/// §4.5: no turn created this agent, so there is nothing to archive, and
/// asking creates nothing.
#[test]
fn an_agent_no_turn_created_is_not_archived() {
    scenario(97, |system| async move {
        let model = ScriptedModel::steps(vec![]);
        let agent_system = agent_system(&system, &kinds(), model, ScriptedSandboxes::echo());
        let agent = agent_system
            .agent(KindId::new("worker"), AgentId::new("nobody"))
            .unwrap();
        assert_eq!(agent.archive().await.unwrap(), Err(ArchiveError::Absent));
        assert_eq!(agent.unarchive().await.unwrap(), Err(ArchiveError::Absent));
        assert!(journal(&agent).await.is_empty());
        agent.prompt(turn("t-1", "one")).await.unwrap().unwrap();
    });
}
