//! The copy behind a [`Mount::Copied`] workspace (machine-host §3.3): a tar
//! through the guest agent's `WsPush` and `WsPull` channels (§3.2). Under
//! [`Mount::Shared`] both calls return at once, so a consumer calls them
//! whatever its mechanism.
//!
//! Neither call is bounded in time: the agent is the guest's code, and the
//! caller sets the bound (§3.2).

use std::path::Path;

use cap_std::fs::Dir;
use machine_proto::AGENT_PORT;
use machine_proto::aio;

use crate::GuestError;
use crate::MachineGuest;
use crate::Mount;
use crate::ws_sync;

/// Make the guest's workspace hold what `dir` holds.
pub async fn push(guest: &dyn MachineGuest, dir: &Path) -> Result<(), GuestError> {
    if guest.mount() == Mount::Shared {
        return Ok(());
    }
    let handle = Dir::open_ambient_dir(dir, cap_std::ambient_authority()).map_err(pushing)?;
    let tar = ws_sync::tar_workspace(&handle).map_err(pushing)?;
    let agent = guest.connect(AGENT_PORT).await?;
    aio::ws_push(agent, &tar).await.map_err(pushing)
}

/// Make `dir` hold what the guest's workspace holds. `dir` is touched only
/// once the whole tar has arrived, so a failure leaves it as it was.
pub async fn pull(guest: &dyn MachineGuest, dir: &Path) -> Result<(), GuestError> {
    if guest.mount() == Mount::Shared {
        return Ok(());
    }
    let agent = guest.connect(AGENT_PORT).await?;
    let tar = aio::ws_pull(agent).await.map_err(pulling)?;
    ws_sync::restore_workspace(dir, &tar).map_err(pulling)
}

fn pushing(e: impl std::fmt::Display) -> GuestError {
    GuestError::Host(format!("workspace push: {e}"))
}

fn pulling(e: impl std::fmt::Display) -> GuestError {
    GuestError::Host(format!("workspace pull: {e}"))
}
