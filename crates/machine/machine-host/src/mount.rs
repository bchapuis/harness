//! The copy behind a [`Mount::Copied`] workspace (machine-host §3.3): a tar
//! through the guest's `WorkspacePush` and `WorkspacePull` channels (§3.2). Under
//! [`Mount::Shared`] both calls return at once, so a consumer calls them
//! whatever its mechanism.
//!
//! Neither call is bounded in time: `machine-guest` is the guest's code, and the
//! caller sets the bound (§3.2).

use std::path::Path;

use cap_std::fs::Dir;
use machine_proto::GUEST_PORT;
use machine_proto::aio;

use crate::HostError;
use crate::LiveMachine;
use crate::Mount;
use crate::workspace_sync;

/// Make the guest's workspace hold what `dir` holds.
pub async fn push(machine: &dyn LiveMachine, dir: &Path) -> Result<(), HostError> {
    if machine.mount() == Mount::Shared {
        return Ok(());
    }
    let handle = Dir::open_ambient_dir(dir, cap_std::ambient_authority()).map_err(pushing)?;
    let tar = workspace_sync::tar_workspace(&handle).map_err(pushing)?;
    let guest = machine.connect(GUEST_PORT).await?;
    aio::workspace_push(guest, &tar).await.map_err(pushing)
}

/// Make `dir` hold what the guest's workspace holds. `dir` is touched only
/// once the whole tar has arrived, so a failure leaves it as it was.
pub async fn pull(machine: &dyn LiveMachine, dir: &Path) -> Result<(), HostError> {
    if machine.mount() == Mount::Shared {
        return Ok(());
    }
    let guest = machine.connect(GUEST_PORT).await?;
    let tar = aio::workspace_pull(guest).await.map_err(pulling)?;
    workspace_sync::restore_workspace(dir, &tar).map_err(pulling)
}

fn pushing(e: impl std::fmt::Display) -> HostError {
    HostError::Mechanism(format!("workspace push: {e}"))
}

fn pulling(e: impl std::fmt::Display) -> HostError {
    HostError::Mechanism(format!("workspace pull: {e}"))
}
