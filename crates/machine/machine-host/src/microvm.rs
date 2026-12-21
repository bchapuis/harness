//! The Firecracker mechanism (machine-host §3.1, agent-sandbox §5).
//!
//! [`MicroVm`] is one VMM process and its control directory, which holds the
//! boot document, the API and vsock sockets, the console log, and a PID file.
//! The process is spawned `kill_on_drop`; the PID file lets the next launch
//! kill the one leak that leaves, a VM whose host process was killed.
//! [`MicroVmHost`] wraps it as a [`MachineHost`]. The module builds everywhere;
//! a launch without Linux and `/dev/kvm` fails as an ordinary error.

use std::io::ErrorKind;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use serde_json::json;

use crate::BoxFuture;
use crate::Duplex;
use crate::Grade;
use crate::HostError;
use crate::LiveMachine;
use crate::MachineHost;
use crate::MachineName;
use crate::MachineSpec;
use crate::Mount;
use crate::PROBE_TIMEOUT;
use crate::Tap;

/// What one boot needs: one writable root drive, a vsock device, and at most
/// one network device.
#[derive(Clone, Debug)]
pub struct BootConfig {
    /// The `firecracker` executable.
    pub binary: PathBuf,
    /// An uncompressed kernel image.
    pub kernel: PathBuf,
    pub boot_args: String,
    /// The image the VM runs on in place, its first drive.
    pub image: PathBuf,
    pub vcpus: u32,
    pub memory_mib: u32,
    pub tap: Option<Tap>,
}

impl BootConfig {
    /// One vCPU, 128 MiB, no network device.
    pub fn new(
        binary: impl Into<PathBuf>,
        kernel: impl Into<PathBuf>,
        boot_args: impl Into<String>,
        image: impl Into<PathBuf>,
    ) -> BootConfig {
        BootConfig {
            binary: binary.into(),
            kernel: kernel.into(),
            boot_args: boot_args.into(),
            image: image.into(),
            vcpus: 1,
            memory_mib: 128,
            tap: None,
        }
    }
}

fn host(e: impl std::fmt::Display) -> HostError {
    HostError::Mechanism(format!("microvm: {e}"))
}

/// A VM's control directory: `<temp>/<prefix>-<key>`. Under the OS temp
/// directory because a Unix socket path is limited to about 100 bytes, and
/// stable per VM so a launch finds the previous one's debris.
pub fn control_path(prefix: &str, key: &str) -> PathBuf {
    std::env::temp_dir().join(format!("{prefix}-{key}"))
}

/// Empty the [`control_path`] directory for a launch. The previous VM is
/// killed first: its PID file is inside.
pub async fn control_dir(prefix: &str, key: &str) -> Result<PathBuf, HostError> {
    let dir = control_path(prefix, key);
    kill_stale_vm(&dir);
    let _ = tokio::fs::remove_dir_all(&dir).await;
    tokio::fs::create_dir_all(&dir)
        .await
        .map_err(|e| host(format!("control dir {}: {e}", dir.display())))?;
    Ok(dir)
}

/// The `--config-file` document Firecracker boots from.
pub fn config_json(config: &BootConfig, control: &Path) -> Value {
    let mut boot_args = config.boot_args.clone();
    let mut document = json!({
        "drives": [{
            "drive_id": "root",
            "path_on_host": config.image.display().to_string(),
            "is_root_device": true,
            "is_read_only": false,
        }],
        "machine-config": {
            "vcpu_count": config.vcpus,
            "mem_size_mib": config.memory_mib,
            "smt": false,
        },
        "vsock": {
            "guest_cid": 3,
            "uds_path": control.join("v.sock").display().to_string(),
        },
    });
    if let Some(tap) = &config.tap {
        boot_args = format!("{boot_args} {}", tap.boot_arg);
        document["network-interfaces"] = json!([{
            "iface_id": "eth0",
            "host_dev_name": tap.device,
            "guest_mac": tap.guest_mac,
        }]);
    }
    document["boot-source"] = json!({
        "kernel_image_path": config.kernel.display().to_string(),
        "boot_args": boot_args,
    });
    document
}

/// One VMM process and its control directory.
pub struct MicroVm {
    child: tokio::process::Child,
    control: PathBuf,
}

impl MicroVm {
    /// Spawn Firecracker against `control`, an existing directory. The VM is
    /// still booting when this returns.
    pub async fn start(config: &BootConfig, control: &Path) -> Result<MicroVm, HostError> {
        kill_stale_vm(control);
        let config_path = control.join("config.json");
        tokio::fs::write(&config_path, config_json(config, control).to_string())
            .await
            .map_err(|e| host(format!("launch: config: {e}")))?;
        let console = std::fs::File::create(control.join("console.log"))
            .and_then(|out| Ok((out.try_clone()?, out)))
            .map_err(|e| host(format!("launch: console log: {e}")))?;
        let child = tokio::process::Command::new(&config.binary)
            .arg("--api-sock")
            .arg(control.join("api.sock"))
            .arg("--config-file")
            .arg(&config_path)
            .stdin(std::process::Stdio::null())
            .stdout(console.0)
            .stderr(console.1)
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| host(format!("launch: spawn {}: {e}", config.binary.display())))?;
        if let Some(pid) = child.id() {
            let _ = std::fs::write(control.join("fc.pid"), pid.to_string());
        }
        Ok(MicroVm {
            child,
            control: control.to_path_buf(),
        })
    }

    /// The host-side socket [`connect`] dials.
    pub fn vsock_path(&self) -> PathBuf {
        self.control.join("v.sock")
    }

    /// Poll `probe` until it reports the machine ready. A VMM that exits, or a
    /// `timeout` that passes (which kills the VMM), fails with the console
    /// tail. A probe that does not end is given up and sent again.
    pub async fn wait_ready<F, Fut>(
        &mut self,
        timeout: Duration,
        poll: Duration,
        mut probe: F,
    ) -> Result<(), HostError>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = bool>,
    {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if let Some(status) = self.try_exited() {
                return Err(HostError::Gone(format!(
                    "firecracker exited during boot ({status}): {}",
                    console_tail(&self.control)
                )));
            }
            let now = tokio::time::Instant::now();
            let bound = deadline.min(now + PROBE_TIMEOUT);
            if tokio::time::timeout_at(bound, probe()).await == Ok(true) {
                return Ok(());
            }
            if tokio::time::Instant::now() >= deadline {
                let _ = self.child.start_kill();
                return Err(host(format!(
                    "guest not ready within {timeout:?}: {}",
                    console_tail(&self.control)
                )));
            }
            tokio::time::sleep(poll).await;
        }
    }

    /// The VMM's exit status, if it exited.
    pub fn try_exited(&mut self) -> Option<std::process::ExitStatus> {
        self.child.try_wait().ok().flatten()
    }

    /// Kill the VMM and reap it.
    pub async fn stop(&mut self) {
        let _ = self.child.start_kill();
        let _ = self.child.wait().await;
    }
}

/// The last 2 KiB of `control/console.log`.
fn console_tail(control: &Path) -> String {
    let bytes = std::fs::read(control.join("console.log")).unwrap_or_default();
    String::from_utf8_lossy(&bytes[bytes.len().saturating_sub(2048)..]).into_owned()
}

/// The PID of the VM a killed host process left running over `control`. The
/// PID file names the candidate, and its `/proc` command line must name this
/// control directory: a recycled PID belongs to someone else. Without `/proc`
/// there is no Firecracker either.
fn stale_vm(control: &Path) -> Option<u32> {
    let pid = std::fs::read_to_string(control.join("fc.pid")).ok()?;
    let pid = pid.trim().parse::<u32>().ok()?;
    let cmdline = std::fs::read(format!("/proc/{pid}/cmdline")).ok()?;
    let control = control.display().to_string();
    cmdline
        .windows(control.len())
        .any(|window| window == control.as_bytes())
        .then_some(pid)
}

/// Kill the VM a killed host process left running, if one is.
fn kill_stale_vm(control: &Path) {
    if let Some(pid) = stale_vm(control) {
        let _ = std::process::Command::new("kill")
            .args(["-9", &pid.to_string()])
            .status();
    }
}

/// Stop the VM a killed host process left running over `control`, and remove
/// the directory once the VM is gone.
async fn stop_stale_vm(control: &Path) -> Result<(), HostError> {
    kill_stale_vm(control);
    // A killed process takes a moment to end.
    for _ in 0..50 {
        if stale_vm(control).is_none() {
            let _ = tokio::fs::remove_dir_all(control).await;
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Err(host(format!(
        "the VM of {} outlived its kill",
        control.display()
    )))
}

/// A node's Firecracker mechanism: the assets every machine boots with.
#[derive(Clone, Debug)]
pub struct MicroVmHost {
    binary: PathBuf,
    kernel: PathBuf,
    boot_args: String,
    prefix: String,
}

impl MicroVmHost {
    /// `prefix` keeps this consumer's control directories apart from
    /// another's ([`control_path`]).
    pub fn new(
        binary: impl Into<PathBuf>,
        kernel: impl Into<PathBuf>,
        boot_args: impl Into<String>,
        prefix: impl Into<String>,
    ) -> MicroVmHost {
        MicroVmHost {
            binary: binary.into(),
            kernel: kernel.into(),
            boot_args: boot_args.into(),
            prefix: prefix.into(),
        }
    }
}

impl MachineHost for MicroVmHost {
    fn grade(&self) -> Grade {
        Grade::Hardware
    }

    fn accepts_tap(&self) -> bool {
        true
    }

    fn start(
        &self,
        spec: MachineSpec,
    ) -> BoxFuture<'static, Result<Arc<dyn LiveMachine>, HostError>> {
        let mut config = BootConfig::new(&self.binary, &self.kernel, &self.boot_args, &spec.image);
        config.vcpus = spec.vcpus.max(1) as u32;
        config.memory_mib = spec.memory_mib;
        config.tap = spec.tap;
        // `spec.workspace` reaches the guest as a copy ([`Mount::Copied`]),
        // which the caller moves once the guest serves.
        let (prefix, key) = (self.prefix.clone(), spec.name);
        Box::pin(async move {
            let control = control_dir(&prefix, key.as_str()).await?;
            let vm = MicroVm::start(&config, &control).await?;
            Ok(Arc::new(LiveMicroVm {
                vm: tokio::sync::Mutex::new(vm),
                control,
            }) as Arc<dyn LiveMachine>)
        })
    }

    fn stop_by_name<'a>(&'a self, name: &'a MachineName) -> BoxFuture<'a, Result<(), HostError>> {
        Box::pin(async move { stop_stale_vm(&control_path(&self.prefix, name.as_str())).await })
    }

    fn connect_by_name<'a>(
        &'a self,
        name: &'a MachineName,
        port: u32,
    ) -> BoxFuture<'a, Result<Box<dyn Duplex>, HostError>> {
        Box::pin(connect_port(
            control_path(&self.prefix, name.as_str()),
            port,
        ))
    }
}

/// One live microVM.
struct LiveMicroVm {
    /// One lifecycle call at a time.
    vm: tokio::sync::Mutex<MicroVm>,
    /// Held beside the lock: a channel opens, and the console reads, while a
    /// lifecycle call holds it.
    control: PathBuf,
}

impl LiveMachine for LiveMicroVm {
    fn alive(&self) -> BoxFuture<'_, bool> {
        Box::pin(async move { self.vm.lock().await.try_exited().is_none() })
    }

    fn connect(&self, port: u32) -> BoxFuture<'_, Result<Box<dyn Duplex>, HostError>> {
        Box::pin(connect_port(self.control.clone(), port))
    }

    /// Firecracker shares no filesystem with its host.
    fn mount(&self) -> Mount {
        Mount::Copied
    }

    fn stop(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move { self.vm.lock().await.stop().await })
    }

    fn console_tail(&self) -> BoxFuture<'_, String> {
        Box::pin(async move { console_tail(&self.control) })
    }
}

/// Connect to guest listener `port` through Firecracker's host-side Unix
/// socket `uds`, with the handshake its muxer answers
/// ([`machine_proto::aio::dial`]). What the stream then carries is the
/// protocol of whichever guest listens (`machine_proto`).
pub async fn connect(uds: &Path, port: u32) -> std::io::Result<tokio::net::UnixStream> {
    let mut stream = tokio::net::UnixStream::connect(uds).await?;
    machine_proto::aio::dial(&mut stream, port).await?;
    Ok(stream)
}

/// Connect to listener `port` of the machine whose control directory is
/// `control`. A socket that is missing or refuses is a machine that is gone.
async fn connect_port(control: PathBuf, port: u32) -> Result<Box<dyn Duplex>, HostError> {
    let socket = control.join("v.sock");
    match connect(&socket, port).await {
        Ok(stream) => Ok(Box::new(stream)),
        Err(e) => {
            let message = format!("vsock {} port {port}: {e}", socket.display());
            Err(match e.kind() {
                ErrorKind::NotFound | ErrorKind::ConnectionRefused => HostError::Gone(message),
                _ => HostError::Mechanism(message),
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_config_document_is_the_shape_firecracker_boots_from() {
        let mut config = BootConfig::new("/bin/fc", "/k/vmlinux", "root=/dev/vda", "/ctl/r.ext4");
        config.vcpus = 2;
        let document = config_json(&config, Path::new("/ctl"));
        assert_eq!(document["boot-source"]["kernel_image_path"], "/k/vmlinux");
        assert_eq!(document["boot-source"]["boot_args"], "root=/dev/vda");
        assert_eq!(document["drives"][0]["path_on_host"], "/ctl/r.ext4");
        assert_eq!(document["drives"][0]["is_root_device"], true);
        assert_eq!(document["machine-config"]["vcpu_count"], 2);
        assert_eq!(document["vsock"]["uds_path"], "/ctl/v.sock");
        assert!(document.get("network-interfaces").is_none());

        config.tap = Some(Tap {
            device: "hm-1234".into(),
            guest_mac: "02:00:ac:10:00:02".into(),
            boot_arg: "ip=10.0.0.2".into(),
        });
        let document = config_json(&config, Path::new("/ctl"));
        let nic = &document["network-interfaces"][0];
        assert_eq!(nic["host_dev_name"], "hm-1234");
        assert_eq!(nic["guest_mac"], "02:00:ac:10:00:02");
        assert_eq!(
            document["boot-source"]["boot_args"],
            "root=/dev/vda ip=10.0.0.2"
        );
    }

    /// A VMM that boots nothing and stays up, over `control`.
    #[cfg(unix)]
    async fn idle_vm(control: &Path) -> MicroVm {
        use std::os::unix::fs::PermissionsExt;

        let vmm = control.join("vmm");
        // A builtin waits, so the shell and its command line stay.
        std::fs::write(&vmm, "#!/bin/sh\nsleep 20 & wait\n").expect("write");
        std::fs::set_permissions(&vmm, std::fs::Permissions::from_mode(0o755)).expect("chmod");
        let config = BootConfig::new(&vmm, "/k", "", "/i");
        MicroVm::start(&config, control).await.expect("spawn")
    }

    /// Needs `/proc`, as Firecracker does.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_vm_whose_host_was_killed_is_stopped_by_its_name() {
        let scratch = tempfile::tempdir().expect("tempdir");
        let control = scratch.path().join("control");
        std::fs::create_dir(&control).expect("mkdir");
        let mut vm = idle_vm(&control).await;
        assert!(stale_vm(&control).is_some());
        // Reaped as `init` reaps an orphan, or the kill leaves a zombie.
        let (stopped, _) = tokio::join!(stop_stale_vm(&control), vm.child.wait());
        stopped.expect("stopped");
        assert!(!control.exists());
        stop_stale_vm(&control).await.expect("one that is absent");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_probe_that_never_answers_ends_the_boot_at_its_timeout() {
        let control = tempfile::tempdir().expect("tempdir");
        let mut vm = idle_vm(control.path()).await;

        let (timeout, poll) = (Duration::from_millis(100), Duration::from_millis(10));
        let waiting = vm.wait_ready(timeout, poll, std::future::pending::<bool>);
        let waited = tokio::time::timeout(Duration::from_secs(5), waiting).await;
        let failed = waited.expect("the wait has a bound").expect_err("silent");
        assert!(failed.to_string().contains("not ready"), "{failed}");
        vm.stop().await;
    }
}
