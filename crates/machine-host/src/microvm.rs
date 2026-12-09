//! The Firecracker mechanism (machine spec §3.2, sandbox spec §5).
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
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::UnixStream;

use crate::BoxFuture;
use crate::Duplex;
use crate::GuestError;
use crate::GuestKey;
use crate::GuestSpec;
use crate::MachineGuest;
use crate::MachineHost;
use crate::MachineIsolation;
use crate::Tap;

/// What one boot needs: one writable root drive, a vsock device, and at most
/// one network device.
#[derive(Clone, Debug)]
pub struct VmConfig {
    /// The `firecracker` executable.
    pub binary: PathBuf,
    /// An uncompressed kernel image.
    pub kernel: PathBuf,
    pub boot_args: String,
    pub rootfs: PathBuf,
    pub vcpus: u32,
    pub mem_mib: u32,
    pub tap: Option<Tap>,
}

impl VmConfig {
    /// One vCPU, 128 MiB, no network device.
    pub fn rooted(
        binary: impl Into<PathBuf>,
        kernel: impl Into<PathBuf>,
        boot_args: impl Into<String>,
        rootfs: impl Into<PathBuf>,
    ) -> VmConfig {
        VmConfig {
            binary: binary.into(),
            kernel: kernel.into(),
            boot_args: boot_args.into(),
            rootfs: rootfs.into(),
            vcpus: 1,
            mem_mib: 128,
            tap: None,
        }
    }
}

fn host(e: impl std::fmt::Display) -> GuestError {
    GuestError::Host(format!("microvm: {e}"))
}

/// A VM's control directory: `<temp>/<prefix>-<key>`. Under the OS temp
/// directory because a Unix socket path is limited to about 100 bytes, and
/// stable per VM so a launch finds the previous one's debris.
pub fn control_path(prefix: &str, key: &str) -> PathBuf {
    std::env::temp_dir().join(format!("{prefix}-{key}"))
}

/// Empty the [`control_path`] directory for a launch. The previous VM is
/// killed first: its PID file is inside.
pub async fn control_dir(prefix: &str, key: &str) -> Result<PathBuf, GuestError> {
    let dir = control_path(prefix, key);
    kill_stale_vm(&dir);
    let _ = tokio::fs::remove_dir_all(&dir).await;
    tokio::fs::create_dir_all(&dir)
        .await
        .map_err(|e| host(format!("control dir {}: {e}", dir.display())))?;
    Ok(dir)
}

/// The `--config-file` document Firecracker boots from.
pub fn config_json(config: &VmConfig, control: &Path) -> Value {
    let mut boot_args = config.boot_args.clone();
    let mut document = json!({
        "drives": [{
            "drive_id": "rootfs",
            "path_on_host": config.rootfs.display().to_string(),
            "is_root_device": true,
            "is_read_only": false,
        }],
        "machine-config": {
            "vcpu_count": config.vcpus,
            "mem_size_mib": config.mem_mib,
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
    pub async fn launch(config: &VmConfig, control: &Path) -> Result<MicroVm, GuestError> {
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

    /// The host-side socket [`crate::vsock::connect`] dials.
    pub fn vsock_path(&self) -> PathBuf {
        self.control.join("v.sock")
    }

    /// Poll `probe` until it reports the guest ready. A VMM that exits, or a
    /// `timeout` that passes (which kills the VMM), fails with the console
    /// tail.
    pub async fn wait_ready<F, Fut>(
        &mut self,
        timeout: Duration,
        poll: Duration,
        mut probe: F,
    ) -> Result<(), GuestError>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = bool>,
    {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if let Some(status) = self.try_exited() {
                return Err(GuestError::Gone(format!(
                    "firecracker exited during boot ({status}): {}",
                    console_tail(&self.control)
                )));
            }
            if probe().await {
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

    /// Stop the vCPUs: the guest writes nothing more to its drive. The guest's
    /// page cache is not flushed.
    pub async fn pause(&self) -> Result<(), GuestError> {
        self.patch_state("Paused").await
    }

    pub async fn resume(&self) -> Result<(), GuestError> {
        self.patch_state("Resumed").await
    }

    /// `PATCH /vm` on the API socket.
    async fn patch_state(&self, state: &str) -> Result<(), GuestError> {
        let fail = |e: String| host(format!("patch vm state: {e}"));
        let mut stream = UnixStream::connect(self.control.join("api.sock"))
            .await
            .map_err(|e| fail(format!("api socket: {e}")))?;
        let body = format!("{{\"state\":\"{state}\"}}");
        let request = format!(
            "PATCH /vm HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\n\r\n{body}",
            body.len()
        );
        stream
            .write_all(request.as_bytes())
            .await
            .map_err(|e| fail(e.to_string()))?;
        // The status line is the whole answer: `204 No Content`.
        let mut line = Vec::new();
        while line.len() <= 256 {
            match stream.read_u8().await.map_err(|e| fail(e.to_string()))? {
                b'\n' => break,
                byte => line.push(byte),
            }
        }
        let status = String::from_utf8_lossy(&line);
        if status.contains("204") {
            Ok(())
        } else {
            Err(fail(format!("unexpected response: {}", status.trim())))
        }
    }

    /// Kill the VMM and reap it.
    pub async fn kill(&mut self) {
        let _ = self.child.start_kill();
        let _ = self.child.wait().await;
    }
}

/// The last 2 KiB of `control/console.log`.
fn console_tail(control: &Path) -> String {
    let bytes = std::fs::read(control.join("console.log")).unwrap_or_default();
    String::from_utf8_lossy(&bytes[bytes.len().saturating_sub(2048)..]).into_owned()
}

/// Kill the VM a killed host process left running. The PID file names the
/// candidate, and its `/proc` command line must name this control directory:
/// a recycled PID belongs to someone else. Without `/proc` there is no
/// Firecracker either.
fn kill_stale_vm(control: &Path) {
    let Some(pid) = std::fs::read_to_string(control.join("fc.pid"))
        .ok()
        .and_then(|pid| pid.trim().parse::<u32>().ok())
    else {
        return;
    };
    let Ok(cmdline) = std::fs::read(format!("/proc/{pid}/cmdline")) else {
        return;
    };
    let control = control.display().to_string();
    if cmdline
        .windows(control.len())
        .any(|window| window == control.as_bytes())
    {
        let _ = std::process::Command::new("kill")
            .args(["-9", &pid.to_string()])
            .status();
    }
}

/// A node's Firecracker mechanism: the assets every guest boots with.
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
    fn isolation(&self) -> MachineIsolation {
        MachineIsolation::MicroVm
    }

    fn accepts_tap(&self) -> bool {
        true
    }

    fn start(
        &self,
        spec: GuestSpec,
    ) -> BoxFuture<'static, Result<Arc<dyn MachineGuest>, GuestError>> {
        let mut config = VmConfig::rooted(&self.binary, &self.kernel, &self.boot_args, &spec.disk);
        config.vcpus = spec.vcpus.max(1) as u32;
        config.mem_mib = spec.mem_mib;
        config.tap = spec.tap;
        let (prefix, key) = (self.prefix.clone(), spec.key.slug());
        Box::pin(async move {
            let control = control_dir(&prefix, &key).await?;
            let vm = MicroVm::launch(&config, &control).await?;
            Ok(Arc::new(MicroVmGuest {
                vm: tokio::sync::Mutex::new(vm),
                control,
            }) as Arc<dyn MachineGuest>)
        })
    }

    fn connect_by_key<'a>(
        &'a self,
        key: &'a GuestKey,
        port: u32,
    ) -> BoxFuture<'a, Result<Box<dyn Duplex>, GuestError>> {
        Box::pin(dial(control_path(&self.prefix, &key.slug()), port))
    }
}

/// One live microVM.
pub struct MicroVmGuest {
    /// One lifecycle call at a time.
    vm: tokio::sync::Mutex<MicroVm>,
    /// Held beside the lock: a channel opens, and the console reads, while a
    /// lifecycle call holds it.
    control: PathBuf,
}

impl MachineGuest for MicroVmGuest {
    fn alive(&self) -> BoxFuture<'_, bool> {
        Box::pin(async move { self.vm.lock().await.try_exited().is_none() })
    }

    fn connect(&self, port: u32) -> BoxFuture<'_, Result<Box<dyn Duplex>, GuestError>> {
        Box::pin(dial(self.control.clone(), port))
    }

    fn pause(&self) -> BoxFuture<'_, Result<(), GuestError>> {
        Box::pin(async move { self.vm.lock().await.pause().await })
    }

    fn resume(&self) -> BoxFuture<'_, Result<(), GuestError>> {
        Box::pin(async move { self.vm.lock().await.resume().await })
    }

    fn stop(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move { self.vm.lock().await.kill().await })
    }

    fn console_tail(&self) -> BoxFuture<'_, String> {
        Box::pin(async move { console_tail(&self.control) })
    }
}

/// Connect to listener `port` of the guest whose control directory is
/// `control`. A socket that is missing or refuses is a guest that is gone.
async fn dial(control: PathBuf, port: u32) -> Result<Box<dyn Duplex>, GuestError> {
    let socket = control.join("v.sock");
    match crate::vsock::connect(&socket, port).await {
        Ok(stream) => Ok(Box::new(stream)),
        Err(e) => {
            let message = format!("vsock {} port {port}: {e}", socket.display());
            Err(match e.kind() {
                ErrorKind::NotFound | ErrorKind::ConnectionRefused => GuestError::Gone(message),
                _ => GuestError::Host(message),
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_config_document_is_the_shape_firecracker_boots_from() {
        let mut config = VmConfig::rooted("/bin/fc", "/k/vmlinux", "root=/dev/vda", "/ctl/r.ext4");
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
}
