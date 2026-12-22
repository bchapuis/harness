//! The Firecracker mechanism (machine-host §3.1, agent-sandbox §5).
//!
//! [`MicroVm`] is one VMM process and its control directory, which holds the
//! boot document, the API and vsock sockets, and a PID file. What the process
//! prints goes to a console log there, which is cut back as it grows.
//! The process is spawned `kill_on_drop`; the PID file lets the next launch
//! kill the one leak that leaves, a VM whose host process was killed.
//! [`MicroVmHost`] wraps it as a [`MachineHost`]. The module builds everywhere;
//! a launch without Linux and `/dev/kvm` fails as an ordinary error.

use std::io::ErrorKind;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::time::Duration;

use serde_json::Value;
use serde_json::json;
use tokio::io::AsyncRead;
use tokio::io::AsyncReadExt;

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

/// How much of a console's end an error quotes.
const CONSOLE_BYTES: usize = 2048;

/// The size at which `console.log` starts again from the console's end.
const CONSOLE_LOG_BYTES: usize = 1024 * 1024;

/// How long a reader waits for the last of a VMM's output.
const CONSOLE_DRAIN: Duration = Duration::from_millis(500);

/// The end of what a VMM printed, the guest's console included. The guest
/// chooses how much that is, so what is kept has a bound, on disk too.
#[derive(Clone)]
struct Console(Arc<Mutex<Printed>>);

struct Printed {
    end: Vec<u8>,
    /// `console.log`, for whoever watches a live machine, and its size.
    log: std::fs::File,
    logged: usize,
    /// The outputs that have not ended.
    open: usize,
}

impl Printed {
    fn push(&mut self, bytes: &[u8]) {
        self.end.extend_from_slice(bytes);
        let surplus = self.end.len().saturating_sub(CONSOLE_BYTES);
        self.end.drain(..surplus);
        // The log is an aid: one that cannot be written costs nothing else.
        let mut bytes = bytes;
        if self.logged + bytes.len() > CONSOLE_LOG_BYTES {
            let _ = self.log.set_len(0);
            (self.logged, bytes) = (0, &self.end);
        }
        let _ = self.log.write_all(bytes);
        self.logged += bytes.len();
    }
}

impl Console {
    /// A console logged to `console.log` in `control`.
    fn new(control: &Path) -> std::io::Result<Console> {
        let path = control.join("console.log");
        let _ = std::fs::remove_file(&path);
        // Appending, so that a write after a cut lands at the start.
        let log = std::fs::File::options()
            .create(true)
            .append(true)
            .open(path)?;
        let (end, logged, open) = (Vec::new(), 0, 0);
        let printed = Printed {
            end,
            log,
            logged,
            open,
        };
        Ok(Console(Arc::new(Mutex::new(printed))))
    }

    /// Collect `output` until it ends.
    fn collect(&self, mut output: impl AsyncRead + Unpin + Send + 'static) {
        let console = self.clone();
        console.printed().open += 1;
        tokio::spawn(async move {
            let mut buf = [0; 4096];
            while let Ok(n @ 1..) = output.read(&mut buf).await {
                console.printed().push(&buf[..n]);
            }
            console.printed().open -= 1;
        });
    }

    /// What is kept once the output has ended, or once that takes too long.
    async fn tail(&self) -> String {
        let deadline = tokio::time::Instant::now() + CONSOLE_DRAIN;
        while self.printed().open > 0 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        String::from_utf8_lossy(&self.printed().end).into_owned()
    }

    fn printed(&self) -> MutexGuard<'_, Printed> {
        self.0.lock().expect("console")
    }
}

/// One VMM process and its control directory.
pub struct MicroVm {
    child: tokio::process::Child,
    console: Console,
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
        let console =
            Console::new(control).map_err(|e| host(format!("launch: console log: {e}")))?;
        let mut child = tokio::process::Command::new(&config.binary)
            .arg("--api-sock")
            .arg(control.join("api.sock"))
            .arg("--config-file")
            .arg(&config_path)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| host(format!("launch: spawn {}: {e}", config.binary.display())))?;
        if let Some(pid) = child.id() {
            let _ = std::fs::write(control.join("fc.pid"), pid.to_string());
        }
        console.collect(child.stdout.take().expect("piped"));
        console.collect(child.stderr.take().expect("piped"));
        Ok(MicroVm {
            child,
            console,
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
                    self.console.tail().await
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
                    self.console.tail().await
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
                console: vm.console.clone(),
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
    /// Held beside the lock, like the console: a channel opens, and the
    /// console reads, while a lifecycle call holds it.
    control: PathBuf,
    console: Console,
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
        Box::pin(self.console.tail())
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
        // A builtin waits, so the shell and its command line stay.
        scripted_vm(control, "sleep 20 & wait").await
    }

    /// A VMM that runs the shell's `script`.
    #[cfg(unix)]
    async fn scripted_vm(control: &Path, script: &str) -> MicroVm {
        use std::os::unix::fs::PermissionsExt;

        let vmm = control.join("vmm");
        std::fs::write(&vmm, format!("#!/bin/sh\n{script}\n")).expect("write");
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

    /// The guest decides how much its console prints.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_console_without_end_is_kept_to_a_bound() {
        let control = tempfile::tempdir().expect("tempdir");
        let script = "head -c 3000000 /dev/zero | tr '\\0' x; echo panic";
        let mut vm = scripted_vm(control.path(), script).await;
        vm.child.wait().await.expect("it ends");
        let tail = vm.console.tail().await;
        assert!(tail.len() <= CONSOLE_BYTES, "{} bytes", tail.len());
        assert!(tail.ends_with("xpanic\n"), "{tail}");
        let log = std::fs::read(control.path().join("console.log")).expect("log");
        assert!(log.len() <= CONSOLE_LOG_BYTES, "{} bytes", log.len());
        assert!(log.ends_with(b"xpanic\n"));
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
