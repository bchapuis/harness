//! The container mechanism (machine-host §3.1, §2): OCI
//! containers driven through the `docker` CLI. The guest shares the host's
//! kernel, so this is what a host without `/dev/kvm` runs.
//!
//! [`ContainerHost::start_container`] runs whatever image the caller
//! describes, for the agent sandbox's `Native` tier. [`MachineHost::start`]
//! holds a block image: a privileged runner image (`guest/machine-runner`)
//! loop-mounts the image and chroots into it, so the guest's writes land in
//! that file.
//!
//! Either way the workspace is shared (machine-host §3.3): the daemon binds
//! the host's directory into the container, and the runner binds it on into
//! the chroot.
//!
//! The host cannot dial a socket the guest creates, so a channel is a
//! `docker exec` relaying through `socat`, past the same handshake as vsock:
//! one `machine-guest` binary serves either mechanism.

use std::path::Path;
use std::pin::Pin;
use std::process::Output;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use tokio::io::AsyncRead;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWrite;
use tokio::io::ReadBuf;
use tokio::process::Child;
use tokio::process::ChildStderr;
use tokio::process::ChildStdin;
use tokio::process::ChildStdout;
use tokio::process::Command;

use crate::BoxFuture;
use crate::Duplex;
use crate::Grade;
use crate::HostError;
use crate::LiveMachine;
use crate::MachineHost;
use crate::MachineName;
use crate::MachineSpec;
use crate::Mount;
use crate::WORKSPACE;

/// Where the runner binds the guest's sockets, one per port. The runner reads
/// this, [`GUEST_IMAGE`], and [`GUEST_WORKSPACE`] from its environment
/// (`MACHINE_SOCK_DIR`, `MACHINE_IMAGE`, `MACHINE_WORKSPACE`).
const SOCKET_DIR: &str = "/run/guest";

/// Where the runner finds the guest's block image.
const GUEST_IMAGE: &str = "/machine/image.img";

/// Where the runner finds the host's workspace directory, which it binds at
/// [`WORKSPACE`] of the guest's root.
const GUEST_WORKSPACE: &str = "/machine/workspace";

/// What the host keeps of each output stream of one CLI invocation, a command
/// in a container included. The rest is read and dropped, so a command that
/// prints without end costs no memory.
const KEPT_BYTES: u64 = 256 * 1024;

/// The first wait before a removal is tried again, doubled up to the second.
const REMOVE_RETRY: Duration = Duration::from_millis(100);
const REMOVE_RETRY_MAX: Duration = Duration::from_secs(5);

/// A node's container mechanism.
#[derive(Clone, Debug)]
pub struct ContainerHost {
    cli: String,
    prefix: String,
    runner_image: String,
}

impl ContainerHost {
    /// `cli` is `docker` or a CLI taking the same commands; `prefix` names
    /// this consumer's containers apart from another's.
    pub fn new(cli: impl Into<String>, prefix: impl Into<String>) -> ContainerHost {
        ContainerHost {
            cli: cli.into(),
            prefix: prefix.into(),
            runner_image: String::new(),
        }
    }

    /// The image [`MachineHost::start`] holds block images with, built by
    /// `guest/machine-runner/build.sh` for the architecture of the guests'
    /// images.
    pub fn runner_image(mut self, image: impl Into<String>) -> ContainerHost {
        self.runner_image = image.into();
        self
    }

    fn container_name(&self, name: &MachineName) -> String {
        format!("{}-{}", self.prefix, name.as_str())
    }

    /// Remove `name`'s container if there is one. It resolves once the
    /// container is gone, however often that takes asking.
    /// [`stop_by_name`](MachineHost::stop_by_name) asks once, and can fail.
    pub async fn stop_container(&self, name: &MachineName) {
        let name = self.container_name(name);
        until_gone(|| remove(&self.cli, &name)).await;
    }

    /// Pull `image` unless the daemon already holds it, so that no start
    /// waits on a pull.
    pub async fn ensure_image(&self, image: &str) -> Result<(), HostError> {
        if run(&self.cli, &["image", "inspect", image])
            .await?
            .status
            .success()
        {
            return Ok(());
        }
        let output = run(&self.cli, &["pull", image]).await?;
        if !output.status.success() {
            return Err(classify(&output, &format!("pull {image}")));
        }
        Ok(())
    }

    /// Run a container, replacing any earlier one of the same name.
    pub async fn start_container(&self, spec: ContainerSpec) -> Result<LiveContainer, HostError> {
        let name = self.container_name(&spec.name);
        remove(&self.cli, &name).await?;
        let output = run(&self.cli, &spec.run_args(&name)).await?;
        if !output.status.success() {
            return Err(classify(&output, &format!("run {}", spec.image)));
        }
        let container = LiveContainer {
            cli: self.cli.clone(),
            name,
            stopped: AtomicBool::new(false),
        };
        // A runner whose mount or chroot failed exits moments after a
        // successful `run`: watch for it for 1.5 s.
        for _ in 0..6 {
            if container.running().await {
                return Ok(container);
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
        let said = container.console_tail().await;
        container.remove().await?;
        Err(HostError::Gone(format!(
            "container {} exited during start: {said}",
            container.name
        )))
    }
}

impl MachineHost for ContainerHost {
    fn grade(&self) -> Grade {
        Grade::SharedKernel
    }

    fn start(
        &self,
        spec: MachineSpec,
    ) -> BoxFuture<'static, Result<Arc<dyn LiveMachine>, HostError>> {
        let host = self.clone();
        Box::pin(async move {
            if host.runner_image.is_empty() {
                return Err(HostError::Mechanism(
                    "no runner image configured".to_string(),
                ));
            }
            if spec.tap.is_some() {
                return Err(HostError::Mechanism(
                    "a container cannot take a host tap".to_string(),
                ));
            }
            // Absolute: docker reads a relative bind source as a volume name.
            let image = spec.image.canonicalize().map_err(|e| {
                HostError::Mechanism(format!("machine image {}: {e}", spec.image.display()))
            })?;
            let workspace = spec.workspace.canonicalize().map_err(|e| {
                HostError::Mechanism(format!("workspace {}: {e}", spec.workspace.display()))
            })?;
            // `--privileged` is what the runner's `losetup` and `mount` cost.
            let container = ContainerSpec::image(spec.name, &host.runner_image)
                .option(&["--privileged"])
                .option(&["--cpus", &spec.vcpus.max(1).to_string()])
                .option(&["--memory", &format!("{}m", spec.memory_mib.max(64))])
                .option(&["-e", &format!("MACHINE_IMAGE={GUEST_IMAGE}")])
                .option(&["-e", &format!("MACHINE_SOCK_DIR={SOCKET_DIR}")])
                .option(&["-e", &format!("MACHINE_WORKSPACE={GUEST_WORKSPACE}")])
                .mount(image, GUEST_IMAGE, false)
                .mount(workspace, GUEST_WORKSPACE, false);
            Ok(Arc::new(host.start_container(container).await?) as Arc<dyn LiveMachine>)
        })
    }

    fn stop_by_name<'a>(&'a self, name: &'a MachineName) -> BoxFuture<'a, Result<(), HostError>> {
        Box::pin(async move { remove(&self.cli, &self.container_name(name)).await })
    }

    fn connect_by_name<'a>(
        &'a self,
        name: &'a MachineName,
        port: u32,
    ) -> BoxFuture<'a, Result<Box<dyn Duplex>, HostError>> {
        Box::pin(async move {
            let name = self.container_name(name);
            if !running(&self.cli, &name).await {
                return Err(HostError::Gone(format!("no container {name} on this node")));
            }
            connect(&self.cli, &name, port).await
        })
    }
}

/// One `docker run`: an image, with no network.
#[derive(Clone, Debug)]
pub struct ContainerSpec {
    name: MachineName,
    image: String,
    options: Vec<String>,
    /// What follows the image on the command line.
    args: Vec<String>,
}

impl ContainerSpec {
    pub fn image(name: MachineName, image: impl Into<String>) -> ContainerSpec {
        ContainerSpec {
            name,
            image: image.into(),
            options: Vec::new(),
            args: Vec::new(),
        }
    }

    fn option(mut self, option: &[&str]) -> ContainerSpec {
        self.options
            .extend(option.iter().map(|word| word.to_string()));
        self
    }

    pub fn mount(self, host: impl AsRef<Path>, guest: &str, read_only: bool) -> ContainerSpec {
        let mode = if read_only { ":ro" } else { "" };
        let host = host.as_ref().display();
        self.option(&["-v", &format!("{host}:{guest}{mode}")])
    }

    /// Share the host directory `dir` as the container's workspace (the
    /// mount, machine-host §3.3): bound at [`WORKSPACE`], where every process
    /// starts and which its environment names as home.
    pub fn workspace(self, dir: impl AsRef<Path>) -> ContainerSpec {
        self.mount(dir, WORKSPACE, false)
            .option(&["-w", WORKSPACE])
            .env("HOME", WORKSPACE)
    }

    /// One variable of the environment every process in the container starts
    /// with, an `exec` included.
    pub fn env(self, name: &str, value: &str) -> ContainerSpec {
        self.option(&["-e", &format!("{name}={value}")])
    }

    /// `uid:gid`. Without it, files the guest writes into a mount are
    /// root-owned on Linux.
    pub fn user(self, user: impl AsRef<str>) -> ContainerSpec {
        self.option(&["--user", user.as_ref()])
    }

    /// Drop every capability the engine grants by default, and let no program
    /// gain one, as a set-user-id program would. A container that starts as
    /// root otherwise makes device nodes, and changes the owner of any file in
    /// a mount.
    pub fn unprivileged(self) -> ContainerSpec {
        self.option(&["--cap-drop", "ALL"])
            .option(&["--security-opt", "no-new-privileges"])
    }

    pub fn pids_limit(self, limit: u32) -> ContainerSpec {
        self.option(&["--pids-limit", &limit.to_string()])
    }

    /// Bound the container's memory at `mib`, swap included: a bound a
    /// node can count on (agent-sandbox §4.3).
    pub fn memory_mib(self, mib: u32) -> ContainerSpec {
        let bound = format!("{mib}m");
        self.option(&["--memory", &bound])
            .option(&["--memory-swap", &bound])
    }

    /// Replace the image's entrypoint, with `args` after it.
    pub fn entrypoint(
        mut self,
        entrypoint: &str,
        args: impl IntoIterator<Item = String>,
    ) -> ContainerSpec {
        self.args = args.into_iter().collect();
        self.option(&["--entrypoint", entrypoint])
    }

    fn run_args(&self, name: &str) -> Vec<String> {
        let mut args = ["run", "-d", "--name", name, "--network", "none"]
            .map(String::from)
            .to_vec();
        args.extend(self.options.iter().cloned());
        args.push(self.image.clone());
        args.extend(self.args.iter().cloned());
        args
    }
}

/// One live container.
pub struct LiveContainer {
    cli: String,
    name: String,
    /// Set once the container is known to be gone, so that neither `Drop` nor
    /// a second `stop` removes a later container of the same name.
    stopped: AtomicBool,
}

impl LiveContainer {
    /// Run a command in the container, and keep the first 256 KiB of each of
    /// its output streams. A nonzero exit is `Ok`, the command's outcome; only
    /// the container being gone is an error. The daemon tells the two apart,
    /// not what was printed, which the command chooses.
    pub async fn exec(&self, argv: &[&str]) -> Result<Output, HostError> {
        let output = run(&self.cli, &[&["exec", &self.name][..], argv].concat()).await?;
        if !output.status.success() && !self.running().await {
            let said = String::from_utf8_lossy(&output.stderr);
            let said = said.trim();
            return Err(HostError::Gone(format!("container {}: {said}", self.name)));
        }
        Ok(output)
    }

    /// Remove the container, once: an error when it may still run.
    async fn remove(&self) -> Result<(), HostError> {
        if !self.stopped.load(Ordering::SeqCst) {
            remove(&self.cli, &self.name).await?;
            self.stopped.store(true, Ordering::SeqCst);
        }
        Ok(())
    }

    pub async fn running(&self) -> bool {
        running(&self.cli, &self.name).await
    }
}

impl Drop for LiveContainer {
    /// A dropped machine leaves no container running. Not awaited: the next
    /// start removes one that never went.
    fn drop(&mut self) {
        if !self.stopped.swap(true, Ordering::SeqCst) {
            #[allow(clippy::disallowed_methods)]
            let _ = std::process::Command::new(&self.cli)
                .args(["rm", "-f", &self.name])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn();
        }
    }
}

impl LiveMachine for LiveContainer {
    fn alive(&self) -> BoxFuture<'_, bool> {
        Box::pin(self.running())
    }

    fn connect(&self, port: u32) -> BoxFuture<'_, Result<Box<dyn Duplex>, HostError>> {
        Box::pin(connect(&self.cli, &self.name, port))
    }

    fn mount(&self) -> Mount {
        Mount::Shared
    }

    /// The seam gives `stop` no way to fail, and its caller goes on to use the
    /// directory the container writes (machine-host §3.3). So it asks again
    /// until the container is gone. A caller that gives up leaves the removal
    /// to `Drop`.
    fn stop(&self) -> BoxFuture<'_, ()> {
        Box::pin(until_gone(|| self.remove()))
    }

    fn console_tail(&self) -> BoxFuture<'_, String> {
        Box::pin(async move {
            let Ok(output) = run(&self.cli, &["logs", "--tail", "10", &self.name]).await else {
                return String::new();
            };
            let text = [output.stdout, output.stderr].concat();
            // One line: this lands inside another error message.
            let text = String::from_utf8_lossy(&text);
            text.split_whitespace().collect::<Vec<_>>().join(" ")
        })
    }
}

/// Open a channel to the guest's listener for `port`.
async fn connect(cli: &str, name: &str, port: u32) -> Result<Box<dyn Duplex>, HostError> {
    let socket = format!("UNIX-CONNECT:{SOCKET_DIR}/{port}.sock");
    #[allow(clippy::disallowed_methods)]
    let mut child = Command::new(cli)
        .args(["exec", "-i", name, "socat", "-", &socket])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|e| HostError::Mechanism(format!("container {name}: exec relay: {e}")))?;
    let mut channel = ExecChannel {
        stdin: child.stdin.take().expect("piped stdin"),
        stdout: child.stdout.take().expect("piped stdout"),
        stderr: child.stderr.take().expect("piped stderr"),
        _child: child,
    };
    let Err(e) = machine_proto::aio::dial(&mut channel, port).await else {
        return Ok(Box::new(channel));
    };
    // The relay could not reach the socket: no guest serves, so the machine is
    // as good as gone. The relay's stderr says why; it is exiting, so the read
    // ends, and the cap bounds one that does not.
    let mut said = Vec::new();
    let _ = (&mut channel.stderr).take(512).read_to_end(&mut said).await;
    let said = String::from_utf8_lossy(&said);
    Err(HostError::Gone(
        format!(
            "container {name}: guest on port {port}: {e} {}",
            said.trim()
        )
        .trim_end()
        .to_string(),
    ))
}

/// One channel: the stdio of a relaying `docker exec`, killed when the
/// channel drops.
struct ExecChannel {
    _child: Child,
    stdin: ChildStdin,
    stdout: ChildStdout,
    /// Piped so the relay's complaints reach the error, not the host's stderr.
    stderr: ChildStderr,
}

impl AsyncRead for ExecChannel {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stdout).poll_read(cx, buf)
    }
}

impl AsyncWrite for ExecChannel {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.stdin).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stdin).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stdin).poll_shutdown(cx)
    }
}

/// Repeat `remove` until it succeeds.
async fn until_gone<F>(remove: impl Fn() -> F)
where
    F: Future<Output = Result<(), HostError>>,
{
    let mut wait = REMOVE_RETRY;
    while remove().await.is_err() {
        tokio::time::sleep(wait).await;
        wait = (wait * 2).min(REMOVE_RETRY_MAX);
    }
}

/// Remove the container `name`, by `rm -f` and not `stop`: the guest's root is
/// discarded with it, and its workspace is the host's own directory. One that is already absent is a success.
async fn remove(cli: &str, name: &str) -> Result<(), HostError> {
    let output = run(cli, &["rm", "-f", name]).await?;
    let said = String::from_utf8_lossy(&output.stderr);
    // Some versions of the CLI fail for an absent container, others do not.
    if output.status.success() || said.to_lowercase().contains("no such container") {
        return Ok(());
    }
    Err(HostError::Mechanism(format!("rm {name}: {}", said.trim())))
}

async fn running(cli: &str, name: &str) -> bool {
    run(cli, &["inspect", "-f", "{{.State.Running}}", name])
        .await
        .is_ok_and(|output| String::from_utf8_lossy(&output.stdout).trim() == "true")
}

/// One CLI invocation to its end, killed if the caller abandons it, and the
/// first [`KEPT_BYTES`] of each output stream.
async fn run(cli: &str, args: &[impl AsRef<std::ffi::OsStr>]) -> Result<Output, HostError> {
    let failed = |e| HostError::Mechanism(format!("spawn {cli}: {e}"));
    #[allow(clippy::disallowed_methods)]
    let mut child = Command::new(cli)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(failed)?;
    let stdout = child.stdout.take().expect("piped stdout");
    let stderr = child.stderr.take().expect("piped stderr");
    let (stdout, stderr) = tokio::try_join!(keep(stdout), keep(stderr)).map_err(failed)?;
    Ok(Output {
        status: child.wait().await.map_err(failed)?,
        stdout,
        stderr,
    })
}

/// The first [`KEPT_BYTES`] of `stream`, read to its end so that its writer
/// never blocks.
async fn keep(mut stream: impl AsyncRead + Unpin) -> std::io::Result<Vec<u8>> {
    let mut kept = Vec::new();
    (&mut stream)
        .take(KEPT_BYTES)
        .read_to_end(&mut kept)
        .await?;
    tokio::io::copy(&mut stream, &mut tokio::io::sink()).await?;
    Ok(kept)
}

fn classify(output: &Output, what: &str) -> HostError {
    let stderr = String::from_utf8_lossy(&output.stderr);
    let message = match stderr.trim() {
        "" => format!("{what}: exit {}", output.status),
        said => format!("{what}: {said}"),
    };
    if daemon_error(output.status.code(), &stderr) {
        HostError::Gone(message)
    } else {
        HostError::Mechanism(message)
    }
}

/// Whether the CLI's own failure to start or pull is the daemon's answer. Never
/// asked of an `exec`, whose stderr is the command's.
fn daemon_error(code: Option<i32>, stderr: &str) -> bool {
    const DAEMON: [&str; 2] = [
        "Error response from daemon:",
        "Cannot connect to the Docker daemon",
    ];
    DAEMON.iter().any(|said| stderr.starts_with(said))
        || matches!(code, Some(125..=127))
            && (DAEMON.iter().any(|said| stderr.contains(said))
                || stderr.contains("No such container")
                || stderr.contains("is not running"))
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::os::unix::fs::PermissionsExt;

    /// A `docker` that records its calls in `calls`, runs an `exec` on this
    /// host, and does what the test gives it for an `rm`.
    struct FakeDocker(tempfile::TempDir);

    impl FakeDocker {
        fn new(rm: &str) -> FakeDocker {
            let dir = tempfile::tempdir().expect("tempdir");
            let script = format!(
                "#!/bin/sh\ncd \"$(dirname \"$0\")\"\necho \"$*\" >> calls\n\
                 case \"$1\" in\n  inspect) echo true ;;\n\
                 exec) shift 2; exec \"$@\" ;;\n  rm) {rm} ;;\nesac\n"
            );
            std::fs::write(dir.path().join("docker"), script).expect("script");
            let mode = std::fs::Permissions::from_mode(0o755);
            std::fs::set_permissions(dir.path().join("docker"), mode).expect("chmod");
            FakeDocker(dir)
        }

        fn container(&self) -> LiveContainer {
            LiveContainer {
                cli: self.0.path().join("docker").display().to_string(),
                name: "c".to_string(),
                stopped: AtomicBool::new(false),
            }
        }

        fn removals(&self) -> usize {
            let calls = std::fs::read_to_string(self.0.path().join("calls")).unwrap_or_default();
            calls.lines().filter(|call| *call == "rm -f c").count()
        }
    }

    /// machine-host §3.3: a `stop` that resolved while the container ran would
    /// let its caller use a directory the container still writes.
    #[tokio::test]
    async fn a_stop_resolves_only_once_the_container_is_gone() {
        let docker = FakeDocker::new(
            "if [ ! -e third ]; then [ -e second ] && touch third; touch second; \
             echo 'Error response from daemon: cannot kill container' >&2; exit 1; fi",
        );
        let container = docker.container();
        assert!(container.remove().await.is_err(), "one try can fail");
        container.stop().await;
        assert_eq!(docker.removals(), 3, "asked until it succeeded");

        container.stop().await;
        drop(container);
        assert_eq!(docker.removals(), 3, "a later container keeps its name");
    }

    /// A `stop` its caller gave up on has confirmed nothing, so the drop still
    /// removes the container.
    #[tokio::test]
    async fn a_cancelled_stop_leaves_the_removal_to_the_drop() {
        let docker = FakeDocker::new("[ -e second ] || { touch second; exec sleep 60; }");
        let container = docker.container();
        let second = docker.0.path().join("second");
        tokio::select! {
            () = container.stop() => panic!("the first removal hangs"),
            () = async {
                while !second.exists() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            } => {}
        }
        assert_eq!(docker.removals(), 1);
        drop(container);
        let removed = async {
            while docker.removals() < 2 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        let removed = tokio::time::timeout(Duration::from_secs(10), removed).await;
        removed.expect("the drop removes it");
    }

    /// What a command prints is its own: it neither passes for the daemon's
    /// word nor grows the host.
    #[tokio::test]
    async fn a_command_cannot_pass_for_a_lost_container_or_fill_the_host() {
        let docker = FakeDocker::new("true");
        let container = docker.container();
        let forged = "echo 'Error response from daemon: No such container: c' >&2; exit 1";
        let output = container.exec(&["/bin/sh", "-c", forged]).await;
        assert_eq!(output.expect("an outcome").status.code(), Some(1));

        let print = "head -c 4194304 /dev/zero; echo end >&2";
        let output = container.exec(&["/bin/sh", "-c", print]).await;
        let output = output.expect("an outcome");
        assert_eq!(output.stdout.len() as u64, KEPT_BYTES);
        assert_eq!(output.stderr, b"end\n");
        container.stop().await;
    }

    #[test]
    fn a_daemon_error_is_the_container_being_gone() {
        assert!(daemon_error(
            Some(1),
            "Error response from daemon: No such container: x"
        ));
        assert!(daemon_error(Some(126), "No such container: x"));
        assert!(!daemon_error(Some(125), "cp: cannot stat 'x'"));
        assert!(!daemon_error(Some(1), "make: *** No targets."));
    }

    #[test]
    fn a_spec_becomes_one_docker_run_named_for_its_node_and_machine() {
        let host = ContainerHost::new("docker", "machine");
        let name = MachineName::on_node("n1", "abc");
        assert_eq!(host.container_name(&name), "machine-n1-abc");
        assert_ne!(
            host.container_name(&name),
            host.container_name(&MachineName::on_node("n2", "abc"))
        );
        assert_eq!(
            host.container_name(&MachineName::unscoped("a b/c:d.e_f-g")),
            "machine-a_b_c_d.e_f-g",
            "a name fits a path and a container name"
        );

        let spec = ContainerSpec::image(name, "img")
            .unprivileged()
            .user("1000:1000")
            .pids_limit(512)
            .memory_mib(512)
            .mount("/h", "/g", true)
            .workspace("/workspace")
            .env("K", "v")
            .entrypoint("sleep", ["9".to_string()]);
        assert_eq!(
            spec.run_args("c").join(" "),
            "run -d --name c --network none --cap-drop ALL \
             --security-opt no-new-privileges --user 1000:1000 --pids-limit 512 \
             --memory 512m --memory-swap 512m -v /h:/g:ro -v /workspace:/workspace -w /workspace -e HOME=/workspace -e K=v \
             --entrypoint sleep img 9"
        );
    }
}
