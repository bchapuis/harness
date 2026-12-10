//! The container mechanism against a real daemon. The tests that need one
//! skip without it, or without the image (`docker pull alpine:3.20`).

use machine_host::HostError;
use machine_host::LiveMachine;
use machine_host::MachineHost;
use machine_host::MachineKey;
use machine_host::MachineSpec;
use machine_host::Tap;
use machine_host::container::ContainerHost;
use machine_host::container::ContainerSpec;

const IMAGE: &str = "alpine:3.20";

/// The host, or `None` to skip.
async fn docker() -> Option<ContainerHost> {
    #[allow(clippy::disallowed_methods)]
    let pulled = tokio::process::Command::new("docker")
        .args(["image", "inspect", IMAGE])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .await
        .is_ok_and(|status| status.success());
    if !pulled {
        eprintln!("skipping: no docker daemon, or {IMAGE} is not pulled");
    }
    pulled.then(|| ContainerHost::new("docker", "machine-host-test"))
}

/// A container that stays up until removed.
fn idle(name: &str) -> ContainerSpec {
    ContainerSpec::image(MachineKey::unscoped(name), IMAGE)
        .entrypoint("sleep", ["2147483647".to_string()])
}

#[tokio::test]
async fn a_container_execs_and_stops() {
    let Some(host) = docker().await else { return };
    let container = host.start_container(idle("exec")).await.expect("start");

    let output = container
        .exec(&["/bin/sh", "-c", "echo hello"])
        .await
        .expect("exec");
    assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "hello");
    let output = container
        .exec(&["/bin/sh", "-c", "exit 3"])
        .await
        .expect("an outcome");
    assert_eq!(output.status.code(), Some(3));

    container.stop().await;
    container.stop().await;
    assert!(!container.running().await);
}

#[tokio::test]
async fn an_absent_agent_or_container_is_gone() {
    let Some(host) = docker().await else { return };
    let gone = |outcome: Result<_, HostError>| matches!(outcome, Err(HostError::Gone(_)));
    let container = host.start_container(idle("gone")).await.expect("start");

    // A bare image ships no agent, so nothing binds the port's socket.
    assert!(gone(container.connect(62).await.map(drop)));
    assert!(gone(
        host.connect_by_key(&MachineKey::on_node("n9", "never-started"), 62)
            .await
            .map(drop)
    ));
    // Removed from under the guest, as an operator's `docker rm -f` would.
    host.remove(&MachineKey::unscoped("gone")).await;
    assert!(gone(container.exec(&["true"]).await.map(drop)));
}

#[tokio::test]
async fn a_tap_is_refused_not_ignored() {
    let host = ContainerHost::new("docker", "machine-host-test").with_runner_image("unused:1");
    let started = host
        .start(MachineSpec {
            key: MachineKey::on_node("n1", "tap"),
            disk: "/nonexistent.img".into(),
            workspace: "/nonexistent".into(),
            vcpus: 1,
            mem_mib: 64,
            tap: Some(Tap {
                device: "tap0".to_string(),
                guest_mac: "02:00:00:00:00:01".to_string(),
                boot_arg: "ip=off".to_string(),
            }),
        })
        .await;
    assert!(matches!(started, Err(HostError::Mechanism(e)) if e.contains("tap")));
}
