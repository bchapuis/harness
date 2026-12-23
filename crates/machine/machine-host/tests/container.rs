//! The container mechanism against a real daemon. The image is pulled on the
//! first run. The tests that need a daemon skip without one, or when the image
//! cannot be pulled, unless `E2E_REQUIRE` is set, which makes that a failure.

use std::net::Ipv4Addr;

use machine_host::HostError;
use machine_host::LiveMachine;
use machine_host::MachineHost;
use machine_host::MachineName;
use machine_host::MachineSpec;
use machine_host::Network;
use machine_host::container::ContainerHost;
use machine_host::container::ContainerSpec;

const IMAGE: &str = "alpine:3.20";

/// Whether `docker <args>` succeeds, its output discarded.
async fn docker_succeeds(args: &[&str]) -> bool {
    #[allow(clippy::disallowed_methods)]
    let status = tokio::process::Command::new("docker")
        .args(args)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .await;
    status.is_ok_and(|status| status.success())
}

/// The host, or `None` to skip.
async fn docker() -> Option<ContainerHost> {
    let ready = docker_succeeds(&["version"]).await
        && (docker_succeeds(&["image", "inspect", IMAGE]).await
            || docker_succeeds(&["pull", "-q", IMAGE]).await);
    if !ready {
        let reason = format!("no docker daemon, or {IMAGE} cannot be pulled");
        assert!(
            std::env::var_os("E2E_REQUIRE").is_none(),
            "E2E_REQUIRE is set but {reason}"
        );
        eprintln!("skipping: {reason}");
        return None;
    }
    Some(ContainerHost::new("docker", "machine-host-test"))
}

/// A container that stays up until removed.
fn idle(name: &str) -> ContainerSpec {
    ContainerSpec::image(MachineName::unscoped(name), IMAGE)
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

    // A bare image ships no `machine-guest`, so nothing binds the port's socket.
    assert!(gone(container.connect(62).await.map(drop)));
    // Removed from under the guest, as an operator's `docker rm -f` would.
    machine_host::stop_until_gone(&host, &MachineName::unscoped("gone")).await;
    assert!(gone(container.exec(&["true"]).await.map(drop)));
}

#[tokio::test]
async fn a_container_left_by_another_process_is_stopped_by_its_name() {
    let Some(host) = docker().await else { return };
    let left = host.start_container(idle("left")).await.expect("start");
    let beside = host.start_container(idle("left-2")).await.expect("start");

    // As a restarted node would: from the name, with no hold on the machine.
    let name = MachineName::unscoped("left");
    host.stop_by_name(&name).await.expect("stopped");
    assert!(!left.running().await);
    assert!(beside.running().await, "only the one named");
    host.stop_by_name(&name).await.expect("one that is absent");
    beside.stop().await;

    // A daemon that cannot be asked has not stopped anything.
    let unreachable = ContainerHost::new("/nonexistent/docker", "machine-host-test");
    assert!(unreachable.stop_by_name(&name).await.is_err());
}

#[tokio::test]
async fn a_network_is_refused_not_ignored() {
    let host = ContainerHost::new("docker", "machine-host-test").runner_image("unused:1");
    let started = host
        .start(MachineSpec {
            name: MachineName::on_node("n1", "network"),
            image: "/nonexistent.img".into(),
            workspace: "/nonexistent".into(),
            vcpus: 1,
            memory_mib: 64,
            network: Some(Network {
                host_device: "tap0".to_string(),
                guest_mac: "02:00:00:00:00:01".to_string(),
                guest: Ipv4Addr::new(172, 31, 0, 2),
                gateway: Ipv4Addr::new(172, 31, 0, 1),
                prefix: 30,
            }),
        })
        .await;
    assert!(matches!(started, Err(HostError::Mechanism(e)) if e.contains("network")));
}
