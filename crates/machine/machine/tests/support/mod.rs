//! The machine's invariant catalog, M1 to M6 (machine §9): each
//! invariant, and the tests that verify it. `catalog.rs` holds
//! it equal to the spec's table and its test names to real functions.

use actor_simulation::CatalogEntry;
use actor_simulation::Verify;

pub const M_CATALOG: &[CatalogEntry] = &[
    CatalogEntry {
        invariant: 1,
        spec: "machine §6, §7; entity-storage §5, entity-facets §5.1",
        property: "Single workspace, never forked: only the shard leader appends, term-fenced (E1), and each capture's delta is one batch (E19), so two activations never both commit workspace state",
        verify: &[Verify::TestFn(
            "the_machine_survives_the_attach_crash_partition_failover_reconnect_story, \
             machine_invariants_hold_under_the_cluster_sweep",
        )],
    },
    CatalogEntry {
        invariant: 2,
        spec: "machine §6, §7",
        property: "Lossless across idle hibernation: the final capture pulls the workspace before it stops the machine, and a persistent machine hibernates only once its directory is staged, so it re-activates with the workspace as the final capture pulled it; a final capture whose pull fails journals the loss; a cooperative handoff runs no capture of its own, so it is lossless only for a persistent machine already captured",
        verify: &[Verify::TestFn(
            "attach_capture_detach_hibernate_reattach_round_trips, \
             workspace_files_survive_boot_capture_and_hibernation, \
             a_failed_final_pull_is_journaled_and_the_machine_stops_and_hibernates, \
             a_home_over_the_bound_stays_on_its_node_until_it_fits",
        )],
    },
    CatalogEntry {
        invariant: 3,
        spec: "machine §6, §7",
        property: "Bounded crash window: on ungraceful node loss the workspace rewinds to the last durable capture, never a fork and never a torn tree; the window is the capture cadence, and every boot starts on a fresh copy of the base image",
        verify: &[Verify::TestFn(
            "the_machine_survives_the_attach_crash_partition_failover_reconnect_story, \
             machine_invariants_hold_under_the_cluster_sweep, \
             every_boot_starts_on_a_fresh_copy_of_the_base_image",
        )],
    },
    CatalogEntry {
        invariant: 4,
        spec: "machine §5.1",
        property: "Authenticated, attributable, isolated ingress: a session is bridged only on possession of a key the machine's journaled policy authorizes; each attachment and detachment is journaled with its principal; a bridged session reaches only its own machine's guest",
        verify: &[Verify::TestFn(
            "an_authorized_key_attaches_and_bridges_an_exec_channel, \
             an_unauthorized_key_is_rejected, \
             each_machine_draws_its_own_host_key_and_keeps_it_across_hibernation, \
             gateway_death_folds_detached_and_releases_the_pin, \
             a_gateway_lost_between_activations_is_detached_by_the_next",
        )],
    },
    CatalogEntry {
        invariant: 5,
        spec: "machine §6, §7",
        property: "A deposed activation self-fences within the lease: while attached it commits a fenced append at least once per lease interval, and failing that stops its machine and severs its attachments",
        verify: &[Verify::TestFn(
            "the_machine_survives_the_attach_crash_partition_failover_reconnect_story, \
             machine_invariants_hold_under_the_cluster_sweep",
        )],
    },
    CatalogEntry {
        invariant: 6,
        spec: "machine §5.2",
        property: "Policy-bound, attributable, isolated egress: a guest's outbound path is at most what its journaled policy grants, attributable per persistent machine, and can never reach another machine's guest, a sandbox environment, the host's services, or cluster-internal addresses",
        verify: &[Verify::TestFn(
            "every_forbidden_class_is_dropped_regardless_of_policy, \
             a_guest_reaches_no_address_of_its_node, a_guest_leaves_only_by_the_uplink, \
             the_ruleset_is_the_same_wherever_the_pool_lies, \
             open_policy_accepts_the_internet_after_the_drops, \
             allowlist_accepts_only_listed_destinations, none_policy_drops_all_egress, \
             the_masquerade_counter_attributes_flows_per_machine",
        )],
    },
];
