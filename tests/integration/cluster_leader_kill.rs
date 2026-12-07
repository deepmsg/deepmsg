//! The leader is **killed** while its log is moving, and the survivors have to
//! elect a new one in seconds rather than in the socket wait's 30 s bound.
//!
//! The 2026-12-07 cloud failover measured 31.5 s from kill to new leader. The
//! time was not election: `ConsensusModuleAgent::prepare_for_new_leadership`
//! closed the dead leader's log subscription and then waited for its local
//! sockets **before** it stopped the archive's recording — and that recording
//! shares the receive endpoint, so the wait could only end when the archive's
//! `auto_stop` happened to fire. When it did not, the wait burned its whole
//! 30 s bound (`records/20261207-173231-debug-failover`).
//!
//! This is the same shape locally: three members, each with its own archiving
//! media driver, the leader's driver killed outright (not asked to stop), and
//! the log moving right up to the kill.

use deepmsg_codec_cluster::event_code::EventCode;
use deepmsg_tests::cluster_harness::{
    ClientSide, ELECTION_CLOSED, Faults, MEMBER_COUNT, Node, NodeCounters, Ports, ROLE_LEADER,
    announce_skip, await_launched, connect_request, ingress_message, members, offer_message,
    wait_until,
};
use std::sync::mpsc;
use std::time::{Duration, Instant};

/// The driver's image liveness: the dead leader's publication has to be
/// declared unavailable promptly, as the deployment sets it (2 s there; this
/// case is on one machine and can move faster).
const DRIVER_PROPERTIES: &[&str] = &["-Daeron.image.liveness.timeout=500ms"];

/// The module's timers. The heartbeat timeout is what the survivors wait
/// before they start canvassing, so it is the dominant term of a *healthy*
/// failover; 2 s keeps the startup election comfortable on a machine that is
/// also running four drivers.
const MODULE_ARGUMENTS: &[&str] = &[
    "-Daeron.cluster.leader.heartbeat.timeout=2s",
    "-Daeron.cluster.leader.heartbeat.interval=100ms",
    "-Daeron.cluster.election.timeout=250ms",
    "-Daeron.cluster.election.status.interval=50ms",
    "-Daeron.archive.message.timeout=2s",
    "-Daeron.archive.message.retry.attempts=1",
];

/// The new leader must arrive well inside this; the pre-fix build took the
/// socket wait's full 30 s and the case's own 15 s search gives up first.
const FAILOVER_BUDGET: Duration = Duration::from_secs(10);

#[test]
fn the_survivors_elect_a_new_leader_when_the_leader_is_killed() {
    let ports = Ports::new();
    let member_string = members(&ports);
    let faults = Faults::default();
    let (launched_tx, launched_rx) = mpsc::channel();

    let mut nodes = Vec::new();
    for id in 0..MEMBER_COUNT {
        let Some(node) = Node::start_with_properties(
            id,
            &ports,
            &member_string,
            &faults,
            &launched_tx,
            None,
            DRIVER_PROPERTIES,
            MODULE_ARGUMENTS,
        ) else {
            announce_skip();
            return;
        };
        nodes.push(node);
    }
    await_launched(&faults, &launched_rx, MEMBER_COUNT);

    let counters: Vec<NodeCounters> = nodes
        .iter()
        .map(|node| NodeCounters::open(node.aeron_dir()))
        .collect();

    wait_until("every member's election to close", &faults, || {
        counters
            .iter()
            .all(|node| node.election_state() == Some(ELECTION_CLOSED))
    });

    let leader = counters
        .iter()
        .position(|node| node.role() == Some(ROLE_LEADER))
        .expect("a leader") as i32;
    let term = counters[leader as usize]
        .leadership_term_id()
        .expect("the leadership term");

    // Move the log right up to the kill. The followers' recordings trail the
    // leader's append by the commit position, which is the state the cloud
    // failure needed: a log image with unread frames when its publisher dies.
    let Some(mut client) = ClientSide::start(&ports, leader) else {
        announce_skip();
        return;
    };
    offer_message(
        &client,
        &faults,
        &connect_request(1, &client.egress_channel),
    );

    let mut open_event = None;
    wait_until("the session open event", &faults, || {
        for event in client.poll_events() {
            if event.correlation_id == 1 && event.code == EventCode::OK {
                open_event = Some(event);
            }
        }
        open_event.is_some()
    });
    let open_event = open_event.expect("the session opened");

    for index in 0..200_u16 {
        offer_message(
            &client,
            &faults,
            &ingress_message(
                open_event.leadership_term_id,
                open_event.cluster_session_id,
                &index.to_be_bytes(),
            ),
        );
    }
    std::thread::sleep(Duration::from_millis(200));
    client.poll_events();

    // ---- kill the leader: its driver, not a stop -------------------------
    // The killed member's module thread is detached and reports against a
    // dead driver on its way out; those are this case's own doing.
    faults.expect(&format!("node {leader}:"));
    let killed_at = Instant::now();
    nodes[leader as usize].kill();

    let deadline = killed_at + Duration::from_secs(15);
    let mut new_leader = None;
    while Instant::now() < deadline {
        faults.check();

        for id in 0..MEMBER_COUNT {
            if id == leader {
                continue;
            }
            let node = &counters[id as usize];
            if node.role() == Some(ROLE_LEADER)
                && node
                    .leadership_term_id()
                    .is_some_and(|candidate| candidate > term)
            {
                new_leader = Some(id);
                break;
            }
        }

        if new_leader.is_some() {
            break;
        }

        std::thread::sleep(Duration::from_millis(5));
    }

    let elapsed = killed_at.elapsed();
    let roles: Vec<_> = counters.iter().map(NodeCounters::role).collect();
    let terms: Vec<_> = counters
        .iter()
        .map(NodeCounters::leadership_term_id)
        .collect();
    let new_leader = new_leader.unwrap_or_else(|| {
        panic!(
            "no new leader within 15 s of the kill; roles={roles:?} terms={terms:?} \
             (the election sat in `prepare_for_new_leadership`)"
        )
    });

    assert!(
        elapsed < FAILOVER_BUDGET,
        "member {new_leader} became leader {elapsed:?} after the kill, over the \
         {FAILOVER_BUDGET:?} budget; roles={roles:?} terms={terms:?}"
    );

    // Teardown. The killed member has no thread left to join; `stop` on it is
    // a no-op by `is_stopped`.
    for (id, node) in nodes.iter_mut().enumerate() {
        if id as i32 != leader {
            node.stop();
        }
    }
}
