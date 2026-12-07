//! A subscription that goes away must let its receive endpoint go with it.
//!
//! The cluster's `prepareForNewLeadership` waits for exactly that: it removes
//! its log subscription and then spins until the driver has freed the
//! `rcv-local-sockaddr` counter the subscription created
//! (`ConsensusModuleAgent.awaitLocalSocketsClosed`). The failover measurement of
//! 2026-12-07 showed that wait hitting its 30 s bound on a survivor whose log
//! image had stopped receiving: the image never reached `DONE`, so the endpoint
//! never went `CLOSING`, so the counter was never freed — and the next term's
//! subscription then failed to bind the same endpoint with `Address already in
//! use`.
//!
//! This test is the local half of that measurement: two drivers over the fake
//! wire, one message delivered, the subscription removed, and the counter the
//! cluster waits on read out of the CnC file until it goes.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, Ordering};
use std::time::{Duration, Instant};

use deepmsg_client::client::{Client, DEFAULT_TIMEOUT};
use deepmsg_cnc::{CncFile, CncIdentity, CncLayout};
use deepmsg_core::clock;
use deepmsg_driver::config::{DriverConfig, ThreadingMode};
use deepmsg_driver::dir;
use deepmsg_driver::driver::Driver;
use deepmsg_driver::media::TransportBindings;
use deepmsg_driver::media::userspace::fake_port::{Side, Wire};
use deepmsg_driver::media::userspace::stack::{Clock, Stack, StackParams};

const STREAM_ID: i32 = 2002;
const CHANNEL: &str = "aeron:udp?endpoint=10.10.0.2:40500";

const ALICE: std::net::Ipv4Addr = std::net::Ipv4Addr::new(10, 10, 0, 1);
const BOB: std::net::Ipv4Addr = std::net::Ipv4Addr::new(10, 10, 0, 2);
const ALICE_MAC: [u8; 6] = [0x02, 0, 0, 0, 0, 0x01];
const BOB_MAC: [u8; 6] = [0x02, 0, 0, 0, 0, 0x02];

/// Short enough that the test does not spend its deadline in the image's
/// liveness window; the transition timings scale with it.
const IMAGE_LIVENESS: i64 = 500_000_000;

const TIMEOUT: Duration = Duration::from_secs(20);

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        static COUNTER: AtomicU32 = AtomicU32::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "deepmsg-image-release-{label}-{}-{n}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).expect("create temp dir");

        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Machine {
    dir: TempDir,
    driver: Driver,
}

impl Machine {
    fn start(label: &str, stack: &Arc<Stack>, tune: impl FnOnce(&mut DriverConfig)) -> Self {
        let dir = TempDir::new(label);
        let mut config = DriverConfig {
            aeron_dir: dir.0.clone(),
            threading_mode: ThreadingMode::Invoker,
            transport_bindings: TransportBindings::Userspace(Arc::clone(stack)),
            ..DriverConfig::default()
        };
        tune(&mut config);

        let prepared = dir::prepare(&config, clock::epoch_millis()).expect("prepare the directory");
        let cnc = CncFile::create(
            &config.aeron_dir,
            &CncLayout::default(),
            &CncIdentity {
                liveness_timeout_ns: deepmsg_cnc::CLIENT_LIVENESS_TIMEOUT_NS_DEFAULT,
                start_timestamp_ms: clock::epoch_millis(),
                pid: i64::from(std::process::id()),
            },
        )
        .expect("create the CnC file");

        let driver = Driver::new(
            cnc,
            &config,
            deepmsg_driver::cpuset::CpuAssignment::default(),
        )
        .expect("the driver takes the file over");

        std::mem::forget(prepared);

        Self { dir, driver }
    }

    fn close(mut self) {
        self.driver.close().expect("the driver closes");
        drop(self.dir);
    }
}

/// Every `rcv-local-sockaddr` counter, the way the cluster's
/// `awaitLocalSocketsClosed` reads them.
fn local_sockaddr_counters(dir: &std::path::Path) -> Vec<(i32, i64, String)> {
    let reader = CncFile::try_open(dir).expect("the file is published");
    let counters = reader.counters().expect("the counter regions");
    let mut found = Vec::new();

    counters.for_each(|descriptor| {
        if descriptor.type_id == deepmsg_cnc::counters::LOCAL_SOCKADDR_TYPE_ID {
            found.push((
                descriptor.counter_id,
                descriptor.registration_id,
                descriptor.label.clone(),
            ));
        }
    });

    found
}

#[test]
fn a_removed_subscription_releases_its_receive_endpoint() {
    let wire = Wire::new();
    let alice = Stack::over_a_fake_wire(
        &wire,
        Side::A,
        StackParams::new(ALICE, 24, ALICE_MAC),
        Clock::Monotonic,
    );
    let bob = Stack::over_a_fake_wire(
        &wire,
        Side::B,
        StackParams::new(BOB, 24, BOB_MAC),
        Clock::Monotonic,
    );

    let mut alice_machine = Machine::start("alice", &alice, |config| {
        config.image_liveness_timeout_ns = IMAGE_LIVENESS;
    });
    let mut bob_machine = Machine::start("bob", &bob, |config| {
        config.image_liveness_timeout_ns = IMAGE_LIVENESS;
    });

    let delivered = Arc::new(AtomicBool::new(false));
    let removed = Arc::new(AtomicBool::new(false));
    let registration = Arc::new(AtomicI64::new(-1));

    let subscriber = std::thread::spawn({
        let dir = bob_machine.dir.0.clone();
        let delivered = Arc::clone(&delivered);
        let removed = Arc::clone(&removed);
        let registration = Arc::clone(&registration);
        move || {
            let mut client = Client::connect(&dir).expect("connect to Bob's driver");
            let subscription = client
                .add_subscription(CHANNEL, STREAM_ID, DEFAULT_TIMEOUT)
                .expect("a UDP subscription");
            registration.store(subscription, Ordering::Release);

            let deadline = Instant::now() + TIMEOUT;
            let mut received = false;
            while !received && Instant::now() < deadline {
                client.poll();
                client.poll_subscription(subscription, 10, |_message| received = true);
            }
            delivered.store(received, Ordering::Release);

            // The removal the cluster does on its way into an election.
            client
                .remove_subscription(subscription, DEFAULT_TIMEOUT)
                .expect("the subscription goes");
            removed.store(true, Ordering::Release);
        }
    });

    let publisher = std::thread::spawn({
        let dir = alice_machine.dir.0.clone();
        let delivered = Arc::clone(&delivered);
        let removed = Arc::clone(&removed);
        move || {
            let mut client = Client::connect(&dir).expect("connect to Alice's driver");
            let publication = client
                .add_publication(CHANNEL, STREAM_ID, DEFAULT_TIMEOUT)
                .expect("a UDP publication");

            let deadline = Instant::now() + TIMEOUT;
            while Instant::now() < deadline
                && !(delivered.load(Ordering::Acquire) && removed.load(Ordering::Acquire))
            {
                let _ = client.offer(publication, b"a frame");
                client.poll();
                std::thread::sleep(Duration::from_millis(1));
            }

            // The publication stays up while the subscriber goes away: that is
            // the failover's shape, where the dead end is the publisher.
            std::thread::sleep(Duration::from_millis(250));
        }
    });

    // Drive both stacks until the removal has been asked for.
    let deadline = Instant::now() + TIMEOUT;
    while !removed.load(Ordering::Acquire) && Instant::now() < deadline {
        alice_machine.driver.do_work();
        bob_machine.driver.do_work();
        std::thread::sleep(Duration::from_micros(200));
    }

    let registration = registration.load(Ordering::Acquire);
    assert!(
        delivered.load(Ordering::Acquire),
        "the message arrived first"
    );
    assert!(
        removed.load(Ordering::Acquire),
        "the subscription was removed"
    );

    // Then keep the drivers running while the image lifecycle retires what the
    // subscription left behind, and wait for the counter the cluster's election
    // waits on.
    let deadline = Instant::now() + TIMEOUT;
    let mut gone_at = None;
    while Instant::now() < deadline {
        alice_machine.driver.do_work();
        bob_machine.driver.do_work();
        std::thread::sleep(Duration::from_micros(200));

        let counters = local_sockaddr_counters(&bob_machine.dir.0);
        if !counters
            .iter()
            .any(|(_id, registration_id, _label)| *registration_id == registration)
        {
            gone_at = Some(Instant::now());
            break;
        }
    }

    let remaining = local_sockaddr_counters(&bob_machine.dir.0);

    subscriber.join().expect("the subscriber's thread");
    publisher.join().expect("the publisher's thread");
    bob_machine.close();
    alice_machine.close();

    assert!(
        gone_at.is_some(),
        "the removed subscription's receive endpoint was released; still present: {remaining:?}"
    );
}
