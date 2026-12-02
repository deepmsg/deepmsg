# deepmsg-dpdk — the kernel-bypass media seam

DPDK behind a C shim; the design is [ADR-0006](../../docs/adr/0006-kernel-bypass-media.md)
and the crate is ADR-0002's sixth named `unsafe` zone. The feature is off by
default: without it this crate is empty, and the workspace builds and tests on a
machine with no DPDK.

## Build

Prerequisites:

- DPDK's development files, `pkg-config` and a C compiler. The build runs
  `pkg-config libdpdk` and links DPDK's **shared** libraries; 23.11 LTS is the
  baseline, and the version is whatever the build machine has.
- A port the EAL can own: a NIC bound to `vfio-pci` (or another PMD), or a
  virtual device such as `net_null0` or `net_pcap0` for a smoke test.
- Hugepages where the EAL needs them. The driver adds its own lcore and memory
  arguments; a `--no-huge`/`--in-memory` choice in `deepmsg.dpdk.eal.args`
  must not conflict with them, and the driver refuses rather than guess.

The feature lives on the driver:

```sh
cargo build --release -p deepmsg-driver --features dpdk
```

A build without the feature still reads the `dpdk.*` settings (so a
configuration can be shared), but the driver refuses
`AERON_UDP_CHANNEL_TRANSPORT_BINDINGS_MEDIA=dpdk` with a reason.

The DPDK tests are `#[ignore]` because they need devices and usually root:

```sh
cargo test -p deepmsg-driver --features dpdk -- --ignored --nocapture dpdk_two_drivers
```

Set `DEEPMSG_DPDK_T4_VETH_A` / `_B` (a veth pair) or `DEEPMSG_DPDK_T4_PCI_A` /
`_B` (two ports bound to `vfio-pci`); `crates/driver/tests/dpdk_two_drivers.rs`
prints the exact `ip link` / `dpdk-devbind.py` setup when neither is set.

## Configure

The media is selected by the reference's environment variable. It has no `-D`
spelling here:

```sh
AERON_UDP_CHANNEL_TRANSPORT_BINDINGS_MEDIA=dpdk
```

The `deepmsg.dpdk.*` settings can be given as `-Dname=value` or as the
environment variable:

| setting | environment variable | meaning |
|---|---|---|
| `deepmsg.dpdk.eal.args` | `DEEPMSG_DPDK_EAL_ARGS` | EAL arguments, verbatim. The driver appends its own lcores and memory flags and refuses a conflict. |
| `deepmsg.dpdk.port` | `DEEPMSG_DPDK_PORT` | the port by PCI address or virtual-device name; unset takes the first port the EAL found. |
| `deepmsg.dpdk.ports` | `DEEPMSG_DPDK_PORTS` | several candidates, comma separated; each driver takes the first one nothing else is driving. |
| `deepmsg.dpdk.ipv4.address` | `DEEPMSG_DPDK_IPV4_ADDRESS` | **mandatory**: this port's address and prefix, e.g. `10.10.0.1/24`. It is what ARP answers for and what decides which channels are the port's. |
| `deepmsg.dpdk.ipv4.gateway` | `DEEPMSG_DPDK_IPV4_GATEWAY` | next hop for destinations off this link; without one they are refused. |
| `deepmsg.dpdk.static.neighbours` | `DEEPMSG_DPDK_STATIC_NEIGHBOURS` | `ip=mac,ip=mac` entries that never age out. |
| `deepmsg.dpdk.rx.descriptors` / `.tx.descriptors` | `DEEPMSG_DPDK_RX_DESCRIPTORS` / `DEEPMSG_DPDK_TX_DESCRIPTORS` | ring sizes. |
| `deepmsg.dpdk.mempool.size` / `.cache` | `DEEPMSG_DPDK_MEMPOOL_SIZE` / `DEEPMSG_DPDK_MEMPOOL_CACHE` | pool sizing; the size is derived from the descriptors and the rings when it is not given. |
| `deepmsg.dpdk.rx.burst` | `DEEPMSG_DPDK_RX_BURST` | frames one receive pass may take, within the shim's bounds. |
| `deepmsg.dpdk.ephemeral.ports` | `DEEPMSG_DPDK_EPHEMERAL_PORTS` | `first-last`, the range a bind of port 0 draws from. |
| `deepmsg.dpdk.arp.timeout.ms` / `.retry.ms` | `DEEPMSG_DPDK_ARP_TIMEOUT_MS` / `DEEPMSG_DPDK_ARP_RETRY_MS` | how long a learned address stays good and how often an unresolved one is asked about. |
| `deepmsg.dpdk.enabled` | `DEEPMSG_DPDK_ENABLED` | the C++ media's switch, served as an alias; naming it and the reference's media name is allowed only when they agree. |

`aeron.threading.mode` matters: a virtual device has one queue pair, so
`SHARED` or `INVOKER` is the shape to use there; a hardware port takes
`DEDICATED` (two queue pairs) or `SHARED` with one.

## Run

A port bound to `vfio-pci`, one driver, the media on that port:

```sh
sudo dpdk-devbind.py --bind=vfio-pci 0000:03:00.0

AERON_UDP_CHANNEL_TRANSPORT_BINDINGS_MEDIA=dpdk \
target/release/deepmsg-driver \
  -Ddeepmsg.dir=/tmp/deepmsg-dpdk \
  -Daeron.threading.mode=SHARED \
  -Ddeepmsg.dpdk.eal.args='-a 0000:03:00.0' \
  -Ddeepmsg.dpdk.port=0000:03:00.0 \
  -Ddeepmsg.dpdk.ipv4.address=10.10.0.1/24
```

For a virtual-device smoke test, use `--vdev=net_null0` (or `net_pcap0`) in
`deepmsg.dpdk.eal.args` and `deepmsg.dpdk.port=<vdev name>`.

The driver prints `dpdk media on ...` when the media is open; a refusal goes to
stderr. A channel whose endpoint is the port's address uses the media; the
kernel path still serves `localhost`, the other NICs and the conductor's name
resolver (ADR-0006). **One EAL per process**: after `Eal::cleanup` the process
should exit, so a test that needs its own EAL spawns a driver.

## Tests and benchmarks

The two-driver T4 case is the one to start with:

```sh
sudo ip link add deepmsg-a type veth peer name deepmsg-b
sudo ip link set deepmsg-a up
sudo ip link set deepmsg-b up

DEEPMSG_DPDK_T4_VETH_A=deepmsg-a DEEPMSG_DPDK_T4_VETH_B=deepmsg-b \
  cargo test -p deepmsg-driver --features dpdk -- --ignored --nocapture dpdk_two_drivers
```

The media's own measurements are in
[`bench/rust-vs-cpp-dpdk-e1/README.md`](../../bench/rust-vs-cpp-dpdk-e1/README.md)
(the two-media E1) and `docs/benchmarks.md` (the kernel-path ABBA and the
negative arms). The compatibility ledger is `docs/compat.md`: v1 refuses
multicast channels, so the DPDK build's promise is the non-multicast subset of
the reference's behaviour.

## Safety

The crate is the C boundary and nothing above it: the driver's media is safe
Rust over this API, no other crate sees an `rte_mbuf`, and nothing is loaded at
run time that was not compiled in (ADR-0006, ADR-0002).
