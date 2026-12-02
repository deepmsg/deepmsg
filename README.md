# deepmsg

A from-scratch Rust implementation of the
[Aeron](https://github.com/aeron-io/aeron) messaging system — client, media
driver (IPC, UDP and optional DPDK), archive and cluster — built for
low-latency trading workloads and byte-level compatibility with Aeron
**1.54.2**, including mixed Rust/Java cluster membership and rolling node
replacement.

The implementation status and the byte-level compatibility ledger are in
[`docs/compat.md`](docs/compat.md) and [`docs/roadmap.md`](docs/roadmap.md);
the benchmark headline is in [Where it stands](#where-it-stands) below.

## Where it stands

The batches under `bench/` measure this build against the reference's own
benchmark harness (`aeron-io/benchmarks`) — a rate-controlled load with the
harness's own echo client and node — rather than against a `Ping`/`Pong` pair,
on an 8-core Intel i7-9700K running Ubuntu 24.04 with gcc 13.3.0.
`bench/README.md` lists them and says which layer each one can attribute. The
two tables below come from `upstream-c-drivers/` and `rust-vs-java/`; both are
read as `E[X | X < p99]`, two rounds with the order reversed, against a floor
measured in the same session. A tier is written `rate:bytes`: a target in
messages per second, then the payload in bytes. The record — the command that
produced each table, the harness revision, the digest of every binary, the
core placement — is in `docs/benchmarks.md`, which is the file to quote from;
the numbers here are the headline and nothing else.

The media driver, one layer swapped. Both sides of this batch are the
reference's — the C driver with and without the changes, with the Java driver
as the control — so it has no row for this build; the whole-stack table
follows. This batch is also the evidence behind the three C driver changes
sent upstream —
[aeron-io/aeron#2188](https://github.com/aeron-io/aeron/pull/2188), with the
discussion in [issue #2187](https://github.com/aeron-io/aeron/issues/2187):

| ratio | 101K:1344 | 301K:288 | 501K:32 |
|---|---|---|---|
| C driver with the changes / the same C driver without | 0.90 / 0.89 | 0.94 / 0.95 | 0.92 / 0.92 |
| C driver with the changes / the Java driver | 0.96 / 0.96 | 0.96 / 0.97 | 0.97 / 0.97 |
| the C driver without them / the Java driver | 1.07 / 1.07 | 1.03 / 1.02 | 1.05 / 1.05 |

All nine ratios agree in sign across the reversal: the C driver's receive path
was 2.3–7.1% slower than the Java driver's, is 2.9–4.4% faster with the three
changes, and the changes are worth 5.1–10.8% against the unpatched build of the
same source.

The whole stack, this build against the reference's (`rust / java`):

| tier | round 1 | round 2 | |
|---|---|---|---|
| 25K:32 | 0.983 | 0.969 | same sign |
| 101K:1344 | 1.011 | 0.987 | disagree |
| 301K:288 | 0.981 | 0.982 | same sign |
| 501K:32 | 0.996 | 0.995 | same sign |

At 301K:288 this build's stack is 1.8% faster in both rounds, well outside that
tier's floor; at 25K:32 and 501K:32 the difference is one to two times its own
floor, which is to say it can be argued either way; at 101K:1344 the two rounds
disagree in sign, so nothing is read there. This batch swaps whole stacks and
cannot say which layer a difference came from. One quantity in it is a known
unknown and is named as such in `docs/benchmarks.md`: the Java side is the
harness's own Aeron 1.53.3, while the build measured in this batch targeted
1.53.2.

A second machine identity: four Alibaba Cloud (`ecs.c7.8xlarge`) hosts (Xeon
8369B, 16 cores, 64 GiB, Ubuntu 24.04.5) on one VPC, with the two ends of a cell
on separate machines. `docs/benchmarks.md` records that machine, the harness
revision and every binary digest; these rows are not merged with the tables
above and are not read against them bit for bit.

| layer | what changes between the rows | reading |
|---|---|---|
| client | this build's whole stack against the reference's, two hosts | no tier is outside its floor: `25K:32` and `501K:32` differ by less than it, `101K:1344` and `301K:288` disagree in sign; the absolute values behind them agree within 1% (25K:32 46.1–46.7 µs, 101K:1344 82.8–83.2 µs) |
| archive | this build's archive beside the reference's, two hosts, `101K:1344` | `fsync=0` ties (0.9807 / 0.9934, the first round barely outside the reference's floor); `fsync=2` reads 10.7–16.4% faster here and 12–22% slower on the bench machine — with fsync the comparison is the disk's, not the archive's |
| cluster | a whole reference cluster — three members on three hosts, the client on a fourth — with only the media driver changing | `101K:1344` p50 0.9778 / 0.9867, 1.3–2.2% faster; `25K:32` is inside the java arm's own drift between rounds; `301K:288` and `501K:32` saturate (p50 6–33 ms) |

The cluster row's nodes are all the reference's — driver, archive, consensus
module and service — so that row says nothing about this build's consensus
module or container; those are measured by `bench/cluster-arms` and read
elsewhere in `docs/benchmarks.md`. The 1.54.2 matrix below replaces the
member's archive and consensus module, and in the DPDK and Rust arms the media
driver as well; it is the full-stack cluster reading.

### Cluster and media results

These are a later line than the tables above: Aeron 1.54.2 on four
`ecs.c9i.8xlarge` Spot machines, read as a clean ceiling rather than as a
paired ratio. Three machines are cluster members and the fourth runs the
reference's Java load harness; each member archives to a data disk, and every
arm replaces the members' implementation while the client stays the same. The
full matrices are in the
[`deepmsg/benchmarks`](https://github.com/deepmsg/benchmarks/tree/deepmsg/bench)
repository: the [60 s UDP four-arm matrix](https://github.com/deepmsg/benchmarks/blob/deepmsg/bench/records/2026-12-01-60s/UDP-4ARM.md),
the [60 s DPDK two-arm matrix](https://github.com/deepmsg/benchmarks/blob/deepmsg/bench/records/2026-12-01-60s/DPDK.md)
and the [30 minute cpp DPDK soak](https://github.com/deepmsg/benchmarks/blob/deepmsg/bench/records/2026-12-01-60s/SOAK.md).
The 60 s clean ceilings, in msg/s; a rate is a ceiling where both rounds book
the stream with `warnings=0` and p50 stays in the RTT class:

| arm | 32 B | 288 B | 1024 B |
|---|---|---|---|
| Java 1.54.2 (ref) | 501K | 600K | 150K |
| Rust | 2.8M | 850K | 200K |
| C++ main | 2.8M | 700K | 200K |
| C++ patch | 3.0M | 700K | 200K |
| DPDK C++ | 4M | 1.2M | 400K |
| DPDK Rust | 4M | 1.2M | 400K |

The Java arm's 501K at 32 B is a measured ceiling, not an untested tier: the
1000K probe booked whole but sat at a 2.65–2.70 ms repair plateau, and at
288 B the 700K probe books at ~1 s, which sets 600K. The batch does not
attribute either plateau to a layer, so the two payloads' ceilings are not a
throughput curve in payload size. `C++ main` and `C++ patch` are
[`deepmsg-cpp`](https://github.com/deepmsg/deepmsg-cpp), the sibling C++
implementation of the archive and cluster on the reference's C client and
driver; `patch` is that build against our fork of the C driver, one datagram in
or out straight to the kernel, not upstream. The 30 minute soak ran `600K:288`
and booked 1.08B messages at p50 102.079 µs and p99 175.871 µs with zero NAKs,
retransmits and back-pressure. These are a single-boot `ecs.c9i.8xlarge` Spot
reading; the session's gate is the baseline, not the absolute number.

## Principles

1. **Compatibility is proven, not asserted.** The CnC file, the wire protocol
   and the archive on-disk formats follow the 1.54.2 reference; the interop
   suite (`tests/interop`, feature `interop`) diffs against the reference
   implementation (ADR-0001).
2. **Pure Rust by default, no async runtime.** Threads with idle strategies,
   mirroring the reference agent model; hot paths stay allocation-free
   (ADR-0003). FFI is not a red line: the operating system's and the NIC's own
   interfaces are reachable no other way, so `libc` carries the memory-mapping
   and batching-syscall seams, and `deepmsg-dpdk` wraps the DPDK PMD boundary.
   Each use is an exception that names what it buys — never the default, and
   never a substitute for a Rust implementation that would do.
3. **Unsafe has an address.** Raw memory and syscall access lives only in
   ADR-0002's six named zones — `deepmsg-core::pal`, `deepmsg-core::buffer`,
   `deepmsg-cnc`, the driver's syscall shim, the archive shim, and
   `deepmsg-dpdk`, the kernel-bypass media seam (ADR-0006) — and each zone is a
   module a reviewer reads; every other crate forbids it outright.

## Layout

    bench/       the run batches — client, archive, cluster and DPDK arms —
                 that measure this build against the reference's benchmark
                 harness (see bench/README.md)
    crates/
      core/      protocol-agnostic foundation: buffers, lock-free structures,
                 log-buffer framing, counters, URI, versioning
      cnc/       the CnC file contract (client <-> driver shared memory)
      log/       the application-side log facade: a controlled event
                 vocabulary, a fixed JSON schema, and a non-blocking file
                 writer with size rotation (`crates/log/README.md` is the
                 contract; no third-party dependency)
      codec/     the SBE codecs (ADR-0004): this crate is the façade over five
                 generated crates in the directories inside it — archive/,
                 archive-mark/, cluster/, cluster-mark/, cluster-node-state/
      client/    publications, subscriptions, images, client conductor
      driver/    media driver: conductor, sender, receiver, media, loss,
                 flow control
      archive/   recording, replay, replication, catalog, and the archive's own
                 server and client
      cluster/   the cluster track, five crates: common (properties and the
                 layouts that are observable), consensus (the module, election,
                 recording log, backups), service (the container and the
                 ClusteredService API), client, and the operator's tool
      dpdk/      the kernel-bypass media for DPDK-capable ports; it compiles
                 to nothing unless the `dpdk` feature is on (ADR-0006)
      tools/     cnc-dump, errlog-dump, reclog-dump, deepmsg-stat,
                 deepmsg-counters-exporter, deepmsg-errorlog-exporter,
                 gen-sbe-codecs, and the archive shim the reference's archive
                 suite is pointed at (docs/reference.md)
      bench/     loadtest-rig, echo-node, archive-node; the micro, latency
                 and logging benchmarks
    deploy/      the observability deployment: the OpenTelemetry agent, the
                 exporters' units, Grafana dashboards and alerts, and the
                 end-to-end harness (`deploy/observability/README.md`)
    examples/    ping/pong, pub/sub, record/replay (skeletons)
    fuzz/        the libFuzzer workspace: 13 targets over the channel URI,
                 log buffer, CnC, UDP and DPDK frame, SBE codec, catalog and
                 segment, and cluster-state surfaces (`fuzz/README.md`)
    tests/       integration tests + interop suite (feature "interop");
                 the C and Java those tests run are in the fork
                 `deepmsg/aeron`, branch `deepmsg-tests` (docs/reference.md)
    schemas/     SBE XML schemas forked from the reference tree (single
                 source of truth)
    docs/        ADRs, roadmap, compatibility matrix, protocol notes,
                 benchmarks

## Building

    cargo build --workspace
    cargo test --workspace

### DPDK media

The kernel-bypass media is an optional driver feature:

    cargo build --release -p deepmsg-driver --features dpdk

Its build prerequisites, configuration (`AERON_UDP_CHANNEL_TRANSPORT_BINDINGS_MEDIA=dpdk`
and the `deepmsg.dpdk.*` settings) and a runnable example are in
[`crates/dpdk/README.md`](crates/dpdk/README.md) (ADR-0006).

### Interop suite

Interop tests need the reference C driver from the Aeron 1.54.2 checkout
(`docs/reference.md` documents the expected sibling-directory layout):

    cargo test -p deepmsg-tests --features interop

### Benchmarks

Benchmarks are snapshots rather than gates. `docs/benchmarks.md` holds the
numbers, the machine they were taken on, and what they do not say; `bench/`
holds the batches that produce them, and needs checkouts beside this one —
the harness, the reference, and the fork the C and Java probes live in
(`bench/README.md` names them and their defaults):

    cargo bench -p deepmsg-bench --bench micro
    bench/build.sh
    bench/rust-vs-java/run-batch.sh --list
    bench/upstream-c-drivers/run-batch.sh --list

## Conventions

- Domain vocabulary follows ADR-0005: Aeron's concept names are kept,
  byte-boundary names are frozen, and Rust code avoids C-era abbreviations.
  `GLOSSARY.md` maps every term to a plain-English definition.
- "The reference" means the Aeron 1.54.2 checkout expected at `../aeron`
  (C client + driver sources, Java archive + cluster).
- Source citations in code and docs use reference-repo-relative paths,
  sometimes with `:line` pinned to 1.54.2.

## License

Apache-2.0, matching the upstream license.
