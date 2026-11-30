//! Driver configuration: the settings the driver reads before it does
//! anything else, and the names it answers to.
//!
//! # Names
//!
//! Each setting has one *property* name and one *environment* name. The
//! property name is the reference's minus its `aeron.` prefix — `aeron.dir`
//! becomes `deepmsg.dir` — and both dialects are accepted, so:
//!
//! ```text
//! -Ddeepmsg.dir=/tmp/aeron      # deepmsg's own name
//! -Daeron.dir=/tmp/aeron        # the reference's, for a driver dropped
//! DEEPMSG_DIR=/tmp/aeron        # into an existing deployment
//! AERON_DIR=/tmp/aeron
//! ```
//!
//! Within one dialect a `-D` argument beats the environment, and across the two
//! the **whole deepmsg chain beats the whole reference chain** — so
//! `DEEPMSG_DIR` beats `-Daeron.dir`. That is the precedence the lookup table
//! implements and the one a one-off override wants: the deployment sets the
//! reference's names, and a deepmsg name is how somebody overrides them. Unknown properties are ignored rather than
//! rejected, because a reference deployment's configuration file will carry
//! settings this driver has no use for yet, and refusing to start over one of
//! them would make the alias worse than useless.
//!
//! # Where the values are parsed
//!
//! The reference parses every value by hand
//! (`aeron-client/src/main/c/util/aeron_parse_util.c`), including size
//! suffixes (`:42-105`: `k`, `m`, `g`, binary multiples) and duration suffixes
//! (`:170-268`: `s`, `ms`, `us`, `ns`). Those are reproduced, because a
//! deployment that writes `-Daeron.conductor.buffer.length=4m` means 4 MiB
//! and would get a driver that refused to start if this parsed plain integers.
//!
//! **One deliberate divergence.** The reference *warns and uses the default*
//! for a value it cannot parse, and *clamps* one that is out of range
//! (`aeron_parse_util.c:701-722`). This refuses instead. A driver that starts
//! with a buffer length nobody asked for is a driver whose CnC file does not
//! match what the deployment believes it configured, and the failure would
//! surface much later as a capacity that is subtly wrong. A bad value here is
//! a start-up error, and the error names the setting.

use std::net::Ipv4Addr;
use std::ops::RangeInclusive;
use std::path::PathBuf;
use std::time::Duration;

use deepmsg_cnc::{CLIENT_LIVENESS_TIMEOUT_NS_DEFAULT, CncCreateError, CncLayout};

use crate::flowcontrol::Supplier;
use crate::port_manager::{PortRange, PortRangeError};
use crate::publication_params;
use crate::sys::{self, SocketBufferLengths};

/// Timer interval default: one second (`aeron-driver/src/main/c/aeron_driver_context.h:194`,
/// assigned from `AERON_TIMER_INTERVAL_NS_DEFAULT` at `aeron_driver_context.c:473`).
pub const TIMER_INTERVAL_NS_DEFAULT: i64 = 1_000_000_000;

/// How stale another driver's heartbeat may be before this one treats the
/// directory as abandoned: `AERON_DRIVER_TIMEOUT_MS_DEFAULT (10 * 1000)`
/// (`aeron-driver/src/main/c/aeron_driver_context.c:219`).
pub const DRIVER_TIMEOUT_MS_DEFAULT: i64 = 10 * 1000;

/// The largest tier period this driver accepts: one hour.
///
/// Not the reference's limit — it has none — but ours, and for a reason the
/// reference gets away with because it clamps everywhere and this does not: a
/// deadline is `now + period`, and a period near `i64::MAX` makes that sum
/// wrap. One hour is a cadence no deployment asks for deliberately.
pub const MAX_TIMER_INTERVAL_NS: i64 = 60 * 60 * 1_000_000_000;

/// How long a reclaimed counter stays out of reuse: one second, the reference's
/// `AERON_COUNTERS_FREE_TO_REUSE_TIMEOUT_NS_DEFAULT`
/// (`aeron-driver/src/main/c/aeron_driver_context.c:213`).
///
/// It is a *floor* on how soon an id can come back, not a delay before a
/// reclaimed slot is readable again: the slot is unusable the moment its state
/// turns `RECLAIMED`, and this only says how long it must stay that way.
pub const COUNTER_FREE_TO_REUSE_NS_DEFAULT: i64 = 1_000_000_000;

/// The length of one term of an IPC publication's log buffer: 64 MiB
/// (`aeron.ipc.term.buffer.length`, `aeron-driver/src/main/c/aeron_driver_context.c:180`).
///
/// Sixty-four *mega*, not kilo: a log buffer is three terms and a metadata
/// page, so one IPC publication of the default size is a 192 MiB file. It is
/// the term length a URI's `term-length` replaces, and the one
/// `AERON_IPC_TERM_BUFFER_LENGTH` overrides for a deployment that wants
/// smaller — which is what a test that creates publications wants.
pub const IPC_TERM_BUFFER_LENGTH_DEFAULT: i32 = 64 * 1024 * 1024;

/// `AERON_TERM_BUFFER_LENGTH_DEFAULT`
/// (`aeron-driver/src/main/c/aeron_driver_context.c:179`).
pub const TERM_BUFFER_LENGTH_DEFAULT: i32 = 16 * 1024 * 1024;

/// `AERON_MTU_LENGTH_DEFAULT` (`aeron_driver_context.c:186`).
pub const MTU_LENGTH_DEFAULT: i32 = 1408;

/// `aeron.publication.term.window.length`'s default: zero, which means half a
/// term (`aeron_driver_context.c:189`).
pub const PUBLICATION_WINDOW_LENGTH_DEFAULT: i32 = 0;

/// `AERON_SOCKET_SO_RCVBUF_DEFAULT` (`aeron_driver_context.c:191`).
pub const SOCKET_SO_RCVBUF_DEFAULT: i32 = 128 * 1024;

/// `AERON_SOCKET_SO_SNDBUF_DEFAULT` (`aeron_driver_context.c:192`): zero, and
/// for a *send* buffer that is not a mistake — the kernel's default is what
/// the socket gets unless a channel asks for more.
pub const SOCKET_SO_SNDBUF_DEFAULT: i32 = 0;

/// `AERON_SOCKET_MULTICAST_TTL_DEFAULT` (`aeron_driver_context.c:193`): zero,
/// which leaves the hop limit to the kernel (one) unless a channel names one
/// with `ttl=`.
pub const SOCKET_MULTICAST_TTL_DEFAULT: u8 = 0;

/// `AERON_SOCKET_TOS_DEFAULT` (`aeron_driver_context.c:195`): `-1`, the null
/// value — a socket with no traffic class of its own.
pub const SOCKET_TOS_DEFAULT: i32 = -1;

/// `AERON_RECEIVER_POLL_TO_SLOW_WORK_RATIO_DEFAULT`
/// (`aeron_driver_context.c:203`): ten data polls to one slow tick.
pub const RECEIVER_POLL_TO_SLOW_WORK_RATIO_DEFAULT: usize = 10;

/// `AERON_UDP_CHANNEL_TRANSPORT_POLLER_ITERATION_THRESHOLD_DEFAULT`
/// (`aeron_driver_context.c:255`): at or below five transports the poller
/// reads each one directly.
pub const UDP_CHANNEL_TRANSPORT_POLLER_ITERATION_THRESHOLD_DEFAULT: usize = 5;

/// `AERON_UDP_CHANNEL_TRANSPORT_POLLER_SOCKET_POLL_LIMIT_DEFAULT`
/// (`aeron_driver_context.c:256`): a readable socket is polled at most four
/// times in one pass.
pub const UDP_CHANNEL_TRANSPORT_POLLER_SOCKET_POLL_LIMIT_DEFAULT: usize = 4;

/// `AERON_NAK_MULTICAST_GROUP_SIZE_DEFAULT`
/// (`aeron_driver_context.c:222`): how many receivers a group is assumed to
/// have, which is what a NAK's backoff is drawn against.
pub const NAK_MULTICAST_GROUP_SIZE_DEFAULT: usize = 10;

/// The least a multicast backoff may be set to
/// (`aeron_driver_context.c:975-980`): a microsecond.
pub const NAK_MULTICAST_MAX_BACKOFF_NS_MIN: i64 = 1_000;

/// `AERON_NAK_MULTICAST_MAX_BACKOFF_NS_DEFAULT`
/// (`aeron_driver_context.c:223`): ten milliseconds, and **not** the sixty the
/// dead `AERON_LOSS_DETECTOR_NAK_MULTICAST_MAX_BACKOFF_NS` macro says
/// (`aeron_loss_detector.h:76`). Ten is what the scale factor of this
/// distribution is, so it is also the mean backoff.
pub const NAK_MULTICAST_MAX_BACKOFF_NS_DEFAULT: i64 = 10 * 1000 * 1000;

/// `AERON_RECEIVER_GROUP_CONSIDERATION_DEFAULT` (`aeron_driver_context.c:229`).
pub const RECEIVER_GROUP_CONSIDERATION_DEFAULT: InferableBoolean = InferableBoolean::Infer;

/// What a channel that names no `gtag=` stamps into its status messages: none
/// (`AERON_RECEIVER_GROUP_TAG_IS_PRESENT_DEFAULT` and
/// `..._VALUE_DEFAULT`, `aeron_driver_context.c:195-196`).
///
/// The reference keeps the two halves apart — `is_present = false` *and*
/// `value = -1` — and the difference is real: an endpoint with no tag sends a
/// 36-byte status message, and one whose tag is `-1` sends 44
/// (`aeron_receive_channel_endpoint.c:314-317`). [`None`] is the absent half.
pub const RECEIVER_GROUP_TAG_DEFAULT: Option<i64> = None;

/// `AERON_FLOW_CONTROL_GROUP_TAG_DEFAULT` (`aeron_driver_context.c:197`): no
/// tag, which is a tag of `-1` and not an absent one — this is the `tagged`
/// strategy's own group tag, the one a status message has to carry, and the
/// endpoint's `gtag` is a different setting.
pub const FLOW_CONTROL_GROUP_TAG_DEFAULT: i64 = -1;

/// `AERON_FLOW_CONTROL_GROUP_MIN_SIZE_DEFAULT` (`:198`): a group of one, so
/// that naming `fc=min` alone means "wait for the slowest of whoever is there"
/// rather than "wait for a quorum nobody configured".
pub const FLOW_CONTROL_GROUP_MIN_SIZE_DEFAULT: i32 = 0;

/// `AERON_FLOW_CONTROL_RECEIVER_TIMEOUT_NS_DEFAULT` (`:199`): five seconds
/// before a receiver that has gone quiet is dropped.
pub const FLOW_CONTROL_RECEIVER_TIMEOUT_NS_DEFAULT: i64 = 5 * 1000 * 1000 * 1000;

/// `AERON_IMAGE_LIVENESS_TIMEOUT_NS_DEFAULT` (`aeron_driver_context.c:206`):
/// how long an image may go quiet before it starts draining.
///
/// It is also what an IPC publication measures a refusal against
/// (`aeron_ipc_publication.c:182`), which is why it is a driver setting rather
/// than an image's own.
pub const IMAGE_LIVENESS_TIMEOUT_NS_DEFAULT: i64 = 10 * 1000 * 1000 * 1000;

/// `AERON_NAME_RESOLVER_SUPPLIER_DEFAULT` (`aeronmd.h:843`): `default`, which
/// is the synchronous resolver this build has always had.
pub const NAME_RESOLVER_SUPPLIER_DEFAULT: crate::name_resolver::Supplier =
    crate::name_resolver::Supplier::Default;

/// `AERON_DRIVER_RESOLVER_NEIGHBOR_TIMEOUT_NS_DEFAULT`
/// (`aeron_driver_context.c:233`): how long a neighbor, and a cached name, are
/// believed after the moment they were last about.
pub const RESOLVER_NEIGHBOR_TIMEOUT_NS_DEFAULT: i64 = 10 * 1000 * 1000 * 1000;

/// `AERON_DRIVER_RESOLVER_SELF_RESOLUTION_INTERVAL_NS_DEFAULT` (`:234`).
pub const RESOLVER_SELF_RESOLUTION_INTERVAL_NS_DEFAULT: i64 = 1000 * 1000 * 1000;

/// `AERON_DRIVER_RESOLVER_NEIGHBOR_RESOLUTION_INTERVAL_NS_DEFAULT` (`:235`).
pub const RESOLVER_NEIGHBOR_RESOLUTION_INTERVAL_NS_DEFAULT: i64 = 2 * 1000 * 1000 * 1000;

/// `AERON_DRIVER_RESOLVER_BOOTSTRAP_NEIGHBOR_RESOLUTION_INTERVAL_NS_DEFAULT`
/// (`:236`).
pub const RESOLVER_BOOTSTRAP_NEIGHBOR_RESOLUTION_INTERVAL_NS_DEFAULT: i64 = 10 * 1000 * 1000 * 1000;

/// `AERON_DRIVER_RERESOLUTION_CHECK_INTERVAL_NS_DEFAULT`
/// (`aeron_driver_context.c:237`): how often a sender and a receiver look for
/// names that need resolving again.
///
/// One second, and a value of **zero turns the whole feature off** — the two
/// loops are `if interval_ns > 0 && deadline passed`
/// (`aeron_driver_sender.c:183`, `aeron_driver_receiver.c:223`), so a driver
/// configured with zero does no re-resolution at all.
pub const RERESOLUTION_CHECK_INTERVAL_NS_DEFAULT: i64 = 1000 * 1000 * 1000;

/// `AERON_DRIVER_NAME_RESOLVER_THRESHOLD_NS_DEFAULT` (`:241`): how long a
/// single resolution may take before system counter 33 counts it.
///
/// Five **seconds**, which reads like a typo for milliseconds and is not one:
/// the reference writes `5 * 1000 * 1000 * INT64_C(1000)`, and the Java
/// `Configuration` default is the same five seconds
/// (`aeron-driver/src/main/java/io/aeron/driver/Configuration.java:1151-1157`).
/// A threshold that only a name server on fire can cross is the point: ordinary
/// resolution is microseconds.
pub const NAME_RESOLVER_THRESHOLD_NS_DEFAULT: i64 = 5 * 1000 * 1000 * 1000;

/// `AERON_DRIVER_{CONDUCTOR,SENDER,RECEIVER}_CYCLE_THRESHOLD_NS_DEFAULT`
/// (`aeron_driver_context.c:238-240`, all three `100 * 1000 * INT64_C(1000)`).
///
/// One per thread that has a duty cycle, and they do two jobs with one number:
/// a pass longer than its slot's threshold is counted in
/// `*_CYCLE_TIME_THRESHOLD_EXCEEDED`, and the threshold is what that counter's
/// **label** says it is
/// (`aeron_driver_conductor.c:930-976`, both out of the same tracker field).
pub const CYCLE_THRESHOLD_NS_DEFAULT: i64 = 100 * 1000 * 1000;

/// `AERON_CPU_AFFINITY_DEFAULT` (`aeron_driver_context.c:246`): the index a
/// slot's affinity setting starts at, meaning **no affinity** — the thread is
/// left where the scheduler put it.
pub const CPU_AFFINITY_DEFAULT: i32 = -1;

/// `AERON_DRIVER_CONNECT_DEFAULT` (`aeron_driver_context.c:249`): whether a
/// send endpoint whose channel names an explicit endpoint **connects** its
/// socket to it.
///
/// True by default. Read at `:675`, used at
/// `media/aeron_send_channel_endpoint.c:81` — the reference's `else if` puts
/// the connect on the branch a multi-destination channel is *not* on, and this
/// setting is the second half of that condition.
pub const DRIVER_CONNECT_DEFAULT: bool = true;

/// `AERON_LOSS_REPORT_BUFFER_LENGTH_DEFAULT` (`aeronmd.h:402`, the Java
/// `Configuration`'s `LOSS_REPORT_BUFFER_LENGTH_DEFAULT`): the length of the
/// loss report file the driver creates in the aeron directory.
///
/// One mebibyte, and the driver **creates it whether or not anything is ever
/// lost** — it is a file a client may map at any time, and the reference's own
/// system tests assert it exists after connecting.
pub const LOSS_REPORT_BUFFER_LENGTH_DEFAULT: i64 = 1024 * 1024;

/// The smallest one of the resolver's four **intervals** may be
/// (`aeron_config_parse_duration_ns(..., 1000 * 1000, INT64_MAX)`, which is how
/// each of them is read, `aeron_driver_context.c:616-643`): a millisecond, so
/// that a resolver cannot gossip in a busy loop.
///
/// The **threshold** beside them has no floor at all — it is read with `0` as
/// its minimum (`:1079-1085`), and the reference's own re-resolution test sets
/// it to a single nanosecond to make every resolution count
/// (`NameReResolutionTest.java`'s `nameResolverThresholdNs(1)`). A floor here
/// would not be strictness: it would be a driver that will not start for a
/// configuration the reference serves.
pub const RESOLVER_INTERVAL_NS_MIN: i64 = 1000 * 1000;

/// `AERON_MULTICAST_FLOWCONTROL_SUPPLIER_DEFAULT` (`aeron_driver_context.c:203`):
/// `max`.
pub const MULTICAST_FLOW_CONTROL_SUPPLIER_DEFAULT: Supplier = Supplier::Max;

/// `AERON_UNICAST_FLOWCONTROL_SUPPLIER_DEFAULT` (`:204`): `max` as well, under
/// the name of the unicast supplier (`aeron_flow_control.c:326-365`).
pub const UNICAST_FLOW_CONTROL_SUPPLIER_DEFAULT: Supplier = Supplier::Max;

/// A boolean that has a third answer: **work it out**
/// (`aeron_inferable_boolean_t`, `aeronmd.h:720-726`).
///
/// One parameter needs it — a subscription's `group=` — because "this channel
/// is a group" is a question the channel itself usually answers, and a client
/// sometimes wants to overrule it in either direction.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum InferableBoolean {
    /// The channel decided: it is a group if it is a multicast one, or if the
    /// `SETUP` that opened it said so.
    #[default]
    Infer,
    /// It is one whatever the channel says.
    ForceTrue,
    /// It is not, whatever the channel says.
    ForceFalse,
}

impl InferableBoolean {
    /// `aeron_config_parse_inferable_boolean`
    /// (`aeron_driver_context.c:99-119`).
    ///
    /// Both comparisons are **exact**, though they do not look it: the
    /// reference's `strncmp(text, "true", sizeof("true"))` compares five
    /// bytes, the fifth being the literal's own terminator — so `truex` and
    /// `inferno` are `ForceFalse` rather than a prefix match.
    pub fn parse(text: Option<&str>, default: Self) -> Self {
        match text {
            None => default,
            Some("true") => Self::ForceTrue,
            Some("infer") => Self::Infer,
            Some(_) => Self::ForceFalse,
        }
    }

    /// The answer, given what the channel itself says
    /// (`aeron_driver_conductor_treat_image_as_multicast`,
    /// `aeron_driver_conductor.c:715-721`).
    pub const fn resolve(self, channel_says_so: bool) -> bool {
        match self {
            Self::Infer => channel_says_so,
            Self::ForceTrue => true,
            Self::ForceFalse => false,
        }
    }
}

/// `AERON_RCV_INITIAL_WINDOW_LENGTH_DEFAULT` (`aeron_driver_context.c:207`).
pub const RCV_INITIAL_WINDOW_LENGTH_DEFAULT: i32 = 128 * 1024;

/// `AERON_RCV_STATUS_MESSAGE_TIMEOUT_NS_DEFAULT` (`aeron_driver_context.c:202`):
/// 200 milliseconds, and the window after which a receiver decides the sender
/// has gone.
pub const RCV_STATUS_MESSAGE_TIMEOUT_NS_DEFAULT: i64 = 200 * 1000 * 1000;

/// `AERON_SPIES_SIMULATE_CONNECTION_DEFAULT` (`aeron_driver_context.c:212`):
/// false, so a stream with only spies looks unconnected until someone asks.
pub const SPIES_SIMULATE_CONNECTION_DEFAULT: bool = false;

/// `AERON_RECEIVER_IO_VECTOR_CAPACITY_DEFAULT` (`aeron_driver_context.c:242`):
/// how many datagrams one receive poll may read, and how many buffers the
/// receiver keeps for it.
pub const RECEIVER_IO_VECTOR_CAPACITY_DEFAULT: usize = 4;

/// `AERON_SENDER_IO_VECTOR_CAPACITY_DEFAULT` (`aeron_driver_context.c:243`):
/// how many buffers the **sender** keeps for the control frames it reads.
///
/// It does not decide how many of them a poll fills: the sender reads exactly
/// one datagram per poll (`aeron_driver_sender.c:154` builds `mmsghdr[1]` and
/// `:147` passes `vlen = 1`), so the capacity sizes a pool whose first entry is
/// the only one ever used.
pub const SENDER_IO_VECTOR_CAPACITY_DEFAULT: usize = 4;

/// `AERON_DRIVER_RECEIVER_IO_VECTOR_LENGTH_MAX` and
/// `AERON_DRIVER_SENDER_IO_VECTOR_LENGTH_MAX` (`aeron_driver_context.h:55`,
/// `:59`): the ceiling both of this build's readers are bounded by, which is
/// what the reference's two setters clamp to
/// (`aeron_driver_context.c:3449-3472`). Sixty-four since 1.54.2; it was 16.
pub const IO_VECTOR_CAPACITY_MAX: usize = 64;

/// `AERON_NETWORK_PUBLICATION_MAX_MESSAGES_PER_SEND_DEFAULT`
/// (`aeron_driver_context.c:244`): how many datagrams one send batch carries
/// when the deployment names none.
pub const NETWORK_PUBLICATION_MAX_MESSAGES_PER_SEND_DEFAULT: usize = 4;

/// `AERON_NETWORK_PUBLICATION_MAX_MESSAGES_PER_SEND`
/// (`aeron_driver_context.h:57`): the most datagrams one send batch may carry.
/// Sixty-four since 1.54.2; it was sixteen. The context setter clamps the
/// setting to it (`aeron_driver_context.c:3479-3485`) and the send loop's
/// `iovec` array is sized by it (`aeron_network_publication.c:515`).
///
/// It is also the batch this build's socket shim holds
/// ([`crate::sys::socket::MAX_BATCH`]), which is where
/// [`crate::network_publication::NetworkPublication`] clamps a batch before it
/// indexes its arrays.
pub const NETWORK_PUBLICATION_MAX_MESSAGES_PER_SEND_LIMIT: usize = 64;

/// `AERON_SEND_TO_STATUS_POLL_RATIO_DEFAULT` (`aeron_driver_context.c:200`).
pub const SEND_TO_STATUS_POLL_RATIO_DEFAULT: u8 = 6;

/// `AERON_PUBLICATION_CONNECTION_TIMEOUT_NS_DEFAULT`
/// (`aeron_driver_context.c:210`).
pub const PUBLICATION_CONNECTION_TIMEOUT_NS_DEFAULT: i64 = 5_000_000_000;

/// `AERON_PUBLICATION_UNBLOCK_TIMEOUT_NS_DEFAULT` (`aeron_driver_context.c:209`).
///
/// How long a publisher may sit with its position unmoved and its log blocked
/// before the driver decides it is gone and covers the run for it. It must
/// exceed the client liveness timeout — the check is
/// `aeron_driver_validate_unblock_timeout` (`:1558-1581`) — because a client
/// that has not yet been declared dead is one whose claim may still be live.
pub const PUBLICATION_UNBLOCK_TIMEOUT_NS_DEFAULT: i64 = 15_000_000_000;

/// `AERON_RETRANSMIT_UNICAST_DELAY_NS_DEFAULT` (`aeron_driver_context.c:220`).
pub const RETRANSMIT_UNICAST_DELAY_NS_DEFAULT: i64 = 0;

/// `AERON_RETRANSMIT_UNICAST_LINGER_NS_DEFAULT`
/// (`aeron_driver_context.c:221`).
pub const RETRANSMIT_UNICAST_LINGER_NS_DEFAULT: i64 = 10_000_000;

/// `AERON_RETRANSMIT_HANDLER_MAX_RESEND` (`aeron_driver_context.c:504`).
pub const MAX_RESEND_DEFAULT: i32 = 16;

/// `AERON_DRIVER_STREAM_SESSION_LIMIT_DEFAULT`
/// (`aeron_driver_context.c:251`): no limit.
#[allow(clippy::cast_sign_loss)] // the reference's own INT32_MAX default
pub const STREAM_SESSION_LIMIT_DEFAULT: usize = i32::MAX as usize;

/// The largest frame an IPC publication writes: 1408 bytes
/// (`aeron.ipc.mtu.length`, `aeron_driver_context.c:187`).
///
/// Thirty-two bytes larger than the UDP default's payload because the IPC
/// fixed header is what it is, and it is written into the log buffer's
/// metadata where a subscriber reads its own MTU from.
pub const IPC_MTU_LENGTH_DEFAULT: i32 = 1408;

/// How far ahead of its slowest reader an IPC producer may run: zero, which
/// means half a term (`aeron.ipc.publication.term.window.length`,
/// `aeron_driver_context.h:216`).
pub const IPC_PUBLICATION_WINDOW_LENGTH_DEFAULT: i32 = 0;

/// How long a drained publication lingers before it is closed: five seconds
/// (`aeron.publication.linger.timeout`, `aeron_driver_context.h:189`).
pub const PUBLICATION_LINGER_TIMEOUT_NS_DEFAULT: i64 = 5_000_000_000;

/// How long a subscription may fail to keep up before the publication stops
/// counting it towards the limit: five seconds
/// (`aeron.untethered.window.limit.timeout`, `aeron_driver_context.h:196`).
pub const UNTETHERED_WINDOW_LIMIT_TIMEOUT_NS_DEFAULT: i64 = 5_000_000_000;

/// The same for the lingering half of the tether cycle: unset, which means
/// "the window limit timeout" (`aeron.untethered.linger.timeout`,
/// `aeron_driver_context.h:197`).
///
/// `-1` is the reference's `AERON_NULL_VALUE`, and it is a value rather than an
/// `Option` because it is a byte in every log buffer's metadata: the fallback
/// happens while the publication is created, not here.
pub const UNTETHERED_LINGER_TIMEOUT_NS_DEFAULT: i64 = -1;

/// And the resting half: ten seconds (`aeron.untethered.resting.timeout`,
/// `aeron_driver_context.h:198`).
pub const UNTETHERED_RESTING_TIMEOUT_NS_DEFAULT: i64 = 10_000_000_000;

/// The bottom of the session id range the driver keeps for itself: `-1`
/// (`aeron.publication.reserved.session.id.low`, `aeron_driver_context.c:231`).
pub const PUBLICATION_RESERVED_SESSION_ID_LOW_DEFAULT: i32 = -1;

/// And the top: `1000` (`:232`).
///
/// The range exists so that a session id a *client* invents cannot collide
/// with one the driver hands out, and so that `session-id=-1` — which a client
/// that does not care about sessions sends — is never a real session.
pub const PUBLICATION_RESERVED_SESSION_ID_HIGH_DEFAULT: i32 = 1000;

/// Whether a log buffer is left sparse: **true**
/// (`aeron.term.buffer.sparse.file`, `aeron_driver_context.c:181`).
///
/// True means the file system fills the file with zeros as it is read, and the
/// driver does not touch the pages it allocated. It is a byte in the log
/// buffer's metadata as well as a behaviour, so a driver that wrote `false`
/// would differ from the reference in the file *and* in what a reader of the
/// file is told about it.
pub const TERM_BUFFER_SPARSE_FILE_DEFAULT: bool = true;

/// Whether creating a log buffer is preceded by a space check: **true**
/// (`perform.storage.checks`, `aeron_driver_context.c:182`, set at `:460`).
pub const PERFORM_STORAGE_CHECKS_DEFAULT: bool = true;

/// The free space below which the reference records a low-space warning:
/// ten term buffer lengths, at the reference's default term length of
/// 16 MiB (`low.file.store.warning.threshold`,
/// `aeron_driver_context.c:179` and `:183`).
pub const LOW_FILE_STORE_WARNING_THRESHOLD_DEFAULT: u64 = 10 * 16 * 1024 * 1024;

/// What the driver does with a `TERMINATE_DRIVER` command.
///
/// The reference has no compiled-in answer: it loads one of two functions by
/// name (`aeron-driver/src/main/c/aeron_termination_validator.c:28-40`),
/// defaulting to `deny` (`aeron_driver_context.c:1277-1281`). Denying by
/// default is the safety property — a stray client must not be able to stop a
/// production driver — and it is what `aeronmd` ships with, so a driver that
/// accepted termination out of the box would be the surprising one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TerminationPolicy {
    /// Run the termination hook.
    Allow,
    /// Refuse every request, whatever token it carries.
    Deny,
}

impl TerminationPolicy {
    /// Parse the validator name.
    ///
    /// The **C** reference's symbol table has exactly two names and fails
    /// start-up on anything else (`aeron_termination_validator.c:55-62`
    /// returns null, and `aeron_driver_context.c:1277-1281` fails
    /// initialisation on null). The **Java** driver takes a class name instead
    /// and its two defaults mean exactly these two policies —
    /// `DefaultAllowTerminationValidator.allowTermination` returns `true`
    /// (`DefaultAllowTerminationValidator.java:41`) and its deny counterpart
    /// returns `false`.
    ///
    /// Both spellings are accepted, because the reference's own C test harness
    /// writes the Java one everywhere it sets this property
    /// (`TestArchive.h:49`, `TestMediaDriver.h:52`,
    /// `aeron-archive/src/test/cpp_wrapper/TestArchive.h:75`) — the value was
    /// written for a Java process, and a driver standing in for that process
    /// meets those names on every run of that suite.
    ///
    /// Recognising two names is not loading code. A validator interface that
    /// some other class implements is still refused, and this build still
    /// cannot `dlopen` one ([`ConfigError::DynamicLoadingNotSupported`]).
    fn parse(name: &str) -> Result<Self, ConfigError> {
        match name {
            "allow" | "io.aeron.driver.DefaultAllowTerminationValidator" => Ok(Self::Allow),
            "deny" | "io.aeron.driver.DefaultDenyTerminationValidator" => Ok(Self::Deny),
            other => Err(ConfigError::UnknownValidator {
                value: other.to_owned(),
            }),
        }
    }

    /// The name this policy is configured by.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Allow => "allow",
            Self::Deny => "deny",
        }
    }
}

/// Everything the driver needs to know before it touches the file system.
// `Eq` is not derived: a `loss` interceptor's rate is an `f64`
// (`media/aeron_udp_channel_transport_loss.c:24`), and that is the reference's
// type for it too.
/// Which media the driver's UDP data paths run on
/// (`AERON_UDP_CHANNEL_TRANSPORT_BINDINGS_MEDIA`, `aeronmd.h:748`).
///
/// The *selection*, not the bindings themselves: the bindings are a value the
/// driver binary builds once the EAL is up and the stack exists, and the
/// configuration is read before either (`design.md` §4.13: EAL first, so that a
/// failure leaves no half a driver directory).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum MediaSelection {
    /// `default`: the kernel's sockets.
    #[default]
    Default,
    /// `dpdk`: Ethernet frames in and out of a port this driver owns. Only a
    /// build with the `dpdk` feature serves this name — the reference's own
    /// behaviour for a name it does not hold is a driver that does not start,
    /// and so is this.
    Dpdk,
}

/// The settings of the DPDK media (`design.md` §4.9).
///
/// Read whatever the selection is: a driver configured for the kernel may
/// still carry these, and it is the selection that decides whether they are
/// used. Every one of them has the design's default.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DpdkSettings {
    /// What the EAL is initialised with, verbatim.
    pub eal_args: String,
    /// The port, by PCI address or virtual-device name; `None` takes the first
    /// one the EAL found.
    pub port: Option<String>,
    /// The ports to choose from, in the order they are preferred. Empty when
    /// the configuration named one port or none; [`Self::port`] is the same
    /// thing with a list of one, and the two are refused together.
    pub ports: Vec<String>,
    /// This port's own address and prefix length, which the media has no way
    /// to guess.
    pub address: Option<(Ipv4Addr, u8)>,
    /// The next hop for destinations off this link.
    pub gateway: Option<Ipv4Addr>,
    /// Addresses that never age out, as `(address, mac)`.
    pub static_neighbours: Vec<(Ipv4Addr, [u8; 6])>,
    /// Receive descriptors.
    pub rx_descriptors: u16,
    /// Transmit descriptors.
    pub tx_descriptors: u16,
    /// The pool's size; `None` computes it from the descriptors and the rings
    /// (§4.8).
    pub mempool_size: Option<u32>,
    /// The pool's per-lcore cache.
    pub mempool_cache: u32,
    /// How many frames one pass takes off the port.
    pub rx_burst: usize,
    /// The range a bind of port zero draws from.
    pub ephemeral_ports: RangeInclusive<u16>,
    /// How long a learned address stays good.
    pub arp_timeout: Duration,
    /// How often an unresolved one is asked about.
    pub arp_retry: Duration,
}

impl Default for DpdkSettings {
    fn default() -> Self {
        Self {
            eal_args: String::new(),
            port: None,
            ports: Vec::new(),
            address: None,
            gateway: None,
            static_neighbours: Vec::new(),
            rx_descriptors: DPDK_RX_DESCRIPTORS_DEFAULT,
            tx_descriptors: DPDK_TX_DESCRIPTORS_DEFAULT,
            mempool_size: None,
            mempool_cache: DPDK_MEMPOOL_CACHE_DEFAULT,
            rx_burst: DPDK_RX_BURST_DEFAULT,
            ephemeral_ports: crate::media::userspace::ports::EPHEMERAL_PORTS,
            arp_timeout: DPDK_ARP_TIMEOUT_DEFAULT,
            arp_retry: DPDK_ARP_RETRY_DEFAULT,
        }
    }
}

/// `RTE_ETH_RX_DESC_DEFAULT` / `RTE_ETH_TX_DESC_DEFAULT` are DPDK's own
/// thousand, which is what the design's table takes.
pub const DPDK_RX_DESCRIPTORS_DEFAULT: u16 = 1024;
/// See [`DPDK_RX_DESCRIPTORS_DEFAULT`].
pub const DPDK_TX_DESCRIPTORS_DEFAULT: u16 = 1024;
/// `design.md` §4.8's cache default.
pub const DPDK_MEMPOOL_CACHE_DEFAULT: u32 = 256;
/// `design.md` §4.5's burst: one pass takes up to this many frames.
pub const DPDK_RX_BURST_DEFAULT: usize = 32;
/// The smallest burst a receive path answers with frames at all, which is the
/// port's own floor rather than a number this file chose.
///
/// A DPDK receive path may floor-align the count it is handed and answer
/// nothing below the alignment, and ixgbe's vector path does exactly that:
/// asked for fewer than `RTE_IXGBE_DESCS_PER_LOOP` frames it returns no packet
/// **and advances no descriptor**, so the frames the NIC has already accepted
/// stay in the ring and the caller sees a port that receives nothing. Measured
/// before it was written down — `rx.burst=2` cannot complete a handshake while
/// the port's own counter says 62 frames were accepted and none were dropped
/// (`analysis/dpdk/deepmsg-dpdk-d8-record.md` §6; the PMD states the floor
/// itself where it installs the path).
///
/// It is the port's property and not a law of DPDK — a scalar receive path
/// answers a count of one — which is why it is held equal to the port's own
/// constant rather than written down here as well.
pub const DPDK_RX_BURST_MIN: usize = 4;
/// The largest burst, which is the port's own limit rather than a number this
/// file chose: a DPDK port takes at most `SHIM_BURST_MAX` frames in one call
/// and clamps anything larger, so a setting above it would be a value that is
/// accepted, recorded and half-used.
///
/// Each of the two is the same number as the port's by construction where the
/// media is built in — see the assertions below.
pub const DPDK_RX_BURST_MAX: usize = 64;

/// The setting's range and the port's own two limits, held equal rather than
/// merely agreeing today.
///
/// The port clamps what it is handed (`min(SHIM_BURST_MAX)`,
/// `crates/dpdk/src/port.rs`) and answers nothing below its floor, so a setting
/// outside the pair is a value that is accepted, recorded and then half-used —
/// the shape this file spent a whole release getting wrong at the top of the
/// range (`deepmsg.dpdk.rx.burst` itself: parsed, validated, documented, read
/// by nobody; then a cap sixteen times the port's) and a slice getting wrong at
/// the bottom of it (a range that accepted 1, 2 and 3, each of which a real
/// port receives nothing at).
#[cfg(feature = "dpdk")]
const _: () = assert!(DPDK_RX_BURST_MIN == deepmsg_dpdk::SHIM_BURST_MIN);
#[cfg(feature = "dpdk")]
const _: () = assert!(DPDK_RX_BURST_MAX == deepmsg_dpdk::SHIM_BURST_MAX);
/// The design's ARP ageing.
pub const DPDK_ARP_TIMEOUT_DEFAULT: Duration = Duration::from_secs(300);
/// The design's ARP retry interval.
pub const DPDK_ARP_RETRY_DEFAULT: Duration = Duration::from_secs(1);

#[derive(Clone, Debug, PartialEq)]
pub struct DriverConfig {
    /// Where the CnC file, the term buffers and the subdirectories live.
    /// Mandatory: the reference has no default for it either.
    pub aeron_dir: PathBuf,
    /// Delete the directory before creating it, rather than checking it.
    pub dirs_delete_on_start: bool,
    /// Delete the directory on a clean shutdown.
    pub dirs_delete_on_shutdown: bool,
    /// Print a warning when the directory already exists.
    pub warn_if_dirs_exist: bool,
    /// What to do with a termination request.
    pub termination: TerminationPolicy,
    /// The CnC file's region lengths.
    pub layout: CncLayout,
    /// How long a client may go unheard before it is reaped; written into the
    /// CnC metadata for clients to read.
    pub client_liveness_timeout_ns: i64,
    /// How often the conductor's timeout tier runs.
    pub timer_interval_ns: i64,
    /// How old a heartbeat may be before another driver may take the
    /// directory over. The liveness window this driver checks *other* drivers
    /// against; it is not what it asks of its clients.
    pub driver_timeout_ms: i64,
    /// How long a reclaimed counter stays out of reuse, so a client holding a
    /// stale id cannot read a fresh counter as if it were the old one
    /// (`aeron.counters.free.to.reuse.timeout`, one second by default).
    pub counter_free_to_reuse_ns: i64,
    /// The length of one term of an IPC publication's log buffer
    /// (`aeron.ipc.term.buffer.length`, see
    /// [`IPC_TERM_BUFFER_LENGTH_DEFAULT`]).
    pub ipc_term_buffer_length: i32,
    /// The largest frame an IPC publication writes
    /// (`aeron.ipc.mtu.length`, see [`IPC_MTU_LENGTH_DEFAULT`]).
    pub ipc_mtu_length: i32,
    /// How far ahead of its slowest reader an IPC producer may run
    /// (`aeron.ipc.publication.term.window.length`; zero means half a term,
    /// see [`IPC_PUBLICATION_WINDOW_LENGTH_DEFAULT`]).
    pub ipc_publication_window_length: i32,
    /// How long a drained publication lingers
    /// (`aeron.publication.linger.timeout`).
    pub publication_linger_timeout_ns: i64,
    /// How long a subscription may fail to keep up before the publication
    /// stops counting it (`aeron.untethered.window.limit.timeout`).
    pub untethered_window_limit_timeout_ns: i64,
    /// The same for the lingering half of the tether cycle; `-1` means "the
    /// window limit timeout" (`aeron.untethered.linger.timeout`).
    pub untethered_linger_timeout_ns: i64,
    /// And for the resting half (`aeron.untethered.resting.timeout`).
    pub untethered_resting_timeout_ns: i64,
    /// Whether a publication counts its spies as receivers, so a stream with
    /// only spies looks connected (`aeron.spies.simulate.connection`,
    /// `aeronmd.h:178`, false by default).
    ///
    /// The setting is read and reaches a publication's parameters; what acts
    /// on it is the *spy* machinery (`aeron_network_publication.c:618`, `:761`),
    /// which this build does not have yet — see `docs/compat.md`.
    pub spies_simulate_connection: bool,
    /// Whether a log buffer is left sparse
    /// (`aeron.term.buffer.sparse.file`, true by default).
    pub term_buffer_sparse_file: bool,
    /// Whether a log buffer is refused before it is created when the
    /// filesystem it will land on cannot hold it
    /// (`perform.storage.checks`, true by default).
    pub perform_storage_checks: bool,
    /// The usable space below which a low-space warning would be recorded
    /// (`low.file.store.warning.threshold`, ten default term lengths).
    ///
    /// The warning itself waits for the driver's error log, so until that
    /// arrives this names a level nothing yet acts on — the refusals the
    /// check above makes do not need it.
    pub low_file_store_warning_threshold: u64,
    /// The session ids the driver keeps for itself, low end
    /// (`aeron.publication.reserved.session.id.low`).
    pub publication_reserved_session_id_low: i32,
    /// ...and the high end (`aeron.publication.reserved.session.id.high`).
    pub publication_reserved_session_id_high: i32,
    /// What a fresh socket reports as its receive and send buffer sizes.
    ///
    /// These are four of the fields every log buffer's metadata carries
    /// (`aeron-driver/src/main/c/aeron_ipc_publication.c:122-129`), so they are
    /// **not** zeroes and they are not this driver's to choose: the reference
    /// probes the kernel at start-up
    /// (`aeron-client/src/main/c/util/aeron_netutil.c:883-919`) and writes
    /// what it is told. A probe that fails leaves zeroes, which is what a
    /// process that cannot make a socket would have written anyway.
    pub socket_buffers: SocketBufferLengths,
    /// The length of one term of a *network* publication's log buffer
    /// (`aeron.term.buffer.length`, [`TERM_BUFFER_LENGTH_DEFAULT`]).
    ///
    /// Sixteen megabytes, a quarter of the IPC default: a network term is
    /// bounded by what a receiver can hold and by how long a term takes to
    /// fill at the link's rate, neither of which shared memory is.
    pub term_buffer_length: i32,
    /// The largest frame a network publication writes (`aeron.mtu.length`,
    /// [`MTU_LENGTH_DEFAULT`]). It is the datagram size, so it is also what a
    /// batch of frames is cut into.
    pub mtu_length: i32,
    /// How far ahead of its slowest reader a network producer may run
    /// (`aeron.publication.term.window.length`; zero means half a term).
    pub publication_window_length: i32,
    /// `SO_RCVBUF` for a channel that named none (`aeron.socket.so_rcvbuf`,
    /// [`SOCKET_SO_RCVBUF_DEFAULT`]).
    pub socket_so_rcvbuf: i32,
    /// `SO_SNDBUF`, likewise (`aeron.socket.so_sndbuf`; zero leaves the
    /// kernel's default, which is a socket *sending* into a local buffer).
    pub socket_so_sndbuf: i32,
    /// How many datagrams one receive poll may read
    /// (`aeron.receiver.io.vector.capacity`; the reference's receiver passes
    /// it as the `vlen` of its `recvmmsg`, `aeron_driver_receiver.c:127`).
    pub receiver_io_vector_capacity: usize,
    /// How many buffers the **sender** keeps for the control frames it reads
    /// (`aeron.sender.io.vector.capacity`). See
    /// [`SENDER_IO_VECTOR_CAPACITY_DEFAULT`] for the one thing it does not
    /// decide.
    pub sender_io_vector_capacity: usize,
    /// The multicast hop limit a channel that named none gets
    /// (`aeron.socket.multicast.ttl = 0`, `AERON_SOCKET_MULTICAST_TTL`).
    ///
    /// Zero is the reference's default and is also what `ttl=` with no value
    /// leaves behind, so the two are one case and the socket keeps the
    /// kernel's own limit (`aeron_send_channel_endpoint.c:122`).
    pub socket_multicast_ttl: u8,
    /// `aeron.socket.tos` (`AERON_SOCKET_TOS`, `aeronmd.h:265`): the traffic
    /// class a socket with no `so-tos=` of its own gets. `-1` is the null
    /// value, which leaves the kernel's default.
    pub socket_tos: i32,
    /// `aeron.receiver.poll.to.slow.work.ratio`
    /// (`AERON_RECEIVER_POLL_TO_SLOW_WORK_RATIO`, `aeronmd.h:291`): after this
    /// many data polls the receiver runs its slow tick work (status messages,
    /// NAKs, RTTMs, pending setups, re-resolution).
    pub receiver_poll_to_slow_work_ratio: usize,
    /// `aeron.udp.channel.transport.poller.iteration.threshold`
    /// (`AERON_UDP_CHANNEL_TRANSPORT_POLLER_ITERATION_THRESHOLD`,
    /// `aeronmd.h:799`): the transport count at or below which the receiver
    /// reads each socket directly instead of asking epoll.
    pub udp_channel_transport_poller_iteration_threshold: usize,
    /// `aeron.udp.channel.transport.poller.socket.poll.limit`
    /// (`AERON_UDP_CHANNEL_TRANSPORT_POLLER_SOCKET_POLL_LIMIT`,
    /// `aeronmd.h:808`): how many times one readable socket is polled in a
    /// pass, `1..=16`.
    pub udp_channel_transport_poller_socket_poll_limit: usize,
    /// Which strategy a multicast or multi-destination channel gets when it
    /// names no `fc=`
    /// (`aeron.multicast.flowcontrol.supplier`,
    /// `AERON_MULTICAST_FLOWCONTROL_SUPPLIER`).
    pub multicast_flow_control_supplier: Supplier,
    /// Which strategy a **unicast** channel gets, which never reads `fc=`
    /// (`aeron.unicast.flowcontrol.supplier`,
    /// `AERON_UNICAST_FLOWCONTROL_SUPPLIER`).
    pub unicast_flow_control_supplier: Supplier,
    /// How long an image may go without a packet before it drains, and how
    /// long an IPC publication's refusal lasts
    /// (`aeron.image.liveness.timeout`, `AERON_IMAGE_LIVENESS_TIMEOUT`).
    pub image_liveness_timeout_ns: i64,
    /// Which supplier builds an image's congestion-control strategy
    /// (`aeron.congestioncontrol.supplier`,
    /// `AERON_CONGESTIONCONTROL_SUPPLIER`) — `default`, `static` or `cubic`.
    ///
    /// The default is the **chooser**: with it, the channel's `cc=` decides,
    /// image by image. Naming one of the others makes every image that one.
    pub congestion_control_supplier: crate::congestion_control::Supplier,
    /// The raw `aeron.cubiccongestioncontrol.initialrtt`
    /// (`AERON_CUBICCONGESTIONCONTROL_INITIALRTT`, `aeronmd.h:368`).
    ///
    /// **A string, not a duration, and the shape is the reference's.** The
    /// three `aeron.cubiccongestioncontrol.*` settings are read by `getenv`
    /// **inside CUBIC's supplier**, not into the driver context
    /// (`aeron_congestion_control.c:392-402`) — so a value that is not a
    /// duration is not a driver that will not start: it is every CUBIC image
    /// failing to be created, which is what [`Self::cubic_initial_rtt_ns`]
    /// keeps. Every other timeout in this file is a context value in the
    /// reference and fails the start-up instead.
    pub cubic_initial_rtt: Option<String>,
    /// Whether CUBIC measures round trips at all
    /// (`aeron.cubiccongestioncontrol.measurertt`, `aeronmd.h:363`).
    ///
    /// Off by default, and that is the reference's default — an image that does
    /// not measure sends no RTTM and keeps the initial RTT for ever.
    pub cubic_measure_rtt: bool,
    /// Whether CUBIC takes the TCP-friendly window after a loss
    /// (`aeron.cubiccongestioncontrol.tcpmode`, `aeronmd.h:376`).
    pub cubic_tcp_mode: bool,
    /// The tag a `fc=tagged` channel that names no `g:` matches against
    /// (`aeron.flow.control.gtag`, `AERON_FLOW_CONTROL_GROUP_TAG`).
    pub flow_control_group_tag: i64,
    /// How many receivers a group needs before the sender limit moves
    /// (`aeron.flow.control.group.min.size`,
    /// `AERON_FLOW_CONTROL_GROUP_MIN_SIZE`).
    pub flow_control_group_min_size: i32,
    /// How long a receiver may go quiet before a group strategy drops it
    /// (`aeron.flow.control.receiver.timeout`,
    /// `AERON_FLOW_CONTROL_RECEIVER_TIMEOUT`).
    pub flow_control_receiver_timeout_ns: i64,
    /// The group tag a channel that names no `gtag=` gets
    /// (`aeron.receiver.group.tag`, `AERON_RECEIVER_GROUP_TAG`).
    ///
    /// It is the driver's half of the tag an endpoint stamps into its status
    /// messages; the channel's own `gtag=` wins where it names one
    /// (`aeron_receive_channel_endpoint_set_group_tag`, `:39-46`).
    pub receiver_group_tag: Option<i64>,
    /// What a subscription's `group=` does when it names nothing
    /// (`aeron.receiver.group.consideration`, `AERON_RECEIVER_GROUP_CONSIDERATION`;
    /// the default is `infer`, `aeron_driver_context.c:229`).
    ///
    /// It is the *default for the parameter*, not a driver-wide switch: a
    /// subscription that names `group=true` or `group=infer` overrules it.
    pub receiver_group_consideration: InferableBoolean,
    /// How many receivers a group is assumed to have
    /// (`aeron.nak.multicast.group.size = 10`, `AERON_NAK_MULTICAST_GROUP_SIZE`).
    ///
    /// It is the `group_size` of the log-normal a multicast image's NAK delays
    /// are drawn from: more receivers means more of them are likely to ask for
    /// the same gap, so each waits longer to let the others be the one that
    /// asks.
    pub nak_multicast_group_size: usize,
    /// The longest a multicast image waits before asking again
    /// (`aeron.nak.multicast.max.backoff = 10ms`,
    /// `AERON_NAK_MULTICAST_MAX_BACKOFF`). It is the *scale* of the same
    /// distribution, and so also its mean.
    pub nak_multicast_max_backoff_ns: i64,
    /// The window a receiver offers a publication when the channel named none
    /// (`aeron.rcv.initial.window.length`, which `aeronmd` turns into
    /// `AERON_RCV_INITIAL_WINDOW_LENGTH`,
    /// `aeron-driver/src/main/c/aeronmd.h:348`, read at
    /// `aeron_driver_context.c:864-870`; see
    /// [`RCV_INITIAL_WINDOW_LENGTH_DEFAULT`]).
    ///
    /// It is the window an *image* advertises in its status messages, and so
    /// the one the untethered state machine measures a reader's lag against
    /// (`aeron_publication_image.c:1185-1186`, three quarters of it).
    pub receiver_window_length: i32,
    /// How many datagrams one send batch may carry
    /// (`aeron.network.publication.max.messages.per.send`, default four, one
    /// to [`NETWORK_PUBLICATION_MAX_MESSAGES_PER_SEND_LIMIT`]).
    pub network_publication_max_messages_per_send: usize,
    /// How many sender passes go by between two polls of the control sockets
    /// (`aeron.send.to.sm.poll.ratio`, [`SEND_TO_STATUS_POLL_RATIO_DEFAULT`]).
    pub send_to_sm_poll_ratio: u8,
    /// How long a *receiver* may hear nothing before it declares the sender
    /// gone (`aeron.rcv.status.message.timeout`, 200 milliseconds).
    pub status_message_timeout_ns: i64,
    /// How long a publication waits for a status message before it decides its
    /// receivers are gone (`aeron.publication.connection.timeout`, five
    /// seconds).
    pub publication_connection_timeout_ns: i64,
    /// How long a publication's position may sit unmoved before the driver
    /// unblocks its log for it (`aeron.publication.unblock.timeout`, fifteen
    /// seconds).
    pub publication_unblock_timeout_ns: i64,
    /// How long a NAK's answer waits before it is sent
    /// (`aeron.retransmit.unicast.delay`; zero answers at once, which is the
    /// default).
    pub retransmit_unicast_delay_ns: i64,
    /// How long a served NAK lingers before its slot may be reused
    /// (`aeron.retransmit.unicast.linger`, ten milliseconds).
    pub retransmit_unicast_linger_ns: i64,
    /// How many times a term may be retransmitted before the publication gives
    /// up on it (`aeron.max.resend`, sixteen).
    pub max_resend: i32,
    /// How many sessions one stream may have before the driver stops making
    /// images for it (`aeron.stream.session.limit`; the reference's default is
    /// no limit at all, `INT32_MAX`,
    /// `aeron-driver/src/main/c/aeron_driver_context.c:251`).
    pub stream_session_limit: usize,
    /// What to withhold on the **send** side (`debug.send.data.loss.…`), so
    /// that a test can exercise loss recovery on a wire that does not lose
    /// anything.
    ///
    /// Two rules, one at a time: a rate (`drop.every`, one datagram in every
    /// this many) and a **blackout** (`pass.first` + `hold.millis`, everything
    /// for a while once the endpoint has sent that many datagrams carrying a
    /// `DATA` frame). The blackout is here for the cluster reliability cases,
    /// whose fault is "the client's sends stop arriving **after** the session
    /// is up": a rate has no moment, and a blackout anchored on the endpoint's
    /// first datagram would spend itself on the handshakes a cluster connect
    /// makes.
    ///
    /// **Neither has a counterpart in the reference.** Its debug loss surface is
    /// eight `AERON_DEBUG_{SEND,RECEIVE}_{DATA,CONTROL}_LOSS_{RATE,SEED}`
    /// variables read by an installer that only a C++ test calls
    /// (`media/aeron_debug_channel_endpoint_configuration.h:22-29`,
    /// `.c:126-172`) — a driver started as a process, which every interop test
    /// here is, has no way in. This build's own spelling is therefore a property
    /// of its own, and its values are counts and a duration rather than rates
    /// and seeds: `None` injects nothing. `docs/compat.md` records the
    /// difference.
    pub send_data_loss: Option<crate::media::loss_generator::SendDataLoss>,
    /// What to drop on the **receive** side
    /// (`debug.receive.data.loss.…`), so that a test can put loss *under a
    /// subscriber* rather than under a sender.
    ///
    /// The send-side knob beside this one drops whole datagrams on their way
    /// out, which is enough to exercise recovery but not enough to exercise
    /// anything that depends on **who** is missing what: a datagram dropped on
    /// the wire never reaches the archive's recording either, so "the recording
    /// is whole and the reader is not" cannot be built with it. The reference's
    /// answer is its `aeron-test-support` family, whose generators are hung on a
    /// receive endpoint and can name a stream, a term, an offset range, or one
    /// handshake — and which endpoint they hang on is decided by the channel's
    /// URI, so that the archive's own subscription can be exempted.
    ///
    /// **This has no counterpart in the reference either.** Its generators are
    /// installed by a test that starts the driver in its own process and calls
    /// `aeron_loss_generator_…_enable` on a running one; a driver here is a
    /// process of its own, so what it drops is decided **before it starts** and
    /// cannot be changed while a case runs. `docs/compat.md` records the
    /// difference, as it does for `send_data_loss`.
    pub receive_data_loss: Option<crate::media::receive_loss::Spec>,
    /// Hold every resolution this many milliseconds before it is answered
    /// (`debug.resolver.delay.millis`), so that a test can put a name that
    /// stalls under the driver and watch the conductor's own clock while it
    /// does.
    ///
    /// **This has no counterpart in the reference**, and it exists because of
    /// what it reproduces: a nameserver that does not answer. No setting on a
    /// driver can make one of those, and the property it is here to pin — that
    /// the conductor keeps publishing its heartbeat while a channel's names
    /// are being resolved — is otherwise only observable on a host whose
    /// resolver happens to be slow, which is a test that passes on the days it
    /// is not. Zero, the default, delays nothing. `docs/compat.md` records the
    /// difference, as it does for `send_data_loss`.
    pub debug_resolver_delay_ms: u64,
    /// Which resolver this driver builds and keeps
    /// (`aeron.name.resolver.supplier`, `AERON_NAME_RESOLVER_SUPPLIER`,
    /// `aeronmd.h:842-843`, whose default is `default`) — `default`,
    /// `csv_table` or `driver`.
    ///
    /// A name that is not one of the three fails the driver's start-up, which
    /// is what the reference's `aeron_name_resolver_supplier_load` returning
    /// `NULL` does to its context init
    /// (`aeron_driver_context.c:595-601`).
    pub name_resolver_supplier: crate::name_resolver::Supplier,
    /// The raw `AERON_NAME_RESOLVER_INIT_ARGS` (`aeronmd.h:852`), which is the
    /// CSV table's configuration and nothing else's — read into the context by
    /// the reference (`aeron_driver_context.c:606`) and handed to whichever
    /// supplier was named.
    ///
    /// A string here rather than a parsed table, because who parses it depends
    /// on the supplier: the CSV table's own `init` does
    /// (`aeron_csv_table_name_resolver.c:110-160`), which is also why a table
    /// that will not parse fails the *resolver* and not the driver.
    pub name_resolver_init_args: Option<String>,
    /// What this driver answers to (`aeron.driver.resolver.name`,
    /// `AERON_DRIVER_RESOLVER_NAME`, `aeronmd.h:814`).
    ///
    /// Required as soon as an interface is named
    /// (`aeron_driver_context.c:608-615`), because a resolver that gossips
    /// without a name has nothing to announce.
    pub resolver_name: Option<String>,
    /// What the driver's resolver binds and announces
    /// (`aeron.driver.resolver.interface`, `AERON_DRIVER_RESOLVER_INTERFACE`,
    /// `aeronmd.h:824`).
    pub resolver_interface: Option<String>,
    /// Who to start gossiping with, comma-separated
    /// (`aeron.driver.resolver.bootstrap.neighbor`,
    /// `AERON_DRIVER_RESOLVER_BOOTSTRAP_NEIGHBOR`, `aeronmd.h:834`).
    pub resolver_bootstrap_neighbor: Option<String>,
    /// `aeron.driver.resolver.neighbor.timeout` (`AERON_DRIVER_RESOLVER_NEIGHBOR_TIMEOUT`),
    /// which is both how long a neighbor may go unheard-from and how long a
    /// cached name lives (`aeron_driver_name_resolver.c:464`).
    pub resolver_neighbor_timeout_ns: i64,
    /// `aeron.driver.resolver.self.resolution.interval`
    /// (`AERON_DRIVER_RESOLVER_SELF_RESOLUTION_INTERVAL`).
    pub resolver_self_resolution_interval_ns: i64,
    /// `aeron.driver.resolver.neighbor.resolution.interval`
    /// (`AERON_DRIVER_RESOLVER_NEIGHBOR_RESOLUTION_INTERVAL`).
    pub resolver_neighbor_resolution_interval_ns: i64,
    /// `aeron.driver.resolver.bootstrap.neighbor.resolution.interval`
    /// (`AERON_DRIVER_RESOLVER_BOOTSTRAP_NEIGHBOR_RESOLUTION_INTERVAL`).
    pub resolver_bootstrap_neighbor_resolution_interval_ns: i64,
    /// `aeron.name.resolver.threshold` (`AERON_DRIVER_NAME_RESOLVER_THRESHOLD`,
    /// `aeronmd.h:966`): how long one resolution may take before system counter
    /// 33 counts it (`aeron_driver_native_resource_agent.c:44-65`).
    pub name_resolver_threshold_ns: i64,
    /// `aeron.driver.conductor.cycle.threshold`
    /// (`AERON_DRIVER_CONDUCTOR_CYCLE_THRESHOLD`, `aeronmd.h:942`): how long one
    /// conductor pass may take before counter 27 counts it
    /// (`aeron_driver_conductor.c:3498-3501`), and the number counter 27's
    /// label carries (`:889-905`).
    pub conductor_cycle_threshold_ns: i64,
    /// `aeron.driver.sender.cycle.threshold` (`aeronmd.h:950`), for counter 29
    /// and the sender's own pass (`aeron_driver_sender.c:264-278`).
    pub sender_cycle_threshold_ns: i64,
    /// `aeron.driver.receiver.cycle.threshold` (`aeronmd.h:958`), for counter
    /// 31 and the receiver's own pass (`aeron_driver_receiver.c:421-435`).
    pub receiver_cycle_threshold_ns: i64,
    /// `aeron.driver.reresolution.check.interval`
    /// (`AERON_DRIVER_RERESOLUTION_CHECK_INTERVAL`, `aeronmd.h:891`): how often
    /// the sender and the receiver look for names that need resolving again,
    /// and **zero to turn it off** (`aeron_driver_sender.c:183`).
    pub re_resolution_check_interval_ns: i64,
    /// `aeron.sender.wildcard.port.range`
    /// (`AERON_SENDER_WILDCARD_PORT_RANGE`, `aeronmd.h:912`): the ports a
    /// publication whose channel named port zero is given, and `0 0` to let the
    /// kernel choose (`aeron_driver_context.c:1088-1099`).
    pub sender_wildcard_port_range: PortRange,
    /// `aeron.receiver.wildcard.port.range`
    /// (`AERON_RECEIVER_WILDCARD_PORT_RANGE`, `aeronmd.h:922`), likewise, for
    /// the destinations a subscription listens on (`:1105-1115`).
    pub receiver_wildcard_port_range: PortRange,
    /// `aeron.loss.report.buffer.length` (`AERON_LOSS_REPORT_BUFFER_LENGTH`,
    /// `aeronmd.h:402`): how long the loss report file is, before it is aligned
    /// up to the file page size (`aeron_driver.c:346-347`).
    pub loss_report_buffer_length: i64,
    /// `aeron.nak.unicast.delay` (`AERON_NAK_UNICAST_DELAY`, `aeronmd.h:678`):
    /// how long an image waits before asking for a gap it has seen, where its
    /// channel named no `nak-delay=`.
    ///
    /// Clamped up to [`crate::loss_detector::NAK_UNICAST_DELAY_NS`], which is
    /// the reference's own floor (`AERON_NAK_UNICAST_DELAY_NS_MIN`,
    /// `aeron_driver_context.c:224`) — a zero here would be a driver that
    /// asked for every gap the instant it saw it.
    pub nak_unicast_delay_ns: i64,
    /// The incoming interceptors every channel's transports read through, from
    /// `AERON_UDP_CHANNEL_INCOMING_INTERCEPTORS`
    /// ([`crate::media::interceptor`]).
    ///
    /// Resolved once, here, so that a name the reference's own table does not
    /// hold stops the driver at start rather than at the first channel that
    /// would have used it — which is the reference's behaviour too
    /// (`aeron_driver_context.c:1313-1320` is a `goto error`). One
    /// [`crate::media::interceptor::Incoming`] is built from this per
    /// transport, because two of the three keep per-stream state.
    pub incoming_interceptors: Vec<crate::media::interceptor::Interceptor>,
    /// `aeron.driver.connect` (`AERON_DRIVER_CONNECT`, `aeronmd.h:740`):
    /// whether a send endpoint connects its socket to the endpoint its channel
    /// names (`media/aeron_send_channel_endpoint.c:81`).
    pub connect_enabled: bool,
    /// `AERON_UDP_CHANNEL_TRANSPORT_BINDINGS_MEDIA` (`aeronmd.h:748`): what the
    /// UDP data paths run on (`aeron_driver_context.c:1288-1293`). The
    /// conductor's twin is checked and not kept: its one servable value is the
    /// one its only user, the name resolver, always runs on
    /// ([`crate::media::bindings`]).
    pub transport_bindings: crate::media::TransportBindings,
    /// Which media that setting named ([`MediaSelection`]). The bindings above
    /// are the value the driver runs on; this is what the configuration said,
    /// and the binary is what turns one into the other — after the EAL is up,
    /// and before the CnC file exists.
    pub media: MediaSelection,
    /// The DPDK media's own settings, used when [`Self::media`] is
    /// [`MediaSelection::Dpdk`] and ignored otherwise (`design.md` §4.9).
    pub dpdk: DpdkSettings,
    /// `aeron.thread.affinity.use.cpuset.offsets`
    /// (`AERON_THREAD_AFFINITY_USE_CPUSET_OFFSETS`, `aeronmd.h:1037`): whether
    /// the per-agent affinity numbers are offsets into the effective cgroup
    /// cpuset rather than CPU ids (`aeron_driver.c:1369-1385`). **Off by
    /// default** — the numbers stand as written.
    pub thread_affinity_use_cpuset_offsets: bool,
    /// `aeron.thread.affinity.fail.on.validation.errors`
    /// (`AERON_THREAD_AFFINITY_FAIL_ON_VALIDATION_ERRORS`, `aeronmd.h:1041`):
    /// whether a topology complaint stops the driver instead of being printed
    /// (`aeron_driver.c:1337-1360`).
    pub thread_affinity_fail_on_validation_errors: bool,
    /// `aeron.conductor.cpu.affinity` (`AERON_CONDUCTOR_CPU_AFFINITY`,
    /// `aeronmd.h:987`): which CPU **of the cpuset** the conductor takes, by
    /// position — and `-1` to leave it alone
    /// (`aeron_driver_context.c:3643-3655`).
    pub conductor_cpu_affinity: i32,
    /// `aeron.receiver.cpu.affinity` (`aeronmd.h:991`), likewise.
    pub receiver_cpu_affinity: i32,
    /// `aeron.sender.cpu.affinity` (`aeronmd.h:995`), likewise.
    pub sender_cpu_affinity: i32,
    /// `aeron.driver.native.resource.agent.cpu.affinity` (`aeronmd.h:999`),
    /// likewise.
    pub native_resource_agent_cpu_affinity: i32,
    /// How the driver's work is spread over threads (`aeron.threading.mode`).
    pub threading_mode: ThreadingMode,
    /// Which set of names those threads are given (`aeron.thread.naming`).
    pub thread_naming: ThreadNaming,
    /// The conductor slot's idle strategy, and the five others beside it.
    /// Each is read when its runner is built, and a name that is not one of the
    /// six is refused there — the reference refuses at the same point
    /// (`aeron_driver_context.c:1182-1188`).
    pub conductor_idle: IdleStrategySetting,
    pub sender_idle: IdleStrategySetting,
    pub receiver_idle: IdleStrategySetting,
    pub shared_idle: IdleStrategySetting,
    pub shared_network_idle: IdleStrategySetting,
    pub native_resource_agent_idle: IdleStrategySetting,
}

impl Default for DriverConfig {
    /// The reference's defaults, with the one setting it has no default for
    /// left empty: [`DriverConfig::aeron_dir`].
    fn default() -> Self {
        Self {
            aeron_dir: PathBuf::new(),
            nak_unicast_delay_ns: crate::loss_detector::NAK_UNICAST_DELAY_NS,
            incoming_interceptors: Vec::new(),
            dirs_delete_on_start: false,
            dirs_delete_on_shutdown: false,
            warn_if_dirs_exist: false,
            termination: TerminationPolicy::Deny,
            layout: CncLayout::default(),
            client_liveness_timeout_ns: CLIENT_LIVENESS_TIMEOUT_NS_DEFAULT,
            timer_interval_ns: TIMER_INTERVAL_NS_DEFAULT,
            driver_timeout_ms: DRIVER_TIMEOUT_MS_DEFAULT,
            counter_free_to_reuse_ns: COUNTER_FREE_TO_REUSE_NS_DEFAULT,
            ipc_term_buffer_length: IPC_TERM_BUFFER_LENGTH_DEFAULT,
            ipc_mtu_length: IPC_MTU_LENGTH_DEFAULT,
            ipc_publication_window_length: IPC_PUBLICATION_WINDOW_LENGTH_DEFAULT,
            publication_linger_timeout_ns: PUBLICATION_LINGER_TIMEOUT_NS_DEFAULT,
            untethered_window_limit_timeout_ns: UNTETHERED_WINDOW_LIMIT_TIMEOUT_NS_DEFAULT,
            untethered_linger_timeout_ns: UNTETHERED_LINGER_TIMEOUT_NS_DEFAULT,
            untethered_resting_timeout_ns: UNTETHERED_RESTING_TIMEOUT_NS_DEFAULT,
            spies_simulate_connection: SPIES_SIMULATE_CONNECTION_DEFAULT,
            term_buffer_sparse_file: TERM_BUFFER_SPARSE_FILE_DEFAULT,
            perform_storage_checks: PERFORM_STORAGE_CHECKS_DEFAULT,
            low_file_store_warning_threshold: LOW_FILE_STORE_WARNING_THRESHOLD_DEFAULT,
            publication_reserved_session_id_low: PUBLICATION_RESERVED_SESSION_ID_LOW_DEFAULT,
            publication_reserved_session_id_high: PUBLICATION_RESERVED_SESSION_ID_HIGH_DEFAULT,
            socket_buffers: SocketBufferLengths {
                rcvbuf: 0,
                sndbuf: 0,
            },
            term_buffer_length: TERM_BUFFER_LENGTH_DEFAULT,
            mtu_length: MTU_LENGTH_DEFAULT,
            publication_window_length: PUBLICATION_WINDOW_LENGTH_DEFAULT,
            socket_so_rcvbuf: SOCKET_SO_RCVBUF_DEFAULT,
            socket_so_sndbuf: SOCKET_SO_SNDBUF_DEFAULT,
            receiver_io_vector_capacity: RECEIVER_IO_VECTOR_CAPACITY_DEFAULT,
            sender_io_vector_capacity: SENDER_IO_VECTOR_CAPACITY_DEFAULT,
            socket_multicast_ttl: SOCKET_MULTICAST_TTL_DEFAULT,
            socket_tos: SOCKET_TOS_DEFAULT,
            receiver_poll_to_slow_work_ratio: RECEIVER_POLL_TO_SLOW_WORK_RATIO_DEFAULT,
            udp_channel_transport_poller_iteration_threshold:
                UDP_CHANNEL_TRANSPORT_POLLER_ITERATION_THRESHOLD_DEFAULT,
            udp_channel_transport_poller_socket_poll_limit:
                UDP_CHANNEL_TRANSPORT_POLLER_SOCKET_POLL_LIMIT_DEFAULT,
            receiver_group_consideration: RECEIVER_GROUP_CONSIDERATION_DEFAULT,
            receiver_group_tag: RECEIVER_GROUP_TAG_DEFAULT,
            image_liveness_timeout_ns: IMAGE_LIVENESS_TIMEOUT_NS_DEFAULT,
            multicast_flow_control_supplier: MULTICAST_FLOW_CONTROL_SUPPLIER_DEFAULT,
            unicast_flow_control_supplier: UNICAST_FLOW_CONTROL_SUPPLIER_DEFAULT,
            congestion_control_supplier: crate::congestion_control::Supplier::default(),
            cubic_initial_rtt: None,
            cubic_measure_rtt: false,
            cubic_tcp_mode: false,
            flow_control_group_tag: FLOW_CONTROL_GROUP_TAG_DEFAULT,
            flow_control_group_min_size: FLOW_CONTROL_GROUP_MIN_SIZE_DEFAULT,
            flow_control_receiver_timeout_ns: FLOW_CONTROL_RECEIVER_TIMEOUT_NS_DEFAULT,
            nak_multicast_group_size: NAK_MULTICAST_GROUP_SIZE_DEFAULT,
            nak_multicast_max_backoff_ns: NAK_MULTICAST_MAX_BACKOFF_NS_DEFAULT,
            receiver_window_length: RCV_INITIAL_WINDOW_LENGTH_DEFAULT,
            network_publication_max_messages_per_send:
                NETWORK_PUBLICATION_MAX_MESSAGES_PER_SEND_DEFAULT,
            send_to_sm_poll_ratio: SEND_TO_STATUS_POLL_RATIO_DEFAULT,
            status_message_timeout_ns: RCV_STATUS_MESSAGE_TIMEOUT_NS_DEFAULT,
            publication_connection_timeout_ns: PUBLICATION_CONNECTION_TIMEOUT_NS_DEFAULT,
            publication_unblock_timeout_ns: PUBLICATION_UNBLOCK_TIMEOUT_NS_DEFAULT,
            retransmit_unicast_delay_ns: RETRANSMIT_UNICAST_DELAY_NS_DEFAULT,
            retransmit_unicast_linger_ns: RETRANSMIT_UNICAST_LINGER_NS_DEFAULT,
            max_resend: MAX_RESEND_DEFAULT,
            send_data_loss: None,
            receive_data_loss: None,
            debug_resolver_delay_ms: 0,
            stream_session_limit: STREAM_SESSION_LIMIT_DEFAULT,
            name_resolver_supplier: NAME_RESOLVER_SUPPLIER_DEFAULT,
            name_resolver_init_args: None,
            resolver_name: None,
            resolver_interface: None,
            resolver_bootstrap_neighbor: None,
            resolver_neighbor_timeout_ns: RESOLVER_NEIGHBOR_TIMEOUT_NS_DEFAULT,
            resolver_self_resolution_interval_ns: RESOLVER_SELF_RESOLUTION_INTERVAL_NS_DEFAULT,
            resolver_neighbor_resolution_interval_ns:
                RESOLVER_NEIGHBOR_RESOLUTION_INTERVAL_NS_DEFAULT,
            resolver_bootstrap_neighbor_resolution_interval_ns:
                RESOLVER_BOOTSTRAP_NEIGHBOR_RESOLUTION_INTERVAL_NS_DEFAULT,
            name_resolver_threshold_ns: NAME_RESOLVER_THRESHOLD_NS_DEFAULT,
            conductor_cycle_threshold_ns: CYCLE_THRESHOLD_NS_DEFAULT,
            sender_cycle_threshold_ns: CYCLE_THRESHOLD_NS_DEFAULT,
            receiver_cycle_threshold_ns: CYCLE_THRESHOLD_NS_DEFAULT,
            re_resolution_check_interval_ns: RERESOLUTION_CHECK_INTERVAL_NS_DEFAULT,
            // Both default to the kernel's wildcard, which is the state
            // `aeron_wildcard_port_manager_init` leaves them in
            // (`aeron_port_manager.c:54-57`): a driver that named no range is
            // not a driver that named `0 0`, but it behaves as one.
            sender_wildcard_port_range: PortRange::OS_WILDCARD,
            receiver_wildcard_port_range: PortRange::OS_WILDCARD,
            loss_report_buffer_length: LOSS_REPORT_BUFFER_LENGTH_DEFAULT,
            connect_enabled: DRIVER_CONNECT_DEFAULT,
            transport_bindings: crate::media::TransportBindings::Default,
            media: MediaSelection::Default,
            dpdk: DpdkSettings::default(),
            thread_affinity_use_cpuset_offsets: false,
            thread_affinity_fail_on_validation_errors: false,
            conductor_cpu_affinity: CPU_AFFINITY_DEFAULT,
            receiver_cpu_affinity: CPU_AFFINITY_DEFAULT,
            sender_cpu_affinity: CPU_AFFINITY_DEFAULT,
            native_resource_agent_cpu_affinity: CPU_AFFINITY_DEFAULT,
            threading_mode: ThreadingMode::Dedicated,
            thread_naming: ThreadNaming::Classic,
            conductor_idle: IdleStrategySetting::default(),
            sender_idle: IdleStrategySetting::default(),
            receiver_idle: IdleStrategySetting::default(),
            shared_idle: IdleStrategySetting::default(),
            shared_network_idle: IdleStrategySetting::default(),
            native_resource_agent_idle: IdleStrategySetting::sleeping_default(),
        }
    }
}

/// How the driver's work is spread over threads
/// (`aeron_config_parse_threading_mode`, `aeron_driver_context.c:45-71`).
///
/// The four values are the reference's, and each names a set of runners
/// (`aeron_driver.c:1043-1162`): four threads, three, one, or none at all.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThreadingMode {
    /// One thread each, which is the reference's default.
    Dedicated,
    /// The sender and the receiver share one thread, which is what the
    /// reference's own system tests ask for.
    SharedNetwork,
    /// One thread for everything the driver does.
    Shared,
    /// No threads of the driver's own: the caller drives them, and the medium
    /// driver process **refuses to start with it**
    /// (`aeron_driver_start`, `aeron_driver.c:1380-1385`).
    Invoker,
}

impl ThreadingMode {
    pub const DEFAULT: Self = Self::Dedicated;

    /// The mode `value` names, or `None` for one the reference does not know —
    /// which it treats as a typo worth a warning and its default, and this
    /// build refuses, as it does every unparsable value.
    ///
    /// The match is the reference's own: exact and case-sensitive, because its
    /// `strncmp` compares the terminating byte too
    /// (`aeron_driver_context.c:49-68`).
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "DEDICATED" => Some(Self::Dedicated),
            "SHARED_NETWORK" => Some(Self::SharedNetwork),
            "SHARED" => Some(Self::Shared),
            "INVOKER" => Some(Self::Invoker),
            _ => None,
        }
    }

    /// Whether this mode leaves the driver's work to the process's own threads.
    pub const fn is_invoker(self) -> bool {
        matches!(self, Self::Invoker)
    }

    /// The name the reference prints for it (`aeron_driver_threading_mode_to_string`,
    /// `aeron_driver.c:504-520`).
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Dedicated => "DEDICATED",
            Self::SharedNetwork => "SHARED_NETWORK",
            Self::Shared => "SHARED",
            Self::Invoker => "INVOKER",
        }
    }
}

/// The two spellings of the driver's thread names
/// (`aeron_driver_context.h:37-48`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThreadNaming {
    /// `conductor`, `receiver`, `sender`, `aeron-md-nra`, and the two bracketed
    /// names a shared runner uses — the reference's default.
    Classic,
    /// The same roles under the short `aeron-md-*` names.
    New,
}

impl ThreadNaming {
    pub const DEFAULT: Self = Self::Classic;

    /// The naming `value` names, or `None` for one the reference does not know
    /// (`aeron_config_parse_thread_naming`, `aeron_driver_context.c:76-99`).
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "classic" => Some(Self::Classic),
            "new" => Some(Self::New),
            _ => None,
        }
    }
}

/// One slot's idle strategy: the name it answers to and the init args beside
/// it, which the reference reads as two separate settings
/// (`aeron_driver_context.c:1180-1230`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdleStrategySetting {
    /// The name, one of the six `aeron_idle_strategy_load` knows
    /// (`aeron_agent.c:286-294`).
    pub name: String,
    /// What that strategy's initialiser is given, if anything.
    pub init_args: Option<String>,
}

impl IdleStrategySetting {
    /// What five of the driver's six slots default to
    /// (`aeron_driver_context.c:1173-1177`).
    pub const BACKOFF_DEFAULT: &'static str = "backoff";
    /// What the native resource agent defaults to (`:1178`) — it maps files and
    /// resolves names on its own thread, and spinning there is a core nobody
    /// can use.
    pub const NATIVE_RESOURCE_AGENT_DEFAULT_NAME: &'static str = "sleep-ns";

    /// What that strategy sleeps for when nothing named a duration.
    ///
    /// This is the one slot whose default **arguments** are not the strategy's
    /// own. `aeron_idle_strategy_sleeping_init_args` falls back to one
    /// **nanosecond** when it is handed `NULL` (`aeron_agent.c:56-59`), and
    /// reading only that function says this slot sleeps a nanosecond — a busy
    /// spin wearing a sleep's name, burning a core. The reference never lets
    /// that happen: **its caller** overrides the arguments with `"1ms"`
    /// whenever the strategy was not named (`aeron_driver_context.c:1235-1237`),
    /// and Java builds the same one-millisecond strategy outright
    /// (`Configuration.java:2229-2237`).
    pub const NATIVE_RESOURCE_AGENT_DEFAULT_ARGS: &'static str = "1ms";

    /// The strategy this setting names, or `None` when the name is not one of
    /// the six — which the reference refuses to start over
    /// (`aeron_driver_context.c:1182-1188`).
    pub fn strategy(&self) -> Option<crate::idle::Strategy> {
        crate::idle::Strategy::by_name(&self.name, self.init_args.as_deref())
    }
}

/// The native resource agent's default, which is the one slot that is not
/// backoff (`aeron_driver_context.c:1178`).
impl IdleStrategySetting {
    pub fn sleeping_default() -> Self {
        Self {
            name: Self::NATIVE_RESOURCE_AGENT_DEFAULT_NAME.to_owned(),
            init_args: Some(Self::NATIVE_RESOURCE_AGENT_DEFAULT_ARGS.to_owned()),
        }
    }
}

impl Default for IdleStrategySetting {
    fn default() -> Self {
        Self {
            name: Self::BACKOFF_DEFAULT.to_owned(),
            init_args: None,
        }
    }
}

impl DriverConfig {
    /// CUBIC's initial RTT as a duration — the property if it named one, the
    /// reference's 100 µs otherwise (`aeron_congestion_control.c:38`,
    /// `:396-402`).
    ///
    /// # Returns
    ///
    /// `None` when the property named something that is not a duration, which
    /// is the supplier's failure and not the driver's.
    pub fn cubic_initial_rtt_ns(&self) -> Option<i64> {
        match self.cubic_initial_rtt.as_deref() {
            None => Some(crate::congestion_control::INITIAL_RTT_NS_DEFAULT),
            Some(value) => cubic_duration(value),
        }
    }

    /// Read the configuration from `args` (which may include `-D` properties)
    /// and the process environment.
    ///
    /// # Errors
    ///
    /// [`ConfigError`] for a malformed argument, an unparsable value, a value
    /// the reference would reject, or a missing aeron directory.
    pub fn from_args<I>(args: I) -> Result<Self, ConfigError>
    where
        I: IntoIterator<Item = String>,
    {
        let properties = parse_properties(args)?;
        // The environment is read here rather than in `resolve`, because only
        // the process boundary can enumerate it: a `DEEPMSG_DPDK_*` variable
        // the build does not serve is refused the way the C++ media refuses
        // the same name in its environment.
        refuse_unknown_dpdk_environment(std::env::vars())?;
        Self::resolve(&properties, &|name| std::env::var(name).ok())
    }

    /// The testable core of [`DriverConfig::from_args`]: properties and an
    /// environment lookup, with no globals involved.
    ///
    /// # Errors
    ///
    /// As [`DriverConfig::from_args`].
    pub fn resolve(
        properties: &[(String, String)],
        env: &impl Fn(&str) -> Option<String>,
    ) -> Result<Self, ConfigError> {
        let get = |setting: &Setting| lookup(properties, env, setting);

        let aeron_dir = get(&Setting::DIR).ok_or(ConfigError::MissingAeronDir {
            property: Setting::DIR.property,
            env: Setting::DIR.env,
        })?;

        let mut config = Self {
            aeron_dir: PathBuf::from(aeron_dir),
            ..Self::default()
        };

        if let Some(value) = get(&Setting::DIR_DELETE_ON_START) {
            config.dirs_delete_on_start = parse_bool(&Setting::DIR_DELETE_ON_START, &value)?;
        }
        if let Some(value) = get(&Setting::DIR_DELETE_ON_SHUTDOWN) {
            config.dirs_delete_on_shutdown = parse_bool(&Setting::DIR_DELETE_ON_SHUTDOWN, &value)?;
        }
        if let Some(value) = get(&Setting::DIR_WARN_IF_EXISTS) {
            config.warn_if_dirs_exist = parse_bool(&Setting::DIR_WARN_IF_EXISTS, &value)?;
        }
        if let Some(value) = get(&Setting::TERMINATION_VALIDATOR) {
            config.termination = TerminationPolicy::parse(&value)?;
        }

        if let Some(value) = get(&Setting::TO_CONDUCTOR_BUFFER_LENGTH) {
            config.layout.to_driver_length =
                parse_size64(&Setting::TO_CONDUCTOR_BUFFER_LENGTH, &value)?;
        }
        if let Some(value) = get(&Setting::TO_CLIENTS_BUFFER_LENGTH) {
            config.layout.to_clients_length =
                parse_size64(&Setting::TO_CLIENTS_BUFFER_LENGTH, &value)?;
        }
        if let Some(value) = get(&Setting::COUNTERS_VALUES_BUFFER_LENGTH) {
            config.layout.counters_values_length =
                parse_size64(&Setting::COUNTERS_VALUES_BUFFER_LENGTH, &value)?;
        }
        if let Some(value) = get(&Setting::ERROR_BUFFER_LENGTH) {
            config.layout.error_log_length = parse_size64(&Setting::ERROR_BUFFER_LENGTH, &value)?;
        }
        if let Some(value) = get(&Setting::THREAD_AFFINITY_USE_CPUSET_OFFSETS) {
            config.thread_affinity_use_cpuset_offsets =
                parse_bool(&Setting::THREAD_AFFINITY_USE_CPUSET_OFFSETS, &value)?;
        }
        if let Some(value) = get(&Setting::THREAD_AFFINITY_FAIL_ON_VALIDATION_ERRORS) {
            config.thread_affinity_fail_on_validation_errors =
                parse_bool(&Setting::THREAD_AFFINITY_FAIL_ON_VALIDATION_ERRORS, &value)?;
        }
        for (setting, field) in [
            (
                Setting::CONDUCTOR_CPU_AFFINITY,
                &mut config.conductor_cpu_affinity,
            ),
            (
                Setting::RECEIVER_CPU_AFFINITY,
                &mut config.receiver_cpu_affinity,
            ),
            (
                Setting::SENDER_CPU_AFFINITY,
                &mut config.sender_cpu_affinity,
            ),
            (
                Setting::NATIVE_RESOURCE_AGENT_CPU_AFFINITY,
                &mut config.native_resource_agent_cpu_affinity,
            ),
        ] {
            if let Some(value) = get(&setting) {
                *field = parse_count(&setting, &value).and_then(|count| {
                    i32::try_from(count).map_err(|_| ConfigError::OutOfRange {
                        name: setting.property,
                        value: value.clone(),
                    })
                })?;
            }
        }
        if let Some(value) = get(&Setting::DRIVER_CONNECT) {
            config.connect_enabled = parse_bool(&Setting::DRIVER_CONNECT, &value)?;
        }

        // The two settings whose value is **code**: the reference loads a
        // library or looks up a symbol and fails its context init when it
        // cannot (`aeron_driver_context.c:546-553`, `:572-578`). This build
        // does neither — ADR-0002 keeps FFI out — so a deployment that names
        // one gets the failure the reference would give it, with the reason
        // said out loud rather than the setting quietly dropped.
        for setting in [
            Setting::DRIVER_DYNAMIC_LIBRARIES,
            Setting::AGENT_ON_START_FUNCTION,
        ] {
            if get(&setting).is_some_and(|value| !value.is_empty()) {
                return Err(ConfigError::DynamicLoadingNotSupported {
                    property: setting.property,
                });
            }
        }

        // **A `deepmsg.dpdk.*` name this build does not serve is refused**,
        // like the C++ media refuses one, and before anything is read from it:
        // a name silently ignored is a switch silently ignored (2026-11-25).
        refuse_unknown_dpdk_properties(properties)?;

        let media_named = get(&Setting::UDP_CHANNEL_TRANSPORT_BINDINGS_MEDIA);
        if let Some(value) = media_named.as_deref() {
            config.media = parse_media(&Setting::UDP_CHANNEL_TRANSPORT_BINDINGS_MEDIA, value)?;
        }
        parse_dpdk(&get, &mut config.dpdk)?;
        if let Some(value) = get(&Setting::DPDK_ENABLED) {
            let enabled = parse_bool(&Setting::DPDK_ENABLED, &value)?;
            config.media = switched_media(config.media, media_named.is_some(), enabled, &value)?;
        }
        if let Some(value) = get(&Setting::CONDUCTOR_UDP_CHANNEL_TRANSPORT_BINDINGS_MEDIA) {
            parse_transport_bindings(
                &Setting::CONDUCTOR_UDP_CHANNEL_TRANSPORT_BINDINGS_MEDIA,
                &value,
            )?;
        }

        if let Some(value) = get(&Setting::LOSS_REPORT_BUFFER_LENGTH) {
            config.loss_report_buffer_length =
                i64::try_from(parse_size64(&Setting::LOSS_REPORT_BUFFER_LENGTH, &value)?).map_err(
                    |_| ConfigError::OutOfRange {
                        name: Setting::LOSS_REPORT_BUFFER_LENGTH.property,
                        value,
                    },
                )?;
        }
        if let Some(value) = get(&Setting::FILE_PAGE_SIZE) {
            config.layout.page_size = parse_size64(&Setting::FILE_PAGE_SIZE, &value)?;
        }
        if let Some(value) = get(&Setting::NAK_UNICAST_DELAY) {
            config.nak_unicast_delay_ns = parse_duration_ns(&Setting::NAK_UNICAST_DELAY, &value)?
                .max(crate::loss_detector::NAK_UNICAST_DELAY_NS);
        }
        if let Some(value) = get(&Setting::CLIENT_LIVENESS_TIMEOUT) {
            config.client_liveness_timeout_ns =
                parse_duration_ns(&Setting::CLIENT_LIVENESS_TIMEOUT, &value)?;
        }
        if let Some(value) = get(&Setting::TIMER_INTERVAL) {
            config.timer_interval_ns = parse_duration_ns(&Setting::TIMER_INTERVAL, &value)?;
        }
        if let Some(value) = get(&Setting::DRIVER_TIMEOUT) {
            config.driver_timeout_ms = parse_count(&Setting::DRIVER_TIMEOUT, &value)?;
        }
        if let Some(value) = get(&Setting::COUNTER_FREE_TO_REUSE_TIMEOUT) {
            config.counter_free_to_reuse_ns =
                parse_duration_ns(&Setting::COUNTER_FREE_TO_REUSE_TIMEOUT, &value)?;
        }

        // The publication settings: what a channel URI's parameters override,
        // and therefore the values a log buffer's metadata is written from
        // when a URI says nothing.
        if let Some(value) = get(&Setting::IPC_TERM_BUFFER_LENGTH) {
            let length = parse_size64(&Setting::IPC_TERM_BUFFER_LENGTH, &value)?;
            config.ipc_term_buffer_length =
                publication_params::check_term_length(u64::try_from(length).unwrap_or(u64::MAX))
                    .map_err(|_| ConfigError::OutOfRange {
                        name: Setting::IPC_TERM_BUFFER_LENGTH.property,
                        value,
                    })?;
        }
        if let Some(value) = get(&Setting::IPC_MTU_LENGTH) {
            let mtu = parse_size64(&Setting::IPC_MTU_LENGTH, &value)?;
            config.ipc_mtu_length = publication_params::check_mtu(
                u64::try_from(mtu).unwrap_or(u64::MAX),
            )
            .map_err(|_| ConfigError::OutOfRange {
                name: Setting::IPC_MTU_LENGTH.property,
                value,
            })?;
        }
        if let Some(value) = get(&Setting::IPC_PUBLICATION_WINDOW_LENGTH) {
            let window = parse_size64(&Setting::IPC_PUBLICATION_WINDOW_LENGTH, &value)?;
            config.ipc_publication_window_length =
                i32::try_from(window).map_err(|_| ConfigError::OutOfRange {
                    name: Setting::IPC_PUBLICATION_WINDOW_LENGTH.property,
                    value,
                })?;
        }
        if let Some(value) = get(&Setting::PUBLICATION_LINGER_TIMEOUT) {
            config.publication_linger_timeout_ns =
                parse_duration_ns(&Setting::PUBLICATION_LINGER_TIMEOUT, &value)?;
        }
        if let Some(value) = get(&Setting::PUBLICATION_UNBLOCK_TIMEOUT) {
            config.publication_unblock_timeout_ns =
                parse_duration_ns(&Setting::PUBLICATION_UNBLOCK_TIMEOUT, &value)?;
        }
        if let Some(value) = get(&Setting::PUBLICATION_CONNECTION_TIMEOUT) {
            config.publication_connection_timeout_ns =
                parse_duration_ns(&Setting::PUBLICATION_CONNECTION_TIMEOUT, &value)?;
        }
        if let Some(value) = get(&Setting::DRIVER_STREAM_SESSION_LIMIT) {
            // The reference holds this one as an `int32_t`
            // (`aeron_config_parse_int32`, `aeron_driver_context.c:1145-1148`),
            // so a value the type cannot hold — or a negative one, which is not
            // a count — is refused rather than wrapped.
            config.stream_session_limit =
                usize::try_from(parse_count(&Setting::DRIVER_STREAM_SESSION_LIMIT, &value)?)
                    .map_err(|_| ConfigError::OutOfRange {
                        name: Setting::DRIVER_STREAM_SESSION_LIMIT.property,
                        value: value.clone(),
                    })?;
        }
        if let Some(value) = get(&Setting::UNTETHERED_WINDOW_LIMIT_TIMEOUT) {
            config.untethered_window_limit_timeout_ns =
                parse_duration_ns(&Setting::UNTETHERED_WINDOW_LIMIT_TIMEOUT, &value)?;
        }
        if let Some(value) = get(&Setting::UNTETHERED_LINGER_TIMEOUT) {
            config.untethered_linger_timeout_ns =
                parse_duration_ns(&Setting::UNTETHERED_LINGER_TIMEOUT, &value)?;
        }
        if let Some(value) = get(&Setting::UNTETHERED_RESTING_TIMEOUT) {
            config.untethered_resting_timeout_ns =
                parse_duration_ns(&Setting::UNTETHERED_RESTING_TIMEOUT, &value)?;
        }
        if let Some(value) = get(&Setting::TERM_BUFFER_SPARSE_FILE) {
            config.term_buffer_sparse_file = parse_bool(&Setting::TERM_BUFFER_SPARSE_FILE, &value)?;
        }
        if let Some(value) = get(&Setting::PERFORM_STORAGE_CHECKS) {
            config.perform_storage_checks = parse_bool(&Setting::PERFORM_STORAGE_CHECKS, &value)?;
        }
        if let Some(value) = get(&Setting::LOW_FILE_STORE_WARNING_THRESHOLD) {
            config.low_file_store_warning_threshold = u64::try_from(parse_size64(
                &Setting::LOW_FILE_STORE_WARNING_THRESHOLD,
                &value,
            )?)
            .map_err(|_| ConfigError::OutOfRange {
                name: Setting::LOW_FILE_STORE_WARNING_THRESHOLD.property,
                value,
            })?;
        }
        if let Some(value) = get(&Setting::PUBLICATION_RESERVED_SESSION_ID_LOW) {
            let id = parse_count(&Setting::PUBLICATION_RESERVED_SESSION_ID_LOW, &value)?;
            config.publication_reserved_session_id_low =
                i32::try_from(id).map_err(|_| ConfigError::OutOfRange {
                    name: Setting::PUBLICATION_RESERVED_SESSION_ID_LOW.property,
                    value,
                })?;
        }
        if let Some(value) = get(&Setting::PUBLICATION_RESERVED_SESSION_ID_HIGH) {
            let id = parse_count(&Setting::PUBLICATION_RESERVED_SESSION_ID_HIGH, &value)?;
            config.publication_reserved_session_id_high =
                i32::try_from(id).map_err(|_| ConfigError::OutOfRange {
                    name: Setting::PUBLICATION_RESERVED_SESSION_ID_HIGH.property,
                    value,
                })?;
        }

        // The network side's settings, each bounded the way the reference
        // bounds it in `aeron_driver_context.c`. The bounds are the reference's
        // `min`/`max` arguments rather than this build's own invention: a
        // deployment that names a value the reference would have refused gets
        // the same refusal here, and one it would have accepted gets in.
        if let Some(value) = get(&Setting::TERM_BUFFER_LENGTH) {
            config.term_buffer_length = parse_bounded_size32(
                &Setting::TERM_BUFFER_LENGTH,
                &value,
                1024,
                u64::try_from(i32::MAX).unwrap_or(u64::MAX),
            )?;
        }
        if let Some(value) = get(&Setting::MTU_LENGTH) {
            config.mtu_length = parse_bounded_size32(
                &Setting::MTU_LENGTH,
                &value,
                u64::try_from(crate::protocol::DataFrame::LENGTH).unwrap_or(u64::MAX),
                crate::publication_params::MAX_UDP_PAYLOAD_LENGTH,
            )?;
        }
        if let Some(value) = get(&Setting::PUBLICATION_WINDOW_LENGTH) {
            config.publication_window_length = parse_bounded_size32(
                &Setting::PUBLICATION_WINDOW_LENGTH,
                &value,
                0,
                u64::try_from(deepmsg_core::logbuffer::descriptor::TERM_MAX_LENGTH)
                    .unwrap_or(u64::MAX),
            )?;
        }
        if let Some(value) = get(&Setting::SOCKET_SO_RCVBUF) {
            config.socket_so_rcvbuf = parse_bounded_size32(
                &Setting::SOCKET_SO_RCVBUF,
                &value,
                0,
                u64::try_from(i32::MAX).unwrap_or(u64::MAX),
            )?;
        }
        if let Some(value) = get(&Setting::SOCKET_SO_SNDBUF) {
            config.socket_so_sndbuf = parse_bounded_size32(
                &Setting::SOCKET_SO_SNDBUF,
                &value,
                0,
                u64::try_from(i32::MAX).unwrap_or(u64::MAX),
            )?;
        }
        if let Some(value) = get(&Setting::RECEIVER_IO_VECTOR_CAPACITY) {
            config.receiver_io_vector_capacity = parse_bounded_usize(
                &Setting::RECEIVER_IO_VECTOR_CAPACITY,
                &value,
                1,
                u64::try_from(IO_VECTOR_CAPACITY_MAX).unwrap_or(u64::MAX),
            )?;
        }
        if let Some(value) = get(&Setting::SENDER_IO_VECTOR_CAPACITY) {
            config.sender_io_vector_capacity = parse_bounded_usize(
                &Setting::SENDER_IO_VECTOR_CAPACITY,
                &value,
                1,
                u64::try_from(IO_VECTOR_CAPACITY_MAX).unwrap_or(u64::MAX),
            )?;
        }
        if let Some(value) = get(&Setting::NETWORK_PUBLICATION_MAX_MESSAGES_PER_SEND) {
            // The reference's bounds (`aeron_driver_context.c:1128-1133`), and
            // its setter clamps to the same pair (`:3479-3485`). The batch may
            // not exceed the sender's io vector capacity either, but that pair
            // is checked at driver init (`aeron_driver.c:902-908`), not here.
            config.network_publication_max_messages_per_send = parse_bounded_usize(
                &Setting::NETWORK_PUBLICATION_MAX_MESSAGES_PER_SEND,
                &value,
                1,
                u64::try_from(NETWORK_PUBLICATION_MAX_MESSAGES_PER_SEND_LIMIT).unwrap_or(u64::MAX),
            )?;
        }
        if let Some(value) = get(&Setting::SOCKET_MULTICAST_TTL) {
            // The reference's bounds are a `uint8_t`'s: `0..255`, refused
            // rather than clamped (`aeron_driver_context.c:775-779`).
            config.socket_multicast_ttl = u8::try_from(parse_bounded_size32(
                &Setting::SOCKET_MULTICAST_TTL,
                &value,
                0,
                255,
            )?)
            .unwrap_or(SOCKET_MULTICAST_TTL_DEFAULT);
        }
        if let Some(value) = get(&Setting::SOCKET_TOS) {
            // The reference's parse has `-1` as the default and `0..=255` as
            // the accepted explicit range; we accept the null value explicitly
            // too, which is what a caller writing it means.
            config.socket_tos = if value.trim() == "-1" {
                SOCKET_TOS_DEFAULT
            } else {
                parse_bounded_size32(&Setting::SOCKET_TOS, &value, 0, 255)?
            };
        }
        if let Some(value) = get(&Setting::RECEIVER_POLL_TO_SLOW_WORK_RATIO) {
            config.receiver_poll_to_slow_work_ratio = parse_bounded_usize(
                &Setting::RECEIVER_POLL_TO_SLOW_WORK_RATIO,
                &value,
                1,
                u64::try_from(i32::MAX).unwrap_or(u64::MAX),
            )?;
        }
        if let Some(value) = get(&Setting::UDP_CHANNEL_TRANSPORT_POLLER_ITERATION_THRESHOLD) {
            config.udp_channel_transport_poller_iteration_threshold = parse_bounded_usize(
                &Setting::UDP_CHANNEL_TRANSPORT_POLLER_ITERATION_THRESHOLD,
                &value,
                0,
                u64::try_from(usize::MAX).unwrap_or(u64::MAX),
            )?;
        }
        if let Some(value) = get(&Setting::UDP_CHANNEL_TRANSPORT_POLLER_SOCKET_POLL_LIMIT) {
            config.udp_channel_transport_poller_socket_poll_limit = parse_bounded_usize(
                &Setting::UDP_CHANNEL_TRANSPORT_POLLER_SOCKET_POLL_LIMIT,
                &value,
                1,
                16,
            )?;
        }
        if let Some(value) = get(&Setting::NAK_MULTICAST_GROUP_SIZE) {
            // Bounded where the reference bounds it (`:968-973`, one to
            // `INT32_MAX`): a group of nobody is a backoff with no scale.
            config.nak_multicast_group_size = usize::try_from(parse_bounded_size32(
                &Setting::NAK_MULTICAST_GROUP_SIZE,
                &value,
                1,
                u64::try_from(i32::MAX).unwrap_or(u64::MAX),
            )?)
            .unwrap_or(NAK_MULTICAST_GROUP_SIZE_DEFAULT);
        }
        if let Some(value) = get(&Setting::NAK_MULTICAST_MAX_BACKOFF) {
            // The reference's lower bound is a microsecond (`:975-980`);
            // above it there is none worth naming.
            let backoff = parse_duration_ns(&Setting::NAK_MULTICAST_MAX_BACKOFF, &value)?;
            if backoff < NAK_MULTICAST_MAX_BACKOFF_NS_MIN {
                return Err(ConfigError::OutOfRange {
                    name: Setting::NAK_MULTICAST_MAX_BACKOFF.property,
                    value,
                });
            }
            config.nak_multicast_max_backoff_ns = backoff;
        }
        if let Some(value) = get(&Setting::MULTICAST_FLOWCONTROL_SUPPLIER) {
            config.multicast_flow_control_supplier =
                parse_supplier(&Setting::MULTICAST_FLOWCONTROL_SUPPLIER, &value)?;
        }
        if let Some(value) = get(&Setting::UNICAST_FLOWCONTROL_SUPPLIER) {
            config.unicast_flow_control_supplier =
                parse_supplier(&Setting::UNICAST_FLOWCONTROL_SUPPLIER, &value)?;
        }
        // The three cubic settings, carried rather than parsed: see
        // `cubic_initial_rtt`. The two booleans are parsed here like every
        // other boolean property, which is the one place this build is
        // stricter than the reference's prefix comparison (see `parse_bool`).
        if let Some(value) = get(&Setting::CONGESTIONCONTROL_SUPPLIER) {
            // A name the reference's table does not carry is a **driver that
            // does not start** (`aeron_driver_context.c:586-592`'s `goto
            // error`), not an image that fails later.
            config.congestion_control_supplier =
                parse_congestion_control_supplier(&Setting::CONGESTIONCONTROL_SUPPLIER, &value)?;
        }
        if let Some(value) = get(&Setting::CUBIC_INITIAL_RTT) {
            config.cubic_initial_rtt = Some(value);
        }
        if let Some(value) = get(&Setting::CUBIC_MEASURE_RTT) {
            config.cubic_measure_rtt = parse_bool(&Setting::CUBIC_MEASURE_RTT, &value)?;
        }
        if let Some(value) = get(&Setting::CUBIC_TCP_MODE) {
            config.cubic_tcp_mode = parse_bool(&Setting::CUBIC_TCP_MODE, &value)?;
        }
        if let Some(value) = get(&Setting::IMAGE_LIVENESS_TIMEOUT) {
            config.image_liveness_timeout_ns =
                parse_duration_ns(&Setting::IMAGE_LIVENESS_TIMEOUT, &value)?;
        }
        if let Some(value) = get(&Setting::THREADING_MODE) {
            config.threading_mode =
                ThreadingMode::parse(&value).ok_or(ConfigError::UnknownThreadingMode {
                    value: value.clone(),
                })?;
        }
        if let Some(value) = get(&Setting::THREAD_NAMING) {
            config.thread_naming =
                ThreadNaming::parse(&value).ok_or(ConfigError::UnknownThreadNaming {
                    value: value.clone(),
                })?;
        }

        config.conductor_idle = idle_strategy(
            &get,
            IdleStrategySetting::BACKOFF_DEFAULT,
            &Setting::CONDUCTOR_IDLE_STRATEGY,
            &Setting::CONDUCTOR_IDLE_STRATEGY_INIT_ARGS,
            None,
        )?;
        config.sender_idle = idle_strategy(
            &get,
            IdleStrategySetting::BACKOFF_DEFAULT,
            &Setting::SENDER_IDLE_STRATEGY,
            &Setting::SENDER_IDLE_STRATEGY_INIT_ARGS,
            None,
        )?;
        config.receiver_idle = idle_strategy(
            &get,
            IdleStrategySetting::BACKOFF_DEFAULT,
            &Setting::RECEIVER_IDLE_STRATEGY,
            &Setting::RECEIVER_IDLE_STRATEGY_INIT_ARGS,
            None,
        )?;
        config.shared_idle = idle_strategy(
            &get,
            IdleStrategySetting::BACKOFF_DEFAULT,
            &Setting::SHARED_IDLE_STRATEGY,
            &Setting::SHARED_IDLE_STRATEGY_INIT_ARGS,
            None,
        )?;
        config.shared_network_idle = idle_strategy(
            &get,
            IdleStrategySetting::BACKOFF_DEFAULT,
            &Setting::SHARED_NETWORK_IDLE_STRATEGY,
            &Setting::SHARED_NETWORK_IDLE_STRATEGY_INIT_ARGS,
            None,
        )?;
        // The native resource agent is the one slot whose default arguments are
        // not the strategy's own (`aeron_driver_context.c:1235-1237`).
        config.native_resource_agent_idle = idle_strategy(
            &get,
            IdleStrategySetting::NATIVE_RESOURCE_AGENT_DEFAULT_NAME,
            &Setting::NATIVE_RESOURCE_AGENT_IDLE_STRATEGY,
            &Setting::NATIVE_RESOURCE_AGENT_IDLE_STRATEGY_INIT_ARGS,
            Some(IdleStrategySetting::NATIVE_RESOURCE_AGENT_DEFAULT_ARGS),
        )?;
        if let Some(value) = get(&Setting::FLOW_CONTROL_GROUP_TAG) {
            config.flow_control_group_tag = parse_count(&Setting::FLOW_CONTROL_GROUP_TAG, &value)?;
        }
        if let Some(value) = get(&Setting::FLOW_CONTROL_GROUP_MIN_SIZE) {
            // `aeron_config_parse_int32` refuses a value the type cannot hold
            // rather than wrapping it (`aeron_driver_context.c:251-292`).
            config.flow_control_group_min_size =
                i32::try_from(parse_count(&Setting::FLOW_CONTROL_GROUP_MIN_SIZE, &value)?)
                    .map_err(|_| ConfigError::OutOfRange {
                        name: Setting::FLOW_CONTROL_GROUP_MIN_SIZE.property,
                        value: value.clone(),
                    })?;
        }
        if let Some(value) = get(&Setting::FLOW_CONTROL_RECEIVER_TIMEOUT) {
            config.flow_control_receiver_timeout_ns =
                parse_duration_ns(&Setting::FLOW_CONTROL_RECEIVER_TIMEOUT, &value)?;
        }
        if let Some(value) = get(&Setting::RECEIVER_GROUP_TAG) {
            config.receiver_group_tag = Some(parse_count(&Setting::RECEIVER_GROUP_TAG, &value)?);
        }
        if let Some(value) = get(&Setting::RECEIVER_GROUP_CONSIDERATION) {
            config.receiver_group_consideration =
                InferableBoolean::parse(Some(&value), RECEIVER_GROUP_CONSIDERATION_DEFAULT);
        }
        if let Some(value) = get(&Setting::RCV_INITIAL_WINDOW_LENGTH) {
            config.receiver_window_length = parse_bounded_size32(
                &Setting::RCV_INITIAL_WINDOW_LENGTH,
                &value,
                256,
                u64::try_from(i32::MAX).unwrap_or(u64::MAX),
            )?;
        }
        if let Some(value) = get(&Setting::RCV_STATUS_MESSAGE_TIMEOUT) {
            let timeout = parse_duration_ns(&Setting::RCV_STATUS_MESSAGE_TIMEOUT, &value)?;
            if timeout < 1_000 {
                return Err(ConfigError::OutOfRange {
                    name: Setting::RCV_STATUS_MESSAGE_TIMEOUT.property,
                    value,
                });
            }
            config.status_message_timeout_ns = timeout;
        }
        if let Some(value) = get(&Setting::SEND_TO_STATUS_POLL_RATIO) {
            // The reference reads up to `INT32_MAX` and casts to `uint8_t`, so
            // `256` arrives as zero polls between passes. This refuses it
            // instead: a value that means a different value is worse than an
            // error (the same rule `parse_bool` follows).
            let ratio = parse_count(&Setting::SEND_TO_STATUS_POLL_RATIO, &value)?;
            if !(1..=i64::from(u8::MAX)).contains(&ratio) {
                return Err(ConfigError::OutOfRange {
                    name: Setting::SEND_TO_STATUS_POLL_RATIO.property,
                    value,
                });
            }
            config.send_to_sm_poll_ratio = u8::try_from(ratio).unwrap_or(1);
        }
        if let Some(value) = get(&Setting::SPIES_SIMULATE_CONNECTION) {
            config.spies_simulate_connection =
                parse_bool(&Setting::SPIES_SIMULATE_CONNECTION, &value)?;
        }
        if let Some(value) = get(&Setting::MAX_RESEND) {
            // `AERON_RETRANSMIT_HANDLER_MAX_RESEND_MAX` (`aeron_retransmit_handler.h:43`).
            let resend = parse_count(&Setting::MAX_RESEND, &value)?;
            if !(1..=256).contains(&resend) {
                return Err(ConfigError::OutOfRange {
                    name: Setting::MAX_RESEND.property,
                    value,
                });
            }
            #[allow(clippy::cast_possible_truncation)] // bounded by 256 above
            {
                config.max_resend = resend as i32;
            }
        }

        if let Some(value) = get(&Setting::DEBUG_RESOLVER_DELAY_MILLIS) {
            // Zero delays nothing, which is what leaving it unset means; the
            // count is milliseconds, and a negative one fails the conversion
            // rather than wrapping into a long delay.
            match u64::try_from(parse_count(&Setting::DEBUG_RESOLVER_DELAY_MILLIS, &value)?) {
                Ok(delay) => config.debug_resolver_delay_ms = delay,
                Err(_) => {
                    return Err(ConfigError::OutOfRange {
                        name: Setting::DEBUG_RESOLVER_DELAY_MILLIS.property,
                        value,
                    });
                }
            }
        }

        config.send_data_loss = send_data_loss(&get)?;

        config.receive_data_loss = receive_data_loss(&get)?;

        if let Some(value) = get(&Setting::NAME_RESOLVER_SUPPLIER) {
            config.name_resolver_supplier = crate::name_resolver::Supplier::from_name(&value)
                .ok_or_else(|| ConfigError::UnknownSupplier {
                    name: Setting::NAME_RESOLVER_SUPPLIER.property,
                    value: value.clone(),
                })?;
        }

        // Carried as it was written, not parsed: the CSV table's own `init`
        // reads it (`aeron_csv_table_name_resolver.c:110-160`), and a table
        // that will not parse is a resolver that will not build rather than a
        // driver that will not start (`aeron_driver_context.c:606` reads the
        // string and nothing else).
        config.name_resolver_init_args = get(&Setting::NAME_RESOLVER_INIT_ARGS);
        config.resolver_name = get(&Setting::DRIVER_RESOLVER_NAME);
        config.resolver_interface = get(&Setting::DRIVER_RESOLVER_INTERFACE);
        config.resolver_bootstrap_neighbor = get(&Setting::DRIVER_RESOLVER_BOOTSTRAP_NEIGHBOR);

        for (setting, field) in [
            (
                &Setting::DRIVER_RESOLVER_NEIGHBOR_TIMEOUT,
                &mut config.resolver_neighbor_timeout_ns,
            ),
            (
                &Setting::DRIVER_RESOLVER_SELF_RESOLUTION_INTERVAL,
                &mut config.resolver_self_resolution_interval_ns,
            ),
            (
                &Setting::DRIVER_RESOLVER_NEIGHBOR_RESOLUTION_INTERVAL,
                &mut config.resolver_neighbor_resolution_interval_ns,
            ),
            (
                &Setting::DRIVER_RESOLVER_BOOTSTRAP_NEIGHBOR_RESOLUTION_INTERVAL,
                &mut config.resolver_bootstrap_neighbor_resolution_interval_ns,
            ),
        ] {
            if let Some(value) = get(setting) {
                let parsed = parse_duration_ns(setting, &value)?;

                // The four intervals are read with a floor of a millisecond
                // (`aeron_config_parse_duration_ns(..., 1000 * 1000, INT64_MAX)`,
                // `aeron_driver_context.c:616-643`), which is what stops a
                // resolver that gossips in a busy loop.
                if parsed < RESOLVER_INTERVAL_NS_MIN {
                    return Err(ConfigError::OutOfRange {
                        name: setting.property,
                        value,
                    });
                }

                *field = parsed;
            }
        }

        // The threshold is read with **no** floor (`:1089-1095`), which is not
        // an oversight in the reference: the test that counts what a slow
        // resolution costs sets it to one nanosecond
        // (`NameReResolutionTest.java`, `nameResolverThresholdNs(1)`).
        if let Some(value) = get(&Setting::DRIVER_NAME_RESOLVER_THRESHOLD) {
            config.name_resolver_threshold_ns =
                parse_duration_ns(&Setting::DRIVER_NAME_RESOLVER_THRESHOLD, &value)?;
        }

        // The three duty-cycle thresholds, read the same way and with no floor
        // of their own (`aeron_driver_context.c:1061-1083`). The harness sends
        // them as **bare nanosecond counts** — `String.valueOf(
        // context.conductorCycleThresholdNs())` (`CTestMediaDriver.java:294-296`)
        // — which is what a suffix-less duration means here (and in
        // `aeron_parse_duration_ns`).
        for (setting, field) in [
            (
                Setting::DRIVER_CONDUCTOR_CYCLE_THRESHOLD,
                &mut config.conductor_cycle_threshold_ns,
            ),
            (
                Setting::DRIVER_SENDER_CYCLE_THRESHOLD,
                &mut config.sender_cycle_threshold_ns,
            ),
            (
                Setting::DRIVER_RECEIVER_CYCLE_THRESHOLD,
                &mut config.receiver_cycle_threshold_ns,
            ),
        ] {
            if let Some(value) = get(&setting) {
                *field = parse_duration_ns(&setting, &value)?;
            }
        }

        // And so is the re-resolution interval, whose minimum is zero for the
        // same reason (`:1024-1028`): zero is how a deployment turns the whole
        // feature off, and the reference's two loops test for it
        // (`aeron_driver_sender.c:183`).
        if let Some(value) = get(&Setting::DRIVER_RERESOLUTION_CHECK_INTERVAL) {
            config.re_resolution_check_interval_ns =
                parse_duration_ns(&Setting::DRIVER_RERESOLUTION_CHECK_INTERVAL, &value)?;
        }

        // The two wildcard ranges are read as text and parsed here, which is
        // where the reference reads them too: a range that will not parse
        // fails the driver's start-up rather than the channel that needed it
        // (`aeron_driver_context.c:1088-1112`, whose `goto error` is the whole
        // of what its `AERON_APPEND_ERR` is for).
        for (setting, field) in [
            (
                &Setting::SENDER_WILDCARD_PORT_RANGE,
                &mut config.sender_wildcard_port_range,
            ),
            (
                &Setting::RECEIVER_WILDCARD_PORT_RANGE,
                &mut config.receiver_wildcard_port_range,
            ),
        ] {
            if let Some(value) = get(setting) {
                *field = PortRange::parse(&value).map_err(|reason| ConfigError::PortRange {
                    name: setting.property,
                    value,
                    reason,
                })?;
            }
        }

        // A resolver that gossips needs a name: its own name is what it
        // announces, and the reference refuses the start-up rather than
        // running one that can only answer other people's questions
        // (`aeron_driver_context.c:608-615`, the only cross-field check in
        // this group).
        if config.resolver_interface.is_some()
            && config
                .resolver_name
                .as_ref()
                .is_none_or(|name| name.is_empty())
        {
            return Err(ConfigError::ResolverNameRequired);
        }

        // The one setting that is not read from anywhere: the kernel is asked.
        // It is here rather than in the conductor because it belongs with the
        // values a log buffer is written from, and it is asked once.
        config.socket_buffers = sys::default_socket_buffers().unwrap_or(SocketBufferLengths {
            rcvbuf: 0,
            sndbuf: 0,
        });

        // The lengths come from six independent settings, so the range checks
        // have to run after all of them are in place. This is the same
        // validation `CncFile::create` performs; running it here as well means
        // a bad value is reported before the directory is touched.
        config.layout.validate().map_err(ConfigError::Layout)?;

        // A tier period is a cadence, and everything above an hour is a typo
        // rather than a configuration. It also keeps every deadline this
        // driver computes provably inside an `i64`: the reference parses its
        // own interval up to `INT64_MAX` and then adds it to a nanosecond
        // clock, which is where a value like 8e18 turns into a wrapped
        // deadline and a driver that busy-spins a core while looking healthy.
        if config.timer_interval_ns <= 0 || config.timer_interval_ns > MAX_TIMER_INTERVAL_NS {
            return Err(ConfigError::OutOfRange {
                name: Setting::TIMER_INTERVAL.property,
                value: config.timer_interval_ns.to_string(),
            });
        }

        if config.driver_timeout_ms <= 0 {
            return Err(ConfigError::OutOfRange {
                name: Setting::DRIVER_TIMEOUT.property,
                value: config.driver_timeout_ms.to_string(),
            });
        }

        // `aeron_driver_validate_unblock_timeout` (`aeron_driver_context.c:1558-1581`)
        // is two rules and this is its first: a publication is only unblocked
        // for a client the driver has already given up on, so the unblock
        // window has to be the longer of the two. Its second rule — liveness
        // above the timer tier — is the check just below.
        if config.publication_unblock_timeout_ns <= config.client_liveness_timeout_ns {
            return Err(ConfigError::OutOfRange {
                name: Setting::PUBLICATION_UNBLOCK_TIMEOUT.property,
                value: config.publication_unblock_timeout_ns.to_string(),
            });
        }

        // The liveness window is written into the CnC metadata and every
        // compatible client derives its keepalive contract from it, so a value
        // that is zero, negative, or no longer than the tier that checks it is
        // a promise the driver cannot keep. The reference refuses both
        // (`aeron_driver_context.c:1570-1577`).
        if config.client_liveness_timeout_ns <= 0
            || config.client_liveness_timeout_ns <= config.timer_interval_ns
        {
            return Err(ConfigError::OutOfRange {
                name: Setting::CLIENT_LIVENESS_TIMEOUT.property,
                value: config.client_liveness_timeout_ns.to_string(),
            });
        }

        // The UDP channel's interceptors. The reference reads both lists here
        // too, and **fails its context init** on a name its table does not hold
        // (`aeron_driver_context.c:1304-1320`): a driver that came up without
        // the loss injection a deployment asked for would report losses that
        // never happened. None of the three it compiles in has an outgoing
        // half, so an outgoing list is always such a name.
        config.incoming_interceptors =
            crate::media::interceptor::resolve_incoming(env).map_err(ConfigError::Interceptor)?;
        crate::media::interceptor::refuse_outgoing(env).map_err(ConfigError::Interceptor)?;

        Ok(config)
    }
}

/// One setting, under both of the names it answers to.
///
/// The environment names are the reference's own strings
/// (`aeron-driver/src/main/c/aeronmd.h`), and one of them is *not* the property
/// name in capitals: `aeron.flow.control.group.tag`
/// (`aeron-driver/src/main/java/io/aeron/driver/Configuration.java:1026`) is
/// `AERON_FLOW_CONTROL_GROUP_TAG` (`:559`), not anything respelled from
/// `group.tag`. That is why this is a table rather than a derivation.
struct Setting {
    /// `deepmsg.` plus this, or `aeron.` plus this.
    property: &'static str,
    /// The reference's environment variable.
    env: &'static str,
}

impl Setting {
    /// `aeron.dir` (`aeronmd.h:38`).
    const DIR: Self = Self {
        property: "dir",
        env: "AERON_DIR",
    };
    /// `deepmsg.dpdk.enabled` (`DEEPMSG_DPDK_ENABLED`): the C++ media's own
    /// switch for the DPDK media, served here as an **alias** for the
    /// reference's media name so that a configuration written for that media
    /// means the same thing on this one.
    ///
    /// The reference's `aeron.udp.channel.transport.bindings.media=dpdk` stays
    /// the primary name; naming both is allowed only when they agree
    /// ([`ConfigError::DpdkSwitchConflict`]).
    const DPDK_ENABLED: Self = Self {
        property: "dpdk.enabled",
        env: "DEEPMSG_DPDK_ENABLED",
    };
    /// `deepmsg.dpdk.eal.args` (`DEEPMSG_DPDK_EAL_ARGS`): what the EAL is
    /// initialised with, verbatim (`design.md` §4.9). The driver appends its
    /// own arguments and **refuses** rather than overwrite a conflict.
    const DPDK_EAL_ARGS: Self = Self {
        property: "dpdk.eal.args",
        env: "DEEPMSG_DPDK_EAL_ARGS",
    };
    /// `deepmsg.dpdk.port` (`DEEPMSG_DPDK_PORT`): the port by PCI address or
    /// by virtual-device name. Unset takes the first one the EAL found.
    const DPDK_PORT: Self = Self {
        property: "dpdk.port",
        env: "DEEPMSG_DPDK_PORT",
    };
    /// `deepmsg.dpdk.ports` (`DEEPMSG_DPDK_PORTS`): several ports to choose
    /// from, comma separated, in the order they are preferred.
    ///
    /// **Why a list belongs in a driver**: a kernel-bypass port is exclusive,
    /// and a test harness that starts one driver per case — each told the same
    /// settings — has no way to give them different ports. Every driver takes
    /// the first candidate nothing else is driving, so giving them all the same
    /// list spreads them out.
    ///
    /// **What "one port" means here is the IOMMU group**: two functions of one
    /// card can share a group, and a group belongs to one process at a time, so
    /// those two addresses are one candidate between them.
    const DPDK_PORTS: Self = Self {
        property: "dpdk.ports",
        env: "DEEPMSG_DPDK_PORTS",
    };
    /// `deepmsg.dpdk.ipv4.address` (`DEEPMSG_DPDK_IPV4_ADDRESS`): this port's
    /// own address and prefix length, as `10.10.0.1/24`. Mandatory when the
    /// media is `dpdk` — it is what the stack answers ARP for and what decides
    /// which channels are the port's (§4.9's ownership rule).
    const DPDK_IPV4_ADDRESS: Self = Self {
        property: "dpdk.ipv4.address",
        env: "DEEPMSG_DPDK_IPV4_ADDRESS",
    };
    /// `deepmsg.dpdk.ipv4.gateway` (`DEEPMSG_DPDK_IPV4_GATEWAY`): the next hop
    /// for destinations off this link. Without one, an off-link destination is
    /// refused rather than guessed at.
    const DPDK_IPV4_GATEWAY: Self = Self {
        property: "dpdk.ipv4.gateway",
        env: "DEEPMSG_DPDK_IPV4_GATEWAY",
    };
    /// `deepmsg.dpdk.static.neighbours` (`DEEPMSG_DPDK_STATIC_NEIGHBOURS`):
    /// `ip=mac,ip=mac`, entries that never age out. A production deployment is
    /// recommended to be all of these: a resolved address is a delay nobody
    /// has to pay.
    const DPDK_STATIC_NEIGHBOURS: Self = Self {
        property: "dpdk.static.neighbours",
        env: "DEEPMSG_DPDK_STATIC_NEIGHBOURS",
    };
    /// `deepmsg.dpdk.rx.descriptors` / `.tx.descriptors`
    /// (`DEEPMSG_DPDK_RX_DESCRIPTORS`, `DEEPMSG_DPDK_TX_DESCRIPTORS`).
    const DPDK_RX_DESCRIPTORS: Self = Self {
        property: "dpdk.rx.descriptors",
        env: "DEEPMSG_DPDK_RX_DESCRIPTORS",
    };
    /// See [`Self::DPDK_RX_DESCRIPTORS`].
    const DPDK_TX_DESCRIPTORS: Self = Self {
        property: "dpdk.tx.descriptors",
        env: "DEEPMSG_DPDK_TX_DESCRIPTORS",
    };
    /// `deepmsg.dpdk.mempool.size` / `.cache`
    /// (`DEEPMSG_DPDK_MEMPOOL_SIZE`, `DEEPMSG_DPDK_MEMPOOL_CACHE`). The size
    /// is computed from the descriptors and the rings when it is not given
    /// (design §4.8).
    const DPDK_MEMPOOL_SIZE: Self = Self {
        property: "dpdk.mempool.size",
        env: "DEEPMSG_DPDK_MEMPOOL_SIZE",
    };
    /// See [`Self::DPDK_MEMPOOL_SIZE`].
    const DPDK_MEMPOOL_CACHE: Self = Self {
        property: "dpdk.mempool.cache",
        env: "DEEPMSG_DPDK_MEMPOOL_CACHE",
    };
    /// `deepmsg.dpdk.rx.burst` (`DEEPMSG_DPDK_RX_BURST`): how many frames one
    /// pass takes off the port, between [`DPDK_RX_BURST_MIN`] and
    /// [`DPDK_RX_BURST_MAX`].
    ///
    /// It lands in [`StackParams::rx_burst`] and is read by `Stack::pump`,
    /// which is the one pass over the receive port a userspace stack has. What
    /// it is *not* is a promise that a pass takes that many: a port holding
    /// fewer frames hands back fewer, and none of it makes a pass wait.
    const DPDK_RX_BURST: Self = Self {
        property: "dpdk.rx.burst",
        env: "DEEPMSG_DPDK_RX_BURST",
    };
    /// `deepmsg.dpdk.ephemeral.ports` (`DEEPMSG_DPDK_EPHEMERAL_PORTS`):
    /// `first-last`, the range a bind of port zero draws from.
    const DPDK_EPHEMERAL_PORTS: Self = Self {
        property: "dpdk.ephemeral.ports",
        env: "DEEPMSG_DPDK_EPHEMERAL_PORTS",
    };
    /// `deepmsg.dpdk.arp.timeout.ms` / `.retry.ms`
    /// (`DEEPMSG_DPDK_ARP_TIMEOUT_MS`, `DEEPMSG_DPDK_ARP_RETRY_MS`): how long a
    /// learned address stays good, and how often an unresolved one is asked
    /// about.
    const DPDK_ARP_TIMEOUT_MS: Self = Self {
        property: "dpdk.arp.timeout.ms",
        env: "DEEPMSG_DPDK_ARP_TIMEOUT_MS",
    };
    /// See [`Self::DPDK_ARP_TIMEOUT_MS`].
    const DPDK_ARP_RETRY_MS: Self = Self {
        property: "dpdk.arp.retry.ms",
        env: "DEEPMSG_DPDK_ARP_RETRY_MS",
    };
    /// `aeron.dir.warn.if.exists` (`:46`).
    const DIR_WARN_IF_EXISTS: Self = Self {
        property: "dir.warn.if.exists",
        env: "AERON_DIR_WARN_IF_EXISTS",
    };
    /// `aeron.dir.delete.on.start` (`:81`).
    const DIR_DELETE_ON_START: Self = Self {
        property: "dir.delete.on.start",
        env: "AERON_DIR_DELETE_ON_START",
    };
    /// `aeron.dir.delete.on.shutdown` (`:89`).
    const DIR_DELETE_ON_SHUTDOWN: Self = Self {
        property: "dir.delete.on.shutdown",
        env: "AERON_DIR_DELETE_ON_SHUTDOWN",
    };
    /// `aeron.conductor.buffer.length` (`aeron_driver_context.h:208`,
    /// `Configuration.java:183`). Its environment variable is
    /// `AERON_CONDUCTOR_BUFFER_LENGTH` (`aeronmd.h:97`), and the property is
    /// **not** that name lowercased: `to.conductor.buffer.length` appears
    /// nowhere in the reference, and reading it as the property is how this
    /// setting came to answer to a name nothing ever wrote.
    const TO_CONDUCTOR_BUFFER_LENGTH: Self = Self {
        property: "conductor.buffer.length",
        env: "AERON_CONDUCTOR_BUFFER_LENGTH",
    };
    /// `aeron.clients.buffer.length` (`aeron_driver_context.h:209`,
    /// `Configuration.java:199`) — again not
    /// `AERON_CLIENTS_BUFFER_LENGTH` lowercased (`:105`).
    const TO_CLIENTS_BUFFER_LENGTH: Self = Self {
        property: "clients.buffer.length",
        env: "AERON_CLIENTS_BUFFER_LENGTH",
    };
    /// `aeron.counters.buffer.length` (`aeron_driver_context.h:210`,
    /// `Configuration.java:217`) — the values buffer loses its `values`, which
    /// is only in the environment variable (`:113`).
    const COUNTERS_VALUES_BUFFER_LENGTH: Self = Self {
        property: "counters.buffer.length",
        env: "AERON_COUNTERS_BUFFER_LENGTH",
    };
    /// `aeron.error.buffer.length` (`:121`).
    const ERROR_BUFFER_LENGTH: Self = Self {
        property: "error.buffer.length",
        env: "AERON_ERROR_BUFFER_LENGTH",
    };
    /// `aeron.ipc.term.buffer.length` (`aeronmd.h:145`).
    const IPC_TERM_BUFFER_LENGTH: Self = Self {
        property: "ipc.term.buffer.length",
        env: "AERON_IPC_TERM_BUFFER_LENGTH",
    };
    /// `aeron.ipc.mtu.length` (`aeronmd.h:201`).
    const IPC_MTU_LENGTH: Self = Self {
        property: "ipc.mtu.length",
        env: "AERON_IPC_MTU_LENGTH",
    };
    /// `aeron.ipc.publication.term.window.length` (`aeronmd.h:209`).
    const IPC_PUBLICATION_WINDOW_LENGTH: Self = Self {
        property: "ipc.publication.term.window.length",
        env: "AERON_IPC_PUBLICATION_TERM_WINDOW_LENGTH",
    };
    /// `aeron.publication.reserved.session.id.low` (`aeronmd.h:794`).
    const PUBLICATION_RESERVED_SESSION_ID_LOW: Self = Self {
        property: "publication.reserved.session.id.low",
        env: "AERON_PUBLICATION_RESERVED_SESSION_ID_LOW",
    };
    /// `aeron.publication.reserved.session.id.high` (`aeronmd.h:799`).
    const PUBLICATION_RESERVED_SESSION_ID_HIGH: Self = Self {
        property: "publication.reserved.session.id.high",
        env: "AERON_PUBLICATION_RESERVED_SESSION_ID_HIGH",
    };
    /// `aeron.publication.linger.timeout` (`aeronmd.h:225`).
    const PUBLICATION_LINGER_TIMEOUT: Self = Self {
        property: "publication.linger.timeout",
        env: "AERON_PUBLICATION_LINGER_TIMEOUT",
    };
    /// `aeron.publication.unblock.timeout` (`aeronmd.h:410`).
    const PUBLICATION_UNBLOCK_TIMEOUT: Self = Self {
        property: "publication.unblock.timeout",
        env: "AERON_PUBLICATION_UNBLOCK_TIMEOUT",
    };
    /// `aeron.publication.connection.timeout` (`aeronmd.h:418`).
    const PUBLICATION_CONNECTION_TIMEOUT: Self = Self {
        property: "publication.connection.timeout",
        env: "AERON_PUBLICATION_CONNECTION_TIMEOUT",
    };
    /// `aeron.driver.stream.session.limit` (`aeronmd.h:1023`).
    const DRIVER_STREAM_SESSION_LIMIT: Self = Self {
        property: "driver.stream.session.limit",
        env: "AERON_DRIVER_STREAM_SESSION_LIMIT",
    };
    /// `aeron.term.buffer.sparse.file` (`aeronmd.h:153`).
    const TERM_BUFFER_SPARSE_FILE: Self = Self {
        property: "term.buffer.sparse.file",
        env: "AERON_TERM_BUFFER_SPARSE_FILE",
    };
    /// `aeron.perform.storage.checks` (`aeronmd.h:163-164`).
    const PERFORM_STORAGE_CHECKS: Self = Self {
        property: "perform.storage.checks",
        env: "AERON_PERFORM_STORAGE_CHECKS",
    };
    /// `aeron.low.file.store.warning.threshold` (`aeronmd.h:171-172`).
    const LOW_FILE_STORE_WARNING_THRESHOLD: Self = Self {
        property: "low.file.store.warning.threshold",
        env: "AERON_LOW_FILE_STORE_WARNING_THRESHOLD",
    };
    /// `aeron.term.buffer.length`: the length of one term of a *network*
    /// publication's log buffer (`aeronmd.h:137`, read at
    /// `aeron_driver_context.c:719-724`, bounds 1024 to `INT32_MAX`).
    const TERM_BUFFER_LENGTH: Self = Self {
        property: "term.buffer.length",
        env: "AERON_TERM_BUFFER_LENGTH",
    };
    /// `aeron.mtu.length`: the largest frame a network publication writes
    /// (`aeronmd.h:193`, read at `:743-748`, bounded by the data header and the
    /// largest UDP payload).
    const MTU_LENGTH: Self = Self {
        property: "mtu.length",
        env: "AERON_MTU_LENGTH",
    };
    /// `aeron.publication.term.window.length`: how far ahead of its slowest
    /// reader a network producer may run (`aeronmd.h:217`, read at `:781-786`,
    /// zero meaning half a term).
    const PUBLICATION_WINDOW_LENGTH: Self = Self {
        property: "publication.term.window.length",
        env: "AERON_PUBLICATION_TERM_WINDOW_LENGTH",
    };
    /// `aeron.socket.so_rcvbuf`: the socket buffer a channel that named none
    /// gets (`aeron_driver_context.h:218`, `Configuration.java:343`; the
    /// environment variable is `AERON_SOCKET_SO_RCVBUF`, `aeronmd.h:233`, read
    /// at `:788-793`). A single underscore, not a second dot.
    const SOCKET_SO_RCVBUF: Self = Self {
        property: "socket.so_rcvbuf",
        env: "AERON_SOCKET_SO_RCVBUF",
    };
    /// `aeron.socket.so_sndbuf` (`aeron_driver_context.h:219`; environment
    /// variable `AERON_SOCKET_SO_SNDBUF`, `aeronmd.h:241`, read at `:768-773`).
    /// Underscored like its receive twin above.
    const SOCKET_SO_SNDBUF: Self = Self {
        property: "socket.so_sndbuf",
        env: "AERON_SOCKET_SO_SNDBUF",
    };
    /// `aeron.receiver.io.vector.capacity` (`aeron_driver_context.h:230`,
    /// environment variable `AERON_RECEIVER_IO_VECTOR_CAPACITY`,
    /// `aeronmd.h:971`, read at `aeron_driver_context.c:1114-1119`).
    const RECEIVER_IO_VECTOR_CAPACITY: Self = Self {
        property: "receiver.io.vector.capacity",
        env: "AERON_RECEIVER_IO_VECTOR_CAPACITY",
    };
    /// `aeron.sender.io.vector.capacity` (`aeron_driver_context.h:231`,
    /// environment variable `AERON_SENDER_IO_VECTOR_CAPACITY`,
    /// `aeronmd.h:975`, read at `aeron_driver_context.c:1121-1127`).
    const SENDER_IO_VECTOR_CAPACITY: Self = Self {
        property: "sender.io.vector.capacity",
        env: "AERON_SENDER_IO_VECTOR_CAPACITY",
    };
    /// `aeron.network.publication.max.messages.per.send`
    /// (`aeron_driver_context.h:232`, environment variable
    /// `AERON_NETWORK_PUBLICATION_MAX_MESSAGES_PER_SEND`, `aeronmd.h:979`,
    /// read at `aeron_driver_context.c:1128-1133`).
    const NETWORK_PUBLICATION_MAX_MESSAGES_PER_SEND: Self = Self {
        property: "network.publication.max.messages.per.send",
        env: "AERON_NETWORK_PUBLICATION_MAX_MESSAGES_PER_SEND",
    };
    /// `aeron.socket.multicast.ttl` (`aeronmd.h:249`, read at `:775-779`).
    const SOCKET_MULTICAST_TTL: Self = Self {
        property: "socket.multicast.ttl",
        env: "AERON_SOCKET_MULTICAST_TTL",
    };
    /// `aeron.socket.tos` (`aeronmd.h:265`, read at `:816-822`).
    const SOCKET_TOS: Self = Self {
        property: "socket.tos",
        env: "AERON_SOCKET_TOS",
    };
    /// `aeron.receiver.poll.to.slow.work.ratio` (`aeronmd.h:291`).
    const RECEIVER_POLL_TO_SLOW_WORK_RATIO: Self = Self {
        property: "receiver.poll.to.slow.work.ratio",
        env: "AERON_RECEIVER_POLL_TO_SLOW_WORK_RATIO",
    };
    /// `aeron.udp.channel.transport.poller.iteration.threshold`
    /// (`aeronmd.h:799`).
    const UDP_CHANNEL_TRANSPORT_POLLER_ITERATION_THRESHOLD: Self = Self {
        property: "udp.channel.transport.poller.iteration.threshold",
        env: "AERON_UDP_CHANNEL_TRANSPORT_POLLER_ITERATION_THRESHOLD",
    };
    /// `aeron.udp.channel.transport.poller.socket.poll.limit`
    /// (`aeronmd.h:808`).
    const UDP_CHANNEL_TRANSPORT_POLLER_SOCKET_POLL_LIMIT: Self = Self {
        property: "udp.channel.transport.poller.socket.poll.limit",
        env: "AERON_UDP_CHANNEL_TRANSPORT_POLLER_SOCKET_POLL_LIMIT",
    };
    /// `aeron.nak.multicast.group.size` (`aeronmd.h:662`, read at `:972-977`).
    const NAK_MULTICAST_GROUP_SIZE: Self = Self {
        property: "nak.multicast.group.size",
        env: "AERON_NAK_MULTICAST_GROUP_SIZE",
    };
    /// `aeron.nak.multicast.max.backoff` (`aeronmd.h:670`, read at `:975-980`).
    const NAK_MULTICAST_MAX_BACKOFF: Self = Self {
        property: "nak.multicast.max.backoff",
        env: "AERON_NAK_MULTICAST_MAX_BACKOFF",
    };
    /// `aeron.receiver.group.consideration` (`aeronmd.h:718`, read at
    /// `:468-469` — environment only, with no property read in the reference;
    /// this build reads the property too, as it does for every other name).
    /// `aeron.multicast.flowcontrol.supplier`
    /// (`aeronmd.h:701-707`).
    const MULTICAST_FLOWCONTROL_SUPPLIER: Self = Self {
        property: "multicast.flowcontrol.supplier",
        env: "AERON_MULTICAST_FLOWCONTROL_SUPPLIER",
    };
    /// `aeron.unicast.flowcontrol.supplier` (`aeronmd.h:693-699`).
    const UNICAST_FLOWCONTROL_SUPPLIER: Self = Self {
        property: "unicast.flowcontrol.supplier",
        env: "AERON_UNICAST_FLOWCONTROL_SUPPLIER",
    };
    /// `aeron.congestioncontrol.supplier`
    /// (`AERON_CONGESTIONCONTROL_SUPPLIER`, `aeronmd.h:356`).
    const CONGESTIONCONTROL_SUPPLIER: Self = Self {
        property: "congestioncontrol.supplier",
        env: "AERON_CONGESTIONCONTROL_SUPPLIER",
    };
    /// `aeron.name.resolver.supplier` (`aeronmd.h:842`): `default`,
    /// `csv_table` or `driver`.
    const NAME_RESOLVER_SUPPLIER: Self = Self {
        property: "name.resolver.supplier",
        env: "AERON_NAME_RESOLVER_SUPPLIER",
    };
    /// `aeron.name.resolver.init.args` (`aeronmd.h:852`), the CSV table's
    /// configuration — **environment only**, and deliberately: the reference
    /// reads it into the context with `getenv` and never a property
    /// (`aeron_driver_context.c:606`), and this build's `Setting` table answers
    /// to both names for every other setting.
    const NAME_RESOLVER_INIT_ARGS: Self = Self {
        property: "name.resolver.init.args",
        env: "AERON_NAME_RESOLVER_INIT_ARGS",
    };
    /// `aeron.driver.resolver.name` (`aeronmd.h:814`).
    const DRIVER_RESOLVER_NAME: Self = Self {
        property: "driver.resolver.name",
        env: "AERON_DRIVER_RESOLVER_NAME",
    };
    /// `aeron.driver.resolver.interface` (`aeronmd.h:824`).
    const DRIVER_RESOLVER_INTERFACE: Self = Self {
        property: "driver.resolver.interface",
        env: "AERON_DRIVER_RESOLVER_INTERFACE",
    };
    /// `aeron.sender.wildcard.port.range`
    /// (`AERON_SENDER_WILDCARD_PORT_RANGE`, `aeronmd.h:912`): **two numbers
    /// separated by a space**, which is what the reference's two `strtoll`
    /// calls make of it (`aeron_port_manager.c:181-216`).
    const SENDER_WILDCARD_PORT_RANGE: Self = Self {
        property: "sender.wildcard.port.range",
        env: "AERON_SENDER_WILDCARD_PORT_RANGE",
    };
    /// `aeron.receiver.wildcard.port.range`
    /// (`AERON_RECEIVER_WILDCARD_PORT_RANGE`, `aeronmd.h:922`).
    const RECEIVER_WILDCARD_PORT_RANGE: Self = Self {
        property: "receiver.wildcard.port.range",
        env: "AERON_RECEIVER_WILDCARD_PORT_RANGE",
    };
    /// `aeron.driver.resolver.bootstrap.neighbor` (`aeronmd.h:834`).
    const DRIVER_RESOLVER_BOOTSTRAP_NEIGHBOR: Self = Self {
        property: "driver.resolver.bootstrap.neighbor",
        env: "AERON_DRIVER_RESOLVER_BOOTSTRAP_NEIGHBOR",
    };
    /// `aeron.driver.resolver.neighbor.timeout` (`aeronmd.h:861`).
    const DRIVER_RESOLVER_NEIGHBOR_TIMEOUT: Self = Self {
        property: "driver.resolver.neighbor.timeout",
        env: "AERON_DRIVER_RESOLVER_NEIGHBOR_TIMEOUT",
    };
    /// `aeron.driver.resolver.self.resolution.interval` (`aeronmd.h:868`).
    const DRIVER_RESOLVER_SELF_RESOLUTION_INTERVAL: Self = Self {
        property: "driver.resolver.self.resolution.interval",
        env: "AERON_DRIVER_RESOLVER_SELF_RESOLUTION_INTERVAL",
    };
    /// `aeron.driver.resolver.neighbor.resolution.interval` (`aeronmd.h:876`).
    const DRIVER_RESOLVER_NEIGHBOR_RESOLUTION_INTERVAL: Self = Self {
        property: "driver.resolver.neighbor.resolution.interval",
        env: "AERON_DRIVER_RESOLVER_NEIGHBOR_RESOLUTION_INTERVAL",
    };
    /// `aeron.driver.resolver.bootstrap.neighbor.resolution.interval`
    /// (`aeronmd.h:882`).
    const DRIVER_RESOLVER_BOOTSTRAP_NEIGHBOR_RESOLUTION_INTERVAL: Self = Self {
        property: "driver.resolver.bootstrap.neighbor.resolution.interval",
        env: "AERON_DRIVER_RESOLVER_BOOTSTRAP_NEIGHBOR_RESOLUTION_INTERVAL",
    };
    /// `aeron.driver.reresolution.check.interval` (`aeronmd.h:891`).
    const DRIVER_RERESOLUTION_CHECK_INTERVAL: Self = Self {
        property: "driver.reresolution.check.interval",
        env: "AERON_DRIVER_RERESOLUTION_CHECK_INTERVAL",
    };
    /// `aeron.driver.connect` (`aeronmd.h:740`).
    const DRIVER_CONNECT: Self = Self {
        property: "driver.connect",
        env: "AERON_DRIVER_CONNECT",
    };
    /// `aeron.thread.affinity.use.cpuset.offsets` (`aeronmd.h:1037`).
    const THREAD_AFFINITY_USE_CPUSET_OFFSETS: Self = Self {
        property: "thread.affinity.use.cpuset.offsets",
        env: "AERON_THREAD_AFFINITY_USE_CPUSET_OFFSETS",
    };
    /// `aeron.thread.affinity.fail.on.validation.errors` (`aeronmd.h:1041`).
    const THREAD_AFFINITY_FAIL_ON_VALIDATION_ERRORS: Self = Self {
        property: "thread.affinity.fail.on.validation.errors",
        env: "AERON_THREAD_AFFINITY_FAIL_ON_VALIDATION_ERRORS",
    };
    /// `aeron.conductor.cpu.affinity` (`aeronmd.h:987`).
    const CONDUCTOR_CPU_AFFINITY: Self = Self {
        property: "conductor.cpu.affinity",
        env: "AERON_CONDUCTOR_CPU_AFFINITY",
    };
    /// `aeron.receiver.cpu.affinity` (`aeronmd.h:991`).
    const RECEIVER_CPU_AFFINITY: Self = Self {
        property: "receiver.cpu.affinity",
        env: "AERON_RECEIVER_CPU_AFFINITY",
    };
    /// `aeron.sender.cpu.affinity` (`aeronmd.h:995`).
    const SENDER_CPU_AFFINITY: Self = Self {
        property: "sender.cpu.affinity",
        env: "AERON_SENDER_CPU_AFFINITY",
    };
    /// `aeron.driver.native.resource.agent.cpu.affinity` (`aeronmd.h:999`).
    const NATIVE_RESOURCE_AGENT_CPU_AFFINITY: Self = Self {
        property: "driver.native.resource.agent.cpu.affinity",
        env: "AERON_DRIVER_NATIVE_RESOURCE_AGENT_CPU_AFFINITY",
    };
    /// `aeron.driver.dynamic.libraries` (`aeronmd.h:1014`): the libraries the
    /// reference `dlopen`s at context init. This build refuses it — see
    /// [`ConfigError::DynamicLoadingNotSupported`].
    const DRIVER_DYNAMIC_LIBRARIES: Self = Self {
        property: "driver.dynamic.libraries",
        env: "AERON_DRIVER_DYNAMIC_LIBRARIES",
    };
    /// `aeron.agent.on.start.function` (`aeronmd.h:530`): the symbol the
    /// reference `dlsym`s and calls on every agent's start. Refused, like the
    /// libraries above.
    const AGENT_ON_START_FUNCTION: Self = Self {
        property: "agent.on.start.function",
        env: "AERON_AGENT_ON_START_FUNCTION",
    };
    /// `AERON_UDP_CHANNEL_TRANSPORT_BINDINGS_MEDIA` (`aeronmd.h:748`): which
    /// implementation of the transport bindings the driver's UDP data paths
    /// run on (`aeron_driver_context.c:1288-1293`). See
    /// [`parse_transport_bindings`].
    const UDP_CHANNEL_TRANSPORT_BINDINGS_MEDIA: Self = Self {
        property: "udp.channel.transport.bindings.media",
        env: "AERON_UDP_CHANNEL_TRANSPORT_BINDINGS_MEDIA",
    };
    /// `AERON_CONDUCTOR_UDP_CHANNEL_TRANSPORT_BINDINGS_MEDIA` (`aeronmd.h:753`):
    /// the same choice for the conductor's own transports, which only the name
    /// resolver opens (`aeron_driver_context.c:1296-1300`,
    /// `aeron_driver_name_resolver.c:399`).
    const CONDUCTOR_UDP_CHANNEL_TRANSPORT_BINDINGS_MEDIA: Self = Self {
        property: "conductor.udp.channel.transport.bindings.media",
        env: "AERON_CONDUCTOR_UDP_CHANNEL_TRANSPORT_BINDINGS_MEDIA",
    };
    /// `aeron.loss.report.buffer.length` (`aeronmd.h:402`).
    const LOSS_REPORT_BUFFER_LENGTH: Self = Self {
        property: "loss.report.buffer.length",
        env: "AERON_LOSS_REPORT_BUFFER_LENGTH",
    };
    /// `aeron.name.resolver.threshold` (`aeronmd.h:966`).
    const DRIVER_NAME_RESOLVER_THRESHOLD: Self = Self {
        property: "name.resolver.threshold",
        env: "AERON_DRIVER_NAME_RESOLVER_THRESHOLD",
    };
    /// `aeron.driver.conductor.cycle.threshold` (`aeronmd.h:942`; the property
    /// name is the Java `Configuration`'s, `:1100`).
    const DRIVER_CONDUCTOR_CYCLE_THRESHOLD: Self = Self {
        property: "driver.conductor.cycle.threshold",
        env: "AERON_DRIVER_CONDUCTOR_CYCLE_THRESHOLD",
    };
    /// `aeron.driver.sender.cycle.threshold` (`aeronmd.h:950`, `:1115`).
    const DRIVER_SENDER_CYCLE_THRESHOLD: Self = Self {
        property: "driver.sender.cycle.threshold",
        env: "AERON_DRIVER_SENDER_CYCLE_THRESHOLD",
    };
    /// `aeron.driver.receiver.cycle.threshold` (`aeronmd.h:958`, `:1140`).
    const DRIVER_RECEIVER_CYCLE_THRESHOLD: Self = Self {
        property: "driver.receiver.cycle.threshold",
        env: "AERON_DRIVER_RECEIVER_CYCLE_THRESHOLD",
    };
    /// `aeron.cubiccongestioncontrol.initialrtt` (`aeronmd.h:368`).
    const CUBIC_INITIAL_RTT: Self = Self {
        property: "cubiccongestioncontrol.initialrtt",
        env: "AERON_CUBICCONGESTIONCONTROL_INITIALRTT",
    };
    /// `aeron.cubiccongestioncontrol.measurertt` (`aeronmd.h:363`).
    const CUBIC_MEASURE_RTT: Self = Self {
        property: "cubiccongestioncontrol.measurertt",
        env: "AERON_CUBICCONGESTIONCONTROL_MEASURERTT",
    };
    /// `aeron.cubiccongestioncontrol.tcpmode` (`aeronmd.h:376`).
    const CUBIC_TCP_MODE: Self = Self {
        property: "cubiccongestioncontrol.tcpmode",
        env: "AERON_CUBICCONGESTIONCONTROL_TCPMODE",
    };
    /// `aeron.image.liveness.timeout` (`aeronmd.h:340`).
    const IMAGE_LIVENESS_TIMEOUT: Self = Self {
        property: "image.liveness.timeout",
        env: "AERON_IMAGE_LIVENESS_TIMEOUT",
    };
    /// `aeron.threading.mode` (`aeronmd.h:54`).
    const THREADING_MODE: Self = Self {
        property: "threading.mode",
        env: "AERON_THREADING_MODE",
    };
    /// `aeron.thread.naming` (`aeronmd.h:68`).
    const THREAD_NAMING: Self = Self {
        property: "thread.naming",
        env: "AERON_THREAD_NAMING",
    };
    /// `aeron.conductor.idle.strategy` (`aeronmd.h:442`).
    const CONDUCTOR_IDLE_STRATEGY: Self = Self {
        property: "conductor.idle.strategy",
        env: "AERON_CONDUCTOR_IDLE_STRATEGY",
    };
    /// `aeron.conductor.idle.strategy.init.args` (`aeronmd.h:482`).
    const CONDUCTOR_IDLE_STRATEGY_INIT_ARGS: Self = Self {
        property: "conductor.idle.strategy.init.args",
        env: "AERON_CONDUCTOR_IDLE_STRATEGY_INIT_ARGS",
    };
    /// `aeron.sender.idle.strategy` (`aeronmd.h:434`).
    const SENDER_IDLE_STRATEGY: Self = Self {
        property: "sender.idle.strategy",
        env: "AERON_SENDER_IDLE_STRATEGY",
    };
    /// `aeron.sender.idle.strategy.init.args` (`aeronmd.h:474`).
    const SENDER_IDLE_STRATEGY_INIT_ARGS: Self = Self {
        property: "sender.idle.strategy.init.args",
        env: "AERON_SENDER_IDLE_STRATEGY_INIT_ARGS",
    };
    /// `aeron.receiver.idle.strategy` (`aeronmd.h:450`).
    const RECEIVER_IDLE_STRATEGY: Self = Self {
        property: "receiver.idle.strategy",
        env: "AERON_RECEIVER_IDLE_STRATEGY",
    };
    /// `aeron.receiver.idle.strategy.init.args` (`aeronmd.h:490`).
    const RECEIVER_IDLE_STRATEGY_INIT_ARGS: Self = Self {
        property: "receiver.idle.strategy.init.args",
        env: "AERON_RECEIVER_IDLE_STRATEGY_INIT_ARGS",
    };
    /// `aeron.shared.idle.strategy` (`aeronmd.h:466`).
    const SHARED_IDLE_STRATEGY: Self = Self {
        property: "shared.idle.strategy",
        env: "AERON_SHARED_IDLE_STRATEGY",
    };
    /// `aeron.shared.idle.strategy.init.args` (`aeronmd.h:506`).
    const SHARED_IDLE_STRATEGY_INIT_ARGS: Self = Self {
        property: "shared.idle.strategy.init.args",
        env: "AERON_SHARED_IDLE_STRATEGY_INIT_ARGS",
    };
    /// `aeron.sharednetwork.idle.strategy` (`aeronmd.h:458`) — the reference
    /// spells this one without the underscore between the two words, and its
    /// env var is what a deployment writes.
    const SHARED_NETWORK_IDLE_STRATEGY: Self = Self {
        property: "sharednetwork.idle.strategy",
        env: "AERON_SHAREDNETWORK_IDLE_STRATEGY",
    };
    /// `aeron.sharednetwork.idle.strategy.init.args` (`aeronmd.h:498`).
    const SHARED_NETWORK_IDLE_STRATEGY_INIT_ARGS: Self = Self {
        property: "sharednetwork.idle.strategy.init.args",
        env: "AERON_SHAREDNETWORK_IDLE_STRATEGY_INIT_ARGS",
    };
    /// `aeron.driver.native.resource.agent.idle.strategy` (`aeronmd.h:514`) —
    /// the one slot whose names carry the `driver.` infix, which is what its
    /// environment variable spells.
    const NATIVE_RESOURCE_AGENT_IDLE_STRATEGY: Self = Self {
        property: "driver.native.resource.agent.idle.strategy",
        env: "AERON_DRIVER_NATIVE_RESOURCE_AGENT_IDLE_STRATEGY",
    };
    /// `aeron.driver.native.resource.agent.idle.strategy.init.args`
    /// (`aeronmd.h:522`).
    const NATIVE_RESOURCE_AGENT_IDLE_STRATEGY_INIT_ARGS: Self = Self {
        property: "driver.native.resource.agent.idle.strategy.init.args",
        env: "AERON_DRIVER_NATIVE_RESOURCE_AGENT_IDLE_STRATEGY_INIT_ARGS",
    };
    /// `aeron.receiver.group.tag` (`aeronmd.h:575`).
    const RECEIVER_GROUP_TAG: Self = Self {
        property: "receiver.group.tag",
        env: "AERON_RECEIVER_GROUP_TAG",
    };
    /// `aeron.flow.control.group.tag` (`Configuration.java:1026`; the
    /// environment variable is `AERON_FLOW_CONTROL_GROUP_TAG`, `aeronmd.h:559`).
    ///
    /// The one name where the two references disagree: C's context header
    /// comments this field `aeron.flow.control.gtag`
    /// (`aeron_driver_context.h:259`). C reads no property at all here — only
    /// the environment variable — so its comment describes a name it does not
    /// consume, and Java's is the one a `-D` deployment would have written.
    const FLOW_CONTROL_GROUP_TAG: Self = Self {
        property: "flow.control.group.tag",
        env: "AERON_FLOW_CONTROL_GROUP_TAG",
    };
    /// `aeron.flow.control.group.min.size` (`:550`).
    const FLOW_CONTROL_GROUP_MIN_SIZE: Self = Self {
        property: "flow.control.group.min.size",
        env: "AERON_FLOW_CONTROL_GROUP_MIN_SIZE",
    };
    /// `aeron.flow.control.receiver.timeout` (`:533`).
    const FLOW_CONTROL_RECEIVER_TIMEOUT: Self = Self {
        property: "flow.control.receiver.timeout",
        env: "AERON_FLOW_CONTROL_RECEIVER_TIMEOUT",
    };
    const RECEIVER_GROUP_CONSIDERATION: Self = Self {
        property: "receiver.group.consideration",
        env: "AERON_RECEIVER_GROUP_CONSIDERATION",
    };
    /// `aeron.rcv.initial.window.length`: the window a receiver offers when the
    /// channel named none (`aeronmd.h:348`, read at `:868-873`).
    ///
    /// It is the window an image advertises, and so the one the untethered
    /// state machine measures a reader's lag against.
    const RCV_INITIAL_WINDOW_LENGTH: Self = Self {
        property: "rcv.initial.window.length",
        env: "AERON_RCV_INITIAL_WINDOW_LENGTH",
    };
    /// `aeron.rcv.status.message.timeout`: how long a receiver may hear nothing
    /// before it decides the sender is gone (`aeronmd.h:282`, read at
    /// `:854-859`).
    const RCV_STATUS_MESSAGE_TIMEOUT: Self = Self {
        property: "rcv.status.message.timeout",
        env: "AERON_RCV_STATUS_MESSAGE_TIMEOUT",
    };
    /// `aeron.send.to.status.poll.ratio`: how many sender passes go by between
    /// two polls of the control sockets (`aeronmd.h:265`, read at `:840-845`).
    const SEND_TO_STATUS_POLL_RATIO: Self = Self {
        property: "send.to.status.poll.ratio",
        env: "AERON_SEND_TO_STATUS_POLL_RATIO",
    };
    /// `aeron.spies.simulate.connection`: whether a publication counts its
    /// spies as receivers (`aeronmd.h:178`).
    const SPIES_SIMULATE_CONNECTION: Self = Self {
        property: "spies.simulate.connection",
        env: "AERON_SPIES_SIMULATE_CONNECTION",
    };
    /// `aeron.max.resend`: how many times a term may be retransmitted
    /// (`aeronmd.h:694`, read at `:950-955`, bounded by
    /// `AERON_RETRANSMIT_HANDLER_MAX_RESEND_MAX`).
    const MAX_RESEND: Self = Self {
        property: "max.resend",
        env: "AERON_MAX_RESEND",
    };
    /// `aeron.untethered.window.limit.timeout` (`aeronmd.h:628`).
    const UNTETHERED_WINDOW_LIMIT_TIMEOUT: Self = Self {
        property: "untethered.window.limit.timeout",
        env: "AERON_UNTETHERED_WINDOW_LIMIT_TIMEOUT",
    };
    /// `aeron.untethered.linger.timeout` (`aeronmd.h:637`).
    const UNTETHERED_LINGER_TIMEOUT: Self = Self {
        property: "untethered.linger.timeout",
        env: "AERON_UNTETHERED_LINGER_TIMEOUT",
    };
    /// `aeron.untethered.resting.timeout` (`aeronmd.h:646`).
    const UNTETHERED_RESTING_TIMEOUT: Self = Self {
        property: "untethered.resting.timeout",
        env: "AERON_UNTETHERED_RESTING_TIMEOUT",
    };
    const CLIENT_LIVENESS_TIMEOUT: Self = Self {
        property: "client.liveness.timeout",
        env: "AERON_CLIENT_LIVENESS_TIMEOUT",
    };
    /// `aeron.nak.unicast.delay` (`AERON_NAK_UNICAST_DELAY`,
    /// `aeronmd.h:678`; read at `aeron_driver_context.c:982-986`).
    const NAK_UNICAST_DELAY: Self = Self {
        property: "nak.unicast.delay",
        env: "AERON_NAK_UNICAST_DELAY",
    };
    /// `aeron.file.page.size` (`:185`).
    const FILE_PAGE_SIZE: Self = Self {
        property: "file.page.size",
        env: "AERON_FILE_PAGE_SIZE",
    };
    /// `aeron.timer.interval` (`:412`).
    const TIMER_INTERVAL: Self = Self {
        property: "timer.interval",
        env: "AERON_TIMER_INTERVAL",
    };
    /// `aeron.driver.termination.validator` (`:574`).
    const TERMINATION_VALIDATOR: Self = Self {
        property: "driver.termination.validator",
        env: "AERON_DRIVER_TERMINATION_VALIDATOR",
    };
    /// `aeron.driver.timeout` (`:637`).
    const DRIVER_TIMEOUT: Self = Self {
        property: "driver.timeout",
        env: "AERON_DRIVER_TIMEOUT",
    };
    /// `aeron.counters.free.to.reuse.timeout` (`:530`). Zero is legal and means
    /// a reclaimed counter is immediately reusable.
    const COUNTER_FREE_TO_REUSE_TIMEOUT: Self = Self {
        property: "counters.free.to.reuse.timeout",
        env: "AERON_COUNTERS_FREE_TO_REUSE_TIMEOUT",
    };
    /// `deepmsg.debug.send.data.loss.drop.every`: withhold one data frame in
    /// every this many from each send endpoint.
    ///
    /// The first of the send-side family, and the one setting here with no
    /// reference variable to borrow, so it names its own — the same string the
    /// `DEEPMSG_` derivation produces, spelled out because the table is where a
    /// reader looks for a setting's names. See [`DriverConfig::send_data_loss`]
    /// for why the reference's eight `AERON_DEBUG_*` variables are not what
    /// this reads.
    const SEND_LOSS_DROP_EVERY: Self = Self {
        property: "debug.send.data.loss.drop.every",
        env: "DEEPMSG_DEBUG_SEND_DATA_LOSS_DROP_EVERY",
    };
    /// `deepmsg.debug.send.data.loss.pass.first`: how many datagrams that carry
    /// a `DATA` frame a **blackout** lets through before it starts.
    ///
    /// The send-side counterpart of the receive family's `pass.first`, and it
    /// counts the same kind of thing for the same reason: what a test wants to
    /// name is a moment **after the connection**, and the datagrams before that
    /// moment are the handshakes. A `DATA`-only heartbeat is not counted —
    /// `EOS` and `REVOKE` ride those, and they say a session is alive, not that
    /// it has anything to lose.
    ///
    /// **No counterpart in the reference**; it switches its
    /// `PortLossGenerator` on from the test's thread instead
    /// (`aeron-test-support/.../PortLossGenerator.java:29-35`).
    /// `docs/compat.md` records the difference.
    const SEND_LOSS_PASS_FIRST: Self = Self {
        property: "debug.send.data.loss.pass.first",
        env: "DEEPMSG_DEBUG_SEND_DATA_LOSS_PASS_FIRST",
    };
    /// `deepmsg.debug.send.data.loss.hold.millis`: how long the blackout
    /// withholds, from the datagram that opens it.
    ///
    /// A duration rather than a count for the reason the receive side's
    /// `until.millis` gives: withholding everything stops the frames arriving,
    /// so a frame budget stalls with the budget unspent. This one is measured
    /// from **the opening datagram**, not from the stream's first: a send
    /// endpoint has no stream to name — the rule is attached to the endpoint
    /// before it has a publication — and "for this long after the trigger" is
    /// what a test means.
    const SEND_LOSS_HOLD_MILLIS: Self = Self {
        property: "debug.send.data.loss.hold.millis",
        env: "DEEPMSG_DEBUG_SEND_DATA_LOSS_HOLD_MILLIS",
    };
    /// `deepmsg.debug.resolver.delay.millis`: hold every resolution this long
    /// before answering it.
    ///
    /// The second setting here with no reference variable to borrow, for the
    /// reason [`DriverConfig::debug_resolver_delay_ms`] gives — what it
    /// reproduces is a nameserver that does not answer, which no driver
    /// setting can make happen.
    const DEBUG_RESOLVER_DELAY_MILLIS: Self = Self {
        property: "debug.resolver.delay.millis",
        env: "DEEPMSG_DEBUG_RESOLVER_DELAY_MILLIS",
    };
    /// `deepmsg.debug.receive.data.loss.stream.id`: drop the `DATA` of one
    /// stream as it arrives.
    ///
    /// The first of the receive-side family; [`DriverConfig::receive_data_loss`]
    /// says what they are for and which combination of them is a rule.
    const RECEIVE_LOSS_STREAM_ID: Self = Self {
        property: "debug.receive.data.loss.stream.id",
        env: "DEEPMSG_DEBUG_RECEIVE_DATA_LOSS_STREAM_ID",
    };
    /// `deepmsg.debug.receive.data.loss.every`: drop one matching `DATA` frame
    /// in every this many, which is what turns the stream above — or nothing at
    /// all — into a *rate*.
    const RECEIVE_LOSS_EVERY: Self = Self {
        property: "debug.receive.data.loss.every",
        env: "DEEPMSG_DEBUG_RECEIVE_DATA_LOSS_EVERY",
    };
    /// `deepmsg.debug.receive.data.loss.pass.first`: how many frames of the
    /// stream a **blackout** lets through before it starts.
    ///
    /// Half of the one rule here that ends by itself; see
    /// [`crate::media::receive_loss::Blackout`]. What it is for is the
    /// reference's response-dropping cases, which pass the archive's handshake
    /// and then block — a shape no unbounded rule can hold, because a machine
    /// that is retrying has to be let through again.
    const RECEIVE_LOSS_PASS_FIRST: Self = Self {
        property: "debug.receive.data.loss.pass.first",
        env: "DEEPMSG_DEBUG_RECEIVE_DATA_LOSS_PASS_FIRST",
    };
    /// `deepmsg.debug.receive.data.loss.until.millis`: how long the blackout
    /// withholds, **measured from the stream's first frame**.
    ///
    /// ★ A **time**, and measuring is what said so: a bound counted in frames was
    /// spent by the transport's own retransmissions and then never reached at
    /// all, because withholding everything stops the frames arriving long before
    /// a frame budget is used up. The reference reaches for a time in the same
    /// place — its composite predicate drops `SETUP`s "until
    /// `g_setup_drop_until_ns`" (`…_resilience_test.cpp:1951-1953`).
    const RECEIVE_LOSS_UNTIL_MILLIS: Self = Self {
        property: "debug.receive.data.loss.until.millis",
        env: "DEEPMSG_DEBUG_RECEIVE_DATA_LOSS_UNTIL_MILLIS",
    };
    /// `deepmsg.debug.receive.data.loss.from.millis`: how long after the
    /// stream's first frame a **blackout** opens, so that the window is a
    /// **span** — `[from, until)` — rather than "everything after the first
    /// `pass.first` frames".
    ///
    /// ★ It is here because `pass.first` cannot say what the reference's
    /// response-dropping cases need. They let the archive's handshake and the
    /// listing through and then hold one response back, and "after the
    /// handshake" is a **moment**: counting frames names it only if the
    /// handshake's frame count is known, which on this machine it is not
    /// (measured at three and at four).
    const RECEIVE_LOSS_FROM_MILLIS: Self = Self {
        property: "debug.receive.data.loss.from.millis",
        env: "DEEPMSG_DEBUG_RECEIVE_DATA_LOSS_FROM_MILLIS",
    };
    /// `deepmsg.debug.receive.data.loss.setup.at.position`:
    /// `<stream>,<initial-term-id>,<active-term-id>,<term-offset>` — drop the one
    /// `SETUP` that names that position, so that a subscriber attaches late.
    const RECEIVE_LOSS_SETUP_AT_POSITION: Self = Self {
        property: "debug.receive.data.loss.setup.at.position",
        env: "DEEPMSG_DEBUG_RECEIVE_DATA_LOSS_SETUP_AT_POSITION",
    };
    /// `deepmsg.debug.receive.data.loss.data.in.range`:
    /// `<stream>,<active-term-id>,<min-offset>,<max-offset>` — drop the `DATA` of
    /// one term whose offset is in `[min, max)`.
    const RECEIVE_LOSS_DATA_IN_RANGE: Self = Self {
        property: "debug.receive.data.loss.data.in.range",
        env: "DEEPMSG_DEBUG_RECEIVE_DATA_LOSS_DATA_IN_RANGE",
    };
    /// `deepmsg.debug.receive.data.loss.endpoint.skip`: leave alone any receive
    /// endpoint whose channel URI contains this substring.
    ///
    /// What it is for is the archive's own recording subscription, whose channel
    /// names `init-term-id=`: with it, a case can make a **reader** lose a range
    /// while the **recording** keeps it, which is the only way to test that the
    /// replay fills a gap the live stream left.
    const RECEIVE_LOSS_ENDPOINT_SKIP: Self = Self {
        property: "debug.receive.data.loss.endpoint.skip",
        env: "DEEPMSG_DEBUG_RECEIVE_DATA_LOSS_ENDPOINT_SKIP",
    };
    /// `deepmsg.debug.receive.data.loss.drop.heartbeats`: whether a blackout
    /// withholds the heartbeats too.
    ///
    /// A `DATA` frame that is only its header is how an image knows its sender
    /// is alive, so the ordinary blackout lets them through — the connection
    /// has to survive the loss being injected under it. A case that wants the
    /// **image** to die, as the reference's
    /// `StreamIdLossGenerator` makes it (it drops every `DATA` frame of the
    /// stream), says so here. `docs/compat.md` records it with the rest of the
    /// family.
    const RECEIVE_LOSS_DROP_HEARTBEATS: Self = Self {
        property: "debug.receive.data.loss.drop.heartbeats",
        env: "DEEPMSG_DEBUG_RECEIVE_DATA_LOSS_DROP_HEARTBEATS",
    };
}

/// Why a configuration could not be resolved.
#[derive(Debug)]
pub enum ConfigError {
    /// A UDP channel interceptor list the reference would not load
    /// ([`crate::media::interceptor::InterceptorError`]).
    Interceptor(crate::media::interceptor::InterceptorError),
    /// A setting whose value is **code** — a library to load, or a symbol to
    /// call — was named, and this build loads no code (ADR-0002).
    ///
    /// The reference loads it and fails its context init when it cannot
    /// (`aeron_driver_context.c:546-553`, `:572-578`), so a deployment that
    /// names one of these gets a driver that does not start there either. What
    /// is different here is that it can never start, and saying so is the
    /// point: a setting that is quietly dropped is a deployment that believes
    /// its interceptors or its agent hooks are running.
    DynamicLoadingNotSupported {
        /// The property name, as the reference spells it.
        property: &'static str,
    },
    /// An argument that is not `-Dname=value`.
    MalformedArgument {
        /// The argument as it arrived.
        argument: String,
    },
    /// A value the setting's shape does not hold: an address that is not one,
    /// a prefix past 32, a neighbour list that is not `ip=mac`, a port range
    /// that is not `first-last`.
    MalformedValue {
        /// The setting, by property name.
        name: &'static str,
        /// What it was set to.
        value: String,
    },
    /// No aeron directory was configured.
    MissingAeronDir {
        /// The property that would have set it.
        property: &'static str,
        /// The environment variable that would have set it.
        env: &'static str,
    },
    /// A boolean that is not one of the six the reference parses
    /// (`aeron-client/src/main/c/util/aeron_parse_util.c:332-350`).
    NotABoolean {
        /// The setting, by property name.
        name: &'static str,
        /// What it was set to.
        value: String,
    },
    /// A value the reference's parsers would reject
    /// (`aeron_parse_util.c:42-105`, `:170-268`).
    NotANumber {
        /// The setting, by property name.
        name: &'static str,
        /// What it was set to.
        value: String,
    },
    /// A size or duration that does not fit in the type the driver holds it
    /// in.
    OutOfRange {
        /// The setting, by property name.
        name: &'static str,
        /// What it was set to.
        value: String,
    },
    /// Two settings that would both decide what the receive side drops.
    ///
    /// Only one rule can be in force, and naming two is refused rather than
    /// resolved by an order nothing documents — see [`receive_data_loss`].
    ConflictingSettings {
        /// The rule that was named first, by property name.
        first: &'static str,
        /// And the one that would have decided instead.
        second: &'static str,
    },
    /// `deepmsg.dpdk.enabled` and the transport-bindings media name disagree
    /// about which media runs.
    ///
    /// The two names are one answer — the C++ media's switch is an alias for
    /// the reference's — so naming both and having them say different things
    /// is refused rather than resolved by an order nothing documents.
    DpdkSwitchConflict {
        /// What `deepmsg.dpdk.enabled` said, which is the half the message
        /// has to name: the other name's value is the other half.
        enabled: bool,
    },
    /// A `deepmsg.dpdk.*` name this build does not serve.
    ///
    /// The C++ media refuses one rather than ignoring it, and so does this:
    /// the prefix is this build's own, and an ignored name is how a
    /// configuration written for the other media ends up running on the
    /// kernel's sockets with nothing said (2026-11-25).
    UnknownDpdkSetting {
        /// The name as the operator wrote it — a property, or an environment
        /// variable in its own spelling.
        name: String,
    },
    /// A supplier name the reference's symbol table does not know — flow
    /// control, congestion control or name resolution — which for the
    /// reference is a driver that does not start.
    UnknownSupplier {
        /// The setting, by property name.
        name: &'static str,
        /// What it was set to.
        value: String,
    },
    /// A transport bindings name this build does not hold, which for the
    /// reference is a driver that does not start
    /// (`aeron_driver_context.c:1288-1300` is a `goto error`).
    UnknownTransportBindings {
        /// The setting, by property name.
        name: &'static str,
        /// What it was set to.
        value: String,
    },
    /// `dpdk` named as the media in a build without the feature.
    ///
    /// The reference's own answer to a bindings name it does not hold is a
    /// driver that does not start (`aeron_driver_context.c:1288-1300`), and so
    /// is this — but the message has to say which of the two it was, because
    /// "unknown name" sends a reader looking for a typo.
    DpdkNotInThisBuild {
        /// The setting, by property name.
        name: &'static str,
        /// What it was set to.
        value: String,
    },
    /// An EAL argument this driver sets itself, or one that would move the
    /// media onto CPUs the driver chooses (`-l`/`-c`/`--lcores`/`--main-lcore`).
    ///
    /// Refused rather than merged: either one silently changes which cores the
    /// port runs on, and the driver's own cpuset arithmetic (design §4.7) is
    /// the only place that knows what it is allowed to use. `--log-level` is
    /// refused for the same *shape* of reason and not the same one: the driver
    /// sets it because a driver process's stderr has to be empty for the
    /// reference's harness, and an operator's level silently replacing it is a
    /// driver that fails those tests with nothing to point at
    /// ([`crate::media::userspace::eal::LOG_LEVEL`]).
    ///
    /// `--no-telemetry`, `--in-memory` and `--no-shconf` are **not** this
    /// error's business: they are idempotent, and the C++ media accepts an
    /// operator who names them (this one adds no second copy —
    /// [`crate::media::userspace::eal::arguments`]).
    DpdkEalArgument {
        /// The setting, by property name.
        name: &'static str,
        /// The argument that clashed.
        argument: String,
        /// What the setting was set to.
        value: String,
    },
    /// An interface was named for the driver's own resolver without a name for
    /// the driver to answer to, which the reference refuses
    /// (`aeron_driver_context.c:608-615`).
    ResolverNameRequired,
    /// An `aeron.threading.mode` the reference does not know
    /// (`aeron_config_parse_threading_mode`, `aeron_driver_context.c:45-71`).
    ///
    /// The reference warns and keeps its default; this refuses, which is the
    /// stance `docs/compat.md` records for every value it cannot parse.
    UnknownThreadingMode {
        /// What it was set to.
        value: String,
    },
    /// An `aeron.thread.naming` the reference does not know
    /// (`aeron_config_parse_thread_naming`, `:76-99`).
    UnknownThreadNaming {
        /// What it was set to.
        value: String,
    },
    /// An idle strategy name the reference's own table does not have, which
    /// for the reference is a driver that does not start
    /// (`aeron_driver_context.c:1182-1188`).
    UnknownIdleStrategy {
        /// The slot, by property name.
        name: &'static str,
        /// What it was set to.
        value: String,
    },
    /// A validator name the reference's symbol table does not know.
    UnknownValidator {
        /// What it was set to.
        value: String,
    },
    /// A wildcard port range the reference's parser would reject
    /// (`aeron_parse_port_range`, `aeron_port_manager.c:181-216`) — which for
    /// the reference is a driver that does not start
    /// (`aeron_driver_context.c:1092-1096`).
    PortRange {
        /// The setting, by property name.
        name: &'static str,
        /// What it was set to.
        value: String,
        /// Which of the three ways it was not a range.
        reason: PortRangeError,
    },
    /// The lengths do not describe a CnC file the reference would accept.
    Layout(CncCreateError),
}

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MalformedArgument { argument } => {
                write!(f, "expected -Dname=value, got {argument}")
            }
            Self::MalformedValue { name, value } => {
                write!(f, "{name} is {value}, which is not a value it holds")
            }
            Self::Interceptor(error) => write!(f, "{error}"),
            Self::MissingAeronDir { property, env } => write!(
                f,
                "no aeron directory: set -Ddeepmsg.{property}, -Daeron.{property}, {env} or DEEPMSG_{}",
                env.strip_prefix("AERON_").unwrap_or(env)
            ),
            Self::NotABoolean { name, value } => {
                write!(f, "{name} is {value}, expected 1/on/true or 0/off/false")
            }
            Self::NotANumber { name, value } => {
                write!(f, "{name} is {value}, which is not a number")
            }
            Self::OutOfRange { name, value } => {
                write!(f, "{name} is {value}, outside the range the driver holds")
            }
            Self::ConflictingSettings { first, second } => write!(
                f,
                "{first} and {second} both name a rule for what the receive side \
                 should drop, and only one can be in force"
            ),
            Self::DpdkSwitchConflict { enabled } => write!(
                f,
                "deepmsg.dpdk.enabled is {enabled} and \
                 aeron.udp.channel.transport.bindings.media names the other media; \
                 the two are one answer and may not disagree"
            ),
            Self::UnknownDpdkSetting { name } => write!(
                f,
                "{name} is not a setting the DPDK media serves; a `deepmsg.dpdk.*` name \
                 this build does not hold is refused rather than ignored, so a misspelt \
                 switch cannot leave the driver on the other media"
            ),
            Self::UnknownSupplier { name, value } => {
                write!(f, "{name} is {value}, which names no supplier")
            }
            Self::UnknownTransportBindings { name, value } => write!(
                f,
                "{name} is {value}: could not find udp channel bindings object {value}. \
                 This build holds one, `default` (the kernel's sockets), and looks no \
                 other name up — the reference falls back to `dlsym`, and this build \
                 loads no code (ADR-0002)"
            ),
            Self::DpdkNotInThisBuild { name, value } => write!(
                f,
                "{name} is {value}: could not find udp channel bindings object {value} \
                 in this build, which holds one (`default`, the kernel's sockets) and the \
                 `dpdk` media only with the `dpdk` feature. The reference looks the name \
                 up with `dlsym`, and this build loads no code (ADR-0002): build with \
                 `--features dpdk` to serve it"
            ),
            Self::DpdkEalArgument {
                name,
                argument,
                value,
            } => write!(
                f,
                "{name} is {value}: {argument} is an argument this driver sets itself \
                 (it appends `--log-level=1` and `--lcores=0@<the process's own cpuset>`, \
                 and the lcore set is the one its cpuset arithmetic owns), or (\
                 with `deepmsg.dpdk.ports`) it would name ports the driver picks from. \
                 `--no-telemetry`, `--in-memory` and `--no-shconf` are the operator's to \
                 name; the driver adds no second copy of them"
            ),
            Self::DynamicLoadingNotSupported { property } => write!(
                f,
                "{property} names code for this driver to load, and this build loads none: \
                 it has no FFI and no dynamic libraries (ADR-0002). The reference would \
                 load it at context init and refuse to start if it could not, which is \
                 what this refusal is"
            ),
            Self::UnknownThreadingMode { value } => write!(
                f,
                "{value} is not a threading mode: DEDICATED, SHARED_NETWORK, SHARED or INVOKER"
            ),
            Self::UnknownThreadNaming { value } => {
                write!(f, "{value} is not a thread naming: classic or new")
            }
            Self::UnknownIdleStrategy { name, value } => {
                write!(f, "{name} is {value}, which names no idle strategy")
            }
            Self::PortRange {
                name,
                value,
                reason,
            } => write!(f, "{name} is {value}, which is not a port range: {reason}"),
            Self::ResolverNameRequired => write!(
                f,
                "`resolverName` is required when `resolverInterface` is set"
            ),
            Self::UnknownValidator { value } => {
                write!(
                    f,
                    "termination validator is {value}, expected allow or deny"
                )
            }
            Self::Layout(error) => write!(f, "the CnC layout is not usable: {error}"),
        }
    }
}

impl std::error::Error for ConfigError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Layout(error) => Some(error),
            Self::PortRange { reason, .. } => Some(reason),
            Self::MalformedArgument { .. }
            | Self::MissingAeronDir { .. }
            | Self::NotABoolean { .. }
            | Self::NotANumber { .. }
            | Self::OutOfRange { .. }
            | Self::ConflictingSettings { .. }
            | Self::DpdkSwitchConflict { .. }
            | Self::UnknownDpdkSetting { .. }
            | Self::UnknownSupplier { .. }
            | Self::UnknownTransportBindings { .. }
            | Self::MalformedValue { .. }
            | Self::DpdkNotInThisBuild { .. }
            | Self::DpdkEalArgument { .. }
            | Self::ResolverNameRequired
            | Self::UnknownValidator { .. }
            | Self::UnknownThreadingMode { .. }
            | Self::UnknownThreadNaming { .. }
            | Self::UnknownIdleStrategy { .. }
            | Self::Interceptor(..)
            | Self::DynamicLoadingNotSupported { .. } => None,
        }
    }
}

impl From<CncCreateError> for ConfigError {
    fn from(error: CncCreateError) -> Self {
        Self::Layout(error)
    }
}

/// Split `-Dname=value` arguments out of an argument list.
///
/// Anything else is an error rather than a positional argument, because there
/// are none: the reference's driver takes properties and nothing else.
fn parse_properties<I>(args: I) -> Result<Vec<(String, String)>, ConfigError>
where
    I: IntoIterator<Item = String>,
{
    let mut properties = Vec::new();

    for argument in args {
        let Some(body) = argument.strip_prefix("-D") else {
            return Err(ConfigError::MalformedArgument { argument });
        };

        let Some((name, value)) = body.split_once('=') else {
            return Err(ConfigError::MalformedArgument { argument });
        };

        properties.push((name.to_owned(), value.to_owned()));
    }

    Ok(properties)
}

/// Which media a bindings name selects.
///
/// Three answers, and the middle one is the reference's own: a name this build
/// does not hold is a driver that does not start
/// (`aeron_driver_context.c:1288-1300` is a `goto error`). `dpdk` is such a
/// name in a build without the feature, and the message says which of the two
/// it was rather than pretending the name is unknown.
///
/// # Errors
///
/// [`ConfigError::UnknownTransportBindings`] for any other name, and
/// [`ConfigError::DpdkNotInThisBuild`] for `dpdk` without the feature.
fn parse_media(setting: &Setting, value: &str) -> Result<MediaSelection, ConfigError> {
    match value {
        "default" | "aeron_udp_channel_transport_bindings_default" => Ok(MediaSelection::Default),
        "dpdk" => {
            #[cfg(feature = "dpdk")]
            {
                Ok(MediaSelection::Dpdk)
            }
            #[cfg(not(feature = "dpdk"))]
            {
                Err(ConfigError::DpdkNotInThisBuild {
                    name: setting.property,
                    value: value.to_owned(),
                })
            }
        }
        other => Err(ConfigError::UnknownTransportBindings {
            name: setting.property,
            value: other.to_owned(),
        }),
    }
}

/// Which media runs, given the reference's media name (if it was named) and
/// the C++ media's `deepmsg.dpdk.enabled` switch (if it was named).
///
/// Two names, one answer: the switch is an **alias**, so a configuration
/// written for either media means the same thing here. What the alias may not
/// do is disagree with the name the reference owns — two switches that say
/// different things are refused rather than resolved by an order nothing
/// documents ([`ConfigError::DpdkSwitchConflict`]).
///
/// `true` in a build without the feature is refused the same way a
/// `media=dpdk` name is, and for the same reason: the reference's answer to a
/// bindings name it does not hold is a driver that does not start
/// (`aeron_driver_context.c:1288-1300`).
///
/// # Errors
///
/// [`ConfigError::DpdkSwitchConflict`] when the two names disagree, and
/// [`ConfigError::DpdkNotInThisBuild`] for `true` without the feature.
fn switched_media(
    named: MediaSelection,
    media_named: bool,
    enabled: bool,
    value: &str,
) -> Result<MediaSelection, ConfigError> {
    if media_named && matches!(named, MediaSelection::Dpdk) != enabled {
        return Err(ConfigError::DpdkSwitchConflict { enabled });
    }

    if !enabled {
        return Ok(MediaSelection::Default);
    }

    #[cfg(feature = "dpdk")]
    {
        // The value is only carried into the missing-feature message, which
        // the other arm writes.
        let _ = value;
        Ok(MediaSelection::Dpdk)
    }
    #[cfg(not(feature = "dpdk"))]
    {
        Err(ConfigError::DpdkNotInThisBuild {
            name: Setting::DPDK_ENABLED.property,
            value: value.to_owned(),
        })
    }
}

/// Every `deepmsg.dpdk.*` name this build serves.
///
/// The C++ media refuses a name under this prefix that its table does not hold
/// (`src/core/media/dpdk/media.cpp`'s `KNOWN_PROPERTIES`), and this build does
/// the same ([`ConfigError::UnknownDpdkSetting`]): the prefix is ours, so a
/// misspelt switch is a mistake worth stopping for, and an ignored one is how
/// the C++ media's `deepmsg.dpdk.enabled` once left this driver on the kernel's
/// sockets (2026-11-25).
///
/// The list is this build's: it holds `deepmsg.dpdk.ports`, which the C++ media
/// does not have, and not `deepmsg.dpdk.sender.ring`, which this build sizes
/// through `aeron.rcv.initial.window.length` instead.
const DPDK_PROPERTY_NAMES: &[&str] = &[
    "deepmsg.dpdk.enabled",
    "deepmsg.dpdk.eal.args",
    "deepmsg.dpdk.port",
    "deepmsg.dpdk.ports",
    "deepmsg.dpdk.ipv4.address",
    "deepmsg.dpdk.ipv4.gateway",
    "deepmsg.dpdk.static.neighbours",
    "deepmsg.dpdk.rx.descriptors",
    "deepmsg.dpdk.tx.descriptors",
    "deepmsg.dpdk.mempool.size",
    "deepmsg.dpdk.mempool.cache",
    "deepmsg.dpdk.rx.burst",
    "deepmsg.dpdk.ephemeral.ports",
    "deepmsg.dpdk.arp.timeout.ms",
    "deepmsg.dpdk.arp.retry.ms",
];

/// Refuse a `deepmsg.dpdk.*` property this build does not serve.
///
/// Only that prefix is checked: `aeron.*` is the reference's table and other
/// names are the reference's to ignore, and `deepmsg.*` outside `dpdk.` is the
/// ordinary alias space (`deepmsg.dir` and the rest of them).
///
/// # Errors
///
/// [`ConfigError::UnknownDpdkSetting`] for the first name that is not in
/// [`DPDK_PROPERTY_NAMES`], as the operator wrote it.
fn refuse_unknown_dpdk_properties(properties: &[(String, String)]) -> Result<(), ConfigError> {
    for (name, _) in properties {
        if name.starts_with("deepmsg.dpdk.") && !DPDK_PROPERTY_NAMES.contains(&name.as_str()) {
            return Err(ConfigError::UnknownDpdkSetting { name: name.clone() });
        }
    }
    Ok(())
}

/// The same refusal for the environment's `DEEPMSG_DPDK_*` names.
///
/// The C++ media loads the environment as properties (`DEEPMSG_` → `deepmsg.`,
/// `_` → `.`, lowercase) and therefore refuses a misspelt switch there too.
/// This build reads the environment by name rather than by enumeration, so the
/// check is one pass at the process boundary ([`DriverConfig::from_args`]),
/// over the variables the process was actually given.
///
/// # Errors
///
/// [`ConfigError::UnknownDpdkSetting`] for the first `DEEPMSG_DPDK_*` variable
/// whose mapped name is not in [`DPDK_PROPERTY_NAMES`], in the variable's own
/// spelling.
fn refuse_unknown_dpdk_environment(
    variables: impl Iterator<Item = (String, String)>,
) -> Result<(), ConfigError> {
    for (name, _) in variables {
        let Some(rest) = name.strip_prefix("DEEPMSG_DPDK_") else {
            continue;
        };
        let mapped = format!(
            "deepmsg.dpdk.{}",
            rest.to_ascii_lowercase().replace('_', ".")
        );
        if !DPDK_PROPERTY_NAMES.contains(&mapped.as_str()) {
            return Err(ConfigError::UnknownDpdkSetting { name });
        }
    }
    Ok(())
}

/// The DPDK media's settings, from wherever they are set.
///
/// # Errors
///
/// [`ConfigError::NotANumber`], [`ConfigError::OutOfRange`] and
/// [`ConfigError::MalformedArgument`] for a value that is not one, and
/// [`ConfigError::DpdkEalArgument`] for an EAL argument this driver sets
/// itself.
fn parse_dpdk(
    get: &impl Fn(&Setting) -> Option<String>,
    dpdk: &mut DpdkSettings,
) -> Result<(), ConfigError> {
    // The list is read first: what it means for `eal.args` below is that the
    // driver picks the port, so `-a` stops being the operator's to give — the
    // same relationship `--lcores` has, one setting up.
    if let Some(value) = get(&Setting::DPDK_PORTS) {
        for candidate in value.split(',') {
            let candidate = candidate.trim();
            if candidate.is_empty() {
                // An empty candidate — `a,,b`, or a trailing comma — is a
                // list with a hole in it, and a driver that skipped the hole
                // would be one that took a port it was not offered.
                return Err(ConfigError::MalformedValue {
                    name: Setting::DPDK_PORTS.property,
                    value: value.clone(),
                });
            }

            dpdk.ports.push(candidate.to_owned());
        }
    }

    if let Some(value) = get(&Setting::DPDK_PORT) {
        if !dpdk.ports.is_empty() {
            return Err(ConfigError::ConflictingSettings {
                first: Setting::DPDK_PORT.property,
                second: Setting::DPDK_PORTS.property,
            });
        }

        dpdk.port = Some(value);
    }

    if let Some(value) = get(&Setting::DPDK_EAL_ARGS) {
        for argument in value.split_whitespace() {
            // The flag alone, or the flag with a value: `-l 2-3` and `-l2-3`
            // are both the EAL's, and both are refused.
            let flag = argument.split('=').next().unwrap_or(argument);
            // **`-a` is the driver's once it has a list to choose from.** With
            // one port named (`dpdk.port`) the allow-list is the operator's and
            // has to be — that is how the EAL is told about the port at all.
            // With several, the driver picks one and has to be the one that
            // says which: an operator's `-a` would either re-admit every
            // candidate (which is how a driver ends up holding all of them) or
            // allow-list one the driver did not take.
            let picks_the_port = !dpdk.ports.is_empty();
            // **Four arguments are the driver's alone**, and an operator's copy
            // of one is refused: the lcore set and the main lcore (the driver's
            // cpuset arithmetic owns them, §4.7), the log level (the reference's
            // harness asserts this process's stderr is empty, so the level is
            // level 1 and not a setting), and — only when a list was given — the
            // allow-list. `--no-telemetry`, `--in-memory` and `--no-shconf` are
            // **not** on this list: they are idempotent, and the C++ media
            // accepts an operator who names them, so this one does too
            // ([`eal::arguments`] adds no second copy).
            let owned = matches!(
                flag,
                "-l" | "-c" | "--lcores" | "--main-lcore" | "--log-level"
            ) || argument.starts_with("-l")
                || argument.starts_with("-c")
                || (picks_the_port && matches!(flag, "-a" | "--allow" | "-b" | "--block"))
                || (picks_the_port && argument.starts_with("-a"));

            if owned {
                return Err(ConfigError::DpdkEalArgument {
                    name: Setting::DPDK_EAL_ARGS.property,
                    argument: argument.to_owned(),
                    value: value.clone(),
                });
            }
        }

        dpdk.eal_args = value;
    }

    if let Some(value) = get(&Setting::DPDK_IPV4_ADDRESS) {
        dpdk.address = Some(parse_ipv4_prefix(&Setting::DPDK_IPV4_ADDRESS, &value)?);
    }
    if let Some(value) = get(&Setting::DPDK_IPV4_GATEWAY) {
        dpdk.gateway = Some(parse_ipv4(&Setting::DPDK_IPV4_GATEWAY, &value)?);
    }
    if let Some(value) = get(&Setting::DPDK_STATIC_NEIGHBOURS) {
        dpdk.static_neighbours = parse_neighbours(&Setting::DPDK_STATIC_NEIGHBOURS, &value)?;
    }
    for (setting, field) in [
        (Setting::DPDK_RX_DESCRIPTORS, &mut dpdk.rx_descriptors),
        (Setting::DPDK_TX_DESCRIPTORS, &mut dpdk.tx_descriptors),
    ] {
        if let Some(value) = get(&setting) {
            *field = u16::try_from(parse_count(&setting, &value)?).map_err(|_| {
                ConfigError::OutOfRange {
                    name: setting.property,
                    value: value.clone(),
                }
            })?;
        }
    }
    if let Some(value) = get(&Setting::DPDK_MEMPOOL_SIZE) {
        dpdk.mempool_size = Some(
            u32::try_from(parse_count(&Setting::DPDK_MEMPOOL_SIZE, &value)?).map_err(|_| {
                ConfigError::OutOfRange {
                    name: Setting::DPDK_MEMPOOL_SIZE.property,
                    value: value.clone(),
                }
            })?,
        );
    }
    if let Some(value) = get(&Setting::DPDK_MEMPOOL_CACHE) {
        dpdk.mempool_cache = u32::try_from(parse_count(&Setting::DPDK_MEMPOOL_CACHE, &value)?)
            .map_err(|_| ConfigError::OutOfRange {
                name: Setting::DPDK_MEMPOOL_CACHE.property,
                value: value.clone(),
            })?;
    }
    if let Some(value) = get(&Setting::DPDK_RX_BURST) {
        let burst = parse_count(&Setting::DPDK_RX_BURST, &value)?;
        if !(DPDK_RX_BURST_MIN as i64..=DPDK_RX_BURST_MAX as i64).contains(&burst) {
            return Err(ConfigError::OutOfRange {
                name: Setting::DPDK_RX_BURST.property,
                value,
            });
        }
        dpdk.rx_burst = usize::try_from(burst).expect("a positive count");
    }
    if let Some(value) = get(&Setting::DPDK_EPHEMERAL_PORTS) {
        dpdk.ephemeral_ports = parse_ports(&Setting::DPDK_EPHEMERAL_PORTS, &value)?;
    }
    if let Some(value) = get(&Setting::DPDK_ARP_TIMEOUT_MS) {
        dpdk.arp_timeout = Duration::from_millis(
            u64::try_from(parse_count(&Setting::DPDK_ARP_TIMEOUT_MS, &value)?).map_err(|_| {
                ConfigError::OutOfRange {
                    name: Setting::DPDK_ARP_TIMEOUT_MS.property,
                    value,
                }
            })?,
        );
    }
    if let Some(value) = get(&Setting::DPDK_ARP_RETRY_MS) {
        dpdk.arp_retry = Duration::from_millis(
            u64::try_from(parse_count(&Setting::DPDK_ARP_RETRY_MS, &value)?).map_err(|_| {
                ConfigError::OutOfRange {
                    name: Setting::DPDK_ARP_RETRY_MS.property,
                    value,
                }
            })?,
        );
    }

    Ok(())
}

/// `10.10.0.1/24`, which is how the media is told which addresses are its own.
fn parse_ipv4_prefix(setting: &Setting, value: &str) -> Result<(Ipv4Addr, u8), ConfigError> {
    let malformed = || ConfigError::MalformedValue {
        name: setting.property,
        value: value.to_owned(),
    };

    let (address, prefix) = value.split_once('/').ok_or_else(malformed)?;
    let address = address.parse::<Ipv4Addr>().map_err(|_| malformed())?;
    let prefix = prefix
        .parse::<u8>()
        .ok()
        .filter(|prefix| *prefix <= 32)
        .ok_or_else(malformed)?;

    Ok((address, prefix))
}

/// One address, with nothing after it.
fn parse_ipv4(setting: &Setting, value: &str) -> Result<Ipv4Addr, ConfigError> {
    value
        .parse::<Ipv4Addr>()
        .map_err(|_| ConfigError::MalformedValue {
            name: setting.property,
            value: value.to_owned(),
        })
}

/// `ip=mac,ip=mac`.
fn parse_neighbours(
    setting: &Setting,
    value: &str,
) -> Result<Vec<(Ipv4Addr, [u8; 6])>, ConfigError> {
    let malformed = || ConfigError::MalformedValue {
        name: setting.property,
        value: value.to_owned(),
    };

    let mut neighbours = Vec::new();
    for entry in value.split(',').filter(|entry| !entry.trim().is_empty()) {
        let (address, hardware) = entry.split_once('=').ok_or_else(malformed)?;
        let address = address
            .trim()
            .parse::<Ipv4Addr>()
            .map_err(|_| malformed())?;
        let mut mac = [0u8; 6];
        let octets: Vec<&str> = hardware.trim().split(':').collect();
        if octets.len() != 6 {
            return Err(malformed());
        }
        for (slot, octet) in mac.iter_mut().zip(octets) {
            *slot = u8::from_str_radix(octet, 16).map_err(|_| malformed())?;
        }

        neighbours.push((address, mac));
    }

    Ok(neighbours)
}

/// `first-last`, both inclusive.
fn parse_ports(setting: &Setting, value: &str) -> Result<RangeInclusive<u16>, ConfigError> {
    let malformed = || ConfigError::MalformedValue {
        name: setting.property,
        value: value.to_owned(),
    };

    let (first, last) = value.split_once('-').ok_or_else(malformed)?;
    let first = first.trim().parse::<u16>().map_err(|_| malformed())?;
    let last = last.trim().parse::<u16>().map_err(|_| malformed())?;
    if first > last {
        return Err(malformed());
    }

    Ok(first..=last)
}

/// The value of a setting, from the first place that has one.
///
/// `-Ddeepmsg.<property>`, then `DEEPMSG_<PROPERTY>`, then
/// `-Daeron.<property>`, then the reference's environment variable.
fn lookup(
    properties: &[(String, String)],
    env: &impl Fn(&str) -> Option<String>,
    setting: &Setting,
) -> Option<String> {
    let ours = format!("deepmsg.{}", setting.property);
    let theirs = format!("aeron.{}", setting.property);
    let our_env = format!(
        "DEEPMSG_{}",
        setting.property.replace('.', "_").to_uppercase()
    );

    property(properties, &ours)
        .or_else(|| env(&our_env))
        .or_else(|| property(properties, &theirs))
        .or_else(|| env(setting.env))
        // An empty value is an unset value, which is how the reference reads
        // its own properties (`aeron_properties_util.c:151-179`). Without
        // this, `-Ddeepmsg.dir=` would pass the mandatory-directory check as
        // the empty path: the driver would skip the directory discipline
        // entirely and write `cnc.dat`, `publications/` and `images/` into
        // whatever directory it was started from.
        .filter(|value| !value.trim().is_empty())
}

fn property(properties: &[(String, String)], name: &str) -> Option<String> {
    properties
        .iter()
        .rev()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.clone())
}

/// Parse a boolean the way the reference does
/// (`aeron-client/src/main/c/util/aeron_parse_util.c:332-350`): six accepted
/// spellings, compared from the start of the string.
///
/// The reference compares a prefix, so `turnip` is `true` and `offside` is
/// `false`; this accepts the six whole words instead. The divergence can only
/// turn a typo into an error, never a value into a different value.
/// Read the send-side loss settings into the one rule they name.
///
/// **Two rules, and one at a time**: a rate (`drop.every`) and a blackout
/// (`pass.first` + `hold.millis`). Both at once is a refusal rather than a
/// precedence, for the reason the receive-side reader gives below.
fn send_data_loss(
    get: &impl Fn(&Setting) -> Option<String>,
) -> Result<Option<crate::media::loss_generator::SendDataLoss>, ConfigError> {
    let mut drop_every = None;

    if let Some(value) = get(&Setting::SEND_LOSS_DROP_EVERY) {
        // Zero is "inject nothing", the same as leaving it unset; one would
        // withhold every frame, which no test means and a typo can produce. A
        // rate of one is refused here rather than obeyed, and a negative count
        // falls out of the conversion the same way.
        match u64::try_from(parse_count(&Setting::SEND_LOSS_DROP_EVERY, &value)?) {
            Ok(0) => {}
            Ok(1) | Err(_) => {
                return Err(ConfigError::OutOfRange {
                    name: Setting::SEND_LOSS_DROP_EVERY.property,
                    value,
                });
            }
            Ok(every) => drop_every = Some(every),
        }
    }

    let mut pass_first = None;

    if let Some(value) = get(&Setting::SEND_LOSS_PASS_FIRST) {
        pass_first = Some(match parse_count(&Setting::SEND_LOSS_PASS_FIRST, &value) {
            Ok(count) if count >= 0 => u64::try_from(count).unwrap_or(0),
            _ => {
                return Err(ConfigError::OutOfRange {
                    name: Setting::SEND_LOSS_PASS_FIRST.property,
                    value,
                });
            }
        });
    }

    let mut hold_ms = None;

    if let Some(value) = get(&Setting::SEND_LOSS_HOLD_MILLIS) {
        // Zero is "no blackout", the same as leaving it unset — and a blackout
        // that withholds for no time at all is a rule that says nothing, so a
        // `pass.first` beside it is refused rather than silently ignored.
        match u64::try_from(parse_count(&Setting::SEND_LOSS_HOLD_MILLIS, &value)?) {
            Ok(0) => {}
            Ok(hold) => hold_ms = Some(hold),
            Err(_) => {
                return Err(ConfigError::OutOfRange {
                    name: Setting::SEND_LOSS_HOLD_MILLIS.property,
                    value,
                });
            }
        }
    }

    if pass_first.is_some() && hold_ms.is_none() {
        return Err(ConfigError::ConflictingSettings {
            first: Setting::SEND_LOSS_PASS_FIRST.property,
            second: Setting::SEND_LOSS_HOLD_MILLIS.property,
        });
    }

    if drop_every.is_some() && hold_ms.is_some() {
        return Err(ConfigError::ConflictingSettings {
            first: Setting::SEND_LOSS_DROP_EVERY.property,
            second: Setting::SEND_LOSS_HOLD_MILLIS.property,
        });
    }

    Ok(match (drop_every, hold_ms) {
        (Some(every), None) => {
            Some(crate::media::loss_generator::SendDataLoss::EveryNthDatagram(every))
        }
        (None, Some(hold_ms)) => Some(crate::media::loss_generator::SendDataLoss::Blackout {
            pass_first: pass_first.unwrap_or(0),
            hold: Duration::from_millis(hold_ms),
        }),
        _ => None,
    })
}

/// Read the receive-side loss settings into the one rule they name.
///
/// **At most one rule**, and a second one is a refusal rather than a precedence:
/// which of two rules a `match` happens to reach first is not something a reader
/// of the settings could tell, and a driver that silently dropped by the wrong
/// one would make a case fail somewhere far from its cause.
fn receive_data_loss(
    get: &impl Fn(&Setting) -> Option<String>,
) -> Result<Option<crate::media::receive_loss::Spec>, ConfigError> {
    let mut spec = crate::media::receive_loss::Spec::default();

    if let Some(value) = get(&Setting::RECEIVE_LOSS_STREAM_ID) {
        spec.stream_id = Some(parse_int32(&Setting::RECEIVE_LOSS_STREAM_ID, &value)?);
    }

    if let Some(value) = get(&Setting::RECEIVE_LOSS_EVERY) {
        // The same reading `debug.send.data.loss.drop.every` gets, and for the
        // same reason: zero injects nothing, and one would withhold everything.
        match u64::try_from(parse_count(&Setting::RECEIVE_LOSS_EVERY, &value)?) {
            Ok(0) => {}
            Ok(1) | Err(_) => {
                return Err(ConfigError::OutOfRange {
                    name: Setting::RECEIVE_LOSS_EVERY.property,
                    value,
                });
            }
            Ok(every) => spec.every = Some(every),
        }
    }

    if let Some(value) = get(&Setting::RECEIVE_LOSS_PASS_FIRST) {
        spec.pass_first = Some(
            match parse_count(&Setting::RECEIVE_LOSS_PASS_FIRST, &value) {
                Ok(count) if count >= 0 => u64::try_from(count).unwrap_or(0),
                _ => {
                    return Err(ConfigError::OutOfRange {
                        name: Setting::RECEIVE_LOSS_PASS_FIRST.property,
                        value,
                    });
                }
            },
        );
    }

    if let Some(value) = get(&Setting::RECEIVE_LOSS_UNTIL_MILLIS) {
        // Zero is "no blackout", the same as leaving it unset — and a blackout
        // that withholds for no time at all is a rule that says nothing, so a
        // `pass.first` beside it is refused rather than silently ignored.
        match u64::try_from(parse_count(&Setting::RECEIVE_LOSS_UNTIL_MILLIS, &value)?) {
            Ok(0) => {}
            Ok(until_ms) => spec.until_ms = Some(until_ms),
            Err(_) => {
                return Err(ConfigError::OutOfRange {
                    name: Setting::RECEIVE_LOSS_UNTIL_MILLIS.property,
                    value,
                });
            }
        }
    }

    if spec.pass_first.is_some() && spec.until_ms.is_none() {
        return Err(ConfigError::ConflictingSettings {
            first: Setting::RECEIVE_LOSS_PASS_FIRST.property,
            second: Setting::RECEIVE_LOSS_UNTIL_MILLIS.property,
        });
    }

    if let Some(value) = get(&Setting::RECEIVE_LOSS_FROM_MILLIS) {
        spec.from_ms = Some(
            match u64::try_from(parse_count(&Setting::RECEIVE_LOSS_FROM_MILLIS, &value)?) {
                Ok(from_ms) => from_ms,
                Err(_) => {
                    return Err(ConfigError::OutOfRange {
                        name: Setting::RECEIVE_LOSS_FROM_MILLIS.property,
                        value,
                    });
                }
            },
        );
    }

    // Where the window opens has no meaning without where it shuts, and a window
    // that opens at or after it shuts is a rule that says nothing: both are
    // refused rather than quietly ignored.
    if spec.from_ms.is_some() {
        let Some(until_ms) = spec.until_ms else {
            return Err(ConfigError::ConflictingSettings {
                first: Setting::RECEIVE_LOSS_FROM_MILLIS.property,
                second: Setting::RECEIVE_LOSS_UNTIL_MILLIS.property,
            });
        };

        if spec.from_ms.is_some_and(|from_ms| from_ms >= until_ms) {
            return Err(ConfigError::OutOfRange {
                name: Setting::RECEIVE_LOSS_FROM_MILLIS.property,
                value: get(&Setting::RECEIVE_LOSS_FROM_MILLIS).unwrap_or_default(),
            });
        }
    }

    // A rate and a blackout both decide *which* matching frames are withheld,
    // and they answer it differently: one every n, against a window from a
    // point. Both at once is not a third rule, it is two.
    if spec.every.is_some() && spec.until_ms.is_some() {
        return Err(ConfigError::ConflictingSettings {
            first: Setting::RECEIVE_LOSS_EVERY.property,
            second: Setting::RECEIVE_LOSS_UNTIL_MILLIS.property,
        });
    }

    if let Some(value) = get(&Setting::RECEIVE_LOSS_SETUP_AT_POSITION) {
        let [stream_id, initial_term_id, active_term_id, term_offset] =
            parse_four(&Setting::RECEIVE_LOSS_SETUP_AT_POSITION, &value)?;

        spec.setup_at_position = Some(crate::media::receive_loss::SetupPosition {
            stream_id,
            initial_term_id,
            active_term_id,
            term_offset,
        });
    }

    if let Some(value) = get(&Setting::RECEIVE_LOSS_DATA_IN_RANGE) {
        let [stream_id, active_term_id, min_inclusive, max_exclusive] =
            parse_four(&Setting::RECEIVE_LOSS_DATA_IN_RANGE, &value)?;

        spec.data_in_range = Some(crate::media::receive_loss::DataRange {
            stream_id,
            active_term_id,
            min_inclusive,
            max_exclusive,
        });
    }

    if let Some(value) = get(&Setting::RECEIVE_LOSS_DROP_HEARTBEATS) {
        spec.drop_heartbeats = parse_bool(&Setting::RECEIVE_LOSS_DROP_HEARTBEATS, &value)?;
    }

    if spec.drop_heartbeats && spec.until_ms.is_none() {
        return Err(ConfigError::ConflictingSettings {
            first: Setting::RECEIVE_LOSS_DROP_HEARTBEATS.property,
            second: Setting::RECEIVE_LOSS_UNTIL_MILLIS.property,
        });
    }

    if let Some(value) = get(&Setting::RECEIVE_LOSS_ENDPOINT_SKIP) {
        spec.endpoint_skip = Some(value);
    }

    let named: [(&'static str, bool); 3] = [
        (
            Setting::RECEIVE_LOSS_SETUP_AT_POSITION.property,
            spec.setup_at_position.is_some(),
        ),
        (
            Setting::RECEIVE_LOSS_DATA_IN_RANGE.property,
            spec.data_in_range.is_some(),
        ),
        (
            Setting::RECEIVE_LOSS_STREAM_ID.property,
            spec.stream_id.is_some() || spec.every.is_some() || spec.until_ms.is_some(),
        ),
    ];

    let mut rules = named.iter().filter(|(_, set)| *set).map(|(name, _)| *name);

    if let (Some(first), Some(second)) = (rules.next(), rules.next()) {
        return Err(ConfigError::ConflictingSettings { first, second });
    }

    Ok((!spec.is_empty()).then_some(spec))
}

/// One comma-separated `int32`, which is what a rule's own scalar is.
fn parse_int32(setting: &Setting, value: &str) -> Result<i32, ConfigError> {
    value
        .trim()
        .parse::<i32>()
        .map_err(|_| ConfigError::OutOfRange {
            name: setting.property,
            value: value.to_owned(),
        })
}

/// Four comma-separated `int32`s — the spelling of both positioned rules
/// (`<stream>,<term>,<min>,<max>`).
fn parse_four(setting: &Setting, value: &str) -> Result<[i32; 4], ConfigError> {
    let refused = || ConfigError::OutOfRange {
        name: setting.property,
        value: value.to_owned(),
    };

    let parts: Vec<&str> = value.split(',').collect();

    if parts.len() != 4 {
        return Err(refused());
    }

    let mut parsed = [0i32; 4];

    for (slot, text) in parsed.iter_mut().zip(parts) {
        *slot = text.trim().parse::<i32>().map_err(|_| refused())?;
    }

    Ok(parsed)
}

fn parse_bool(setting: &Setting, value: &str) -> Result<bool, ConfigError> {
    match value {
        "1" | "on" | "true" => Ok(true),
        "0" | "off" | "false" => Ok(false),
        other => Err(ConfigError::NotABoolean {
            name: setting.property,
            value: other.to_owned(),
        }),
    }
}

/// Parse a byte count, with the reference's suffixes
/// (`aeron-client/src/main/c/util/aeron_parse_util.c:42-105`): `k`, `m`, `g`,
/// either case, as binary multiples.
fn parse_size64(setting: &Setting, value: &str) -> Result<usize, ConfigError> {
    let (digits, multiplier) = if let Some(head) = value.strip_suffix(['k', 'K']) {
        (head, 1024usize)
    } else if let Some(head) = value.strip_suffix(['m', 'M']) {
        (head, 1024 * 1024)
    } else if let Some(head) = value.strip_suffix(['g', 'G']) {
        (head, 1024 * 1024 * 1024)
    } else {
        (value, 1)
    };

    let count: usize = digits.parse().map_err(|_| ConfigError::NotANumber {
        name: setting.property,
        value: value.to_owned(),
    })?;

    count
        .checked_mul(multiplier)
        .ok_or_else(|| ConfigError::OutOfRange {
            name: setting.property,
            value: value.to_owned(),
        })
}

/// A size setting with the reference's own bounds
/// (`aeron_config_parse_size64`'s `min` and `max` arguments,
/// `aeron-client/src/main/c/util/aeron_parse_util.c:170-268`), as the `i32` the
/// driver holds it in.
/// Parse a count and refuse it outside `min..=max`.
///
/// The reference *clamps* — its setters run the value through
/// `aeron_driver_context_clamp_value` (`aeron_driver_context.c:3440-3447`) —
/// and this refuses instead, which is the divergence `docs/compat.md` records
/// for every other bounded setting here: a value that means something other
/// than what it spells is a typo rather than a configuration.
///
/// # Errors
///
/// [`ConfigError::OutOfRange`] outside the bounds, and whatever
/// [`parse_size64`] gives for a value that is not a number.
fn parse_bounded_usize(
    setting: &Setting,
    value: &str,
    min: u64,
    max: u64,
) -> Result<usize, ConfigError> {
    let parsed = u64::try_from(parse_size64(setting, value)?).unwrap_or(u64::MAX);

    if parsed < min || parsed > max {
        return Err(ConfigError::OutOfRange {
            name: setting.property,
            value: value.to_owned(),
        });
    }

    Ok(usize::try_from(parsed).unwrap_or(usize::MAX))
}

fn parse_bounded_size32(
    setting: &Setting,
    value: &str,
    min: u64,
    max: u64,
) -> Result<i32, ConfigError> {
    let parsed = u64::try_from(parse_size64(setting, value)?).unwrap_or(u64::MAX);

    if parsed < min || parsed > max {
        return Err(ConfigError::OutOfRange {
            name: setting.property,
            value: value.to_owned(),
        });
    }

    i32::try_from(parsed).map_err(|_| ConfigError::OutOfRange {
        name: setting.property,
        value: value.to_owned(),
    })
}

/// Parse a plain count, the way `aeron_config_parse_uint64` does: digits, and
/// nothing else.
/// A flow-control supplier, named the way the reference names it — its symbol,
/// or the short name beside it in the same table
/// (`aeron_flow_control_strategy_supplier_load`, `aeron_flow_control.c:70-79`).
///
/// # Errors
///
/// [`ConfigError::UnknownSupplier`] for a name the reference's own table does
/// not hold, which in the reference makes the context fail to initialise.
fn parse_supplier(setting: &Setting, value: &str) -> Result<Supplier, ConfigError> {
    Supplier::from_name(value).ok_or_else(|| ConfigError::UnknownSupplier {
        name: setting.property,
        value: value.to_owned(),
    })
}

/// Check a transport bindings name against the one table this build holds.
///
/// The reference scans a table it compiles in, under either the alias or the
/// symbol each entry carries (`aeron_symbol_table.c:48-49`), and that table
/// holds one entry: `default`, whose symbol is
/// `aeron_udp_channel_transport_bindings_default`
/// (`media/aeron_udp_channel_transport_bindings.c:59-66`). Only after that does
/// it `dlsym` the name (`aeron_symbol_table.c:80-86`), which is how a bindings
/// object linked into the same executable is found; when that fails too, its
/// context init fails (`:88-92`). This build serves both spellings of the one
/// entry and refuses everything else, because the `dlsym` step is loading code
/// (ADR-0002).
///
/// Both settings are parsed the same way: the conductor's has no other value
/// in the reference's table either.
///
/// # Errors
///
/// [`ConfigError::UnknownTransportBindings`] for any other name.
fn parse_transport_bindings(
    setting: &Setting,
    value: &str,
) -> Result<crate::media::TransportBindings, ConfigError> {
    match value {
        "default" | "aeron_udp_channel_transport_bindings_default" => {
            Ok(crate::media::TransportBindings::Default)
        }
        other => Err(ConfigError::UnknownTransportBindings {
            name: setting.property,
            value: other.to_owned(),
        }),
    }
}

/// The congestion-control supplier a property names
/// (`aeron_congestion_control_strategy_supplier_load`'s table,
/// `aeron_congestion_control.c:45-62`).
fn parse_congestion_control_supplier(
    setting: &Setting,
    value: &str,
) -> Result<crate::congestion_control::Supplier, ConfigError> {
    crate::congestion_control::Supplier::from_name(value).ok_or_else(|| {
        ConfigError::UnknownSupplier {
            name: setting.property,
            value: value.to_owned(),
        }
    })
}

fn parse_count(setting: &Setting, value: &str) -> Result<i64, ConfigError> {
    value.parse().map_err(|_| ConfigError::NotANumber {
        name: setting.property,
        value: value.to_owned(),
    })
}

/// Parse a duration in nanoseconds, with the reference's suffixes
/// (`aeron-client/src/main/c/util/aeron_parse_util.c:170-268`): `s`, `ms`,
/// `us`, `ns`, either case.
/// The duration a CUBIC property names, or `None` when it is not one.
///
/// Read lazily, at the point the reference reads it: CUBIC's supplier calls
/// `aeron_parse_duration_ns` on the `getenv` result and fails the image when it
/// will not parse (`aeron_congestion_control.c:394-402`). A driver whose start
/// depended on this value would be one the reference does not have.
pub(crate) fn cubic_duration(value: &str) -> Option<i64> {
    parse_duration_ns(&Setting::CUBIC_INITIAL_RTT, value).ok()
}

/// One slot's idle strategy from its two settings — the name and the init args
/// beside it, which the reference reads separately
/// (`aeron_driver_context.c:1180-1230`).
///
/// The name is checked **here**, at resolve time, because the reference checks
/// it at the same point and refuses to start over it: an unknown name makes its
/// loader return null and its context jump to the error arm (`:1182-1188`). A
/// typo in an idle strategy name is not a driver that idles differently.
fn idle_strategy(
    get: &impl Fn(&Setting) -> Option<String>,
    default_name: &str,
    name_setting: &Setting,
    args_setting: &Setting,
    default_args: Option<&str>,
) -> Result<IdleStrategySetting, ConfigError> {
    let name = get(name_setting);

    // The arguments the strategy gets, from the first of three places that has
    // one: what the caller configured, then — only when the strategy was *not*
    // named — the slot's own default, and otherwise nothing, which leaves the
    // strategy to its own fallback.
    //
    // That middle rung is the reference's and is conditional on the name env
    // var (`aeron_driver_context.c:1235-1237`). Naming `sleep-ns` while naming
    // no arguments gives one **nanosecond** there too (`aeron_agent.c:56-59`),
    // so the condition must not be papered over: a named strategy keeps its own
    // default, and only the unnamed slot gets the slot's args.
    //
    // The first rung is deliberately unconditional, and is the one place this
    // parts with the reference: the reference ignores `..._INIT_ARGS` whenever
    // the name is unset, and this honours it. A caller who went to the trouble
    // of writing arguments gets them. Recorded in `docs/compat.md`.
    let init_args = get(args_setting).or_else(|| {
        if name.is_some() {
            None
        } else {
            default_args.map(str::to_owned)
        }
    });

    let setting = IdleStrategySetting {
        name: name.unwrap_or_else(|| default_name.to_owned()),
        init_args,
    };

    match setting.strategy() {
        Some(_) => Ok(setting),
        None => Err(ConfigError::UnknownIdleStrategy {
            name: name_setting.property,
            value: setting.name,
        }),
    }
}

/// The same parse, without a setting to blame: `None` when the value is not a
/// duration. Used by the idle strategies' init args, which the reference reads
/// with this very function (`aeron_idle_strategy_sleeping_init_args`,
/// `aeron_agent.c:47-66`).
pub(crate) fn duration_ns(value: &str) -> Option<i64> {
    let lower = value.to_ascii_lowercase();
    let (digits, multiplier) = split_duration(&lower);

    digits.parse::<i64>().ok()?.checked_mul(multiplier)
}

/// A duration's digits and the multiplier its suffix asks for
/// (`aeron_parse_duration_ns`, `util/aeron_parse_util.c:193-266`).
///
/// No suffix at all is nanoseconds — and a suffix that is not one of these
/// leaves the letters in the digits, which is what makes the caller's parse
/// fail on `1m` or `1x` rather than read them as a number.
fn split_duration(value: &str) -> (&str, i64) {
    if let Some(head) = value.strip_suffix("ns") {
        (head, 1)
    } else if let Some(head) = value.strip_suffix("us") {
        (head, 1_000)
    } else if let Some(head) = value.strip_suffix("ms") {
        (head, 1_000_000)
    } else if let Some(head) = value.strip_suffix('s') {
        (head, 1_000_000_000)
    } else {
        (value, 1)
    }
}

fn parse_duration_ns(setting: &Setting, value: &str) -> Result<i64, ConfigError> {
    let lower = value.to_ascii_lowercase();
    let (digits, multiplier) = split_duration(&lower);

    let count: i64 = digits.parse().map_err(|_| ConfigError::NotANumber {
        name: setting.property,
        value: value.to_owned(),
    })?;

    count
        .checked_mul(multiplier)
        .ok_or_else(|| ConfigError::OutOfRange {
            name: setting.property,
            value: value.to_owned(),
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Resolve against an empty environment.
    fn resolve(properties: &[(&str, &str)]) -> Result<DriverConfig, ConfigError> {
        let owned: Vec<(String, String)> = properties
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        DriverConfig::resolve(&owned, &|_| None)
    }

    /// Resolve against a fixed environment.
    fn resolve_with_env(
        properties: &[(&str, &str)],
        env: &[(&str, &str)],
    ) -> Result<DriverConfig, ConfigError> {
        let owned: Vec<(String, String)> = properties
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        DriverConfig::resolve(&owned, &|name| {
            env.iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| (*value).to_owned())
        })
    }

    /// The two wildcard port ranges, under both of the names every setting
    /// answers to — including the property the Java client writes, which is
    /// the one a system test sets (`WildcardPortManagerSystemTest.java:68-69`).
    #[test]
    fn the_wildcard_port_ranges_are_read_and_a_bad_one_stops_the_driver() {
        let config = resolve_with_env(
            &[
                ("deepmsg.dir", "/tmp/aeron"),
                ("aeron.sender.wildcard.port.range", "20702 20702"),
            ],
            &[("AERON_RECEIVER_WILDCARD_PORT_RANGE", "20700 20701")],
        )
        .expect("a config");

        assert_eq!(
            PortRange {
                low: 20702,
                high: 20702
            },
            config.sender_wildcard_port_range
        );
        assert_eq!(
            PortRange {
                low: 20700,
                high: 20701
            },
            config.receiver_wildcard_port_range
        );

        // A driver that named none is the kernel's wildcard, not an empty
        // range: the manager leaves the zero alone.
        assert_eq!(
            PortRange::OS_WILDCARD,
            resolve(&[("deepmsg.dir", "/tmp/aeron")])
                .expect("a config")
                .receiver_wildcard_port_range
        );

        // The three ways a range is not one, and the one that would look right
        // to a reader who never read the parser.
        for (value, reason) in [
            ("20700-20701", PortRangeError::SecondPart),
            ("20700", PortRangeError::SecondPart),
            ("20701 20700", PortRangeError::LowAboveHigh),
        ] {
            let error = resolve(&[
                ("deepmsg.dir", "/tmp/aeron"),
                ("aeron.sender.wildcard.port.range", value),
            ])
            .expect_err("a range that is not one");

            assert_eq!(
                format!(
                    "sender.wildcard.port.range is {value}, which is not a port range: {reason}"
                ),
                error.to_string()
            );
        }
    }

    /// The resolver settings, under both of the names every setting answers
    /// to — and the two cross-field rules the reference has for them.
    #[test]
    fn the_resolver_settings_are_read_and_the_pair_that_must_agree_is_checked() {
        let config = resolve_with_env(
            &[("deepmsg.dir", "/tmp/aeron")],
            &[
                ("AERON_NAME_RESOLVER_SUPPLIER", "driver"),
                ("AERON_DRIVER_RESOLVER_NAME", "A"),
                ("AERON_DRIVER_RESOLVER_INTERFACE", "0.0.0.0:8050"),
                ("AERON_DRIVER_RESOLVER_BOOTSTRAP_NEIGHBOR", "localhost:8051"),
                ("AERON_DRIVER_RESOLVER_NEIGHBOR_TIMEOUT", "3s"),
                ("AERON_DRIVER_RESOLVER_SELF_RESOLUTION_INTERVAL", "250ms"),
                (
                    "AERON_DRIVER_RESOLVER_NEIGHBOR_RESOLUTION_INTERVAL",
                    "500ms",
                ),
                (
                    "AERON_DRIVER_RESOLVER_BOOTSTRAP_NEIGHBOR_RESOLUTION_INTERVAL",
                    "4s",
                ),
                ("AERON_DRIVER_NAME_RESOLVER_THRESHOLD", "1s"),
                ("AERON_NAME_RESOLVER_INIT_ARGS", "a,b,c"),
            ],
        )
        .expect("a config");

        assert_eq!(
            crate::name_resolver::Supplier::Driver,
            config.name_resolver_supplier
        );
        assert_eq!(Some("A".to_owned()), config.resolver_name);
        assert_eq!(Some("0.0.0.0:8050".to_owned()), config.resolver_interface);
        assert_eq!(
            Some("localhost:8051".to_owned()),
            config.resolver_bootstrap_neighbor
        );
        assert_eq!(3_000_000_000, config.resolver_neighbor_timeout_ns);
        assert_eq!(250_000_000, config.resolver_self_resolution_interval_ns);
        assert_eq!(500_000_000, config.resolver_neighbor_resolution_interval_ns);
        assert_eq!(
            4_000_000_000,
            config.resolver_bootstrap_neighbor_resolution_interval_ns
        );
        assert_eq!(1_000_000_000, config.name_resolver_threshold_ns);

        // The threshold has **no** floor, unlike the four intervals beside it:
        // the reference's own re-resolution test runs one at a nanosecond.
        let threshold = resolve_with_env(
            &[("deepmsg.dir", "/tmp/aeron")],
            &[("AERON_DRIVER_NAME_RESOLVER_THRESHOLD", "1")],
        )
        .expect("a config");
        assert_eq!(1, threshold.name_resolver_threshold_ns);
        assert_eq!(Some("a,b,c".to_owned()), config.name_resolver_init_args);

        // A name no table has is a driver that does not start — for this
        // supplier as for the two flow-control ones, which is why they share
        // an error.
        let unknown = resolve(&[
            ("deepmsg.dir", "/tmp/aeron"),
            ("aeron.name.resolver.supplier", "dns"),
        ])
        .expect_err("no such supplier");
        assert!(matches!(unknown, ConfigError::UnknownSupplier { .. }));

        // An interface with no name is the reference's own refusal
        // (`aeron_driver_context.c:608-615`): a resolver that gossips has to
        // say what it is called.
        let nameless = resolve_with_env(
            &[("deepmsg.dir", "/tmp/aeron")],
            &[("AERON_DRIVER_RESOLVER_INTERFACE", "0.0.0.0:8050")],
        )
        .expect_err("a name is required");
        assert!(matches!(nameless, ConfigError::ResolverNameRequired));

        // And every interval has a floor of a millisecond, because a resolver
        // that gossips faster than that is a busy loop
        // (`aeron_config_parse_duration_ns(..., 1000 * 1000, INT64_MAX)`).
        let too_fast = resolve_with_env(
            &[("deepmsg.dir", "/tmp/aeron")],
            &[("AERON_DRIVER_RESOLVER_SELF_RESOLUTION_INTERVAL", "1us")],
        )
        .expect_err("below the floor");
        assert!(matches!(too_fast, ConfigError::OutOfRange { .. }));
    }

    /// `aeron.driver.connect` is a boolean like any other, and its default is
    /// the reference's own `true` (`aeron_driver_context.c:249`).
    #[test]
    fn the_driver_connect_setting_is_a_boolean_defaulting_to_true() {
        let unset = resolve(&[("deepmsg.dir", "/tmp/aeron")]).expect("a config");
        assert!(unset.connect_enabled, "the reference's default");

        for (value, expected) in [("false", false), ("true", true)] {
            let config = resolve_with_env(
                &[("deepmsg.dir", "/tmp/aeron")],
                &[("AERON_DRIVER_CONNECT", value)],
            )
            .expect("a config");
            assert_eq!(expected, config.connect_enabled, "{value}");
        }
    }

    /// The two settings whose value is **code** are refused, and the refusal
    /// says which one: this build loads no libraries and looks up no symbols
    /// (ADR-0002), and the reference would not start over an unloadable one
    /// either (`aeron_driver_context.c:546-553`, `:572-578`).
    ///
    /// Quietly dropping them is the failure this prevents: a deployment that
    /// named interceptors or an agent hook would run without them and never
    /// find out.
    /// The NAK delay and the two interceptor lists, which are the settings the
    /// reference reads for the test harness and which this build used to
    /// ignore — `AERON_NAK_UNICAST_DELAY` was one of the five names a field
    /// existed for and nothing bound, and the interceptor lists were accepted
    /// and dropped, which is a deployment injecting no loss and being told
    /// nothing about it.
    #[test]
    fn the_loss_the_harness_injects_is_the_loss_the_driver_reads() {
        use crate::media::interceptor::{Interceptor, LossParams};

        // `dontCoalesceNaksOnReceiverByDefault` sends a bare `0`
        // (`CTestMediaDriver.java:449-452`), which is microseconds and below
        // the reference's floor: `AERON_NAK_UNICAST_DELAY_NS_MIN` is 1000
        // (`aeron_driver_context.c:224`).
        let config = resolve_with_env(
            &[("deepmsg.dir", "/tmp/aeron")],
            &[("AERON_NAK_UNICAST_DELAY", "0")],
        )
        .expect("a config");
        assert_eq!(1_000, config.nak_unicast_delay_ns, "the floor, not zero");

        let config = resolve_with_env(
            &[("deepmsg.dir", "/tmp/aeron")],
            &[("AERON_NAK_UNICAST_DELAY", "10us")],
        )
        .expect("a config");
        assert_eq!(10_000, config.nak_unicast_delay_ns);

        // Nothing named is the driver's own delay, which is the same 1000 ns.
        let config = resolve_with_env(&[("deepmsg.dir", "/tmp/aeron")], &[]).expect("a config");
        assert_eq!(
            crate::loss_detector::NAK_UNICAST_DELAY_NS,
            config.nak_unicast_delay_ns
        );

        // The incoming list, and the arguments that go with it.
        let config = resolve_with_env(
            &[("deepmsg.dir", "/tmp/aeron")],
            &[
                ("AERON_UDP_CHANNEL_INCOMING_INTERCEPTORS", "loss"),
                (
                    "AERON_UDP_CHANNEL_TRANSPORT_BINDINGS_LOSS_ARGS",
                    "rate=0.1|seed=3405691582|recv-msg-mask=0x9",
                ),
            ],
        )
        .expect("a config");
        assert_eq!(
            vec![Interceptor::Loss(LossParams {
                rate: 0.1,
                seed: 3_405_691_582,
                message_type_mask: 0x9,
            })],
            config.incoming_interceptors
        );

        // A name the reference's table does not hold stops the driver, which is
        // its own `goto error` (`aeron_driver_context.c:1313-1320`).
        assert!(matches!(
            resolve_with_env(
                &[("deepmsg.dir", "/tmp/aeron")],
                &[(
                    "AERON_UDP_CHANNEL_INCOMING_INTERCEPTORS",
                    "aeron_ats_interceptor"
                )],
            ),
            Err(ConfigError::Interceptor(
                crate::media::interceptor::InterceptorError::Unknown { .. }
            ))
        ));

        // And so does an outgoing one: none of the three it compiles in has an
        // outgoing half, so every name here is one it cannot resolve.
        assert!(matches!(
            resolve_with_env(
                &[("deepmsg.dir", "/tmp/aeron")],
                &[("AERON_UDP_CHANNEL_OUTGOING_INTERCEPTORS", "loss")],
            ),
            Err(ConfigError::Interceptor(
                crate::media::interceptor::InterceptorError::Unknown { .. }
            ))
        ));
    }

    #[test]
    fn a_setting_that_names_code_is_refused_by_name() {
        for (property, env) in [
            ("driver.dynamic.libraries", "AERON_DRIVER_DYNAMIC_LIBRARIES"),
            ("agent.on.start.function", "AERON_AGENT_ON_START_FUNCTION"),
        ] {
            let error = resolve_with_env(
                &[("deepmsg.dir", "/tmp/aeron")],
                &[(env, "/nonexistent/libaeron_ats.so")],
            )
            .expect_err("this build loads no code");

            match error {
                ConfigError::DynamicLoadingNotSupported { property: named } => {
                    assert_eq!(property, named);
                }
                other => panic!("{property} must be refused by name, got {other}"),
            }

            // And the property spelling is refused too, not only the
            // environment variable.
            let spelled = format!("aeron.{property}");
            let error = resolve(&[("deepmsg.dir", "/tmp/aeron"), (&spelled, "something")])
                .expect_err("likewise");
            assert!(matches!(
                error,
                ConfigError::DynamicLoadingNotSupported { .. }
            ));
        }

        // Empty is not naming one: the harness sets `AERON_EVENT_LOG_DISABLE`
        // to nothing and expects a driver that starts.
        let empty = resolve_with_env(
            &[("deepmsg.dir", "/tmp/aeron")],
            &[
                ("AERON_DRIVER_DYNAMIC_LIBRARIES", ""),
                ("AERON_AGENT_ON_START_FUNCTION", ""),
            ],
        )
        .expect("an empty value names no library");
        assert!(empty.connect_enabled);
    }

    /// The three duty-cycle thresholds: one number doing two jobs. A pass longer
    /// than its slot's threshold is counted by `*_CYCLE_TIME_THRESHOLD_EXCEEDED`
    /// (`aeron_driver_context.c:1061-1073`), and the same number is what that
    /// counter's **label** says it is (`aeron_driver_conductor.c:930-976`).
    ///
    /// The value the harness sends is a **bare nanosecond count** —
    /// `String.valueOf(context.conductorCycleThresholdNs())`
    /// (`CTestMediaDriver.java:294-296`) — so that spelling is pinned here
    /// beside the duration one, and the property names are the Java
    /// `Configuration`'s (`:1070`, `:1085`, `:1100`).
    #[test]
    fn the_cycle_thresholds_are_durations_under_their_own_names() {
        let config = resolve_with_env(
            &[
                ("deepmsg.dir", "/tmp/aeron"),
                ("aeron.driver.conductor.cycle.threshold", "7200s"),
                ("aeron.driver.sender.cycle.threshold", "321us"),
            ],
            &[("AERON_DRIVER_RECEIVER_CYCLE_THRESHOLD", "250000000")],
        )
        .expect("a config");

        assert_eq!(7_200_000_000_000, config.conductor_cycle_threshold_ns);
        assert_eq!(321_000, config.sender_cycle_threshold_ns);
        assert_eq!(
            250_000_000, config.receiver_cycle_threshold_ns,
            "a bare count is nanoseconds, which is what the harness sends"
        );

        // Unset, each is the reference's own hundred milliseconds
        // (`aeron_driver_context.c:238-240`).
        let defaults = resolve(&[("deepmsg.dir", "/tmp/aeron")]).expect("a config");
        assert_eq!(
            CYCLE_THRESHOLD_NS_DEFAULT,
            defaults.conductor_cycle_threshold_ns
        );
        assert_eq!(
            CYCLE_THRESHOLD_NS_DEFAULT,
            defaults.sender_cycle_threshold_ns
        );
        assert_eq!(
            CYCLE_THRESHOLD_NS_DEFAULT,
            defaults.receiver_cycle_threshold_ns
        );
    }

    /// The three cubic settings are the only ones this driver carries as
    /// **strings** and parses where the supplier is built
    /// (`aeron_congestion_control.c:392-402`), and the supplier's own name is
    /// the one cubic setting that fails the *driver*: the reference's load
    /// returns `NULL` and its context init goes to `error`
    /// (`aeron_driver_context.c:586-592`).
    #[test]
    fn the_cubic_settings_are_carried_and_the_supplier_name_is_checked() {
        let config = resolve(&[
            ("deepmsg.dir", "/tmp/aeron"),
            ("aeron.cubiccongestioncontrol.initialrtt", "1s"),
            ("aeron.cubiccongestioncontrol.measurertt", "true"),
            ("aeron.cubiccongestioncontrol.tcpmode", "on"),
            ("aeron.congestioncontrol.supplier", "cubic"),
        ])
        .expect("a config");

        assert_eq!(Some("1s".to_owned()), config.cubic_initial_rtt);
        assert_eq!(Some(1_000_000_000), config.cubic_initial_rtt_ns());
        assert!(config.cubic_measure_rtt);
        assert!(config.cubic_tcp_mode);
        assert_eq!(
            crate::congestion_control::Supplier::Cubic,
            config.congestion_control_supplier
        );

        // A duration that will not parse is **not** an error here: it is an
        // image that will not be built, which is where the reference fails it.
        let unparseable = resolve(&[
            ("deepmsg.dir", "/tmp/aeron"),
            ("aeron.cubiccongestioncontrol.initialrtt", "soon"),
        ])
        .expect("a config");

        assert_eq!(Some("soon".to_owned()), unparseable.cubic_initial_rtt);
        assert_eq!(None, unparseable.cubic_initial_rtt_ns());

        // And a supplier this build cannot load stops the driver, as the
        // reference's does.
        assert!(matches!(
            resolve(&[
                ("deepmsg.dir", "/tmp/aeron"),
                (
                    "aeron.congestioncontrol.supplier",
                    "aeron_cubic_congestion_control_strategy_supplier"
                ),
            ]),
            Err(ConfigError::UnknownSupplier { .. })
        ));
    }

    #[test]
    fn a_loss_generator_is_installed_only_when_a_frame_count_was_asked_for() {
        use crate::media::loss_generator::SendDataLoss;

        // The one setting with no reference variable behind it: our property,
        // our spelling, and a count rather than the reference's rate.
        assert_eq!(
            Some(SendDataLoss::EveryNthDatagram(8)),
            resolve_with_env(
                &[("deepmsg.dir", "/tmp/aeron")],
                &[("DEEPMSG_DEBUG_SEND_DATA_LOSS_DROP_EVERY", "8")]
            )
            .expect("a config")
            .send_data_loss
        );

        assert_eq!(
            Option::None,
            resolve(&[("deepmsg.dir", "/tmp/aeron")])
                .expect("a config")
                .send_data_loss,
            "a driver nobody configured injects nothing"
        );

        assert_eq!(
            Option::None,
            resolve(&[
                ("deepmsg.dir", "/tmp/aeron"),
                ("deepmsg.debug.send.data.loss.drop.every", "0")
            ])
            .expect("a config")
            .send_data_loss,
            "zero is the same as unset"
        );
    }

    /// The send-side blackout: the two settings that name it, the default
    /// `pass.first` of zero, and that a rate and a blackout are two rules.
    #[test]
    fn the_send_loss_settings_become_one_rule() {
        use crate::media::loss_generator::SendDataLoss;

        let config = resolve(&[
            ("deepmsg.dir", "/tmp/aeron"),
            ("deepmsg.debug.send.data.loss.pass.first", "6"),
            ("deepmsg.debug.send.data.loss.hold.millis", "2000"),
        ])
        .expect("a budget and a hold are one rule");

        assert_eq!(
            Some(SendDataLoss::Blackout {
                pass_first: 6,
                hold: Duration::from_millis(2000),
            }),
            config.send_data_loss
        );

        // A hold on its own opens on the first datagram that carries a message,
        // which is `pass.first` of zero.
        assert_eq!(
            Some(SendDataLoss::Blackout {
                pass_first: 0,
                hold: Duration::from_millis(1000),
            }),
            resolve(&[
                ("deepmsg.dir", "/tmp/aeron"),
                ("deepmsg.debug.send.data.loss.hold.millis", "1000"),
            ])
            .expect("a hold alone is a rule")
            .send_data_loss
        );

        // A budget without a hold asks for nothing to withhold, which is a
        // mistake rather than a rule.
        assert!(matches!(
            resolve(&[
                ("deepmsg.dir", "/tmp/aeron"),
                ("deepmsg.debug.send.data.loss.pass.first", "6"),
            ]),
            Err(ConfigError::ConflictingSettings { .. })
        ));

        // And a rate beside a blackout is two rules, which is refused.
        assert!(matches!(
            resolve(&[
                ("deepmsg.dir", "/tmp/aeron"),
                ("deepmsg.debug.send.data.loss.drop.every", "4"),
                ("deepmsg.debug.send.data.loss.hold.millis", "2000"),
            ]),
            Err(ConfigError::ConflictingSettings { .. })
        ));
    }

    /// A blackout can be asked to take the heartbeats too — the rule that
    /// starves an image rather than starving a response — and the modifier
    /// without a blackout to modify is refused.
    #[test]
    fn a_blackout_can_be_asked_to_take_the_heartbeats_too() {
        let config = resolve(&[
            ("deepmsg.dir", "/tmp/aeron"),
            ("deepmsg.debug.receive.data.loss.stream.id", "5101"),
            ("deepmsg.debug.receive.data.loss.pass.first", "10"),
            ("deepmsg.debug.receive.data.loss.until.millis", "1200"),
            ("deepmsg.debug.receive.data.loss.drop.heartbeats", "true"),
        ])
        .expect("a blackout that takes the heartbeats");

        let spec = config.receive_data_loss.expect("the settings ask for loss");
        assert!(spec.drop_heartbeats);
        assert_eq!(Some(10), spec.pass_first);
        assert_eq!(Some(1200), spec.until_ms);

        assert!(matches!(
            resolve(&[
                ("deepmsg.dir", "/tmp/aeron"),
                ("deepmsg.debug.receive.data.loss.drop.heartbeats", "true"),
            ]),
            Err(ConfigError::ConflictingSettings { .. })
        ));
    }

    /// The receive-side family: which settings make which rule, and that two
    /// rules at once are a refusal rather than a precedence.
    #[test]
    fn the_receive_loss_settings_become_one_rule() {
        use crate::media::receive_loss::{DataRange, SetupPosition};

        let config = resolve(&[
            ("deepmsg.dir", "/tmp/aeron"),
            ("deepmsg.debug.receive.data.loss.stream.id", "5101"),
            ("deepmsg.debug.receive.data.loss.every", "2"),
        ])
        .expect("a stream and a rate are one rule");

        let spec = config.receive_data_loss.expect("the settings ask for loss");
        assert_eq!(Some(5101), spec.stream_id);
        assert_eq!(Some(2), spec.every);
        assert_eq!(None, spec.endpoint_skip);

        let config = resolve(&[
            ("deepmsg.dir", "/tmp/aeron"),
            (
                "deepmsg.debug.receive.data.loss.setup.at.position",
                "5101, 100, 101, 4096",
            ),
        ])
        .expect("one handshake is one rule");

        assert_eq!(
            Some(SetupPosition {
                stream_id: 5101,
                initial_term_id: 100,
                active_term_id: 101,
                term_offset: 4096,
            }),
            config.receive_data_loss.expect("a rule").setup_at_position,
        );

        let config = resolve(&[
            ("deepmsg.dir", "/tmp/aeron"),
            (
                "deepmsg.debug.receive.data.loss.data.in.range",
                "5101,5,0,4096",
            ),
            (
                "deepmsg.debug.receive.data.loss.endpoint.skip",
                "init-term-id=",
            ),
        ])
        .expect("a range with a skip is one rule");

        let spec = config.receive_data_loss.expect("a rule");
        assert_eq!(
            Some(DataRange {
                stream_id: 5101,
                active_term_id: 5,
                min_inclusive: 0,
                max_exclusive: 4096,
            }),
            spec.data_in_range,
        );
        assert_eq!(Some("init-term-id=".to_owned()), spec.endpoint_skip);

        // Nothing named is no rule at all, and the driver drops nothing.
        assert_eq!(
            Option::None,
            resolve(&[("deepmsg.dir", "/tmp/aeron")])
                .expect("a config")
                .receive_data_loss,
        );

        // ★ Two rules at once: refused, because which one won would be an
        // implementation detail rather than a documented order.
        assert!(
            matches!(
                resolve(&[
                    ("deepmsg.dir", "/tmp/aeron"),
                    ("deepmsg.debug.receive.data.loss.stream.id", "5101"),
                    (
                        "deepmsg.debug.receive.data.loss.data.in.range",
                        "5101,5,0,4096"
                    ),
                ]),
                Err(ConfigError::ConflictingSettings { .. })
            ),
            "two rules must not both be in force",
        );

        // A blackout: pass the stream's first two frames, withhold for three
        // seconds, and then let everything through — the shape the reference's
        // response-dropping cases need, and the only rule here that ends by
        // itself.
        let config = resolve(&[
            ("deepmsg.dir", "/tmp/aeron"),
            ("deepmsg.debug.receive.data.loss.stream.id", "20"),
            ("deepmsg.debug.receive.data.loss.pass.first", "2"),
            ("deepmsg.debug.receive.data.loss.until.millis", "3000"),
        ])
        .expect("a stream and a blackout are one rule");

        let spec = config.receive_data_loss.expect("a rule");
        assert_eq!(Some(20), spec.stream_id);
        assert_eq!(Some(2), spec.pass_first);
        assert_eq!(Some(3000), spec.until_ms);

        // Without the window there is no blackout, and a `pass.first` on its own
        // says nothing — refused rather than read as an empty rule.
        assert!(matches!(
            resolve(&[
                ("deepmsg.dir", "/tmp/aeron"),
                ("deepmsg.debug.receive.data.loss.pass.first", "2"),
            ]),
            Err(ConfigError::ConflictingSettings { .. })
        ));

        // ★ And the window has **two ends**: where it opens is a moment the
        // reference's response-dropping cases need and frames cannot name.
        let config = resolve(&[
            ("deepmsg.dir", "/tmp/aeron"),
            ("deepmsg.debug.receive.data.loss.stream.id", "20"),
            ("deepmsg.debug.receive.data.loss.from.millis", "1000"),
            ("deepmsg.debug.receive.data.loss.until.millis", "8000"),
        ])
        .expect("a span is one rule");

        let spec = config.receive_data_loss.expect("a rule");
        assert_eq!(Some(1000), spec.from_ms);
        assert_eq!(Some(8000), spec.until_ms);

        // Where the window opens says nothing without where it shuts.
        assert!(matches!(
            resolve(&[
                ("deepmsg.dir", "/tmp/aeron"),
                ("deepmsg.debug.receive.data.loss.from.millis", "1000"),
            ]),
            Err(ConfigError::ConflictingSettings { .. })
        ));

        // And a window that opens at or after it shuts is a rule that says
        // nothing, so it is refused rather than quietly read as one.
        for from in ["8000", "9000"] {
            assert!(
                matches!(
                    resolve(&[
                        ("deepmsg.dir", "/tmp/aeron"),
                        ("deepmsg.debug.receive.data.loss.from.millis", from),
                        ("deepmsg.debug.receive.data.loss.until.millis", "8000"),
                    ]),
                    Err(ConfigError::OutOfRange { .. })
                ),
                "from={from} against until=8000 must be refused"
            );
        }

        // A rate and a blackout both answer "which matching frames", and
        // differently.
        assert!(matches!(
            resolve(&[
                ("deepmsg.dir", "/tmp/aeron"),
                ("deepmsg.debug.receive.data.loss.every", "2"),
                ("deepmsg.debug.receive.data.loss.until.millis", "3000"),
            ]),
            Err(ConfigError::ConflictingSettings { .. })
        ));

        // And a rule whose value is not four numbers is refused rather than
        // half-read.
        assert!(matches!(
            resolve(&[
                ("deepmsg.dir", "/tmp/aeron"),
                ("deepmsg.debug.receive.data.loss.data.in.range", "5101,5,0"),
            ]),
            Err(ConfigError::OutOfRange { .. })
        ));
    }

    #[test]
    fn a_loss_rate_of_one_is_refused_rather_than_emptying_the_wire() {
        // Every frame dropped is a driver that sends nothing at all, which is
        // a typo or a missing digit rather than a configuration: it is worth a
        // refusal, not a silent outage.
        for value in ["1", "-1", "many"] {
            assert!(
                matches!(
                    resolve(&[
                        ("deepmsg.dir", "/tmp/aeron"),
                        ("deepmsg.debug.send.data.loss.drop.every", value)
                    ]),
                    Err(ConfigError::OutOfRange { .. } | ConfigError::NotANumber { .. })
                ),
                "{value:?} must not install a generator"
            );
        }
    }

    /// The reference's own C harness writes this property the Java way, in all
    /// three places it sets it, because the value was written for a Java
    /// process. A driver standing in for that process meets those names on
    /// every run of that suite, and meeting them with a start-up failure is a
    /// suite that cannot begin.
    #[test]
    fn the_java_spelling_of_the_two_validators_is_the_two_validators() {
        for (spelling, policy) in [
            ("allow", TerminationPolicy::Allow),
            (
                "io.aeron.driver.DefaultAllowTerminationValidator",
                TerminationPolicy::Allow,
            ),
            ("deny", TerminationPolicy::Deny),
            (
                "io.aeron.driver.DefaultDenyTerminationValidator",
                TerminationPolicy::Deny,
            ),
        ] {
            let config = resolve(&[
                ("deepmsg.dir", "/tmp/aeron"),
                ("aeron.driver.termination.validator", spelling),
            ])
            .expect(spelling);
            assert_eq!(policy, config.termination, "{spelling}");
        }

        // Two names recognised is not code loading: a validator of somebody
        // else's is still refused, and still by name.
        let error = resolve(&[
            ("deepmsg.dir", "/tmp/aeron"),
            (
                "aeron.driver.termination.validator",
                "com.example.MyValidator",
            ),
        ])
        .expect_err("a class this build cannot load must stop it");
        assert!(
            matches!(error, ConfigError::UnknownValidator { .. }),
            "{error:?}"
        );
    }

    #[test]
    fn the_defaults_are_the_reference_defaults() {
        let config = DriverConfig::default();

        assert_eq!(CncLayout::default(), config.layout);
        assert_eq!(10_000_000_000, config.client_liveness_timeout_ns);
        assert_eq!(1_000_000_000, config.timer_interval_ns);
        assert_eq!(1_000_000_000, config.counter_free_to_reuse_ns);
        assert_eq!(TerminationPolicy::Deny, config.termination);
        assert!(!config.dirs_delete_on_start);
        assert!(!config.dirs_delete_on_shutdown);
        assert!(!config.warn_if_dirs_exist);
        assert!(config.aeron_dir.as_os_str().is_empty());
    }

    #[test]
    fn an_empty_value_is_an_unset_value() {
        // The reference reads an empty `-D` value as "not set"
        // (`aeron_properties_util.c:151-179`). Here that has to mean the
        // mandatory-directory check fails, because the empty path would skip
        // the directory discipline and write the CnC file into the working
        // directory instead.
        for empty in ["", "   ", "\t"] {
            assert!(
                matches!(
                    resolve(&[("deepmsg.dir", empty)]),
                    Err(ConfigError::MissingAeronDir { .. })
                ),
                "{empty:?} must not be a directory"
            );
        }

        assert!(
            matches!(
                resolve_with_env(&[("aeron.dir", "/tmp/aeron")], &[("DEEPMSG_DIR", "")]),
                Err(ConfigError::MissingAeronDir { .. })
            ),
            "our empty environment value must not shadow the reference's flag"
        );

        // And an empty value for any other setting is "unset", not a parse
        // error: a deployment's configuration file may carry a blank line for
        // something it does not configure.
        let config = resolve(&[
            ("deepmsg.dir", "/tmp/deepmsg"),
            ("deepmsg.timer.interval", ""),
        ])
        .expect("resolve");
        assert_eq!(1_000_000_000, config.timer_interval_ns, "the default");
    }

    #[test]
    fn the_liveness_window_must_outlast_the_tier_that_checks_it() {
        // Zero or negative first: the metadata field is a contract with every
        // client, and zero is a promise of immediate reaping.
        for bad in ["0", "-1ns"] {
            assert!(
                matches!(
                    resolve(&[
                        ("deepmsg.dir", "/tmp/deepmsg"),
                        ("deepmsg.client.liveness.timeout", bad),
                    ]),
                    Err(ConfigError::OutOfRange { .. })
                ),
                "{bad} must be refused"
            );
        }

        // And a window the timeout tier cannot honour: the reference refuses
        // `client_liveness_timeout_ns <= timer_interval_ns`
        // (`aeron_driver_context.c:1570-1577`).
        assert!(matches!(
            resolve(&[
                ("deepmsg.dir", "/tmp/deepmsg"),
                ("deepmsg.timer.interval", "1s"),
                ("deepmsg.client.liveness.timeout", "1s"),
            ]),
            Err(ConfigError::OutOfRange { .. })
        ));
        assert!(
            resolve(&[
                ("deepmsg.dir", "/tmp/deepmsg"),
                ("deepmsg.timer.interval", "1s"),
                ("deepmsg.client.liveness.timeout", "1001ms"),
            ])
            .is_ok(),
            "one millisecond more is enough"
        );
    }

    /// `aeron.publication.unblock.timeout`, and the first of the two rules in
    /// `aeron_driver_validate_unblock_timeout` (`aeron_driver_context.c:1558-1581`):
    /// the window has to outlast the liveness window, because a client the
    /// driver has not yet given up on may still be about to commit its claim.
    #[test]
    fn the_unblock_window_binds_and_must_outlast_the_liveness_window() {
        let config = resolve(&[("deepmsg.dir", "/tmp/deepmsg")]).expect("the defaults");

        assert_eq!(
            PUBLICATION_UNBLOCK_TIMEOUT_NS_DEFAULT, config.publication_unblock_timeout_ns,
            "the reference's fifteen seconds"
        );

        let config = resolve_with_env(
            &[("deepmsg.dir", "/tmp/deepmsg")],
            &[("AERON_PUBLICATION_UNBLOCK_TIMEOUT", "20s")],
        )
        .expect("twenty seconds outlasts the liveness window");
        assert_eq!(20_000_000_000, config.publication_unblock_timeout_ns);

        // The liveness default is ten seconds, so this is a window that would
        // unblock a client the driver has not given up on.
        assert!(matches!(
            resolve(&[
                ("deepmsg.dir", "/tmp/deepmsg"),
                ("deepmsg.publication.unblock.timeout", "10s"),
            ]),
            Err(ConfigError::OutOfRange { .. })
        ));
        assert!(
            resolve(&[
                ("deepmsg.dir", "/tmp/deepmsg"),
                ("deepmsg.publication.unblock.timeout", "10001ms"),
            ])
            .is_ok(),
            "one millisecond more is enough"
        );
    }

    /// `aeron.driver.stream.session.limit` had a value and no name: the
    /// dispatcher already refuses a stream beyond it
    /// (`aeron_data_packet_dispatcher.c:494-498`), and nothing could set it.
    #[test]
    fn the_stream_session_limit_answers_to_its_two_names() {
        let config = resolve_with_env(
            &[("deepmsg.dir", "/tmp/deepmsg")],
            &[("AERON_DRIVER_STREAM_SESSION_LIMIT", "4")],
        )
        .expect("four sessions is a limit");
        assert_eq!(4, config.stream_session_limit);

        let config = resolve(&[
            ("deepmsg.dir", "/tmp/deepmsg"),
            ("aeron.driver.stream.session.limit", "7"),
        ])
        .expect("the property is the other name");
        assert_eq!(7, config.stream_session_limit);

        let config = resolve(&[("deepmsg.dir", "/tmp/deepmsg")]).expect("the defaults");
        assert_eq!(
            STREAM_SESSION_LIMIT_DEFAULT, config.stream_session_limit,
            "the reference's INT32_MAX, which is no limit at all"
        );

        // The reference holds an `int32_t`, so a count the type cannot hold is
        // refused rather than wrapped.
        assert!(
            resolve(&[
                ("deepmsg.dir", "/tmp/deepmsg"),
                (
                    "deepmsg.driver.stream.session.limit",
                    "99999999999999999999"
                ),
            ])
            .is_err()
        );
    }

    /// `aeron.publication.connection.timeout` — the double gap: the field was
    /// here and read by nobody, and the publication that should have read it
    /// carried its own constant instead.
    #[test]
    fn the_connection_timeout_binds_and_reaches_the_publication() {
        let config = resolve_with_env(
            &[("deepmsg.dir", "/tmp/deepmsg")],
            &[("AERON_PUBLICATION_CONNECTION_TIMEOUT", "7s")],
        )
        .expect("seven seconds is a window");
        assert_eq!(7_000_000_000, config.publication_connection_timeout_ns);

        let config = resolve(&[
            ("deepmsg.dir", "/tmp/deepmsg"),
            ("aeron.publication.connection.timeout", "3s"),
        ])
        .expect("the property is the other name");
        assert_eq!(3_000_000_000, config.publication_connection_timeout_ns);

        let config = resolve(&[("deepmsg.dir", "/tmp/deepmsg")]).expect("the defaults");
        assert_eq!(
            PUBLICATION_CONNECTION_TIMEOUT_NS_DEFAULT, config.publication_connection_timeout_ns,
            "the reference's five seconds"
        );
    }

    #[test]
    fn the_aeron_directory_is_mandatory() {
        let error = resolve(&[]).expect_err("the reference has no default either");

        assert!(matches!(error, ConfigError::MissingAeronDir { .. }));
        assert!(error.to_string().contains("-Ddeepmsg.dir"));
    }

    #[test]
    fn the_storage_check_answers_to_the_references_names() {
        // On by default, and the warning level ten of the reference's default
        // term lengths (`aeron_driver_context.c:179-183`, `:458`, `:509`).
        let config = DriverConfig::default();
        assert!(config.perform_storage_checks);
        assert_eq!(160 * 1024 * 1024, config.low_file_store_warning_threshold);

        let off = resolve(&[
            ("deepmsg.dir", "/tmp/deepmsg"),
            ("aeron.perform.storage.checks", "false"),
        ])
        .expect("resolve");
        assert!(!off.perform_storage_checks);

        let level = resolve(&[
            ("deepmsg.dir", "/tmp/deepmsg"),
            ("aeron.low.file.store.warning.threshold", "1g"),
        ])
        .expect("resolve");
        assert_eq!(1024 * 1024 * 1024, level.low_file_store_warning_threshold);
    }

    #[test]
    fn the_counter_reuse_timeout_answers_to_the_references_names() {
        // The reference's environment name is not the property name in
        // capitals, which is why the table carries both (`aeronmd.h:542`).
        let by_property = resolve(&[
            ("deepmsg.dir", "/tmp/deepmsg"),
            ("aeron.counters.free.to.reuse.timeout", "5s"),
        ])
        .expect("resolve");
        assert_eq!(5_000_000_000, by_property.counter_free_to_reuse_ns);

        let by_env = resolve_with_env(
            &[("deepmsg.dir", "/tmp/deepmsg")],
            &[("AERON_COUNTERS_FREE_TO_REUSE_TIMEOUT", "250ms")],
        )
        .expect("resolve");
        assert_eq!(250_000_000, by_env.counter_free_to_reuse_ns);

        // Zero is legal and means "reusable at once"; the reference accepts it
        // (`aeron_driver_context.c:913-920` parses from a floor of zero).
        let zero = resolve(&[
            ("deepmsg.dir", "/tmp/deepmsg"),
            ("deepmsg.counters.free.to.reuse.timeout", "0ns"),
        ])
        .expect("resolve");
        assert_eq!(0, zero.counter_free_to_reuse_ns);
    }

    #[test]
    fn the_two_io_vector_capacities_answer_to_the_references_names() {
        // The reference's own defaults, which are four each
        // (`aeron_driver_context.c:242-243`, `:528-529`). This build answered
        // sixteen to both before it read the setting at all.
        let defaults = DriverConfig::default();
        assert_eq!(4, defaults.receiver_io_vector_capacity);
        assert_eq!(4, defaults.sender_io_vector_capacity);

        // By property, and by the environment variable each becomes: `aeronmd`
        // turns `aeron.foo.bar` into `AERON_FOO_BAR`
        // (`aeron-client/src/main/c/util/aeron_properties_util.c:151-172`), and
        // the context reads the variable (`aeron_driver_context.c:1114-1127`).
        let by_property = resolve(&[
            ("deepmsg.dir", "/tmp/deepmsg"),
            ("aeron.receiver.io.vector.capacity", "16"),
            ("aeron.sender.io.vector.capacity", "2"),
        ])
        .expect("resolve");
        assert_eq!(16, by_property.receiver_io_vector_capacity);
        assert_eq!(2, by_property.sender_io_vector_capacity);

        let by_env = resolve_with_env(
            &[("deepmsg.dir", "/tmp/deepmsg")],
            &[
                ("AERON_RECEIVER_IO_VECTOR_CAPACITY", "8"),
                ("AERON_SENDER_IO_VECTOR_CAPACITY", "1"),
            ],
        )
        .expect("resolve");
        assert_eq!(8, by_env.receiver_io_vector_capacity);
        assert_eq!(1, by_env.sender_io_vector_capacity);

        // The reference clamps to `1..=AERON_DRIVER_*_IO_VECTOR_LENGTH_MAX`
        // (`aeron_driver_context.c:3449-3472`); this refuses, which is the
        // divergence `docs/compat.md` records for every bounded setting here.
        for value in ["0", "65"] {
            for capacity in [
                "aeron.receiver.io.vector.capacity",
                "aeron.sender.io.vector.capacity",
            ] {
                let refused = resolve(&[("deepmsg.dir", "/tmp/deepmsg"), (capacity, value)]);
                assert!(
                    matches!(refused, Err(ConfigError::OutOfRange { .. })),
                    "{capacity}={value} is refused rather than clamped"
                );
            }
        }
    }

    #[test]
    fn a_property_sets_a_value_and_the_alias_does_too() {
        let ours = resolve(&[("deepmsg.dir", "/tmp/deepmsg")]).expect("resolve");
        assert_eq!(PathBuf::from("/tmp/deepmsg"), ours.aeron_dir);

        let theirs = resolve(&[("aeron.dir", "/tmp/aeron")]).expect("resolve");
        assert_eq!(PathBuf::from("/tmp/aeron"), theirs.aeron_dir);
    }

    #[test]
    fn a_flag_beats_the_environment_and_ours_beats_theirs() {
        let config = resolve_with_env(
            &[("deepmsg.dir", "/from/flag"), ("aeron.dir", "/from/alias")],
            &[
                ("DEEPMSG_DIR", "/from/our/env"),
                ("AERON_DIR", "/from/their/env"),
            ],
        )
        .expect("resolve");
        assert_eq!(PathBuf::from("/from/flag"), config.aeron_dir);

        // Drop our flag: our environment still wins over their flag.
        let config = resolve_with_env(
            &[("aeron.dir", "/from/alias")],
            &[("DEEPMSG_DIR", "/from/our/env")],
        )
        .expect("resolve");
        assert_eq!(PathBuf::from("/from/our/env"), config.aeron_dir);

        // Drop both of ours: the reference's environment variable is still
        // read, which is the whole point of the alias.
        let config = resolve_with_env(&[], &[("AERON_DIR", "/from/their/env")]).expect("resolve");
        assert_eq!(PathBuf::from("/from/their/env"), config.aeron_dir);
    }

    #[test]
    fn the_reference_environment_names_are_the_ones_it_defines() {
        // One of these is not the property name in capitals, which is why the
        // table exists rather than a name transformation.
        // The two ring lengths are the other reason this is a table and not a
        // name transformation: the value is a *region* length — two mebibytes
        // of capacity plus the trailer, which no size suffix can spell.
        let config = resolve_with_env(
            &[],
            &[
                ("AERON_DIR", "/tmp/aeron"),
                ("AERON_CONDUCTOR_BUFFER_LENGTH", "2097920"),
                ("AERON_CLIENTS_BUFFER_LENGTH", "2097280"),
                ("AERON_COUNTERS_BUFFER_LENGTH", "8m"),
                ("AERON_ERROR_BUFFER_LENGTH", "4m"),
                ("AERON_FILE_PAGE_SIZE", "4096"),
                ("AERON_CLIENT_LIVENESS_TIMEOUT", "5s"),
                ("AERON_TIMER_INTERVAL", "250ms"),
                ("AERON_DRIVER_TIMEOUT", "30000"),
                ("AERON_DRIVER_TERMINATION_VALIDATOR", "allow"),
                ("AERON_DIR_DELETE_ON_START", "true"),
                // The network side's, which are the ones a deployment sets to
                // size a UDP stream: each name is the reference's own
                // (`aeronmd.h:137`, `:193`, `:217`, `:233`, `:241`, `:348`,
                // `:265`, `:257`, `:694`, `:178`).
                ("AERON_TERM_BUFFER_LENGTH", "1m"),
                ("AERON_MTU_LENGTH", "2048"),
                ("AERON_PUBLICATION_TERM_WINDOW_LENGTH", "64k"),
                ("AERON_SOCKET_SO_RCVBUF", "1m"),
                ("AERON_SOCKET_SO_SNDBUF", "512k"),
                ("AERON_RCV_INITIAL_WINDOW_LENGTH", "64k"),
                ("AERON_RCV_STATUS_MESSAGE_TIMEOUT", "1s"),
                ("AERON_SEND_TO_STATUS_POLL_RATIO", "3"),
                ("AERON_MAX_RESEND", "4"),
                ("AERON_SPIES_SIMULATE_CONNECTION", "true"),
                ("AERON_SOCKET_MULTICAST_TTL", "12"),
                ("AERON_RECEIVER_GROUP_CONSIDERATION", "true"),
                ("AERON_NAK_MULTICAST_GROUP_SIZE", "4"),
                ("AERON_NAK_MULTICAST_MAX_BACKOFF", "25ms"),
            ],
        )
        .expect("resolve");

        assert_eq!(2 * 1024 * 1024 + 768, config.layout.to_driver_length);
        assert_eq!(2 * 1024 * 1024 + 128, config.layout.to_clients_length);
        assert_eq!(5_000_000_000, config.client_liveness_timeout_ns);
        assert_eq!(250_000_000, config.timer_interval_ns);
        assert_eq!(30_000, config.driver_timeout_ms);
        assert_eq!(TerminationPolicy::Allow, config.termination);
        assert!(config.dirs_delete_on_start);

        assert_eq!(1024 * 1024, config.term_buffer_length);
        assert_eq!(2048, config.mtu_length);
        assert_eq!(64 * 1024, config.publication_window_length);
        assert_eq!(1024 * 1024, config.socket_so_rcvbuf);
        assert_eq!(512 * 1024, config.socket_so_sndbuf);
        assert_eq!(64 * 1024, config.receiver_window_length);
        assert_eq!(1_000_000_000, config.status_message_timeout_ns);
        assert_eq!(3, config.send_to_sm_poll_ratio);
        assert_eq!(4, config.max_resend);
        assert!(config.spies_simulate_connection);
        assert_eq!(12, config.socket_multicast_ttl);
        assert_eq!(
            InferableBoolean::ForceTrue,
            config.receiver_group_consideration
        );
    }

    #[test]
    fn the_group_consideration_is_read_the_way_the_reference_reads_it() {
        // `aeron_config_parse_inferable_boolean` (`aeron_driver_context.c:99-119`)
        // compares against the literal **including its terminator**, so these
        // are exact matches and not prefixes — `truex` is neither `true` nor
        // an error, it is the third answer.
        for (text, expected) in [
            ("true", InferableBoolean::ForceTrue),
            ("infer", InferableBoolean::Infer),
            ("false", InferableBoolean::ForceFalse),
            ("truex", InferableBoolean::ForceFalse),
            ("inferno", InferableBoolean::ForceFalse),
            ("", InferableBoolean::ForceFalse),
        ] {
            assert_eq!(
                expected,
                InferableBoolean::parse(Some(text), InferableBoolean::Infer),
                "{text}"
            );
        }

        assert_eq!(
            InferableBoolean::ForceTrue,
            InferableBoolean::parse(None, InferableBoolean::ForceTrue),
            "naming nothing is the driver's own consideration, whatever it is"
        );
        assert_eq!(
            RECEIVER_GROUP_CONSIDERATION_DEFAULT,
            DriverConfig::default().receiver_group_consideration
        );
    }

    #[test]
    fn the_network_settings_refuse_what_the_reference_refuses() {
        // Each of these is bounded in `aeron_driver_context.c` where it is
        // read, and the bound is the reference's rather than this build's:
        // `min`/`max` arguments (`:719-774`, `:806-839`, `:957-962`).
        for (property, value) in [
            ("term.buffer.length", "512"),         // below 1024
            ("mtu.length", "16"),                  // below the data header
            ("mtu.length", "65505"),               // above the largest UDP payload
            ("rcv.initial.window.length", "255"),  // below 256
            ("max.resend", "0"),                   // below one
            ("max.resend", "257"),                 // above 256
            ("nak.multicast.max.backoff", "999"),  // below a microsecond
            ("nak.multicast.group.size", "0"),     // below one
            ("send.to.status.poll.ratio", "0"),    // below one
            ("send.to.status.poll.ratio", "256"),  // the reference truncates this to zero
            ("rcv.status.message.timeout", "999"), // below a microsecond
        ] {
            let name = format!("deepmsg.{property}");
            assert!(
                matches!(
                    resolve(&[("deepmsg.dir", "/tmp/x"), (name.as_str(), value)]),
                    Err(ConfigError::OutOfRange { .. })
                ),
                "{property}={value} must be refused"
            );
        }
    }

    #[test]
    fn a_round_number_ring_length_fails_here_as_it_fails_there() {
        // `2m` is 768 bytes short of a legal capacity. The reference fails on
        // it too, in conductor init, with "Invalid capacity"
        // (`aeron-client/src/main/c/concurrent/aeron_mpsc_rb.c:37`); this
        // fails at start-up and names the setting.
        let error = resolve(&[
            ("deepmsg.dir", "/tmp/x"),
            ("deepmsg.conductor.buffer.length", "2m"),
        ])
        .expect_err("2 MiB of region is not a legal ring");

        assert!(matches!(error, ConfigError::Layout(_)));
        assert!(error.to_string().contains("to-driver"));
    }

    #[test]
    fn sizes_carry_the_reference_suffixes() {
        // The parser on its own: every setting has a floor the reference
        // enforces, so a bare `1k` cannot reach the layout through `resolve`.
        for (text, expected) in [
            ("1024", 1024usize),
            ("1k", 1024),
            ("1K", 1024),
            ("4m", 4 * 1024 * 1024),
            ("4M", 4 * 1024 * 1024),
            ("1g", 1024 * 1024 * 1024),
            ("1048576", 1024 * 1024),
            ("0", 0),
        ] {
            assert_eq!(
                expected,
                parse_size64(&Setting::ERROR_BUFFER_LENGTH, text).expect(text),
                "{text}"
            );
        }

        for bad in ["4x", "4mb", "m", "-1", "4.5m"] {
            assert!(
                parse_size64(&Setting::ERROR_BUFFER_LENGTH, bad).is_err(),
                "{bad} is not a size"
            );
        }
    }

    /// `aeron.network.publication.max.messages.per.send` decides how many
    /// datagrams one send batch carries: default four, one to sixty-four
    /// (`aeron_driver_context.c:244`, `aeron_driver_context.h:57`).
    ///
    /// The field and its default were carried since the network data plane
    /// (P1-4) but the setting was never read, so a deployment that named it
    /// silently kept four — which is how a 2/2 send batch measured as an
    /// unlimited cpp against a rust arm that never left four (2026-11-30).
    #[test]
    fn the_send_batch_is_read_and_bounded_the_way_the_reference_bounds_it() {
        let defaults = DriverConfig::default();
        assert_eq!(4, defaults.network_publication_max_messages_per_send);

        for name in [
            "aeron.network.publication.max.messages.per.send",
            "deepmsg.network.publication.max.messages.per.send",
        ] {
            let config = resolve(&[("aeron.dir", "/tmp/aeron-test"), (name, "8")])
                .expect("the setting resolves");
            assert_eq!(
                8, config.network_publication_max_messages_per_send,
                "{name} is read"
            );
        }

        let config = resolve_with_env(
            &[],
            &[
                ("AERON_DIR", "/tmp/aeron-test"),
                ("AERON_NETWORK_PUBLICATION_MAX_MESSAGES_PER_SEND", "16"),
            ],
        )
        .expect("the environment name resolves");
        assert_eq!(16, config.network_publication_max_messages_per_send);

        for refused in ["0", "65"] {
            assert!(
                resolve(&[
                    ("aeron.dir", "/tmp/aeron-test"),
                    ("aeron.network.publication.max.messages.per.send", refused),
                ])
                .is_err(),
                "{refused} is outside the reference's one to sixty-four"
            );
        }
    }

    /// The four settings a group strategy reads, with the reference's own
    /// defaults: no tag and no minimum group, a five-second receiver timeout,
    /// and — a different setting — no endpoint tag at all.
    #[test]
    fn the_flow_control_settings_have_the_references_defaults() {
        let config = resolve(&[("aeron.dir", "/tmp/aeron-test")]).expect("a config");

        assert_eq!(-1, config.flow_control_group_tag);
        assert_eq!(0, config.flow_control_group_min_size);
        assert_eq!(5_000_000_000, config.flow_control_receiver_timeout_ns);
        assert_eq!(None, config.receiver_group_tag);
    }

    #[test]
    fn the_flow_control_settings_are_read_under_both_names() {
        let config = resolve(&[
            ("aeron.dir", "/tmp/aeron-test"),
            ("aeron.flow.control.group.tag", "123"),
            ("aeron.flow.control.group.min.size", "3"),
            ("aeron.flow.control.receiver.timeout", "1s"),
            ("aeron.receiver.group.tag", "-1"),
        ])
        .expect("a config");

        assert_eq!(123, config.flow_control_group_tag);
        assert_eq!(3, config.flow_control_group_min_size);
        assert_eq!(1_000_000_000, config.flow_control_receiver_timeout_ns);
        assert_eq!(
            Some(-1),
            config.receiver_group_tag,
            "and `-1` is a tag, unlike naming nothing"
        );
    }

    #[test]
    fn the_thread_affinity_socket_and_poller_settings_answer_to_their_reference_names() {
        let defaults = DriverConfig::default();
        assert!(!defaults.thread_affinity_use_cpuset_offsets);
        assert!(!defaults.thread_affinity_fail_on_validation_errors);
        assert_eq!(-1, defaults.socket_tos);
        assert_eq!(10, defaults.receiver_poll_to_slow_work_ratio);
        assert_eq!(5, defaults.udp_channel_transport_poller_iteration_threshold);
        assert_eq!(4, defaults.udp_channel_transport_poller_socket_poll_limit);

        let config = resolve(&[
            ("aeron.dir", "/tmp/aeron-test"),
            ("aeron.thread.affinity.use.cpuset.offsets", "true"),
            ("aeron.thread.affinity.fail.on.validation.errors", "true"),
            ("aeron.socket.tos", "42"),
            ("aeron.receiver.poll.to.slow.work.ratio", "7"),
            (
                "aeron.udp.channel.transport.poller.iteration.threshold",
                "9",
            ),
            ("aeron.udp.channel.transport.poller.socket.poll.limit", "12"),
        ])
        .expect("a config");

        assert!(config.thread_affinity_use_cpuset_offsets);
        assert!(config.thread_affinity_fail_on_validation_errors);
        assert_eq!(42, config.socket_tos);
        assert_eq!(7, config.receiver_poll_to_slow_work_ratio);
        assert_eq!(9, config.udp_channel_transport_poller_iteration_threshold);
        assert_eq!(12, config.udp_channel_transport_poller_socket_poll_limit);

        assert!(
            resolve(&[
                ("aeron.dir", "/tmp/aeron-test"),
                ("aeron.udp.channel.transport.poller.socket.poll.limit", "17"),
            ])
            .is_err(),
            "the reference's socket poll limit is 1..=16"
        );
        assert!(
            resolve(&[
                ("aeron.dir", "/tmp/aeron-test"),
                ("aeron.socket.tos", "256")
            ])
            .is_err(),
            "the reference refuses a traffic class above 255"
        );
    }

    /// Six settings whose property came from an environment variable macro
    /// rather than from the property it names.
    ///
    /// `AERON_TO_CONDUCTOR_BUFFER_LENGTH_ENV_VAR` is
    /// `"AERON_CONDUCTOR_BUFFER_LENGTH"` (`aeronmd.h:97`), and the property
    /// beside it is `aeron.conductor.buffer.length`
    /// (`aeron_driver_context.h:208`, `Configuration.java:183`). Reading the
    /// macro as the property left these answering to names that appear nowhere
    /// in the reference, so a deployment writing the real one — as `-Daeron.`
    /// or as `-Ddeepmsg.` — silently got the default.
    #[test]
    fn the_settings_named_after_an_environment_variable_answer_to_their_property() {
        let env = |_: &str| -> Option<String> { None };

        for (setting, name) in [
            (
                &Setting::TO_CONDUCTOR_BUFFER_LENGTH,
                "conductor.buffer.length",
            ),
            (&Setting::TO_CLIENTS_BUFFER_LENGTH, "clients.buffer.length"),
            (
                &Setting::COUNTERS_VALUES_BUFFER_LENGTH,
                "counters.buffer.length",
            ),
            (&Setting::SOCKET_SO_RCVBUF, "socket.so_rcvbuf"),
            (&Setting::SOCKET_SO_SNDBUF, "socket.so_sndbuf"),
            (&Setting::FLOW_CONTROL_GROUP_TAG, "flow.control.group.tag"),
            (
                &Setting::RECEIVER_IO_VECTOR_CAPACITY,
                "receiver.io.vector.capacity",
            ),
            (
                &Setting::SENDER_IO_VECTOR_CAPACITY,
                "sender.io.vector.capacity",
            ),
        ] {
            assert_eq!(name, setting.property, "the property the reference has");

            for prefix in ["deepmsg.", "aeron."] {
                assert_eq!(
                    Some(name.to_owned()),
                    lookup(
                        &[(format!("{prefix}{name}"), name.to_owned())],
                        &env,
                        setting
                    ),
                    "{prefix}{name} is read"
                );
            }
        }

        // And the macro's name is not one of them.
        assert_eq!(
            None,
            lookup(
                &[(
                    "aeron.to.conductor.buffer.length".to_owned(),
                    "1".to_owned()
                )],
                &env,
                &Setting::TO_CONDUCTOR_BUFFER_LENGTH
            )
        );
    }

    /// The two supplier settings name the reference's **symbols**, and a name
    /// its table does not hold is a driver that does not start
    /// (`aeron_driver_context.c:570-587`).
    #[test]
    fn the_transport_bindings_names_serve_default_and_refuse_the_rest() {
        for property in [
            "aeron.udp.channel.transport.bindings.media",
            "aeron.conductor.udp.channel.transport.bindings.media",
        ] {
            // The table's one entry, under both of the names its scan takes
            // (`aeron_symbol_table.c:48-49`).
            for name in ["default", "aeron_udp_channel_transport_bindings_default"] {
                let config = resolve(&[("aeron.dir", "/tmp/aeron-test"), (property, name)])
                    .unwrap_or_else(|error| panic!("{property}={name} is served: {error}"));
                assert_eq!(
                    crate::media::TransportBindings::Default,
                    config.transport_bindings
                );
                assert_eq!(MediaSelection::Default, config.media);
            }

            // `dpdk` is a name the *table* holds, and a build without the
            // feature is one that cannot serve it: the reference's answer to a
            // name it does not hold is a driver that does not start, and the
            // message says which of the two it was rather than sending a
            // reader looking for a typo.
            //
            // Only the driver's setting: the conductor's twin serves `default`
            // and nothing else (the module note in `crate::media::bindings`).
            if property == Setting::UDP_CHANNEL_TRANSPORT_BINDINGS_MEDIA.property {
                #[cfg(not(feature = "dpdk"))]
                match resolve(&[("aeron.dir", "/tmp/aeron-test"), (property, "dpdk")]) {
                    Err(ConfigError::DpdkNotInThisBuild { name, value }) => {
                        assert_eq!(property.strip_prefix("aeron.").unwrap(), name);
                        assert_eq!("dpdk", value);
                    }
                    other => {
                        panic!("aeron.{property}=dpdk must name the missing feature, got {other:?}")
                    }
                }

                #[cfg(feature = "dpdk")]
                {
                    let config = resolve(&[("aeron.dir", "/tmp/aeron-test"), (property, "dpdk")])
                        .expect("a config");
                    assert_eq!(MediaSelection::Dpdk, config.media);
                }
            }

            // Anything else is what the reference would `dlsym`, and this
            // build does not.
            for name in ["aeron_udp_channel_transport_bindings_dpdk", "Default"] {
                match resolve(&[("aeron.dir", "/tmp/aeron-test"), (property, name)]) {
                    Err(ConfigError::UnknownTransportBindings {
                        name: setting,
                        value,
                    }) => {
                        assert_eq!(property.strip_prefix("aeron.").unwrap(), setting);
                        assert_eq!(name, value);
                    }
                    other => panic!("{property}={name} must be refused, got {other:?}"),
                }
            }
        }
    }

    /// The C++ media's `deepmsg.dpdk.enabled` is served as an alias for the
    /// reference's media name, and the two may not disagree.
    #[test]
    fn the_dpdk_enabled_switch_is_the_name_the_cpp_media_uses() {
        // `true` alone selects the DPDK media, exactly as `media=dpdk` does:
        // a configuration written for the C++ media names no second switch.
        #[cfg(feature = "dpdk")]
        {
            let config = resolve(&[
                ("aeron.dir", "/tmp/aeron-test"),
                ("deepmsg.dpdk.enabled", "true"),
            ])
            .expect("the switch alone is enough");
            assert_eq!(MediaSelection::Dpdk, config.media);

            // The same switch through the environment, which is the other name
            // both media read.
            let config = resolve_with_env(
                &[("aeron.dir", "/tmp/aeron-test")],
                &[("DEEPMSG_DPDK_ENABLED", "true")],
            )
            .expect("the switch has an environment name");
            assert_eq!(MediaSelection::Dpdk, config.media);

            // Two names that agree are one answer.
            let config = resolve(&[
                ("aeron.dir", "/tmp/aeron-test"),
                ("deepmsg.dpdk.enabled", "true"),
                ("aeron.udp.channel.transport.bindings.media", "dpdk"),
            ])
            .expect("two names that agree");
            assert_eq!(MediaSelection::Dpdk, config.media);

            // `false` next to the reference's `dpdk` is a contradiction.
            match resolve(&[
                ("aeron.dir", "/tmp/aeron-test"),
                ("deepmsg.dpdk.enabled", "false"),
                ("aeron.udp.channel.transport.bindings.media", "dpdk"),
            ]) {
                Err(ConfigError::DpdkSwitchConflict { enabled }) => assert!(!enabled),
                other => panic!("false next to dpdk must be refused, got {other:?}"),
            }
        }

        // In a build without the feature `true` names the missing feature, the
        // way the reference's own name does.
        #[cfg(not(feature = "dpdk"))]
        match resolve(&[
            ("aeron.dir", "/tmp/aeron-test"),
            ("deepmsg.dpdk.enabled", "true"),
        ]) {
            Err(ConfigError::DpdkNotInThisBuild { name, value }) => {
                assert_eq!("dpdk.enabled", name);
                assert_eq!("true", value);
            }
            other => panic!("enabled=true must name the missing feature, got {other:?}"),
        }

        // `false` alone is the kernel path, and that needs no feature.
        let config = resolve(&[
            ("aeron.dir", "/tmp/aeron-test"),
            ("deepmsg.dpdk.enabled", "false"),
        ])
        .expect("the switch turned off");
        assert_eq!(MediaSelection::Default, config.media);

        // `true` next to the reference's `default` is the other contradiction,
        // and it is refused without the feature being built.
        match resolve(&[
            ("aeron.dir", "/tmp/aeron-test"),
            ("deepmsg.dpdk.enabled", "true"),
            ("aeron.udp.channel.transport.bindings.media", "default"),
        ]) {
            Err(ConfigError::DpdkSwitchConflict { enabled }) => assert!(enabled),
            other => panic!("true next to default must be refused, got {other:?}"),
        }

        // A value that is not a boolean names the setting it was given to.
        match resolve(&[
            ("aeron.dir", "/tmp/aeron-test"),
            ("deepmsg.dpdk.enabled", "turnip"),
        ]) {
            Err(ConfigError::NotABoolean { name, value }) => {
                assert_eq!("dpdk.enabled", name);
                assert_eq!("turnip", value);
            }
            other => panic!("a non-boolean must be refused, got {other:?}"),
        }
    }

    /// A `deepmsg.dpdk.*` name this build does not serve is refused, as the
    /// C++ media refuses one — a misspelt switch is otherwise a driver that
    /// runs on the other media with nothing said (2026-11-25).
    #[test]
    fn a_dpdk_name_this_build_does_not_serve_is_refused() {
        for name in [
            "deepmsg.dpdk.portx",
            "deepmsg.dpdk.sender.ring",
            "deepmsg.dpdk.",
        ] {
            match resolve(&[("aeron.dir", "/tmp/aeron-test"), (name, "1")]) {
                Err(ConfigError::UnknownDpdkSetting { name: refused }) => {
                    assert_eq!(name, refused);
                }
                other => panic!("{name} must be refused, got {other:?}"),
            }
        }

        // The names the build serves, and a `deepmsg.*` name outside the
        // prefix (the alias space), still go through.
        resolve(&[
            ("aeron.dir", "/tmp/aeron-test"),
            ("deepmsg.dpdk.port", "0000:03:00.0"),
        ])
        .expect("a served name");
        resolve(&[("deepmsg.dir", "/tmp/aeron-test")]).expect("the alias space");

        // The environment's names are mapped the way the C++ media maps them
        // (`DEEPMSG_` → `deepmsg.`, `_` → `.`, lowercase), and refused the
        // same way.
        let served = [
            ("DEEPMSG_DPDK_PORT".to_owned(), "0000:03:00.0".to_owned()),
            (
                "DEEPMSG_DPDK_IPV4_ADDRESS".to_owned(),
                "10.10.0.1/24".to_owned(),
            ),
            ("DEEPMSG_LOG_DIR".to_owned(), "/tmp/ours".to_owned()),
            ("AERON_DIR".to_owned(), "/tmp/theirs".to_owned()),
        ];
        refuse_unknown_dpdk_environment(served.into_iter()).expect("served names");
        match refuse_unknown_dpdk_environment(
            [("DEEPMSG_DPDK_SENDER_RING".to_owned(), "1024".to_owned())].into_iter(),
        ) {
            Err(ConfigError::UnknownDpdkSetting { name }) => {
                assert_eq!("DEEPMSG_DPDK_SENDER_RING", name);
            }
            other => {
                panic!("a misspelt switch in the environment must be refused, got {other:?}")
            }
        }
    }

    /// The DPDK media's settings, under the names ADR-0005's prefix gives
    /// them: `deepmsg.dpdk.<name>` and `DEEPMSG_DPDK_<NAME>`, both derived
    /// from the one property name (design §4.9, Q2).
    #[test]
    fn the_dpdk_settings_come_from_their_own_names() {
        let config = resolve(&[
            ("aeron.dir", "/tmp/aeron-test"),
            ("deepmsg.dpdk.ipv4.address", "10.10.0.1/24"),
            ("deepmsg.dpdk.ipv4.gateway", "10.10.0.254"),
            (
                "deepmsg.dpdk.static.neighbours",
                "10.10.0.2=02:00:00:00:00:02,10.10.0.3=02:00:00:00:00:03",
            ),
            ("deepmsg.dpdk.rx.descriptors", "2048"),
            ("deepmsg.dpdk.rx.burst", "64"),
            ("deepmsg.dpdk.ephemeral.ports", "10000-10100"),
            ("deepmsg.dpdk.arp.timeout.ms", "1500"),
        ])
        .expect("a config");

        assert_eq!(Some((Ipv4Addr::new(10, 10, 0, 1), 24)), config.dpdk.address);
        assert_eq!(Some(Ipv4Addr::new(10, 10, 0, 254)), config.dpdk.gateway);
        assert_eq!(
            vec![
                (Ipv4Addr::new(10, 10, 0, 2), [2, 0, 0, 0, 0, 2]),
                (Ipv4Addr::new(10, 10, 0, 3), [2, 0, 0, 0, 0, 3]),
            ],
            config.dpdk.static_neighbours
        );
        assert_eq!(1024, config.dpdk.tx_descriptors, "the design's default");
        assert_eq!(2048, config.dpdk.rx_descriptors);
        assert_eq!(10000..=10100, config.dpdk.ephemeral_ports);
        assert_eq!(Duration::from_millis(1500), config.dpdk.arp_timeout);
        // The largest burst a port will take, which is the value that used to
        // be accepted-and-ignored like every other one.
        assert_eq!(DPDK_RX_BURST_MAX, config.dpdk.rx_burst, "and the rest");

        // And the environment variable is the property name, not a spelling of
        // its own.
        let from_env = resolve_with_env(
            &[("aeron.dir", "/tmp/aeron-test")],
            &[("DEEPMSG_DPDK_EAL_ARGS", "--vdev=net_null0 --no-huge")],
        )
        .expect("a config");
        assert_eq!("--vdev=net_null0 --no-huge", from_env.dpdk.eal_args);
    }

    /// Every one of them refuses a value it does not hold, rather than
    /// carrying it to a port that would fail somewhere further away.
    #[test]
    fn a_dpdk_setting_that_is_not_a_value_is_refused() {
        for (property, value) in [
            // No prefix length: the media cannot guess which addresses are its
            // own from an address alone.
            ("deepmsg.dpdk.ipv4.address", "10.10.0.1"),
            ("deepmsg.dpdk.ipv4.address", "10.10.0.1/33"),
            ("deepmsg.dpdk.ipv4.address", "not an address/24"),
            ("deepmsg.dpdk.ipv4.gateway", "10.10.0"),
            ("deepmsg.dpdk.static.neighbours", "10.10.0.2"),
            ("deepmsg.dpdk.static.neighbours", "10.10.0.2=02:00:00:00:00"),
            (
                "deepmsg.dpdk.static.neighbours",
                "10.10.0.2=zz:00:00:00:00:02",
            ),
            ("deepmsg.dpdk.ephemeral.ports", "10000"),
            ("deepmsg.dpdk.ephemeral.ports", "10100-10000"),
            // Below the port's floor. **These are the interesting ones**: a
            // setting in here is one the driver used to accept and start on,
            // and the port it built then answered nothing — the failure showed
            // up forty seconds later as a handshake that timed out, which is
            // the shape a range is supposed to keep out of a deployment.
            ("deepmsg.dpdk.rx.burst", "0"),
            ("deepmsg.dpdk.rx.burst", "3"),
            // One past what a port will take in one call: accepted-and-clamped
            // is the shape this setting's own history is made of.
            ("deepmsg.dpdk.rx.burst", "65"),
            ("deepmsg.dpdk.rx.descriptors", "70000"),
            ("deepmsg.dpdk.rx.descriptors", "lots"),
        ] {
            match resolve(&[("aeron.dir", "/tmp/aeron-test"), (property, value)]) {
                Err(
                    ConfigError::MalformedValue { .. }
                    | ConfigError::OutOfRange { .. }
                    | ConfigError::NotANumber { .. },
                ) => {}
                other => panic!("{property}={value} must be refused, got {other:?}"),
            }
        }
    }

    /// **The floor of the range is a value the driver holds, and one below it
    /// is not.** Both directions, because the boundary is the whole question: a
    /// range that refused four would be as wrong as the one that accepted
    /// three, and four is a number the port supplied rather than one this file
    /// picked — which is why neither side of this test spells it.
    #[test]
    fn the_burst_has_a_floor_and_the_floor_itself_is_held() {
        let floor = DPDK_RX_BURST_MIN.to_string();
        let held = resolve(&[
            ("aeron.dir", "/tmp/aeron-test"),
            ("deepmsg.dpdk.rx.burst", floor.as_str()),
        ])
        .expect("the floor is a value the driver holds");
        assert_eq!(DPDK_RX_BURST_MIN, held.dpdk.rx_burst);

        let below = (DPDK_RX_BURST_MIN - 1).to_string();
        assert!(
            resolve(&[
                ("aeron.dir", "/tmp/aeron-test"),
                ("deepmsg.dpdk.rx.burst", below.as_str()),
            ])
            .is_err(),
            "one below the floor is the count a port answers nothing at"
        );
    }

    /// **A list of ports makes the allow-list the driver's, and one port does
    /// not.** Both directions, because the difference is the rule: with
    /// `dpdk.port` the operator has to be the one who tells the EAL about the
    /// port they named, and with `dpdk.ports` the driver picks and therefore
    /// says which — an operator's `-a` beside a list would either re-admit every
    /// candidate (the driver then holds them all, which is the failure the list
    /// exists to avoid) or allow-list one the driver did not take.
    #[test]
    fn a_list_of_ports_makes_the_allow_list_the_drivers_and_a_named_port_does_not() {
        // Named one port: the operator's `-a` is how the EAL hears about it.
        let one = resolve(&[
            ("aeron.dir", "/tmp/aeron-test"),
            ("deepmsg.dpdk.port", "0000:03:00.0"),
            ("deepmsg.dpdk.eal.args", "-a 0000:03:00.0"),
        ])
        .expect("a config");
        assert_eq!(Some("0000:03:00.0".to_owned()), one.dpdk.port);
        assert!(one.dpdk.ports.is_empty());

        // A list: the driver picks, so the allow-list is its own.
        for argument in ["-a 0000:03:00.0", "--allow=0000:03:00.0", "-a0000:03:00.0"] {
            let value = format!("--vdev=net_null0 {argument}");
            match resolve(&[
                ("aeron.dir", "/tmp/aeron-test"),
                ("deepmsg.dpdk.ports", "0000:03:00.0,0000:03:00.1"),
                ("deepmsg.dpdk.eal.args", &value),
            ]) {
                Err(ConfigError::DpdkEalArgument {
                    argument: refused, ..
                }) => {
                    assert!(value.contains(&refused), "{refused} was in {value}");
                }
                other => panic!("{value} beside a list must be refused, got {other:?}"),
            }
        }
    }

    /// The list itself: read in order, and a hole in it is refused rather than
    /// skipped — a driver that skipped one would be a driver that took a port
    /// it was not offered.
    #[test]
    fn a_list_of_ports_is_read_in_order_and_a_hole_in_it_is_refused() {
        let config = resolve(&[
            ("aeron.dir", "/tmp/aeron-test"),
            ("deepmsg.dpdk.ports", " 0000:03:00.0 , 0000:03:00.1 "),
        ])
        .expect("a config");
        assert_eq!(
            vec!["0000:03:00.0".to_owned(), "0000:03:00.1".to_owned()],
            config.dpdk.ports,
            "trimmed, and in the order the configuration gave them"
        );

        for value in ["0000:03:00.0,,0000:03:00.1", "0000:03:00.0,", ","] {
            match resolve(&[
                ("aeron.dir", "/tmp/aeron-test"),
                ("deepmsg.dpdk.ports", value),
            ]) {
                Err(ConfigError::MalformedValue { name, .. }) => assert_eq!("dpdk.ports", name),
                other => panic!("{value:?} must be refused, got {other:?}"),
            }
        }
    }

    /// Naming one port *and* offering a list is two answers to one question.
    #[test]
    fn a_list_and_a_named_port_are_refused_together() {
        match resolve(&[
            ("aeron.dir", "/tmp/aeron-test"),
            ("deepmsg.dpdk.port", "0000:03:00.0"),
            ("deepmsg.dpdk.ports", "0000:03:00.1,0000:03:00.0"),
        ]) {
            Err(ConfigError::ConflictingSettings { first, second }) => {
                assert_eq!("dpdk.port", first);
                assert_eq!("dpdk.ports", second);
            }
            other => panic!("naming one port and a list must be refused, got {other:?}"),
        }
    }

    /// The EAL arguments this driver sets itself — and the lcores the media
    /// runs on — are refused rather than merged: either one silently changes
    /// which CPUs the port uses, and the driver's own cpuset arithmetic is the
    /// only thing that knows what it may use (design §4.7). `--log-level` is
    /// on the list for the same reason at one remove: an operator's level
    /// replacing the driver's is a driver whose stderr is not empty, which is
    /// the one thing the reference's harness asserts about it.
    #[test]
    fn an_eal_argument_the_driver_owns_is_refused() {
        for argument in [
            "-l 2-3",
            "-l2-3",
            "-c 0x1",
            "--lcores=0@(1-2)",
            "--main-lcore=1",
            "--log-level=8",
            "--log-level",
        ] {
            let value = format!("--vdev=net_null0 {argument}");
            match resolve(&[
                ("aeron.dir", "/tmp/aeron-test"),
                ("deepmsg.dpdk.eal.args", &value),
            ]) {
                Err(ConfigError::DpdkEalArgument {
                    name,
                    argument: refused,
                    ..
                }) => {
                    assert_eq!("dpdk.eal.args", name);
                    assert!(
                        value.contains(&refused),
                        "{refused} is one of the arguments"
                    );
                }
                other => panic!("{value} must be refused, got {other:?}"),
            }
        }

        // **The idempotent three are the operator's to name.** They say what
        // the driver would say anyway, and the C++ media accepts an operator
        // who names them, so this one does too (and adds no second copy —
        // `eal::arguments`). A `--no-huge`/`--in-memory` pair is the EAL's to
        // refuse, which `eal::arguments` does where the memory flags are
        // chosen.
        for argument in ["--no-telemetry", "--in-memory", "--no-shconf"] {
            let value = format!("--vdev=net_null0 {argument}");
            let config = resolve(&[
                ("aeron.dir", "/tmp/aeron-test"),
                ("deepmsg.dpdk.eal.args", &value),
            ])
            .unwrap_or_else(|error| panic!("{argument} is idempotent and served: {error}"));
            assert_eq!(value, config.dpdk.eal_args);
        }

        // And the ones that are the operator's own go through untouched.
        let config = resolve(&[
            ("aeron.dir", "/tmp/aeron-test"),
            (
                "deepmsg.dpdk.eal.args",
                "--vdev=net_pcap0,tx_pcap=/tmp/out.pcap --no-huge -m 512",
            ),
        ])
        .expect("a config");
        assert_eq!(
            "--vdev=net_pcap0,tx_pcap=/tmp/out.pcap --no-huge -m 512",
            config.dpdk.eal_args
        );
    }

    #[test]
    fn a_flow_control_supplier_is_named_by_its_the_references_symbol() {
        let config = resolve(&[
            ("aeron.dir", "/tmp/aeron-test"),
            (
                "aeron.multicast.flowcontrol.supplier",
                "aeron_min_flow_control_strategy_supplier",
            ),
            (
                "aeron.unicast.flowcontrol.supplier",
                "aeron_tagged_flow_control_strategy_supplier",
            ),
        ])
        .expect("a config");

        assert_eq!(Supplier::Min, config.multicast_flow_control_supplier);
        assert_eq!(Supplier::Tagged, config.unicast_flow_control_supplier);

        assert_eq!(
            Supplier::Max,
            resolve(&[("aeron.dir", "/tmp/aeron-test")])
                .expect("a config")
                .multicast_flow_control_supplier,
            "and `max` is what a driver that names none gets"
        );

        // The short name beside the symbol in the same table is the same
        // supplier, and the name `fc=` uses is not on that table at all
        // (`aeron_flow_control.c:43-64` against `aeronmd.h:303-306`).
        assert_eq!(
            Supplier::Tagged,
            resolve(&[
                ("aeron.dir", "/tmp/aeron-test"),
                ("aeron.multicast.flowcontrol.supplier", "multicast_tagged"),
            ])
            .expect("a config")
            .multicast_flow_control_supplier
        );

        for unknown in ["min", "aeron_cubic_supplier"] {
            assert!(
                matches!(
                    resolve(&[
                        ("aeron.dir", "/tmp/aeron-test"),
                        ("aeron.multicast.flowcontrol.supplier", unknown),
                    ]),
                    Err(ConfigError::UnknownSupplier { .. })
                ),
                "{unknown} names no supplier"
            );
        }
    }

    #[test]
    fn a_group_min_size_the_type_cannot_hold_is_refused() {
        assert!(
            resolve(&[
                ("aeron.dir", "/tmp/aeron-test"),
                ("aeron.flow.control.group.min.size", "2147483648"),
            ])
            .is_err()
        );
    }

    #[test]
    fn durations_carry_the_reference_suffixes() {
        for (text, expected) in [
            ("10", 10i64),
            ("10ns", 10),
            ("10us", 10_000),
            ("10ms", 10_000_000),
            ("10s", 10_000_000_000),
            ("1S", 1_000_000_000),
            ("1MS", 1_000_000),
            ("250ms", 250_000_000),
        ] {
            assert_eq!(
                expected,
                parse_duration_ns(&Setting::CLIENT_LIVENESS_TIMEOUT, text).expect(text),
                "{text}"
            );
        }

        for bad in ["10s ", "s", "10mss"] {
            assert!(
                parse_duration_ns(&Setting::CLIENT_LIVENESS_TIMEOUT, bad).is_err(),
                "{bad} is not a duration"
            );
        }
    }

    #[test]
    fn a_size_reaches_the_layout_through_the_property_name() {
        let config = resolve(&[
            ("deepmsg.dir", "/tmp/x"),
            ("deepmsg.error.buffer.length", "8m"),
        ])
        .expect("resolve");

        assert_eq!(8 * 1024 * 1024, config.layout.error_log_length);
    }

    #[test]
    fn booleans_take_the_six_spellings_the_reference_parses() {
        for (text, expected) in [
            ("1", true),
            ("on", true),
            ("true", true),
            ("0", false),
            ("off", false),
            ("false", false),
        ] {
            assert_eq!(
                expected,
                parse_bool(&Setting::DIR_DELETE_ON_SHUTDOWN, text).expect(text),
                "{text}"
            );
        }

        let error =
            parse_bool(&Setting::DIR_DELETE_ON_SHUTDOWN, "yes").expect_err("not one of the six");
        assert!(matches!(error, ConfigError::NotABoolean { .. }));
    }

    #[test]
    fn a_value_the_reference_would_clamp_is_an_error_here() {
        // The reference warns and clamps (`aeron_parse_util.c:701-722`); this
        // refuses, because a driver whose CnC file is a different size from
        // the one the deployment configured should say so at start-up.
        let error = resolve(&[
            ("deepmsg.dir", "/tmp/x"),
            ("deepmsg.counters.buffer.length", "512k"),
        ])
        .expect_err("below the reference's floor");

        assert!(matches!(error, ConfigError::Layout(_)));
        assert!(error.to_string().contains("counters_values_length"));
    }

    #[test]
    fn an_unparsable_value_names_the_setting() {
        let error = resolve(&[("deepmsg.dir", "/tmp/x"), ("deepmsg.file.page.size", "4x")])
            .expect_err("x is not a suffix");

        assert!(matches!(error, ConfigError::NotANumber { .. }));
        assert!(error.to_string().contains("file.page.size"));
    }

    #[test]
    fn an_unknown_validator_is_fatal_as_it_is_in_the_reference() {
        let error = resolve(&[
            ("deepmsg.dir", "/tmp/x"),
            ("deepmsg.driver.termination.validator", "maybe"),
        ])
        .expect_err("the symbol table has two entries");

        assert!(matches!(error, ConfigError::UnknownValidator { .. }));
    }

    #[test]
    fn arguments_that_are_not_properties_are_rejected() {
        for argument in ["dir=/tmp/x", "-Ddeepmsg.dir", "--dir=/tmp/x"] {
            let error = parse_properties([argument.to_owned()]).expect_err("not a property");
            assert!(matches!(error, ConfigError::MalformedArgument { .. }));
        }
    }

    #[test]
    fn unknown_properties_are_ignored_because_a_reference_config_has_them() {
        let config = resolve(&[
            ("deepmsg.dir", "/tmp/x"),
            ("aeron.threading.mode.typo", "SHARED"),
            ("aeron.term.buffer.length", "64m"),
        ])
        .expect("resolve");

        assert_eq!(PathBuf::from("/tmp/x"), config.aeron_dir);
    }

    /// The four modes, by the names the reference's parser compares
    /// case-sensitively and exactly (`aeron_driver_context.c:45-71`).
    #[test]
    fn the_threading_modes_are_the_references_four() {
        assert_eq!(
            ThreadingMode::Dedicated,
            DriverConfig::default().threading_mode
        );

        for (value, expected) in [
            ("DEDICATED", ThreadingMode::Dedicated),
            ("SHARED_NETWORK", ThreadingMode::SharedNetwork),
            ("SHARED", ThreadingMode::Shared),
            ("INVOKER", ThreadingMode::Invoker),
        ] {
            let config = resolve(&[("deepmsg.dir", "/tmp/x"), ("aeron.threading.mode", value)])
                .expect("resolve");

            assert_eq!(expected, config.threading_mode, "{value}");
            assert_eq!(value, expected.as_str(), "and it prints back as it came");
        }

        // `SHARED` is a prefix of `SHARED_NETWORK`, and the reference's
        // `strncmp` compares the terminating byte — so the two do not collide.
        // Anything else is a typo the reference warns about and this refuses.
        for value in ["shared", "SHARED_NETWORK_", "SHARE", "DEDICATED "] {
            let error = resolve(&[("deepmsg.dir", "/tmp/x"), ("aeron.threading.mode", value)])
                .expect_err("not a mode");

            assert!(
                matches!(error, ConfigError::UnknownThreadingMode { .. }),
                "{value}"
            );
        }
    }

    #[test]
    fn the_thread_naming_is_classic_or_new() {
        assert_eq!(ThreadNaming::Classic, DriverConfig::default().thread_naming);

        let new =
            resolve(&[("deepmsg.dir", "/tmp/x"), ("aeron.thread.naming", "new")]).expect("resolve");
        assert_eq!(ThreadNaming::New, new.thread_naming);

        let error = resolve(&[("deepmsg.dir", "/tmp/x"), ("aeron.thread.naming", "New")])
            .expect_err("case matters");
        assert!(matches!(error, ConfigError::UnknownThreadNaming { .. }));
    }

    /// Five slots default to `backoff` and the native resource agent to
    /// `sleep-ns` (`aeron_driver_context.c:1173-1178`), which is the one place
    /// the reference's defaults differ between slots.
    #[test]
    fn every_slot_has_its_own_idle_strategy_and_its_own_default() {
        let config = DriverConfig::default();

        for setting in [
            &config.conductor_idle,
            &config.sender_idle,
            &config.receiver_idle,
            &config.shared_idle,
            &config.shared_network_idle,
        ] {
            assert_eq!("backoff", setting.name);
            assert_eq!(None, setting.init_args);
        }

        assert_eq!("sleep-ns", config.native_resource_agent_idle.name);
        assert_eq!(
            Some("1ms".to_owned()),
            config.native_resource_agent_idle.init_args,
            "the one slot whose default arguments are not the strategy's own. \
             Sleeping with none sleeps a nanosecond (`aeron_agent.c:56-59`), \
             which is a busy spin wearing a sleep's name; the reference's \
             caller supplies `1ms` instead (`aeron_driver_context.c:1235-1237`)"
        );
        assert!(matches!(
            config.native_resource_agent_idle.strategy(),
            Some(crate::idle::Strategy::Sleeping(_))
        ));
    }

    /// Naming the strategy — **even the very strategy the slot defaults to** —
    /// hands the slot back to that strategy's own default arguments.
    ///
    /// The reference's caller injects `"1ms"` only while the name is unset
    /// (`aeron_driver_context.c:1235-1237`), so a named `sleep-ns` sleeps one
    /// nanosecond there (`aeron_agent.c:56-59`), and Java reaches the same
    /// place by another road: its one-millisecond strategy is built outright
    /// only when the property is empty (`Configuration.java:2229-2237`). The
    /// condition is the reference's behavior, not an artifact, so it is kept.
    #[test]
    fn naming_the_native_resource_agents_strategy_drops_the_slots_own_arguments() {
        let config = resolve_with_env(
            &[("deepmsg.dir", "/tmp/x")],
            &[(
                "AERON_DRIVER_NATIVE_RESOURCE_AGENT_IDLE_STRATEGY",
                "sleep-ns",
            )],
        )
        .expect("resolve");

        assert_eq!("sleep-ns", config.native_resource_agent_idle.name);
        assert_eq!(None, config.native_resource_agent_idle.init_args);
    }

    /// Setting arguments without naming a strategy honours them.
    ///
    /// This is the one place the slot parts with the reference, which reads
    /// `AERON_…_INIT_ARGS` only when the name variable is set and otherwise
    /// overwrites it with `"1ms"` (`aeron_driver_context.c:1235-1237`). A
    /// caller who wrote arguments gets them. Recorded in `docs/compat.md`.
    #[test]
    fn arguments_without_a_name_are_honoured_rather_than_overwritten() {
        let config = resolve_with_env(
            &[("deepmsg.dir", "/tmp/x")],
            &[(
                "AERON_DRIVER_NATIVE_RESOURCE_AGENT_IDLE_STRATEGY_INIT_ARGS",
                "250us",
            )],
        )
        .expect("resolve");

        assert_eq!("sleep-ns", config.native_resource_agent_idle.name);
        assert_eq!(
            Some("250us".to_owned()),
            config.native_resource_agent_idle.init_args
        );
    }

    /// The names are the reference's environment variables, two of which are
    /// not what the slot is called: the shared-network slot has no underscore
    /// between the words, and the native resource agent's carries a `DRIVER_`
    /// infix (`aeronmd.h:458`, `:514`).
    #[test]
    fn the_idle_strategy_names_are_the_references_even_where_they_are_odd() {
        let config = resolve_with_env(
            &[("deepmsg.dir", "/tmp/x")],
            &[
                ("AERON_SHAREDNETWORK_IDLE_STRATEGY", "spin"),
                ("AERON_DRIVER_NATIVE_RESOURCE_AGENT_IDLE_STRATEGY", "yield"),
                (
                    "AERON_DRIVER_NATIVE_RESOURCE_AGENT_IDLE_STRATEGY_INIT_ARGS",
                    "ignored",
                ),
                ("AERON_CONDUCTOR_IDLE_STRATEGY_INIT_ARGS", "2-3-10us-1ms"),
            ],
        )
        .expect("resolve");

        assert_eq!("spin", config.shared_network_idle.name);
        assert_eq!("yield", config.native_resource_agent_idle.name);
        assert_eq!(
            Some("ignored".to_owned()),
            config.native_resource_agent_idle.init_args,
            "the args are read even where the strategy ignores them, as the \
             reference reads both"
        );
        assert_eq!(
            Some("2-3-10us-1ms".to_owned()),
            config.conductor_idle.init_args
        );

        // And the property spelling, which is the environment variable's name
        // in lower case with its dots back.
        let by_property = resolve(&[
            ("deepmsg.dir", "/tmp/x"),
            ("aeron.sharednetwork.idle.strategy", "noop"),
            ("aeron.sender.idle.strategy", "sleep-ns"),
        ])
        .expect("resolve");

        assert_eq!("noop", by_property.shared_network_idle.name);
        assert_eq!("sleep-ns", by_property.sender_idle.name);
    }

    /// An idle strategy name the reference's table does not have is a driver
    /// that does not start, on both sides (`aeron_driver_context.c:1182-1188`),
    /// and malformed init args are the same kind of refusal
    /// (`aeron_agent.c:186-248`).
    #[test]
    fn an_idle_strategy_that_does_not_exist_or_will_not_parse_is_refused() {
        // An empty value is not one of these: this build reads it as unset, as
        // it does everywhere (`an_empty_value_is_an_unset_value`), so the slot
        // keeps its default rather than becoming a nameless strategy.
        for (property, value) in [
            ("aeron.conductor.idle.strategy", "busy-wait"),
            ("aeron.sender.idle.strategy", "Sleeping"),
            ("aeron.receiver.idle.strategy", "backoff "),
        ] {
            let error = resolve(&[("deepmsg.dir", "/tmp/x"), (property, value)])
                .expect_err("not a strategy");

            assert!(
                matches!(error, ConfigError::UnknownIdleStrategy { .. }),
                "{value}"
            );
        }

        let error = resolve(&[
            ("deepmsg.dir", "/tmp/x"),
            ("aeron.conductor.idle.strategy", "backoff"),
            ("aeron.conductor.idle.strategy.init.args", "3-4"),
        ])
        .expect_err("four values are required");

        assert!(matches!(error, ConfigError::UnknownIdleStrategy { .. }));
    }
}
