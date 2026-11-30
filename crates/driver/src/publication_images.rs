//! The publication images a driver owns, and the thread that maps their log
//! buffers.
//!
//! Mirrors the conductor's half of the image path in
//! `aeron-driver/src/main/c/aeron_driver_conductor.c`:
//! `execute_create_publication_image_*` (`:6587-6897`), the match rule a
//! subscription has to pass to read an image
//! (`network_subscription_link_matches_allowing_wildcard`, `:6537-6567`), and
//! the registration id an image is named by — which is a correlation id the
//! *driver burns*, not one a client sent (`:6625`).
//!
//! # The shape is the publications' shape, one step further out
//!
//! A client asks for an image by *not* asking for one: it subscribes, a
//! publisher starts sending, and the receiver notices a session nothing serves
//! and asks the conductor to build one. So the state machine has one more
//! entering edge than the others — a `SETUP` from the wire rather than a
//! command — and the same three steps after it: map a log buffer, create the
//! thing, answer whoever was waiting.
//!
//! # The path is a byte contract
//!
//! An image's log buffer is named `images/<registration id>.logbuffer`
//! (`aeron-client/src/main/c/util/aeron_fileutil.c:1221-1231`), and that name
//! is sent to the client in `ON_AVAILABLE_IMAGE`. The registration id is
//! therefore not an internal detail: it is in a file name a client maps.

use std::net::SocketAddr;
use std::path::PathBuf;

use crate::ipc_subscriptions::SubscriptionLink;

use deepmsg_core::logbuffer::logfile::LogFile;

use deepmsg_cnc::{CounterManager, CounterRegions};

use crate::ipc_publications::{AddError, Now};
use crate::native_resource_agent::{AgentHandle, Completion};
use crate::protocol::SetupFrame;
use crate::publication_image::{
    ImageCleaner, ImageCounters, ImageState, PublicationImage, stream_start,
};
use crate::receiver::ReceiverProxy;
use crate::{position as counter_position, sys};

/// What the conductor keeps about an image the receiver owns.
#[derive(Clone, Debug)]
pub struct PublicationImageRecord {
    /// The id the log buffer is named after and `ON_AVAILABLE_IMAGE` reports.
    pub registration_id: i64,
    /// The session this image carries.
    pub session_id: i32,
    /// The stream it carries.
    pub stream_id: i32,
    /// Which receive endpoint serves it.
    pub endpoint_id: u64,
    /// The channel as the client wrote it.
    pub channel: Vec<u8>,
    /// Where the packets came from, formatted as the reference formats a
    /// source identity — what `ON_AVAILABLE_IMAGE` tells a client its image is
    /// reading (`aeron_publication_image.c:341-348`).
    pub source_identity: String,
    /// Where its log buffer is.
    pub path: PathBuf,
    /// The counters a client reads.
    pub counters: ImageCounters,
    /// The counters the image's **strategy** took, if it took any: CUBIC's
    /// `rcv-cc-cubic-rtt` and `rcv-cc-cubic-wnd`
    /// (`aeron_cubic_congestion_control_strategy_state_stct`,
    /// `aeron_congestion_control.c:432-462`). The static window takes none.
    ///
    /// They are kept here, on the conductor's side, for the same reason the
    /// three above are: the strategy itself lives with the image in the
    /// receiver's thread, and giving a counter back is the conductor's to do
    /// (`aeron_cubic_…_fini`, `:342-352`, which the reference calls when the
    /// image goes at `:422`).
    pub congestion_control_counters: Vec<i32>,
    /// Where it is in its life (`aeron_publication_image_on_time_event`).
    pub state: ImageState,
    /// When that changed.
    pub time_of_last_state_change_ns: i64,
    /// How many subscriptions read it.
    pub refcount: i32,
    /// The header flags of the `SETUP` that started it
    /// (`aeron_publication_image.h:73`, where the image carries the sender's
    /// byte across from the frame).
    ///
    /// Kept on the record rather than only on the receiver's image because the
    /// one reader is the conductor, which never touches the image itself: a
    /// response publication names an image by registration id and has to be
    /// told whether that image's sender asked for a response channel at all
    /// ([`Self::has_send_response_setup`], `find_response_publication_image`).
    pub setup_flags: u8,
}

impl PublicationImageRecord {
    /// Whether the `SETUP` that started this image asked for a response
    /// channel (`aeron_publication_image_has_send_response_setup`,
    /// `aeron_publication_image.h:346-349`).
    pub const fn has_send_response_setup(&self) -> bool {
        self.setup_flags & crate::protocol::header_flags::SETUP_SEND_RESPONSE != 0
    }

    /// Whether a subscription arriving **now** would be linked to this image
    /// (`aeron_publication_image_is_accepting_subscriptions`,
    /// `aeron-driver/src/main/c/aeron_publication_image.h:318-324`).
    ///
    /// The reference asks three things of the image: that it still has a
    /// working position, that it is `ACTIVE`, or that it is `DRAINING` and not
    /// yet drained. A subscription is linked only if all of that holds, so a
    /// **lingering** image — one whose readers have already been told it is
    /// gone (`aeron_driver_conductor_image_transition_to_linger`,
    /// `aeron_driver_conductor.c:1683-1716`) — is never handed to a
    /// subscription that arrives after it, even though the record is still in
    /// hand until the image reaches `DONE`.
    ///
    /// The state is what this build can ask of the record: the image's
    /// subscribers live with the image in the receiver's thread, so the
    /// "working position" and "drained" clauses are the receiver's to know and
    /// it says so by moving the state — a drained image leaves `DRAINING` for
    /// `LINGER` (`aeron_publication_image.c:1364-1384`). What a caller sees is
    /// the same either way: never a `LINGER` or `DONE` image.
    pub const fn is_accepting_subscriptions(&self) -> bool {
        matches!(self.state, ImageState::Active | ImageState::Draining)
    }
}

/// An image whose log buffer is being created.
struct PendingImage {
    registration_id: i64,
    endpoint_id: u64,
    /// The destination the `SETUP` arrived on, which the image answers through
    /// — it is what the create command carries and what the image gives its
    /// first connection
    /// (`aeron_command_create_publication_image_t.destination`,
    /// `aeron_driver_conductor_proxy.h:57`).
    destination: crate::media::receive_endpoint::DestinationId,
    session_id: i32,
    stream_id: i32,
    channel: Vec<u8>,
    counters: ImageCounters,
    path: PathBuf,
    /// The `SETUP` that started it, which is where the stream's first position,
    /// term length and MTU come from.
    setup: SetupFrame,
    /// The header flags of that `SETUP`, which the frame's own body does not
    /// carry ([`PublicationImage::setup_flags`]).
    setup_flags: u8,
    /// Where the packets came from.
    source: SocketAddr,
    /// Where a control frame goes.
    control_address: SocketAddr,
    /// Whether the image was rejected while it was being built, and the words
    /// the `ERR` frame will carry.
    invalidation: Option<Vec<u8>>,
    /// The untethered timeouts the channel named, which the image's readers
    /// inherit (`untethered-window-limit-timeout` and its two siblings).
    untethered: crate::publication_params::SubscriptionParams,
    /// Whether this image is one of a group, which lands in the log buffer's
    /// `group` byte (`aeron_driver_conductor_treat_image_as_multicast`,
    /// `aeron_driver_conductor.c:715-721`).
    group_semantics: bool,
}

/// Whether an image is to be treated as one of a group
/// (`aeron_driver_conductor_treat_image_as_multicast`,
/// `aeron-driver/src/main/c/aeron_driver_conductor.c:715-721`).
///
/// Three inputs, and the reference's expression is worth reading twice because
/// it names only two of them:
///
/// ```text
/// AERON_INFER == is_group ? (channel->is_multicast || is_group_from_flag)
///                         : AERON_FORCE_TRUE == is_group
/// ```
///
/// The `channel` there is the **receive endpoint's**, and the bit it reads is
/// `is_multicast` — not `has_group_semantics`, which would also be true of a
/// multi-destination channel. A multi-destination stream is still a group here
/// because its *publisher* sets the `SETUP` flag
/// (`aeron_network_publication.c:394`, whose `has_group_semantics` does include
/// multi-destination), and the subscriber takes it from there.
///
/// `is_group` is the subscription's `group=`, which is why it comes in as an
/// [`InferableBoolean`] rather than a bool: it is the one input that can
/// overrule the other two, in either direction.
fn image_group_semantics(
    is_multicast: bool,
    setup_flags: u8,
    is_group: crate::config::InferableBoolean,
) -> bool {
    let from_flag = setup_flags & crate::protocol::header_flags::SETUP_GROUP != 0;

    is_group.resolve(is_multicast || from_flag)
}

/// The images a driver owns.
pub struct PublicationImages {
    images: Vec<PublicationImageRecord>,
    /// The conductor's cleaning half, one per image with a log buffer to zero
    /// ([`ImageCleaner`]). Beside the records rather than in them because a
    /// record is `Clone` — the conductor hands copies to callers — and a
    /// second mapping is not.
    cleaners: Vec<ImageCleaner>,
    pending: Vec<PendingImage>,
    /// The driver's one native resource agent, through which log buffers are
    /// asked for. The **conductor** owns the agent and the thread behind it;
    /// this is only the end that speaks to it.
    agent: AgentHandle,
    /// What the conductor took off the agent and routed here.
    completed: Vec<Completion>,
}

impl PublicationImages {
    /// Start the manager, speaking to `agent` for its log buffers.
    pub fn start(agent: AgentHandle) -> Self {
        Self {
            images: Vec::new(),
            cleaners: Vec::new(),
            pending: Vec::new(),
            agent,
            completed: Vec::new(),
        }
    }

    /// Take a completion the **conductor** routed here, or hand it back.
    ///
    /// There is one agent for the whole driver and the conductor owns it, so
    /// nothing here drains it: the conductor takes its completions once and
    /// asks each manager in turn whose pending list names the path. `Some`
    /// back means "not mine", and the conductor passes it to the next one.
    ///
    /// A `Freed` is nobody's: the mapping is already gone and the path left
    /// `pending` when the image was created, so it is never claimed and the
    /// conductor drops it.
    pub fn receive_completion(&mut self, completion: Completion) -> Option<Completion> {
        let mine = match &completion {
            Completion::Mapped { path, .. } | Completion::MapFailed { path, .. } => {
                self.pending.iter().any(|entry| entry.path == *path)
            }
            Completion::Freed { .. } => false,
        };

        if mine {
            self.completed.push(completion);
            None
        } else {
            Some(completion)
        }
    }

    /// The images, in creation order.
    pub fn images(&self) -> &[PublicationImageRecord] {
        &self.images
    }

    /// The mutable images.
    pub fn images_mut(&mut self) -> &mut [PublicationImageRecord] {
        &mut self.images
    }

    /// One image by its registration id.
    pub fn find(&self, registration_id: i64) -> Option<&PublicationImageRecord> {
        self.images
            .iter()
            .find(|image| image.registration_id == registration_id)
    }

    /// How many images are waiting for a log buffer.
    pub fn pending(&self) -> usize {
        self.pending.len()
    }

    /// The images a subscription joins as it is created
    /// (`aeron_driver_conductor.c:5219-5240`).
    ///
    /// The rule is [`SubscriptionLink::matches_image`] **and** the image still
    /// accepting subscriptions — the two clauses the reference's loop asks, in
    /// that order (`:5223-5225`).
    ///
    /// A subscription may well arrive while the same `(endpoint, stream,
    /// session)` is still an image in hand but one that has already been
    /// announced unavailable: a re-join after a drop finds the old image
    /// lingering, and a **lingering** image must not be handed to it
    /// ([`PublicationImageRecord::is_accepting_subscriptions`]). The image the
    /// subscription is really for is the one the `SETUP` is about to create,
    /// linked from the other side a moment later ([`Self::link_new_image`]) —
    /// so a lingering image left in this answer would be index 0 of two, the
    /// one a client reads first and the one that goes away under it.
    pub fn matching(&self, link: &SubscriptionLink) -> Vec<i64> {
        self.images
            .iter()
            .filter(|image| {
                link.matches_image(image.endpoint_id, image.stream_id, image.session_id)
                    && image.is_accepting_subscriptions()
            })
            .map(|image| image.registration_id)
            .collect()
    }

    /// Begin building an image for a session a `SETUP` announced
    /// (`execute_create_publication_image_validate`, `:6587-6657`).
    ///
    /// The registration id is burned here, before the log buffer is asked for,
    /// because the buffer's *name* carries it.
    ///
    /// `window_max_length` and `socket_rcvbuf` come off the **endpoint's**
    /// channel, not off this `SETUP`'s: the window a receiver offers is a
    /// property of the subscription that made the socket
    /// (`aeron_udp_channel_receiver_window(endpoint->…->udp_channel, …)`,
    /// `aeron_driver_conductor.c:6593-6594`), which is why the conductor reads
    /// them off the entry and hands them in.
    ///
    /// # Errors
    ///
    /// [`AddError`] for an MTU the endpoint cannot serve, or an agent that has
    /// stopped.
    #[allow(clippy::too_many_arguments)]
    pub fn begin_create(
        &mut self,
        registration_id: i64,
        client_id: i64,
        endpoint_id: u64,
        destination: crate::media::receive_endpoint::DestinationId,
        channel: &[u8],
        setup: &SetupFrame,
        setup_flags: u8,
        is_multicast: bool,
        is_group: crate::config::InferableBoolean,
        source: SocketAddr,
        control_address: SocketAddr,
        window_max_length: usize,
        socket_rcvbuf: usize,
        config: &crate::config::DriverConfig,
        counters: &mut CounterManager,
        regions: &CounterRegions<'_>,
        now: Now,
    ) -> Result<(), AddError> {
        // The sender's MTU has to fit the endpoint's socket and the window this
        // receiver offers (`validate_sender_mtu_length`,
        // `media/aeron_receive_channel_endpoint.c:989-1049`). A refusal here is
        // *recorded* rather than only answered: this is not a client's
        // registration being turned down, it is a stream the driver cannot
        // serve, and the conductor's fault list is what puts it in the error
        // log and counts it in `ERRORS` (`conductor.rs`, `record_pending_faults`).
        let os_default_socket_rcvbuf = usize::try_from(os_defaults().rcvbuf).unwrap_or(0);

        crate::channel_validation::validate_sender_mtu_length(
            usize::try_from(setup.mtu).unwrap_or(0),
            window_max_length,
            socket_rcvbuf,
            os_default_socket_rcvbuf,
        )
        .map_err(|first_line| {
            // `:6604`: `AERON_APPEND_ERR` adds a second site line, and it is
            // the one that says *which* stream — the first line is about the
            // numbers and would read the same for every stream on the
            // endpoint. `aeron_err_update_entry` writes `[func, file:line] `,
            // the message, and a newline (`util/aeron_error.c:357-369`).
            AddError::SenderMtu(format!(
                "{first_line}\
                 [aeron_driver_conductor_execute_create_publication_image_validate, \
                 aeron_driver_conductor.c:6604] stream_id={} session_id={}\n",
                setup.stream_id, setup.session_id
            ))
        })?;

        // The channel's subscription parameters: an image is created by a
        // `SETUP`, so the timeouts its readers are held to come from the
        // *channel* rather than from each subscription
        // (`aeron_driver_uri_subscription_params` on the channel's URI).
        let untethered = match crate::channel_uri::ChannelUri::parse(channel) {
            Ok(uri) => crate::publication_params::SubscriptionParams::resolve(&uri, config)
                .unwrap_or_else(|_| {
                    crate::publication_params::SubscriptionParams::defaults(config)
                }),
            Err(_) => crate::publication_params::SubscriptionParams::defaults(config),
        };

        let group_semantics = image_group_semantics(is_multicast, setup_flags, is_group);

        let counters_pair = allocate_counters(
            counters,
            regions,
            registration_id,
            client_id,
            setup.session_id,
            setup.stream_id,
            channel,
            now.ms,
        )?;

        // Both position counters start at the join position, not at zero
        // (`aeron_publication_image.c:396-397`). An image is created for a
        // stream that is already running, so its own position *is* where the
        // stream is: a zero here says the image has read nothing and is owed
        // everything from the beginning, which is a position the sender
        // overwrote long ago.
        //
        // It is not only the image's own accounting. A subscription that links
        // to this image starts where `rcv-pos` says (`join_position`,
        // `aeron_publication_image.h:376-396`), so an unseeded `rcv-pos` starts
        // every late subscriber — and every subscriber that joins after a
        // restart — reading from position zero, where there is nothing left to
        // read.
        let (join_position, _) = crate::publication_image::stream_start(setup);

        let _ = counters.set_value(regions, counters_pair.rcv_hwm, join_position);
        let _ = counters.set_value(regions, counters_pair.rcv_pos, join_position);

        let path = image_path(&config.aeron_dir, registration_id);

        self.agent
            .map_log_buffer(
                &path,
                setup.term_length,
                config.layout.page_size,
                config.term_buffer_sparse_file,
            )
            .map_err(|_| AddError::AgentStopped)?;

        self.pending.push(PendingImage {
            registration_id,
            endpoint_id,
            destination,
            session_id: setup.session_id,
            stream_id: setup.stream_id,
            channel: channel.to_vec(),
            counters: counters_pair,
            path,
            setup: *setup,
            setup_flags,
            source,
            control_address,
            invalidation: None,
            untethered,
            group_semantics,
        });

        Ok(())
    }

    /// Reject a pending image, saying why: an image that cannot be built still
    /// has to tell its sender (`aeron_publication_image_invalidate`).
    ///
    /// The reason is this driver's own here — it is a refusal this build
    /// produced, not words a client sent — so it is taken as text and stored as
    /// the bytes the `ERR` frame will carry.
    pub fn reject_pending(&mut self, registration_id: i64, reason: &str) {
        if let Some(pending) = self
            .pending
            .iter_mut()
            .find(|pending| pending.registration_id == registration_id)
        {
            pending.invalidation = Some(reason.as_bytes().to_vec());
        }
    }

    /// Take the agent's completions and build the images whose log buffers have
    /// landed.
    ///
    /// Returns how many images were created.
    #[allow(clippy::too_many_arguments)]
    pub fn poll(
        &mut self,
        config: &crate::config::DriverConfig,
        counters: &mut CounterManager,
        regions: &CounterRegions<'_>,
        endpoints: &mut crate::receive_endpoints::ReceiveChannelEndpoints,
        receiver: &ReceiverProxy,
        now: Now,
        faults: &mut Vec<(i32, String)>,
    ) -> Vec<i64> {
        // What the conductor routed here, not what the agent has: the agent is
        // the driver's and the conductor drains it.
        let completions = std::mem::take(&mut self.completed);
        let mut created = Vec::new();

        for completion in completions {
            match completion {
                Completion::Mapped { path, log } => {
                    let Some(index) = self.pending.iter().position(|entry| entry.path == path)
                    else {
                        let _ = self.agent.free_log_buffer(*log);
                        continue;
                    };

                    let pending = self.pending.swap_remove(index);
                    created.push(self.create_image(
                        config, counters, regions, endpoints, receiver, pending, *log, now, faults,
                    ));
                }
                Completion::MapFailed { .. } => {
                    // The image never existed as far as a client is concerned:
                    // no announcement was made, so nothing has to be taken
                    // back — the receiver's pending setup simply times out and
                    // asks again.
                }
                Completion::Freed { .. } => {}
            }
        }

        created.into_iter().flatten().collect()
    }

    /// Build one image, hand it to the receiver, and answer the fact that an
    /// endpoint is now serving it.
    #[allow(clippy::too_many_arguments)]
    fn create_image(
        &mut self,
        config: &crate::config::DriverConfig,
        counters: &mut CounterManager,
        regions: &CounterRegions<'_>,
        endpoints: &mut crate::receive_endpoints::ReceiveChannelEndpoints,
        receiver: &ReceiverProxy,
        pending: PendingImage,
        log: deepmsg_core::logbuffer::logfile::LogFile,
        now: Now,
        faults: &mut Vec<(i32, String)>,
    ) -> Option<i64> {
        // The strategy comes from the **endpoint channel**, which is where the
        // reference reads it: its `cc=` names the strategy
        // (`aeron_congestion_control.c:165-205`) and its `rcv-wnd=` the window
        // (`aeron_udp_channel_receiver_window`), and the conductor hands the
        // supplier `endpoint->conductor_fields.udp_channel`
        // (`aeron_driver_conductor.c:6722-6724`) rather than the subscription
        // link's channel or the driver's own defaults.
        let entry = endpoints.get(pending.endpoint_id)?;
        let channel = &entry.channel;
        #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
        let channel_window =
            crate::receive_endpoints::ReceiveChannelEndpoints::initial_window_length(
                config, channel,
            ) as i32;

        // A channel whose `cc=` names a strategy this driver cannot serve — or
        // whose CUBIC settings will not parse — is a strategy that cannot be
        // built, and the reference answers that the same way it answers any
        // other failure here: the image is never created, the publication is
        // left sending `SETUP`s into a receiver that keeps failing to build
        // one, and what is recorded is a line naming the stream and the session
        // (`aeron_driver_conductor.c:6726-6733` appends exactly those two).
        let uri = crate::channel_uri::ChannelUri::parse(&channel.original_uri).ok()?;

        // The **driver's** supplier decides first: `default` is the chooser and
        // reads `cc=`; `static` or `cubic` names the strategy outright
        // (`aeron_driver_conductor.c:6722` calls whatever the context loaded).
        let Some(strategy) = config
            .congestion_control_supplier
            .strategy(uri.value(crate::publication_params::key::CONGESTION_CONTROL))
        else {
            faults.push((
                deepmsg_cnc::command::ERROR_CODE_GENERIC_ERROR,
                format!(
                    "stream_id={} session_id={}",
                    pending.setup.stream_id, pending.setup.session_id
                ),
            ));

            return None;
        };

        let congestion_control = crate::congestion_control::CongestionControl::create(
            strategy,
            config,
            counters,
            regions,
            pending.registration_id,
            pending.session_id,
            pending.stream_id,
            &pending.channel,
            pending.setup.mtu,
            pending.setup.term_length,
            channel_window,
            now.ms,
            now.ns,
        );

        let Some(congestion_control) = congestion_control else {
            faults.push((
                deepmsg_cnc::command::ERROR_CODE_GENERIC_ERROR,
                format!(
                    "stream_id={} session_id={}",
                    pending.setup.stream_id, pending.setup.session_id
                ),
            ));

            return None;
        };

        let mut image = PublicationImage::create(
            pending.registration_id,
            pending.endpoint_id,
            pending.destination,
            &pending.channel,
            Box::new(log),
            &pending.setup,
            pending.source,
            pending.control_address,
            pending.counters,
            congestion_control,
            channel_window,
            config.status_message_timeout_ns,
            config.image_liveness_timeout_ns,
            config.layout.page_size,
            pending.untethered,
            pending.group_semantics,
            crate::loss_detector::MulticastBackoff::new(
                config.nak_multicast_group_size,
                config.nak_multicast_max_backoff_ns,
            ),
            config.nak_unicast_delay_ns,
            now.ns,
        );

        let congestion_control_counters = image.congestion_control().counter_ids().to_vec();

        if let Some(reason) = pending.invalidation {
            image.invalidate(&reason);
        }

        // The conductor's cleaning half: a second mapping of the same log
        // buffer — the pages are the receiver's, this is another address for
        // them — and the handle to the slowest-reader position the receiver
        // writes. The reference cleans on the conductor
        // (`aeron_driver_conductor.c:3392` calls the rebuild that cleans at
        // `aeron_publication_image.c:551`); this is where that half lives.
        let (initial_position, bits) = stream_start(&pending.setup);
        let min_position = image.min_position_handle();
        let Ok(cleaner_log) = LogFile::open(
            &pending.path,
            pending.setup.term_length,
            config.layout.page_size,
        ) else {
            faults.push((
                deepmsg_cnc::command::ERROR_CODE_GENERIC_ERROR,
                format!(
                    "stream_id={} session_id={} (the image's second mapping could not be opened)",
                    pending.setup.stream_id, pending.setup.session_id
                ),
            ));

            return None;
        };
        let cleaner = ImageCleaner::new(
            pending.registration_id,
            cleaner_log,
            pending.setup.term_length,
            bits,
            min_position,
            initial_position,
        );

        if receiver.add_image(Box::new(image)).is_err() {
            return None;
        }

        endpoints.attach_image(pending.endpoint_id);
        let _ = (counters, regions);

        self.images.push(PublicationImageRecord {
            registration_id: pending.registration_id,
            session_id: pending.session_id,
            stream_id: pending.stream_id,
            endpoint_id: pending.endpoint_id,
            channel: pending.channel,
            source_identity: crate::udp_channel::format_source_identity(pending.source)
                .unwrap_or_default(),
            path: pending.path,
            counters: pending.counters,
            congestion_control_counters,
            state: ImageState::Active,
            time_of_last_state_change_ns: now.ns,
            refcount: 0,
            setup_flags: pending.setup_flags,
        });
        self.cleaners.push(cleaner);

        Some(pending.registration_id)
    }

    /// A subscription was linked to an image, so the image counts a reader.
    pub fn incref(&mut self, registration_id: i64) {
        if let Some(image) = self
            .images
            .iter_mut()
            .find(|image| image.registration_id == registration_id)
        {
            image.refcount += 1;
        }
    }

    /// A subscription let go.
    pub fn decref(&mut self, registration_id: i64) {
        if let Some(image) = self
            .images
            .iter_mut()
            .find(|image| image.registration_id == registration_id)
        {
            image.refcount -= 1;
        }
    }

    /// The conductor's pass over the image cleaners: zero the terms every
    /// image's slowest reader has finished with
    /// (`aeron_publication_image_clean_buffer_to`, `:430-451`). Answers how
    /// many images did work, for the conductor's cycle counter.
    pub fn clean(&mut self) -> usize {
        let mut work = 0;

        for cleaner in &mut self.cleaners {
            work += usize::from(cleaner.clean());
        }

        work
    }

    /// Where the image has got to (`rcv-pos`): the *upper* bound of the join
    /// position `aeron_publication_image_join_position`
    /// (`aeron-driver/src/main/c/aeron_publication_image.h:376-396`) answers.
    ///
    /// The reference's answer is the **slowest reader** when one is behind
    /// `rcv-pos`, because a reader that started at `rcv-pos` would miss every
    /// frame the image received between the two. Reader positions belong to
    /// the links, not to the image, so the minimum is applied by the caller
    /// that holds both:
    /// [`crate::ipc_subscriptions::IpcSubscriptions::link_image`].
    pub fn join_position(
        &self,
        registration_id: i64,
        counters: &CounterManager,
        regions: &CounterRegions<'_>,
    ) -> i64 {
        self.find(registration_id)
            .and_then(|image| counters.value(regions, image.counters.rcv_pos))
            .unwrap_or(0)
    }

    /// The image a subscription should read: the one on this stream, and on
    /// this session when the subscription named one
    /// (`network_subscription_link_matches_allowing_wildcard`, `:6440-6470`).
    pub fn find_for_subscription(&self, stream_id: i32, session_id: Option<i32>) -> Option<i64> {
        self.images
            .iter()
            .find(|image| {
                image.stream_id == stream_id
                    && session_id.is_none_or(|session_id| image.session_id == session_id)
            })
            .map(|image| image.registration_id)
    }

    /// The timeout tier's turn for every image
    /// (`aeron_publication_image_on_time_event`): the receiver runs the
    /// transitions, and this records what it saw.
    pub fn on_time_event(&mut self, states: &[(i64, ImageState)], now_ns: i64) {
        for (registration_id, state) in states {
            if let Some(image) = self
                .images
                .iter_mut()
                .find(|image| image.registration_id == *registration_id)
            {
                if image.state != *state {
                    image.state = *state;
                    image.time_of_last_state_change_ns = now_ns;
                }
            }
        }
    }

    /// Let go of the images a client's subscription held, which is what a
    /// client's death does.
    pub fn release_links(&mut self, links: &[(i64, i64)]) {
        for (_, image_registration_id) in links {
            self.decref(*image_registration_id);
        }
    }

    /// Take the record out of the collection.
    ///
    /// The log buffer is not freed here: the *receiver* owns the mapping (the
    /// image went there at create) and unmaps and unlinks it when its
    /// `RemoveImage` command arrives — which is the same order every other
    /// release in this driver keeps, and the one that cannot leave a file
    /// mapped by a thread that no longer knows about it.
    pub fn remove(&mut self, registration_id: i64) -> Option<PublicationImageRecord> {
        let index = self
            .images
            .iter()
            .position(|image| image.registration_id == registration_id)?;

        self.cleaners
            .retain(|cleaner| cleaner.registration_id != registration_id);

        Some(self.images.swap_remove(index))
    }

    /// Let go of every image. The agent is the conductor's, so its thread is
    /// not this manager's to stop.
    pub fn close(&mut self) {
        self.images.clear();
        self.cleaners.clear();
        self.pending.clear();
    }
}

/// The counters an image's client reads: `rcv-hwm` and `rcv-pos`
/// (`aeron_position.c:162-204`) and `rcv-naks-sent`
/// (`aeron_driver_conductor.c:6773-6776`).
///
/// All three are owned by the client that asked for the subscription, not by
/// the driver that allocated them: the reference passes
/// `subscription_link->client_id` to each, and a tool that groups counters by
/// owner — or reclaims them when a client goes — reads that field, not the
/// registration id.
#[allow(clippy::too_many_arguments)] // the identity the three keys are built from
fn allocate_counters(
    counters: &mut CounterManager,
    regions: &CounterRegions<'_>,
    registration_id: i64,
    client_id: i64,
    session_id: i32,
    stream_id: i32,
    channel: &[u8],
    now_ms: i64,
) -> Result<ImageCounters, AddError> {
    let allocate = |counters: &mut CounterManager, name: &str, type_id: i32| {
        counter_position::allocate_stream_counter(
            counters,
            regions,
            name,
            type_id,
            client_id,
            registration_id,
            session_id,
            stream_id,
            channel,
            "",
            now_ms,
        )
    };

    let Some(rcv_hwm) = allocate(counters, "rcv-hwm", counter_position::type_id::RECEIVER_HWM)
    else {
        return Err(AddError::NoCounterRecord);
    };

    let Some(rcv_pos) = allocate(
        counters,
        "rcv-pos",
        counter_position::type_id::RECEIVER_POSITION,
    ) else {
        return Err(AddError::NoCounterRecord);
    };

    let Some(rcv_naks_sent) = allocate(
        counters,
        "rcv-naks-sent",
        counter_position::type_id::RECEIVER_NAKS_SENT,
    ) else {
        return Err(AddError::NoCounterRecord);
    };

    Ok(ImageCounters {
        rcv_hwm,
        rcv_pos,
        rcv_naks_sent,
    })
}

/// Where an image's log buffer goes
/// (`aeron-client/src/main/c/util/aeron_fileutil.c:1221-1231`): the `images`
/// directory, named after the image's registration id.
pub fn image_path(aeron_dir: &std::path::Path, registration_id: i64) -> PathBuf {
    aeron_dir
        .join("images")
        .join(format!("{registration_id}.logbuffer"))
}

/// The kernel's buffer lengths, for a caller that wants to report them. Zeroes
/// when the kernel cannot be asked, which is what a driver that cannot make a
/// socket would have written anyway.
pub fn os_defaults() -> sys::SocketBufferLengths {
    sys::default_socket_buffers().unwrap_or(sys::SocketBufferLengths {
        rcvbuf: 0,
        sndbuf: 0,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::protocol::header_flags;

    /// Every input on its own, and the one that overrules the others: a
    /// hardcoded answer satisfies at most some of these.
    #[test]
    fn an_image_is_a_group_when_the_channel_the_setup_or_the_subscription_says_so() {
        use crate::config::InferableBoolean::{ForceFalse, ForceTrue, Infer};

        assert!(
            image_group_semantics(true, 0, Infer),
            "a multicast channel is a group on its own"
        );
        assert!(
            image_group_semantics(false, header_flags::SETUP_GROUP, Infer),
            "and a channel that is not one is still a group if the far end says so"
        );
        assert!(
            !image_group_semantics(false, 0, Infer),
            "but neither saying it is not a group"
        );

        // `group=` overrules both directions, which is what makes it worth
        // parsing at all: it is the only input that can say yes to a unicast
        // channel and no to a multicast one.
        assert!(
            image_group_semantics(false, 0, ForceTrue),
            "`group=true` on a channel that gives no other sign of it"
        );
        assert!(
            !image_group_semantics(true, header_flags::SETUP_GROUP, ForceFalse),
            "`group=false` even where the channel and the setup both say otherwise"
        );
    }

    /// A record for the tests that ask only what the collection's own rules
    /// make of one.
    fn record(state: ImageState) -> PublicationImageRecord {
        PublicationImageRecord {
            registration_id: 42,
            session_id: -7,
            stream_id: 1000,
            endpoint_id: 3,
            channel: b"aeron:udp?control=localhost:2000".to_vec(),
            source_identity: "aeron:udp?control=localhost:2000".to_owned(),
            path: PathBuf::from("/dev/shm/aeron-gavin/42.logbuffer"),
            counters: ImageCounters {
                rcv_hwm: 0,
                rcv_pos: 0,
                rcv_naks_sent: 0,
            },
            congestion_control_counters: Vec::new(),
            state,
            time_of_last_state_change_ns: 0,
            refcount: 1,
            setup_flags: 0,
        }
    }

    /// Only an image that is still taking packets is handed to a subscription
    /// that arrives.
    ///
    /// The case that made this worth its own question: a subscription that
    /// **re-joins** after a drop finds the image it was reading still in hand —
    /// a lingering one, which stays until it reaches `DONE` — and a client
    /// handed that image reads it as its live image and loses it when the image
    /// finally goes, which drops it back to replay under a subscription that
    /// had already recovered.
    ///
    /// `Draining` is accepted, which is the one place this is not the
    /// reference's three clauses: it also asks that the image still has a
    /// working position and is not yet drained
    /// (`aeron_publication_image_is_accepting_subscriptions`,
    /// `aeron-driver/src/main/c/aeron_publication_image.h:318-324`), and the
    /// positions live with the image in the receiver's thread. A drained image
    /// leaves `Draining` for `Linger` as it is drained
    /// (`aeron_publication_image.c:1364-1384`), so the two agree everywhere
    /// except a drained image still in `Draining` inside the
    /// `IMAGE_SM_EOS_MULTIPLE` window, where the reference refuses and this
    /// build accepts.
    #[test]
    fn only_an_image_still_taking_packets_is_offered_to_a_subscription() {
        assert!(
            record(ImageState::Active).is_accepting_subscriptions(),
            "an image taking packets is what a subscription is for"
        );
        assert!(
            record(ImageState::Draining).is_accepting_subscriptions(),
            "one that is draining still has the term the subscription wants"
        );
        assert!(
            !record(ImageState::Linger).is_accepting_subscriptions(),
            "a lingering image's readers have already been told it is gone"
        );
        assert!(
            !record(ImageState::Done).is_accepting_subscriptions(),
            "and a done one is on its way out of the collection"
        );
    }
}
