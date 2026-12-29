%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-ifndef(EMQX_BCAST_HRL).
-define(EMQX_BCAST_HRL, true).

-include_lib("emqx/include/emqx.hrl").
-include_lib("emqx/include/emqx_mqtt.hrl").
-include_lib("emqx/include/emqx_hooks.hrl").

-define(APP, emqx_bcast).
-define(BCAST_DELIVERY_ID, bcast_delivery_id).
-define(BCAST_PRODUCT_KEY, bcast_product_key).
-define(BCAST_REGISTRY, bcast).
-define(BCAST_EXPIRY_GRACE_S, 60).
-define(BCAST_EXPIRY_CUTOFF(Now), ((Now) - ?BCAST_EXPIRY_GRACE_S)).
-define(BCAST_PAST_GRACE(End, Now), ((End) < ?BCAST_EXPIRY_CUTOFF(Now))).

%% Ceiling on outstanding claim rounds per shard (rows with a claim set):
%% claim_next refuses new claims at this cap, so the core server pool
%% never receives more claim tasks than it can digest - the mailbox
%% backlog that wedged the pool under load is bounded by design.
-define(CLAIM_ROUND_CAP, 2000).

%% Max expired deliveries the cleanup tick scans and removes. The
%% dirty_select limit bounds both the scan (projection) and the deletion
%% work per 60s tick, so a huge expiry backlog is drained across ticks
%% instead of one cleanup run holding the tables for minutes.
-define(CLEANUP_BUDGET, 10000).

-define(CLAIM_SCAN_BUDGET, 512).

-define(TAB_MSG, bcast_message).
-define(TAB_MSG_API_ID, bcast_message_api_id).
-define(TAB_MSG_HASH, bcast_message_hash).
-define(TAB_MSG_ORDER, bcast_message_order).
-define(TAB_MSG_REG, bcast_message_reg).
-define(TAB_MSG_REC, bcast_msg).
-define(TAB_MSG_META, bcast_msg_meta).
-define(TAB_MSG_META_CNT, bcast_msg_meta_counter).
-define(TAB_MSG_ACKED, bcast_msg_acked).
-define(TAB_MSG_PART_ACCOUNTED, bcast_msg_part_accounted).
-define(TAB_MSG_IDX, bcast_msg_index).
-define(TAB_QUOTA, bcast_quota).

%% Node-local intake queue (owned by emqx_bcast_intake; the L1 acceptance
%% cache: entries live here between the HTTP 200 and the mria promotion).
-define(TAB_INT_Q, bcast_intake_queue).
-define(TAB_INT_SEQ, bcast_intake_seq).
%% Entries whose promoter could not append them to the per-device index and
%% which are waiting out a backoff before they are taken again. Keyed by
%% {NotBefore, Seq} so the earliest wake-up is ets:first/1.
-define(TAB_INT_DEFER, bcast_intake_deferred).

%% Bounded node-local intake queue depth. Hardcoded on purpose: it is not
%% part of the avro config schema, so a value here could never be changed
%% through the plugin config API - keeping it in the config surface only
%% pretended it was configurable.
-define(INTAKE_QUEUE_DEPTH, 20000).

%% Shared global pending-count row held by emqx_bcast_index_owner (the
%% quota owner's node; update_counter from every shard). The per-device
%% index itself lives in the shards' process heaps, rebuildable from
%% bcast_msg (the mria tables stay authoritative).
-define(TAB_QUOTA_ETS, bcast_quota_ets).
-define(TAB_DEV_REGISTRY, bcast_device_registry).

%% pg group every node's plugin supervisor joins while the plugin is alive.
%% Index-shard ownership and claim targets only follow cores that are in it,
%% so a core that joined without the plugin loaded cannot silently take a
%% share of the partitions.
-define(BCAST_READY_GROUP, bcast_node_ready).

%% Node-local delete epoch per content hash. A Delete Message bumps it on
%% every core, and each intake entry records the epoch it was admitted
%% under: promotion drops an entry whose epoch is older than the current
%% one. Node-local is sufficient because the intake queue is itself
%% node-local and volatile - an entry is only ever promoted on the core
%% that admitted it, and a restart loses it - so no durable state is needed.
%% Promotion reads the epoch only AFTER taking the hash row's write lock, so
%% a delete that removes the rows cannot interleave between the read and the
%% hash lookup.
-define(TAB_MSG_EPOCH, bcast_msg_epoch).

%% mria rlog shard hosting the storage tables: writes happen on core
%% nodes (transactions), replicants receive async copies for local reads.
-define(BCAST_SHARD, emqx_bcast_shard).

%% Budgets for the plugin's own RPCs.
%%
%% A request that arrives through the plugin API endpoint runs under the
%% framework's budget (plugins.api_endpoint.timeout, 5s by default): when it
%% expires the framework kills the callback and answers 503, while the plugin
%% keeps working with nobody to answer. Every RPC issued *inside* a request
%% therefore has to finish well before that - emqx_bcast_utils:api_rpc_timeout_ms/0
%% derives it from the live setting, and the API forward, the admission legs and
%% the cluster-wide metrics reset use it. The macros below are for work no
%% request is waiting on (maintenance sweeps, table waits, copy-type checks),
%% where a slow cluster may take seconds and nothing is lost by waiting.
-define(BCAST_RPC_CALL_TIMEOUT_MS, 15000).
-define(BCAST_TABLE_WAIT_MS, 15000).
-define(BCAST_ENSURE_COPIES_MS, 30000).

%% Core-local storage tables (mria ram_copies, no disk persistence;
%% pending deliveries survive single-core crashes via the peer core's copy,
%% but a full cluster restart drops them):
%%   bcast_message        -- one row per registered message payload
%%   bcast_message_api_id -- maps the API-facing MessageId (UUID string) to msg_id
%%   bcast_message_hash   -- maps SHA-256 content hash to msg_id (dedup)
%%   bcast_msg            -- one row per BatchPub QoS=1 delivery call
%%   bcast_msg_index      -- per-device pending queue (legacy layout; kept for
%%                           migration only, no longer written)
%%   bcast_quota          -- legacy global pending counter (migration only)
%% Node-local ETS tables (not in Mnesia):
%%   bcast_device_registry     -- {ProductKey, DeviceName} -> online channel pid;
%%                               not a subscription mirror
%%   bcast_client_state_<S> -- per-client pull state (claim round /
%%                             unacked window) for pull_shard partition S
%%
%% Session hooks maintain the cached filters, including the resume snapshot.
%% A client already online at plugin startup is seeded on first observation.

-record(bcast_message, {
    msg_id :: binary(),
    api_msg_id :: binary(),
    content_hash :: binary(),
    payload :: binary(),
    %% Historical pending-delivery counter; no longer maintained (messages
    %% are GC'd by TTL via cleanup_expired). Kept at 0 for compatibility.
    delivery_count = 0 :: non_neg_integer(),
    created_at :: non_neg_integer(),
    expires_at :: non_neg_integer()
}).

-record(bcast_message_api_id, {
    api_msg_id :: binary(),
    msg_id :: binary()
}).

-record(bcast_message_hash, {
    hash :: binary(),
    msg_id :: binary()
}).

%% One row per message, ordered by {created_at, msg_id}: the management list
%% pages through this instead of scanning and sorting the whole message table
%% (payloads included) on every request. The key carries everything the page
%% needs to order by; the message row itself is then read by msg_id.
-record(bcast_message_order, {
    key :: {non_neg_integer(), binary()},
    placeholder = undefined
}).

%% Set of messages explicitly pre-registered via RegisterMessage (or a
%% RegisterMessage refresh). Such messages must survive delivery_count
%% reaching zero and live until msg_ttl expiry. All message rows are
%% GC'd by TTL via cleanup_expired (delivery completion no longer
%% deletes them).
-record(bcast_message_reg, {
    msg_id :: binary(),
    registered_at :: non_neg_integer()
}).

-record(bcast_msg, {
    delivery_id :: binary(),
    msg_id :: binary(),
    product_key :: binary(),
    topic_template :: binary(),
    target_ack_count :: non_neg_integer(),
    counter :: non_neg_integer(),
    device_names :: [binary()],
    created_at :: non_neg_integer(),
    expires_at :: non_neg_integer()
}).

%% Legacy per-request delivery metadata. New deliveries do not write this
%% table. It remains for read-only recovery and old-backlog drain only.
-record(bcast_msg_meta, {
    delivery_id :: binary(),
    msg_id :: binary(),
    topic_template :: binary(),
    counter :: non_neg_integer()
}).

%% Legacy 3-tuple remaining-ACK counter. New deliveries do not write this
%% table, and recovery never uses it as evidence that a device ACKed.
-record(bcast_msg_meta_counter, {
    delivery_id :: binary(),
    counter :: non_neg_integer()
}).

%% Durable delivery ACK bag. New flushes append only their new DeviceNames;
%% recovery unions all rows. A first legacy accounting consolidation may write
%% the full set once. All rows are deleted with the delivery row.
-record(bcast_msg_acked, {
    delivery_id :: binary(),
    device_names = [] :: [binary()]
}).

%% Legacy per-part accounting row. New deliveries do not write this table.
%% Recovery reads it only for old-backlog drain: a numeric shard row is valid
%% only when acked equals the canonical partition's unique device count. The
%% delivery sentinel is accounting only, not a device ACK.
-record(bcast_msg_part_accounted, {
    delivery_id :: binary(),
    shard :: non_neg_integer() | delivery,
    acked :: non_neg_integer()
}).

-record(bcast_msg_index, {
    key :: {ProductKey :: binary(), DeviceName :: binary()},
    deliveries :: [bcast_index_entry()],
    count :: non_neg_integer()
}).

%% Cluster-wide counter of pending index entries (one row, key = global).
%% Kept in mnesia so quota checks read a single record instead of scanning
%% the whole bcast_msg_index / bcast_msg tables.
-record(bcast_quota, {
    key :: global,
    count :: non_neg_integer()
}).

-type bcast_delivery_state() ::
    stored
    | {pending, PendingTs :: non_neg_integer()}
    %% claim_tag identifies the pull_shard flush generation that claimed the
    %% entry; timeout recovery can release exactly that claim without
    %% touching a newer concurrent claim.
    | {pending, PendingTs :: non_neg_integer(), ClaimTag :: pos_integer()}.
-type bcast_index_entry() :: {DeliveryId :: binary(), bcast_delivery_state()}.

-record(bcast_device_registry, {
    key :: {binary(), binary()},
    clientid :: binary(),
    pid :: pid()
}).

-define(BCAST_DEV_REGISTRY_OPTS, [
    named_table,
    public,
    set,
    {keypos, #bcast_device_registry.key},
    {read_concurrency, true},
    {write_concurrency, true}
]).

-define(BCAST_MSG_EPOCH_OPTS, [
    named_table,
    public,
    set,
    {read_concurrency, true},
    {write_concurrency, true}
]).

%% The only per-client state that survives after a delivery has been
%% handed to the channel process: enough to match the PUBACK exactly once
%% and to release the core claim if the client disappears before acking.
%% `ack_in_flight = true` means the PUBACK arrived and the core ack is in
%% flight; the row is then kept until the core-applied confirmation comes
%% back so `acked` is counted exactly once.
%% One per-client state row per pull_shard partition. Replaces the former
%% three tables (unacked marker / want_next stage / claim-inflight mark):
%% every client event costs one lookup instead of up to three, and the row
%% carries the per-device window (up to 1 unacked delivery) plus the
%% single in-flight claim round in one place, so the pull-side
%% state transitions stay atomic in one ETS write. The claim round is
%% written directly (no separate staged flag); the flush batches
%% not-yet-submitted claims from the gen_server's pending list.
-record(bcast_client_state, {
    key :: {binary(), binary()},
    product_key :: binary(),
    clientid :: binary(),
    pid :: pid(),
    %% claim round: {Tag, TsMillis}; at most one per client. Written
    %% directly on trigger/refill and cleared on commit/release.
    claim = undefined ::
        undefined | {pos_integer(), non_neg_integer() | {stale, non_neg_integer()}},
    %% committed-but-unacked deliveries in send order:
    %% [{DeliveryId, false | {true | wake, TsMillis}}] with length <= 1
    %% (window=1). The ack-in-flight mark carries the mark timestamp so
    %% the periodic sweep can expire one whose core-applied confirmation
    %% was lost (dropped cast, core crash between the ack application and
    %% the confirmation) instead of holding the window closed forever.
    inflight = [] :: [{binary(), false | {true | wake, non_neg_integer()}}],
    %% Cached filters carry QoS, subscription time and an optional MQTT 5 identifier.
    %% Session hooks maintain this snapshot to avoid a broker lookup per claim.
    topics = [] :: [
        {binary(), non_neg_integer(), non_neg_integer(), pos_integer()}
        | {binary(), non_neg_integer(), non_neg_integer()}
        | {binary(), non_neg_integer()}
    ],
    %% Set when a claim round could not be submitted (the per-shard round cap
    %% is saturated) or when the core reported live entries while the window
    %% came back empty, and the client therefore needs another visit from the
    %% periodic sweep. It lives on the row instead of a separate queue so a
    %% deferral can never be dropped: every client that can be refused already
    %% owns this row, so the worst case is one extra word per client, while a
    %% bounded queue loses the wakeup as soon as it fills up.
    %% `restage` marks the first claim after a new client generation; the core
    %% retires an in-flight claim left by the previous session before claiming
    %% the next queued delivery.
    %% Only publishes wake an empty claim immediately. A concurrent subscription
    %% waits for the next ping, subscription or ACK and is invisible to the sweep.
    rearm_at = undefined ::
        undefined
        | await_ping
        | subscribe
        | subscribe_restage
        | {non_neg_integer(), cap | residual | restage | wake | wake_restage}
}).

-endif.
