%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_bcast_index_owner).

%% Authoritative per-device pending-delivery index, sharded across
%% ?SHARD_COUNT owner processes on the owner core node. Each shard owns a
%% disjoint partition of the {ProductKey, DeviceName} key space (by
%% phash2) and mutates only its own process-heap structures, so claims,
%% acks, appends and releases for DIFFERENT devices run in parallel while
%% every operation for the SAME device stays serialized in one process
%% (per-device FIFO holds, window=1, no lock machinery).
%%
%% Storage layout (process heap, no ETS):
%%   * queues    :: #{Key => queue:queue()}  per-device FIFO of Did
%%   * entries   :: #{Key3 => {Ts, Attempts | {replay, Attempts}}}
%%   * inflights :: #{Key => #{Key3 => {Ts, Tag}}}  claimed-not-acked
%%   * counts    :: #{Key => N}              pending count per device
%%   * reserves  :: #{Key => [{Did, Ts}]}    admission reservations
%% A claim pops the FIFO head (O(1)); acks/releases are O(1) map deletes;
%% lazy residuals (acked/removed entries still in the queue) are dropped
%% on the next claim pass. This replaces the old ETS layout (ordered_set
%% index + did/seq/count/reserve tables) whose allocator never returned
%% memory to the OS: 80M pending cost ~37.7GB of ETS memory (41.5GB RSS)
%% vs ~11GB of process heap with dynamic reclamation via fullsweep GC.
%%
%% The mria tables (bcast_msg deliveries, bcast_message payloads) stay
%% authoritative: each shard's heap index is a derived, rebuildable cache.
%% If the owner node dies, the surviving core takes over and every shard
%% rebuilds its partition from bcast_msg (rebuild_partition); pending data
%% committed to mria is not lost.
%%
%% Routing:
%%   * per-device index state -> shard_of({PK, DN})
%%   * delivery ACK aggregation -> shard_of_delivery(Did), a map of names not
%%     yet persisted through emqx_bcast_storage:flush_delivery_acks/3.
%%     The device shard keeps the ACK until the delivery owner confirms the
%%     durable set; a confirmation only drops that retry name and never
%%     recreates an index entry or touches quota.
%%   * management delete of delivery rows -> did_shard_of(DeliveryId)
%% The global pending counter lives in one shared ETS row
%% (bcast_quota_ets) updated with atomic update_counter from every shard.

-behaviour(gen_server).

-export([start_link/1]).
-export([
    shard_count/0,
    owner_node/0,
    is_owner/0,
    shard_of/1,
    shard_of_delivery/1,
    shard_owner/1
]).
-export([
    append_batch/1,
    remove_batch/1,
    claim/1,
    claim/2,
    ack_batch/1,
    ack_batch_for_pull/1,
    release_claim/3,
    release_client_claims/3,
    release_claims_async/1,
    release_client_claims_async/1,
    release_client_claims_sync/1,
    check_quota/2,
    admit/2,
    admit/3,
    release_admit/2,
    release_admit/3,
    reserve_global_local/2,
    release_global_local/1,
    quota_update_local/1,
    quota_update_remote/2,
    device_deliveries/1,
    device_delivery_entries/1,
    pending_count/0,
    pending_count_for/1,
    pending_count_local/0,
    delete_delivery/1,
    delete_message/1,
    cleanup_expired/0,
    cleanup_completed_deliveries/0,
    delete_expired_messages/2,
    create_sync/2,
    create_delivery/6,
    rebuild_index/0,
    reset/0,
    gauge_sample/0
]).
-export([local_handle/3, local_cast/2]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

-include("emqx_bcast.hrl").
-include_lib("emqx/include/logger.hrl").

%% Fast activation poll: the first claim can arrive within ~50ms of app
%% start (CT topologies), so the leader must activate promptly. Polling a
%% non-owner node every 50ms is a trivial is_owner() check.
-define(OWNER_POLL_MS, 50).
%% A dormant non-leader shard whose partition is assigned to this node asks
%% the activation leader for a targeted rebuild at this cadence (the leader
%% only drives on its own restart / owner transitions and does not track
%% sibling shard liveness).
-define(ACTIVATE_POLL_MS, 500).
%% An activation drive that could not finish keeps being retried at
%% ?OWNER_POLL_MS while it is this young: at boot the sibling shards a drive
%% cannot reach are the ones the supervisor has not started yet (that is why
%% activation runs from inside the loop rather than from init/1), and they
%% appear within milliseconds. A partition still missing after this window does
%% not come back on its own - a peer running a build without the status call,
%% or one whose plugin is uninstalled - so the retry drops to the slow poll
%% instead of probing every shard at 20Hz for the whole upgrade window.
-define(ACTIVATION_FAST_MS, 1000).
%% Probing a sibling is a state read: a healthy shard answers in microseconds, so
%% it gets its own budget instead of the 5s the activation call needs (that call
%% carries the whole projection and rebuilds a partition).
-define(PROBE_TIMEOUT_MS, 1000).
%% A peer whose probe timed out is left alone for this long: waiting on it again
%% costs another probe timeout, and the peer asks the leader for its own
%% activation as soon as it is up, which clears the entry immediately. Only a
%% timeout is held back - a peer that fails fast is still starting up.
-define(PEER_BACKOFF_MS, 5000).
%% Hot-path leg timeouts: 30s made one stalled shard hold every caller of
%% the pmap fan-out (claim workers, promoter) for half a minute, which
%% turned a single stuck partition into a cluster-wide drain stall. 5s is
%% an order of magnitude above the expected sub-ms call latency while
%% keeping failure recovery prompt.
-define(SYNC_TIMEOUT_MS, 5000).
-define(CLAIM_TIMEOUT_MS, 5000).

%% How many parallel index-owner processes the index is sharded into.
%% Shards are placed round-robin across the RUNNING core nodes (each core
%% runs all SHARD_COUNT processes, only its assigned subset activates), so
%% the index work fans out over all cores instead of one owner node.
%%
%% Sizing: 48 shards / 4 cores = 12 active shards per core. Measured at
%% 16 shards (4 active per core) the active index shards hit the
%% single-process reduction wall (~2.5M red/s) at ~100k delivery/s, so 12
%% active shards per core (3x the shards) leave per-shard headroom to
%% sustain ~300k delivery/s before the same wall. The claim/ack/append
%% fan-out (one pmap leg per touched shard) grows with the shard count,
%% but the per-leg device count shrinks proportionally, so the total spawn
%% cost stays negligible. 48 also divides evenly by 2/3/4 so 2-/3-/4-core
%% topologies each get an equal number of active shards per core.
-define(SHARD_COUNT, 48).

%% How long a pending (claimed but not acked/released) entry stays excluded
%% from claims. Same value as the historical mnesia claim lease.
-define(PENDING_TTL_MS, 60000).

%% How long an admission reservation (accepted-but-not-yet-promoted) may
%% outlive its queue entry: reservations from a crashed intake node expire
%% after this window so the quota counter self-heals.
-define(RESERVE_TTL_MS, 60000).

%% Max index rows the orphan-repair scan inspects per cleanup tick.
-define(ORPHAN_SCAN_BUDGET, 2000).

%% Max expired deliveries the cleanup tick scans and removes. The
%% dirty_select limit bounds both the scan (projection) and the deletion
%% work per 60s tick, so a huge expiry backlog is drained across ticks
%% instead of one cleanup run holding the tables for minutes.
-define(CLEANUP_BUDGET, 10000).
%% Per-call bound for the management cascade delete: one message can be
%% shared by an unbounded number of deliveries (content de-duplication), so
%% the sweep is chunked and driven from the calling process.
-define(MGMT_DELETE_CHUNK, 100).

%% Fresh index entries whose mnesia rows are not (yet) visible on this
%% node are skipped by claims instead of dropped: a concurrent promotion on
%% the peer core may still be replicating its transaction. Entries older
%% than this window with a missing row are genuinely stale and get dropped.
-define(REPLICATION_LAG_MS, 5000).

%% Poll interval for the conditional fullsweep GC that reclaims the
%% process heap after the pending backlog drains (dynamic memory return).
-define(GC_POLL_MS, 5000).

%% Heap threshold (words) above which a shrink triggers a major GC.
-define(GC_MIN_HEAP_WORDS, 16000000).

%% Local rows hold {Shard, PeerDelta, Base}. Shard 0 periodically ships the
%% peer delta. The owner updates {global, Total, OwnerDelta, Revision, ...}
%% and its per-shard deltas in the trailing slots in one ETS operation.
-define(TAB_QUOTA_LOCAL, bcast_quota_local).
-define(OWNER_DELTA_POS(Shard), (5 + (Shard))).
%% Reconcile cadence for shipping local quota deltas to the owner.
-define(QUOTA_SYNC_MS, 1000).
%% Periodic self-healing recount of the authoritative pending row (owner shard 0 only).
-define(QUOTA_RECOUNT_MS, 60000).
-define(QUOTA_RETRY_MS, 500).

%% Counted ACKs leave the device shard asynchronously. The delivery owner
%% (shard_of_delivery/1) keeps only the names that are not persisted yet and
%% coalesces them within this short window, so a 1000-device delivery does
%% not rewrite its acknowledged history for every ACK. The window is
%% deliberately small: it is the normal durable completion latency, while
%% batching still happens in the owner mailbox. A batch whose names came
%% from a fresh local initial send and whose expected marker-row count and
%% anchor still match a multi-row history only appends its delta; old casts,
%% retries, cross-node sends, one-row histories, histories without an anchor,
%% completion candidates and changed marker state run a full verification.
%% A failed write keeps those names for retry and sends no confirmation; the
%% owner retries them on the slower failure cadence below, while other ACKs
%% keep the short window. The device shard retries the same pairs on the
%% source retry cadence until it is confirmed. A lost volatile map may
%% redeliver but can never complete a delivery early.
-define(DELIVERY_ACK_FLUSH_MS, 10).

%% Owner-side retry after a durable ACK write failed. A persistent failure
%% must not turn the flush into a 100 Hz retry and warning loop.
-define(DELIVERY_ACK_FLUSH_RETRY_MS, 500).

%% A cached ACK whose delivery row is not visible locally is not deletion:
%% wait one short window for the row change to replicate before asking the
%% canonical row transaction.
-define(DELIVERY_ACK_LOCAL_MISS_MS, 100).

%% Source-side retry delay for each ACK whose durable confirmation has not
%% arrived yet. Every name keeps its own due time, so a late ACK is not pulled
%% into an earlier timer. This is independent of the owner flush window above.
-define(PENDING_ACK_RETRY_MS, 500).
-define(RESTORED_ACK_RETRY_MS, 5000).

%% Bound on per-owner remaining-target and marker-row hints. A hint only
%% selects incremental persistence versus a full verification and an
%% unexpected marker-row count falls back to full; it never completes a
%% delivery. When the map is full, a delivery without a hint uses the full path.
-define(DELIVERY_ACK_PROGRESS_MAX, 4096).

-spec start_link(integer()) -> gen_server:start_ret().
start_link(Shard) ->
    gen_server:start_link({local, shard_name(Shard)}, ?MODULE, [Shard], []).

-spec shard_count() -> pos_integer().
shard_count() ->
    ?SHARD_COUNT.

-spec shard_name(integer()) -> atom().
shard_name(Shard) ->
    list_to_atom("emqx_bcast_index_owner_" ++ integer_to_list(Shard)).

%% Device key partition: every operation for the same {PK, DN} lands on
%% the same shard, so per-device invariants are preserved.
-spec shard_of({binary(), binary()}) -> pos_integer().
shard_of(Key) ->
    erlang:phash2(Key, ?SHARD_COUNT).

%% Delivery ACK partition: one shard owns the durable ACK union for each Did.
-spec did_shard_of(binary()) -> pos_integer().
did_shard_of(Did) ->
    erlang:phash2(Did, ?SHARD_COUNT).

shard_of_delivery(Did) ->
    did_shard_of(Did).

%% The global quota counter owner: the lexicographically smallest
%% running core node. All shards (wherever they run) update this one ETS
%% row through quota_update/1 (local update_counter or one emqx_rpc hop).
%% The single-node fallback keeps CT deployments working.
-spec owner_node() -> node().
owner_node() ->
    case emqx_bcast:core_nodes() of
        [] -> node();
        Nodes -> hd(lists:sort(Nodes))
    end.

-spec is_owner() -> boolean().
is_owner() ->
    owner_node() =:= node().

%% Shard placement: shard N lives on the (N mod core count)-th running
%% core. Every core runs all SHARD_COUNT shard processes (dormant until
%% assigned); when cores leave/join the allocation shifts automatically and
%% the activation leader (quota owner's shard 0) drives activation of the
%% newly assigned subset, rebuilding from mria.
-spec shard_owner(non_neg_integer()) -> node().
shard_owner(Shard) ->
    shard_owner(Shard, lists:sort(emqx_bcast:core_nodes())).

shard_owner(_Shard, []) ->
    node();
shard_owner(Shard, Sorted) ->
    lists:nth((Shard rem length(Sorted)) + 1, Sorted).

init([Shard]) ->
    process_flag(trap_exit, true),
    put(quota_shard, Shard),
    State = #{
        shard => Shard,
        active => false,
        %% per-device FIFO: #{Key => queue:queue()} of Did
        queues => #{},
        %% existence + append timestamp + attempts: #{Key3 => {Ts, Attempts}}
        entries => #{},
        %% claimed-not-acked: #{Key => #{Key3 => {Ts, ClaimTag}}}
        inflights => #{},
        reorder_on_release => #{},
        %% pending count per device: #{Key => N}
        counts => #{},
        %% claim holder node per device: #{Key => Node}; set when a claim
        %% succeeds, used for node-down reclaim (the holder's ack can never
        %% arrive once its node is gone)
        holders => #{},
        %% admission reservations: #{Key => [{Did, Ts}]}
        reserves => #{},
        %% peak pending size for conditional fullsweep
        peak => 0,
        %% bounded orphan-scan cursor
        orphan_cursor => 0,
        %% shard 0 only: cumulative local quota delta already shipped to owner
        quota_last_synced => 0,
        %% shard 0 only: last epoch acknowledged by the quota owner
        quota_epoch => 0,
        %% shard 0 only: at most one self-healing recount in flight, so a slow
        %% probe round cannot pile up behind the timer
        quota_recount_running => false,
        %% Delivery-owned ACKs not yet persisted, with the device shard to
        %% confirm once they are:
        %% #{Did => #{DeviceName => SourceShard | undefined | {fresh, SourceShard}}}.
        %% Only {fresh, SourceShard} came from a new source's local initial
        %% send; retries, cross-node sends and old-format casts are uncertain
        %% and use the full path.
        %% A name leaves this set only after a successful canonical flush.
        delivery_acks => #{},
        %% Delivery owner only: {RemainingTargets, ExpectedMarkerRows, Anchor}
        %% after a persisted full flush, bounded by
        %% ?DELIVERY_ACK_PROGRESS_MAX. Only a locally fresh batch matching a
        %% multi-row count and retaining the anchor row takes the incremental
        %% path; a hint never proves completion.
        delivery_ack_progress => #{},
        delivery_ack_flush_ref => undefined,
        %% At most one async normal ACK flush worker, holding its batch Dids.
        delivery_ack_worker => undefined,
        %% Dids awaiting a retry, with the local monotonic due time:
        %% #{Did => DueMs}. They stay in delivery_acks; a local miss uses a
        %% short due so the canonical row can confirm the deletion.
        delivery_ack_backoff => #{},
        delivery_ack_retry_ref => undefined,
        %% Dids whose canonical row is missing locally, and when that was
        %% first observed: #{Did => MonotonicMs}. The canonical transaction
        %% decides whether the delivery was deleted once this grace expires.
        delivery_ack_missing => #{},
        %% #{Did => {ProductKey, #{DeviceName => {Retry, DueMs, Attempts}}}}.
        pending_delivery_acks => #{},
        pending_ack_retry_ref => undefined,
        pending_ack_check => undefined,
        %% leader only: #{Shard => BackoffUntilMs} for the peers whose probe
        %% timed out, so a hung peer cannot re-add its timeout to every round
        %% (see probe_siblings/1)
        bad_peers => #{},
        %% leader only: the drive currently running, as
        %% #{pid, ref, mode, started_at} - or undefined. Held here (not in the
        %% coordinator) so only one drive can run at a time and so a
        %% coordinator that dies can be recognised.
        drive_in_flight => undefined,
        %% leader only: the manual rebuilds waiting for the running drive to
        %% report, so one can answer its caller without running the drive
        %% itself.
        drive_waiters => []
    },
    State1 = start_gc_timer(State),
    %% Every node keeps a local quota shadow and (on shard 0) a reconcile
    %% timer that ships its accumulated delta to the quota owner. The local
    %% table must exist before any hot-path quota_update lands on this node.
    ensure_quota_local_table(),
    case Shard of
        0 ->
            %% Shard 0 is the activation leader (quota owner's shard 0).
            %% Activation is NOT driven from init (drive_activation()
            %% gen_server:calls the sibling shards, which may not be started
            %% yet); an immediate message runs inside the loop right after
            %% init, and the drive tolerates siblings that are still
            %% starting (retry at ?OWNER_POLL_MS). The authoritative quota
            %% row starts empty on each core.
            ensure_quota_table(),
            erlang:send_after(?QUOTA_SYNC_MS, self(), quota_sync),
            self() ! maybe_activate,
            {ok, schedule_quota_recount(?QUOTA_RECOUNT_MS, State1)};
        _ ->
            %% Non-leader shards are activated by the leader's drive. After
            %% a crash restart the shard is dormant and no drive is coming
            %% (the leader has no liveness tracking of sibling shard
            %% processes), so poll and ask the leader for a targeted
            %% re-activation of this shard's own partition.
            erlang:send_after(?ACTIVATE_POLL_MS, self(), maybe_activate),
            {ok, State1}
    end.

%% Every shard runs the conditional fullsweep poll (memory reclamation
%% after the backlog drains).
start_gc_timer(State) ->
    erlang:send_after(?GC_POLL_MS, self(), maybe_gc),
    State.

ensure_quota_table() ->
    ets:new(?TAB_QUOTA_ETS, [named_table, set, public, {read_concurrency, true}]),
    ets:insert(?TAB_QUOTA_ETS, new_quota_row()).

%% The authoritative quota row has to exist before shard 0 serves: the reserve
%% and release paths use ets:update_counter/3, which raises on a missing key.
%% Both the drive and periodic recount apply corrections to this live row.
new_quota_row() ->
    erlang:make_tuple(4 + ?SHARD_COUNT, 0, [{1, global}]).

ensure_quota_local_table() ->
    try ets:new(?TAB_QUOTA_LOCAL, [named_table, set, public, {write_concurrency, true}]) of
        _ -> ok
    catch
        error:badarg -> ok
    end.

quota_local_update(Op) ->
    Shard = get(quota_shard),
    try ets:update_counter(?TAB_QUOTA_LOCAL, Shard, Op, {Shard, 0, 0}) of
        _ -> ok
    catch
        error:badarg ->
            ensure_quota_local_table(),
            _ = ets:update_counter(?TAB_QUOTA_LOCAL, Shard, Op, {Shard, 0, 0}),
            ok
    end.

reconcile_shard_quota(Count, Mode) ->
    Shard = get(quota_shard),
    Charged = owner_delta(Shard) + peer_delta(Shard) + quota_base(Shard),
    case Count - Charged of
        0 -> ok;
        Diff when Mode =:= targeted -> quota_update(Diff);
        Diff -> quota_local_update({3, Diff})
    end.

%% Reconcile (runs in shard 0 only): ship this node's cumulative-local minus
%% last-synced delta to the quota owner's authoritative row. Runs once per
%% ?QUOTA_SYNC_MS per node (4 nodes -> 4 sync RPC/s, negligible vs the former
%% per-batch hot-path RPCs). Returns the new baseline: on RPC failure it
%% returns the OLD baseline so the unsent delta is retried next tick (a lost
%% sync would otherwise skew the owner row low forever).
quota_sync(LastSynced, Epoch) ->
    Owner = owner_node(),
    maybe
        true ?= Owner =/= node(),
        Current = lists:sum(ets:select(?TAB_QUOTA_LOCAL, [{{'_', '$1', '_'}, [], ['$1']}])),
        true ?= Current =/= LastSynced,
        ok ?=
            emqx_rpc:call(
                ?MODULE,
                Owner,
                ?MODULE,
                quota_update_remote,
                [Current - LastSynced, Epoch],
                ?SYNC_TIMEOUT_MS
            ),
        {Current, Epoch}
    else
        {stale, OwnerEpoch} -> {LastSynced, OwnerEpoch};
        _ -> {LastSynced, Epoch}
    end.

-spec quota_update_remote(integer(), term()) -> ok | {stale, term()}.
quota_update_remote(Delta, Epoch) ->
    case ets:lookup_element(?TAB_QUOTA_ETS, epoch, 2, 0) of
        Epoch -> quota_update_local(Delta);
        OwnerEpoch -> {stale, OwnerEpoch}
    end.

quota_nodes() ->
    lists:usort(emqx_bcast:core_nodes()).

owner_delta(Shard) ->
    ets:lookup_element(?TAB_QUOTA_ETS, global, ?OWNER_DELTA_POS(Shard)).

peer_delta(Shard) ->
    ets:lookup_element(?TAB_QUOTA_LOCAL, Shard, 2, 0).

quota_base(Shard) ->
    ets:lookup_element(?TAB_QUOTA_LOCAL, Shard, 3, 0).

mark_admit_inflight() ->
    try
        true = ets:insert(?TAB_QUOTA_LOCAL, {{inflight, self()}, true}),
        ok
    catch
        error:badarg ->
            ensure_quota_local_table(),
            true = ets:insert(?TAB_QUOTA_LOCAL, {{inflight, self()}, true}),
            ok
    end.

clear_admit_inflight() ->
    try
        ets:delete(?TAB_QUOTA_LOCAL, {inflight, self()})
    catch
        error:badarg -> ok
    end.

inflight_count() ->
    try ets:match(?TAB_QUOTA_LOCAL, {{inflight, '$1'}, '_'}) of
        Pids ->
            {Alive, Dead} = lists:partition(fun([Pid]) -> is_process_alive(Pid) end, Pids),
            [ets:delete(?TAB_QUOTA_LOCAL, {inflight, Pid}) || [Pid] <- Dead],
            length(Alive)
    catch
        error:badarg -> 0
    end.

%%--------------------------------------------------------------------
%% Public API: every operation routes to the shard that owns its key.
%% Local callers go straight into the shard gen_server; remote callers use
%% one rpc hop, so per-key state is always mutated inside one process.
%%--------------------------------------------------------------------

append_batch(Entries) ->
    %% Report failures instead of swallowing them: with the atomic intake
    %% take the promoter cannot re-take a batch whose append failed, so a
    %% silent swallow would lose committed-but-unindexed deliveries.
    Results = parallel_map(
        fun({Shard, Sub}) ->
            route(Shard, {append_batch, Sub}, ?SYNC_TIMEOUT_MS)
        end,
        group_entries(Entries)
    ),
    %% A failed shard call surfaces in three shapes, all of which must
    %% count as failure: a local gen_server:call timeout/exit becomes
    %% {'EXIT', _} (caught by parallel_map), a remote emqx_rpc timeout or
    %% nodedown becomes {badrpc, _}, and a dormant shard replies
    %% {error, not_active}. Treating {badrpc, _} as success silently lost
    %% committed-but-unindexed deliveries (the promoter counted them wanted
    %% and triggered, but the remote shard never got the entries).
    Failed = fun
        ({error, _}) -> true;
        ({'EXIT', _}) -> true;
        ({badrpc, _}) -> true;
        (_) -> false
    end,
    case lists:any(Failed, Results) of
        true -> {error, append_failed};
        false -> ok
    end.

remove_batch(Entries) ->
    lists:sum([
        Removed
     || {ok, Removed} <-
            parallel_map(
                fun({Shard, Sub}) ->
                    route(Shard, {remove_batch, Sub}, ?SYNC_TIMEOUT_MS)
                end,
                group_entries(Entries)
            )
    ]).

%% Error-aware variant, used by the management cascade delete only. Every leg
%% that removed entries reports how many, including in a round that also had
%% failures: the caller counts each round immediately and retries only the
%% failed shards (removing an entry that is already gone is a no-op). Reporting
%% the failures alone would lose whatever was removed before them and leave the
%% canceled ledger permanently short by exactly that many.
remove_batch_groups([]) ->
    {ok, 0, []};
remove_batch_groups(Groups) ->
    Results = parallel_map(
        fun({Shard, Sub}) ->
            try route(Shard, {remove_batch, Sub}, ?SYNC_TIMEOUT_MS) of
                {ok, Removed} when is_integer(Removed) -> {ok, Removed};
                Other -> {error, Other}
            catch
                Error:Reason -> {error, {Error, Reason}}
            end
        end,
        Groups
    ),
    Removed = lists:sum([N || {ok, N} <- Results]),
    %% Every leg result that is not a count is a failure, including one that
    %% died before it could reply: `parallel_map` hands back whatever the leg
    %% produced, so a crashed leg arrives as {'EXIT', _} and must not be read
    %% as "nothing to remove" (that turned a dead shard into a successful
    %% removal).
    Failed = fun
        ({ok, N}) when is_integer(N) -> false;
        (_) -> true
    end,
    case [{Group, Result} || {Group, Result} <- lists:zip(Groups, Results), Failed(Result)] of
        [] -> {ok, Removed, []};
        Failures -> {error, Removed, Failures}
    end.

claim(Entries) ->
    claim(Entries, node()).

claim(Entries, Origin) ->
    %% Per-shard calls run in parallel: the shards are independent, and a
    %% sequential fan-out multiplied the batch latency by the shard count.
    %% Origin is the node whose pull shard holds the client buffer for
    %% these claims; it becomes the claim holder for node-down reclaim.
    %% A failed leg must NOT be swallowed into empty results: the caller
    %% (pull side) distinguishes {ok, _} / no_more / {error, _} and only
    %% releases-by-tag the entries of failed legs, keeping the release
    %% storm proportional to the failure, not to the batch size.
    lists:append(
        parallel_map(
            fun({Shard, Sub}) ->
                %% A leg exception (route timeout / noproc while the shard
                %% restarts) must not escape: an {'EXIT', _} tuple leaking
                %% out of parallel_map used to become the tail of an
                %% improper result list and crash the pull shard's
                %% maps:from_list. Normalize to per-entry errors like the
                %% non-list route reply.
                try route(Shard, {claim, Sub, Origin}, ?CLAIM_TIMEOUT_MS) of
                    Results when is_list(Results) ->
                        Results;
                    _ ->
                        [
                            {maps:get(clientid, E), {error, claim_unavailable}}
                         || E <- Sub
                        ]
                catch
                    _:_ ->
                        [
                            {maps:get(clientid, E), {error, claim_unavailable}}
                         || E <- Sub
                        ]
                end
            end,
            group_claim_entries(Entries)
        )
    ).

ack_batch(Acks) ->
    [ack_batch_result(Result) || Result <- ack_batch_for_pull(Acks)].

ack_batch_result({duplicate, _RemQueued}) -> duplicate;
ack_batch_result(Result) -> Result.

ack_batch_for_pull(Acks) ->
    %% Index removal runs on the device shard. Counted ACKs are collected
    %% there and forwarded to the delivery owner as one asynchronous cast per
    %% shard after the whole batch, so the ack path never waits on mnesia or
    %% on the owner shard.
    Results0 = lists:append(
        parallel_map(
            fun({DevShard, Indexed}) ->
                {Positions, Sub} = lists:unzip(Indexed),
                %% Same normalization as claim legs: a route exit must not
                %% leak an {'EXIT', _} tuple into the appended results.
                try route(DevShard, {ack_index, Sub}, ?SYNC_TIMEOUT_MS) of
                    Results when is_list(Results) ->
                        lists:zip(Positions, Results);
                    _ ->
                        [{Pos, {error, not_active}} || Pos <- Positions]
                catch
                    _:_ ->
                        [{Pos, {error, not_active}} || Pos <- Positions]
                end
            end,
            group_acks_by_dev(Acks)
        )
    ),
    %% O(n) map lookup instead of O(n^2) proplists scan per ack
    %% (a 500-ack batch was ~125k tuple comparisons before).
    ResultsMap = maps:from_list(Results0),
    [maps:get(Pos, ResultsMap) || Pos <- lists:seq(1, length(Acks))].

%% Run independent shard calls concurrently and collect the results in
%% input order. Each call is a local gen_server call or a remote RPC; the
%% shards are disjoint, so the order between them does not matter.
parallel_map(Fun, List) ->
    Parent = self(),
    Refs = [
        begin
            Ref = make_ref(),
            spawn_link(fun() -> Parent ! {Ref, catch Fun(Item)} end),
            Ref
        end
     || Item <- List
    ],
    [
        receive
            {Ref, Result} -> Result
        end
     || Ref <- Refs
    ].

parallel_foreach(Fun, List) ->
    _ = parallel_map(Fun, List),
    ok.

release_claim(PK, DN, Did) ->
    safe_route(shard_of({PK, DN}), {release_claim, PK, DN, Did}),
    ok.

release_client_claims(PK, DN, Tag) ->
    safe_route(shard_of({PK, DN}), {release_client_claims, PK, DN, Tag}),
    ok.

%% Single-shard sync release with the worker-protection semantics of
%% release_client_claims_sync/1.
safe_route(Shard, Req) ->
    try route(Shard, Req, ?SYNC_TIMEOUT_MS) of
        _ -> ok
    catch
        Error:Reason ->
            ?SLOG(warning, #{
                msg => "bcast_release_leg_failed",
                shard => Shard,
                request => Req,
                exception => Error,
                reason => Reason
            })
    end.

%% Caller-side quota check (no shard-0 mailbox): the global counter
%% is read directly from the shared ETS row and the per-device checks fan
%% out to the shards in parallel.
check_quota(PK, DNs) ->
    GlobalMax = emqx_bcast_config:get(max_pending_deliveries),
    PerDeviceMax = emqx_bcast_config:get(max_pending_deliveries_per_device),
    check_quota_parallel(PK, DNs, #{global => GlobalMax, per_device => PerDeviceMax}).

%% Admission runs in the CALLER process, not through a coordinator:
%% the global pending counter is reserved atomically on the owner node
%% (update_counter with rollback on overshoot), then per-device checks
%% and reservations fan out to all shards in parallel. This removes the
%% shard-0 serialization that capped API acceptance at ~630 req/s (every
%% request used to take up to 9 sequential gen_server calls through shard
%% 0: 1 admit + 4 check + 4 reserve).
admit(PK, DNs) ->
    admit(PK, DNs, undefined).

admit(PK, DNs, Did) ->
    mark_admit_inflight(),
    try
        do_admit(PK, DNs, Did)
    after
        clear_admit_inflight()
    end.

do_admit(PK, DNs, Did) ->
    GlobalMax = emqx_bcast_config:get(max_pending_deliveries),
    PerDeviceMax = emqx_bcast_config:get(max_pending_deliveries_per_device),
    Len = length(DNs),
    case reserve_global(Len, GlobalMax) of
        ok ->
            Groups = group_devices(PK, DNs),
            Results = parallel_admit_devices(PK, Groups, PerDeviceMax, Did),
            %% Only a definite over-limit is an error. A leg whose shard is
            %% dormant, unreachable or timed out keeps the degrade-to-accept
            %% behaviour: its result is unknown, so it is neither rejected nor
            %% rolled back (the periodic stale-reservation sweep reclaims any
            %% reservation it may have made).
            Over = lists:append([Ds || {error, {over_limit, Ds}} <- Results]),
            case Over of
                [] ->
                    ok;
                _ ->
                    rollback_confirmed(PK, Groups, Results, Did),
                    release_global(Len),
                    {error, {quota_exceeded, Over}}
            end;
        {error, _} ->
            {error, {quota_exceeded, []}};
        {badrpc, _} ->
            %% Quota owner unreachable (startup/takeover): degrade to
            %% acceptance so the API request is not stuck waiting on the
            %% reserve_global RPC; the bounded intake queue provides the
            %% backpressure instead.
            ok
    end.

release_admit(PK, DNs) ->
    release_admit(PK, DNs, undefined).

release_admit(PK, DNs, Did) ->
    parallel_release_devices(PK, group_devices(PK, DNs), Did),
    ok.

%% Admission runs inside an API request, so its legs are bounded by the
%% framework's budget for that request (see emqx_bcast_utils:api_budget_ms/0):
%% a leg that outlives it would let the framework kill the callback after the
%% global reservation was taken, leaving that reservation to the 60s
%% stale-reservation sweep. 5s of hot-path budget is too long here.
admit_leg_timeout() ->
    emqx_bcast_utils:api_rpc_timeout_ms().

%% Atomic global reservation on the owner node (the quota table lives
%% there); emqx_rpc is used when the caller is on another node.
reserve_global(Len, GlobalMax) ->
    case owner_node() =:= node() of
        true ->
            reserve_global_local(Len, GlobalMax);
        false ->
            emqx_rpc:call(
                ?MODULE,
                owner_node(),
                ?MODULE,
                reserve_global_local,
                [Len, GlobalMax],
                admit_leg_timeout()
            )
    end.

release_global(Len) ->
    case owner_node() =:= node() of
        true ->
            quota_update_local(-Len),
            ok;
        false ->
            _ = emqx_rpc:call(
                ?MODULE, owner_node(), ?MODULE, release_global_local, [Len], ?SYNC_TIMEOUT_MS
            ),
            ok
    end.

%% Runs on the owner node (exported for emqx_rpc).
reserve_global_local(Len, GlobalMax) ->
    [NewGlobal, _] = ets:update_counter(?TAB_QUOTA_ETS, global, [{2, Len}, {4, 1}]),
    case exceeds_quota(NewGlobal, GlobalMax) of
        true ->
            release_global_local(Len),
            {error, quota_exceeded};
        false ->
            ok
    end.

%% Runs on the owner node (exported for emqx_rpc).
release_global_local(Len) ->
    quota_update_local(-Len),
    ok.

%% One atomic check-and-reserve call per shard: an active shard either
%% reserves every device of its subset or reports the over-limit ones, so two
%% concurrent requests can no longer both pass a stale check. A dormant or
%% unavailable shard keeps the degrade-to-accept behaviour (admission pressure
%% defers to the bounded intake queue), matching the old coordinator during
%% owner takeover: it answers {ok, 0} without reserving rather than rejecting.
parallel_admit_devices(PK, Groups, PerDeviceMax, Did) ->
    parallel_map(
        fun({Shard, Sub}) ->
            try route(Shard, {admit_devices, PK, Sub, PerDeviceMax, Did}, admit_leg_timeout()) of
                {badrpc, Reason} ->
                    log_admit_leg_unknown(PK, Shard, badrpc, Reason),
                    {error, unknown};
                Result ->
                    Result
            catch
                %% An unreachable or timed-out shard leaves its share of the
                %% per-device cap unenforced for this request, so the
                %% degradation has to be observable.
                Error:Reason ->
                    log_admit_leg_unknown(PK, Shard, Error, Reason),
                    {error, unknown}
            end
        end,
        Groups
    ).

log_admit_leg_unknown(PK, Shard, Error, Reason) ->
    ?SLOG(error, #{
        msg => "bcast_admit_devices_failed",
        product_key => PK,
        shard => Shard,
        exception => Error,
        reason => Reason
    }).

%% Drop the reserve rows of the legs that confirmed a reservation. Uses the
%% shard-local rollback (no global change) because the caller releases the
%% whole global reservation separately. Only a leg that reports having reserved
%% something is rolled back: a dormant shard answers {ok, 0} without reserving,
%% and a rollback sent to it could land after it activates and decrement a
%% reservation taken by a concurrent request. A failed or timed-out leg is
%% unknown, so it is left to the periodic stale-reservation sweep.
rollback_confirmed(PK, Groups, Results, Did) ->
    parallel_foreach(
        fun({Shard, Sub}) ->
            _ = route(Shard, {rollback_devices, PK, Sub, Did}, ?SYNC_TIMEOUT_MS)
        end,
        [Group || {Group, {ok, N}} <- lists:zip(Groups, Results), N > 0]
    ).

parallel_check_devices(PK, Groups, Max) ->
    lists:append(
        parallel_map(
            fun({Shard, Sub}) ->
                %% A timed-out / restarting shard surfaces as a local
                %% gen_server:call exit (parallel_map's catch turns it into
                %% {'EXIT', _}) or a remote emqx_rpc {badrpc, _}. Both must
                %% degrade to "no over-limit device" instead of leaking a
                %% non-list term into lists:append and crashing admit (the
                %% caller then blocks the full timeout and degrades quota to
                %% accept). Normalize here, mirroring the claim/ack legs.
                try route(Shard, {check_devices, PK, Sub, Max}, ?SYNC_TIMEOUT_MS) of
                    {error, not_active} -> [];
                    {badrpc, _} -> [];
                    Over when is_list(Over) -> Over;
                    _ -> []
                catch
                    Error:Reason ->
                        %% A failed probe must not look like "no device is
                        %% over its cap": log it, the per-device quota is
                        %% unenforced for this request.
                        ?SLOG(error, #{
                            msg => "bcast_check_devices_failed",
                            product_key => PK,
                            shard => Shard,
                            exception => Error,
                            reason => Reason
                        }),
                        []
                end
            end,
            Groups
        )
    ).

%% Per-device reservations/releases keep going through the shard
%% gen_servers (parallel): reserve rows are read-modify-write and must be
%% serialized with append_entry's reserve_dec on the same shard process.
parallel_release_devices(PK, Groups, Did) ->
    parallel_foreach(
        fun({Shard, Sub}) ->
            _ = route(Shard, {release_devices, PK, Sub, Did}, admit_leg_timeout()),
            ok
        end,
        Groups
    ).

device_deliveries(Key) ->
    route(shard_of(Key), {device_deliveries, Key}, ?SYNC_TIMEOUT_MS).

device_delivery_entries(Key) ->
    route(shard_of(Key), {device_delivery_entries, Key}, ?SYNC_TIMEOUT_MS).

pending_count() ->
    route(0, {pending_count}, ?SYNC_TIMEOUT_MS).

pending_count_for(Key) ->
    route(shard_of(Key), {pending_count_for, Key}, ?SYNC_TIMEOUT_MS).

delete_delivery(Did) ->
    %% The delivery row carries the device list; read it locally (mria
    %% replica) and dispatch the index removal to the device shards, then
    %% delete the rows on the delivery shard.
    case mnesia:dirty_read(?TAB_MSG_REC, Did) of
        [] ->
            {error, not_found};
        [#bcast_msg{product_key = PK, device_names = DNs, msg_id = MsgId}] ->
            %% Error-aware like the message-level cascade: the durable rows are
            %% only removed once every device shard confirmed the index entry
            %% is gone. Deleting them first would leave an index entry that no
            %% sweep can attribute (the delivery row it belongs to is what the
            %% orphan sweep matches on) and would count it as canceled while
            %% the device still gets claimed.
            case remove_delivery_index(group_entries([{PK, DN, Did} || DN <- DNs]), 1) of
                ok ->
                    route(did_shard_of(Did), {delete_delivery_rows, Did, MsgId}, ?SYNC_TIMEOUT_MS);
                {error, Failures} ->
                    {error, {index_remove_failed, Failures}}
            end
    end.

%% Drop one delivery's index entries and count them, retrying only the shards
%% that failed (removing an entry that is already gone is a no-op). Mirrors
%% reconcile_index_groups/2, which the management cascade uses.
remove_delivery_index(Groups, Attempt) ->
    case remove_batch_groups(Groups) of
        {ok, Removed, []} ->
            maybe_count_canceled(Removed),
            ok;
        {error, Removed, Failures} ->
            maybe_count_canceled(Removed),
            log_reconcile_failure(Attempt, Failures),
            case Attempt of
                1 -> remove_delivery_index([Group || {Group, _} <- Failures], 2);
                _ -> {error, [Shard || {{Shard, _Sub}, _Reason} <- Failures]}
            end
    end.

delete_message(ApiId) ->
    case mnesia:dirty_read(?TAB_MSG_API_ID, ApiId) of
        [] ->
            {error, not_found};
        [#bcast_message_api_id{msg_id = MsgId}] ->
            Deliveries = dirty_deliveries_of(MsgId),
            DeliveryIds = [D#bcast_msg.delivery_id || D <- Deliveries],
            ?SLOG(warning, #{
                msg => "bcast_message_delete_requested",
                api_msg_id => ApiId,
                msg_id => MsgId,
                deliveries => length(DeliveryIds),
                node => node()
            }),
            %% Cascade delete, chunked and driven from THIS process (the
            %% management request), not as one unbounded transaction inside
            %% shard 0. Content de-duplication means one message can be shared
            %% by an unbounded number of deliveries, and a single transaction
            %% over all of them would hold the shard's mailbox and the hot
            %% delivery rows for the whole sweep, then retry the entire
            %% batch 20 times on conflict.
            %%
            %% Each chunk commits its Mnesia rows AND its index/ledger effect
            %% together before the next chunk starts: the index entries of a
            %% chunk are removed and counted as soon as that chunk's rows are
            %% gone. A failure in a later chunk (or in the message-row delete)
            %% therefore leaves the earlier chunks fully accounted for, and a
            %% retry only has to finish the chunks whose rows are still there.
            %%
            %% The message/api rows are deleted LAST so the message stays
            %% readable while its deliveries are reclaimed (the delivering
            %% node reads the payload from bcast_message at send time). The
            %% remaining window - a delivery committed by an in-flight intake
            %% entry while the sweep runs - is closed by the re-enumeration
            %% below, and every entry admitted before the delete is refused at
            %% promotion by the delete-epoch check (see bump_delete_epoch/1).
            case bump_delete_epoch(MsgId) of
                ok ->
                    case delete_delivery_chunks(Deliveries) of
                        ok ->
                            case route(0, {delete_message_meta_rows, ApiId}, ?SYNC_TIMEOUT_MS) of
                                ok ->
                                    delete_message_stragglers(MsgId);
                                {error, _} = Error ->
                                    Error
                            end;
                        {error, _} = Error ->
                            Error
                    end;
                {error, _} = Error ->
                    Error
            end
    end.

%% Bump this content hash's delete epoch on every core BEFORE any row is
%% removed, so every entry admitted earlier is dropped at promotion and the
%% delete cannot be undone. An unreachable core aborts the delete (an entry
%% parked there could otherwise re-create the message after the delete
%% returned success); see emqx_bcast:bump_msg_epoch_everywhere/1 for the
%% accepted trade-off when the fan-out succeeds but a later step fails. A
%% message row that is already gone - a previous attempt got past the row
%% deletes - has nothing left to resurrect, so the bump is skipped and the
%% sweep resumes.
bump_delete_epoch(MsgId) ->
    case mnesia:dirty_read(?TAB_MSG, MsgId) of
        [#bcast_message{content_hash = Hash}] ->
            case emqx_bcast:bump_msg_epoch_everywhere(Hash) of
                ok ->
                    ok;
                {error, Reason} = Error ->
                    ?SLOG(error, #{
                        msg => "bcast_delete_epoch_bump_failed",
                        msg_id => MsgId,
                        reason => Reason
                    }),
                    Error
            end;
        [] ->
            ok
    end.

%% Delete the per-delivery rows in bounded chunks, one shard call per chunk,
%% reconciling that chunk's index entries right after its rows are gone. The
%% operation is resumable (the remaining rows are still discoverable by
%% dirty_deliveries_of/1) and reconciled on a best-effort basis: a chunk whose
%% index removal keeps failing is logged and left to the orphan sweep, so the
%% canceled counter can undercount in that rare case rather than block the
%% delete.
delete_delivery_chunks([]) ->
    ok;
delete_delivery_chunks(Deliveries) ->
    {Chunk, Rest} = lists:split(min(mgmt_delete_chunk(), length(Deliveries)), Deliveries),
    DeliveryIds = [D#bcast_msg.delivery_id || D <- Chunk],
    case delete_rows_idempotent(DeliveryIds) of
        ok ->
            reconcile_chunk_index(Chunk),
            delete_delivery_chunks(Rest);
        {error, _} = Error ->
            Error
    end.

%% Deleting already-deleted rows is a no-op, so an uncertain or failed leg can
%% simply be issued again: a timeout may mean the commit landed and only the
%% reply was lost.
delete_rows_idempotent(DeliveryIds) ->
    case try_delete_rows(DeliveryIds) of
        ok ->
            ok;
        First ->
            ?SLOG(warning, #{
                msg => "bcast_delete_rows_retry",
                chunk_size => length(DeliveryIds),
                result => First
            }),
            try_delete_rows(DeliveryIds)
    end.

try_delete_rows(DeliveryIds) ->
    try route(0, {delete_delivery_rows, DeliveryIds}, ?SYNC_TIMEOUT_MS) of
        ok -> ok;
        {error, _} = Error -> Error
    catch
        Error:Reason -> {error, {Error, Reason}}
    end.

%% Drop this chunk's index entries and count them. Every round counts what it
%% removed, including a round that also failed, and only the shards that failed
%% are re-issued. One retry, then the failure is logged and left to the periodic
%% orphan sweep.
reconcile_chunk_index(Chunk) ->
    reconcile_index_groups(group_entries(delivery_index_entries(Chunk)), 1).

reconcile_index_groups(Groups, Attempt) ->
    case remove_batch_groups(Groups) of
        {ok, Removed, []} ->
            maybe_count_canceled(Removed),
            ok;
        {error, Removed, Failures} ->
            maybe_count_canceled(Removed),
            log_reconcile_failure(Attempt, Failures),
            case Attempt of
                1 -> reconcile_index_groups([Group || {Group, _} <- Failures], 2);
                _ -> ok
            end
    end.

log_reconcile_failure(1, Failures) ->
    ?SLOG(warning, #{
        msg => "bcast_delete_index_remove_retry",
        failures => [{Shard, Reason} || {{Shard, _Sub}, Reason} <- Failures]
    });
log_reconcile_failure(_, Failures) ->
    ?SLOG(error, #{
        msg => "bcast_delete_index_remove_failed",
        failures => [{Shard, Reason} || {{Shard, _Sub}, Reason} <- Failures],
        note => "left to the orphan sweep; canceled may undercount"
    }).

%% Chunk size of the management cascade delete. Overridable so tests can
%% exercise the multi-chunk path without creating hundreds of deliveries.
mgmt_delete_chunk() ->
    application:get_env(emqx_bcast, mgmt_delete_chunk, ?MGMT_DELETE_CHUNK).

dirty_deliveries_of(MsgId) ->
    mnesia:dirty_match_object(?TAB_MSG_REC, #bcast_msg{msg_id = MsgId, _ = '_'}).

delivery_index_entries(Deliveries) ->
    [
        {D#bcast_msg.product_key, DN, D#bcast_msg.delivery_id}
     || D <- Deliveries,
        DN <- D#bcast_msg.device_names
    ].

%% Bounded window close: after the message row is deleted no further delivery
%% for it can commit, so one re-enumeration drains the enumerate/delete gap.
%% Its own failure is propagated: the rows survived, so dropping their index
%% entries here would hide the failure behind a successful delete.
delete_message_stragglers(MsgId) ->
    case dirty_deliveries_of(MsgId) of
        [] ->
            ok;
        Deliveries ->
            %% Same per-chunk accounting as the main sweep: a failure here
            %% leaves the already-deleted chunks reconciled and the rest
            %% discoverable.
            delete_delivery_chunks(Deliveries)
    end.

%% Run cleanup coordination in the CALLER (cleanup gen_server),
%% not inside shard 0's handle_call (which blocked that shard's
%% claim/ack/append for the whole scan + per-delivery transactions).
cleanup_expired() ->
    Now = emqx_bcast_utils:now_sec(),
    %% Projection-only scan: match spec returns just the keys we need
    %% (delivery_id, msg_id, product_key, device_names) instead of the full
    %% ~47KB bcast_msg row per expired delivery.
    Expired = scan_expired_deliveries(Now),
    case length(Expired) of
        0 ->
            ok;
        ExpiredCount ->
            ?SLOG(warning, #{
                msg => "bcast_expired_deliveries_reclaimed",
                count => ExpiredCount,
                now => Now,
                node => node()
            })
    end,
    %% Messages have no shard state: delete directly in the caller.
    cleanup_expired_messages_local(Now),
    %% Index removal routes per shard in parallel (remove_batch/1).
    dispatch_expired_index(Expired),
    %% Batched mnesia deletes: one transaction per chunk instead of one
    %% per expired delivery.
    delete_expired_deliveries_batched(Expired),
    %% Fallback: reclaim counter rows that reached zero but linger because
    %% the ack path deletes them dirty (node-local). Runs on every core.
    cleanup_completed_deliveries_everywhere(),
    %% Every shard runs its own orphan scan and stale-reservation cleanup.
    lists:foreach(
        fun(Shard) -> route(Shard, {cleanup_local}, ?SYNC_TIMEOUT_MS) end,
        lists:seq(0, ?SHARD_COUNT - 1)
    ),
    ok.

%% Synchronous creates run entirely in the CALLER process - the quota
%% check, the mnesia transaction and the per-shard append fan-out need no
%% shard-0 mailbox (mirrors admit/2). They used to be shard-0 handle_call
%% handlers that blocked that shard's claim/ack/append for the whole
%% transaction + sequential sibling fan-out. Test/legacy-only path in
%% production (BatchPub QoS1 goes through the async intake + promoter).
%% Declared semantic change - the old shard-0 handlers returned
%% {error, not_active} while dormant (owner takeover); the caller-side
%% version commits the mnesia rows regardless of activation state (the
%% per-shard index append is rebuilt at takeover if it races one). This is
%% acceptable for a test/legacy path, but is an intentional, documented
%% divergence from the old not_active rejection.
create_sync(Entry, Quota) ->
    PK = maps:get(product_key, Entry),
    DNs = maps:get(devices, Entry),
    case check_quota_parallel(PK, DNs, Quota) of
        ok ->
            case mnesia:transaction(fun() -> emqx_bcast_storage:promote_entry_tx(Entry) end, 20) of
                {atomic, {ok, ApiId, Delivery}} ->
                    Did = maps:get(delivery_id, Entry),
                    %% Surface an append failure instead of swallowing it
                    %% (the mnesia rows are already committed; a failed index
                    %% append used to be silently rebuilt only at takeover).
                    case append_batch([{PK, DN, Did} || DN <- DNs]) of
                        ok ->
                            {ok, ApiId, Delivery};
                        {error, Reason} ->
                            ?SLOG(error, #{
                                msg => "bcast_create_sync_index_append_failed",
                                delivery_id => Did,
                                reason => Reason
                            }),
                            {error, {index_append_failed, Reason}}
                    end;
                {atomic, {error, _} = Error} ->
                    Error;
                {aborted, Reason} ->
                    {error, Reason}
            end;
        {error, _} = Error ->
            Error
    end.

create_delivery(Did, MsgId, PK, Tpl, DNs, Target) ->
    Now = emqx_bcast_utils:now_sec(),
    TTL = emqx_bcast_utils:ttl(),
    Delivery = #bcast_msg{
        delivery_id = Did,
        msg_id = MsgId,
        product_key = PK,
        topic_template = Tpl,
        target_ack_count = Target,
        counter = 0,
        device_names = DNs,
        created_at = Now,
        expires_at = Now + TTL
    },
    case
        mnesia:transaction(
            fun() ->
                case mnesia:wread({?TAB_MSG_REC, Did}) of
                    [#bcast_msg{}] ->
                        {error, already_exists};
                    [] ->
                        mnesia:write(Delivery)
                end
            end,
            20
        )
    of
        {atomic, ok} ->
            %% Surface an append failure instead of swallowing it.
            case append_batch([{PK, DN, Did} || DN <- DNs]) of
                ok ->
                    {ok, Delivery};
                {error, Reason} ->
                    ?SLOG(error, #{
                        msg => "bcast_create_delivery_index_append_failed",
                        delivery_id => Did,
                        reason => Reason
                    }),
                    {error, {index_append_failed, Reason}}
            end;
        {atomic, {error, _} = Error} ->
            Error;
        {aborted, Reason} ->
            {error, Reason}
    end.

%% Caller-side quota check shared by check_quota/2 and create_sync/2.
%% The global pending counter is read from the OWNER node (the shared
%% ETS row lives there); a caller on any other node must not read its own
%% (missing) table.
check_quota_parallel(PK, DNs, Quota) ->
    GlobalMax = maps:get(global, Quota, infinity),
    PerDeviceMax = maps:get(per_device, Quota, infinity),
    GlobalCount = global_pending_count(),
    case exceeds_quota(GlobalCount + length(DNs), GlobalMax) of
        true ->
            {error, {quota_exceeded, []}};
        false ->
            Over = parallel_check_devices(PK, group_devices(PK, DNs), PerDeviceMax),
            case Over of
                [] -> ok;
                _ -> {error, {quota_exceeded, Over}}
            end
    end.

%% Global pending count from the quota owner node (the ETS row lives
%% there). Runs on the owner node (exported for emqx_rpc).
%% Residual: a failed RPC returns {badrpc,_}, which would otherwise
%% badarith the exceeds_quota comparison - degrade to 0 (admission then
%% falls back to the bounded queue) and log.
global_pending_count() ->
    case owner_node() =:= node() of
        true ->
            pending_count_local();
        false ->
            case
                emqx_rpc:call(
                    ?MODULE, owner_node(), ?MODULE, pending_count_local, [], ?SYNC_TIMEOUT_MS
                )
            of
                N when is_integer(N) ->
                    N;
                {badrpc, Reason} ->
                    ?SLOG(error, #{
                        msg => "bcast_global_pending_rpc_failed",
                        reason => Reason
                    }),
                    0
            end
    end.

rebuild_index() ->
    route(0, {rebuild_index}, ?SYNC_TIMEOUT_MS).

reset() ->
    %% Test/maintenance reset: every dropped pending entry is an
    %% unconfirmed logical delivery, so it is counted into canceled to keep
    %% the delivery ledger identity closed across the reset.
    Results = [
        try
            route(Shard, {reset_local}, ?SYNC_TIMEOUT_MS)
        catch
            _:_ -> {ok, 0}
        end
     || Shard <- lists:seq(0, ?SHARD_COUNT - 1)
    ],
    maybe_count_canceled(lists:sum([Dropped || {ok, Dropped} <- Results])),
    ok.

%% Sum of the queued/inflight gauges over the shards this node owns
%% (index_owner processes exist only on core nodes; each core runs all
%% ?SHARD_COUNT processes but only its shard_owner subset is active).
%% Replicants and dormant shards contribute {0, 0}, so a cluster sum()
%% over the metrics endpoint stays correct. The per-shard calls run
%% concurrently: a sequential fold with a per-shard sync timeout could
%% take ?SHARD_COUNT * timeout worst case and outlive the /metrics API
%% timeout when one shard's mailbox is congested.
-spec gauge_sample() -> {non_neg_integer(), non_neg_integer()}.
gauge_sample() ->
    Shards = [
        Shard
     || Shard <- lists:seq(0, ?SHARD_COUNT - 1),
        shard_owner(Shard) =:= node()
    ],
    %% All requests in flight concurrently; waiting them out in order
    %% bounds the total latency by one timeout instead of one per shard.
    ReqIds = [gen_server:send_request(shard_name(Shard), {sample_local}) || Shard <- Shards],
    lists:foldl(
        fun(ReqId, {QueuedAcc, InflightAcc}) ->
            case gen_server:wait_response(ReqId, ?SYNC_TIMEOUT_MS) of
                {reply, {Queued, Inflight}} ->
                    {QueuedAcc + Queued, InflightAcc + Inflight};
                _ ->
                    {QueuedAcc, InflightAcc}
            end
        end,
        {0, 0},
        ReqIds
    ).

route(Shard, Req, Timeout) ->
    call_shard_on(shard_owner(Shard), Shard, Req, Timeout).

call_shard_on(Target, Shard, Req, Timeout) ->
    case Target =:= node() of
        true ->
            local_handle(Shard, Req, Timeout);
        false ->
            emqx_rpc:call(?MODULE, Target, ?MODULE, local_handle, [Shard, Req, Timeout], Timeout)
    end.

local_handle(Shard, Req, Timeout) ->
    gen_server:call(shard_name(Shard), Req, Timeout).

%%--------------------------------------------------------------------
%% gen_server callbacks
%%--------------------------------------------------------------------

handle_call({quota_sync_state, Nodes}, _From, State = #{shard := 0, quota_last_synced := Last}) ->
    Reply =
        case Nodes =:= quota_nodes() andalso inflight_count() =:= 0 of
            true -> {ok, Last + local_quota_base(Nodes)};
            false -> busy
        end,
    {reply, Reply, State};
handle_call({append_batch, Entries}, _From, State = #{active := true}) ->
    try
        {State2, Delta} = fold_append(Entries, State),
        quota_update(Delta),
        {reply, ok, State2}
    catch
        Error:Reason:Stacktrace ->
            ?SLOG(error, #{
                msg => "bcast_index_owner_op_failed",
                exception => Error,
                reason => Reason,
                stacktrace => Stacktrace
            }),
            {reply, {error, append_failed}, State}
    end;
handle_call({remove_batch, Entries}, _From, State = #{active := true}) ->
    try
        {State2, Delta} = lists:foldl(
            fun({PK, DN, Did}, {St, D}) ->
                {St2, D2} = remove_entry(St, {PK, DN}, Did),
                {St2, D + D2}
            end,
            {State, 0},
            Entries
        ),
        quota_update(Delta),
        {reply, {ok, -Delta}, drop_pending_delivery_acks(Entries, State2)}
    catch
        Error:Reason:Stacktrace ->
            ?SLOG(error, #{
                msg => "bcast_index_owner_op_failed",
                exception => Error,
                reason => Reason,
                stacktrace => Stacktrace
            }),
            {reply, {error, {Error, Reason}}, State}
    end;
handle_call({claim, Entries, Origin}, _From, State = #{active := true}) ->
    {Results, State2} = lists:mapfoldl(
        fun(E, St) ->
            {R, St2} = claim_one(E, St),
            {{maps:get(clientid, E), R}, St2}
        end,
        State,
        Entries
    ),
    State3 = lists:foldl(
        fun
            ({{ClientId, {ok, _}}, E}, St) ->
                Key = {maps:get(product_key, E), ClientId},
                St#{holders => maps:put(Key, Origin, maps:get(holders, St))};
            (_, St) ->
                St
        end,
        State2,
        lists:zip(Results, Entries)
    ),
    {reply, Results, State3};
handle_call({ack_index, Acks}, _From, State = #{active := true}) ->
    try
        {Results, {State2, Delta, DeliveryAcks}} = lists:mapfoldl(
            fun(Ack, {St, D, Pairs}) ->
                {R, St2, D2, Pair} = ack_one_index(Ack, St),
                {R, {St2, D + D2, add_delivery_ack_pair(Pair, Pairs)}}
            end,
            {State, 0, []},
            Acks
        ),
        quota_update(Delta),
        State3 = route_delivery_acks(maps:get(shard, State2), DeliveryAcks, State2),
        {reply, Results, State3}
    catch
        Error:Reason:Stacktrace ->
            ?SLOG(error, #{
                msg => "bcast_index_owner_op_failed",
                exception => Error,
                reason => Reason,
                stacktrace => Stacktrace
            }),
            {reply, {error, {Error, Reason}}, State}
    end;
handle_call({release_claim, PK, DN, Did}, _From, State = #{active := true}) ->
    {reply, ok, release_claim_local(PK, DN, Did, State)};
handle_call({release_client_claims, PK, DN, Tag}, _From, State = #{active := true}) ->
    {reply, ok, release_client_claims_local(PK, DN, Tag, State)};
handle_call({release_client_claims_batch, Entries}, _From, State = #{active := true}) ->
    %% Batched tag release with a synchronous reply: used by release-then-
    %% restage recovery paths that must not race a new claim round against
    %% a still-inflight release cast.
    State2 = lists:foldl(
        fun({PK, DN, Tag}, St) -> release_client_claims_local(PK, DN, Tag, St) end,
        State,
        Entries
    ),
    {reply, ok, State2};
handle_call({admit, PK, DNs}, _From, State = #{active := true}) ->
    mark_admit_inflight(),
    {Reply, State2} =
        try
            safe_state(fun() -> admit_local(PK, DNs, State) end, State)
        after
            clear_admit_inflight()
        end,
    {reply, Reply, State2};
handle_call({release_admit, PK, DNs}, _From, State = #{active := true}) ->
    {Reply, State2} = safe_state(fun() -> {ok, dispatch_release(PK, DNs, State)} end, State),
    {reply, Reply, State2};
handle_call({admit_devices, PK, DNs, Max}, From, State) ->
    handle_call({admit_devices, PK, DNs, Max, undefined}, From, State);
handle_call({rollback_devices, PK, DNs}, From, State) ->
    handle_call({rollback_devices, PK, DNs, undefined}, From, State);
handle_call({release_devices, PK, DNs}, From, State) ->
    handle_call({release_devices, PK, DNs, undefined}, From, State);
handle_call({admit_devices, PK, DNs, Max, Did}, _From, State = #{active := true}) ->
    case check_devices_local(PK, DNs, Max, State) of
        [] ->
            State2 = reserve_devices(PK, DNs, Did, State),
            {reply, {ok, length(DNs)}, State2};
        Over ->
            {reply, {error, {over_limit, Over}}, State}
    end;
handle_call({rollback_devices, PK, DNs, Did}, _From, State = #{active := true}) ->
    {State2, Released} = release_devices(PK, DNs, Did, State),
    quota_local_update({3, -Released}),
    {reply, ok, State2};
handle_call({check_devices, PK, DNs, Max}, _From, State = #{active := true}) ->
    {reply, check_devices_local(PK, DNs, Max, State), State};
handle_call({reserve_devices, PK, DNs}, _From, State = #{active := true}) ->
    {reply, ok, reserve_devices(PK, DNs, undefined, State)};
handle_call({release_devices, PK, DNs, Did}, _From, State = #{active := true}) ->
    {State2, Delta} = release_devices(PK, DNs, Did, State),
    quota_update(-Delta),
    {reply, ok, State2};
handle_call({device_deliveries, Key}, _From, State = #{active := true}) ->
    {reply, device_deliveries_local(Key, State), State};
handle_call({device_delivery_entries, Key}, _From, State = #{active := true}) ->
    {reply, device_delivery_entries_local(Key, State), State};
handle_call({pending_count}, _From, State = #{active := true}) ->
    %% Owner node: the authoritative row is updated directly on the hot path
    %% (quota_update/1 owner branch), so this is exact. Remote nodes that
    %% route here read the reconcile-updated row (<=1s lag, management only).
    {reply, pending_count_local(), State};
handle_call({pending_count_for, Key}, _From, State = #{active := true}) ->
    {reply, pending_count_for_local(Key, State), State};
handle_call({delete_delivery_rows, Did, MsgId}, _From, State = #{active := true}) ->
    {reply, safe(fun() -> delete_delivery_rows_local(Did, MsgId) end), State};
handle_call({delete_delivery_rows, DeliveryIds}, _From, State = #{active := true}) ->
    {reply, safe(fun() -> delete_delivery_rows_local(DeliveryIds) end), State};
handle_call({delete_message_meta_rows, ApiId}, _From, State = #{active := true}) ->
    {reply, safe(fun() -> delete_message_meta_rows_local(ApiId) end), State};
handle_call({cleanup_local}, _From, State = #{active := true}) ->
    State1 = cleanup_stale_reservations(
        reclaim_down_holders(cleanup_orphan_index_local(State))
    ),
    Progress = maps:filter(
        fun(Did, _) -> local_delivery_exists(Did) =/= false end,
        maps:get(delivery_ack_progress, State1, #{})
    ),
    {reply, ok, start_delivery_ack_flush(State1#{delivery_ack_progress => Progress}, all)};
handle_call({flush_delivery_acks}, _From, State = #{active := true}) ->
    {reply, ok, flush_delivery_acks(State)};
handle_call({rebuild_index}, From, State = #{active := true}) ->
    %% A manual rebuild used to run inside this call, so its caller could
    %% rebuild and then look at the result. Keep that contract - answer when the
    %% drive that covers this request reports - but start (or join) the drive in
    %% the coordinator, so this process is not the one doing the work.
    {_Tag, State1} = start_drive(force, State),
    {noreply, add_drive_waiter(From, State1)};
handle_call({activate}, _From, State) ->
    %% No-arg fallback (self-scan): kept for callers that cannot get the
    %% shared projection from the activation leader.
    activate_with_quota(scan_sorted_deliveries_projection(), normal, State);
handle_call({activate, Proj}, _From, State) ->
    %% The activation leader scans + sorts bcast_msg once and hands
    %% every shard the same sorted projection.
    activate_with_quota(Proj, normal, State);
handle_call({activate, Proj, Mode}, _From, State) ->
    activate_with_quota(Proj, Mode, State);
handle_call({shard_status}, _From, State = #{active := Active}) ->
    Pending = total_pending(State),
    Reserves = total_reserves(State),
    Active andalso reconcile_shard_quota(Pending + Reserves, normal),
    {reply, {Active, Pending, Reserves}, State};
handle_call({drive_count}, _From, State) ->
    Count = total_pending(State) + total_reserves(State),
    reconcile_shard_quota(Count, normal),
    {reply, Count, State};
handle_call({reset_local}, _From, State = #{shard := 0}) ->
    %% Only the quota owner's shard 0 resets the global counter (the table
    %% lives there); a peer core's shard 0 must not clobber it.
    case is_owner() of
        true ->
            _ = ets:update_counter(?TAB_QUOTA_ETS, epoch, 1, {epoch, 0}),
            true = ets:insert(?TAB_QUOTA_ETS, new_quota_row());
        false ->
            ok
    end,
    %% Every node resets its own local quota shadow and reconcile baseline,
    %% so a reset (which drops all pending) does not leave stale cumulative
    %% deltas that later reconcile ticks would re-ship to the zeroed owner row.
    true = ets:match_delete(?TAB_QUOTA_LOCAL, {'_', '_', '_'}),
    State1 = reset_state(State#{quota_last_synced => 0, quota_recount_pid => undefined}),
    {reply, {ok, total_pending(State)}, schedule_quota_recount(?QUOTA_RECOUNT_MS, State1)};
handle_call({reset_local}, _From, State = #{shard := Shard}) ->
    true = ets:delete(?TAB_QUOTA_LOCAL, Shard),
    {reply, {ok, total_pending(State)}, reset_state(State)};
handle_call({sample_local}, _From, State) ->
    {reply, sample_state(State), State};
%% Dormant (not yet the owner, or takeover in progress): fail calls so
%% callers retry; reads degrade to empty so management stays responsive.
handle_call({admit, _PK, _DNs}, _From, State) ->
    {reply, ok, State};
handle_call({admit_devices, _PK, _DNs, _Max, _Did}, _From, State) ->
    %% Dormant shard: accept without reserving, as the old check/reserve pair
    %% did (a dormant shard has nothing to enforce).
    {reply, {ok, 0}, State};
handle_call({rollback_devices, _PK, _DNs, _Did}, _From, State) ->
    {reply, ok, State};
handle_call({pending_count}, _From, State) ->
    {reply, 0, State};
handle_call({pending_count_for, _Key}, _From, State) ->
    {reply, 0, State};
handle_call({device_deliveries, _Key}, _From, State) ->
    {reply, {ok, []}, State};
handle_call({device_delivery_entries, _Key}, _From, State) ->
    {reply, {ok, []}, State};
handle_call(_Req, _From, State) ->
    {reply, {error, not_active}, State}.

handle_cast({delivery_acks, Source, Pairs}, State = #{active := true}) ->
    {noreply, add_delivery_acks(Source, Pairs, State)};
%% Compatibility with a device shard running the previous build: the ACK
%% still reaches the durable union, but there is no source to confirm back.
handle_cast({delivery_acks, Pairs}, State = #{active := true}) when is_list(Pairs) ->
    {noreply, add_delivery_acks(undefined, Pairs, State)};
%% A dormant shard filters durable ACK evidence on its targeted activation, so
%% a confirmation drops no index entry that the rebuild would not also exclude.
handle_cast({delivery_acks_durable, Did, PK, DNs}, State = #{active := true}) ->
    {noreply, confirm_delivery_acks(Did, PK, DNs, State)};
handle_cast({delivery_acks_durable, Did, Pairs}, State = #{active := true}) ->
    PK =
        case Pairs of
            [{Did, ProductKey, _} | _] -> ProductKey;
            _ -> undefined
        end,
    DNs = [DN || Pair <- Pairs, DN <- [ack_pair_dn(Did, Pair)], DN =/= undefined],
    {noreply, confirm_delivery_acks(Did, PK, DNs, State)};
handle_cast({forget_delivery_acks, Did}, State) ->
    {noreply, forget_delivery_acks(Did, State)};
handle_cast({release_batch, Releases}, State = #{active := true}) ->
    %% Batched async release (one cast per shard instead of one per
    %% release): idempotent per entry, claim lease is the backstop.
    State2 = lists:foldl(
        fun(Entry, St) ->
            case normalize_release(Entry) of
                {claim, PK, DN, Did} ->
                    release_claim_local(PK, DN, Did, St);
                {tag, PK, DN, Tag} ->
                    release_client_claims_local(PK, DN, Tag, St);
                Other ->
                    ?SLOG(warning, #{
                        msg => "bcast_release_batch_unknown_entry", entry => Other
                    }),
                    St
            end
        end,
        State,
        Releases
    ),
    {noreply, State2};
handle_cast({activate_shard, Shard}, State = #{active := true, shard := 0}) when
    Shard =/= 0
->
    %% A dormant partition asked for a targeted re-activation of its own slice
    %% (e.g. after a crash restart). Only the activation leader scans and hands
    %% out the projection, and it does that in a drive coordinator - the request
    %% starts a targeted pass that loads this partition and nothing else, so the
    %% scan does not run in this process and the authoritative quota row is not
    %% re-based. Repeats coalesce into the drive already in flight.
    %% The peer is up (or coming up) and asking for its own partition, so it is
    %% no longer a peer to skip: forget the backoff entry and let this drive
    %% probe it again.
    State1 = forget_bad_peer(Shard, State),
    {noreply,
        case is_owner() of
            true -> start_and_keep(targeted, #{target => Shard}, State1);
            false -> State1
        end};
handle_cast({activate_shard, _Shard}, State) ->
    {noreply, State};
handle_cast(_Msg, State) ->
    {noreply, State}.

%% A peer that has not been upgraded yet still sends the nested shape.
normalize_release({claim, {PK, DN, Did}}) -> {claim, PK, DN, Did};
normalize_release({tag, {PK, DN, Tag}}) -> {tag, PK, DN, Tag};
normalize_release(Other) -> Other.

handle_info(maybe_activate, State = #{active := false, shard := 0}) ->
    %% The poll must survive this branch even though nothing is armed here:
    %% start_drive_now/3 re-arms on the owner poll when this node is not (or
    %% not yet) the quota owner, and a drive that starts re-arms from its own
    %% epilogue. Arming a second timer here would stack one activation poll per
    %% pass on top of it, and identical timers that each arm the next one
    %% multiply the poll rate instead of sustaining it.
    {noreply, drive_and_apply(ensure, remember_owner_set(State))};
handle_info({drive_result, Pid, Result}, State = #{shard := 0}) ->
    %% The coordinator reports once and exits. Only the drive this shard is
    %% waiting for is applied, and only while this shard still owns partition 0:
    %% a partition that lost ownership mid-drive must not be re-activated by a
    %% result that was collected before it.
    case drive_flight(Pid, State) of
        {ok, Flight} ->
            State1 = drop_drive_flight(State),
            State2 =
                case is_owner() of
                    true ->
                        apply_drive_result(maps:get(mode, Flight), Flight, Result, State1);
                    false ->
                        ?SLOG(warning, #{
                            msg => "bcast_index_drive_abandoned",
                            node => node(),
                            shard => 0,
                            reason => lost_partition
                        }),
                        State1
                end,
            {noreply, reply_drive_waiters(State2)};
        error ->
            {noreply, State}
    end;
handle_info({delivery_ack_flush_done, Pid, Results}, State) ->
    case maps:get(delivery_ack_worker, State, undefined) of
        #{pid := Pid, ref := Ref} ->
            _ = erlang:demonitor(Ref, [flush]),
            State1 = apply_delivery_ack_results(
                Results, State#{delivery_ack_worker => undefined}
            ),
            {noreply, schedule_delivery_ack_flushes(State1)};
        _ ->
            {noreply, State}
    end;
handle_info(
    {'DOWN', Ref, process, Pid, Reason},
    State = #{delivery_ack_worker := #{pid := Pid, ref := Ref, dids := Dids}}
) ->
    State1 = delivery_ack_worker_exited(Dids, Reason, State#{delivery_ack_worker => undefined}),
    {noreply, schedule_delivery_ack_flushes(State1)};
handle_info({pending_acks_checked, Pid, Results}, State = #{pending_ack_check := {Pid, Ref}}) ->
    _ = erlang:demonitor(Ref, [flush]),
    State1 = apply_pending_ack_check(Results, State#{pending_ack_check => undefined}),
    {noreply, reschedule_pending_ack_retry(State1)};
handle_info({'DOWN', Ref, process, Pid, _Reason}, State = #{pending_ack_check := {Pid, Ref}}) ->
    {noreply, reschedule_pending_ack_retry(State#{pending_ack_check => undefined})};
handle_info({'DOWN', Ref, process, Pid, _Reason}, State = #{quota_recount_monitor := Ref}) ->
    handle_info({quota_recount_done, Pid, unavailable}, State);
handle_info({'DOWN', Ref, process, Pid, Reason}, State = #{shard := 0}) ->
    %% A coordinator that exited without reporting (it crashed, or it was
    %% killed) is a failed pass. The result arrives before this monitor message
    %% whenever it exists, so a drive still in flight here is one that never
    %% reported.
    case drive_flight(Pid, State) of
        {ok, Flight = #{ref := Ref, mode := Mode}} ->
            State1 =
                apply_drive_result(
                    Mode,
                    Flight,
                    #{error => {exit, Reason, []}},
                    drop_drive_flight(State)
                ),
            {noreply, reply_drive_waiters(State1)};
        _ ->
            {noreply, State}
    end;
handle_info(maybe_activate, State = #{active := false, shard := Shard}) when
    Shard =/= 0
->
    case shard_owner(Shard) =:= node() of
        true ->
            %% This node owns the partition but the shard is dormant
            %% (crash restart): ask the activation leader for a targeted
            %% rebuild of this shard's partition only.
            request_partition_activation(Shard);
        false ->
            ok
    end,
    erlang:send_after(?ACTIVATE_POLL_MS, self(), maybe_activate),
    {noreply, State};
handle_info(maybe_activate, State) ->
    %% An active shard must give up its partition once it is no longer the
    %% owner. Ownership is derived from the live core set (shard_owner/1), so
    %% a core joining or leaving remaps most shards; without this check the
    %% former owner keeps an active shard whose index stops being updated and
    %% is never reclaimed, and when ownership comes back - another core
    %% leaving, or a partition healing - that stale index serves live traffic
    %% again: entries appended while it was not the owner are missing, and
    %% acknowledgements it already applied are counted a second time, which
    %% decrements the remaining-ack count twice and can complete a delivery
    %% while never-acked devices no longer hold an entry.
    Shard = maps:get(shard, State),
    %% Only the activation leader tracks the set of ready cores: it is the only
    %% shard that drives, and a change of that set is what moves partitions
    %% between cores.
    OwnersChanged = Shard =:= 0 andalso owners_changed(State),
    State0 =
        case Shard of
            0 -> remember_owner_set(State);
            _ -> State
        end,
    case shard_owner(Shard) =:= node() of
        true ->
            case
                OwnersChanged orelse
                    (Shard =:= 0 andalso maps:get(activation_pending, State0, false))
            of
                true ->
                    %% Either the last drive left activation work this node can
                    %% still do, or the set of ready cores changed. A partition
                    %% that changed hands is dormant on its new owner until a
                    %% drive loads it; it also asks for itself on its own poll,
                    %% but that ask is a fire-and-forget cast that a full
                    %% distribution buffer can drop, and it is answered by the
                    %% leader's partition 0 - which is exactly the partition
                    %% this branch runs in. The leader noticing the change makes
                    %% the rebuild happen without depending on either.
                    ?SLOG(warning, #{
                        msg => "bcast_index_ownership_changed",
                        node => node(),
                        owners => lists:sort(emqx_bcast:core_nodes()),
                        redrive => true
                    }),
                    {noreply, drive_and_apply(ensure, State0)};
                false ->
                    erlang:send_after(?ACTIVATE_POLL_MS, self(), maybe_activate),
                    {noreply, State0}
            end;
        false ->
            Owner = shard_owner(Shard),
            ?SLOG(warning, #{
                msg => "bcast_index_owner_deactivated",
                node => node(),
                shard => Shard,
                owner => Owner
            }),
            %% Dropping the heap index is safe: it is a projection of the
            %% committed rows, and the next activation rebuilds it. Only
            %% uncommitted admission reservations are lost, and the periodic
            %% quota recount reclaims those. Re-arm the poll: the dormant
            %% clauses above re-activate this shard if the node becomes the
            %% owner again.
            erlang:send_after(?ACTIVATE_POLL_MS, self(), maybe_activate),
            State1 = flush_delivery_acks(State),
            {noreply, (drop_activation_mark(reset_state(State1)))#{active => false}}
    end;
handle_info(quota_sync, State = #{shard := 0, quota_last_synced := Last, quota_epoch := Epoch}) ->
    %% Ship this node's local quota delta increment to the owner, then re-arm.
    {NewLast, NewEpoch} = quota_sync(Last, Epoch),
    erlang:send_after(?QUOTA_SYNC_MS, self(), quota_sync),
    {noreply, State#{quota_last_synced => NewLast, quota_epoch => NewEpoch}};
handle_info({timeout, Ref, quota_recount}, State = #{quota_recount_ref := Ref}) ->
    handle_info(quota_recount, State#{quota_recount_ref => undefined});
handle_info(quota_recount, State = #{shard := 0, quota_recount_running := Running}) ->
    %% Run the recount in a throwaway process: the probes are synchronous
    %% gen_server calls that can queue behind a busy shard's mailbox, and
    %% shard 0 must not stall its own claim/ack partition for them. At most
    %% one recount is in flight so a slow probe round cannot pile up.
    DriveIdle = maps:get(drive_in_flight, State, undefined) =:= undefined,
    Nodes = quota_nodes(),
    case shard_owner(0, Nodes) =:= node() of
        true when not Running, DriveIdle ->
            Parent = self(),
            {Pid, Monitor} = spawn_monitor(fun() ->
                Result = safe(fun() -> periodic_recount(Nodes) end),
                Parent ! {quota_recount_done, self(), Result}
            end),
            {noreply, State#{
                quota_recount_running => true,
                quota_recount_pid => Pid,
                quota_recount_monitor => Monitor
            }};
        true ->
            {noreply, retry_quota_recount(State)};
        false ->
            {noreply, schedule_quota_recount(?QUOTA_RECOUNT_MS, State)}
    end;
handle_info(
    {quota_recount_done, Pid, Result},
    State = #{quota_recount_monitor := Monitor, quota_recount_pid := Current}
) when Current =:= Pid; Current =:= undefined ->
    _ = erlang:demonitor(Monitor, [flush]),
    State1 = maps:remove(quota_recount_monitor, State#{
        quota_recount_running => false, quota_recount_pid => undefined
    }),
    case State of
        #{quota_recount_pid := Pid} ->
            {noreply, apply_quota_correction(Result, State1)};
        #{quota_recount_ref := undefined} ->
            {noreply, retry_quota_recount(State1)};
        _ ->
            {noreply, State1}
    end;
handle_info({timeout, Ref, flush_delivery_acks}, State = #{delivery_ack_flush_ref := Ref}) ->
    {noreply, start_delivery_ack_flush(State#{delivery_ack_flush_ref => undefined}, normal)};
handle_info({timeout, Ref, retry_delivery_acks}, State = #{delivery_ack_retry_ref := Ref}) ->
    {noreply, start_delivery_ack_flush(State#{delivery_ack_retry_ref => undefined}, backoff)};
handle_info(
    {timeout, Ref, retry_pending_delivery_acks},
    State = #{pending_ack_retry_ref := Ref}
) ->
    {noreply, retry_pending_delivery_acks(State#{pending_ack_retry_ref => undefined})};
handle_info(retry_pending_delivery_acks, State) ->
    {noreply, retry_pending_delivery_acks(State#{pending_ack_retry_ref => undefined})};
handle_info(maybe_gc, State) ->
    {noreply, maybe_fullsweep(State)};
handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, State) ->
    %% A normal stop must preserve ACKs still inside the flush window. An
    %% abrupt death cannot run this callback; those ACKs are then redelivered,
    %% which at-least-once permits.
    _ = flush_delivery_acks(State),
    ok.
code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

%% Data-path guard: a transient mnesia hiccup (e.g. the legacy-migration
%% test dropping tables under us) must not kill the owner process; the
%% heap index survives and callers retry or the next cleanup repairs.
safe(Fun) ->
    {Result, _} = safe_state(fun() -> {Fun(), ok} end, ok),
    Result.

%% Like safe/1 but the Fun returns {Result, NewState}: state updates
%% that raised mid-way are discarded, so the caller keeps the previous
%% consistent state and the failed operation is retried by the caller
%% (promoter retries the whole batch on failure).
safe_state(Fun, State) ->
    try Fun() of
        {Result, State2} -> {Result, State2}
    catch
        Error:Reason:Stacktrace ->
            ?SLOG(error, #{
                msg => "bcast_index_owner_op_failed",
                exception => Error,
                reason => Reason,
                stacktrace => Stacktrace
            }),
            {{error, {Error, Reason}}, State}
    end.

%% Conditional fullsweep: once the pending backlog has shrunk well below
%% its peak, force a major GC so the allocator can return the dead heap
%% to the OS. During load/growth the heap is left to minor GCs.
maybe_fullsweep(State) ->
    Pending = maps:size(maps:get(entries, State)),
    Peak = maps:get(peak, State, 0),
    Peak1 = max(Peak, Pending),
    State1 = State#{peak => Peak1},
    ShouldShrink =
        Pending > 0 andalso Pending * 2 < Peak1 andalso Pending < Peak1,
    State2 =
        case ShouldShrink of
            true ->
                case erlang:process_info(self(), total_heap_size) of
                    {total_heap_size, HS} when HS > ?GC_MIN_HEAP_WORDS ->
                        %% {type, major} is the valid fullsweep option for
                        %% garbage_collect/2 (an invalid option is badarg and
                        %% would crash the shard); never let GC take us down.
                        try erlang:garbage_collect(self(), [{type, major}]) of
                            _ -> State1#{peak => Pending}
                        catch
                            _:_ -> State1
                        end;
                    _ ->
                        State1
                end;
            false ->
                State1
        end,
    _ = erlang:send_after(?GC_POLL_MS, self(), maybe_gc),
    State2.

%%--------------------------------------------------------------------
%% Activation: shard 0 drives a coordinated rebuild of every shard
%%--------------------------------------------------------------------

%% Start one activation drive: a short-lived coordinator process does the
%% orchestrating (probe, scan, dispatch), shard 0 does the closing bookkeeping
%% and loads its own slice like any other partition (see start_drive/2 and
%% coordinator_entry/2). Returns the state to carry on with; the drive reports
%% back with a {drive_result, Pid, Result} message.
%%
%% The quota owner's shard 0 keeps polling afterwards, so a drive that could not
%% finish is simply retried by the next poll.
drive_and_apply(Mode, State) ->
    %% The tag (ok / already_running / not_owner) is not interesting to these
    %% callers: the poll comes back anyway, a targeted request only needs the
    %% drive to be running, and a manual rebuild answers ok for all three.
    start_and_keep(Mode, #{}, State).

%% Fingerprint of the ready-core set, so the leader can tell when the set of
%% index-shard owners changed and drive a rebuild for the partitions that
%% changed hands.
remember_owner_set(State) ->
    State#{owner_fingerprint => lists:sort(emqx_bcast:core_nodes())}.

%% Did the ready-core set change since the last poll? A core that joins without
%% the plugin, or one whose plugin stops, remaps part of the 48 partitions, and
%% every partition that changed hands is dormant on its new owner until a drive
%% loads it - a dormant partition cannot serve appends (they are deferred) or
%% claims. Absent on the first poll after activation: the drive that just
%% activated this shard already ran against the current set.
owners_changed(State) ->
    case maps:find(owner_fingerprint, State) of
        {ok, Last} -> Last =/= lists:sort(emqx_bcast:core_nodes());
        error -> false
    end.

start_and_keep(Mode, Extra, State) ->
    {_Tag, State1} = start_drive(Mode, Extra, State),
    State1.

%% The drive this shard is waiting for, if the reporting process is the one it
%% recorded. Everything else (a late report from a drive that was superseded, a
%% DOWN for a process that is not the drive) is ignored.
drive_flight(Pid, State) ->
    case maps:get(drive_in_flight, State, undefined) of
        #{pid := Pid} = Flight -> {ok, Flight};
        _ -> error
    end.

drop_drive_flight(State) ->
    State#{drive_in_flight => undefined}.

add_drive_waiter(From, State) ->
    State#{drive_waiters => [From | maps:get(drive_waiters, State, [])]}.

%% Answer the rebuilds that were waiting for this drive. They answer ok: a
%% rebuild that reached every partition it could is a success for the caller,
%% and the partitions it could not reach report themselves.
reply_drive_waiters(State) ->
    lists:foreach(
        fun(From) -> gen_server:reply(From, ok) end,
        maps:get(drive_waiters, State, [])
    ),
    State#{drive_waiters => []}.

%% Start a drive unless one is already running. Held in the shard's state so
%% repeats (the poll, a targeted activation request, a manual rebuild) coalesce
%% into the drive that is already in flight instead of piling up behind it.
start_drive(Mode, State = #{shard := 0}) ->
    start_drive(Mode, #{}, State).

start_drive(Mode, Extra, State = #{shard := 0}) ->
    case maps:get(drive_in_flight, State, undefined) of
        undefined ->
            start_drive_now(Mode, Extra, State);
        #{mode := Running} ->
            ?SLOG(info, #{
                msg => "bcast_index_drive_already_running",
                node => node(),
                mode => Mode,
                running => Running
            }),
            {already_running, State}
    end.

start_drive_now(Mode, Extra, State) ->
    case is_owner() of
        true ->
            Parent = self(),
            Snapshot =
                maps:merge(
                    #{
                        mode => Mode,
                        shard => maps:get(shard, State),
                        active => maps:get(active, State),
                        bad_peers => maps:get(bad_peers, State, #{})
                    },
                    Extra
                ),
            {Pid, Ref} = spawn_monitor(fun() -> coordinator_entry(Snapshot, Parent) end),
            {ok, State#{
                quota_recount_pid => undefined,
                drive_in_flight => #{
                    pid => Pid,
                    ref => Ref,
                    mode => Mode,
                    started_at => erlang:system_time(millisecond)
                }
            }};
        false ->
            %% Not the owner (yet): stay on the owner poll so this node can
            %% take the leadership over when the current owner leaves. Nothing
            %% else can wake this shard: a dormant shard 0 ignores the
            %% {activate_shard, ...} casts the partitions send it, and the drive
            %% is the only thing that (re)activates partitions.
            erlang:send_after(?OWNER_POLL_MS, self(), maybe_activate),
            {not_owner, State}
    end.

%% The drive's outcome, applied to shard 0's own state. Only this process
%% touches the quota row, the backoff table and the retry bookkeeping.
apply_drive_result(Mode, Flight, Result, State) ->
    case Result of
        #{targeted := _Shard} ->
            targeted_done(Mode, Result, State);
        #{correction := Correction} ->
            activated(Mode, Correction, State);
        #{missing := Missing} = Incomplete ->
            drive_incomplete(Mode, Flight, Incomplete, Missing, State);
        #{error := Error} ->
            drive_failed(Mode, Error, State)
    end.

targeted_done(Mode, Result, State) ->
    ?SLOG(debug, #{
        msg => "bcast_index_targeted_drive_done",
        node => node(),
        mode => Mode,
        shard => maps:get(targeted, Result),
        loaded => maps:get(loaded, Result, false)
    }),
    State.

activated(Mode, Correction, State) ->
    State1 = apply_quota_correction(Correction, State),
    case Mode of
        ensure ->
            ?SLOG(warning, #{
                msg => "bcast_index_owner_activated",
                node => node(),
                shard_count => ?SHARD_COUNT
            }),
            %% Keep polling after activation so the ownership check runs for
            %% this shard too.
            erlang:send_after(?ACTIVATE_POLL_MS, self(), maybe_activate);
        force ->
            ok
    end,
    drop_activation_mark(State1#{active => true}).

%% Keep the partitions this drive did rebuild - shard 0's own included - and
%% serve them: the alternative, staying dormant until every core answers,
%% withholds this partition's devices for the whole time a peer runs a build
%% without the status call or has its plugin uninstalled. The missing partitions
%% are named so the operator can see which node the drive is waiting for; the
%% unreachable one's own shard asks this leader for a targeted activation once it
%% is up, and the periodic recount re-reads the quota once every partition
%% answers again.
drive_incomplete(Mode, Flight, #{probes := Probes}, Missing, State) ->
    State1 = note_probe_results(State, Probes),
    case Mode of
        force ->
            %% A manual rebuild is one shot: arming the retry here would leave
            %% shard 0 re-driving - and re-probing every unreachable peer with
            %% its call timeout - for as long as that peer stays unreachable.
            log_missing_shards(force, Missing, State1),
            mark_incomplete(force, State1, Missing);
        ensure ->
            FastUntil =
                case maps:get(activation_fast_until, State1, undefined) of
                    undefined -> erlang:system_time(millisecond) + ?ACTIVATION_FAST_MS;
                    Until -> Until
                end,
            %% Never retry faster than the drive itself took. A peer that is
            %% hung rather than merely old costs one probe timeout per round,
            %% and retrying every 500ms would then keep shard 0 busy most of the
            %% time with re-probing, which is the very thing the retry exists to
            %% avoid for the partitions it does serve.
            RetryMs = activation_retry_ms(FastUntil),
            RetryMs2 = max(RetryMs, erlang:system_time(millisecond) - maps:get(started_at, Flight)),
            State2 = incomplete_state(State1, Probes, Missing),
            ?SLOG(warning, #{
                msg => "bcast_index_activation_incomplete",
                node => node(),
                shard => 0,
                missing => maps:get(activation_missing, State2, []),
                retry_ms => RetryMs2
            }),
            case maps:get(activation_pending, State2, false) of
                true ->
                    erlang:send_after(RetryMs2, self(), maybe_activate),
                    State2#{activation_fast_until => FastUntil};
                false ->
                    %% Nothing here is work this node can do: the partitions
                    %% that did not answer in time ask for their own activation
                    %% once they are up, and the periodic recount re-bases the
                    %% quota row. Retrying would only re-complete a whole drive
                    %% - and re-base that row - at an arbitrary later moment.
                    drop_activation_mark(State2)
            end
    end.

%% The coordinator itself failed (it crashed, or the shard lost the partition
%% while it ran). Treat the pass as failed: the automatic drive comes back on
%% the fast poll, the manual rebuild reports what it could and stops.
drive_failed(ensure, Error, State) ->
    ?SLOG(warning, #{msg => "bcast_index_drive_failed", node => node(), reason => Error}),
    erlang:send_after(?OWNER_POLL_MS, self(), maybe_activate),
    State;
drive_failed(force, Error, State) ->
    ?SLOG(warning, #{msg => "bcast_index_drive_failed", node => node(), reason => Error}),
    mark_incomplete(force, State, []).

%% A drive that could not finish is retried at ?OWNER_POLL_MS until
%% ?ACTIVATION_FAST_MS after it first stopped: what a drive misses at boot is a
%% sibling the supervisor has not started yet, and that resolves in
%% milliseconds. A partition still missing after that does not come back on its
%% own, so the retry drops to the slow poll - the same cadence a dormant
%% non-leader shard uses to ask for its own partition.
activation_retry_ms(FastUntil) ->
    case erlang:system_time(millisecond) < FastUntil of
        true -> ?OWNER_POLL_MS;
        false -> ?ACTIVATE_POLL_MS
    end.

%% Drive bookkeeping belongs to a partition that is being brought up: drop it
%% when the shard gives the partition up (ownership moved) or finishes.
drop_activation_mark(State) ->
    maps:without([activation_missing, activation_pending, activation_fast_until], State).

%% Coordinated (re)activation.
%%
%% The orchestrating runs in a short-lived coordinator process, not inside the
%% quota owner's shard 0: shard 0 has to keep answering the claims and
%% acknowledgements of its own partition, and probing 47 partitions, scanning
%% the delivery table and dispatching the slices is work that has nothing to do
%% with them. The coordinator reads a snapshot of shard 0 (never its state),
%% calls into the partitions - shard 0's own included, which loads its slice like
%% any other - and hands the quota correction back; shard 0 then applies it in
%% apply_drive_result/4.
%%
%% ensure mode (automatic drive after boot / leader restart / owner
%% transition): partitions that are already ACTIVE keep their heap state - a
%% leader restart must not reset healthy partitions (their in-flight claims and
%% buffered ack decrements would be lost cluster-wide). Only dormant partitions
%% (fresh boot, crash restart) are rebuilt from the durable log.
%%
%% A drive that reaches a partition it cannot drive at all stops there: that
%% partition stays dormant until it asks for a targeted activation itself, while
%% the partitions this drive did rebuild - shard 0's own included - stay active.
%% Waiting for the whole cluster to be reachable instead would withhold this
%% leader's own partition for the entire time a peer runs an older build or has
%% its plugin uninstalled.
%%
%% The partitions are probed before the projection is scanned, and the scan only
%% happens when some partition actually has to be rebuilt from it. Retrying a
%% drive that is missing a partition it cannot reach therefore costs the probes
%% and no scan, which is what keeps that retry affordable for the length of an
%% upgrade. The probes run together, with a probe-sized timeout, and a peer that
%% timed out is skipped until its backoff expires, so a peer that stays
%% unreachable costs one wait once instead of one wait per round - manual
%% rebuilds included, which used to drive every partition blindly.
%%
%% force mode (manual rebuild_index): every partition is rebuilt.
%%
%% Rebuilt entries are never counted into the quota accounting per entry.
%% Each probe or activation reconciles its shard's base. The closing correction
%% uses only the peer deltas already shipped to the owner.

%% Entry point of the coordinator process. It reports its outcome to shard 0 and
%% exits: an exit without a report (a crash, a kill) is how shard 0 learns that
%% this pass failed, so the report goes out first and the monitor covers the
%% rest.
coordinator_entry(Snapshot, Parent) ->
    Result =
        try coordinator_drive(Snapshot) of
            R -> R
        catch
            Class:Reason:Stacktrace -> #{error => {Class, Reason, Stacktrace}}
        end,
    Parent ! {drive_result, self(), Result},
    ok.

coordinator_drive(#{mode := targeted} = Snapshot) ->
    targeted_drive(Snapshot);
coordinator_drive(#{mode := Mode, shard := MyShard, bad_peers := BadPeers} = Snapshot) ->
    Nodes = quota_nodes(),
    Probes = probe_partitions(MyShard, BadPeers, Nodes),
    Missing =
        case {needs_drive(Snapshot, Mode, Probes), unreachable(Probes)} of
            {false, []} ->
                [MyShard || not is_integer(own_drive_count(MyShard))];
            {false, Unreachable} ->
                Unreachable;
            {true, _} ->
                Groups = group_projection_by_shard(scan_sorted_deliveries_projection()),
                dispatch_partitions(Groups, Mode, Snapshot, Probes)
        end,
    case Missing of
        [] -> #{probes => Probes, correction => quota_correction(Nodes, 3)};
        _ -> #{probes => Probes, missing => Missing}
    end.

%% A partition reported that its heap copy is gone (a crash restart) and asked
%% for its slice. That is not a drive: no other partition is loaded, nothing is
%% counted, and no retry is armed - the partition keeps asking by itself. The
%% scan happens in this process rather than in shard 0, which is the point.
targeted_drive(#{shard := MyShard, target := Target, bad_peers := BadPeers}) ->
    Probes = probe_partitions(MyShard, BadPeers, quota_nodes()),
    Base = #{probes => Probes, targeted => Target},
    case maps:get(Target, Probes, undefined) of
        {active, _, _} ->
            %% Already serving: the request queued behind the drive that did it.
            Base#{loaded => false};
        Status when Status =:= dormant orelse Status =:= undefined ->
            Groups = group_projection_by_shard(scan_sorted_deliveries_projection()),
            case load_partition(Target, maps:get(Target, Groups, []), targeted) of
                Count when is_integer(Count) -> Base#{loaded => true};
                {error, _} -> Base#{loaded => false}
            end;
        {error, _} = Error ->
            Base#{loaded => false, error => Error}
    end.

%% Drive every partition in shard order. The dispatch stays serial: the slice
%% rides an inter-process message, and sending 48 of them at once would multiply
%% the peak memory by the partition count.
dispatch_partitions(Groups, Mode, Snapshot, Probes) ->
    MyShard = maps:get(shard, Snapshot),
    SelfUp = maps:get(active, Snapshot),
    lists:filter(
        fun(Shard) ->
            Slice = maps:get(Shard, Groups, []),
            Own = Shard =:= MyShard andalso SelfUp,
            not is_integer(dispatch_partition(Shard, Slice, Mode, Own, Probes))
        end,
        lists:seq(0, ?SHARD_COUNT - 1)
    ).

%% A partition that is already serving is not re-loaded: it reports what it
%% holds for the closing recount. This is decided from shard 0's own state for
%% shard 0 - a probe of a busy partition can time out, and believing that would
%% reset a live partition - and from the probe for the siblings. A manual
%% rebuild is the exception: force means every partition is rebuilt, its own
%% included.
dispatch_partition(Shard, _Slice, ensure, true, _Probes) ->
    own_drive_count(Shard);
dispatch_partition(Shard, Slice, ensure, _SelfUp, Probes) ->
    case maps:get(Shard, Probes, undefined) of
        undefined ->
            %% Our own partition while the drive started dormant (it was not
            %% probed): it needs loading like any other dormant partition.
            load_partition(Shard, Slice, normal);
        {active, Pending, Reserves} ->
            Pending + Reserves;
        dormant ->
            load_partition(Shard, Slice, normal);
        {error, _} = Error ->
            Error
    end;
dispatch_partition(Shard, Slice, force, _SelfUp, Probes) ->
    %% A manual rebuild drives every partition it can reach - that is what force
    %% means - but a partition the probe could not reach is not driven: waiting
    %% on it is exactly the call timeout per unreachable peer this probe exists
    %% to remove. It is reported as missing instead, and the peer's own
    %% activation request rebuilds it once it is up.
    case maps:get(Shard, Probes, undefined) of
        {error, _} = Error -> Error;
        _ -> load_partition(Shard, Slice, normal)
    end.

%% Hand one partition its slice: it loads it in its own process and answers with
%% the count for the closing recount. `targeted` marks the dormant-to-active
%% recovery of a restarted (or ownership-lost) partition: the volatile
%% pending-ACK names are gone, so it rebuilds every local device that has no
%% durable ACK evidence, exactly like a normal rebuild.
load_partition(Shard, Slice, Mode) ->
    try route(Shard, {activate, Slice, Mode}, ?SYNC_TIMEOUT_MS) of
        Count when is_integer(Count) ->
            Count;
        {error, _} ->
            {error, sibling_unavailable};
        _ ->
            {error, sibling_unavailable}
    catch
        _:_ -> {error, sibling_unavailable}
    end.

%% What our own partition holds: pending plus reservations, as the closing
%% recount needs it. Read with the sync budget rather than the probe budget,
%% because this is not a liveness question - the partition is this node's, and
%% this node is running the drive.
own_drive_count(Shard) ->
    try route(Shard, {drive_count}, ?SYNC_TIMEOUT_MS) of
        Count when is_integer(Count) -> Count;
        _ -> {error, sibling_unavailable}
    catch
        _:_ -> {error, sibling_unavailable}
    end.

%% One pass over the projection groups it for every partition: a delivery whose
%% devices live in several partitions is handed to each of them, and also to
%% the delivery owner so that owner can seed and flush its ACK aggregate. The
%% row keeps its whole device list - the load decides which devices are its own
%% and which have durable ACK evidence. Order is kept (rows in created_at/msg_id
%% order, devices as stored) - the rebuilt per-device FIFO depends on it.
group_projection_by_shard(Proj) ->
    Groups = lists:foldl(fun group_projection_row/2, #{}, Proj),
    maps:map(fun(_Shard, RowsRev) -> lists:reverse(RowsRev) end, Groups).

group_projection_row(
    Row = {Did, _MsgId, PK, _Tpl, _Target, _Counter, DeviceNames, _CreatedAt}, Acc
) ->
    DeviceShards = #{shard_of({PK, DN}) => true || DN <- DeviceNames},
    Shards = [shard_of_delivery(Did) | maps:keys(DeviceShards)],
    lists:foldl(
        fun(Shard, A) ->
            maps:update_with(Shard, fun(Rows) -> [Row | Rows] end, [Row], A)
        end,
        Acc,
        lists:usort(Shards)
    ).

%% The automatic drive logs the partitions it could not close in
%% drive_and_apply/1, once it knows whether it will retry. A manual rebuild
%% answers its caller and stops, so without this the operator would have no
%% record of the partitions that one-shot rebuild did not reach - including the
%% ones it skipped because their probe had timed out, which a later rebuild
%% picks up again once they are held back no longer.
log_missing_shards(ensure, _Missing, _State) ->
    ok;
log_missing_shards(force, Missing, State) ->
    ?SLOG(warning, #{
        msg => "bcast_index_rebuild_incomplete",
        node => node(),
        shard => 0,
        missing => Missing,
        held_back => maps:keys(maps:get(bad_peers, State, #{}))
    }),
    ok.

mark_incomplete(force, State, _Missing) ->
    maps:remove(activation_missing, State);
mark_incomplete(ensure, State, Missing) ->
    State#{activation_missing => Missing}.

%% Bookkeeping for a drive that could not close: name the partitions the drive
%% could not reach, and decide whether anything is left that retrying this drive
%% could still fix.
%%
%% A partition that did not answer *in time* is not such work. Waiting for it
%% again costs another full probe timeout per round, and it asks for its own
%% activation once it is up (request_partition_activation/1), so the retry buys
%% nothing there - while it does re-complete a whole drive (and re-base the
%% authoritative quota row) whenever that peer happens to come back, at an
%% arbitrary later moment.
%%
%% A partition that answered "dormant" (still needs loading) or failed fast
%% (not started yet, node down) IS such work: the boot race is exactly a run of
%% fast failures, and it must keep retrying at ?OWNER_POLL_MS.
incomplete_state(State, Probes, Missing) ->
    State#{
        activation_missing => Missing,
        activation_pending => (not maps:get(active, State)) orelse pending_work(Probes)
    }.

pending_work(Probes) ->
    lists:any(
        fun
            ({_Shard, {error, peer_timeout}}) -> false;
            ({_Shard, {error, peer_backoff}}) -> false;
            ({_Shard, {error, _}}) -> true;
            ({_Shard, dormant}) -> true;
            ({_Shard, {active, _, _}}) -> false
        end,
        maps:to_list(Probes)
    ).

%% Probe the other partitions, all at once and with the probe-sized timeout.
%%
%% The probes answer in microseconds while a shard is healthy, so they are only
%% expensive when a peer is hung or runs a build that does not answer them at
%% all - and then they cost ?PROBE_TIMEOUT_MS each. Running them together keeps
%% that cost to about one wait instead of one per peer. A peer whose probe
%% already timed out is skipped until its backoff expires (?PEER_BACKOFF_MS):
%% re-waiting on a peer that is stuck - or on a core whose plugin is
%% uninstalled - every round is what made the length of an upgrade visible in
%% the drive coordinator's pass. It reports peer_backoff rather than a fresh
%% timeout so the round still knows that partition did not answer.
%%
%% The leader's own partition is not probed: it is this node's, it is loaded by
%% the same dispatch as any other partition, and its liveness is a local
%% question (see dispatch_partition/6).
probe_partitions(MyShard, Backoff, Nodes) ->
    Others = [Shard || Shard <- lists:seq(0, ?SHARD_COUNT - 1), Shard =/= MyShard],
    Now = erlang:system_time(millisecond),
    Waited = [Shard || Shard <- Others, maps:get(Shard, Backoff, 0) > Now],
    maps:from_list(
        [{Shard, {error, peer_backoff}} || Shard <- Waited] ++
            parallel_map(fun(Shard) -> {Shard, probe_shard(Shard, Nodes)} end, Others -- Waited)
    ).

%% Remember the peers that did not answer the probe in time, and forget the ones
%% that answered or whose backoff has run out.
%%
%% Only a timeout is worth holding back: it is the failure that costs another
%% full wait next round, and the peer clears it by asking for its own activation
%% as soon as it is up. A peer that fails fast - a shard whose supervisor has
%% not started it yet - answers within milliseconds, so shutting it out for
%% seconds would only postpone its partition for no saving at all.
note_probe_results(State, Probes) ->
    Now = erlang:system_time(millisecond),
    Prev = maps:get(bad_peers, State, #{}),
    Kept = maps:filter(
        fun(Shard, Until) -> Until > Now andalso not answered(Shard, Probes) end,
        Prev
    ),
    New = maps:fold(
        fun
            (Shard, {error, peer_timeout}, Acc) -> Acc#{Shard => Now + ?PEER_BACKOFF_MS};
            (_Shard, _Result, Acc) -> Acc
        end,
        Kept,
        Probes
    ),
    State#{bad_peers => New}.

answered(Shard, Probes) ->
    case maps:find(Shard, Probes) of
        {ok, {error, peer_timeout}} -> false;
        {ok, {error, peer_backoff}} -> false;
        {ok, _Answered} -> true;
        error -> false
    end.

%% Drop the backoff entry of a peer that asked for its own activation.
forget_bad_peer(Shard, State) ->
    case maps:find(bad_peers, State) of
        {ok, Bad} when map_size(Bad) > 0 -> State#{bad_peers => maps:remove(Shard, Bad)};
        _ -> State
    end.

%% A drive is worth its projection scan only when some partition has to be
%% rebuilt from it: our own (boot / crash restart / manual rebuild) or a
%% sibling that answers dormant. A sibling that cannot answer is not driven
%% from here either way, so a drive whose only remaining work is such a sibling
%% reports it without scanning. Our own partition is decided from the state the
%% snapshot carries - the probe of a busy partition can time out, and believing
%% that would reset a live partition.
needs_drive(_Snapshot, force, _Probes) ->
    true;
needs_drive(Snapshot, ensure, Probes) ->
    (not maps:get(active, Snapshot)) orelse
        lists:any(fun({_Shard, Status}) -> Status =:= dormant end, maps:to_list(Probes)).

%% Partitions this round could not use: probed and it did not answer, or skipped
%% because its probe had already timed out and is still held back.
unreachable(Probes) ->
    [Shard || {Shard, {error, _}} <- maps:to_list(Probes)].

probe_shard(Shard, Nodes) ->
    try call_shard_on(shard_owner(Shard, Nodes), Shard, {shard_status}, ?PROBE_TIMEOUT_MS) of
        {true, Pending, Reserves} when is_integer(Pending), is_integer(Reserves) ->
            {active, Pending, Reserves};
        {false, _, _} ->
            dormant;
        _ ->
            {error, sibling_unavailable}
    catch
        %% "Did not answer in time" is not the same as "answered that it cannot
        %% serve": only the former means waiting again would cost another full
        %% timeout, and only the former may be treated as "not worth retrying
        %% right now" by the retry decision below.
        exit:{timeout, _} -> {error, peer_timeout};
        _:_ -> {error, sibling_unavailable}
    end.

periodic_recount(Nodes) ->
    Ready = fun(Shard) ->
        case probe_shard(Shard, Nodes) of
            {active, _, _} -> true;
            _ -> false
        end
    end,
    case lists:all(Ready, lists:seq(0, ?SHARD_COUNT - 1)) of
        true -> quota_correction(Nodes, 3);
        false -> unavailable
    end.

quota_correction(_Nodes, 0) ->
    busy;
quota_correction(Nodes, Attempts) ->
    Snapshot = {Expected, _} = quota_baseline(),
    maybe
        0 ?= inflight_count(),
        {ok, Remote} ?= remote_quota_base(Nodes -- [node()], Nodes),
        Local = local_quota_base(Nodes),
        Snapshot ?= quota_baseline(),
        {correction, Local + Remote - Expected, Nodes}
    else
        unavailable ->
            unavailable;
        _ ->
            timer:sleep(1),
            quota_correction(Nodes, Attempts - 1)
    end.

quota_baseline() ->
    [Row] = ets:lookup(?TAB_QUOTA_ETS, global),
    {element(2, Row) - element(3, Row), element(4, Row)}.

local_quota_base(Nodes) ->
    Owner = shard_owner(0, Nodes) =:= node(),
    lists:sum([
        case {Owner, shard_owner(Shard, Nodes) =:= node()} of
            {true, true} -> quota_base(Shard) + peer_delta(Shard);
            {true, false} -> -owner_delta(Shard);
            {false, true} -> quota_base(Shard) + owner_delta(Shard);
            {false, false} -> -peer_delta(Shard)
        end
     || Shard <- lists:seq(0, ?SHARD_COUNT - 1)
    ]).

remote_quota_base([], _Nodes) ->
    {ok, 0};
remote_quota_base(Peers, Nodes) ->
    Read = fun(Node) ->
        call_shard_on(Node, 0, {quota_sync_state, Nodes}, ?PROBE_TIMEOUT_MS)
    end,
    Results = parallel_map(Read, Peers),
    Bases = [Base || {ok, Base} <- Results, is_integer(Base)],
    case length(Bases) of
        Count when Count < length(Peers) ->
            case lists:member(busy, Results) of
                true -> busy;
                false -> unavailable
            end;
        1 ->
            {ok, hd(Bases)};
        _ ->
            case parallel_map(Read, Peers) of
                Results -> {ok, lists:sum(Bases)};
                _ -> busy
            end
    end.

activate_with_quota(Proj, Mode, State) ->
    case run_activation(Proj, State) of
        {reply, Count, NewState} = Reply when is_integer(Count) ->
            reconcile_shard_quota(Count + total_reserves(NewState), Mode),
            Reply;
        Error ->
            Error
    end.

apply_quota_correction({correction, Correction, Nodes}, State) ->
    case shard_owner(0, Nodes) =:= node() andalso Nodes =:= quota_nodes() of
        true ->
            ?SLOG(debug, #{msg => "bcast_quota_recount_applied", correction => Correction}),
            Correction =/= 0 andalso quota_update_local(Correction),
            schedule_quota_recount(?QUOTA_RECOUNT_MS, State);
        false ->
            retry_quota_recount(State)
    end;
apply_quota_correction(_, State) ->
    retry_quota_recount(State).

retry_quota_recount(State = #{quota_recount_ref := Ref}) ->
    case is_reference(Ref) andalso erlang:read_timer(Ref) of
        Left when is_integer(Left), Left =< 2 * ?QUOTA_RETRY_MS -> State;
        _ -> schedule_quota_recount(?QUOTA_RETRY_MS + rand:uniform(?QUOTA_RETRY_MS), State)
    end.

schedule_quota_recount(Delay, State) ->
    ok = emqx_bcast_utils:cancel_timer(maps:get(quota_recount_ref, State, undefined)),
    State#{quota_recount_ref => erlang:start_timer(Delay, self(), quota_recount)}.

%% Projection-only scan of bcast_msg ordered by created_at. Returns
%% {DeliveryId, MsgId, ProductKey, TopicTemplate, TargetAckCount, Counter,
%% DeviceNames, CreatedAt} tuples - the fields activation needs - instead of
%% materializing the full 10-field record
%% (whose device_names list alone is ~47KB at bs=1000) in every shard.
scan_sorted_deliveries_projection() ->
    Rows = mnesia:dirty_select(
        ?TAB_MSG_REC,
        [
            {
                #bcast_msg{
                    delivery_id = '$1',
                    msg_id = '$2',
                    product_key = '$3',
                    topic_template = '$4',
                    target_ack_count = '$5',
                    counter = '$6',
                    device_names = '$7',
                    created_at = '$8',
                    _ = '_'
                },
                [],
                [{{'$1', '$2', '$3', '$4', '$5', '$6', '$7', '$8'}}]
            }
        ]
    ),
    %% Sort by (created_at, delivery_id). created_at has second granularity,
    %% so same-second commits tie. DeliveryId is generated when the publish
    %% is admitted and carries a microsecond timestamp plus a process-local
    %% sequence, so it represents this publication even when MessageId is
    %% reused. MsgId cannot do that: it identifies the payload, not the order
    %% in which payloads were published.
    lists:sort(
        fun({Da, _, _, _, _, _, _, Ca}, {Db, _, _, _, _, _, _, Cb}) ->
            {Ca, Da} =< {Cb, Db}
        end,
        Rows
    ).

%% Rebuild: derive this shard's partition of the heap index from the
%% authoritative mria delivery table (via the shared sorted projection
%% built by drive_activation), preserving per-device FIFO by created_at.
%% All entries without durable ACK evidence are rebuilt as stored (in-flight
%% claims are at-least-once re-delivered, matching the claim lease expiry
%% semantics). Quota is not counted per entry here: the leader recounts the
%% authoritative row from live shard pendings after a full drive. A targeted
%% activation of a dormant shard filters the same durable ACK evidence as a
%% normal rebuild, so a device whose ACK was already persisted is not replayed
%% and cannot decrement the quota a second time.
run_activation(Proj, State) ->
    try flush_delivery_acks(State) of
        #{delivery_acks := Pending} = State0 when map_size(Pending) =:= 0 ->
            rebuild_partition(Proj, State0);
        State0 ->
            {reply, {error, ack_flush_pending}, State0}
    catch
        Error:Reason -> {reply, {error, {Error, Reason}}, State}
    end.

rebuild_partition(Proj, State0) ->
    try
        %% Old ACK rows are read-only evidence here. Nothing is completed
        %% inline: a fully acknowledged delivery already has no local entry to
        %% rebuild, and its deletion is left to the delivery owner's flush.
        State1 = empty_partition(State0),
        Shard = maps:get(shard, State0),
        State2 = lists:foldl(
            fun(
                {DeliveryId, MsgId, ProductKey, TopicTemplate, TargetAckCount, Counter, DeviceNames,
                    CreatedAt},
                St
            ) ->
                MyDNs = [
                    DN
                 || DN <- DeviceNames,
                    shard_of({ProductKey, DN}) =:= Shard
                ],
                Delivery = #bcast_msg{
                    delivery_id = DeliveryId,
                    msg_id = MsgId,
                    product_key = ProductKey,
                    topic_template = TopicTemplate,
                    target_ack_count = TargetAckCount,
                    counter = Counter,
                    device_names = DeviceNames,
                    created_at = CreatedAt,
                    expires_at = 0
                },
                IsDeliveryOwner = shard_of_delivery(DeliveryId) =:= Shard,
                maybe
                    true ?= IsDeliveryOwner orelse MyDNs =/= [],
                    Acked = emqx_bcast_storage:recovered_acked_devices(Delivery),
                    true ?= projected_delivery_exists(DeliveryId),
                    St1 = maybe_seed_delivery_acks(Delivery, Acked, IsDeliveryOwner, St),
                    {ProductKey, Pending} = maps:get(
                        DeliveryId, maps:get(pending_delivery_acks, St), {ProductKey, #{}}
                    ),
                    ToAdd = [
                        DN
                     || DN <- MyDNs,
                        not sets:is_element(DN, Acked),
                        ack_entry_available(DN, Pending)
                    ],
                    append_delivery_entries(St1, ProductKey, DeliveryId, ToAdd)
                else
                    false -> St
                end
            end,
            State1,
            Proj
        ),
        Count = maps:size(maps:get(entries, State2)),
        ?SLOG(warning, #{
            msg => "bcast_index_shard_rebuilt",
            shard => Shard,
            pending => Count
        }),
        {reply, Count, arm_delivery_ack_flush(State2#{active => true})}
    catch
        Error:Reason -> {reply, {error, {Error, Reason}}, State0}
    end.

ack_entry_available(DN, Pending) ->
    case maps:find(DN, Pending) of
        error -> true;
        {ok, {restored, _, _}} -> true;
        _ -> false
    end.

projected_delivery_exists(Did) ->
    case local_delivery_exists(Did) of
        true ->
            true;
        false ->
            case mnesia:transaction(fun() -> mnesia:read(?TAB_MSG_REC, Did, read) end, 20) of
                {atomic, []} -> false;
                {atomic, [#bcast_msg{}]} -> true;
                {aborted, Reason} -> error(Reason)
            end;
        unavailable ->
            error(table_unavailable)
    end.

maybe_seed_delivery_acks(Delivery, Acked, IsDeliveryOwner, State) ->
    case IsDeliveryOwner andalso emqx_bcast_storage:all_targets_acked(Delivery, Acked) of
        true ->
            put_in(delivery_acks, Delivery#bcast_msg.delivery_id, #{}, State);
        false ->
            State
    end.

append_delivery_entries(St, ProductKey, DeliveryId, DNs) ->
    lists:foldl(
        fun(DN, St2) ->
            {St3, _Delta} = append_entry(St2, {ProductKey, DN}, DeliveryId, exact),
            St3
        end,
        St,
        DNs
    ).

%% Ask the activation leader (quota owner's shard 0) for a targeted rebuild
%% of this shard's partition. Fire-and-forget: the activation flips this
%% shard's own active flag; if the cast or the activation is lost, the next
%% maybe_activate poll re-asks.
request_partition_activation(Shard) ->
    cast_shard_to(owner_node(), 0, {activate_shard, Shard}).

reset_state(State) ->
    ok = emqx_bcast_utils:cancel_timer(maps:get(delivery_ack_flush_ref, State, undefined)),
    ok = emqx_bcast_utils:cancel_timer(maps:get(delivery_ack_retry_ref, State, undefined)),
    ok = emqx_bcast_utils:cancel_timer(maps:get(pending_ack_retry_ref, State, undefined)),
    (empty_partition(stop_delivery_ack_worker(State)))#{
        reserves => #{},
        pending_delivery_acks => #{},
        pending_ack_check => undefined,
        pending_ack_retry_ref => undefined
    }.

empty_partition(State) ->
    State#{
        queues => #{},
        entries => #{},
        inflights => #{},
        reorder_on_release => #{},
        counts => #{},
        holders => #{},
        peak => 0,
        orphan_cursor => 0,
        delivery_acks => #{},
        delivery_ack_progress => #{},
        delivery_ack_flush_ref => undefined,
        delivery_ack_worker => undefined,
        delivery_ack_backoff => #{},
        delivery_ack_retry_ref => undefined,
        delivery_ack_missing => #{}
    }.

%% Live gauges for this shard's partition: queued = live pending minus
%% in-flight (claimed-not-terminal); in-flight = claimed entries awaiting
%% ack/release/expiry. Iterating counts (one entry per device, not per
%% delivery) keeps a scrape cost proportional to the number of active
%% devices.
sample_state(State) ->
    Counts = maps:get(counts, State),
    Infls = maps:get(inflights, State),
    maps:fold(
        fun(Key, N, {QueuedAcc, InflightAcc}) ->
            Inflight = maps:size(maps:get(Key, Infls, #{})),
            {QueuedAcc + (N - Inflight), InflightAcc + Inflight}
        end,
        {0, 0},
        Counts
    ).

total_pending(State) ->
    maps:fold(fun(_Key, N, Acc) -> Acc + N end, 0, maps:get(counts, State)).

%% Devices reserved by admission but not yet promoted into the index. They
%% already consume the global pending budget (admit reserves them before the
%% request enters the intake queue), so a recount that only sums index
%% pendings would erase every reservation still waiting in an intake queue.
total_reserves(State) ->
    maps:fold(fun(_Key, Slots, Acc) -> Acc + length(Slots) end, 0, maps:get(reserves, State)).

maybe_count_canceled(0) ->
    ok;
maybe_count_canceled(N) ->
    emqx_bcast_metrics:qos1_canceled(N),
    ok.

maybe_count_ttl_expired(0) ->
    ok;
maybe_count_ttl_expired(N) ->
    emqx_bcast_metrics:qos1_ttl_expired(N),
    ok.

%%--------------------------------------------------------------------
%% Routing helpers (public wrappers)
%%--------------------------------------------------------------------

group_entries(Entries) ->
    %% Order preserving on purpose: the promoter appends each group in the
    %% order it arrives and the shard inserts in that order.
    group_by_shard(fun lists:foldr/3, fun({PK, DN, _Did}) -> shard_of({PK, DN}) end, Entries).

group_claim_entries(Entries) ->
    ShardOf = fun(Entry) -> shard_of({maps:get(product_key, Entry), maps:get(clientid, Entry)}) end,
    group_by_shard(fun lists:foldl/3, ShardOf, Entries).

group_acks_by_dev(Acks) ->
    maps:to_list(
        maps:groups_from_list(
            fun({_Pos, {PK, DN, _Did}}) -> shard_of({PK, DN}) end,
            lists:enumerate(Acks)
        )
    ).

group_devices(PK, DNs) ->
    group_by_shard(fun lists:foldl/3, fun(DN) -> shard_of({PK, DN}) end, DNs).

group_by_shard(Fold, ShardOf, Items) ->
    {Order, Groups} = Fold(
        fun(Item, {Shards, Acc}) ->
            Shard = ShardOf(Item),
            case Acc of
                #{Shard := Group} -> {Shards, Acc#{Shard := [Item | Group]}};
                #{} -> {[Shard | Shards], Acc#{Shard => [Item]}}
            end
        end,
        {[], #{}},
        Items
    ),
    [{Shard, maps:get(Shard, Groups)} || Shard <- Order].

%%--------------------------------------------------------------------
%% Heap primitives (shard process only, for its own partition)
%%--------------------------------------------------------------------

fold_append(Entries, State) ->
    lists:foldl(
        fun({PK, DN, Did}, {St, D}) ->
            {St2, D2} = append_entry(St, {PK, DN}, Did, allow_anonymous),
            {St2, D + D2}
        end,
        {State, 0},
        Entries
    ).

%% Recovery fold for an ACK that could not be confirmed durable within the
%% source retry budget. Restore is not admission: it never consumes a
%% reservation. Rebuild one device's pending queue in canonical
%% {created_at, delivery_id} order; inflight entries are not in the queue and
%% stay untouched. A Did without a canonical row has no creation time, so it
%% goes after the known rows in Did order, still restored; the stale-entry
%% check drops it if the row never appears.
fold_restore(Entries, State) ->
    Groups = maps:groups_from_list(
        fun({_Did, PK, DN, _Attempts}) -> {PK, DN} end,
        fun({Did, _PK, _DN, Attempts}) -> {Did, Attempts} end,
        Entries
    ),
    maps:fold(
        fun({PK, DN} = Key, Dids, {St, Delta, Restored}) ->
            case restore_device(St, Key, Dids) of
                {_, 0} ->
                    {St, Delta, Restored};
                {St1, Added} ->
                    Devices = maps:get(PK, Restored, []),
                    {St1, Delta + Added, Restored#{PK => [DN | Devices]}}
            end
        end,
        {State, 0, #{}},
        Groups
    ).

restore_device(State, Key = {PK, DN}, Dids) ->
    Entries = maps:get(entries, State),
    Q = maps:get(Key, maps:get(queues, State), queue:new()),
    Live = [Did || Did <- queue:to_list(Q), maps:is_key({PK, DN, Did}, Entries)],
    New = [Pair || {Did, _} = Pair <- Dids, not maps:is_key({PK, DN, Did}, Entries)],
    case New of
        [] ->
            {State, 0};
        _ ->
            Ts = erlang:system_time(millisecond),
            Order = restore_order(Live ++ [Did || {Did, _} <- New]),
            State1 = save_queue(State, Key, queue:from_list(Order)),
            State2 = lists:foldl(
                fun({Did, Attempts}, St) ->
                    Entry = {Ts, {replay, attempt_count(Attempts)}},
                    incr_in(counts, Key, put_in(entries, {PK, DN, Did}, Entry, St))
                end,
                State1,
                New
            ),
            case maps:get(Key, maps:get(inflights, State), #{}) of
                Infl when map_size(Infl) > 0 ->
                    {put_in(reorder_on_release, Key, true, State2), length(New)};
                _ ->
                    {State2, length(New)}
            end
    end.

restore_order(Dids) ->
    [Did || {_Rank, _CreatedAt, Did} <- lists:sort([restore_sort_key(Did) || Did <- Dids])].

restore_sort_key(Did) ->
    try ets:lookup_element(?TAB_MSG_REC, Did, #bcast_msg.created_at) of
        CreatedAt -> {0, CreatedAt, Did}
    catch
        error:badarg -> {1, 0, Did}
    end.

%% Append one delivery to the device FIFO. O(1): queue:in at the tail.
%% The entries map is the idempotence guard (re-promotion dedup) and keeps
%% the append timestamp for the fresh/old replication-lag heuristic.
%% Returns {NewState, GlobalDelta}: the caller batches the global counter
%% update (quota_update/1) so remote shards do one RPC per batch, not one
%% per entry. Delta = +1 (real index entry) - reserve slots consumed.
append_entry(State, Key = {PK, DN}, Did, Mode) ->
    Key3 = {PK, DN, Did},
    case maps:is_key(Key3, maps:get(entries, State)) of
        true ->
            {State, 0};
        false ->
            Ts = erlang:system_time(millisecond),
            Q = maps:get(Key, maps:get(queues, State), queue:new()),
            State1 = put_in(queues, Key, queue:in(Did, Q), State),
            Attempts = initial_attempts(Did, State),
            State2 = put_in(entries, Key3, {Ts, Attempts}, State1),
            State3 = incr_in(counts, Key, State2),
            {State4, Decr} = reserve_dec(State3, Key, Did, Mode),
            {State4, 1 - Decr}
    end.

initial_attempts(Did, #{pending_delivery_acks := Pending}) ->
    try is_map_key(Did, Pending) orelse ets:member(?TAB_MSG_ACKED, Did) of
        true -> {replay, 0};
        false -> 0
    catch
        error:badarg -> {replay, 0}
    end.

attempt_count({replay, Attempts}) -> Attempts;
attempt_count(Attempts) -> Attempts.

next_attempt({replay, Attempts}) -> {replay, Attempts + 1};
next_attempt(Attempts) -> Attempts + 1.

%% Lazy removal: the entries/counts/global bookkeeping is updated now; the
%% queue residual is dropped by the next claim pass (the entries guard).
%% When the device drains to zero the whole device entry is dropped.
%% Returns {NewState, GlobalDelta} (batched by the caller).
remove_entry(State, Key = {PK, DN}, Did) ->
    Key3 = {PK, DN, Did},
    case maps:is_key(Key3, maps:get(entries, State)) of
        false ->
            {State, 0};
        true ->
            {remove_did(State, Key, Key3), -1}
    end.

put_in(MapName, K, V, State) ->
    maps:put(MapName, maps:put(K, V, maps:get(MapName, State)), State).

incr_in(MapName, K, State) ->
    M = maps:get(MapName, State),
    maps:put(MapName, maps:update_with(K, fun(N) -> N + 1 end, 1, M), State).

%% Count back to zero removes the key (and the device entry once its
%% queue is empty of live entries).
remove_did(State, Key, Key3) ->
    State1 = decr_in(counts, Key, State),
    State2 = unmark_inflight(State1, Key, Key3),
    State3 = maps:put(entries, maps:remove(Key3, maps:get(entries, State2)), State2),
    maybe_drop_device(State3, Key).

decr_in(MapName, K, State) ->
    M = maps:get(MapName, State),
    case maps:get(K, M) of
        1 -> maps:put(MapName, maps:remove(K, M), State);
        N -> maps:put(MapName, maps:put(K, N - 1, M), State)
    end.

%% A device with zero pending entries can be dropped entirely: its queue
%% residuals are all lazily-deleted entries, safe to discard.
maybe_drop_device(State, Key) ->
    case maps:get(Key, maps:get(counts, State), 0) of
        0 ->
            State#{
                queues => maps:remove(Key, maps:get(queues, State)),
                inflights => maps:remove(Key, maps:get(inflights, State)),
                holders => maps:remove(Key, maps:get(holders, State))
            };
        _ ->
            State
    end.

unmark_inflight(State, Key, Key3) ->
    Infl = maps:get(Key, maps:get(inflights, State), #{}),
    case maps:is_key(Key3, Infl) of
        false ->
            State;
        true ->
            Infl2 = maps:remove(Key3, Infl),
            clear_inflight(State, Key, Infl2)
    end.

clear_inflight(State, Key, Infl) ->
    State1 = put_in(inflights, Key, Infl, State),
    Reorder = maps:get(reorder_on_release, State, #{}),
    case maps:is_key(Key, Reorder) andalso map_size(Infl) =:= 0 of
        true -> State1#{reorder_on_release => maps:remove(Key, Reorder)};
        false -> State1
    end.

save_queue(State, Key, Q) ->
    maps:put(queues, maps:put(Key, Q, maps:get(queues, State)), State).

quota_update(0) ->
    ok;
quota_update(Delta) ->
    case is_owner() of
        true ->
            quota_update_local(Delta, [{3, Delta}, {?OWNER_DELTA_POS(get(quota_shard)), Delta}]);
        false ->
            quota_local_update({2, Delta})
    end.

quota_update_local(Delta) ->
    quota_update_local(Delta, [{4, 1}]).

quota_update_local(Delta, Accounting) ->
    try
        [New | _] = ets:update_counter(?TAB_QUOTA_ETS, global, [{2, Delta} | Accounting]),
        case New < 0 of
            true ->
                %% Diagnostic: the pending quota must never be negative. A
                %% negative value means an accounting bug (e.g. a lost positive
                %% update via a failed cross-node RPC) - surface it instead of
                %% silently carrying it.
                ?SLOG(error, #{
                    msg => "bcast_quota_went_negative",
                    new_value => New,
                    delta => Delta
                }),
                clamp_negative_quota();
            false ->
                ok
        end
    catch
        error:badarg ->
            %% The table lives and dies with shard 0 (its creator): during
            %% a leader restart it is briefly gone. Drop the delta - the
            %% drive's closing recount recomputes the row from live shard
            %% pendings.
            ok
    end.

clamp_negative_quota() ->
    [Row] = ets:lookup(?TAB_QUOTA_ETS, global),
    case element(2, Row) < 0 of
        true ->
            Fixed = setelement(4, setelement(2, Row, 0), element(4, Row) + 1),
            case ets:select_replace(?TAB_QUOTA_ETS, [{Row, [], [{const, Fixed}]}]) of
                0 -> clamp_negative_quota();
                1 -> ok
            end;
        false ->
            ok
    end.
%%--------------------------------------------------------------------
%% Claims
%%--------------------------------------------------------------------

%% Claim up to the per-device window of entries for a client. Returns
%% {Result, NewState} where Result is {ok, [ClaimMap]} |
%% {no_more, Residual} | {no_more, Residual, restage_acked}.
%% Residual is how many live entries the device still holds in this shard,
%% so the pull side can tell "drained" (0) from "entries are there but not
%% claimable right now" (subscription cache not visible to the core yet,
%% replication lag, blocked head cycling). The FIFO head is popped;
%% claimable entries are moved to inflights (out of the queue);
%% unclaimable ones (topic mismatch, replication-lag, lazily deleted) are
%% either skipped back to the tail or dropped. The scan is budget-bounded
%% so one device with a long blocked head cannot hold the shard (see
%% claim_scan).
claim_one(#{clientid := DN, product_key := PK} = E, State) ->
    RestageAck = maps:get(restage_ack, E, false),
    try do_claim_one(E, PK, DN, State) of
        {ok, Result, St} -> {{ok, Result}, St};
        {no_more, Residual, St} -> {no_more_result(RestageAck, Residual), St}
    catch
        Error:Reason:Stacktrace ->
            ?SLOG(error, #{
                msg => "bcast_index_owner_claim_failed",
                exception => Error,
                reason => Reason,
                stacktrace => Stacktrace
            }),
            {{error, {Error, Reason}}, State}
    end.

no_more_result(true, Residual) ->
    {no_more, Residual, restage_acked};
no_more_result(false, Residual) ->
    {no_more, Residual}.

do_claim_one(E, PK, DN, State) ->
    Topics = maps:get(topics, E, []),
    Tag = maps:get(claim_tag, E, undefined),
    Key = {PK, DN},
    State0 = maybe_restage_device(Key, maps:get(restage, E, false), State),
    %% Expired in-flight claims become claimable again (at-least-once).
    State1 = release_expired_inflights(Key, State0),
    InflightCount = maps:size(maps:get(Key, maps:get(inflights, State1), #{})),
    Capacity = window_size() - InflightCount,
    case Capacity =< 0 of
        true ->
            %% The window already holds a delivery: nothing to hand out and
            %% nothing to re-arm, so the residual is reported as 0.
            {no_more, 0, State1};
        false ->
            Q = maps:get(Key, maps:get(queues, State1), queue:new()),
            case claim_scan(State1, Key, Q, Topics, PK, DN, Tag, Capacity, 0, undefined, []) of
                {ok, Maps, St} ->
                    {ok, lists:reverse(Maps), St};
                {no_more, Residual, St} ->
                    {no_more, Residual, St}
            end
    end.

%% A client's first claim after a reconnect/takeover can arrive while the old
%% generation still owns the sole in-flight slot. Retire that claim before
%% claiming the FIFO head; otherwise the core reports no_more with residual 0
%% and the one-shot trigger has nothing left to wake.
maybe_restage_device(_Key, false, State) ->
    State;
maybe_restage_device(Key, true, State) ->
    case maps:get(Key, maps:get(inflights, State), #{}) of
        Inflights when map_size(Inflights) =:= 0 ->
            State;
        Inflights ->
            clear_holder(requeue_inflight(State, Key, maps:to_list(Inflights)), Key)
    end.

%% Per-device in-flight window is FIXED at 1 (one outstanding delivery
%% per device at a time, preserving per-device FIFO). The claim capacity
%% and the pull-side stage gate both derive from this constant.
window_size() ->
    1.

%% How many queue pops one claim scan may spend at most. A blocked head
%% (topic mismatch, replication lag, stale rows) is cycled once per pass;
%% the budget guarantees a single device cannot hold its shard for an
%% unbounded scan even with a long queue of unclaimable entries.
-define(CLAIM_SCAN_BUDGET, 512).

%% Scan the per-device FIFO and claim up to Capacity entries. Claimable
%% heads are popped into inflight; unclaimable entries cycle to the tail
%% (at most one full pass, tracked by CycleAnchor). Terminates when the
%% queue empties, the budget is spent, Capacity claims are made, or a full
%% pass found nothing more.
claim_scan(State, Key, Q, _Topics, _PK, _DN, _Tag, Capacity, Budget, _CycleAnchor, Acc) when
    Capacity =< 0; Budget > ?CLAIM_SCAN_BUDGET
->
    finish_claim_scan(State, Key, Q, Acc);
claim_scan(State, Key, Q, Topics, PK, DN, Tag, Capacity, Budget, CycleAnchor, Acc) ->
    case queue:out(Q) of
        {empty, _} ->
            finish_claim_scan(State, Key, Q, Acc);
        {{value, Did}, Q2} ->
            case Did =:= CycleAnchor of
                true ->
                    %% One full pass done: nothing new became claimable.
                    %% Put the anchor back and stop.
                    finish_claim_scan(State, Key, queue:in(Did, Q2), Acc);
                false ->
                    claim_scan_step(
                        State,
                        Key,
                        Q2,
                        Topics,
                        PK,
                        DN,
                        Tag,
                        Capacity,
                        Budget + 1,
                        CycleAnchor,
                        Acc,
                        Did
                    )
            end
    end.

claim_scan_step(State, Key, Q, Topics, PK, DN, Tag, Capacity, Budget, CycleAnchor, Acc, Did) ->
    Key3 = {PK, DN, Did},
    case maps:is_key(Key3, maps:get(entries, State)) of
        false ->
            %% Lazy residual (acked/removed): drop and continue.
            claim_scan(State, Key, Q, Topics, PK, DN, Tag, Capacity, Budget, CycleAnchor, Acc);
        true ->
            Now = erlang:system_time(millisecond),
            {Ts, _} = maps:get(Key3, maps:get(entries, State)),
            case claim_check(State, Key, Did, Key3, Ts, Now, Topics, PK, DN, Tag) of
                {claim, Map, State2} ->
                    claim_scan(
                        State2,
                        Key,
                        Q,
                        Topics,
                        PK,
                        DN,
                        Tag,
                        Capacity - 1,
                        Budget,
                        CycleAnchor,
                        [Map | Acc]
                    );
                {retry, State2} ->
                    %% Fresh-but-missing or topic mismatch: cycle to the
                    %% tail. Arm the cycle anchor on the first requeued
                    %% entry so a full pass terminates the scan.
                    Anchor =
                        case CycleAnchor of
                            undefined -> Did;
                            _ -> CycleAnchor
                        end,
                    claim_scan(
                        State2,
                        Key,
                        queue:in(Did, Q),
                        Topics,
                        PK,
                        DN,
                        Tag,
                        Capacity,
                        Budget,
                        Anchor,
                        Acc
                    );
                {drop, State2} ->
                    %% Stale entry dropped: the entries entry was removed by
                    %% maybe_drop_stale; quota_update is a local ETS
                    %% update, so account immediately (the owner RPC that
                    %% once made batching necessary is gone).
                    quota_update(-1),
                    claim_scan(
                        State2, Key, Q, Topics, PK, DN, Tag, Capacity, Budget, CycleAnchor, Acc
                    )
            end
    end.

finish_claim_scan(State, Key, _Q, []) ->
    %% Nothing was claimable in this pass. The device may still hold live
    %% entries - the subscription was not visible to the core yet, the
    %% delivery is still replicating, or a blocked head has to cycle - so
    %% report the residual instead of a bare no_more: the pull side re-arms
    %% the client through the deferred-claim mark when it is non-zero, and
    %% treats 0 as the normal drained state.
    {no_more, maps:get(Key, maps:get(counts, State), 0), State};
finish_claim_scan(State, Key, Q, Acc) ->
    {ok, Acc, save_queue(State, Key, Q)}.

%% Returns {claim, Result, State'} (State' has the inflight mark) |
%% {retry, State} | {drop, State}.
%% The reply carries no payload: the claim only validates that the
%% delivery row and its message exist (and are subscribed) on the core;
%% the payload itself is read by the delivering node from its own local
%% mria copy, so the cross-node claim reply stays small.
claim_check(State, Key, Did, Key3, Ts, Now, Topics, PK, DN, Tag) ->
    Projection = [
        {
            #bcast_msg{
                delivery_id = Did,
                msg_id = '$1',
                topic_template = '$2',
                _ = '_'
            },
            [],
            [['$1', '$2']]
        }
    ],
    case ets:select(?TAB_MSG_REC, Projection) of
        [[MsgId, Tpl]] ->
            Topic = emqx_bcast_utils:expand_topic(Tpl, PK, DN),
            case topics_match(Topic, Topics) of
                false ->
                    {retry, State};
                {ok, SubQos} ->
                    case ets:member(?TAB_MSG, MsgId) of
                        true ->
                            %% Attempt counter: one per claim of this logical
                            %% delivery, surviving release and lease-expiry
                            %% re-queues, so a redelivery (attempt >= 2) is
                            %% distinguishable from a first attempt. A claim
                            %% that never results in a send (session died in
                            %% the claim->send window) also consumes an
                            %% attempt; redelivered therefore counts sends
                            %% whose claim number was >= 2. The counter lives in
                            %% shard state only: an index rebuild restarts
                            %% every entry at attempt 1, so a redelivery of a
                            %% rebuilt entry counts as a first attempt
                            %% (metric-only skew, delivery is unaffected).
                            {_Ts, Attempts0} = maps:get(Key3, maps:get(entries, State)),
                            Attempts = next_attempt(Attempts0),
                            State1 = put_in(entries, Key3, {Ts, Attempts}, State),
                            {claim,
                                #{
                                    delivery_id => Did,
                                    msg_id => MsgId,
                                    product_key => PK,
                                    topic_template => Tpl,
                                    claim_tag => Tag,
                                    sub_qos => SubQos,
                                    attempt => attempt_count(Attempts)
                                },
                                mark_inflight(State1, Key, Key3, Now, Tag)};
                        false ->
                            maybe_drop_stale(State, Key, Did, Key3, Ts, Now)
                    end
            end;
        [] ->
            maybe_drop_stale(State, Key, Did, Key3, Ts, Now)
    end.

mark_inflight(State, Key, Key3, Ts, Tag) ->
    Infl = maps:get(Key, maps:get(inflights, State), #{}),
    maps:put(
        inflights, maps:put(Key, maps:put(Key3, {Ts, Tag}, Infl), maps:get(inflights, State)), State
    ).

%% A missing delivery/message row is ambiguous: a concurrent promotion on
%% the peer core may still be replicating its transaction (mria lag), so a
%% FRESH entry is skipped - dropping it would lose a committed delivery.
%% An entry older than the replication window with a missing row is
%% genuinely stale (crash-window orphan, management delete) and is dropped
%% so it cannot block the device queue head.
maybe_drop_stale(State, _Key, _Did, _Key3, Ts, Now) when Now - Ts < ?REPLICATION_LAG_MS ->
    {retry, State};
%% Quota accounting is applied by the drop branch of claim_scan_step.
maybe_drop_stale(State, Key, _Did, Key3, _Ts, _Now) ->
    {drop, remove_did(State, Key, Key3)}.

%% In-flight claims older than the lease TTL return to the queue head
%% (become claimable again).
release_expired_inflights(Key, State) ->
    Infl = maps:get(Key, maps:get(inflights, State), #{}),
    case maps:size(Infl) of
        0 ->
            State;
        _ ->
            Now = erlang:system_time(millisecond),
            %% The holder node is down: its acks can never arrive, so reclaim
            %% its claims immediately regardless of age. Otherwise keep the
            %% PENDING_TTL expiry as the backstop (holder process crash on a
            %% live node is recovered by the pull restart release-by-tag path,
            %% and this timer covers any residual orphan).
            HolderDown = holder_node_down(Key, State),
            Expired = [
                {Key3, Entry}
             || {Key3, Entry = {Ts, _Tag}} <- maps:to_list(Infl),
                HolderDown orelse Now - Ts >= ?PENDING_TTL_MS
            ],
            case Expired of
                [] ->
                    State;
                _ ->
                    State1 = requeue_inflight(State, Key, Expired),
                    case map_size(Infl) =:= length(Expired) of
                        true -> clear_holder(State1, Key);
                        false -> State1
                    end
            end
    end.

requeue_inflight(State, Key, Entries) ->
    Released = [Key3 || {Key3, _} <- Entries],
    Infl = maps:get(Key, maps:get(inflights, State), #{}),
    State1 = clear_inflight(State, Key, maps:without(Released, Infl)),
    Queue = maps:get(Key, maps:get(queues, State), queue:new()),
    case maps:is_key(Key, maps:get(reorder_on_release, State, #{})) of
        true ->
            Dids = [Did || {_, _, Did} <- Released],
            Order = restore_order(Dids ++ queue:to_list(Queue)),
            save_queue(State1, Key, queue:from_list(Order));
        false ->
            Dids = [Did || {{_, _, Did}, _} <- lists:keysort(2, Entries)],
            save_queue(State1, Key, lists:foldr(fun queue:in_r/2, Queue, Dids))
    end.

%% True when the recorded claim holder node is no longer a running member.
holder_node_down(Key, State) ->
    case maps:get(Key, maps:get(holders, State), undefined) of
        undefined -> false;
        Holder -> not lists:member(Holder, running_nodes())
    end.

clear_holder(State, Key) ->
    maps:put(holders, maps:remove(Key, maps:get(holders, State)), State).

running_nodes() ->
    try emqx:running_nodes() of
        Nodes when is_list(Nodes) -> Nodes;
        _ -> [node()]
    catch
        _:_ -> [node()]
    end.

%% Full-pass node-down reclaim: any device whose claim holder node is no
%% longer a running member gets all its in-flight claims requeued so other
%% nodes can deliver them (their holder's ack can never arrive).
reclaim_down_holders(State) ->
    Infls = maps:get(inflights, State),
    Running = running_nodes(),
    maps:fold(
        fun
            (Key, DeviceInfl, St) when map_size(DeviceInfl) > 0 ->
                case maps:get(Key, maps:get(holders, St), undefined) of
                    Holder when Holder =/= undefined ->
                        case lists:member(Holder, Running) of
                            true ->
                                St;
                            false ->
                                St1 = requeue_inflight(St, Key, maps:to_list(DeviceInfl)),
                                clear_holder(St1, Key)
                        end;
                    _ ->
                        St
                end;
            (_Key, _DeviceInfl, St) ->
                St
        end,
        State,
        Infls
    ).

%% Return the highest matching subscription QoS (not just a boolean)
%% so the claim result can carry it back to prepare_delivery, which no
%% longer needs its own emqx_broker:subscriptions read (3 -> 2 per message).
topics_match(_Topic, []) ->
    false;
topics_match(Topic, [{Filter, Qos} | Rest]) ->
    case emqx_topic:match(Topic, Filter) of
        true ->
            case topics_match(Topic, Rest) of
                {ok, Q2} -> {ok, max(Qos, Q2)};
                false -> {ok, Qos}
            end;
        false ->
            topics_match(Topic, Rest)
    end.
%%--------------------------------------------------------------------
%% Acks: device-shard removal, delivery-owner aggregation
%%--------------------------------------------------------------------

%% Removes the per-device index entry on the device shard. The counted ACK
%% is forwarded to the delivery owner asynchronously, after the whole batch
%% has been applied, so no shard waits for a Mnesia write or another shard.
%% The result carries whether the device still has queued (non-inflight)
%% entries so the pull side can refill its window immediately.
%%
%% Returns {{counted | duplicate, RemQueued} | not_found, State, GlobalDelta, Pair}.
ack_one_index({PK, DN, Did}, State) ->
    Key = {PK, DN},
    Key3 = {PK, DN, Did},
    case maps:find(Key3, maps:get(entries, State)) of
        error ->
            %% Already acked (or completed): duplicate PUBACKs must not
            %% count twice.
            {not_found, State, 0, undefined};
        {ok, {_Ts, Attempts}} ->
            State1 = remove_did(State, Key, Key3),
            Result = {ack_index_result(Attempts, Did, Key, State1), queued_remaining(State1, Key)},
            {Result, State1, -1, {Did, PK, DN, Attempts}}
    end.

ack_index_result({replay, _}, Did, {PK, DN}, State) ->
    {PK, Names} = maps:get(Did, maps:get(pending_delivery_acks, State), {PK, #{}}),
    case maps:get(DN, Names, undefined) of
        {restored, _, _} -> duplicate;
        _ -> counted
    end;
ack_index_result(_, _, _, _) ->
    counted.

add_delivery_ack_pair(undefined, Pairs) ->
    Pairs;
add_delivery_ack_pair(Pair, Pairs) ->
    [Pair | Pairs].

%% Distinct ACKs of one index batch are cached on the source shard and grouped
%% by delivery owner; one cast per target shard. A local initial send carries
%% {fresh, Source}; retries, cross-node sends and old-format casts use the
%% plain source shard and run full verification. Casting itself is
%% fire-and-forget, so a lost cast or a dead owner is repaired by the next
%% retry.
route_delivery_acks(_Source, [], State) ->
    State;
route_delivery_acks(Source, Pairs, State) ->
    State1 = add_pending_delivery_acks(Pairs, State),
    send_initial_delivery_acks(Source, Pairs),
    arm_pending_ack_retry(State1).

send_initial_delivery_acks(Source, Pairs) ->
    send_delivery_acks(Source, Pairs, initial).

send_delivery_acks(Source, Pairs) ->
    send_delivery_acks(Source, Pairs, retry).

send_delivery_acks(Source, Pairs, Kind) ->
    Groups = maps:groups_from_list(
        fun({Did, _PK, _DN, Attempts}) ->
            {shard_of_delivery(Did), Kind =:= initial andalso is_integer(Attempts)}
        end,
        fun({Did, _PK, DN, _Attempts}) -> {Did, DN} end,
        Pairs
    ),
    maps:foreach(
        fun({Shard, Fresh}, Sub) ->
            Target = shard_owner(Shard),
            Sender =
                case Fresh andalso Target =:= node() of
                    true -> {fresh, Source};
                    false -> Source
                end,
            cast_shard_to(Target, Shard, {delivery_acks, Sender, Sub})
        end,
        Groups
    ).

add_pending_delivery_acks(Pairs, State = #{pending_delivery_acks := Pending0}) ->
    Due = ack_now_ms() + ?PENDING_ACK_RETRY_MS,
    Pending = lists:foldl(
        fun({Did, PK, DN, Attempts}, Acc) ->
            {PK, DNs} = maps:get(Did, Acc, {PK, #{}}),
            case ack_entry_available(DN, DNs) of
                true -> Acc#{Did => {PK, DNs#{DN => {0, Due, Attempts}}}};
                false -> Acc
            end
        end,
        Pending0,
        Pairs
    ),
    State#{pending_delivery_acks => Pending}.

arm_pending_ack_retry(State = #{pending_ack_retry_ref := undefined}) ->
    start_pending_ack_timer(?PENDING_ACK_RETRY_MS, State);
arm_pending_ack_retry(State = #{pending_ack_retry_ref := Ref}) ->
    case erlang:read_timer(Ref) of
        Delay when is_integer(Delay), Delay > ?PENDING_ACK_RETRY_MS ->
            ok = emqx_bcast_utils:cancel_timer(Ref),
            start_pending_ack_timer(?PENDING_ACK_RETRY_MS, State);
        _ ->
            State
    end.

start_pending_ack_timer(Delay, State) ->
    Ref = erlang:start_timer(Delay, self(), retry_pending_delivery_acks),
    State#{pending_ack_retry_ref => Ref}.

reschedule_pending_ack_retry(
    State = #{pending_delivery_acks := Pending, pending_ack_retry_ref := Ref}
) ->
    ok = emqx_bcast_utils:cancel_timer(Ref),
    Checking = maps:get(pending_ack_check, State, undefined) =/= undefined,
    case earliest_pending_ack_due(Pending, Checking) of
        undefined -> State#{pending_ack_retry_ref => undefined};
        Due -> start_pending_ack_timer(max(0, Due - ack_now_ms()), State)
    end.

%% Removing names never postpones a retry. Keeping an early timer is safe:
%% the tick skips names that are not due and re-arms for the new earliest.
maybe_update_pending_ack_retry(State = #{pending_delivery_acks := Pending}) when
    map_size(Pending) =:= 0
->
    ok = emqx_bcast_utils:cancel_timer(maps:get(pending_ack_retry_ref, State)),
    State#{pending_ack_retry_ref => undefined};
maybe_update_pending_ack_retry(State) ->
    State.

retry_pending_delivery_acks(State = #{pending_delivery_acks := Pending}) when
    map_size(Pending) =:= 0
->
    State;
retry_pending_delivery_acks(State = #{pending_delivery_acks := Pending, shard := Source}) ->
    Checking = maps:get(pending_ack_check, State, undefined) =/= undefined,
    {Pending1, RetryPairs, Checks} = due_pending_delivery_acks(Pending, ack_now_ms(), Checking),
    send_delivery_acks(Source, RetryPairs),
    State1 = State#{pending_delivery_acks => Pending1},
    reschedule_pending_ack_retry(start_pending_ack_check(Checks, State1)).

due_pending_delivery_acks(Pending, Now, Checking) ->
    maps:fold(
        fun(Did, {PK, DNs}, {PendingAcc, Retry, Checks}) ->
            {Names, Retry1, Check} = maps:fold(
                fun
                    (_DN, {2, _, _}, Acc) when Checking -> Acc;
                    (DN, Stored, Acc) ->
                        due_pending_ack(Did, PK, DN, pending_ack_entry(Stored, Now), Now, Acc)
                end,
                {DNs, Retry, []},
                DNs
            ),
            Checks1 =
                case Check of
                    [] -> Checks;
                    _ -> [{Did, PK, Check} | Checks]
                end,
            {PendingAcc#{Did => {PK, Names}}, Retry1, Checks1}
        end,
        {#{}, [], []},
        Pending
    ).

due_pending_ack(_, _, _, {_, Due, _}, Now, Acc) when Due > Now ->
    Acc;
due_pending_ack(Did, PK, DN, {restored, _, Attempts}, Now, {Names, Pairs, Check}) ->
    Entry = {restored, Now + ?RESTORED_ACK_RETRY_MS, Attempts},
    {Names#{DN => Entry}, [{Did, PK, DN, Attempts} | Pairs], Check};
due_pending_ack(Did, PK, DN, {Retry, _, Attempts}, Now, {Names, Pairs, Check}) when Retry < 2 ->
    Entry = {Retry + 1, Now + ?PENDING_ACK_RETRY_MS, Attempts},
    {Names#{DN => Entry}, [{Did, PK, DN, Attempts} | Pairs], Check};
due_pending_ack(_, _, DN, {_, _, Attempts}, Now, {Names, Pairs, Check}) ->
    Entry = {2, Now + ?PENDING_ACK_RETRY_MS, Attempts},
    {Names#{DN => Entry}, Pairs, [DN | Check]}.

start_pending_ack_check([], State) ->
    State;
start_pending_ack_check(_, State = #{pending_ack_check := {_, _}}) ->
    State;
start_pending_ack_check(Checks, State) ->
    Parent = self(),
    Worker = spawn_monitor(fun() ->
        Results = [{Did, PK, check_pending_acks(Did, Names)} || {Did, PK, Names} <- Checks],
        Parent ! {pending_acks_checked, self(), Results}
    end),
    State#{pending_ack_check => Worker}.

check_pending_acks(Did, Names) ->
    try
        Delivery =
            case ets:member(?TAB_MSG_PART_ACCOUNTED, Did) of
                true -> hd(mnesia:dirty_read(?TAB_MSG_REC, Did));
                false -> #bcast_msg{delivery_id = Did}
            end,
        Acked = emqx_bcast_storage:recovered_acked_devices(Delivery),
        case projected_delivery_exists(Did) of
            true -> lists:partition(fun(DN) -> sets:is_element(DN, Acked) end, Names);
            false -> {Names, []}
        end
    catch
        _:_ -> {[], Names}
    end.

apply_pending_ack_check(Results, State) ->
    Due = ack_now_ms() + ?RESTORED_ACK_RETRY_MS,
    {State1, Restore} = lists:foldl(
        fun({Did, PK, {Confirmed, Missing}}, {St, Acc}) ->
            St1 = confirm_delivery_acks(Did, PK, Confirmed, St),
            mark_restored_acks(Did, PK, Missing, Due, St1, Acc)
        end,
        {State, []},
        Results
    ),
    {State2, Delta, Restored} = fold_restore(Restore, State1),
    quota_update(Delta),
    maps:foreach(
        fun(PK, Devices) ->
            _ = safe(fun() -> emqx_bcast_pull_server_pool:qos1_trigger(PK, Devices, <<>>) end)
        end,
        Restored
    ),
    State2.

mark_restored_acks(Did, PK, Missing, Due, State, Acc) ->
    {PK, Names} = maps:get(Did, maps:get(pending_delivery_acks, State), {PK, #{}}),
    {Names1, Restore} = lists:foldl(
        fun(DN, {Current, Pairs} = Unchanged) ->
            case maps:get(DN, Current, undefined) of
                {2, _, Attempts} ->
                    {Current#{DN => {restored, Due, Attempts}}, [{Did, PK, DN, Attempts} | Pairs]};
                _ ->
                    Unchanged
            end
        end,
        {Names, Acc},
        Missing
    ),
    case Names1 of
        Names -> {State, Acc};
        _ -> {put_in(pending_delivery_acks, Did, {PK, Names1}, State), Restore}
    end.

pending_ack_entry({_, _, _} = Entry, _Now) ->
    Entry;
pending_ack_entry({Attempt, Due}, _Now) when is_integer(Attempt), is_integer(Due) ->
    {Attempt, Due, 0};
pending_ack_entry(true, Now) ->
    {0, Now, 0};
pending_ack_entry(Attempt, Now) when is_integer(Attempt) ->
    {Attempt, Now, 0};
pending_ack_entry(_Other, Now) ->
    {2, Now, 0}.

earliest_pending_ack_due(Pending, Checking) ->
    Now = ack_now_ms(),
    EarliestDue = fun
        (_DN, {2, _, _}, Acc) when Checking -> Acc;
        (_DN, Stored, Acc) ->
            {_Attempt, Due, _Attempts} = pending_ack_entry(Stored, Now),
            min_pending_ack_due(Due, Acc)
    end,
    maps:fold(
        fun(_Did, {_PK, DNs}, Earliest) ->
            maps:fold(EarliestDue, Earliest, DNs)
        end,
        undefined,
        Pending
    ).

min_pending_ack_due(Due, undefined) -> Due;
min_pending_ack_due(Due, Earliest) -> min(Due, Earliest).

confirm_delivery_acks(_Did, _ProductKey, [], State) ->
    State;
confirm_delivery_acks(Did, ProductKey, Named, State = #{pending_delivery_acks := Pending}) ->
    {PK, DNs} =
        case maps:find(Did, Pending) of
            {ok, Entry} -> Entry;
            error when ProductKey =:= undefined -> {delivery_product(Did), #{}};
            error -> {ProductKey, #{}}
        end,
    {State1, Delta} = lists:foldl(
        fun(DN, {St, Count}) ->
            {St1, Removed} = remove_entry(St, {PK, DN}, Did),
            {St1, Count + Removed}
        end,
        {State, 0},
        Named
    ),
    quota_update(Delta),
    Pending1 =
        case maps:without(Named, DNs) of
            Rest when map_size(Rest) =:= 0 -> maps:remove(Did, Pending);
            Rest -> Pending#{Did => {PK, Rest}}
        end,
    maybe_update_pending_ack_retry(State1#{pending_delivery_acks => Pending1}).

delivery_product(Did) ->
    try
        ets:lookup_element(?TAB_MSG_REC, Did, #bcast_msg.product_key)
    catch
        error:badarg -> undefined
    end.

ack_pair_dn(Did, {Did, DN}) -> DN;
ack_pair_dn(Did, {Did, _PK, DN}) -> DN;
ack_pair_dn(_Did, _Pair) -> undefined.

%% Expiry and management deletes drop the index entries of a delivery that is
%% going away; their pending ACK names are moot too. A later confirmation for
%% an already-dropped name is a no-op.
drop_pending_delivery_acks([], State) ->
    State;
drop_pending_delivery_acks(Entries, State) ->
    lists:foldl(fun drop_pending_delivery_ack/2, State, Entries).

drop_pending_delivery_ack({PK, DN, Did}, State = #{pending_delivery_acks := Pending}) ->
    case maps:find(Did, Pending) of
        {ok, {PK, DNs}} ->
            Pending1 =
                case maps:remove(DN, DNs) of
                    DNs1 when map_size(DNs1) =:= 0 -> maps:remove(Did, Pending);
                    DNs1 -> maps:put(Did, {PK, DNs1}, Pending)
                end,
            maybe_update_pending_ack_retry(State#{pending_delivery_acks => Pending1});
        _ ->
            State
    end.

%% Merge one ACK batch into the delivery owner's pending names. Only names
%% that are still unconfirmed are new work: a successful flush removes them,
%% so a delivery with offline devices is not scanned again on every later ACK.
add_delivery_acks(Source, Pairs, State = #{delivery_acks := Cache}) ->
    Pending = lists:foldl(
        fun({Did, DN}, Acc) ->
            Names = maps:get(Did, Acc, #{}),
            Sender = merge_ack_sender(Source, maps:find(DN, Names)),
            Acc#{Did => Names#{DN => Sender}}
        end,
        Cache,
        Pairs
    ),
    arm_delivery_ack_flush(State#{delivery_acks => Pending}).

%% A fresh local initial send stays eligible for incremental append only while
%% the cached name has no uncertain arrival. A retry, cross-node or old-format
%% cast downgrades the name to a plain source shard (or undefined), which
%% forces full verification. A later fresh send keeps the shard when the
%% cached entry has no source, so durable confirmation still reaches it.
merge_ack_sender({fresh, Shard}, Existing) when is_integer(Shard) ->
    case Existing of
        error ->
            {fresh, Shard};
        {ok, Cached} when Cached =:= {fresh, Shard} ->
            {fresh, Shard};
        {ok, Other} ->
            case ack_source(Other) of
                undefined -> Shard;
                Source -> Source
            end
    end;
merge_ack_sender(Source, _Existing) when is_integer(Source) ->
    Source;
merge_ack_sender(_Source, {ok, Existing}) ->
    ack_source(Existing);
merge_ack_sender(_Source, error) ->
    undefined.

ack_source({fresh, Source}) when is_integer(Source) -> Source;
ack_source(Source) when is_integer(Source) -> Source;
ack_source(_) -> undefined.

arm_delivery_ack_flush(#{delivery_acks := Pending, delivery_ack_backoff := Backoff} = State) when
    map_size(Pending) =:= map_size(Backoff)
->
    State;
arm_delivery_ack_flush(State = #{delivery_ack_flush_ref := undefined}) ->
    Ref = erlang:start_timer(?DELIVERY_ACK_FLUSH_MS, self(), flush_delivery_acks),
    State#{delivery_ack_flush_ref => Ref};
arm_delivery_ack_flush(State) ->
    State.

flush_delivery_acks(State) ->
    ok = emqx_bcast_utils:cancel_timer(maps:get(delivery_ack_flush_ref, State)),
    State0 = wait_delivery_ack_worker(State#{delivery_ack_flush_ref => undefined}),
    {Items, State1} = prepare_delivery_ack_flush(State0, all),
    Results = [flush_delivery_ack_item(Item) || Item <- Items],
    schedule_delivery_ack_flushes(apply_delivery_ack_results(Results, State1)).

start_delivery_ack_flush(State, Scope) ->
    case maps:get(delivery_ack_worker, State, undefined) of
        undefined ->
            {Items, State1} = prepare_delivery_ack_flush(State, Scope),
            case Items of
                [] ->
                    schedule_delivery_ack_flushes(State1);
                _ ->
                    Parent = self(),
                    {Pid, Ref} = spawn_monitor(fun() ->
                        Results = [flush_delivery_ack_item(Item) || Item <- Items],
                        Parent ! {delivery_ack_flush_done, self(), Results}
                    end),
                    State1#{
                        delivery_ack_worker => #{
                            pid => Pid,
                            ref => Ref,
                            dids => [Did || {Did, _Names, _Progress} <- Items]
                        }
                    }
            end;
        _ ->
            State
    end.

prepare_delivery_ack_flush(State, Scope) ->
    Cache = maps:get(delivery_acks, State),
    Backoff = maps:get(delivery_ack_backoff, State),
    Dids = delivery_ack_flush_dids(Scope, Cache, Backoff),
    {Items, Missing, Failed} = prepare_delivery_ack_items(
        Dids,
        Cache,
        maps:get(delivery_ack_missing, State),
        maps:get(delivery_ack_progress, State, #{})
    ),
    State1 = apply_delivery_ack_failures(Failed, State#{delivery_ack_missing => Missing}),
    log_delivery_ack_failures(Failed, State1),
    {Items, State1}.

prepare_delivery_ack_items(Dids, Cache, Missing0, Progress0) ->
    lists:foldl(
        fun(Did, {ItemsAcc, MissingAcc, FailedAcc}) ->
            Names = maps:get(Did, Cache),
            ProgressEntry = maps:find(Did, Progress0),
            case preflight_delivery_ack(Did, MissingAcc) of
                {flush, MissingAcc1} ->
                    {
                        [{Did, Names, ProgressEntry} | ItemsAcc],
                        MissingAcc1,
                        FailedAcc
                    };
                {retry, Reason, MissingAcc1} ->
                    {
                        ItemsAcc,
                        MissingAcc1,
                        [{Did, Reason} | FailedAcc]
                    }
            end
        end,
        {[], Missing0, []},
        Dids
    ).

flush_delivery_ack_item({Did, Names, ProgressEntry}) ->
    {Did, call_storage_flush(Did, Names, ProgressEntry)}.

wait_delivery_ack_worker(State) ->
    case maps:get(delivery_ack_worker, State, undefined) of
        undefined ->
            State;
        #{pid := Pid, ref := Ref, dids := Dids} ->
            receive
                {delivery_ack_flush_done, Pid, Results} ->
                    _ = erlang:demonitor(Ref, [flush]),
                    apply_delivery_ack_results(
                        Results, State#{delivery_ack_worker => undefined}
                    );
                {'DOWN', Ref, process, Pid, Reason} ->
                    delivery_ack_worker_exited(
                        Dids, Reason, State#{delivery_ack_worker => undefined}
                    )
            end
    end.

stop_delivery_ack_worker(State) ->
    case maps:get(delivery_ack_worker, State, undefined) of
        undefined ->
            State;
        #{pid := Pid, ref := Ref} ->
            _ = erlang:demonitor(Ref, [flush]),
            exit(Pid, kill),
            Ref1 = erlang:monitor(process, Pid),
            receive
                {'DOWN', Ref1, process, Pid, _} -> ok
            end,
            receive
                {delivery_ack_flush_done, Pid, _} -> ok
            after 0 ->
                ok
            end,
            State#{delivery_ack_worker => undefined}
    end.

delivery_ack_worker_exited(Dids, Reason, State) ->
    ?SLOG(warning, #{
        msg => "bcast_delivery_ack_worker_exited",
        shard => maps:get(shard, State),
        reason => Reason
    }),
    Cache = maps:get(delivery_acks, State),
    Failed = [
        {Did, ack_flush_worker_exited}
     || Did <- Dids,
        maps:is_key(Did, Cache)
    ],
    State1 = apply_delivery_ack_failures(Failed, State),
    log_delivery_ack_failures(Failed, State1),
    State1.

apply_delivery_ack_results(Results, State) ->
    {State1, Failed} = lists:foldl(
        fun
            ({Did, {ok, PK, Confirm, Action}}, {St, FailedAcc}) ->
                {apply_delivery_ack_success(Did, PK, Confirm, Action, St), FailedAcc};
            ({Did, {retry, Reason}}, {St, FailedAcc}) ->
                case maps:is_key(Did, maps:get(delivery_acks, St)) of
                    true ->
                        {set_delivery_ack_backoff(Did, Reason, St), [{Did, Reason} | FailedAcc]};
                    false ->
                        {St, FailedAcc}
                end
        end,
        {State, []},
        Results
    ),
    log_delivery_ack_failures(Failed, State1),
    State1.

apply_delivery_ack_success(Did, PK, Confirm, Action, State) ->
    Cache = maps:get(delivery_acks, State),
    case maps:find(Did, Cache) of
        error ->
            State;
        {ok, Current} ->
            {Confirmed, Rest} = delivery_ack_success_names(Confirm, Current),
            send_durable_confirmation(Did, PK, Confirmed),
            Cache1 =
                case map_size(Rest) of
                    0 -> maps:remove(Did, Cache);
                    _ -> Cache#{Did => Rest}
                end,
            Progress0 = maps:get(delivery_ack_progress, State, #{}),
            State#{
                delivery_acks => Cache1,
                delivery_ack_backoff => maps:remove(Did, maps:get(delivery_ack_backoff, State)),
                delivery_ack_missing => maps:remove(Did, maps:get(delivery_ack_missing, State)),
                delivery_ack_progress => update_delivery_ack_progress(Did, Action, Progress0)
            }
    end.

delivery_ack_success_names(clear, Current) ->
    {Current, #{}};
delivery_ack_success_names({persisted, DNs}, Current) ->
    Rest = maps:without(DNs, Current),
    case map_size(Rest) of
        0 -> {Current, #{}};
        _ -> {maps:with(DNs, Current), Rest}
    end.

apply_delivery_ack_failures(Failed, State) ->
    lists:foldl(
        fun({Did, Reason}, St) ->
            case maps:is_key(Did, maps:get(delivery_acks, St)) of
                true -> set_delivery_ack_backoff(Did, Reason, St);
                false -> St
            end
        end,
        State,
        Failed
    ).

set_delivery_ack_backoff(Did, Reason, State) ->
    Missing = maps:get(delivery_ack_missing, State),
    Due = delivery_ack_failure_due(Reason, Did, Missing),
    Backoff = maps:get(delivery_ack_backoff, State),
    State#{delivery_ack_backoff => maps:put(Did, Due, Backoff)}.

delivery_ack_failure_due(local_delivery_missing, Did, Missing) ->
    maps:get(Did, Missing, ack_now_ms()) + ?DELIVERY_ACK_LOCAL_MISS_MS;
delivery_ack_failure_due(_Reason, _Did, _Missing) ->
    ack_now_ms() + ?DELIVERY_ACK_FLUSH_RETRY_MS.

schedule_delivery_ack_flushes(State) ->
    reschedule_delivery_ack_retry(arm_delivery_ack_flush(State)).

log_delivery_ack_failures([], _State) ->
    ok;
log_delivery_ack_failures(Failed, State) ->
    ?SLOG(warning, #{
        msg => "bcast_delivery_ack_flush_failed_retry",
        shard => maps:get(shard, State),
        failed => length(Failed),
        sample => lists:sublist(lists:reverse(Failed), 5)
    }).

delivery_ack_flush_dids(normal, Cache, Backoff) when map_size(Backoff) =:= 0 ->
    maps:keys(Cache);
delivery_ack_flush_dids(normal, Cache, Backoff) ->
    [Did || Did := _ <- Cache, not is_map_key(Did, Backoff)];
delivery_ack_flush_dids(all, Cache, _Backoff) ->
    maps:keys(Cache);
delivery_ack_flush_dids(backoff, _Cache, Backoff) ->
    Now = ack_now_ms(),
    [Did || Did := Due <- Backoff, Due =< Now].

preflight_delivery_ack(Did, Missing) ->
    case local_delivery_exists(Did) of
        true ->
            {flush, maps:remove(Did, Missing)};
        false ->
            Observed = ack_now_ms(),
            First = maps:get(Did, Missing, Observed),
            Missing1 = maps:put(Did, First, Missing),
            case Observed - First >= ?DELIVERY_ACK_LOCAL_MISS_MS of
                true -> {flush, Missing1};
                false -> {retry, local_delivery_missing, Missing1}
            end;
        unavailable ->
            {retry, table_unavailable, Missing}
    end.

call_storage_flush(Did, Names, ProgressEntry) ->
    DNs = maps:keys(Names),
    BatchSize = map_size(Names),
    Mode = delivery_ack_flush_mode(Names, BatchSize, ProgressEntry),
    PK = delivery_product(Did),
    try emqx_bcast_storage:flush_delivery_acks(Did, DNs, Mode) of
        complete ->
            {ok, PK, clear, remove};
        pending when element(1, Mode) =:= incremental ->
            {ok, PK, {persisted, DNs}, {incremental, BatchSize}};
        {pending, Remaining, MarkerProgress} ->
            {ok, PK, {persisted, DNs}, {put, Remaining, MarkerProgress}};
        {error, not_found} ->
            {ok, PK, clear, remove};
        {error, StorageReason} ->
            {retry, StorageReason};
        Other ->
            {retry, {unexpected_result, Other}}
    catch
        Class:Exception -> {retry, {Class, Exception}}
    end.

delivery_ack_flush_mode(Names, Size, error) when Size > 0 ->
    fresh_flush_mode(Names, {fresh, 0});
delivery_ack_flush_mode(Names, Size, {ok, {Remaining, 1, {first, PriorSize}}}) when
    Size > 0, Size < Remaining
->
    fresh_flush_mode(Names, {fresh, PriorSize});
delivery_ack_flush_mode(Names, Size, {ok, {Remaining, Rows, {trusted, _} = Anchor}}) when
    Size > 0, Size < Remaining, Rows > 1
->
    fresh_flush_mode(Names, {incremental, Rows, Anchor});
delivery_ack_flush_mode(_Names, _Size, _ProgressEntry) ->
    full.

fresh_flush_mode(Names, Mode) ->
    maps:fold(
        fun
            (_DN, {fresh, Source}, Acc) when is_integer(Source) -> Acc;
            (_DN, _Sender, _Acc) -> full
        end,
        Mode,
        Names
    ).

update_delivery_ack_progress(Did, remove, Progress) ->
    maps:remove(Did, Progress);
update_delivery_ack_progress(Did, {incremental, BatchSize}, Progress) ->
    case maps:find(Did, Progress) of
        {ok, {Remaining, ExpectedMarkerRows, {trusted, _} = Anchor}} when
            Remaining > BatchSize, ExpectedMarkerRows > 1
        ->
            Progress#{Did => {Remaining - BatchSize, ExpectedMarkerRows + 1, Anchor}};
        _ ->
            maps:remove(Did, Progress)
    end;
update_delivery_ack_progress(Did, {put, Remaining, {MarkerRows, Anchor}}, Progress) when
    Remaining > 0,
    Anchor =/= undefined,
    is_map_key(Did, Progress) orelse map_size(Progress) < ?DELIVERY_ACK_PROGRESS_MAX
->
    Progress#{Did => {Remaining, MarkerRows, Anchor}};
update_delivery_ack_progress(Did, {put, _Remaining, _MarkerProgress}, Progress) ->
    maps:remove(Did, Progress).

%% Normal path only needs existence: an ets:lookup would copy the canonical
%% row, including every target device name, for each flushed delivery.
local_delivery_exists(Did) ->
    try ets:member(?TAB_MSG_REC, Did) of
        true -> true;
        false -> false
    catch
        _:_ -> unavailable
    end.

reschedule_delivery_ack_retry(State) ->
    Ref0 = maps:get(delivery_ack_retry_ref, State, undefined),
    ok = emqx_bcast_utils:cancel_timer(Ref0),
    case earliest_delivery_ack_backoff(State) of
        undefined ->
            State#{delivery_ack_retry_ref => undefined};
        Due ->
            Delay = max(0, Due - ack_now_ms()),
            Ref = erlang:start_timer(Delay, self(), retry_delivery_acks),
            State#{delivery_ack_retry_ref => Ref}
    end.

earliest_delivery_ack_backoff(State) ->
    maps:fold(
        fun
            (_Did, Due, undefined) -> Due;
            (_Did, Due, Earliest) -> min(Due, Earliest)
        end,
        undefined,
        maps:get(delivery_ack_backoff, State, #{})
    ).

ack_now_ms() ->
    erlang:monotonic_time(millisecond).

send_durable_confirmation(_Did, _PK, Names) when map_size(Names) =:= 0 ->
    ok;
send_durable_confirmation(Did, PK, Names) ->
    Groups = maps:fold(
        fun(DN, Sender, Acc) ->
            case ack_source(Sender) of
                undefined ->
                    Acc;
                Source ->
                    maps:update_with(Source, fun(DNs) -> [DN | DNs] end, [DN], Acc)
            end
        end,
        #{},
        Names
    ),
    maps:foreach(
        fun(Source, [First | Rest] = DNs) ->
            Target = shard_owner(Source),
            case Target =:= node() of
                true ->
                    local_cast(Source, {delivery_acks_durable, Did, PK, DNs});
                false ->
                    Pairs = [{Did, PK, First} | [{Did, DN} || DN <- Rest]],
                    cast_shard_to(Target, Source, {delivery_acks_durable, Did, Pairs})
            end
        end,
        Groups
    ).

forget_delivery_acks(Did, State) ->
    %% The delivery is gone (management delete, expiry or the legacy completed
    %% sweep). Confirm its source names through the existing durable-ACK
    %% notification so no device shard keeps retrying a dead delivery.
    Names = maps:get(Did, maps:get(delivery_acks, State), #{}),
    send_durable_confirmation(Did, undefined, Names),
    State#{
        delivery_acks => maps:remove(Did, maps:get(delivery_acks, State)),
        delivery_ack_backoff => maps:remove(Did, maps:get(delivery_ack_backoff, State)),
        delivery_ack_missing => maps:remove(Did, maps:get(delivery_ack_missing, State)),
        delivery_ack_progress => maps:remove(
            Did, maps:get(delivery_ack_progress, State, #{})
        )
    }.

%% Queued (not in-flight) entries left for the device after an ack.
queued_remaining(State, Key) ->
    Count = maps:get(Key, maps:get(counts, State), 0),
    Inflight = maps:size(maps:get(Key, maps:get(inflights, State), #{})),
    Count - Inflight > 0.

%%--------------------------------------------------------------------
%% Releases
%%--------------------------------------------------------------------

release_claim_local(PK, DN, Did, State) ->
    Key = {PK, DN},
    Key3 = {PK, DN, Did},
    Infl = maps:get(Key, maps:get(inflights, State), #{}),
    case maps:take(Key3, Infl) of
        error ->
            State;
        {Entry, Infl2} ->
            case maps:is_key(Key3, maps:get(entries, State)) of
                true ->
                    requeue_inflight(State, Key, [{Key3, Entry}]);
                false ->
                    clear_inflight(State, Key, Infl2)
            end
    end.

release_client_claims_local(PK, DN, Tag, State) ->
    Key = {PK, DN},
    Infl = maps:get(Key, maps:get(inflights, State), #{}),
    Released = [
        {Key3, Entry}
     || {Key3, Entry = {_Ts, EntryTag}} <- maps:to_list(Infl),
        EntryTag =:= Tag
    ],
    case Released of
        [] -> State;
        _ -> requeue_inflight(State, Key, Released)
    end.

%%--------------------------------------------------------------------
%% Batched release entry points (pull side)
%%--------------------------------------------------------------------

%% Async release fan-out without per-call spawns: group by index shard and
%% emit one gen_server cast (local) or emqx_rpc cast (remote) per shard.
%% Fire-and-forget; the shard handlers are idempotent and the claim lease
%% is the backstop for a lost cast. Releases grouped this way cost one
%% cast per shard per flush, not one spawn per release.
release_claims_async(Claims) ->
    lists:foreach(
        fun({Shard, Sub}) ->
            cast_shard(Shard, {release_batch, [{claim, PK, DN, Did} || {PK, DN, Did} <- Sub]})
        end,
        group_entries([{PK, DN, Did} || {PK, DN, Did} <- Claims])
    ),
    ok.

release_client_claims_async(Tags) ->
    lists:foreach(
        fun({Shard, Sub}) ->
            cast_shard(Shard, {release_batch, [{tag, PK, DN, Tag} || {PK, DN, Tag} <- Sub]})
        end,
        group_entries([{PK, DN, Tag} || {PK, DN, Tag} <- Tags])
    ),
    ok.

%% Synchronous release of client claims by tag (used when the caller needs
%% the release applied before the next claim round - e.g. release-then-
%% restage recovery paths). Routes per shard in parallel with a bounded
%% timeout; a failed leg is left to the claim lease.
release_client_claims_sync(Tags) ->
    lists:foreach(
        fun({Shard, Sub}) ->
            %% The release runs in a pull worker; a route exit (timeout /
            %% shard restarting) must not kill the worker, or the caller's
            %% re-stage signaling is lost. The claim lease is the backstop
            %% for a release that never lands.
            try route(Shard, {release_client_claims_batch, Sub}, ?SYNC_TIMEOUT_MS) of
                _ -> ok
            catch
                Error:Reason ->
                    ?SLOG(warning, #{
                        msg => "bcast_release_sync_leg_failed",
                        shard => Shard,
                        exception => Error,
                        reason => Reason,
                        entries => length(Sub)
                    })
            end
        end,
        group_entries([{PK, DN, Tag} || {PK, DN, Tag} <- Tags])
    ),
    ok.

%% Runs on the shard-owner node: cast straight into the local shard
%% gen_server (exported for emqx_rpc:cast).
-spec local_cast(non_neg_integer(), term()) -> ok.
local_cast(Shard, Msg) ->
    gen_server:cast(shard_name(Shard), Msg),
    ok.

cast_shard(Shard, Msg) ->
    cast_shard_to(shard_owner(Shard), Shard, Msg).

cast_shard_to(Target, Shard, Msg) ->
    case Target =:= node() of
        true ->
            local_cast(Shard, Msg);
        false ->
            emqx_rpc:cast(Target, ?MODULE, local_cast, [Shard, Msg])
    end,
    ok.
%%--------------------------------------------------------------------
%% Admission reservations (atomic global reserve + per-shard device check)
%%--------------------------------------------------------------------

%% Serialized admission: shard 0 reserves the global budget atomically
%% (update_counter returns the new value; overshoot rolls back) and each
%% device shard checks + reserves its own devices in its own process.
admit_local(PK, DNs, State) ->
    GlobalMax = emqx_bcast_config:get(max_pending_deliveries),
    PerDeviceMax = emqx_bcast_config:get(max_pending_deliveries_per_device),
    Len = length(DNs),
    case reserve_global_local(Len, GlobalMax) of
        {error, quota_exceeded} ->
            {{error, {quota_exceeded, []}}, State};
        ok ->
            Over = dispatch_check_devices(PK, DNs, PerDeviceMax, State),
            case Over of
                [] ->
                    {ok, dispatch_reserve(PK, DNs, State)};
                _ ->
                    %% Roll back the global reservation; no per-device
                    %% reservation was made.
                    release_global_local(Len),
                    {{error, {quota_exceeded, Over}}, State}
            end
    end.

check_devices_local(PK, DNs, PerDeviceMax, State) ->
    [
        DN
     || DN <- DNs,
        effective_count_local(State, {PK, DN}) + 1 > PerDeviceMax
    ].

reserve_devices(PK, DNs, Did, State = #{reserves := Reserves}) ->
    Slot = {Did, erlang:system_time(millisecond)},
    Updated = lists:foldl(
        fun(DN, Acc) ->
            Key = {PK, DN},
            Acc#{Key => [Slot | maps:get(Key, Acc, [])]}
        end,
        Reserves,
        DNs
    ),
    quota_local_update({3, length(DNs)}),
    State#{reserves => Updated}.

release_devices(PK, DNs, Did, State) ->
    lists:foldl(
        fun(DN, {St, Released}) ->
            {St1, Count} = reserve_dec(St, {PK, DN}, Did, exact),
            {St1, Released + Count}
        end,
        {State, 0},
        DNs
    ).

%% One reservation slot is consumed: the reserve row drops and the global
%% counter (which included the reservation) follows. append_entry then
%% adds +1 for the real index entry, so the net global change of an
%% admission -> promotion round trip is zero. Returns {NewState,
%% Decremented} (0/1); the caller batches the global counter change.
reserve_dec(State = #{reserves := Res}, Key, Did, Mode) ->
    Slots = maps:get(Key, Res, []),
    case lists:keytake(Did, 1, Slots) of
        false when Mode =:= allow_anonymous, Slots =/= [] ->
            reserve_dec(State, Key, undefined, exact);
        false ->
            {State, 0};
        {value, _, []} ->
            {State#{reserves => maps:remove(Key, Res)}, 1};
        {value, _, Rest} ->
            {State#{reserves => Res#{Key := Rest}}, 1}
    end.

reserve_count(State, Key) ->
    length(maps:get(Key, maps:get(reserves, State), [])).

%% The count a quota check must respect: index entries plus outstanding
%% admission reservations for the device.
effective_count_local(State, Key) ->
    pending_count_for_local(Key, State) + reserve_count(State, Key).

%%--------------------------------------------------------------------
%% Quota and reads
%%--------------------------------------------------------------------

exceeds_quota(_Count, infinity) ->
    false;
exceeds_quota(Count, Max) when is_integer(Max) ->
    Count > Max.

device_deliveries_local(Key, State) ->
    {ok, [Did || {Did, _State} <- device_entries(Key, State)]}.

device_delivery_entries_local(Key, State) ->
    {ok, device_entries(Key, State)}.

%% FIFO entries (queue order) then in-flight entries. Queue residuals
%% whose entries entry is gone are filtered out.
device_entries(Key = {PK, DN}, State) ->
    Q = maps:get(Key, maps:get(queues, State), queue:new()),
    Entries = maps:get(entries, State),
    Stored = [
        {Did, stored}
     || Did <- queue:to_list(Q),
        maps:is_key({PK, DN, Did}, Entries)
    ],
    Infl = maps:get(Key, maps:get(inflights, State), #{}),
    Pending = [
        {Did, pending_state(Ts, Tag)}
     || {{_, _, Did}, {Ts, Tag}} <- maps:to_list(Infl)
    ],
    Stored ++ Pending.

pending_state(Ts, undefined) ->
    {pending, Ts};
pending_state(Ts, ClaimTag) when is_integer(ClaimTag) ->
    {pending, Ts, ClaimTag}.

%% The quota ETS row lives on the owner node and is created at
%% activation; guard the read so a non-owner node or a pre-activation call
%% returns 0 instead of raising badarg on a missing table.
pending_count_local() ->
    try
        ets:lookup_element(?TAB_QUOTA_ETS, global, 2)
    catch
        error:badarg -> 0
    end.

pending_count_for_local(Key, State) ->
    maps:get(Key, maps:get(counts, State), 0).

%%--------------------------------------------------------------------
%% Management deletes and cleanup
%%--------------------------------------------------------------------

%% Runs on the delivery shard: rows are shared state, so any process may
%% run the transaction.
%% ACK/accounting, legacy meta and counter locks precede the canonical row,
%% matching old reporter transactions during rolling upgrades. The canonical
%% row is deleted last so an aborted transaction leaves it discoverable.
delete_delivery_rows_local(Did, _MsgId) ->
    Result =
        mnesia:transaction(
            fun() ->
                case delete_delivery_rows_tx(Did) of
                    [] ->
                        {error, not_found};
                    [_] ->
                        ok
                end
            end,
            20
        ),
    case Result of
        {atomic, ok} ->
            forget_delivery_acks_async([Did]),
            ok;
        {atomic, {error, not_found}} ->
            {error, not_found};
        {aborted, Reason} ->
            {error, Reason}
    end.

%% One chunk of per-delivery rows, deleted in a bounded transaction. Legacy
%% ACK/meta rows go first and the canonical delivery row last.
delete_delivery_rows_local(DeliveryIds) ->
    Result =
        mnesia:transaction(
            fun() ->
                lists:foreach(
                    fun(Did) ->
                        _ = delete_delivery_rows_tx(Did)
                    end,
                    DeliveryIds
                )
            end,
            20
        ),
    case Result of
        {atomic, _} ->
            forget_delivery_acks_async(DeliveryIds),
            ok;
        {aborted, Reason} ->
            {error, Reason}
    end.

delete_delivery_rows_tx(Did) ->
    _ = mnesia:lock({record, ?TAB_MSG_ACKED, Did}, write),
    _ = mnesia:lock({record, ?TAB_MSG_PART_ACCOUNTED, Did}, write),
    _ = mnesia:lock({record, ?TAB_MSG_META, Did}, write),
    _ = mnesia:lock({record, ?TAB_MSG_META_CNT, Did}, write),
    Rows = mnesia:read(?TAB_MSG_REC, Did, write),
    delete_locked_delivery_rows_tx(Did, Rows).

delete_locked_delivery_rows_tx(Did, Rows) ->
    mnesia:delete({?TAB_MSG_ACKED, Did}),
    mnesia:delete({?TAB_MSG_PART_ACCOUNTED, Did}),
    mnesia:delete({?TAB_MSG_META, Did}),
    mnesia:delete({?TAB_MSG_META_CNT, Did}),
    mnesia:delete({?TAB_MSG_REC, Did}),
    Rows.

forget_delivery_acks_async(DeliveryIds) ->
    Groups = lists:foldl(
        fun(Did, Acc) ->
            Shard = shard_of_delivery(Did),
            maps:update_with(Shard, fun(Dids) -> [Did | Dids] end, [Did], Acc)
        end,
        #{},
        DeliveryIds
    ),
    maps:foreach(
        fun(Shard, Dids) ->
            lists:foreach(
                fun(Did) -> cast_shard(Shard, {forget_delivery_acks, Did}) end,
                Dids
            )
        end,
        Groups
    ).

%% The message rows, deleted last and in one short transaction: until this
%% commits the message is still readable, so in-flight deliveries keep their
%% payload, and afterwards the promotion-time reuse check refuses to
%% re-create it.
delete_message_meta_rows_local(ApiId) ->
    case
        mnesia:transaction(
            fun() ->
                case mnesia:read(?TAB_MSG_API_ID, ApiId, write) of
                    [#bcast_message_api_id{msg_id = MsgId}] ->
                        case mnesia:read(?TAB_MSG, MsgId, write) of
                            [#bcast_message{content_hash = Hash, created_at = CreatedAt}] ->
                                mnesia:delete({?TAB_MSG, MsgId}),
                                mnesia:delete({?TAB_MSG_HASH, Hash}),
                                mnesia:delete({?TAB_MSG_API_ID, ApiId}),
                                mnesia:delete({?TAB_MSG_REG, MsgId}),
                                mnesia:delete({?TAB_MSG_ORDER, {CreatedAt, MsgId}}),
                                ok;
                            [] ->
                                ok
                        end;
                    [] ->
                        ok
                end
            end,
            20
        )
    of
        {atomic, _} -> ok;
        {aborted, Reason} -> {error, Reason}
    end.
%% Projection-only scan of expired deliveries. Returns tuples
%% {DeliveryId, MsgId, ProductKey, DeviceNames} instead of full records so
%% the caller heap never materializes the ~47KB payload rows. The scan is
%% bounded by Budget via ets:select/3's limit (mnesia:dirty_select on this
%% OTP has no limit option): a large expiry backlog is drained over
%% several cleanup ticks instead of one unbounded pass. bcast_msg is a
%% ram_copies mria table, so its backing ETS table is readable directly
%% (the same trick index_entry_valid/1 uses).
scan_expired_deliveries(Now) ->
    scan_expired_deliveries(Now, ?CLEANUP_BUDGET).

scan_expired_deliveries(Now, Budget) ->
    %% ets:select/3 returns '$end_of_table' when the table is empty (not
    %% a {Matches, Cont} tuple).
    case
        ets:select(
            ?TAB_MSG_REC,
            [
                {
                    #bcast_msg{
                        delivery_id = '$1',
                        msg_id = '$2',
                        product_key = '$3',
                        device_names = '$4',
                        expires_at = '$5',
                        _ = '_'
                    },
                    [{'<', '$5', Now}],
                    [{{'$1', '$2', '$3', '$4'}}]
                }
            ],
            Budget
        )
    of
        '$end_of_table' -> [];
        {Rows, _Continuation} -> Rows
    end.

%% Index removal for expired deliveries routes per shard in parallel
%% (remove_batch/1 groups by device shard internally).
dispatch_expired_index(Expired) ->
    %% Each removed per-device index entry is a logical delivery whose TTL
    %% expired before confirmation; acked devices were already removed at
    %% ack time, so the removed count equals the remaining unacked count.
    Removed = remove_batch([
        {ProductKey, DN, DeliveryId}
     || {DeliveryId, _MsgId, ProductKey, DeviceNames} <- Expired,
        DN <- DeviceNames
    ]),
    maybe_count_ttl_expired(Removed).

%% Batched mnesia deletes. One transaction per chunk (100 deliveries)
%% instead of one transaction per expired delivery.
delete_expired_deliveries_batched(Expired) ->
    lists:foreach(
        fun(Chunk) ->
            case
                mnesia:transaction(
                    fun() ->
                        lists:foreach(fun delete_one_expired_delivery_tx/1, Chunk)
                    end,
                    20
                )
            of
                {atomic, _} ->
                    forget_delivery_acks_async([DeliveryId || {DeliveryId, _, _, _} <- Chunk]),
                    ok;
                {aborted, Reason} ->
                    %% Log the abort (previously swallowed silently);
                    %% the next cleanup tick re-scans the expired rows.
                    ?SLOG(warning, #{
                        msg => "bcast_expired_delete_tx_aborted",
                        reason => Reason,
                        chunk_size => length(Chunk)
                    })
            end
        end,
        chunks(Expired, 100)
    ).

%% Legacy meta rows go first and the canonical delivery row last, so an
%% aborted transaction leaves the delivery discoverable for the next tick.
delete_one_expired_delivery_tx({DeliveryId, _MsgId, _ProductKey, _DeviceNames}) ->
    _ = delete_delivery_rows_tx(DeliveryId),
    ok.

chunks([], _N) ->
    [];
chunks(List, N) ->
    {Head, Tail} = lists:split(min(N, length(List)), List),
    [Head | chunks(Tail, N)].

%% Legacy fallback for old deliveries whose meta counter rows reached zero.
%% New deliveries never write those rows, so this only drains the old backlog.
cleanup_completed_deliveries() ->
    Completed = scan_completed_deliveries(?CLEANUP_BUDGET),
    Deleted = delete_completed_deliveries_batched(Completed),
    %% Only a row that this transaction actually deleted is gone. A lone zero
    %% counter without legacy meta may belong to a modern delivery that is
    %% still live: its ACK cache and source names must survive.
    forget_delivery_acks_async(Deleted),
    case Deleted of
        [] ->
            ok;
        _ ->
            ?SLOG(warning, #{
                msg => "bcast_completed_deliveries_reclaimed",
                count => length(Deleted),
                node => node()
            })
    end.

%% Coordinate the counter-linger sweep across every running core: the cleanup
%% leader runs it locally and asks each sibling core to sweep its own copy.
cleanup_completed_deliveries_everywhere() ->
    case emqx_bcast:core_nodes() of
        [] ->
            cleanup_completed_deliveries();
        Nodes ->
            lists:foreach(
                fun(Node) ->
                    case Node =:= node() of
                        true ->
                            ok = cleanup_completed_deliveries();
                        false ->
                            _ = emqx_rpc:call(
                                ?MODULE,
                                Node,
                                ?MODULE,
                                cleanup_completed_deliveries,
                                [],
                                ?SYNC_TIMEOUT_MS
                            ),
                            ok
                    end
                end,
                Nodes
            ),
            ok
    end.

scan_completed_deliveries(Budget) ->
    %% bcast_msg_meta_counter is a 3-tuple {bcast_msg_meta_counter, Did, N}.
    case
        ets:select(
            ?TAB_MSG_META_CNT,
            [
                {{?TAB_MSG_META_CNT, '$1', '$2'}, [{'=<', '$2', 0}], ['$1']}
            ],
            Budget
        )
    of
        '$end_of_table' -> [];
        {Rows, _Continuation} -> Rows
    end.

delete_completed_deliveries_batched(Dids) ->
    lists:append([
        case
            mnesia:transaction(
                fun() -> lists:filter(fun delete_one_completed_delivery_tx/1, Chunk) end,
                20
            )
        of
            {atomic, Results} ->
                Results;
            {aborted, Reason} ->
                %% The counter row was NOT deleted for this chunk, so the next
                %% cleanup tick re-scans it.
                ?SLOG(warning, #{
                    msg => "bcast_completed_delete_tx_aborted",
                    reason => Reason,
                    chunk_size => length(Chunk)
                }),
                []
        end
     || Chunk <- chunks(Dids, 100)
    ]).

%% Legacy ACK/meta/accounting locks precede the canonical row, matching old
%% reporter transactions during rolling upgrades. The row is deleted last.
delete_one_completed_delivery_tx(Did) ->
    Markers = mnesia:read(?TAB_MSG_ACKED, Did, write),
    Accounts = mnesia:read(?TAB_MSG_PART_ACCOUNTED, Did, write),
    Meta = mnesia:read(?TAB_MSG_META, Did, write),
    case {Meta, mnesia:read(?TAB_MSG_META_CNT, Did, write)} of
        {[#bcast_msg_meta{}], [#bcast_msg_meta_counter{counter = Count}]} when Count =< 0 ->
            cleanup_legacy_delivery_tx(Did, Markers, Accounts);
        {[], [#bcast_msg_meta_counter{counter = Count}]} when Count =< 0 ->
            mnesia:delete({?TAB_MSG_META_CNT, Did}),
            false;
        _ ->
            false
    end.

cleanup_legacy_delivery_tx(Did, Markers, Accounts) ->
    case mnesia:read(?TAB_MSG_REC, Did, write) of
        [] ->
            delete_locked_delivery_rows_tx(Did, []),
            false;
        [#bcast_msg{} = Delivery] ->
            Acked = emqx_bcast_storage:recovered_acked_devices(Delivery, Markers, Accounts),
            case emqx_bcast_storage:remaining_targets(Delivery, Acked) of
                0 ->
                    delete_locked_delivery_rows_tx(Did, [Delivery]),
                    true;
                Remaining ->
                    mnesia:write(#bcast_msg_meta_counter{delivery_id = Did, counter = Remaining}),
                    false
            end
    end.

%% Expired-message cleanup is also bounded by ?CLEANUP_BUDGET
%% (previously an unbounded full scan + per-row dirty_delete on every
%% cleanup tick). Remaining rows are picked up by the next tick.
cleanup_expired_messages_local(Now) ->
    Expired =
        case
            ets:select(
                ?TAB_MSG,
                [
                    {
                        #bcast_message{
                            msg_id = '$1',
                            content_hash = '$2',
                            api_msg_id = '$3',
                            expires_at = '$4',
                            created_at = '$5',
                            _ = '_'
                        },
                        [{'<', '$4', Now}],
                        [{{'$1', '$2', '$3', '$4', '$5'}}]
                    }
                ],
                ?CLEANUP_BUDGET
            )
        of
            '$end_of_table' -> [];
            {Rows, _Continuation} -> Rows
        end,
    %% Log the TTL sweep explicitly, with the expiry it acted on: without
    %% this a payload row disappearing because it expired looks identical to
    %% a row disappearing for any other reason.
    {Deleted, Refreshed} = delete_expired_messages(Expired, Now),
    lists:foreach(
        fun({MsgId, _ContentHash, ApiMsgId, ExpiresAt, _CreatedAt}) ->
            ?SLOG(debug, #{
                msg => "bcast_message_expired",
                msg_id => MsgId,
                api_msg_id => ApiMsgId,
                expires_at => ExpiresAt,
                now => Now
            })
        end,
        Deleted
    ),
    case Expired of
        [] ->
            ok;
        _ ->
            ?SLOG(warning, #{
                msg => "bcast_messages_expired",
                count => length(Expired),
                deleted => length(Deleted),
                %% Rows a concurrent create/refresh extended between the scan
                %% and the delete: left alone on purpose (see below).
                refreshed => Refreshed,
                now => Now,
                sample => lists:sublist(Deleted, 5),
                node => node()
            })
    end.

%% Delete the rows a scan collected, but only while each one is still the same
%% expired row. The scan is only a snapshot: a concurrent create or re-send of
%% the same content refreshes the row in place (RegisterMessage, a BatchPub
%% that resolves to the same hash), and deleting a refreshed payload together
%% with its hash and API-id rows would leave the delivery behind that refresh
%% without a message body.
%%
%% The deletes stay lock-free on purpose. This runs on the cleanup tick of the
%% leader core, and a transaction here would take write locks on the message
%% and hash rows that promotion needs first, then hold them while its commit
%% queues behind whatever mnesia_tm is already carrying - the same
%% lock-then-wait shape that collapsed broadcast throughput before (see
%% docs/2026-09-11-perf-rootcause-ack-flush.md). Instead every delete is an
%% equality delete of a record read a moment earlier: a row that changed in
%% between simply does not match and stays, and the derived rows carry this
%% message's own ids, so a refresh that wrote new ones cannot be hit either.
%% Returns the deleted rows, so the caller can log them, and the number left
%% to the refresh.
-spec delete_expired_messages(
    [{binary(), binary(), binary(), integer(), integer()}], integer()
) -> {[{binary(), binary(), binary(), integer(), integer()}], non_neg_integer()}.
delete_expired_messages(Expired, Now) ->
    {DeletedRev, Refreshed} = lists:foldl(
        fun(Row, {Deleted, Left}) ->
            case delete_expired_message(Row, Now) of
                true -> {[Row | Deleted], Left};
                false -> {Deleted, Left + 1}
            end
        end,
        {[], 0},
        Expired
    ),
    {lists:reverse(DeletedRev), Refreshed}.

delete_expired_message({MsgId, Hash, ApiMsgId, ExpiresAt, CreatedAt}, Now) ->
    %% The exact expiry the scan saw: a refresh that extended the row in the
    %% meantime changed it, and the equality delete below then matches nothing.
    case mnesia:dirty_read(?TAB_MSG, MsgId) of
        [#bcast_message{expires_at = ExpiresAt} = Row] when ExpiresAt =< Now ->
            %% Derived rows first, each identified by this message's own keys,
            %% then the message row last - the order the management cascade
            %% delete uses, so a rebuild never sees an order or hash row whose
            %% message is already gone.
            delete_message_rows(MsgId, Hash, ApiMsgId, CreatedAt, Row),
            %% Those deletes are value-matching and lock-free, so a refresh can
            %% commit in between: it keeps this MessageId and relies on the
            %% index rows, which by then are the rows we just removed (a
            %% refresh that lands after this read but before the deletes had
            %% its own rewrite overtaken). Put them back rather than leave a
            %% live message whose content index is gone - the next
            %% registration of the same content would then hand out a
            %% different MessageId for identical content.
            case mnesia:dirty_read(?TAB_MSG, MsgId) of
                [] ->
                    true;
                [#bcast_message{} = Live] ->
                    _ = restore_message_rows(Live),
                    false
            end;
        _ ->
            false
    end.

%% Key-based deletes for the derived rows, like the management cascade does.
%% `dirty_delete_object/1` matches the WHOLE record, so a record built without
%% every field matches nothing and the row leaks quietly: the registration row
%% carries the timestamp its writer stored, and the order row has a
%% `placeholder` field no writer currently sets - one writer away from the
%% same silent no-op. Only the message row keeps the value-matching delete,
%% which is what protects a refresh that landed in between.
delete_message_rows(MsgId, Hash, ApiMsgId, CreatedAt, Row) ->
    _ = mnesia:dirty_delete({?TAB_MSG_HASH, Hash}),
    _ = mnesia:dirty_delete({?TAB_MSG_API_ID, ApiMsgId}),
    _ = mnesia:dirty_delete({?TAB_MSG_REG, MsgId}),
    _ = mnesia:dirty_delete({?TAB_MSG_ORDER, {CreatedAt, MsgId}}),
    _ = mnesia:dirty_delete_object(Row),
    ok.

%% Rewrite the rows that make a live message findable, after a reap removed
%% them under a refresh. Idempotent: the keys are the message's own ids, which a
%% TTL refresh does not change (it only bumps expires_at).
restore_message_rows(#bcast_message{
    msg_id = MsgId,
    api_msg_id = ApiMsgId,
    content_hash = Hash,
    created_at = CreatedAt
}) ->
    _ = mnesia:dirty_write(#bcast_message_hash{hash = Hash, msg_id = MsgId}),
    _ = mnesia:dirty_write(#bcast_message_api_id{api_msg_id = ApiMsgId, msg_id = MsgId}),
    _ = mnesia:dirty_write(#bcast_message_order{key = {CreatedAt, MsgId}}),
    _ = mnesia:dirty_write(#bcast_message_reg{
        msg_id = MsgId,
        registered_at = erlang:system_time(second)
    }),
    ok.

%% Reservations whose intake node died (queue entry lost with the node)
%% expire here so the quota counter does not leak them forever.
cleanup_stale_reservations(State = #{reserves := Res}) ->
    Cutoff = erlang:system_time(millisecond) - ?RESERVE_TTL_MS,
    {Kept, Expired} = maps:fold(
        fun(Key, Slots, {Acc, Count}) ->
            case [Slot || {_, Ts} = Slot <- Slots, Ts >= Cutoff] of
                [] -> {Acc, Count + length(Slots)};
                Live -> {Acc#{Key => Live}, Count + length(Slots) - length(Live)}
            end
        end,
        {#{}, 0},
        Res
    ),
    quota_update(-Expired),
    State#{reserves => Kept}.

%% Last-resort repair for index entries whose delivery (or message)
%% record disappeared through a crash window or management delete. States
%% are preserved for valid entries.
%%
%% The scan is BOUNDED: at scale a full pass over the queues costs a
%% queue head pop/push per device; the old ETS full-scan stalled the
%% owner gen_server for minutes at a time. Each cleanup tick inspects at
%% most ?ORPHAN_SCAN_BUDGET device heads via a rotating cursor, so a full
%% coverage pass spreads over many ticks - fine for a last-resort repair
%% (the claim path already drops lazily-deleted and stale entries).
cleanup_orphan_index_local(State) ->
    Keys = maps:keys(maps:get(queues, State)),
    case Keys of
        [] ->
            State;
        _ ->
            N = length(Keys),
            Start = maps:get(orphan_cursor, State, 0) rem N,
            Budget = min(?ORPHAN_SCAN_BUDGET, N),
            {Pre, Post} = lists:split(Start, Keys),
            Rotated = Post ++ Pre,
            Chunk = lists:sublist(Rotated, Budget),
            Now = erlang:system_time(millisecond),
            State1 = lists:foldl(
                fun(Key, St) -> cleanup_orphan_head(Key, Now, St) end,
                State,
                Chunk
            ),
            State1#{orphan_cursor => (Start + Budget) rem N}
    end.

%% Inspect one device's FIFO head: lazily-deleted residuals and stale
%% entries are dropped, valid entries are put back in place.
%%
%% A missing local delivery/message row is ambiguous while the entry is
%% fresh: a concurrent promotion on the peer core may still be replicating its
%% transaction (mria lag). The claim path already refuses to drop such an entry
%% (see maybe_drop_stale/6); this last-resort repair has to apply the same rule,
%% because dropping a committed delivery here takes the message out of the
%% index for good - the device then hears nothing about it until the message
%% TTL expires, and nothing logs the loss.
cleanup_orphan_head(Key = {PK, DN}, Now, State) ->
    Entries = maps:get(entries, State),
    Q = maps:get(Key, maps:get(queues, State), queue:new()),
    case queue:out(Q) of
        {empty, _} ->
            State;
        {{value, Did}, Q2} ->
            Key3 = {PK, DN, Did},
            case maps:find(Key3, Entries) of
                error ->
                    %% Lazy residual: drop.
                    save_queue(State, Key, Q2);
                {ok, {Ts, _Attempts}} ->
                    case index_entry_valid(Did) of
                        true ->
                            save_queue(State, Key, queue:in_r(Did, Q2));
                        false when Now - Ts < ?REPLICATION_LAG_MS ->
                            %% Fresh entry, invisible row: keep it at the head
                            %% and let a later pass re-check it.
                            save_queue(State, Key, queue:in_r(Did, Q2));
                        false ->
                            State1 = remove_did(State, Key, Key3),
                            quota_update(-1),
                            save_queue(State1, Key, Q2)
                    end
            end
    end.

%% Direct ETS reads on the owner's local ram_copies replica: this runs
%% inside the owner gen_server on the drain hot path budget, so bypass the
%% mnesia dirty-queue machinery. The canonical delivery row and the payload
%% are what a claim needs; both lookups project a single key so the large
%% device list and payload are never copied.
index_entry_valid(Did) ->
    try
        case ets:lookup_element(?TAB_MSG_REC, Did, #bcast_msg.msg_id, undefined) of
            undefined -> false;
            MsgId -> ets:member(?TAB_MSG, MsgId)
        end
    catch
        error:badarg ->
            true
    end.

%%--------------------------------------------------------------------
%% Per-device dispatch from a coordinator handler (shard 0): the local
%% shard's part runs inline with the current State, siblings are called
%% directly (all shards live on the owner node). Each returns the new
%% State (the local part is the only thing that changes it).
%%--------------------------------------------------------------------

dispatch_check_devices(PK, DNs, Max, State) ->
    MyShard = maps:get(shard, State),
    lists:append([
        case Shard =:= MyShard of
            true -> check_devices_local(PK, Sub, Max, State);
            false -> route(Shard, {check_devices, PK, Sub, Max}, ?SYNC_TIMEOUT_MS)
        end
     || {Shard, Sub} <- group_devices(PK, DNs)
    ]).

dispatch_reserve(PK, DNs, State) ->
    MyShard = maps:get(shard, State),
    lists:foldl(
        fun({Shard, Sub}, St) ->
            case Shard =:= MyShard of
                true ->
                    reserve_devices(PK, Sub, undefined, St);
                false ->
                    _ = route(Shard, {reserve_devices, PK, Sub}, ?SYNC_TIMEOUT_MS),
                    St
            end
        end,
        State,
        group_devices(PK, DNs)
    ).

dispatch_release(PK, DNs, State) ->
    MyShard = maps:get(shard, State),
    lists:foldl(
        fun({Shard, Sub}, St) ->
            case Shard =:= MyShard of
                true ->
                    {St2, Delta} = release_devices(PK, Sub, undefined, St),
                    quota_update(-Delta),
                    St2;
                false ->
                    _ = route(Shard, {release_devices, PK, Sub}, ?SYNC_TIMEOUT_MS),
                    St
            end
        end,
        State,
        group_devices(PK, DNs)
    ).
