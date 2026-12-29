%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_bcast_pull_shard).

-behaviour(gen_server).

%% Per-node device-pull shards: each shard gen_server is the single-writer
%% owner of one per-client state row (claim round / unacked window) for
%% its partition of devices; heavy work (claim, deliver, release) is
%% off-boxed to emqx_bcast_pull_worker_pool. Hooks cast directly into the
%% shard gen_server with the protocol tuples handled below.
%%
%% The three legacy tables (bcast_unacked / bcast_want_next_stage /
%% bcast_claim_inflight) are merged into ONE per-client state table per
%% shard (bcast_client_state_<S>), so every client event costs one ETS
%% lookup + one update instead of up to three lookups. The same row
%% carries the per-device in-flight window (window=1) and the single
%% outstanding claim round, which keeps the window bookkeeping atomic in a
%% single writer. Ack confirmations carry a remaining-queued flag from the
%% core, so a freed window slot refills immediately instead of waiting for
%% the next trigger.

-export([
    start_link/1,
    shard_count/0,
    shard_name/1,
    shard_of/2,
    cast_client/3,
    before_subscribe/2,
    tab/2,
    qos0_deliver_local/4,
    qos1_core_trigger_local/3,
    check_expired_local/2,
    inflight_entries/1,
    begin_pools_restart/0,
    worker_pools_restarted/1,
    ack_applied/1,
    deliver_results_remote/3
]).

%% Worker tasks.
-export([
    do_want_next/3,
    do_find_qos0_targets/5,
    do_commit_deliveries/2,
    do_deliver_qos0/1,
    do_deliver_qos0_and_ack/7,
    do_release_claim/3,
    do_release_client_claims/3,
    do_release_tags_confirm/2
]).

%% gen_server callbacks.
-export([
    init/1,
    handle_call/3,
    handle_cast/2,
    handle_info/2,
    terminate/2,
    code_change/3
]).

-include("emqx_bcast.hrl").
-include_lib("emqx/include/logger.hrl").

%% Node-local pull shards. One partition per scheduler keeps the per-shard
%% reduction budget comfortably below the process wall; on machines with
%% more schedulers than the former fixed count each partition owns fewer
%% rows and the sweep full-table scan (and the GC it triggers) shrinks,
%% while on fewer-scheduler machines the partitions are wider and the
%% scan per shard grows (total sweep work per node is unchanged - every
%% row is scanned once per sweep). Keep in sync with emqx_bcast_ack_shard
%% so acks from one pull partition stay together.

-define(WAIT_SUB(Mark), ((Mark) =:= subscribe orelse (Mark) =:= subscribe_restage)).
-define(WAKE(Origin), ((Origin) =:= wake orelse (Origin) =:= wake_restage)).
-define(TAB_STATE(Shard), tab(Shard, bcast_client_state)).
%% Per-shard bookkeeping table for the flush path. Counting claim rounds
%% by scanning the state table (one row per online client on the
%% partition) made every claim/ack/refill event a full-table pass and
%% wedged the shard mailbox at 800k connected devices. The claim counter
%% is maintained with O(1) ets:update_counter on every claim/clear and
%% reconciled from the row table by the periodic sweep.
-define(TAB_CNT(Shard), tab(Shard, bcast_pull_counters)).
-define(WORKER_POOL, emqx_bcast_pull_worker_pool).
-define(POOL_RESTART_WATCHDOG_MS, 30000).
%% How long begin_pools_restart/0 waits for a shard to snapshot its inflight
%% marks. The snapshot itself is trivial, so a shard that does not answer
%% within this budget is busy or wedged, and the restart aborts (the shards
%% that did begin are told to abort) instead of holding the config callback
%% that triggered it - the dashboard config save - open indefinitely.
-define(POOL_RESTART_BEGIN_TIMEOUT_MS, 5000).
-define(POOL_RESTART_RETRY_MS, 1000).

%% Max pending claim entries one flush tick submits; the remainder stays
%% queued for the next tick. Small batches keep the claim task quantum
%% (and with it the core server-pool mailbox depth) small: a 2000-entry
%% flush made one claim task occupy a pool worker for the whole per-shard
%% serialization of the batch.
-define(FLUSH_MAX_ENTRIES, 500).

%% Claim flush cadence: 2ms (was 10ms). With per-device windows the
%% ack-to-refill latency is the per-device drain rate limiter.
-define(FLUSH_MS, 2).

%% How many deferred clients one sweep pass retries. The deferrals live on
%% the client rows themselves (one flag per client), so there is no queue to
%% overflow and no entry can be dropped; the bound here only keeps a single
%% sweep pass short, and the log below reports the depth of the pass.
-define(REARM_SWEEP_MAX, 256).

%% Retry cadence when the worker pool is unavailable (flush gate).
-define(FLUSH_RETRY_BACKOFF_MS, 1000).

%% Backoff after a flush round whose task submissions were dropped (pool
%% wedged): retry the still-pending batch after this delay instead of
%% letting the immediate re-arm spin a no-op flush loop that starves the
%% rest of the mailbox.
-define(FLUSH_FAIL_BACKOFF_MS, 50).

%% Sweep cadence for claim rounds whose async result never came back
%% (dropped cast, core node down, claim worker killed mid-flight): 5s
%% with a 10s stale age (the claim legs themselves time out at 5s). The
%% sweep also runs the periodic full-scan reconcile of the claim counter,
%% so the interval balances recovery latency against the O(partition
%% rows) pass.
-define(CLAIM_STALE_SWEEP_MS, 5000).
-define(CLAIM_STALE_AGE_MS, 10000).
%% A mixed-version peer may ignore restage until the old claim lease expires.
%% Keep retrying beyond that lease, but do not turn an empty-row restage into
%% an unbounded sweep task forever.
-define(RESTAGE_MAX_AGE_MS, 300000).

%% An ack-in-flight mark whose core-applied confirmation never arrives
%% would hold the per-device window closed forever. The sweep expires
%% marks older than this TTL, releases the core claim and re-claims the
%% client (at-least-once redelivery). Set far above the normal ack round
%% trip so only a lost confirmation ever triggers it.
-define(ACK_INFLIGHT_TTL_MS, 30_000).

%% Release accumulation: releases are collected in the gen_server state
%% and flushed as grouped casts (one per index shard) either when the
%% batch reaches this size or on a short timer - never one spawn/cast
%% per release.
-define(RELEASE_FLUSH_COUNT, 128).
-define(RELEASE_FLUSH_MS, 3).

-record(state, {
    shard = 0,
    flush_timer = undefined,
    %% Claim entries written to their rows but not yet submitted to the
    %% claim workers; the flush drains this list in bounded batches.
    pending = [],
    mons = #{},
    pools_restarting = false,
    deferred_deliveries = [],
    restart_watchdog = undefined,
    restart_owner = undefined,
    deferred_retry = undefined,
    deferred_retry_count = 0,
    release_timer = undefined,
    release_tags = [],
    release_claims = [],
    %% Where the next deferred-claim sweep starts inside the (stable) fold
    %% order of the row table. Rotating the batch keeps a cap-saturated shard
    %% from retrying the same head of the set on every pass, which would
    %% starve every marked client behind ?REARM_SWEEP_MAX.
    rearm_cursor = 0,
    capped = #{}
}).

%%--------------------------------------------------------------------
%% API
%%--------------------------------------------------------------------

-spec start_link(non_neg_integer()) -> gen_server:start_ret().
start_link(Shard) ->
    gen_server:start_link({local, shard_name(Shard)}, ?MODULE, [Shard], []).

-spec shard_count() -> pos_integer().
shard_count() ->
    erlang:system_info(schedulers_online).

-spec shard_name(non_neg_integer()) -> atom().
shard_name(Shard) ->
    list_to_atom("emqx_bcast_pull_shard_" ++ integer_to_list(Shard)).

%% Route a client to its node-local shard: phash2 over {ProductKey,
%% DeviceName} (the same key tuple the index owner hashes, but with a
%% node-local range of schedulers_online). Every event for one client
%% (hooks, ack, trigger, deliver_results) must reach the same local shard
%% so the window and the claim round stay single-writer.
-spec shard_of(binary(), binary()) -> non_neg_integer().
shard_of(ProductKey, ClientId) ->
    erlang:phash2({ProductKey, ClientId}, shard_count()).

-spec cast_client(binary(), binary(), term()) -> ok.
cast_client(ProductKey, ClientId, Msg) ->
    gen_server:cast(shard_name(shard_of(ProductKey, ClientId)), Msg).

%% Per-shard ETS table name.
-spec tab(non_neg_integer(), atom()) -> atom().
tab(Shard, Base) ->
    list_to_atom(atom_to_list(Base) ++ "_" ++ integer_to_list(Shard)).

-spec qos0_deliver_local(binary(), [binary()] | undefined, binary(), binary()) -> ok.
qos0_deliver_local(ProductKey, DeviceNames, TopicTemplate, Payload) ->
    lists:foreach(
        fun({Shard, Sub}) ->
            gen_server:cast(
                shard_name(Shard),
                {qos0_deliver, ProductKey, Sub, TopicTemplate, Payload}
            )
        end,
        group_devices(ProductKey, DeviceNames)
    ).

-spec qos1_core_trigger_local(binary(), [binary()], binary()) -> ok.
qos1_core_trigger_local(ProductKey, DeviceNames, TopicTemplate) ->
    lists:foreach(
        fun({Shard, Sub}) ->
            gen_server:cast(
                shard_name(Shard),
                {qos1_core_trigger, ProductKey, Sub, TopicTemplate}
            )
        end,
        group_devices(ProductKey, DeviceNames)
    ).

%% Queue the check behind subscription events that a delayed shard has
%% yet to process. The index and payload may already be gone by then.
check_expired_local(#{product_key := PK} = Batch, Names) ->
    Local = [DN || DN <- Names, local_channel(DN) =/= error],
    lists:foreach(
        fun({Shard, Devices}) ->
            gen_server:cast(shard_name(Shard), {check_expired, Batch, Devices})
        end,
        group_devices(PK, Local)
    ).

%% Split a device list into per-shard groups. undefined (PubBroadcast) is
%% handled by ONE shard: the product-wide device scan cannot be
%% partitioned cheaply, so broadcasting undefined to all shards
%% multiplied the full registry scan by the shard count. PubBroadcast is
%% a low-frequency entry, so one shard's sequential scan is fine.
group_devices(_ProductKey, undefined) ->
    [{0, undefined}];
group_devices(ProductKey, DeviceNames) ->
    lists:foldr(
        fun(DN, Acc) ->
            Shard = shard_of(ProductKey, DN),
            case lists:keyfind(Shard, 1, Acc) of
                {Shard, List} -> lists:keyreplace(Shard, 1, Acc, {Shard, [DN | List]});
                false -> [{Shard, [DN]} | Acc]
            end
        end,
        [],
        DeviceNames
    ).

-spec begin_pools_restart() ->
    {ok, [{binary(), pos_integer(), binary()}]} | {error, restart_in_progress}.
begin_pools_restart() ->
    Results = [
        begin
            try
                gen_server:call(
                    shard_name(Shard), begin_pools_restart, ?POOL_RESTART_BEGIN_TIMEOUT_MS
                )
            of
                {ok, Marks} -> {ok, Marks};
                {error, restart_in_progress} = E -> E
            catch
                %% No shard process (not started, or gone): nothing to restart.
                exit:{noproc, _} -> {ok, []};
                exit:{normal, _} -> {ok, []};
                %% Busy or wedged: abort rather than hold the caller open. The
                %% shard's own restart watchdog covers the case where it picks
                %% this call up after the timeout.
                exit:{timeout, _} -> {error, {shard_timeout, Shard}}
            end
        end
     || Shard <- lists:seq(0, shard_count() - 1)
    ],
    case [E || {error, _} = E <- Results] of
        [] ->
            {ok, lists:append([M || {ok, M} <- Results])};
        [E | _] ->
            lists:foreach(
                fun
                    ({Shard, {ok, _Marks}}) ->
                        gen_server:cast(shard_name(Shard), {abort_pools_restart});
                    ({_Shard, _}) ->
                        ok
                end,
                lists:zip(lists:seq(0, shard_count() - 1), Results)
            ),
            E
    end.

%% Snapshot of the claim rounds in flight on this shard (rows with a
%% claim set) - used by begin_pools_restart so no mark can slip in
%% between the snapshot and worker termination.
-spec inflight_entries(non_neg_integer()) -> [{binary(), pos_integer(), binary()}].
inflight_entries(Shard) ->
    try
        [
            {Row#bcast_client_state.clientid, Tag, Row#bcast_client_state.product_key}
         || Row <- ets:tab2list(?TAB_STATE(Shard)),
            {Tag, _Ts} <- [Row#bcast_client_state.claim],
            Tag =/= undefined
        ]
    catch
        error:badarg -> []
    end.

-spec worker_pools_restarted([{binary(), pos_integer(), binary()}]) -> ok.
worker_pools_restarted(Marks) ->
    Groups = lists:foldr(
        fun({ClientId, _Tag, ProductKey} = Mark, Acc) ->
            Shard = shard_of(ProductKey, ClientId),
            case lists:keyfind(Shard, 1, Acc) of
                {Shard, List} -> lists:keyreplace(Shard, 1, Acc, {Shard, [Mark | List]});
                false -> [{Shard, [Mark]} | Acc]
            end
        end,
        [],
        Marks
    ),
    %% Every shard entered the restart state on begin_pools_restart, so
    %% every shard must get the completion cast - including shards with no
    %% marks to replay. Otherwise an idle shard keeps pools_restarting set
    %% until the watchdog, stalling flush_buffer3 and rejecting further
    %% restarts in the meantime.
    lists:foreach(
        fun(Shard) ->
            SubMarks = proplists:get_value(Shard, Groups, []),
            gen_server:cast(shard_name(Shard), {worker_pools_restarted, SubMarks})
        end,
        lists:seq(0, shard_count() - 1)
    ).

%%--------------------------------------------------------------------
%% Worker tasks
%%--------------------------------------------------------------------

-spec do_want_next(non_neg_integer(), node(), [map()]) -> ok.
do_want_next(Shard, Core, Entries) ->
    %% Subscription filters are read from the per-client state row's cache
    %% (maintained by the session.subscribed/unsubscribed/resumed hooks),
    %% so the claim no longer reads EMQX's global subscription tables per
    %% claim. The topics travel with the claim request so the core claim tx
    %% can skip entries the device is not subscribed to. An empty cache
    %% yields no topics and the claim returns no_more.
    Entries1 = [
        M#{topics => cached_topics(Shard, M)}
     || M <- Entries
    ],
    Marks = [inflight_mark(M) || M <- Entries],
    %% Fire-and-forget want_next: the pull worker must not block on the
    %% whole claim round trip. Claim execution stays in the core's server
    %% worker pool; its result is routed back to this node's pull_shard
    %% by deliver_results_remote/3 through the same deliver_results +
    %% generation-mark path.
    try
        case Core =:= node() of
            true ->
                emqx_bcast_pull_server_pool:want_next_async(Shard, node(), Entries1, Marks);
            false ->
                %% Ownership already excludes cores without a running plugin
                %% (see emqx_bcast:core_nodes/0), but a peer can stop between
                %% that decision and this cast. Checked dispatch instead of
                %% fire-and-forget: casting into a node whose module is gone
                %% raises `undef` only in the peer's log, and the marks would
                %% stay pinned until their lease expired.
                case emqx_bcast:is_ready_core(Core) of
                    true ->
                        emqx_rpc:cast(
                            Core,
                            emqx_bcast_pull_server_pool,
                            want_next_async,
                            [Shard, node(), Entries1, Marks]
                        );
                    false ->
                        emqx_bcast_metrics:qos1_claim_unready_core(),
                        ?SLOG(warning, #{
                            msg => "bcast_claim_target_without_plugin",
                            core => Core,
                            note =>
                                "marks released; the device is claimed again when the core is ready"
                        }),
                        gen_server:cast(shard_name(Shard), {deliver_results, [], Marks})
                end
        end
    catch
        Error:Reason ->
            ?SLOG(warning, #{
                msg => "bcast_want_next_async_submit_failed",
                exception => Error,
                reason => Reason
            }),
            %% The request never left; release the batch's marks so the
            %% client window is not stalled (the entries are re-claimed by
            %% the recovery paths).
            gen_server:cast(shard_name(Shard), {deliver_results, [], Marks})
    end,
    ok.

%% An empty row has no confirmed subscriptions. The broker may already
%% list a filter while the channel is still processing SUBSCRIBE.
cached_topics(Shard, #{clientid := ClientId, product_key := ProductKey, pid := Pid}) ->
    case ets:lookup(?TAB_STATE(Shard), {ProductKey, ClientId}) of
        [#bcast_client_state{pid = Pid, topics = Topics}] -> Topics;
        _ -> []
    end.

resume_topics(Subs, At, _Pid, _Tab, _Key) when is_map(Subs) ->
    subscription_topics(maps:to_list(Subs), At);
resume_topics(undefined, At, Pid, Tab, Key) ->
    %% Older resume events carry no snapshot. Retain known QoS when
    %% the broker has no readable options during takeover.
    case {(observed_row(Key, Pid))#bcast_client_state.topics, ets:lookup(Tab, Key)} of
        {[], [#bcast_client_state{topics = Prev}]} ->
            [resume_topic(T, At) || T <- Prev];
        {Topics, _} ->
            Topics
    end.

resume_topic({Filter, Qos}, At) -> {Filter, Qos, At};
resume_topic(Topic, At) -> setelement(3, Topic, At).

%% A client connected before plugin startup has no cached filters. Capture
%% its confirmed set before the broker exposes an in-progress SUBSCRIBE.
-spec before_subscribe(binary(), binary()) -> ok.
before_subscribe(PK, DN) ->
    Tab = ?TAB_STATE(shard_of(PK, DN)),
    maybe
        false ?= ets:member(Tab, {PK, DN}),
        ok ?= authorize_client_event(PK, DN, self()),
        ets:insert_new(Tab, observed_row({PK, DN}, self()))
    end,
    ok.

%% The channel may have installed its pre-SUBSCRIBE snapshot during the read.
initial_row(Tab, Key, Pid) ->
    Observed = observed_row(Key, Pid),
    case ets:lookup(Tab, Key) of
        [#bcast_client_state{pid = Pid} = Row] -> Row;
        _ -> Observed
    end.

%% A plugin restart can leave a connected client without a cached row.
observed_row({PK, DN}, Pid) ->
    Info = emqx_cm:get_chan_info(DN, Pid),
    Subs =
        case Info of
            #{session := #{impl := emqx_persistent_session_ds, subscriptions := Filters}} ->
                maps:to_list(Filters);
            _ ->
                emqx_broker:subscriptions(Pid)
        end,
    Row = new_client_row(PK, DN, Pid, subscription_topics(Subs, emqx_bcast_utils:now_sec())),
    case Info of
        #{session := #{is_persistent := true}} -> Row#bcast_client_state{rearm_at = await_ping};
        _ -> Row
    end.

subscription_topics(Subs, At) ->
    [
        subscription(Filter, Qos, At, maps:get(sub_props, Opts, #{}))
     || {Filter, Sub} <- Subs,
        Opts <- [subscription_options(Sub)],
        {ok, Qos} <- [emqx_bcast_utils:sub_qos(Opts)]
    ].

subscription_options(#{subopts := Opts}) -> Opts;
subscription_options(Opts) -> Opts.

subscription(Filter, Qos, At, #{'Subscription-Identifier' := Id}) ->
    {Filter, Qos, At, Id};
subscription(Filter, Qos, At, _) ->
    {Filter, Qos, At}.

upsert_topic(Filter, Qos, At, Props, Topics) ->
    Since =
        case lists:keyfind(Filter, 1, Topics) of
            Old when tuple_size(Old) >= 3 -> min(element(3, Old), At);
            _ -> At
        end,
    lists:keystore(Filter, 1, Topics, subscription(Filter, Qos, Since, Props)).

%% Deliver one QoS1 delivery descriptor. The descriptor is a transient
%% worker-side map; the state table only keeps the much smaller unacked
%% window ({Did, AckInFlight} entries) needed for PUBACK matching and
%% release.
deliver_pending_one(
    #{
        clientid := ClientId,
        delivery_id := Did,
        product_key := PK,
        topic := Topic,
        payload := Payload,
        pid := Pid,
        attempts := Attempts,
        sub_id := SubId
    }
) ->
    case session_holds_channel(ClientId, Pid) andalso is_process_alive(Pid) of
        true ->
            Msg = emqx_message:make(
                Did,
                ?APP,
                ?QOS_1,
                Topic,
                Payload,
                #{},
                #{?BCAST_DELIVERY_ID => Did, ?BCAST_PRODUCT_KEY => PK}
            ),
            send_capped(Pid, Msg, SubId),
            count_send(Attempts);
        false ->
            fail_pending_delivery(ClientId, Did, PK)
    end.

count_send(Attempts) ->
    emqx_bcast_metrics:qos1_delivered(),
    case Attempts >= 2 of
        true -> emqx_bcast_metrics:qos1_redelivered();
        false -> ok
    end.

%% The session uses the delivery filter to look up mutable subscription options.
%% An empty filter preserves the committed QoS and identifier across a resubscribe.
send_capped(Pid, Msg, undefined) ->
    Pid ! #deliver{topic = <<>>, message = Msg};
send_capped(Pid, Msg, SubId) ->
    send_capped(
        Pid,
        emqx_message:set_header(properties, #{'Subscription-Identifier' => SubId}, Msg),
        undefined
    ).

fail_pending_delivery(ClientId, DeliveryId, ProductKey) ->
    gen_server:cast(
        shard_name(shard_of(ProductKey, ClientId)),
        {deliver_failed, ProductKey, ClientId, DeliveryId}
    ),
    ok.

-type qos0_target() :: {pid(), binary(), binary(), binary(), binary(), map()}.
-spec do_deliver_qos0([qos0_target() | {pid(), binary(), binary(), binary(), binary()}]) -> ok.
do_deliver_qos0(Targets) ->
    lists:foreach(fun deliver_qos0/1, Targets).

deliver_qos0({Pid, PK, DN, Topic, Payload}) ->
    deliver_qos0({Pid, PK, DN, Topic, Payload, #{}});
deliver_qos0({Pid, _PK, DN, Topic, Payload, Props}) ->
    case session_holds_channel(DN, Pid) of
        true ->
            send_capped(
                Pid,
                emqx_message:make(?APP, ?QOS_0, Topic, Payload),
                maps:get('Subscription-Identifier', Props, undefined)
            );
        false ->
            ok
    end.

%% Resolve QoS0 fanout targets in a worker: for each target device, look
%% up its channel pid and check the subscription by reading EMQX's own
%% subscription tables (emqx_broker:subscriptions/1) instead of a plugin
%% mirror. DeviceNames = undefined means product-wide (PubBroadcast),
%% handled by ONE shard (group_devices/2 sends it only to shard 0).
-spec do_find_qos0_targets(
    non_neg_integer(), binary(), [binary()] | undefined, binary(), binary()
) -> [qos0_target()].
do_find_qos0_targets(_Shard, ProductKey, DeviceNames, TopicTemplate, Payload) ->
    Devices =
        case DeviceNames of
            undefined ->
                emqx_bcast:lookup_devices_by_product(ProductKey);
            _ ->
                lists:filtermap(
                    fun(DeviceName) ->
                        case emqx_bcast:lookup_device({ProductKey, DeviceName}) of
                            {ok, Pid} -> {true, {DeviceName, Pid}};
                            {error, not_found} -> false
                        end
                    end,
                    DeviceNames
                )
        end,
    %% Expand the productKey placeholder once for the whole fanout; only
    %% the per-device deviceName replacement runs inside the loop.
    Partial = emqx_bcast_utils:replace_product_key(TopicTemplate, ProductKey),
    lists:filtermap(
        fun({DeviceName, Pid}) ->
            Topic = emqx_bcast_utils:expand_topic_partial(Partial, DeviceName),
            case sub_match(Pid, Topic) of
                {value, {_, Opts}} ->
                    Props = maps:get(sub_props, Opts, #{}),
                    {true, {Pid, ProductKey, DeviceName, Topic, Payload, Props}};
                false ->
                    false
            end
        end,
        Devices
    ).

%% Session-holder check against EMQX's authoritative channel registry.
%% emqx_cm:lookup_channels/1 is global, so this also covers a takeover
%% where the new channel lives on another node while the local device
%% registry still contains the old pid.
session_holds_channel(ClientId, Pid) ->
    emqx_cm:is_channel_connected(Pid) andalso lists:member(Pid, emqx_cm:lookup_channels(ClientId)).

sub_match(Pid, Topic) ->
    is_process_alive(Pid) andalso
        lists:search(
            fun({Filter, _}) -> emqx_topic:match(Topic, Filter) end,
            emqx_broker:subscriptions(Pid)
        ).

-spec do_deliver_qos0_and_ack(
    binary(), pid(), binary(), binary(), binary(), binary(), pos_integer()
) ->
    ok.
do_deliver_qos0_and_ack(ClientId, Pid, Topic, Payload, DeliveryId, ProductKey, Attempts) ->
    deliver_auto_ack(#{
        clientid => ClientId,
        pid => Pid,
        topic => Topic,
        payload => Payload,
        delivery_id => DeliveryId,
        product_key => ProductKey,
        attempts => Attempts,
        sub_id => undefined
    }).

deliver_auto_ack(
    #{
        clientid := ClientId,
        delivery_id := DeliveryId,
        product_key := ProductKey,
        topic := Topic,
        payload := Payload,
        pid := Pid,
        attempts := Attempts,
        sub_id := SubId
    } = Entry
) ->
    case session_holds_channel(ClientId, Pid) of
        true ->
            Msg = emqx_message:make(?APP, ?QOS_0, Topic, Payload),
            send_capped(Pid, Msg, SubId),
            count_send(Attempts),
            emqx_bcast_metrics:qos1_auto_acked(),
            %% Route through the same pull {ack} entry point: the core-applied
            %% confirmation unblocks the next delivery.
            emqx_bcast_pull_shard:cast_client(
                ProductKey, ClientId, {ack, ClientId, DeliveryId, ProductKey}
            );
        false when is_map_key(claim_tag, Entry) ->
            %% Auto-ACK has no window entry. Release only this claim generation.
            Tag = maps:get(claim_tag, Entry),
            emqx_bcast_index_owner:release_client_claims_async([{ProductKey, ClientId, Tag}]);
        false ->
            fail_pending_delivery(ClientId, DeliveryId, ProductKey)
    end.

-spec do_release_claim(binary(), binary(), binary()) -> ok.
do_release_claim(ProductKey, ClientId, DeliveryId) ->
    %% Synchronous release of one claim (runs in a pull worker; used by
    %% the commit-time failure paths that must release before any retry
    %% claim of the same delivery).
    _ = emqx_bcast_index_owner:release_claim(ProductKey, ClientId, DeliveryId),
    ok.

-spec do_release_client_claims(binary(), binary(), pos_integer()) -> ok.
do_release_client_claims(ProductKey, ClientId, ClaimTag) ->
    %% Synchronous tag release used by the release-then-reclaim recovery
    %% paths (sweep, pool restart, failed claim rounds).
    _ = emqx_bcast_index_owner:release_client_claims_sync([{ProductKey, ClientId, ClaimTag}]),
    ok.

%% Worker task: release a batch of claim rounds by tag (synchronously, so
%% a later claim round cannot race the release), then signal the shard to
%% re-claim the clients whose rounds are gone. Runs on the pull worker
%% pool - never inside the shard gen_server.
-spec do_release_tags_confirm(non_neg_integer(), [{binary(), pos_integer(), binary()}]) -> ok.
do_release_tags_confirm(Shard, Marks) ->
    Tags = [{PK, C, Tag} || {C, Tag, PK} <- Marks],
    _ = emqx_bcast_index_owner:release_client_claims_sync(Tags),
    %% Batch re-arm cast (one message per release batch, not per mark).
    gen_server:cast(
        shard_name(Shard),
        {claim_released_batch, [{C, PK} || {C, _Tag, PK} <- Marks]}
    ),
    ok.

%%--------------------------------------------------------------------
%% gen_server callbacks
%%--------------------------------------------------------------------

init([Shard]) ->
    ok = ensure_state_table(?TAB_STATE(Shard)),
    ok = ensure_counter_table(Shard),
    _ = erlang:send_after(?CLAIM_STALE_SWEEP_MS, self(), sweep_stale_claims),
    {ok, #state{shard = Shard}}.

handle_call(begin_pools_restart, _From, State = #state{pools_restarting = true}) ->
    {reply, {error, restart_in_progress}, State};
handle_call(begin_pools_restart, {Caller, _Tag}, State) ->
    %% Atomically stop new flushes and snapshot the current claim rounds.
    %% No mark can be created between this snapshot and worker
    %% termination. Monitor the restart caller so an early death
    %% self-heals; the timer is only a backstop.
    ok = cancel_deferred_retry(State#state.deferred_retry),
    State0 = State#state{deferred_retry = undefined, deferred_retry_count = 0},
    MRef = monitor(process, Caller),
    Timer = erlang:send_after(
        ?POOL_RESTART_WATCHDOG_MS, self(), pools_restart_watchdog
    ),
    {reply, {ok, inflight_entries(State#state.shard)}, State0#state{
        pools_restarting = true,
        restart_watchdog = Timer,
        restart_owner = {MRef, Caller}
    }};
handle_call(_Request, _From, State) ->
    {reply, ok, State}.

handle_cast({client_connected, DN, Pid, PK, At, Subs}, State) ->
    emqx_bcast:register_device(PK, DN, Pid),
    Tab = ?TAB_STATE(State#state.shard),
    Topics = resume_topics(Subs, At, Pid, Tab, {PK, DN}),
    State1 = adopt_client_generation(PK, DN, Pid, State),
    ets:update_element(Tab, {PK, DN}, [
        {#bcast_client_state.topics, Topics}, {#bcast_client_state.rearm_at, await_ping}
    ]),
    {noreply, monitor_client(DN, Pid, PK, State1)};
handle_cast({client_connected, ClientId, Pid, ProductKey}, State) ->
    emqx_bcast:register_device(ProductKey, ClientId, Pid),
    State1 = adopt_client_generation(ProductKey, ClientId, Pid, State),
    {noreply, monitor_client(ClientId, Pid, ProductKey, State1)};
handle_cast({client_disconnected, ClientId, Pid, ProductKey}, State) ->
    {noreply, cleanup_client(ClientId, Pid, ProductKey, State)};
handle_cast({topic_added, ClientId, Pid, ProductKey, TopicFilter, Qos}, State) ->
    handle_cast(
        {topic_added, ClientId, Pid, ProductKey, TopicFilter, Qos, emqx_bcast_utils:now_sec()},
        State
    );
handle_cast({topic_added, DN, Pid, PK, Filter, Qos, At}, State) ->
    handle_cast({topic_added, DN, Pid, PK, Filter, Qos, At, #{}}, State);
handle_cast({topic_added, ClientId, Pid, ProductKey, TopicFilter, Qos, At, Props}, State) ->
    %% session.subscribed fired (post-commit): cache the filter so the
    %% claim path no longer reads emqx_broker:subscriptions/1 per claim.
    case accept_client_event(ProductKey, ClientId, Pid, State) of
        stale ->
            {noreply, State};
        {ok, State1} ->
            Shard = State#state.shard,
            case ets:lookup(?TAB_STATE(Shard), {ProductKey, ClientId}) of
                [#bcast_client_state{pid = Pid} = Row] ->
                    Topics = upsert_topic(
                        TopicFilter, Qos, At, Props, Row#bcast_client_state.topics
                    ),
                    set_topics(Shard, Row, Topics),
                    {noreply, maybe_claim(ProductKey, ClientId, Pid, State1)};
                _ ->
                    {noreply, State}
            end
    end;
handle_cast({topic_removed, ClientId, Pid, ProductKey, TopicFilter}, State) ->
    %% session.unsubscribed fired (post-commit): drop the cached filter.
    Shard = State#state.shard,
    case accept_client_event(ProductKey, ClientId, Pid, State) of
        stale ->
            ok;
        {ok, _State1} ->
            case ets:lookup(?TAB_STATE(Shard), {ProductKey, ClientId}) of
                [#bcast_client_state{pid = Pid} = Row] ->
                    Topics = lists:keydelete(TopicFilter, 1, Row#bcast_client_state.topics),
                    set_topics(Shard, Row, Topics);
                _ ->
                    ok
            end
    end,
    {noreply, State};
handle_cast({resume, ClientId, Pid, ProductKey}, State) ->
    handle_cast(
        {client_connected, ClientId, Pid, ProductKey, emqx_bcast_utils:now_sec(), undefined}, State
    );
handle_cast({ping, ClientId, Pid, ProductKey}, State) ->
    Tab = ?TAB_STATE(State#state.shard),
    Key = {ProductKey, ClientId},
    emqx_bcast:register_device(ProductKey, ClientId, Pid),
    %% Keep the common idle ping independent of the number of subscriptions.
    case ets:lookup_element(Tab, Key, #bcast_client_state.rearm_at, missing) of
        missing ->
            {noreply, claim_observed(Tab, Key, Pid, State)};
        await_ping ->
            case ets:lookup_element(Tab, Key, #bcast_client_state.pid) of
                Pid ->
                    ets:update_element(Tab, Key, {#bcast_client_state.rearm_at, restage_mark()}),
                    {noreply, maybe_claim(ProductKey, ClientId, Pid, State)};
                _ ->
                    {noreply, State}
            end;
        Mark when ?WAIT_SUB(Mark) ->
            {noreply, maybe_claim(ProductKey, ClientId, Pid, State)};
        _ ->
            {noreply, State}
    end;
handle_cast({ack, ClientId, DeliveryId, ProductKey}, State) ->
    %% Pull is the ack entry point and forwards to core only AFTER the
    %% local window entry is transitioned to ack-in-flight (real PUBACK).
    %% The entry then stays until the core-applied confirmation comes
    %% back, so duplicate PUBACKs can never double-count. Auto-ack from
    %% the QoS0 path has no window entry and does not create one.
    case mark_ack_in_flight(ProductKey, ClientId, DeliveryId) of
        pending -> ok;
        _ -> emqx_bcast_ack_shard:ack(ProductKey, ClientId, DeliveryId)
    end,
    {noreply, State};
handle_cast({ack_applied_batch, Pairs}, State) ->
    Shard = State#state.shard,
    State1 = lists:foldl(
        fun
            ({ClientId, ProductKey, {duplicate, DeliveryId}, RemQueued}, St) ->
                Taken = take_ack_in_flight(ProductKey, ClientId, DeliveryId),
                More =
                    Taken =:= wake orelse RemQueued =:= true orelse
                        (RemQueued =:= unknown andalso Taken =/= false),
                refill(ProductKey, ClientId, More, Shard, St);
            ({ClientId, ProductKey, DeliveryId, RemQueued}, St) ->
                Taken = take_ack_in_flight(ProductKey, ClientId, DeliveryId),
                case Taken of
                    false -> ok;
                    _ -> emqx_bcast_metrics:qos1_acked()
                end,
                refill(ProductKey, ClientId, Taken =:= wake orelse RemQueued, Shard, St)
        end,
        State,
        Pairs
    ),
    {noreply, State1};
handle_cast({qos0_deliver, ProductKey, DeviceNames, TopicTemplate, Payload}, State) ->
    %% The per-device online + subscription check runs in a worker: it
    %% reads emqx_broker:subscriptions(Pid) per device and must not block
    %% the gen_server on a large fanout.
    Shard = State#state.shard,
    submit_to_worker(fun() ->
        Targets = do_find_qos0_targets(Shard, ProductKey, DeviceNames, TopicTemplate, Payload),
        case Targets of
            [] ->
                ok;
            _ ->
                emqx_bcast_metrics:qos0_delivery_count(length(Targets)),
                do_deliver_qos0(Targets)
        end
    end),
    {noreply, State};
handle_cast({check_expired, Batch, Devices}, State) ->
    #{product_key := PK, delivery_id := Did, topic_template := Tpl, expires_at := End} = Batch,
    Tab = ?TAB_STATE(State#state.shard),
    lists:foreach(
        fun(DN) ->
            maybe
                [#bcast_client_state{pid = Pid, topics = Topics}] ?= ets:lookup(Tab, {PK, DN}),
                true ?= emqx_cm:is_channel_connected(Pid),
                Topic = emqx_bcast_utils:expand_topic(Tpl, PK, DN),
                true ?= emqx_bcast_index_owner:subscribed_before(Topic, Topics, End),
                emqx_bcast_log_throttle:pull_timeout(PK, DN, Did, End)
            end
        end,
        Devices
    ),
    {noreply, State};
handle_cast({qos1_core_trigger, ProductKey, DeviceNames, _TopicTemplate}, State) ->
    %% Claim want_next from the (PK, DN) list. The only per-device work is
    %% one local device-registry lookup plus one state-row claim update;
    %% subscription matching is intentionally deferred to the claim path.
    State1 = lists:foldl(
        fun(DeviceName, St) ->
            case trigger_device_pid(ProductKey, DeviceName) of
                {ok, Pid} ->
                    claim_next(DeviceName, Pid, ProductKey, trigger, St);
                error ->
                    St
            end
        end,
        State,
        DeviceNames
    ),
    {noreply, maybe_flush_buffer3(State1)};
handle_cast({deliver_results, Results, Marks}, State = #state{pools_restarting = true}) ->
    %% Workers are being torn down; keep this batch for replay after the
    %% replacement pools are running instead of clearing marks and then
    %% dropping the fill/deliver submissions into a dead pool.
    Deferred = State#state.deferred_deliveries,
    {noreply, State#state{deferred_deliveries = [{results, Results, Marks} | Deferred]}};
handle_cast({deliver_results, Results, Marks}, State) ->
    {noreply, dispatch_deliver_results(Results, Marks, State)};
handle_cast({worker_pools_restarted, Marks}, State) ->
    ok = emqx_bcast_utils:cancel_timer(State#state.restart_watchdog),
    ok = cancel_deferred_retry(State#state.deferred_retry),
    ok = cancel_restart_owner(State#state.restart_owner),
    State0 = State#state{
        pools_restarting = false,
        restart_watchdog = undefined,
        restart_owner = undefined,
        deferred_retry = undefined,
        deferred_retry_count = 0
    },
    %% The worker supervisors were restarted while one or more want_next
    %% workers may have been killed mid-RPC. Release those generations by
    %% tag and re-claim after the release has completed on core, so the
    %% replay claim cannot see the old entry still pending.
    Shard = State#state.shard,
    Live = [
        Mark
     || Mark = {C, Tag, PK} <- Marks,
        clear_row_claim(PK, C, Tag) =:= ok
    ],
    case Live of
        [] ->
            ok;
        _ ->
            submit_to_worker(fun() -> do_release_tags_confirm(Shard, Live) end)
    end,
    State1 = maybe_replay_deferred(State0),
    {noreply, maybe_flush_buffer3(State1)};
handle_cast({abort_pools_restart}, State = #state{pools_restarting = true}) ->
    %% Reset a begin_pools_restart that was aborted because a sibling
    %% shard reported restart_in_progress (the restart owner owns the
    %% marks snapshot then; we must not release anything here). Replay
    %% any deferred deliver_results batches.
    ok = emqx_bcast_utils:cancel_timer(State#state.restart_watchdog),
    ok = cancel_restart_owner(State#state.restart_owner),
    ok = cancel_deferred_retry(State#state.deferred_retry),
    State0 = State#state{
        pools_restarting = false,
        restart_watchdog = undefined,
        restart_owner = undefined,
        deferred_retry = undefined,
        deferred_retry_count = 0
    },
    State1 = maybe_replay_deferred(State0),
    {noreply, maybe_flush_buffer3(State1)};
handle_cast({abort_pools_restart}, State) ->
    {noreply, State};
handle_cast({claim_released, ClientId, ProductKey}, State) ->
    %% A claim round was released (pool restart / sweep / failed round):
    %% re-claim the client so its backlog keeps draining.
    Shard = State#state.shard,
    {noreply, reclaim_online(ProductKey, ClientId, Shard, State)};
handle_cast({claim_released_batch, Clients}, State) ->
    %% Batch re-arm after a multi-mark release: ONE cast for the whole
    %% batch instead of one {claim_released} cast per mark - a failed
    %% claim round at scale used to flood the shard mailbox with one
    %% re-arm message per client.
    Shard = State#state.shard,
    State1 = lists:foldl(
        fun({ClientId, ProductKey}, St) ->
            reclaim_online(ProductKey, ClientId, Shard, St)
        end,
        State,
        Clients
    ),
    {noreply, State1};
handle_cast({deliver_failed, ProductKey, ClientId, DeliveryId}, State) ->
    %% The deliver worker found the channel pid dead: drop the window
    %% entry (if it is still the same delivery) and release the core
    %% claim so it does not sit as an unacked tombstone blocking the
    %% window forever.
    Shard = State#state.shard,
    case ets:lookup(?TAB_STATE(Shard), {ProductKey, ClientId}) of
        [#bcast_client_state{} = Row] ->
            case lists:keytake(DeliveryId, 1, Row#bcast_client_state.inflight) of
                {value, {DeliveryId, false}, Rest} ->
                    State1 = release_claims_later(
                        State, [{ProductKey, ClientId, {unsent, DeliveryId}}]
                    ),
                    row_put(Shard, Row#bcast_client_state{inflight = Rest}),
                    {noreply, State1};
                _ ->
                    {noreply, State}
            end;
        [] ->
            {noreply, State}
    end;
handle_cast({retry_client, ClientId, ProductKey}, State) ->
    %% A delivery could not be committed (payload lag, session race): its
    %% claim was released synchronously by the worker; re-claim the
    %% client so the next claim round retries it.
    Shard = State#state.shard,
    {noreply, reclaim_online(ProductKey, ClientId, Shard, State)};
handle_cast(Msg, State) ->
    ?SLOG(warning, #{msg => "bcast_pull_shard_unexpected_cast", message => Msg}),
    {noreply, State}.

handle_info(pools_restart_watchdog, State = #state{pools_restarting = true}) ->
    ?SLOG(error, #{
        msg => "bcast_pools_restart_watchdog_fired",
        deferred_deliveries => length(State#state.deferred_deliveries)
    }),
    ok = cancel_restart_owner(State#state.restart_owner),
    ok = cancel_deferred_retry(State#state.deferred_retry),
    State0 = State#state{
        pools_restarting = false,
        restart_watchdog = undefined,
        restart_owner = undefined,
        deferred_retry = undefined,
        deferred_retry_count = 0
    },
    State1 = maybe_replay_deferred(State0),
    {noreply, maybe_flush_buffer3(State1)};
handle_info({retry_deferred, Token}, State = #state{deferred_retry = {Token, _Timer}}) ->
    {noreply, maybe_replay_deferred(State#state{deferred_retry = undefined})};
handle_info({retry_deferred, _StaleToken}, State) ->
    {noreply, State};
handle_info(flush_buffer3, State = #state{pools_restarting = true}) ->
    %% Keep pending entries until the replacement pools are running.
    ok = emqx_bcast_utils:cancel_timer(State#state.flush_timer),
    {noreply, State#state{flush_timer = undefined}};
handle_info(flush_buffer3, State) ->
    ok = emqx_bcast_utils:cancel_timer(State#state.flush_timer),
    %% Gate the flush on pool availability BEFORE taking entries: if the
    %% worker pool is down (restart window) the submitted tasks would be
    %% dropped and the claim rounds taken here would never be cleared
    %% (window stall + state leak). Keep everything pending and re-arm.
    case emqx_bcast_utils:pool_available(?WORKER_POOL) of
        false ->
            ?SLOG(warning, #{
                msg => "bcast_flush_deferred_pool_unavailable",
                pending => length(State#state.pending)
            }),
            {noreply, State#state{
                flush_timer = erlang:send_after(
                    ?FLUSH_RETRY_BACKOFF_MS, self(), flush_buffer3
                )
            }};
        true ->
            flush_buffer3_available(State)
    end;
handle_info(flush_releases, State) ->
    {noreply, flush_releases(State#state{release_timer = undefined})};
handle_info(
    {'DOWN', MRef, process, Pid, Reason},
    State = #state{restart_owner = {MRef, Pid}}
) ->
    ?SLOG(error, #{
        msg => "bcast_pools_restart_caller_died",
        reason => Reason
    }),
    ok = emqx_bcast_utils:cancel_timer(State#state.restart_watchdog),
    ok = cancel_deferred_retry(State#state.deferred_retry),
    State0 = State#state{
        pools_restarting = false,
        restart_watchdog = undefined,
        restart_owner = undefined,
        deferred_retry = undefined,
        deferred_retry_count = 0
    },
    State1 = maybe_replay_deferred(State0),
    {noreply, maybe_flush_buffer3(State1)};
handle_info({'DOWN', Ref, process, Pid, _Reason}, State) ->
    case maps:take(Ref, State#state.mons) of
        {{Pid, ClientId, ProductKey}, Mons} ->
            State1 = cleanup_client(ClientId, Pid, ProductKey, State),
            emqx_bcast_ack_shard:client_down(ProductKey, ClientId),
            {noreply, State1#state{mons = Mons}};
        error ->
            {noreply, State}
    end;
handle_info(retry_capped, State = #state{shard = Shard, capped = Capped}) ->
    Slots = ?CLAIM_ROUND_CAP - claim_round_count(Shard),
    case Slots > 0 andalso not State#state.pools_restarting of
        false ->
            erlang:send_after(?FLUSH_FAIL_BACKOFF_MS, self(), retry_capped),
            {noreply, State};
        true ->
            Batch = lists:sublist(maps:keys(Capped), min(Slots, ?FLUSH_MAX_ENTRIES)),
            State1 = lists:foldl(
                fun({PK, DN} = Key, St) ->
                    case row_rearm_at(?TAB_STATE(Shard), Key) of
                        {_, Origin} when Origin =:= cap; Origin =:= restage ->
                            reclaim_online(PK, DN, Shard, St);
                        _ ->
                            St
                    end
                end,
                State,
                Batch
            ),
            Rest = maps:without(Batch, Capped),
            map_size(Rest) > 0 andalso erlang:send_after(?FLUSH_MS, self(), retry_capped),
            {noreply, State1#state{capped = Rest}}
    end;
handle_info(sweep_stale_claims, State = #state{pools_restarting = false}) ->
    %% Release claim rounds whose async result never came back (dropped
    %% emqx_rpc cast, core node down, claim worker killed between submit
    %% and reply). Release-then-reclaim keeps the backlog draining.
    _ = erlang:send_after(?CLAIM_STALE_SWEEP_MS, self(), sweep_stale_claims),
    {noreply, sweep_stale_marks(State)};
handle_info(sweep_stale_claims, State) ->
    %% Defer during a pool restart: worker_pools_restarted replays the
    %% marks.
    _ = erlang:send_after(?CLAIM_STALE_SWEEP_MS, self(), sweep_stale_claims),
    {noreply, State};
handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, _State) ->
    ok.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

%%--------------------------------------------------------------------
%% Client state rows
%%--------------------------------------------------------------------

ensure_state_table(Name) ->
    emqx_bcast_utils:ensure_ets(Name, [
        named_table,
        public,
        set,
        {keypos, #bcast_client_state.key},
        {read_concurrency, true},
        {write_concurrency, true}
    ]).

ensure_counter_table(Shard) ->
    Name = ?TAB_CNT(Shard),
    case ets:info(Name) of
        undefined ->
            _ = ets:new(Name, [named_table, public, set, {write_concurrency, true}]),
            true = ets:insert(Name, [{claim, 0}]),
            ok;
        _ ->
            ok
    end.

cnt_get(Shard, Key) ->
    try ets:lookup_element(?TAB_CNT(Shard), Key, 2) of
        N when is_integer(N) -> N;
        _ -> 0
    catch
        error:badarg -> 0
    end.

cnt_inc(Shard, Key, Delta) ->
    try ets:update_counter(?TAB_CNT(Shard), Key, {2, Delta}) of
        _ -> ok
    catch
        error:badarg -> ok
    end.

cnt_put(Shard, Key, Value) ->
    try ets:insert(?TAB_CNT(Shard), {Key, Value}) of
        _ -> ok
    catch
        error:badarg -> ok
    end.

bump_claim(Shard, Delta) -> cnt_inc(Shard, claim, Delta).

%% Minimum spacing between two enqueues of the same client. The sweep drain
%% deletes an entry before it retries it, so a client whose retry failed is
%% re-queued by that retry rather than by a duplicate here; the interval only
%% keeps a burst of refusals for one client from rewriting the row and, more
%% importantly, bounds a client whose entries stay unclaimable (for example a
%% device that never subscribes to the delivery topic) to one probe per
%% interval instead of a spin.
-define(REARM_MIN_INTERVAL_MS, 5000).

%% Mark the client as needing another claim attempt: its round was refused by
%% the per-shard cap, or the core answered that nothing was claimable while
%% the client still holds live entries. Both leave the client idle
%% (claim = undefined, window empty), which is exactly the state the
%% stale-claim sweep does NOT revisit, so without this the backlog would sit
%% until TTL. Runs on those failure paths only, so the steady state pays
%% nothing; the mark lives on the client row and the sweep retries a bounded
%% batch per pass.
note_claim_deferred(Shard, ProductKey, ClientId) ->
    %% A core that still holds entries while the window came back empty is a
    %% normal transient (subscription commit or payload replication lag), not
    %% backpressure, so it is marked as such and only logged at debug level.
    note_claim_deferred(Shard, ProductKey, ClientId, residual, undefined).

%% The origin separates a claim refused by the per-shard round cap (worth
%% alerting on) from that transient, and `PendingRow` carries the row a
%% refused round was about to write: a round that is refused never writes its
%% row, so the mark has to create it here or the deferral would have nowhere
%% to live.
note_claim_deferred(Shard, ProductKey, ClientId, Origin, PendingRow) ->
    Tab = ?TAB_STATE(Shard),
    Key = {ProductKey, ClientId},
    Now = erlang:system_time(millisecond),
    Mark = {Now, Origin},
    case ets:lookup(Tab, Key) of
        [#bcast_client_state{rearm_at = Pending}] when
            Origin =:= residual, ?WAIT_SUB(Pending)
        ->
            ok;
        [#bcast_client_state{rearm_at = {Last, Previous}}] when
            not (Origin =:= cap andalso Previous =:= residual),
            is_integer(Last),
            Now - Last < ?REARM_MIN_INTERVAL_MS
        ->
            ok;
        [#bcast_client_state{rearm_at = Current}] ->
            %% The flag is on the row, not in a separate queue, so it cannot
            %% be dropped when the backpressure episode is large: the row
            %% already exists for every client that can reach this path.
            true = ets:update_element(
                Tab,
                Key,
                {#bcast_client_state.rearm_at, preserve_restage(Current, Mark)}
            ),
            ok;
        [] when PendingRow =/= undefined ->
            true = ets:insert(
                Tab,
                PendingRow#bcast_client_state{
                    rearm_at = preserve_restage(PendingRow#bcast_client_state.rearm_at, Mark)
                }
            ),
            ok;
        [] ->
            %% No row and nothing pending means no window and no claim for
            %% this {PK, ClientId} (unsubscribed or taken over between the
            %% failed round and this mark), so there is no client left to
            %% wake up.
            ?SLOG(debug, #{
                msg => "bcast_claim_deferred_no_row",
                product_key => ProductKey,
                clientid => ClientId
            }),
            ok
    end.

%% Retry a bounded batch of deferred claims. Runs once per sweep, so a client
%% whose claim was refused or came back empty is re-armed within one sweep
%% interval instead of waiting for a trigger that will never come. The sweep
%% fold hands us every flagged row it saw; a client that is still not
%% claimable is flagged again by its next refusal, and a client whose registry
%% entry is gone is dropped by reclaim_online/4 without any core traffic.
drain_deferred_claims(_Shard, [], State) ->
    State;
drain_deferred_claims(Shard, RearmRev, State) ->
    Tab = ?TAB_STATE(Shard),
    All = lists:reverse(RearmRev),
    Depth = length(All),
    %% Rotate the start of the batch: the fold order over ETS is stable, so
    %% always taking the head would retry the same clients every pass and
    %% starve every client behind them while the cap stays saturated.
    Start = State#state.rearm_cursor rem Depth,
    {Head, Tail} = lists:split(Start, All),
    Batch = lists:sublist(Tail ++ Head, ?REARM_SWEEP_MAX),
    case [K || K <- All, deferred_origin(Tab, K) =:= cap] of
        [] ->
            ?SLOG(debug, #{
                msg => "bcast_claim_deferred_residual_retry",
                shard => Shard,
                depth => Depth,
                retrying => length(Batch)
            });
        Caps ->
            ?SLOG(warning, #{
                msg => "bcast_claim_deferred_retry",
                shard => Shard,
                depth => Depth,
                cap_refused => length(Caps),
                retrying => length(Batch)
            })
    end,
    State1 = lists:foldl(
        fun({ProductKey, ClientId}, St) ->
            Key = {ProductKey, ClientId},
            Rearm = row_rearm_at(Tab, Key),
            _ = ets:update_element(
                Tab, Key, {#bcast_client_state.rearm_at, undefined}
            ),
            case restage_expired(Rearm, erlang:system_time(millisecond)) of
                true ->
                    ?SLOG(warning, #{
                        msg => "bcast_restage_retry_expired",
                        product_key => ProductKey,
                        clientid => ClientId
                    }),
                    %% Expire only the restage capability retry. Make one
                    %% ordinary claim so a residual backlog is re-marked and
                    %% an offline client remains owned by its reconnect path.
                    reclaim_online(ProductKey, ClientId, Shard, St);
                false ->
                    _ = restore_restage(Tab, Key, Rearm),
                    reclaim_online(ProductKey, ClientId, Shard, St)
            end
        end,
        State,
        Batch
    ),
    State1#state{rearm_cursor = (Start + length(Batch)) rem Depth}.

%% Origin of a deferred-claim mark, read before the retry clears it.
deferred_origin(Tab, Key) ->
    case ets:lookup(Tab, Key) of
        [#bcast_client_state{rearm_at = {_Ts, Origin}}] -> Origin;
        _ -> residual
    end.

row_rearm_at(Tab, Key) ->
    case ets:lookup(Tab, Key) of
        [#bcast_client_state{rearm_at = Rearm}] -> Rearm;
        _ -> undefined
    end.

preserve_restage(subscribe_restage, _Mark) ->
    restage_mark();
preserve_restage({Ts, wake_restage}, _Mark) ->
    {Ts, restage};
preserve_restage({Ts, restage}, _Mark) ->
    {Ts, restage};
preserve_restage(_Current, Mark) ->
    Mark.

restore_restage(Tab, Key, {Ts, restage}) ->
    ets:update_element(Tab, Key, {#bcast_client_state.rearm_at, {Ts, restage}});
restore_restage(_Tab, _Key, _Origin) ->
    true.

restage_expired({Ts, restage}, Now) when is_integer(Ts) ->
    Now - Ts > ?RESTAGE_MAX_AGE_MS;
restage_expired(_Rearm, _Now) ->
    false.

monitor_client(DN, Pid, PK, State = #state{mons = Mons}) ->
    Ref = monitor(process, Pid),
    State#state{mons = Mons#{Ref => {Pid, DN, PK}}}.

claim_observed(Tab, Key, Pid, State) ->
    case initial_row(Tab, Key, Pid) of
        #bcast_client_state{topics = [], rearm_at = await_ping} = Row ->
            row_put(State#state.shard, Row#bcast_client_state{rearm_at = undefined}),
            State;
        #bcast_client_state{topics = []} ->
            State;
        Row ->
            claim_row(State#state.shard, Row#bcast_client_state{rearm_at = restage_mark()}, State)
    end.

new_client_row(ProductKey, ClientId, Pid, Topics) ->
    #bcast_client_state{
        key = {ProductKey, ClientId},
        product_key = ProductKey,
        clientid = ClientId,
        pid = Pid,
        topics = Topics,
        rearm_at = restage_mark()
    }.

%% A clean-session reconnect can deliver client.connected/topic_added before
%% the old channel's asynchronous disconnect event. The old state row then owns
%% the only window slot, so the new session cannot claim, while the delayed
%% disconnect is (correctly) ignored after the PID has changed. Retire the old
%% generation here. Its first core claim carries `restage' so the core retires
%% the old in-flight slot before claiming the next delivery.
adopt_client_generation(ProductKey, ClientId, NewPid, State) ->
    Shard = State#state.shard,
    Tab = ?TAB_STATE(Shard),
    Key = {ProductKey, ClientId},
    case ets:lookup(Tab, Key) of
        [] ->
            row_put(Shard, new_client_row(ProductKey, ClientId, NewPid, [])),
            State;
        [#bcast_client_state{pid = NewPid}] ->
            State;
        [OldRow] ->
            retire_client_generation(NewPid, OldRow, State)
    end.

%% Subscription events are not lifecycle authority: an old channel can deliver
%% one after the new generation has adopted the row. Adopt from such an event
%% only when the present local channel can be verified. When the plugin missed
%% the original connect, the registry and row are both empty, so fall back to
%% the node's authoritative channel state before rejecting the event.
accept_client_event(ProductKey, ClientId, Pid, State) ->
    Tab = ?TAB_STATE(State#state.shard),
    case ets:lookup(Tab, {ProductKey, ClientId}) of
        [#bcast_client_state{pid = Pid}] ->
            {ok, State};
        [] ->
            case authorize_client_event(ProductKey, ClientId, Pid) of
                ok ->
                    Row = initial_row(Tab, {ProductKey, ClientId}, Pid),
                    row_put(State#state.shard, Row),
                    {ok, State};
                stale ->
                    stale
            end;
        [#bcast_client_state{}] ->
            case authorize_client_event(ProductKey, ClientId, Pid) of
                ok ->
                    {ok, adopt_client_generation(ProductKey, ClientId, Pid, State)};
                stale ->
                    stale
            end
    end.

authorize_client_event(ProductKey, ClientId, Pid) ->
    case current_device_pid(ProductKey, ClientId) of
        {ok, Pid} ->
            ok;
        _ ->
            case local_channel(ClientId) of
                {ok, Pid} ->
                    case channel_product_key(ClientId, Pid) of
                        ProductKey ->
                            emqx_bcast:register_device(ProductKey, ClientId, Pid),
                            ok;
                        _ ->
                            stale
                    end;
                _ ->
                    stale
            end
    end.

current_device_pid(ProductKey, ClientId) ->
    case emqx_bcast:lookup_device({ProductKey, ClientId}) of
        {ok, Pid} when is_pid(Pid) -> {ok, Pid};
        _ -> error
    end.

retire_client_generation(NewPid, OldRow, State) ->
    Shard = State#state.shard,
    {Keep, _Retire} = lists:partition(
        fun({_Did, AckInFlight}) -> AckInFlight =/= false end,
        OldRow#bcast_client_state.inflight
    ),
    %% The new generation's first core claim is marked restage=true. That call
    %% requeues any in-flight claim left by the previous session, including a
    %% claim whose release timing outlived the disconnect, before claiming the
    %% next queued delivery. Keeping acks already in flight preserves the
    %% existing duplicate-ACK accounting.
    drop_row_indexes(Shard, OldRow),
    row_put(Shard, OldRow#bcast_client_state{
        pid = NewPid,
        claim = undefined,
        inflight = Keep,
        topics = [],
        rearm_at = restage_mark()
    }),
    State.

row_put(Shard, Row) ->
    ets:insert(?TAB_STATE(Shard), Row),
    ok.

restage_mark() ->
    {erlang:system_time(millisecond), restage}.

%% Added filters do not invalidate a match on an existing subscription.
%% Removing or replacing a filter invalidates the outstanding result.
set_topics(Shard, Row = #bcast_client_state{claim = {Tag, Ts}, topics = Old}, Topics) when
    is_integer(Ts), length(Topics) =< length(Old), Old =/= Topics
->
    New = Row#bcast_client_state{topics = Topics, claim = {Tag, {stale, Ts}}},
    case ets:select_replace(?TAB_STATE(Shard), [{Row, [], [{const, New}]}]) of
        1 -> true;
        0 -> set_topics(Shard, Row#bcast_client_state{claim = undefined}, Topics)
    end;
set_topics(Shard, #bcast_client_state{key = Key}, Topics) ->
    ets:update_element(?TAB_STATE(Shard), Key, {#bcast_client_state.topics, Topics}).

%% A publish can race an empty scan and needs a new pull immediately.
%% Overlapping subscriptions only update the cache until the next client event.
defer_pull(_Shard, #bcast_client_state{rearm_at = {_, Origin}}, _) when
    ?WAKE(Origin)
->
    ok;
defer_pull(Shard, Row, Reason) ->
    {_, Ts} = claim_started(Row#bcast_client_state.claim),
    Mark =
        case {Reason, row_restage(Row)} of
            {trigger, true} -> {Ts, wake_restage};
            {trigger, false} -> {Ts, wake};
            {subscribe, true} -> subscribe_restage;
            {subscribe, false} -> subscribe
        end,
    New = Row#bcast_client_state{rearm_at = Mark},
    ets:select_replace(?TAB_STATE(Shard), [{Row, [], [{const, New}]}]).

claim_started({Tag, {stale, Ts}}) -> {Tag, Ts};
claim_started(Claim) -> Claim.

row_restage(#bcast_client_state{rearm_at = subscribe_restage}) ->
    true;
row_restage(#bcast_client_state{rearm_at = {_Ts, wake_restage}}) ->
    true;
row_restage(#bcast_client_state{rearm_at = {_Ts, restage}}) ->
    true;
row_restage(_Row) ->
    false.

row_delete(State, Row) ->
    Shard = State#state.shard,
    drop_row_indexes(Shard, Row),
    ets:delete(?TAB_STATE(Shard), Row#bcast_client_state.key),
    State.

%% Remove a row's claim bookkeeping (called before the row is deleted or
%% rewritten with claim=undefined).
drop_row_indexes(Shard, Row) ->
    case Row#bcast_client_state.claim of
        undefined -> ok;
        _ -> bump_claim(Shard, -1)
    end,
    ok.

window_size() ->
    1.

%%--------------------------------------------------------------------
%% Window / claim round transitions
%%--------------------------------------------------------------------

%% maybe_claim/4 is the subscribe entry: claim the client when the pid is
%% alive and the window has a free slot.
maybe_claim(ProductKey, ClientId, Pid, State) ->
    case is_process_alive(Pid) of
        true ->
            claim_next(ClientId, Pid, ProductKey, subscribe, State);
        false ->
            State
    end.

%% Claim one client (if eligible): write the claim round directly to the
%% row and queue the entry for the flush to submit. Returns the State with
%% the entry appended to the pending list when a new claim was recorded.
claim_next(ClientId, Pid, ProductKey, Reason, State) ->
    Shard = State#state.shard,
    Key = {ProductKey, ClientId},
    case ets:lookup(?TAB_STATE(Shard), Key) of
        [] ->
            Row = initial_row(?TAB_STATE(Shard), Key, Pid),
            claim_row(Shard, Row, State);
        [#bcast_client_state{rearm_at = await_ping}] ->
            State;
        [#bcast_client_state{pid = Other}] when Reason =:= subscribe, Other =/= Pid ->
            State;
        [#bcast_client_state{pid = Pid, claim = {_, _}} = Row] when Reason =/= retry ->
            defer_pull(Shard, Row, Reason),
            State;
        [#bcast_client_state{pid = Pid, inflight = [{Did, {true, Ts}}]}] when Reason =/= retry ->
            %% The core may already have computed RemQueued before this publish.
            ets:update_element(
                ?TAB_STATE(Shard),
                Key,
                {#bcast_client_state.inflight, [{Did, {wake, Ts}}]}
            ),
            State;
        [Row] ->
            case eligible_to_claim(Row) of
                true ->
                    claim_row(Shard, Row#bcast_client_state{pid = Pid}, State);
                false ->
                    State
            end
    end.

%% Recover clients connected before plugin startup from the local channel.
%% The first claim seeds their missing state row with the current filters.
trigger_device_pid(ProductKey, DeviceName) ->
    case emqx_bcast:lookup_device({ProductKey, DeviceName}) of
        {ok, Pid} ->
            {ok, Pid};
        {error, not_found} ->
            case local_channel(DeviceName) of
                {ok, Pid} ->
                    %% local_channel/1 resolves by client id ALONE, so this can
                    %% land on a channel of another product/namespace. Arming
                    %% it under this request's ProductKey would deliver across
                    %% products and bypass the filter the connection hooks
                    %% apply; leave such a client to its own keepalive, which
                    %% registers it under the product it really belongs to.
                    case channel_product_key(DeviceName, Pid) of
                        ProductKey ->
                            emqx_bcast:register_device(ProductKey, DeviceName, Pid),
                            emqx_bcast_metrics:qos1_armed_on_trigger(),
                            ?SLOG(debug, #{
                                msg => "bcast_trigger_armed_unregistered_device",
                                node => node(),
                                product_key => ProductKey,
                                device => DeviceName
                            }),
                            {ok, Pid};
                        Other ->
                            ?SLOG(debug, #{
                                msg => "bcast_trigger_device_not_in_product",
                                node => node(),
                                product_key => ProductKey,
                                channel_product_key => Other,
                                device => DeviceName
                            }),
                            error
                    end;
                error ->
                    error
            end
    end.

%% The product the client's own channel belongs to, read from the same
%% `client_attrs.tns` the connection hooks use (emqx_bcast:get_product_key/1).
%% `undefined` when the channel info cannot be read: callers must treat that as
%% "not this product" instead of arming on a guess.
channel_product_key(DeviceName, Pid) ->
    try emqx_cm:get_chan_info(DeviceName, Pid) of
        #{clientinfo := ClientInfo} when is_map(ClientInfo) ->
            emqx_bcast:get_product_key(ClientInfo);
        _ ->
            undefined
    catch
        _:_ -> undefined
    end.

%% The client's channel on THIS node, if any. The global variant would return
%% a pid on another node, and the per-node design (registry, subscription
%% filters, delivery) is node-local: a claim decided here must belong to a
%% client attached here.
local_channel(DeviceName) ->
    try
        lists:search(fun emqx_cm:is_channel_connected/1, emqx_cm:lookup_channels(local, DeviceName))
    of
        {value, Pid} ->
            {ok, Pid};
        _ ->
            error
    catch
        _:_ -> error
    end.

%% Write the claim round to the row and queue it for submission.
claim_row(Shard, #bcast_client_state{rearm_at = await_ping} = Row, State) ->
    row_put(Shard, Row),
    State;
claim_row(Shard, Row, State) ->
    case claim_round_count(Shard) >= ?CLAIM_ROUND_CAP of
        true ->
            _ = note_claim_deferred(
                Shard,
                Row#bcast_client_state.product_key,
                Row#bcast_client_state.clientid,
                cap,
                Row
            ),
            Capped = State#state.capped,
            case map_size(Capped) < ?CLAIM_ROUND_CAP of
                true ->
                    map_size(Capped) =:= 0 andalso
                        erlang:send_after(?FLUSH_MS, self(), retry_capped),
                    State#state{capped = Capped#{Row#bcast_client_state.key => true}};
                false ->
                    State
            end;
        false ->
            Tag = next_claim_tag(),
            Restage = row_restage(Row),
            Row1 = Row#bcast_client_state{
                claim = {Tag, erlang:system_time(millisecond)},
                %% Keep restage until this claim round has a fresh result.
                %% If the round is dropped before it reaches the core, the
                %% release/re-arm path must send the marker again.
                rearm_at = preserve_restage(Row#bcast_client_state.rearm_at, undefined)
            },
            ets:insert(?TAB_STATE(Shard), Row1),
            bump_claim(Shard, 1),
            Entry0 = #{
                clientid => Row1#bcast_client_state.clientid,
                product_key => Row1#bcast_client_state.product_key,
                pid => Row1#bcast_client_state.pid,
                claim_tag => Tag,
                %% This shard understands the {no_more, Residual} answer, so
                %% the core may send it instead of the bare no_more. A shard
                %% from an older build does not send this key, and the core
                %% then answers it with the shape it understands.
                residual => true
            },
            Entry =
                case Restage of
                    %% restage_ack makes a new core explicitly confirm that it
                    %% understood restage. An old core ignores the extra key,
                    %% leaving the marker retryable across a rolling upgrade.
                    true -> Entry0#{restage => true, restage_ack => true};
                    false -> Entry0
                end,
            %% Arm the flush here so every claim path (trigger, subscribe,
            %% refill, release, retry) submits its pending entries; the
            %% timer is a single-armed 2ms cadence regardless of caller.
            maybe_flush_buffer3(State#state{pending = [Entry | State#state.pending]})
    end.

eligible_to_claim(Row) ->
    Row#bcast_client_state.claim =:= undefined andalso
        length(Row#bcast_client_state.inflight) < window_size().

%% Re-claim a client after an ack freed a window slot when the core still
%% has queued entries for it (RemQueued=true) - the drain refill path
%% that eliminates empty no_more claims.
refill(ProductKey, ClientId, true, Shard, State) ->
    reclaim_online(ProductKey, ClientId, Shard, State);
refill(_ProductKey, _ClientId, false, _Shard, State) ->
    State.

%% Claim the client when it is still online (registry lookup), returning
%% the updated State (the flush timer arms on a new claim).
reclaim_online(ProductKey, ClientId, _Shard, State) ->
    case emqx_bcast:lookup_device({ProductKey, ClientId}) of
        {ok, Pid} when is_pid(Pid) ->
            case is_process_alive(Pid) of
                true ->
                    claim_next(ClientId, Pid, ProductKey, retry, State);
                false ->
                    State
            end;
        _ ->
            State
    end.

maybe_flush_buffer3(State = #state{pending = []}) ->
    State#state{flush_timer = undefined};
maybe_flush_buffer3(State) ->
    %% One flush cadence for every pending level. The old immediate
    %% self() ! flush_buffer3 arm for Staged >= FLUSH_MAX_ENTRIES enqueued
    %% one flush message PER re-arm call; a release / refill storm that
    %% re-arms once per client piled unbounded flush_buffer3 messages into
    %% the mailbox on top of the casts (a self-sustaining queue even with
    %% no new content). The 2ms timer caps the flush rate - 500 entries
    %% per 2ms far exceeds any drain need - and keeps at most one flush
    %% message pending at any time.
    case State#state.flush_timer of
        undefined ->
            State#state{
                flush_timer = erlang:send_after(?FLUSH_MS, self(), flush_buffer3)
            };
        T ->
            State#state{flush_timer = T}
    end.

claim_round_count(Shard) ->
    cnt_get(Shard, claim).

next_claim_tag() ->
    erlang:unique_integer([monotonic, positive]).

inflight_mark(#{clientid := ClientId, product_key := ProductKey, claim_tag := Tag}) ->
    {ClientId, Tag, ProductKey}.

%%--------------------------------------------------------------------
%% Flush
%%--------------------------------------------------------------------

%% Bounded want_next flush: submit at most FLUSH_MAX_ENTRIES pending claim
%% entries per tick. The claim-round cap is enforced at claim time (see
%% claim_next), so the pending list only ever holds at most CLAIM_ROUND_CAP
%% already-claimed entries that the core server pool is about to digest.
take_pending(State, Max) ->
    Pending = State#state.pending,
    {Take, Rest} = lists:split(min(Max, length(Pending)), Pending),
    {Take, State#state{pending = Rest}}.
flush_buffer3_available(State) ->
    Shard = State#state.shard,
    {Entries, State1} = take_pending(State, ?FLUSH_MAX_ENTRIES),
    case Entries of
        [] ->
            {noreply, maybe_flush_buffer3(State1#state{flush_timer = undefined})};
        _ ->
            %% Group entries by the core that owns their index shard
            %% (shard_owner(shard_of({PK, DN}))). The claim then arrives
            %% on the one core that can execute it with LOCAL
            %% device-shard calls.
            Groups = lists:foldr(
                fun(M, Acc) ->
                    PK = maps:get(product_key, M),
                    C = maps:get(clientid, M),
                    Core = emqx_bcast_index_owner:shard_owner(
                        emqx_bcast_index_owner:shard_of({PK, C})
                    ),
                    case lists:keyfind(Core, 1, Acc) of
                        {Core, List} ->
                            lists:keyreplace(Core, 1, Acc, {Core, [M | List]});
                        false ->
                            [{Core, [M]} | Acc]
                    end
                end,
                [],
                Entries
            ),
            Failed = lists:foldl(
                fun({Core, Group}, Acc) ->
                    case submit_to_worker(fun() -> do_want_next(Shard, Core, Group) end) of
                        ok ->
                            Acc;
                        {error, Reason} ->
                            %% A dropped task would strand its claim
                            %% rounds: keep them claimed and re-queue for
                            %% the next tick (the rows still carry the
                            %% claim tag; re-submitting is idempotent).
                            ?SLOG(warning, #{
                                msg => "bcast_flush_submit_failed_rollback",
                                reason => Reason,
                                entries => length(Group)
                            }),
                            Group ++ Acc
                    end
                end,
                [],
                Groups
            ),
            case Failed of
                [] ->
                    {noreply, maybe_flush_buffer3(State1#state{flush_timer = undefined})};
                _ ->
                    %% The pool dropped tasks this round: back off the
                    %% retry so a wedged pool cannot spin a tight flush
                    %% loop that starves the rest of the mailbox.
                    {noreply, State1#state{
                        pending = Failed ++ State1#state.pending,
                        flush_timer = erlang:send_after(
                            ?FLUSH_FAIL_BACKOFF_MS, self(), flush_buffer3
                        )
                    }}
            end
    end.

%% Clear a row's claim round iff the tag still matches. Returns ok when
%% cleared, stale when the row is gone or a newer round owns the mark.
clear_row_claim(ProductKey, ClientId, Tag) ->
    Shard = shard_of(ProductKey, ClientId),
    Tab = ?TAB_STATE(Shard),
    maybe
        [#bcast_client_state{claim = {Tag, _Ts}} = Row] ?= ets:lookup(Tab, {ProductKey, ClientId}),
        New = Row#bcast_client_state{claim = undefined},
        1 ?= ets:select_replace(Tab, [{Row, [], [{const, New}]}]),
        bump_claim(Shard, -1),
        ok
    else
        0 -> clear_row_claim(ProductKey, ClientId, Tag);
        _ -> stale
    end.

%% Clear the claim round. Only a core that explicitly acknowledged the
%% restage request may clear restage. An older core ignores that request and
%% may still hold the previous generation's in-flight claim, so its no_more
%% must leave restage set for the sweep to retry until the claim lease expires.
clear_row_claim_after_no_more(ProductKey, ClientId, Tag, ClearRestage) ->
    Shard = shard_of(ProductKey, ClientId),
    Tab = ?TAB_STATE(Shard),
    case ets:lookup(Tab, {ProductKey, ClientId}) of
        [#bcast_client_state{claim = {Tag, _Ts}, rearm_at = Mark} = Row] ->
            Rearm =
                case Mark of
                    {Ts, Origin} when ?WAKE(Origin) ->
                        gen_server:cast(shard_name(Shard), {retry_client, ClientId, ProductKey}),
                        preserve_restage({Ts, Origin}, undefined);
                    _ ->
                        Mark
                end,
            ets:insert(Tab, Row#bcast_client_state{
                claim = undefined,
                rearm_at =
                    case ClearRestage of
                        true -> clear_restage(Rearm);
                        false -> Rearm
                    end
            }),
            bump_claim(Shard, -1),
            ok;
        _ ->
            stale
    end.

clear_restage(subscribe_restage) ->
    subscribe;
clear_restage({_Ts, restage}) ->
    undefined;
clear_restage(Rearm) ->
    Rearm.

%%--------------------------------------------------------------------
%% Deliver-result dispatch (gen_server side)
%%--------------------------------------------------------------------

%% Results: [{ClientId, {ok, [ClaimMap]} | {no_more, Residual} |
%%            {no_more, Residual, restage_acked} | no_more | {error, _}}].
%% Fresh claim results are committed by ONE worker task per batch (the
%% gen_server is out of the per-message drain path). Marks whose result
%% is missing/error/stale have their claim released first
%% (synchronously, by the worker) and their client re-claimed on
%% completion, so a failed round cannot strand the backlog.
dispatch_deliver_results(Results, Marks, State) ->
    Shard = State#state.shard,
    {FreshResults, ReleaseMarks} = split_deliver_results(Shard, Results, Marks),
    State1 =
        case ReleaseMarks of
            [] ->
                State;
            _ ->
                case
                    submit_to_worker(fun() ->
                        do_release_tags_confirm(Shard, ReleaseMarks)
                    end)
                of
                    ok ->
                        State;
                    {error, _} ->
                        State
                end
        end,
    case FreshResults of
        [] ->
            State1;
        _ ->
            submit_commit(FreshResults, Marks, State1)
    end.

submit_commit(FreshResults, Marks, State) ->
    Shard = State#state.shard,
    case submit_to_worker(fun() -> do_commit_deliveries(Shard, FreshResults) end) of
        ok ->
            State;
        {error, Reason} ->
            %% Pool unavailable: hold the batch for the deferred retry
            %% (same path as a pool restart) instead of dropping it or
            %% delivering inline in the gen_server. Claims stay held, so
            %% the window is not violated.
            ?SLOG(warning, #{
                msg => "bcast_deliver_results_deferred_pool_unavailable",
                reason => Reason,
                results => length(FreshResults)
            }),
            schedule_deferred_retry(
                State#state{
                    %% Keep the marks with the deferred batch so the replay
                    %% can resolve each client result against its claim
                    %% round again (empty marks silently dropped the
                    %% batch's fresh results on replay).
                    deferred_deliveries = [
                        {results, FreshResults, Marks}
                        | State#state.deferred_deliveries
                    ]
                }
            )
    end.

%% Worker task: commit every fresh claim result of one batch. Per client
%% the results carry up to the window size of claimed deliveries, which
%% are prepared (payload fetched from the local mria copy), inserted into
%% the state row in claim order, and delivered in order.
-spec do_commit_deliveries(non_neg_integer(), [tuple()]) -> ok.
do_commit_deliveries(Shard, FreshResults) ->
    lists:foreach(
        fun({ClientId, Result, {_C, Tag, PK}}) ->
            try commit_delivery_result(Shard, ClientId, Result, PK, Tag) of
                _ -> ok
            catch
                Error:Reason:Stacktrace ->
                    ?SLOG(warning, #{
                        msg => "bcast_commit_delivery_result_failed",
                        exception => Error,
                        reason => Reason,
                        stacktrace => Stacktrace,
                        clientid => ClientId,
                        product_key => PK,
                        claim_tag => Tag
                    }),
                    _ = clear_row_claim(PK, ClientId, Tag),
                    do_release_client_claims(PK, ClientId, Tag)
            end
        end,
        FreshResults
    ).

%% One claim result committed by the delivery worker.
commit_delivery_result(Shard, ClientId, {ok, ClaimMaps}, PK, Tag) ->
    Key = {PK, ClientId},
    case ets:lookup(?TAB_STATE(Shard), Key) of
        [] ->
            %% Client disconnected/cleaned up while the claim was in
            %% flight: the cleanup already released the round by tag.
            ok;
        [#bcast_client_state{claim = {Tag, _Ts}} = Row] ->
            {Added, Sends} = prepare_sends(Shard, PK, ClientId, ClaimMaps),
            OldInflight = Row#bcast_client_state.inflight,
            case commit_window_update(Shard, PK, ClientId, Tag, OldInflight, Added) of
                true ->
                    bump_claim(Shard, -1),
                    send_or_retry(Shard, PK, ClientId, Sends);
                false ->
                    commit_lost_update_fallback(Shard, PK, ClientId, Tag)
            end;
        [#bcast_client_state{}] ->
            %% Stale generation: a newer round owns the row. Release this
            %% round by tag (idempotent).
            do_release_client_claims(PK, ClientId, Tag)
    end;
%% Only {ok, _} reaches here: split_deliver_results/3 commits the claimable
%% part itself and handles no_more / {error, _} in place (clear the round,
%% release by tag, re-arm the client when entries remain). Keep one defensive
%% clause so a future caller cannot make a claim round vanish silently.
commit_delivery_result(_Shard, _ClientId, Other, PK, Tag) ->
    ?SLOG(warning, #{
        msg => "bcast_commit_delivery_result_unexpected",
        product_key => PK,
        tag => Tag,
        result => Other
    }),
    ok.

send_or_retry(Shard, PK, ClientId, []) ->
    gen_server:cast(shard_name(Shard), {retry_client, ClientId, PK});
send_or_retry(_Shard, _PK, _ClientId, Sends) ->
    lists:foreach(fun run_send/1, Sends).

%% Release failed claims synchronously before opening the window for retries.
prepare_sends(Shard, PK, ClientId, ClaimMaps) ->
    Sends = lists:filtermap(
        fun(Map) ->
            case prepare_delivery_entry(Shard, PK, ClientId, Map) of
                {fail, Did} ->
                    ok = emqx_bcast_index_owner:release_claim(PK, ClientId, Did),
                    false;
                {pending, Entry} ->
                    {true, {qos1, Entry}};
                {qos0, Entry} ->
                    {true, {qos0, Entry#{claim_tag => maps:get(claim_tag, Map)}}}
            end
        end,
        ClaimMaps
    ),
    Added = [{maps:get(delivery_id, E), false} || {qos1, E} <- Sends],
    {Added, Sends}.

%% Atomically close the claim round {Tag, _} and append the new window
%% entries, but ONLY if the row's claim and inflight are still exactly
%% what the worker read before preparing the sends. A full-row write
%% would clobber fields owned by the shard gen_server or other writers
%% (topics from subscribe/unsubscribe hooks, pid, an ack that landed
%% mid-commit); the guarded replace preserves them.
commit_window_update(Shard, PK, ClientId, Tag, OldInflight, Added) ->
    Tab = ?TAB_STATE(Shard),
    NewInflight = OldInflight ++ Added,
    %% Match-spec bodies cannot hold literal tuples (a tuple in expression
    %% position is parsed as a BIF call), so each inflight entry is
    %% emitted with tuple-construction syntax.
    InflightExpr = [{{Did, Acked}} || {Did, Acked} <- NewInflight],
    %% Successful claims consume both the first-claim and wake-on-empty marks.
    MS = [
        {
            #bcast_client_state{
                key = {PK, ClientId},
                product_key = '_',
                clientid = '_',
                pid = '$1',
                claim = {Tag, '$3'},
                inflight = OldInflight,
                topics = '$2',
                rearm_at = '_'
            },
            [{is_integer, '$3'}],
            [
                {{bcast_client_state, {{PK, ClientId}}, PK, ClientId, '$1', undefined, InflightExpr,
                    '$2', undefined}}
            ]
        }
    ],
    ets:select_replace(Tab, MS) =:= 1.

%% The row changed under the worker (ack landed, subscription update,
%% cleanup): do not clobber it with a stale write. Release the claim
%% round by tag (idempotent on the core) and re-claim the client.
commit_lost_update_fallback(Shard, PK, ClientId, Tag) ->
    do_release_client_claims(PK, ClientId, Tag),
    maybe
        ok ?= clear_row_claim(PK, ClientId, Tag),
        Mark = row_rearm_at(?TAB_STATE(Shard), {PK, ClientId}),
        false ?= ?WAIT_SUB(Mark),
        gen_server:cast(shard_name(Shard), {retry_client, ClientId, PK})
    else
        _ -> ok
    end.

run_send({qos1, Entry}) ->
    deliver_entry_committed(Entry);
run_send({qos0, Entry}) ->
    deliver_auto_ack(Entry).

%% A later batch may retain a shared payload. Check the deadline after the read.
prepare_delivery_entry(Shard, PK, ClientId, ClaimMap) ->
    Did = maps:get(delivery_id, ClaimMap),
    End = maps:get(expires_at, ClaimMap, infinity),
    maybe
        {ok, Pid} ?= emqx_bcast:lookup_device({PK, ClientId}),
        true ?= is_process_alive(Pid),
        Result = fetch_payload(Shard, PK, ClientId, maps:get(msg_id, ClaimMap)),
        false ?= ?BCAST_PAST_GRACE(End, emqx_bcast_utils:now_sec()),
        {ok, Payload} ?= Result,
        Topic = emqx_bcast_utils:expand_topic(maps:get(topic_template, ClaimMap), PK, ClientId),
        Kind =
            case maps:get(sub_qos, ClaimMap, 1) of
                0 -> qos0;
                _ -> pending
            end,
        {Kind, #{
            clientid => ClientId,
            delivery_id => Did,
            product_key => PK,
            topic => Topic,
            sub_id => maps:get(sub_id, ClaimMap, undefined),
            payload => Payload,
            pid => Pid,
            attempts => maps:get(attempt, ClaimMap, 1)
        }}
    else
        true ->
            emqx_bcast_log_throttle:pull_timeout(PK, ClientId, Did, End),
            {fail, Did};
        _ ->
            {fail, Did}
    end.

%% Payload for a claimed delivery: read the local mria copy of
%% bcast_message (every node - core or replicant - keeps a copy served by
%% rlog); on a transient miss fall back to the claim core's copy, which
%% validated the row at claim time. Returns {ok, Payload} |
%% {error, payload_unavailable}.
fetch_payload(Shard, PK, ClientId, MsgId) ->
    _ = {Shard, PK, ClientId},
    case local_payload(MsgId) of
        {ok, Payload} ->
            {ok, Payload};
        {error, _} ->
            Core = emqx_bcast_index_owner:shard_owner(
                emqx_bcast_index_owner:shard_of({PK, ClientId})
            ),
            remote_payload(Core, MsgId)
    end.

local_payload(MsgId) ->
    try
        case mnesia:dirty_read(?TAB_MSG, MsgId) of
            [#bcast_message{payload = Payload}] ->
                {ok, Payload};
            [] ->
                {error, not_found}
        end
    catch
        _:_ ->
            {error, not_found}
    end.

remote_payload(Core, MsgId) ->
    %% emqx_rpc:call/6 carries the caller module as the gen_rpc key
    %% (same shape the index shard routing uses).
    case
        emqx_rpc:call(
            ?MODULE,
            Core,
            emqx_bcast_storage,
            lookup_message,
            [MsgId],
            ?BCAST_RPC_CALL_TIMEOUT_MS
        )
    of
        {ok, #bcast_message{payload = Payload}} ->
            {ok, Payload};
        {badrpc, _} ->
            {error, payload_unavailable};
        _ ->
            {error, payload_unavailable}
    end.

%% Deliver one window entry, mirroring the per-entry safety net (a
%% malformed entry must not kill the worker and strand the rest of the
%% batch).
deliver_entry_committed(
    #{
        clientid := ClientId,
        delivery_id := DeliveryId,
        product_key := ProductKey
    } = Entry
) ->
    try deliver_pending_one(Entry) of
        _ -> ok
    catch
        Error:Reason:Stacktrace ->
            ?SLOG(warning, #{
                msg => "bcast_deliver_entry_committed_failed",
                exception => Error,
                reason => Reason,
                stacktrace => Stacktrace,
                clientid => ClientId,
                delivery_id => DeliveryId
            }),
            fail_pending_delivery(ClientId, DeliveryId, ProductKey)
    end.

%% Results are consumed only for marks whose generation is still current.
%% Fresh marks are NOT cleared here: do_commit_deliveries clears them
%% once the window entries are committed, keeping the window intact
%% across the async worker hop. Every other mark goes through the
%% release-then-reclaim path.
split_deliver_results(Shard, Results, Marks) ->
    ResultsByClient = deliver_results_map(Results),
    lists:foldl(
        fun({ClientId, Tag, ProductKey} = Mark, {FreshAcc, ReleaseAcc}) ->
            Result = maps:get(ClientId, ResultsByClient, undefined),
            case {mark_current(ProductKey, ClientId, Tag), Result} of
                {true, {ok, _} = OkResult} ->
                    {[{ClientId, OkResult, Mark} | FreshAcc], ReleaseAcc};
                {true, {no_more, Residual}} ->
                    %% The core found nothing claimable for this client. That
                    %% is the normal drained answer, but it is also what the
                    %% core says while the entries are there and merely not
                    %% claimable yet (the subscription was not visible to the
                    %% core when the round ran, the delivery is still
                    %% replicating, a blocked head has to cycle). Clearing the
                    %% round without re-arming would leave the client idle
                    %% with a backlog until TTL, so hand the client to the
                    %% bounded sweep retry when the core reports a residual.
                    _ = clear_row_claim_after_no_more(ProductKey, ClientId, Tag, false),
                    case Residual of
                        0 ->
                            ok;
                        _ ->
                            _ = note_claim_deferred(Shard, ProductKey, ClientId),
                            ok
                    end,
                    {FreshAcc, ReleaseAcc};
                {true, {no_more, Residual, restage_acked}} ->
                    %% The core understood and processed restage. It is safe
                    %% to clear the marker even when the old in-flight claim
                    %% was requeued and could not yet be claimed.
                    _ = clear_row_claim_after_no_more(ProductKey, ClientId, Tag, true),
                    case Residual of
                        0 ->
                            ok;
                        _ ->
                            _ = note_claim_deferred(Shard, ProductKey, ClientId),
                            ok
                    end,
                    {FreshAcc, ReleaseAcc};
                {true, no_more} ->
                    %% Bare no_more came from a pre-capability core. Keep any
                    %% restage mark so the sweep can retry after the old claim
                    %% lease expires.
                    _ = clear_row_claim_after_no_more(ProductKey, ClientId, Tag, false),
                    {FreshAcc, ReleaseAcc};
                {true, {error, _}} ->
                    %% The round failed at core; clear the local mark and
                    %% release by tag (it may have committed).
                    _ = clear_row_claim(ProductKey, ClientId, Tag),
                    {FreshAcc, [Mark | ReleaseAcc]};
                {true, undefined} ->
                    %% Claim failed / empty results: core may have
                    %% committed, so release by tag to be safe.
                    _ = clear_row_claim(ProductKey, ClientId, Tag),
                    {FreshAcc, [Mark | ReleaseAcc]};
                {false, _} ->
                    %% Stale generation: a newer round owns the mark now.
                    %% The old round may have committed; release by tag is
                    %% idempotent.
                    {FreshAcc, [Mark | ReleaseAcc]}
            end
        end,
        {[], []},
        Marks
    ).

%% Build the per-client result map without ever crashing the shard on a
%% malformed batch. Worker legs normalize their failures to
%% {error, claim_unavailable} at the source, but a stray {'EXIT', _} tail
%% or an improper list must not take down the gen_server (and with it
%% every state row of the partition): marks that end up without a result
%% fall through to the release-by-tag path in the fold above.
deliver_results_map(Results) ->
    try maps:from_list(Results) of
        M when is_map(M) -> M
    catch
        error:badarg ->
            ?SLOG(warning, #{
                msg => "bcast_malformed_deliver_results",
                entries => length_safe(Results)
            }),
            maps:from_list(collect_result_pairs(Results))
    end.

collect_result_pairs(Results) ->
    collect_result_pairs(Results, []).

collect_result_pairs([{ClientId, _} = Pair | Rest], Acc) when is_binary(ClientId) ->
    collect_result_pairs(Rest, [Pair | Acc]);
collect_result_pairs([_Other | Rest], Acc) ->
    %% Drop elements that are not {ClientId, Result} pairs; the matching
    %% mark is resolved as a failed round and released by tag.
    collect_result_pairs(Rest, Acc);
collect_result_pairs(_Tail, Acc) ->
    Acc.

length_safe(L) ->
    try length(L) of
        N -> N
    catch
        _:_ -> 0
    end.

mark_current(ProductKey, ClientId, Tag) ->
    Tab = ?TAB_STATE(shard_of(ProductKey, ClientId)),
    case ets:lookup(Tab, {ProductKey, ClientId}) of
        [#bcast_client_state{claim = {Tag, _Ts}}] -> true;
        _ -> false
    end.

%%--------------------------------------------------------------------
%% Client lifecycle cleanup
%%--------------------------------------------------------------------

cleanup_client(ClientId, Pid, ProductKey, State = #state{shard = Shard}) ->
    emqx_bcast:unregister_device(ProductKey, ClientId, Pid),
    case ets:lookup(?TAB_STATE(Shard), {ProductKey, ClientId}) of
        [#bcast_client_state{pid = Pid, claim = Claim, inflight = Window} = Row] ->
            %% A new session restages sent deliveries. Release only an unfinished
            %% round by tag, so a delayed release cannot revoke a new claim.
            Next =
                case Claim of
                    undefined -> State;
                    {Tag, _} -> release_tags_later(State, [{ProductKey, ClientId, Tag}])
                end,
            case [E || {_, Ack} = E <- Window, Ack =/= false] of
                [] ->
                    row_delete(Next, Row);
                Keep ->
                    drop_row_indexes(Shard, Row),
                    row_put(Shard, Row#bcast_client_state{
                        topics = [], claim = undefined, rearm_at = undefined, inflight = Keep
                    }),
                    Next
            end;
        _ ->
            State
    end.

%%--------------------------------------------------------------------
%% Ack / window accounting
%%--------------------------------------------------------------------

%% Transition the window entry to ack-in-flight when a real PUBACK
%% matches a delivery. The entry then stays until the core-applied
%% confirmation deletes it, so duplicate PUBACKs never double-count.
mark_ack_in_flight(ProductKey, ClientId, DeliveryId) ->
    Tab = ?TAB_STATE(shard_of(ProductKey, ClientId)),
    case ets:lookup(Tab, {ProductKey, ClientId}) of
        [#bcast_client_state{} = Row] ->
            case lists:keytake(DeliveryId, 1, Row#bcast_client_state.inflight) of
                {value, {DeliveryId, false}, Rest} ->
                    %% Rewrite only the inflight field (window=1 makes it a
                    %% one-element list) instead of the whole row.
                    Now = erlang:system_time(millisecond),
                    ets:update_element(
                        Tab,
                        {ProductKey, ClientId},
                        {#bcast_client_state.inflight, [{DeliveryId, {true, Now}} | Rest]}
                    ),
                    true;
                {value, {DeliveryId, {_, _}}, _} ->
                    pending;
                _ ->
                    false
            end;
        [] ->
            false
    end.

%% Only a matching ACK opens the window and consumes an overlapping trigger.
take_ack_in_flight(ProductKey, ClientId, DeliveryId) ->
    Tab = ?TAB_STATE(shard_of(ProductKey, ClientId)),
    case ets:lookup(Tab, {ProductKey, ClientId}) of
        [#bcast_client_state{} = Row] ->
            case lists:keytake(DeliveryId, 1, Row#bcast_client_state.inflight) of
                {value, {DeliveryId, {Status, _Ts}}, Rest} ->
                    %% Rewrite only the inflight field instead of the whole row.
                    ets:update_element(
                        Tab,
                        {ProductKey, ClientId},
                        {#bcast_client_state.inflight, Rest}
                    ),
                    Status;
                _ ->
                    false
            end;
        [] ->
            false
    end.
%%--------------------------------------------------------------------
%% Ack routing (core-applied confirmations back to the origin shards)
%%--------------------------------------------------------------------

%% Pairs: [{ClientId, ProductKey, DeliveryId, RemQueued}]
-spec ack_applied([{binary(), binary(), binary() | {duplicate, binary()}, boolean() | unknown}]) ->
    ok.
ack_applied(Pairs) ->
    lists:foreach(
        fun({Shard, Sub}) ->
            gen_server:cast(shard_name(Shard), {ack_applied_batch, Sub})
        end,
        group_ack_pairs(Pairs)
    ),
    ok.

%% Claim results routed back from the core's server worker pool after an
%% asynchronous want_next.
-spec deliver_results_remote(non_neg_integer(), list(), list()) -> ok.
deliver_results_remote(Shard, Results, Marks) ->
    gen_server:cast(shard_name(Shard), {deliver_results, Results, Marks}),
    ok.

group_ack_pairs(Pairs) ->
    lists:foldr(
        fun(Pair = {ClientId, ProductKey, _Did, _Rem}, Acc) ->
            Shard = shard_of(ProductKey, ClientId),
            case lists:keyfind(Shard, 1, Acc) of
                {Shard, List} -> lists:keyreplace(Shard, 1, Acc, {Shard, [Pair | List]});
                false -> [{Shard, [Pair]} | Acc]
            end
        end,
        [],
        Pairs
    ).

%%--------------------------------------------------------------------
%% Stale claim-round sweep
%%--------------------------------------------------------------------

%% Release claim rounds older than the stale age and re-claim the clients
%% (their backlog keeps draining even after a dropped cast). The claim
%% counter is reconciled from the authoritative row table in the same pass
%% (backstop for a crash between a row update and its counter update; the
%% flush path itself is O(pending) thanks to the per-shard counter). The
%% pass also expires ack-in-flight marks older than their TTL (a lost
%% core-applied confirmation would otherwise hold the window closed
%% forever). One ets:foldl traversal replaces the former ets:tab2list
%% materialization plus two list comprehensions plus the stale filter,
%% which allocated every partition row up to three times per sweep tick.
sweep_stale_marks(State) ->
    Shard = State#state.shard,
    Now = erlang:system_time(millisecond),
    try
        {Claimed, StaleRev, ExpiredRev, RearmRev} = ets:foldl(
            fun(Row, Acc) -> sweep_row(Row, Now, Acc) end,
            {0, [], [], []},
            ?TAB_STATE(Shard)
        ),
        cnt_put(Shard, claim, Claimed),
        State1 = expire_ack_in_flight(Shard, lists:reverse(ExpiredRev), State),
        release_stale_claims(Shard, StaleRev),
        safe_drain_deferred_claims(Shard, RearmRev, State1)
    catch
        error:badarg ->
            State;
        %% Anything else used to take the shard down - and with it the client
        %% state of its whole partition, including every deferred-claim mark
        %% this sweep exists to revisit. The sweep runs every
        %% ?CLAIM_STALE_SWEEP_MS and re-reads the table, so reporting the
        %% failure and keeping the state is enough to carry on; a `badarg` is
        %% the same transient ETS/mnesia hiccup the call sites treat as "not
        %% now", the rest is a bug that would otherwise be invisible in a
        %% shard that silently restarted.
        Class:Reason:Stacktrace ->
            ?SLOG(error, #{
                msg => "bcast_sweep_stale_marks_failed",
                shard => Shard,
                exception => Class,
                reason => Reason,
                stacktrace => Stacktrace
            }),
            State
    end.

sweep_row(
    #bcast_client_state{key = {PK, DN}, claim = Claim, rearm_at = Mark, inflight = Window},
    Now,
    {Count, Stale, Expired, Rearm}
) ->
    Expired1 = lists:foldl(
        fun
            ({Did, {_, Ts} = Ack}, Acc) when Now - Ts > ?ACK_INFLIGHT_TTL_MS ->
                [{PK, DN, Did, Ack} | Acc];
            (_, Acc) ->
                Acc
        end,
        Expired,
        Window
    ),
    case claim_started(Claim) of
        undefined ->
            Next =
                case Mark of
                    {Ts, _} when is_integer(Ts) -> [{PK, DN} | Rearm];
                    _ -> Rearm
                end,
            {Count, Stale, Expired1, Next};
        {Tag, Ts} when Now - Ts > ?CLAIM_STALE_AGE_MS ->
            {Count + 1, [{DN, Tag, PK} | Stale], Expired1, Rearm};
        _ ->
            {Count + 1, Stale, Expired1, Rearm}
    end.

release_stale_claims(Shard, Stale) ->
    Live = [
        Mark
     || Mark = {DN, Tag, PK} <- lists:reverse(Stale), clear_row_claim(PK, DN, Tag) =:= ok
    ],
    case Live of
        [] ->
            ok;
        _ ->
            ?SLOG(warning, #{msg => "bcast_stale_claim_released", marks => length(Live)}),
            submit_to_worker(fun() -> do_release_tags_confirm(Shard, Live) end)
    end.

%% The deferred-claim drain is the last phase of the sweep, so its failure must
%% not throw away what the sweep already applied: the claim counter it
%% reconciled, the stale rounds it released, the marks it expired. The state
%% handed in carries those; on failure the drain is skipped for this pass and
%% the marks it would have retried stay marked (its own refusal path re-arms
%% them, and the next sweep comes back to them).
safe_drain_deferred_claims(Shard, RearmRev, State) ->
    try drain_deferred_claims(Shard, RearmRev, State) of
        State1 ->
            State1
    catch
        Class:Reason:Stacktrace ->
            ?SLOG(error, #{
                msg => "bcast_deferred_claim_drain_failed",
                shard => Shard,
                deferred => length(RearmRev),
                exception => Class,
                reason => Reason,
                stacktrace => Stacktrace
            }),
            State
    end.

%% Expire ack-in-flight marks whose core-applied confirmation was lost:
%% remove the window entry (atomically, so a row recreated between the
%% scan and the write is untouched), release the core claim so the
%% delivery is re-queued, and re-claim the client (at-least-once). A
%% confirmation that lands between the scan and the take simply wins:
%% the entry is gone, the take is a no-op, and the release is idempotent
%% on the core side (the claim is already consumed).
expire_ack_in_flight(_Shard, [], State) ->
    State;
expire_ack_in_flight(Shard, Expired, State) ->
    {State1, Count, SampleRev} = lists:foldl(
        fun({PK, DN, Did, Mark}, {St, N, Sample}) ->
            case take_expired_ack_in_flight(PK, DN, Did, Mark) of
                true ->
                    St1 = reclaim_online(
                        PK, DN, Shard, release_claims_later(St, [{PK, DN, Did}])
                    ),
                    Entry = #{
                        product_key => PK,
                        clientid => DN,
                        delivery_id => Did
                    },
                    {St1, N + 1, [Entry | Sample]};
                false ->
                    {St, N, Sample}
            end
        end,
        {State, 0, []},
        Expired
    ),
    log_expired_ack_marks(Shard, Count, lists:reverse(SampleRev)),
    State1.

log_expired_ack_marks(_Shard, 0, _Sample) ->
    ok;
log_expired_ack_marks(Shard, Count, Sample) ->
    ?SLOG(warning, #{
        msg => "bcast_ack_in_flight_expired",
        node => node(),
        shard => Shard,
        count => Count,
        sample => lists:sublist(Sample, 5)
    }).

%% Atomically drop the expired mark from the row's window (returns true
%% when the row still carried exactly this mark). The match spec guards
%% on the whole inflight field so a row recreated after the scan (new
%% session, new window entries) is never clobbered.
take_expired_ack_in_flight(PK, DN, Did, Mark) ->
    Tab = ?TAB_STATE(shard_of(PK, DN)),
    Old = [{Did, Mark}],
    %% The match spec below requires inflight to be exactly this one element:
    %% window is 1, so with a larger window this function would never match and
    %% the ack-in-flight mark would be leaked without a trace.
    Rest = [],
    %% The replacement body must be a double-wrapped tuple: a bare tuple
    %% in a match spec body is parsed as a function call. The field order
    %% mirrors the bcast_client_state record.
    MS = [
        {
            #bcast_client_state{
                key = {PK, DN},
                %% Unmentioned record fields expand to their record
                %% default (undefined), not '_': name them explicitly.
                product_key = '_',
                clientid = '_',
                pid = '$1',
                claim = '$2',
                inflight = Old,
                topics = '$3',
                rearm_at = '$4'
            },
            [],
            [{{bcast_client_state, {{PK, DN}}, PK, DN, '$1', '$2', Rest, '$3', '$4'}}]
        }
    ],
    try
        ets:select_replace(Tab, MS) =:= 1
    catch
        error:badarg -> false
    end.

%%--------------------------------------------------------------------
%% Pool restart helpers
%%--------------------------------------------------------------------

maybe_replay_deferred(State = #state{deferred_deliveries = []}) ->
    State;
maybe_replay_deferred(State = #state{deferred_deliveries = Deferred}) ->
    case emqx_bcast_utils:pool_available(?WORKER_POOL) of
        true ->
            lists:foldl(
                fun({results, Results, Marks}, AccState) ->
                    dispatch_deliver_results(Results, Marks, AccState)
                end,
                State#state{deferred_deliveries = [], deferred_retry_count = 0},
                lists:reverse(Deferred)
            );
        false ->
            Count = State#state.deferred_retry_count + 1,
            case Count rem 30 of
                0 ->
                    ?SLOG(warning, #{
                        msg => "bcast_deferred_delivery_retry",
                        deferred_deliveries => length(Deferred),
                        retries => Count
                    });
                _ ->
                    ok
            end,
            schedule_deferred_retry(State#state{deferred_retry_count = Count})
    end.

schedule_deferred_retry(State) ->
    Token = make_ref(),
    Timer = erlang:send_after(
        ?POOL_RESTART_RETRY_MS, self(), {retry_deferred, Token}
    ),
    State#state{deferred_retry = {Token, Timer}}.

cancel_deferred_retry(undefined) ->
    ok;
cancel_deferred_retry({_Token, Timer}) ->
    emqx_bcast_utils:cancel_timer(Timer).

cancel_restart_owner(undefined) ->
    ok;
cancel_restart_owner({MRef, _Pid}) ->
    erlang:demonitor(MRef, [flush]),
    ok.

submit_to_worker(Fun) ->
    case emqx_bcast_utils:submit_pool(?WORKER_POOL, Fun) of
        ok ->
            ok;
        {error, Reason} = Error ->
            %% Never run the task inline in the pull_shard gen_server: the
            %% task may contain long RPCs. Propagate the error instead of
            %% swallowing it.
            ?SLOG(warning, #{
                msg => "bcast_worker_pool_submit_failed",
                pool => ?WORKER_POOL,
                reason => Reason
            }),
            Error
    end.

%%--------------------------------------------------------------------
%% Release accumulation & batched flush
%%--------------------------------------------------------------------

%% Batch did-releases; flushed as grouped async casts (one per index
%% shard) on the release timer/size - never one spawn or RPC per release.
%% Used where no immediate reclaim follows (client gone / unsubscribed),
%% so ordering against new claims does not matter: the claim lease is the
%% backstop.
release_claims_later(State, []) ->
    State;
release_claims_later(State, Claims) ->
    S = State#state{release_claims = Claims ++ State#state.release_claims},
    arm_release_flush(S).

release_tags_later(State, []) ->
    State;
release_tags_later(State, Tags) ->
    S = State#state{release_tags = Tags ++ State#state.release_tags},
    arm_release_flush(S).

arm_release_flush(State = #state{release_timer = undefined}) ->
    Total = length(State#state.release_tags) + length(State#state.release_claims),
    case Total >= ?RELEASE_FLUSH_COUNT of
        true ->
            self() ! flush_releases,
            State;
        false ->
            State#state{
                release_timer = erlang:send_after(?RELEASE_FLUSH_MS, self(), flush_releases)
            }
    end;
arm_release_flush(State) ->
    State.

flush_releases(State = #state{release_tags = [], release_claims = []}) ->
    State;
flush_releases(State) ->
    Tags = State#state.release_tags,
    Claims = State#state.release_claims,
    case {Tags, Claims} of
        {[], []} ->
            State;
        _ ->
            _ = emqx_bcast_index_owner:release_client_claims_async(Tags),
            _ = emqx_bcast_index_owner:release_claims_async(Claims),
            State#state{release_tags = [], release_claims = []}
    end.
