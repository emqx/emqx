%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
%% Multi-node e2e: BatchPub cross-node delivery and replay index
%% replication across a two-core-node cluster.
-module(emqx_bcast_cluster_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").
-include("emqx_bcast.hrl").

-define(PAYLOAD, <<"cluster_test_payload">>).
-define(DEFAULT_RECV_TIMEOUT_MS, 3_000).
-define(ASYNC_TIMEOUT_MS, 30_000).
-define(ASYNC_WAIT_ATTEMPTS, 600).

all() -> emqx_common_test_helpers:all(?MODULE).

suite() -> [{timetrap, {minutes, 3}}].

init_per_testcase(Name, Config) ->
    Cluster = emqx_cth_cluster:mk_nodespecs(
        [
            {bcast_cl1, #{role => core, apps => apps()}},
            {bcast_cl2, #{role => core, apps => apps()}}
        ],
        #{work_dir => emqx_cth_suite:work_dir(Name, Config)}
    ),
    [{cluster, Cluster} | Config].

end_per_testcase(_, Config) ->
    emqx_cth_cluster:stop(?config(cluster, Config)).

apps() ->
    [
        {emqx, #{config => #{<<"authorization">> => #{<<"no_match">> => <<"allow">>}}}},
        emqx_bcast
    ].

%% helpers

connect(Node, ClientId) ->
    Port = emqx_cth_cluster:get_tcp_mqtt_port(Node),
    {ok, C} = emqtt:start_link([
        {host, "127.0.0.1"}, {port, Port}, {clean_start, true}, {clientid, ClientId}
    ]),
    {ok, _} = emqtt:connect(C),
    C.

sub(C, Topic) ->
    emqtt:subscribe(C, Topic, 1).

recv(Count) -> recv(Count, ?DEFAULT_RECV_TIMEOUT_MS).
recv(Count, Timeout) -> recv(Count, Timeout, []).
recv(0, _Timeout, Msgs) ->
    Msgs;
recv(Count, Timeout, Msgs) ->
    receive
        {publish, Msg} -> recv(Count - 1, Timeout, [Msg | Msgs])
    after Timeout -> Msgs
    end.

recv_ordered(Count) ->
    lists:reverse(recv(Count, ?ASYNC_TIMEOUT_MS)).

recv_payloads(Count) ->
    recv_payloads(Count, ?ASYNC_TIMEOUT_MS).

recv_payloads(Count, Timeout) ->
    recv_payloads(Count, #{}, Timeout).

recv_payloads(Count, Acc, _Timeout) when map_size(Acc) >= Count ->
    maps:keys(Acc);
recv_payloads(Count, Acc, Timeout) ->
    receive
        {publish, #{payload := Payload}} ->
            recv_payloads(Count, maps:put(Payload, true, Acc), Timeout)
    after Timeout ->
        maps:keys(Acc)
    end.

wait_for_fresh_second() ->
    Now = erlang:system_time(millisecond),
    ct:sleep(1000 - (Now rem 1000) + 20).

topic(DN) -> <<"/default/", DN/binary, "/user/get">>.

api_call(Node, Body) ->
    erpc:call(Node, emqx_bcast_api, handle, [post, [<<"pub">>], #{body => Body}]).

wait_until(Fun, Attempts) when Attempts > 0 ->
    case Fun() of
        true ->
            true;
        _ ->
            %% Peer nodes run without a Common Test controller.
            timer:sleep(100),
            wait_until(Fun, Attempts - 1)
    end;
wait_until(_Fun, 0) ->
    false.

%% Channel pids and subscription tables are node-local: resolve the channel
%% for ClientId on Node and check EMQX's subscription tables there.
node_client_subscribed(Node, ClientId, Topic) ->
    erpc:call(
        Node,
        fun() ->
            case emqx_cm:lookup_channels(ClientId) of
                [Pid | _] ->
                    lists:any(
                        fun({Filter, _}) -> emqx_topic:match(Topic, Filter) end,
                        emqx_broker:subscriptions(Pid)
                    );
                _ ->
                    false
            end
        end
    ).

wait_channel_gone(Node, ClientId) ->
    wait_until(
        fun() -> erpc:call(Node, emqx_cm, lookup_channels, [ClientId]) =:= [] end,
        100
    ).

delivery_owned_by(OwnerNode, TargetNode) ->
    delivery_owned_by(OwnerNode, TargetNode, 0).

delivery_owned_by(OwnerNode, TargetNode, Attempts) when Attempts < 1000 ->
    DeliveryId = erpc:call(OwnerNode, emqx_bcast_utils, gen_guid, []),
    DeliveryShard = erpc:call(
        OwnerNode, emqx_bcast_index_owner, shard_of_delivery, [DeliveryId]
    ),
    case erpc:call(OwnerNode, emqx_bcast_index_owner, shard_owner, [DeliveryShard]) of
        TargetNode -> DeliveryId;
        _ -> delivery_owned_by(OwnerNode, TargetNode, Attempts + 1)
    end.

device_on_node(OwnerNode, TargetNode, PK, I) ->
    DN = <<"cl_reporter_async_", (integer_to_binary(I))/binary>>,
    Shard = erlang:phash2({PK, DN}, erpc:call(OwnerNode, emqx_bcast_index_owner, shard_count, [])),
    case erpc:call(OwnerNode, emqx_bcast_index_owner, shard_owner, [Shard]) of
        TargetNode -> DN;
        _ -> device_on_node(OwnerNode, TargetNode, PK, I + 1)
    end.

settle_cluster(Nodes) ->
    emqx_bcast_test_cluster:wait_ready(Nodes, Nodes).

%% tests

-doc "A second core can reuse an inline MessageId while the first core has promotion paused.".
t_immediate_reuse_on_another_core(Config) ->
    [N1, N2] = emqx_cth_cluster:start(?config(cluster, Config)),
    settle_cluster([N1, N2]),
    Args = [emqx_bcast_sup, emqx_bcast_promoter],
    ok = erpc:call(N1, supervisor, terminate_child, Args),
    try
        {ok, 200, _, #{<<"MessageId">> := Id}} = api_call(N1, #{
            <<"Action">> => <<"BatchPub">>,
            <<"ProductKey">> => <<"default">>,
            <<"DeviceName">> => [<<"first">>],
            <<"Qos">> => 1,
            <<"MessageExpiryInterval">> => 120,
            <<"MessageContent">> => base64:encode(?PAYLOAD)
        }),
        ok = publish_message(N2, <<"default">>, [<<"second">>], Id, 1),
        ?assertEqual(1, erpc:call(N1, emqx_bcast_intake, depth, []))
    after
        {ok, _} = erpc:call(N1, supervisor, restart_child, Args)
    end.

-doc "A remote intake batch moving to a local shard during recount is charged once.".
t_quota_remote_handoff(Config) ->
    {Leader, Peer, PK, DN, Did} = remote_admission(Config),
    Owner = emqx_bcast_index_owner,
    ok = erpc:call(Leader, fun() ->
        ok = meck:new(emqx_rpc, [passthrough, no_link]),
        ok = Owner:quota_update_local(100),
        Once = atomics:new(1, []),
        meck:expect(emqx_rpc, call, fun(Key, Node, Module, Function, Args, Timeout) ->
            Reply = meck:passthrough([Key, Node, Module, Function, Args, Timeout]),
            case Args of
                [0, {quota_sync_state, _, _}, _] ->
                    atomics:add_get(Once, 1, 1) =:= 1 andalso
                        erpc:call(Peer, Owner, append_batch, [[{PK, DN, Did}]]),
                    Local = emqx_bcast_utils:gen_guid(),
                    ok = Owner:admit(PK, [DN], Local),
                    ok = Owner:release_admit(PK, [DN], Local);
                _ ->
                    ok
            end,
            Reply
        end)
    end),
    Name = {emqx_bcast_index_owner_0, Leader},
    Name ! quota_recount,
    ?assert(wait_until(fun() -> not maps:get(quota_recount_running, sys:get_state(Name)) end, 100)),
    ?assertEqual(1, erpc:call(Leader, Owner, pending_count_for, [{PK, DN}])),
    ?assertEqual(1, erpc:call(Leader, Owner, pending_count_local, [])).

remote_admission(Config) ->
    [Leader, Peer] = emqx_cth_cluster:start(?config(cluster, Config)),
    settle_cluster([Leader, Peer]),
    PK = <<"default">>,
    DN = device_on_node(Leader, Leader, PK, 1),
    Did = emqx_bcast_utils:gen_guid(),
    Owner = emqx_bcast_index_owner,
    ok = erpc:call(Peer, fun() ->
        ok = supervisor:terminate_child(emqx_bcast_sup, emqx_bcast_promoter),
        ok = Owner:admit(PK, [DN], Did),
        {ok, _} = emqx_bcast_intake:enqueue(#{delivery_id => Did, devices => [DN]}),
        ok
    end),
    {Leader, Peer, PK, DN, Did}.

-doc "Rebuild retries a failed read of remote intake charges before recounting.".
t_quota_recovery_retries_read(Config) ->
    check_quota_recovery(Config, read).

-doc "Rebuild retries a failed handoff to the remote intake before recounting.".
t_quota_recovery_retries_write(Config) ->
    check_quota_recovery(Config, write).

check_quota_recovery(Config, Fault) ->
    {Leader, Peer, PK, DN, Did} = remote_admission(Config),
    Owner = emqx_bcast_index_owner,
    ok = erpc:call(Peer, emqx_bcast_SUITE, commit_admitted, [PK, [DN], Did]),
    ?assert(wait_until(fun() -> erpc:call(Leader, ets, member, [bcast_msg, Did]) end, 100)),
    Parent = self(),
    ok = erpc:call(Leader, fun() ->
        ok = meck:new(emqx_rpc, [passthrough, no_link]),
        Once = atomics:new(1, []),
        meck:expect(emqx_rpc, call, fun(Key, Node, Module, Function, Args, Timeout) ->
            Match =
                case {Fault, Args} of
                    {read, [0, charged_ids, _]} -> true;
                    {write, [0, {recovered_charges, _}, _]} -> true;
                    _ -> false
                end,
            case Node =:= Peer andalso Match andalso atomics:add_get(Once, 1, 1) =:= 1 of
                true ->
                    Parent ! {injected, Did},
                    {badrpc, timeout};
                false ->
                    meck:passthrough([Key, Node, Module, Function, Args, Timeout])
            end
        end)
    end),
    try
        ok = erpc:call(Leader, Owner, rebuild_index, []),
        receive
            {injected, Did} -> ok
        after 1000 -> ct:fail(missing_fault)
        end,
        ?assertEqual(1, erpc:call(Leader, Owner, pending_count_for, [{PK, DN}])),
        ?assertEqual(1, erpc:call(Leader, Owner, pending_count_local, [])),
        Cleared = fun() -> erpc:call(Peer, emqx_bcast_intake, charged_ids, []) =:= [] end,
        ?assert(wait_until(Cleared, 50)),
        ?assertEqual(1, erpc:call(Leader, Owner, pending_count_local, []))
    after
        erpc:call(Leader, meck, unload, [emqx_rpc])
    end.

-doc "A remote full device rejects the whole batch while its shard is busy and reopens on ACK.".
t_remote_device_quota(Config) ->
    [Leader, Peer] = emqx_cth_cluster:start(?config(cluster, Config)),
    settle_cluster([Leader, Peer]),
    PK = <<"default">>,
    DN = <<"cl_ack_part_1">>,
    Shard = emqx_bcast_index_owner:shard_of({PK, DN}),
    ?assertEqual(Peer, erpc:call(Leader, emqx_bcast_index_owner, shard_owner, [Shard])),
    lists:foreach(
        fun(Node) ->
            ok = erpc:call(Node, emqx_bcast_config, update, [
                #{<<"max_pending_deliveries_per_device">> => 10}
            ])
        end,
        [Leader, Peer]
    ),
    [ok = publish_message(Peer, PK, [DN], undefined, 1) || _ <- lists:seq(1, 10)],
    Check = fun() -> erpc:call(Leader, emqx_bcast_index_owner, check_quota, [PK, [DN]]) end,
    ?assert(wait_until(fun() -> Check() =:= {error, {quota_exceeded, [DN]}} end, 50)),
    assert_pending_quota(Leader, 10),
    Name = list_to_atom("emqx_bcast_index_owner_" ++ integer_to_list(Shard)),
    ok = erpc:call(Peer, sys, suspend, [Name]),
    try
        Body = #{
            <<"Action">> => <<"BatchPub">>,
            <<"ProductKey">> => PK,
            <<"DeviceName">> => [DN, <<"free">>],
            <<"MessageContent">> => base64:encode(?PAYLOAD),
            <<"Qos">> => 1
        },
        {ok, 429, _, #{<<"Devices">> := [DN]}} = api_call(Peer, Body)
    after
        ok = erpc:call(Peer, sys, resume, [Name])
    end,
    {ok, [Did | _]} = erpc:call(Peer, emqx_bcast_storage, get_device_deliveries, [{PK, DN}]),
    counted = erpc:call(Peer, emqx_bcast_storage, process_ack, [PK, DN, Did]),
    ?assert(wait_until(fun() -> Check() =:= ok end, 50)),
    assert_pending_quota(Leader, 9).

-doc "A failed remote delete-epoch bump must not let management delete return success.".
t_failed_remote_epoch_blocks_delete_e2e(Config) ->
    [N1, N2] = emqx_cth_cluster:start(?config(cluster, Config)),
    settle_cluster([N1, N2]),
    Payload = <<"epoch-delete-failure">>,
    Hash = crypto:hash(sha256, Payload),
    {ok, 200, _, R} = api_call(N1, #{
        <<"Action">> => <<"RegisterMessage">>,
        <<"MessageContent">> => base64:encode(Payload)
    }),
    ApiId = maps:get(<<"MessageId">>, R),
    BeforeRemote = erpc:call(N2, emqx_bcast, msg_epoch, [Hash]),
    {Result, Hits} = erpc:call(N1, fun() ->
        HitCounter = atomics:new(1, []),
        ok = meck:new(emqx_rpc, [passthrough, no_link]),
        try
            ok = meck:expect(emqx_rpc, call, fun(M, Node, FMod, F, Args, Timeout) ->
                case
                    Node =:= N2 andalso FMod =:= emqx_bcast andalso
                        F =:= bump_msg_epoch
                of
                    true ->
                        atomics:add(HitCounter, 1, 1),
                        {badrpc, injected_unreachable};
                    false ->
                        meck:passthrough([M, Node, FMod, F, Args, Timeout])
                end
            end),
            Reply = emqx_bcast_api:handle(delete, [<<"messages">>, ApiId], #{}),
            {Reply, atomics:get(HitCounter, 1)}
        after
            meck:unload(emqx_rpc)
        end
    end),
    ?assert(Hits > 0),
    ?assertEqual(BeforeRemote, erpc:call(N2, emqx_bcast, msg_epoch, [Hash])),
    ?assertMatch({error, 500, _, _}, Result),
    ?assertMatch(
        {ok, 200, _, _},
        api_call_message(N1, get, ApiId)
    ),
    ?assertMatch(
        {ok, 200, _, _},
        api_call_message(N2, get, ApiId)
    ),
    ?assertMatch({ok, 200, _, _}, api_call_message(N1, delete, ApiId)),
    ?assertEqual(BeforeRemote + 1, erpc:call(N2, emqx_bcast, msg_epoch, [Hash])).

api_call_message(Node, Method, ApiId) ->
    erpc:call(Node, emqx_bcast_api, handle, [Method, [<<"messages">>, ApiId], #{}]).

%% Devices connected to different nodes must all receive the message when the
%% API request lands on only one of them. Resolve happens on every node, and
%% pool workers hand the message to remote channel pids via Erlang `!`.
-doc "QoS=0 BatchPub reaches devices connected to different cluster nodes.".
t_cluster_cross_node_delivery(Config) ->
    [N1, N2] = emqx_cth_cluster:start(?config(cluster, Config)),
    settle_cluster([N1, N2]),
    DN1 = <<"cl_dn1">>,
    DN2 = <<"cl_dn2">>,
    C1 = connect(N1, DN1),
    C2 = connect(N2, DN2),
    sub(C1, topic(DN1)),
    sub(C2, topic(DN2)),
    %% The subscribe hook casts into pull_shard asynchronously; the plugin
    %% reads EMQX's own subscription tables, so poll those on each node
    %% (channel pid -> subscriptions) until the subscriptions landed.
    Subscribed =
        wait_until(
            fun() ->
                node_client_subscribed(N1, DN1, topic(DN1)) andalso
                    node_client_subscribed(N2, DN2, topic(DN2))
            end,
            50
        ),
    ?assert(Subscribed),
    {ok, 200, _, _Resp} = api_call(N1, #{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"default">>,
        <<"DeviceName">> => [DN1, DN2],
        <<"MessageContent">> => base64:encode(?PAYLOAD),
        <<"Qos">> => 0
    }),
    Msgs1 = recv(1, ?ASYNC_TIMEOUT_MS),
    Msgs2 = recv(1, ?ASYNC_TIMEOUT_MS),
    ?assertEqual(1, length(Msgs1)),
    ?assertEqual(1, length(Msgs2)),
    ?assertMatch(#{payload := ?PAYLOAD}, hd(Msgs1)),
    ?assertMatch(#{payload := ?PAYLOAD}, hd(Msgs2)),
    emqtt:stop(C1),
    emqtt:stop(C2).

%% A QoS=1 delivery created via node1 must be replayable on node2: the
%% delivery record replicates through the mria shard, and the replay index
%% entry propagates to every node's local ETS via rpc cast.
-doc "QoS=1 delivery created on one node is replayed after reconnect on another node.".
t_cluster_offline_replay_on_other_node(Config) ->
    [N1, N2] = emqx_cth_cluster:start(?config(cluster, Config)),
    settle_cluster([N1, N2]),
    DN = <<"cl_offline_dn">>,
    PK = <<"default">>,
    {ok, 200, _, _Resp} = api_call(N1, #{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => PK,
        <<"DeviceName">> => [DN],
        <<"MessageContent">> => base64:encode(?PAYLOAD),
        <<"Qos">> => 1
    }),
    %% Index propagation and mria replication are async; wait until node2 can
    %% see both the index entry and the delivery record locally.
    Indexed =
        wait_until(
            fun() ->
                case erpc:call(N2, emqx_bcast_storage, get_device_deliveries, [{PK, DN}]) of
                    {ok, [_ | _] = DeliveryIds} ->
                        [] =/= erpc:call(N2, mnesia, dirty_read, [bcast_msg, hd(DeliveryIds)]);
                    _ ->
                        false
                end
            end,
            150
        ),
    ?assert(Indexed),
    C = connect(N2, DN),
    sub(C, topic(DN)),
    Msgs = recv(1, ?ASYNC_TIMEOUT_MS),
    ?assertEqual(1, length(Msgs)),
    ?assertMatch(#{payload := ?PAYLOAD}, hd(Msgs)),
    emqtt:stop(C).

%% A QoS=1 delivery for D1 and D2 created while both are offline, replayed and
%% acked by D1 on node1, must not be replayed again when D1 reconnects on
%% node2: ack state must be cluster-wide, not node-local.
-doc "Ack state is cluster-wide: a delivery acked on one node is not replayed on another.".
t_cluster_ack_idempotent_across_nodes(Config) ->
    [N1, N2] = emqx_cth_cluster:start(?config(cluster, Config)),
    settle_cluster([N1, N2]),
    DN1 = <<"cl_ack_dn1">>,
    DN2 = <<"cl_ack_dn2">>,
    PK = <<"default">>,
    {ok, 200, _, _} = api_call(N1, #{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => PK,
        <<"DeviceName">> => [DN1, DN2],
        <<"MessageContent">> => base64:encode(?PAYLOAD),
        <<"Qos">> => 1
    }),
    %% Index propagation and mria replication are async; wait until node2 can
    %% see the index entry locally.
    Indexed =
        wait_until(
            fun() ->
                case erpc:call(N2, emqx_bcast_storage, get_device_deliveries, [{PK, DN1}]) of
                    {ok, [_ | _]} -> true;
                    _ -> false
                end
            end,
            50
        ),
    ?assert(Indexed),
    C1 = connect(N1, DN1),
    sub(C1, topic(DN1)),
    Msgs1 = recv(1, ?ASYNC_TIMEOUT_MS),
    ?assertEqual(1, length(Msgs1)),
    %% D1 acks on node1; wait until node1 has processed the ack and removed
    %% the local index entry.
    Acked =
        wait_until(
            fun() ->
                {ok, []} =:= erpc:call(N1, emqx_bcast_storage, get_device_deliveries, [{PK, DN1}]) andalso
                    {ok, []} =:=
                        erpc:call(N2, emqx_bcast_storage, get_device_deliveries, [{PK, DN1}])
            end,
            50
        ),
    ?assert(Acked),
    emqtt:stop(C1),
    C2 = connect(N2, DN1),
    sub(C2, topic(DN1)),
    %% node2's local index still holds the entry, so with a node-local ack
    %% state it replays the already-acked delivery once more.
    Msgs2 = recv(1),
    ?assertEqual(0, length(Msgs2)),
    emqtt:stop(C2).

%%--------------------------------------------------------------------
%% Ledger combo B: cross-node terminal outcomes close the cluster ledger
%%--------------------------------------------------------------------

sub_qos0(C, Topic) ->
    emqtt:subscribe(C, Topic, 0).

node_metric(Node, Suffix) ->
    try
        erpc:call(Node, prometheus_counter, value, [
            ?BCAST_REGISTRY, <<"bcast_", Suffix/binary>>, []
        ])
    catch
        _:_ -> 0
    end.

cluster_metric(Nodes, Suffix) ->
    lists:sum([node_metric(N, Suffix) || N <- Nodes]).

-doc "Combined ledger scenario B (cluster): D1 acked as QoS1 on node2, D2\n"
"auto-acked as QoS0 on node1 and D3 canceled via management delete on\n"
"node1. When everything settles, the cluster-wide ledger closes\n"
"(sum(wanted) = sum(acked) + sum(auto_acked) + sum(canceled)) and the\n"
"delivered counter matches the real sends across nodes.".
t_metrics_ledger_combo_b_cluster(Config) ->
    [N1, N2] = emqx_cth_cluster:start(?config(cluster, Config)),
    settle_cluster([N1, N2]),
    Nodes = [N1, N2],
    PK = <<"default">>,
    D1 = <<"cl_b_d1">>,
    D2 = <<"cl_b_d2">>,
    D3 = <<"cl_b_d3">>,
    %% QoS1 subscriber: emqtt auto-PUBACKs -> acked
    C1 = connect(N2, D1),
    %% QoS0 subscriber: auto-ack path
    C2 = connect(N1, D2),
    sub(C1, topic(D1)),
    sub_qos0(C2, topic(D2)),
    Subscribed =
        wait_until(
            fun() ->
                node_client_subscribed(N2, D1, topic(D1)) andalso
                    node_client_subscribed(N1, D2, topic(D2))
            end,
            50
        ),
    ?assert(Subscribed),
    W0 = cluster_metric(Nodes, <<"batch_pub_qos1_wanted">>),
    A0 = cluster_metric(Nodes, <<"batch_pub_qos1_acked">>),
    AU0 = cluster_metric(Nodes, <<"batch_pub_qos1_auto_acked">>),
    C0 = cluster_metric(Nodes, <<"batch_pub_qos1_canceled">>),
    D0 = cluster_metric(Nodes, <<"batch_pub_qos1_delivered">>),
    R0 = cluster_metric(Nodes, <<"batch_pub_qos1_redelivered">>),
    {ok, 200, _, _} = api_call(N1, #{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => PK,
        <<"DeviceName">> => [D1, D2, D3],
        <<"MessageContent">> => base64:encode(?PAYLOAD),
        <<"Qos">> => 1
    }),
    Msgs = recv(2, ?ASYNC_TIMEOUT_MS),
    ?assertEqual(2, length(Msgs)),
    %% Settle async accounting: commit, sends, PUBACK, auto-ack.
    ?assert(
        wait_until(
            fun() -> cluster_metric(Nodes, <<"batch_pub_qos1_wanted">>) >= W0 + 3 end,
            100
        )
    ),
    ?assert(
        wait_until(
            fun() -> cluster_metric(Nodes, <<"batch_pub_qos1_delivered">>) >= D0 + 2 end,
            100
        )
    ),
    ?assert(
        wait_until(
            fun() -> cluster_metric(Nodes, <<"batch_pub_qos1_acked">>) >= A0 + 1 end,
            100
        )
    ),
    ?assert(
        wait_until(
            fun() -> cluster_metric(Nodes, <<"batch_pub_qos1_auto_acked">>) >= AU0 + 1 end,
            100
        )
    ),
    %% Core index removals lag the pull-side counters: wait until D1/D2 are
    %% gone on both nodes and only D3 is still queued, then cancel D3.
    Indexed =
        wait_until(
            fun() ->
                {ok, []} =:= erpc:call(N2, emqx_bcast_storage, get_device_deliveries, [{PK, D1}]) andalso
                    {ok, []} =:=
                        erpc:call(N1, emqx_bcast_storage, get_device_deliveries, [{PK, D1}]) andalso
                    {ok, []} =:=
                        erpc:call(N1, emqx_bcast_storage, get_device_deliveries, [{PK, D2}]) andalso
                    case erpc:call(N1, emqx_bcast_storage, get_device_deliveries, [{PK, D3}]) of
                        {ok, [_ | _]} -> true;
                        _ -> false
                    end
            end,
            100
        ),
    ?assert(Indexed),
    {ok, [D3Did]} = erpc:call(N1, emqx_bcast_storage, get_device_deliveries, [{PK, D3}]),
    ok = erpc:call(N1, emqx_bcast_storage, delete_delivery, [D3Did]),
    ?assert(
        wait_until(
            fun() -> cluster_metric(Nodes, <<"batch_pub_qos1_canceled">>) >= C0 + 1 end,
            100
        )
    ),
    ?assert(
        wait_until(
            fun() ->
                erpc:call(N1, emqx_bcast_storage, get_device_deliveries, [{PK, D3}]) =:= {ok, []} andalso
                    mnesia_safe_rows(N1) =:= 0
            end,
            100
        )
    ),
    %% The cluster ledger closes with no live backlog.
    ?assertEqual(3, cluster_metric(Nodes, <<"batch_pub_qos1_wanted">>) - W0),
    ?assertEqual(1, cluster_metric(Nodes, <<"batch_pub_qos1_acked">>) - A0),
    ?assertEqual(1, cluster_metric(Nodes, <<"batch_pub_qos1_auto_acked">>) - AU0),
    ?assertEqual(1, cluster_metric(Nodes, <<"batch_pub_qos1_canceled">>) - C0),
    ?assertEqual(0, cluster_metric(Nodes, <<"batch_pub_qos1_ttl_expired">>)),
    ?assertEqual(2, cluster_metric(Nodes, <<"batch_pub_qos1_delivered">>) - D0),
    ?assertEqual(0, cluster_metric(Nodes, <<"batch_pub_qos1_redelivered">>) - R0),
    emqtt:stop(C1),
    emqtt:stop(C2).

mnesia_safe_rows(Node) ->
    try
        erpc:call(Node, fun() ->
            length(mnesia:dirty_match_object(bcast_msg, #bcast_msg{_ = '_'}))
        end)
    catch
        _:_ -> -1
    end.

-doc "A core whose plugin is stopped must hand its shards over instead of\n"
"keeping them on dead processes: stopping the plugin leaves its modules loaded\n"
"in that node's code server, so readiness has to follow the plugin's\n"
"supervision tree and the surviving core has to rebuild the partitions that\n"
"changed hands.".
t_core_with_a_stopped_plugin_hands_its_shards_over(Config) ->
    [N1, N2] = emqx_cth_cluster:start(?config(cluster, Config)),
    settle_cluster([N1, N2]),
    ?assertEqual([N1, N2], lists:sort(erpc:call(N1, emqx_bcast, core_nodes, []))),
    %% Stop the plugin the way the plugin framework does it: the supervision
    %% tree goes down, the modules stay loaded.
    ok = erpc:call(N2, application, stop, [emqx_bcast]),
    ?assertEqual(undefined, erpc:call(N2, erlang, whereis, [emqx_bcast_sup])),
    ?assert(
        erpc:call(N2, erlang, function_exported, [
            emqx_bcast_pull_server_pool, want_next_async, 4
        ])
    ),
    %% A module probe would still call this node ready; it must leave shard
    %% ownership and claim targeting instead.
    ?assert(
        wait_until(
            fun() -> not erpc:call(N1, emqx_bcast, is_ready_core, [N2]) end,
            100
        )
    ),
    ?assertEqual([N1], erpc:call(N1, emqx_bcast, core_nodes, [])),
    ?assertEqual([N2], erpc:call(N1, emqx_bcast, unready_core_nodes, [])),
    Shards = lists:seq(0, erpc:call(N1, emqx_bcast_index_owner, shard_count, []) - 1),
    Owners = [erpc:call(N1, emqx_bcast_index_owner, shard_owner, [S]) || S <- Shards],
    ?assertEqual([N1], lists:usort(Owners)),
    %% The partitions that changed hands are dormant on the surviving core
    %% until a drive loads them: without that rebuild the survivor defers every
    %% append and no claim can be served.
    ?assert(wait_until(fun() -> all_partitions_active(N1, Shards) end, 200)),
    %% End to end: a QoS=1 delivery to a device on the surviving core still
    %% reaches the device and completes.
    DN = <<"cl_dn_stopped_plugin">>,
    C = connect(N1, DN),
    sub(C, topic(DN)),
    Subscribed = wait_until(fun() -> node_client_subscribed(N1, DN, topic(DN)) end, 50),
    ?assert(Subscribed),
    {ok, 200, _, _} = api_call(N1, #{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"default">>,
        <<"DeviceName">> => [DN],
        <<"MessageContent">> => base64:encode(?PAYLOAD),
        <<"Qos">> => 1
    }),
    Msgs = recv(1, ?ASYNC_TIMEOUT_MS),
    ?assertEqual(1, length(Msgs)),
    ?assertMatch(#{payload := ?PAYLOAD}, hd(Msgs)),
    Completed =
        wait_until(
            fun() ->
                {ok, []} =:=
                    erpc:call(N1, emqx_bcast_storage, get_device_deliveries, [
                        {<<"default">>, DN}
                    ])
            end,
            100
        ),
    ?assert(Completed),
    emqtt:stop(C).

%% Every partition the cluster assigns to Node answers as serving.
all_partitions_active(Node, Shards) ->
    lists:all(
        fun(Shard) ->
            case
                erpc:call(Node, emqx_bcast_index_owner, local_handle, [
                    Shard, {shard_status}, 5000
                ])
            of
                {true, _, _} -> true;
                _ -> false
            end
        end,
        Shards
    ).

-doc "A claim trigger must arm a client that connected while this node's\n"
"plugin was not running. A node that has just joined the cluster is still\n"
"syncing and starting the plugin, and a node that receives evacuated clients\n"
"can host them before its plugin is ready: both have no registry entry for\n"
"those clients, and the deliveries used to stay queued until the client's next\n"
"keepalive (minutes at a 600s keepalive, and forever if it never pings).".
t_trigger_arms_a_client_that_connected_before_the_plugin_was_ready(Config) ->
    [N1, N2] = emqx_cth_cluster:start(?config(cluster, Config)),
    settle_cluster([N1, N2]),
    DN = <<"cl_arm_dn">>,
    PK = <<"default">>,
    %% N2's plugin goes away, the client attaches there, and only then does the
    %% plugin come back: exactly the window the rolling upgrade passes through.
    ok = erpc:call(N2, application, stop, [emqx_bcast]),
    %% The readiness probe is cached for a few seconds, so give it time to
    %% notice that the node stopped serving.
    NotServing = wait_until(
        fun() -> not lists:member(N2, erpc:call(N1, emqx_bcast, plugin_running_nodes, [])) end, 50
    ),
    ?assert(NotServing),
    C = connect(N2, DN),
    sub(C, topic(DN)),
    Subscribed = wait_until(fun() -> node_client_subscribed(N2, DN, topic(DN)) end, 50),
    ?assert(Subscribed),
    {ok, _} = erpc:call(N2, application, ensure_all_started, [emqx_bcast]),
    Ready = wait_until(
        fun() -> lists:member(N2, erpc:call(N1, emqx_bcast, plugin_running_nodes, [])) end, 50
    ),
    ?assert(Ready),
    %% The plugin never saw the connect or the subscribe of this client.
    ?assertEqual(0, erpc:call(N2, ets, info, [bcast_device_registry, size])),
    {ok, 200, _, _} = api_call(N1, #{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => PK,
        <<"DeviceName">> => [DN],
        <<"MessageContent">> => base64:encode(?PAYLOAD),
        <<"Qos">> => 1
    }),
    %% One trigger is enough: the node verifies the client locally, arms it and
    %% claims its deliveries instead of skipping the device silently.
    Msgs = recv(1, ?ASYNC_TIMEOUT_MS),
    ?assertEqual(1, length(Msgs)),
    ?assertMatch(#{payload := ?PAYLOAD}, hd(Msgs)),
    ?assert(
        wait_until(fun() -> node_metric(N2, <<"batch_pub_qos1_armed_on_trigger">>) > 0 end, 50)
    ),
    ?assert(erpc:call(N2, ets, info, [bcast_device_registry, size]) > 0),
    emqtt:stop(C).

-doc "A client can connect while its node's plugin is stopped, then subscribe\n"
"again after the plugin starts. The post-commit subscription event must verify\n"
"the local channel, register the client and claim the existing backlog without\n"
"waiting for a ping or another publish trigger.".
t_subscription_after_plugin_start_arms_existing_client(Config) ->
    [N1, N2] = emqx_cth_cluster:start(?config(cluster, Config)),
    settle_cluster([N1, N2]),
    DN = <<"cl_sub_after_ready">>,
    PK = <<"default">>,
    ok = erpc:call(N2, application, stop, [emqx_bcast]),
    NotServing = wait_until(
        fun() -> not lists:member(N2, erpc:call(N1, emqx_bcast, plugin_running_nodes, [])) end,
        50
    ),
    ?assert(NotServing),
    C = connect(N2, DN),
    {ok, _, _} = sub(C, topic(DN)),
    ?assert(wait_until(fun() -> node_client_subscribed(N2, DN, topic(DN)) end, 50)),
    {ok, 200, _, _} = api_call(N1, #{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => PK,
        <<"DeviceName">> => [DN],
        <<"MessageContent">> => base64:encode(?PAYLOAD),
        <<"Qos">> => 1
    }),
    ?assert(
        wait_until(
            fun() -> erpc:call(N1, mnesia, table_info, [bcast_msg, size]) >= 1 end,
            100
        )
    ),
    {ok, _} = erpc:call(N2, application, ensure_all_started, [emqx_bcast]),
    ?assert(
        wait_until(
            fun() -> lists:member(N2, erpc:call(N1, emqx_bcast, plugin_running_nodes, [])) end,
            50
        )
    ),
    ?assertEqual(0, erpc:call(N2, ets, info, [bcast_device_registry, size])),
    {ok, _, _} = sub(C, <<"/default/+/user/get">>),
    [Msg] = recv(1, ?ASYNC_TIMEOUT_MS),
    ?assertMatch(#{payload := ?PAYLOAD}, Msg),
    ?assert(erpc:call(N2, ets, info, [bcast_device_registry, size]) > 0),
    emqtt:stop(C).

-doc "The trigger fallback resolves a channel by client id alone, so it has to\n"
"check that channel's own product before arming it: a BatchPub for a different\n"
"ProductKey used to register a client of another product under the request's\n"
"product and deliver to it, bypassing the product filter the connection hooks\n"
"apply.".
t_trigger_does_not_arm_a_client_of_another_product(Config) ->
    [N1, N2] = emqx_cth_cluster:start(?config(cluster, Config)),
    settle_cluster([N1, N2]),
    DN = <<"cl_other_pk_dn">>,
    OtherPK = <<"cl_other_pk">>,
    C = connect(N2, DN),
    %% Subscribed to everything, so nothing but the product membership could
    %% stop the delivery - which is the check the fallback used to skip.
    {ok, _, _} = sub(C, <<"#">>),
    ?assert(wait_until(fun() -> node_client_subscribed(N2, DN, <<"#">>) end, 50)),
    %% The client belongs to its own (default) product, so the request's product
    %% is missing from the registry and the fallback path is the one that runs.
    ?assertEqual({error, not_found}, erpc:call(N2, emqx_bcast, lookup_device, [{OtherPK, DN}])),
    ArmedBefore = node_metric(N2, <<"batch_pub_qos1_armed_on_trigger">>),
    {ok, 200, _, _} = api_call(N1, #{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => OtherPK,
        <<"DeviceName">> => [DN],
        <<"MessageContent">> => base64:encode(?PAYLOAD),
        <<"Qos">> => 1
    }),
    %% Let the request be promoted and the trigger fan out before judging.
    ?assert(
        wait_until(fun() -> cluster_metric([N1, N2], <<"batch_pub_qos1_wanted">>) > 0 end, 50)
    ),
    timer:sleep(500),
    ?assertEqual([], recv(1)),
    ?assertEqual(ArmedBefore, node_metric(N2, <<"batch_pub_qos1_armed_on_trigger">>)),
    ?assertEqual({error, not_found}, erpc:call(N2, emqx_bcast, lookup_device, [{OtherPK, DN}])),
    emqtt:stop(C).

-doc "A committed delivery queued while the client node's plugin was restarting\n"
"must resume from PING alone. The MQTT session is still connected and does not\n"
"subscribe again, so connect/subscribe/resume hooks cannot provide the wakeup.".
t_pending_delivery_resumes_after_client_plugin_restart(Config) ->
    [N1, N2] = emqx_cth_cluster:start(?config(cluster, Config)),
    settle_cluster([N1, N2]),
    DN = <<"cl_resume_dn1">>,
    PK = <<"default">>,
    %% This key's index shard is owned by N1. The delivery can therefore be
    %% durably committed and indexed while N2's plugin is down.
    C = connect(N2, DN),
    sub(C, topic(DN)),
    ?assert(wait_until(fun() -> node_client_subscribed(N2, DN, topic(DN)) end, 50)),
    ok = erpc:call(N2, application, stop, [emqx_bcast]),
    ?assert(
        wait_until(
            fun() ->
                not lists:member(N2, erpc:call(N1, emqx_bcast, plugin_running_nodes, []))
            end,
            100
        )
    ),
    {ok, 200, _, _} = api_call(N1, #{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => PK,
        <<"DeviceName">> => [DN],
        <<"MessageContent">> => base64:encode(?PAYLOAD),
        <<"Qos">> => 1
    }),
    Committed = wait_until(
        fun() ->
            case erpc:call(N1, emqx_bcast_storage, get_device_deliveries, [{PK, DN}]) of
                {ok, [_ | _]} -> true;
                _ -> false
            end
        end,
        100
    ),
    ?assert(Committed),
    {ok, _} = erpc:call(N2, application, ensure_all_started, [emqx_bcast]),
    settle_cluster([N1, N2]),
    pong = emqtt:ping(C),
    Msgs = recv(1, ?ASYNC_TIMEOUT_MS),
    ?assertEqual(1, length(Msgs)),
    ?assertMatch(#{payload := ?PAYLOAD}, hd(Msgs)),
    emqtt:stop(C).

-doc "Rebuilt offline queues preserve publication order when an index owner\n"
"changes. Message registration order is A/B while publication order is B/A,\n"
"so sorting the rebuild by MessageId reverses the queue.".
t_reused_message_fifo_survives_owner_handover(Config) ->
    [N1, N2] = emqx_cth_cluster:start(?config(cluster, Config)),
    settle_cluster([N1, N2]),
    PK = <<"default">>,
    Control = <<"cl_fifo_control">>,
    Handover = <<"cl_fifo_handover">>,
    PayloadA = <<"fifo-payload-a">>,
    PayloadB = <<"fifo-payload-b">>,
    %% Register A before B. The derived MessageIds therefore sort A before B,
    %% independently of the publication order used below.
    {ok, 200, _, RegA} = api_call(N1, #{
        <<"Action">> => <<"RegisterMessage">>,
        <<"MessageContent">> => base64:encode(PayloadA)
    }),
    MsgA = maps:get(<<"MessageId">>, RegA),
    {ok, 200, _, RegB} = api_call(N1, #{
        <<"Action">> => <<"RegisterMessage">>,
        <<"MessageContent">> => base64:encode(PayloadB)
    }),
    MsgB = maps:get(<<"MessageId">>, RegB),
    CControl = connect(N1, Control),
    sub(CControl, topic(Control)),
    ?assert(wait_until(fun() -> node_client_subscribed(N1, Control, topic(Control)) end, 50)),
    %% Delivery rows have second-granularity timestamps. Publish both at the
    %% start of one second so only MessageId can break the tie during rebuild.
    wait_for_fresh_second(),
    publish_message(N1, PK, [Control, Handover], MsgB, 1),
    publish_message(N1, PK, [Control, Handover], MsgA, 1),
    ?assertEqual(
        [PayloadB, PayloadA],
        [maps:get(payload, Msg) || Msg <- recv_ordered(2)]
    ),
    emqtt:stop(CControl),
    %% The handover device's shard is owned by N1. Stopping only its plugin
    %% makes N2 rebuild every partition from the durable rows.
    ok = erpc:call(N1, application, stop, [emqx_bcast]),
    emqx_bcast_test_cluster:wait_ready([N2], [N2]),
    C2 = connect(N2, Handover),
    sub(C2, topic(Handover)),
    ?assert(wait_until(fun() -> node_client_subscribed(N2, Handover, topic(Handover)) end, 50)),
    ?assertEqual(
        [PayloadB, PayloadA],
        [maps:get(payload, Msg) || Msg <- recv_ordered(2)]
    ),
    emqtt:stop(C2).

-doc "The same publication order survives an actual core shutdown and index\n"
"rebuild on the surviving core.".
t_reused_message_fifo_survives_core_shutdown(Config) ->
    [N1, N2] = emqx_cth_cluster:start(?config(cluster, Config)),
    settle_cluster([N1, N2]),
    PK = <<"default">>,
    Control = <<"cl_fifo_shutdown_control">>,
    SurvivorDevice = <<"cl_fifo_shutdown_handover">>,
    PayloadA = <<"shutdown-fifo-a">>,
    PayloadB = <<"shutdown-fifo-b">>,
    {ok, 200, _, RegA} = api_call(N1, #{
        <<"Action">> => <<"RegisterMessage">>,
        <<"MessageContent">> => base64:encode(PayloadA)
    }),
    MsgA = maps:get(<<"MessageId">>, RegA),
    {ok, 200, _, RegB} = api_call(N1, #{
        <<"Action">> => <<"RegisterMessage">>,
        <<"MessageContent">> => base64:encode(PayloadB)
    }),
    MsgB = maps:get(<<"MessageId">>, RegB),
    CControl = connect(N1, Control),
    sub(CControl, topic(Control)),
    ?assert(wait_until(fun() -> node_client_subscribed(N1, Control, topic(Control)) end, 50)),
    wait_for_fresh_second(),
    publish_message(N1, PK, [Control, SurvivorDevice], MsgB, 1),
    publish_message(N1, PK, [Control, SurvivorDevice], MsgA, 1),
    ?assertEqual(
        [PayloadB, PayloadA],
        [maps:get(payload, Msg) || Msg <- recv_ordered(2)]
    ),
    emqtt:stop(CControl),
    ok = emqx_cth_cluster:stop_node(N1),
    emqx_bcast_test_cluster:wait_ready([N2], [N2]),
    C2 = connect(N2, SurvivorDevice),
    sub(C2, topic(SurvivorDevice)),
    ?assert(
        wait_until(
            fun() -> node_client_subscribed(N2, SurvivorDevice, topic(SurvivorDevice)) end, 50
        )
    ),
    ?assertEqual(
        [PayloadB, PayloadA],
        [maps:get(payload, Msg) || Msg <- recv_ordered(2)]
    ),
    emqtt:stop(C2).

-doc """
Handover preserves durable ACKs. A replay after a lost ACK can add one matched
PUBACK, but the two targets still drain their quota and all delivery rows.
""".
t_partial_batch_ack_ledger_after_owner_handover(Config) ->
    [N1, N2] = emqx_cth_cluster:start(?config(cluster, Config)),
    settle_cluster([N1, N2]),
    PK = <<"default">>,
    D1 = <<"cl_ack_part_1">>,
    D2 = <<"cl_ack_part_14">>,
    DeviceShard = emqx_bcast_index_owner:shard_of({PK, D1}),
    ?assertEqual(DeviceShard, emqx_bcast_index_owner:shard_of({PK, D2})),
    ?assertEqual(N2, erpc:call(N1, emqx_bcast_index_owner, shard_owner, [DeviceShard])),
    C1 = connect(N1, D1),
    sub(C1, topic(D1)),
    ?assert(wait_until(fun() -> node_client_subscribed(N1, D1, topic(D1)) end, 50)),
    W0 = node_metric(N1, <<"batch_pub_qos1_wanted">>),
    A0 = node_metric(N1, <<"batch_pub_qos1_acked">>),
    publish_message(N1, PK, [D1, D2], undefined, 1),
    assert_device_publish(D1),
    ?assert(wait_until(fun() -> node_metric(N1, <<"batch_pub_qos1_acked">>) >= A0 + 1 end, 100)),
    PartiallyAcked = wait_until(
        fun() ->
            {ok, []} =:= erpc:call(N1, emqx_bcast_storage, get_device_deliveries, [{PK, D1}]) andalso
                case erpc:call(N1, emqx_bcast_storage, get_device_deliveries, [{PK, D2}]) of
                    {ok, [_ | _]} -> true;
                    _ -> false
                end
        end,
        100
    ),
    ?assert(PartiallyAcked),
    {ok, [DeliveryId]} = erpc:call(
        N1, emqx_bcast_storage, get_device_deliveries, [{PK, D2}]
    ),
    emqtt:stop(C1),
    ?assert(wait_channel_gone(N1, D1)),
    Before = erpc:call(N1, mnesia, dirty_read, [bcast_msg_acked, DeliveryId]),
    ok = erpc:call(N2, application, stop, [emqx_bcast]),
    emqx_bcast_test_cluster:wait_ready([N1], [N1]),
    {ok, Reopened} = erpc:call(N1, emqx_bcast_storage, get_device_deliveries, [{PK, D1}]),
    case Before of
        [#bcast_msg_acked{device_names = [D1]}] -> ?assertEqual([], Reopened);
        [] -> ?assert(Reopened =:= [] orelse Reopened =:= [DeliveryId])
    end,
    ?assertEqual(
        {ok, [DeliveryId]}, erpc:call(N1, emqx_bcast_storage, get_device_deliveries, [{PK, D2}])
    ),
    assert_pending_quota(N1, 1 + length(Reopened)),
    C1b = connect(N1, D1),
    sub(C1b, topic(D1)),
    ?assert(wait_until(fun() -> node_client_subscribed(N1, D1, topic(D1)) end, 50)),
    case Reopened of
        [] -> ?assertEqual([], recv(1));
        [DeliveryId] -> assert_device_publish(D1)
    end,
    ?assert(wait_until(fun() -> partial_ack_persisted(N1, DeliveryId, D1) end, 100)),
    assert_pending_quota(N1, 1),
    C2 = connect(N1, D2),
    sub(C2, topic(D2)),
    ?assert(wait_until(fun() -> node_client_subscribed(N1, D2, topic(D2)) end, 50)),
    assert_device_publish(D2),
    Drained = wait_until(
        fun() ->
            {ok, []} =:= erpc:call(N1, emqx_bcast_storage, get_device_deliveries, [{PK, D1}]) andalso
                {ok, []} =:= erpc:call(N1, emqx_bcast_storage, get_device_deliveries, [{PK, D2}])
        end,
        100
    ),
    ?assert(Drained),
    RowsGone = wait_until(
        fun() ->
            erpc:call(N1, fun() ->
                lists:all(
                    fun(Tab) -> mnesia:dirty_read(Tab, DeliveryId) =:= [] end,
                    [
                        bcast_msg,
                        bcast_msg_meta,
                        bcast_msg_meta_counter,
                        bcast_msg_acked,
                        bcast_msg_part_accounted
                    ]
                )
            end)
        end,
        100
    ),
    ?assert(RowsGone),
    assert_pending_quota(N1, 0),
    ExpectedAcks = 2 + length(Reopened),
    ?assert(
        wait_until(
            fun() -> node_metric(N1, <<"batch_pub_qos1_acked">>) >= A0 + ExpectedAcks end, 100
        )
    ),
    ?assertEqual(2, node_metric(N1, <<"batch_pub_qos1_wanted">>) - W0),
    ?assertEqual(ExpectedAcks, node_metric(N1, <<"batch_pub_qos1_acked">>) - A0),
    emqtt:stop(C1b),
    emqtt:stop(C2).

assert_device_publish(DN) ->
    Topic = topic(DN),
    ?assertMatch([#{topic := Topic, payload := ?PAYLOAD}], recv_ordered(1)).

assert_pending_quota(Node, Expected) ->
    ?assert(
        wait_until(
            fun() ->
                erpc:call(Node, emqx_bcast_storage, pending_delivery_count, []) =:= Expected
            end,
            100
        )
    ).

partial_ack_persisted(Node, DeliveryId, DN) ->
    erpc:call(Node, fun() ->
        mnesia:dirty_read(bcast_msg_acked, DeliveryId) =:=
            [
                #bcast_msg_acked{delivery_id = DeliveryId, device_names = [DN]}
            ] andalso
            case emqx_bcast_storage:get_delivery(DeliveryId) of
                {ok, #bcast_msg{counter = 1}, _} -> true;
                _ -> false
            end
    end).

-doc "A device shard accepts a QoS1 ACK while the delivery owner on another core is suspended.".
t_part_reporter_does_not_block_cross_core_ack(Config) ->
    [N1, N2] = emqx_cth_cluster:start(?config(cluster, Config)),
    settle_cluster([N1, N2]),
    PK = <<"cl_reporter_async">>,
    {ApiMsgId, MsgGuid} = erpc:call(N1, emqx_bcast_id, generate_message_id, []),
    Payload = <<"cluster reporter async">>,
    Hash = crypto:hash(sha256, Payload),
    ok = erpc:call(N1, emqx_bcast_storage, create_message, [
        ApiMsgId, MsgGuid, Hash, Payload
    ]),
    DeliveryId = delivery_owned_by(N1, N2),
    DN = device_on_node(N1, N1, PK, 1),
    {ok, _} = erpc:call(N1, emqx_bcast_storage, create_delivery, [
        DeliveryId, MsgGuid, PK, <<"tpl">>, [DN], 1
    ]),
    DeliveryShard = erpc:call(
        N1, emqx_bcast_index_owner, shard_of_delivery, [DeliveryId]
    ),
    OwnerName = list_to_atom(
        "emqx_bcast_index_owner_" ++ integer_to_list(DeliveryShard)
    ),
    Owner = erpc:call(N2, erlang, whereis, [OwnerName]),
    ?assert(is_pid(Owner)),
    ok = erpc:call(N2, sys, suspend, [Owner]),
    Parent = self(),
    Ack = spawn(fun() ->
        Result = erpc:call(N1, emqx_bcast_storage, process_ack, [PK, DN, DeliveryId]),
        Parent ! {cross_core_ack, self(), Result}
    end),
    AckResult =
        receive
            {cross_core_ack, Ack, Result} -> Result
        after 500 ->
            timeout
        end,
    ok = erpc:call(N2, sys, resume, [Owner]),
    case AckResult of
        counted ->
            ok;
        timeout ->
            receive
                {cross_core_ack, Ack, counted} -> ok
            after 5000 ->
                ?assert(false)
            end
    end,
    ?assertEqual(counted, AckResult),
    ?assert(
        wait_until(
            fun() ->
                erpc:call(N1, mnesia, dirty_read, [bcast_msg, DeliveryId]) =:= [] andalso
                    erpc:call(N1, mnesia, dirty_read, [bcast_msg_acked, DeliveryId]) =:= []
            end,
            100
        )
    ),
    ?assert(erpc:call(N2, erlang, is_process_alive, [Owner])).

-doc "A plugin roll under QoS1 publish load must account every committed\n"
"logical delivery in wanted even when rebuild delivers it before promoter\n"
"retry observes that the delivery rows are already gone.".
t_plugin_roll_restart_under_qos1_load(Config) ->
    [N1, N2] = emqx_cth_cluster:start(?config(cluster, Config)),
    settle_cluster([N1, N2]),
    PK = <<"default">>,
    DN = <<"cl_load_owner_dn">>,
    Count = 200,
    PerDevice = #{<<"max_pending_deliveries_per_device">> => 200},
    ok = erpc:call(N1, emqx_bcast_config, update, [PerDevice]),
    ok = erpc:call(N2, emqx_bcast_config, update, [PerDevice]),
    Payloads = [<<"load-payload-", (integer_to_binary(I))/binary>> || I <- lists:seq(1, Count)],
    C = connect(N1, DN),
    sub(C, topic(DN)),
    ?assert(wait_until(fun() -> node_client_subscribed(N1, DN, topic(DN)) end, 50)),
    W0 = node_metric(N1, <<"batch_pub_qos1_wanted">>),
    A0 = node_metric(N1, <<"batch_pub_qos1_acked">>),
    ok = erpc:call(N2, application, stop, [emqx_bcast]),
    ?assert(
        wait_until(
            fun() ->
                not lists:member(N2, erpc:call(N1, emqx_bcast, plugin_running_nodes, []))
            end,
            100
        )
    ),
    lists:foreach(
        fun(Payload) ->
            {ok, 200, _, _} = api_call(N1, #{
                <<"Action">> => <<"BatchPub">>,
                <<"ProductKey">> => PK,
                <<"DeviceName">> => [DN],
                <<"MessageContent">> => base64:encode(Payload),
                <<"Qos">> => 1
            })
        end,
        Payloads
    ),
    Promoted = wait_until(
        fun() ->
            node_metric(N1, <<"batch_pub_qos1_wanted">>) >= W0 + Count
        end,
        ?ASYNC_WAIT_ATTEMPTS
    ),
    ?assert(Promoted),
    {ok, _} = erpc:call(N2, application, ensure_all_started, [emqx_bcast]),
    settle_cluster([N1, N2]),
    emqtt:stop(C),
    ?assert(wait_channel_gone(N1, DN)),
    C2 = connect(N1, DN),
    sub(C2, topic(DN)),
    ?assert(wait_until(fun() -> node_client_subscribed(N1, DN, topic(DN)) end, 50)),
    ?assertEqual(lists:sort(Payloads), lists:sort(recv_payloads(Count))),
    Drained = wait_until(
        fun() ->
            case erpc:call(N1, emqx_bcast_storage, get_device_deliveries, [{PK, DN}]) of
                {ok, []} -> true;
                _ -> false
            end
        end,
        300
    ),
    ?assert(Drained),
    ?assert(
        wait_until(fun() -> node_metric(N1, <<"batch_pub_qos1_acked">>) >= A0 + Count end, 300)
    ),
    ?assertEqual(Count, node_metric(N1, <<"batch_pub_qos1_wanted">>) - W0),
    ?assertEqual(Count, node_metric(N1, <<"batch_pub_qos1_acked">>) - A0),
    emqtt:stop(C2).

-doc "High-concurrency reuse of one MessageId across multiple cores must not\n"
"exhaust distributed Mnesia transaction retries. Every request has a unique\n"
"delivery and device set, leaving the message/hash rows as the only shared\n"
"promotion state.".
t_concurrent_same_message_reuse_across_cores(Config) ->
    [N1, N2] = emqx_cth_cluster:start(?config(cluster, Config)),
    settle_cluster([N1, N2]),
    Payload = <<"cluster-reuse-hot-message">>,
    Hash = crypto:hash(sha256, Payload),
    ApiMsgId = emqx_bcast_utils:gen_api_uuid(),
    MsgId = emqx_bcast_utils:gen_guid(),
    ok = erpc:call(N1, emqx_bcast_storage, create_message, [
        ApiMsgId, MsgId, Hash, Payload
    ]),
    ?assert(
        wait_until(
            fun() ->
                erpc:call(
                    N2,
                    mnesia,
                    dirty_read,
                    [bcast_message, MsgId]
                ) =/= []
            end,
            100
        )
    ),
    Workers = 32,
    DevicesPerRequest = 241,
    Indexed = lists:zip(lists:seq(1, Workers), [
        reuse_cluster_promotion_entry(
            ApiMsgId,
            MsgId,
            Hash,
            Payload,
            I,
            DevicesPerRequest
        )
     || I <- lists:seq(1, Workers)
    ]),
    Specs = [
        {Index,
            case Index rem 2 of
                0 -> N2;
                1 -> N1
            end,
            Entry}
     || {Index, Entry} <- Indexed
    ],
    Results = run_cluster_promotions(Specs),
    ct:pal("cross-core same-MessageId promotion results: ~p", [Results]),
    ?assertEqual(
        [],
        [Result || Result <- Results, Result =/= {ok, [ok]}]
    ).

reuse_cluster_promotion_entry(ApiMsgId, MsgId, Hash, Payload, Worker, DeviceCount) ->
    Now = emqx_bcast_utils:now_sec(),
    #{
        payload => Payload,
        hash => Hash,
        api_msg_id => ApiMsgId,
        msg_id => MsgId,
        delivery_id => emqx_bcast_utils:gen_guid(),
        product_key => <<"PREUSECLUSTER">>,
        topic_template => <<"reuse/${productKey}/${deviceName}">>,
        devices => [
            iolist_to_binary(io_lib:format("CL-REUSE-~B-~B", [Worker, I]))
         || I <- lists:seq(1, DeviceCount)
        ],
        created_at => Now,
        expires_at => Now + 3600,
        epoch => 0
    }.

run_cluster_promotions(Specs) ->
    Parent = self(),
    Workers = [
        begin
            Pid = spawn(fun() ->
                Parent ! {promotion_ready, Index, self()},
                receive
                    go ->
                        Result =
                            try erpc:call(Node, emqx_bcast_storage, promote_batch, [[Entry]]) of
                                Promoted -> Promoted
                            catch
                                Class:Reason -> {error, {Class, Reason}}
                            end,
                        Parent ! {promotion_result, Index, Result}
                end
            end),
            {Index, Pid}
        end
     || {Index, Node, Entry} <- Specs
    ],
    wait_cluster_promotions_ready(length(Workers)),
    lists:foreach(fun({_Index, Pid}) -> Pid ! go end, Workers),
    Results = collect_cluster_promotion_results(length(Workers), #{}),
    [maps:get(Index, Results) || {Index, _Node, _Entry} <- Specs].

wait_cluster_promotions_ready(0) ->
    ok;
wait_cluster_promotions_ready(N) ->
    receive
        {promotion_ready, _Index, _Pid} ->
            wait_cluster_promotions_ready(N - 1)
    after 10000 ->
        ct:fail(promotion_worker_ready_timeout)
    end.

collect_cluster_promotion_results(0, Acc) ->
    Acc;
collect_cluster_promotion_results(N, Acc) ->
    receive
        {promotion_result, Index, Result} ->
            collect_cluster_promotion_results(N - 1, maps:put(Index, Result, Acc))
    after 60000 ->
        ct:fail({promotion_result_timeout, maps:size(Acc)})
    end.

publish_message(Node, PK, Devices, MessageId, Qos) ->
    Body =
        case MessageId of
            undefined ->
                #{
                    <<"Action">> => <<"BatchPub">>,
                    <<"ProductKey">> => PK,
                    <<"DeviceName">> => Devices,
                    <<"MessageContent">> => base64:encode(?PAYLOAD),
                    <<"Qos">> => Qos
                };
            _ ->
                #{
                    <<"Action">> => <<"BatchPub">>,
                    <<"ProductKey">> => PK,
                    <<"DeviceName">> => Devices,
                    <<"MessageId">> => MessageId,
                    <<"Qos">> => Qos
                }
        end,
    {ok, 200, _, _} = api_call(Node, Body),
    ok.

-doc "Expiry on the first core reaches the device pull shard on the second core.".
t_expired_remote_pull_after_timeout(Config) ->
    [N1, N2] = emqx_cth_cluster:start(?config(cluster, Config)),
    settle_cluster([N1, N2]),
    PK = <<"default">>,
    DN = device_on_node(N1, N1, PK, 0),
    Key = {PK, DN},
    C = connect(N2, DN),
    ?assert(
        wait_until(
            fun() ->
                erpc:call(N1, emqx_cm, lookup_channels, [DN]) =/= [] andalso
                    erpc:call(N2, emqx_bcast, lookup_device, [Key]) =/= {error, not_found}
            end,
            100
        )
    ),
    {ok, 200, _, #{<<"ExpiresAt">> := End}} = api_call(N1, #{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => PK,
        <<"DeviceName">> => [DN],
        <<"MessageContent">> => base64:encode(?PAYLOAD),
        <<"MessageExpiryInterval">> => 30,
        <<"Qos">> => 1
    }),
    ?assert(
        wait_until(
            fun() -> erpc:call(N1, emqx_bcast_index_owner, pending_count_for, [Key]) =:= 1 end, 100
        )
    ),
    Shard = erpc:call(N2, emqx_bcast_pull_shard, shard_of, [PK, DN]),
    Name = erpc:call(N2, emqx_bcast_pull_shard, shard_name, [Shard]),
    Index = erpc:call(N1, emqx_bcast_index_owner, shard_of, [Key]),
    Owner = list_to_atom("emqx_bcast_index_owner_" ++ integer_to_list(Index)),
    ok = erpc:call(N2, emqx_bcast_log_throttle, init, []),
    ok = erpc:call(N2, sys, suspend, [Name]),
    try
        {ok, _, _} = sub(C, topic(DN)),
        ?assert(erpc:call(N2, emqx_bcast_utils, now_sec, []) < End),
        ok = erpc:call(N1, fun() ->
            ok = meck:new(emqx_bcast_utils, [passthrough, no_link]),
            try
                meck:expect(emqx_bcast_utils, now_sec, fun() -> End + 61 end),
                ok = sys:suspend(Owner),
                try
                    ok = emqx_bcast_storage:cleanup_expired(),
                    1 = mnesia:table_info(bcast_msg, size)
                after
                    ok = sys:resume(Owner)
                end,
                _ = sys:get_state(Owner),
                ok = emqx_bcast_storage:cleanup_expired(),
                0 = mnesia:table_info(bcast_msg, size),
                ok
            after
                meck:unload(emqx_bcast_utils)
            end
        end)
    after
        ok = erpc:call(N2, sys, resume, [Name])
    end,
    ?assert(
        wait_until(
            fun() ->
                erpc:call(N2, fun() ->
                    Ref = persistent_term:get(
                        {emqx_bcast_log_throttle, bcast_expired_pull_timeout}
                    ),
                    atomics:get(Ref, 1) > 0
                end)
            end,
            50
        )
    ),
    ?assertEqual([], recv(1, 500)),
    emqtt:stop(C).

-doc "A delayed release from the previous node cannot cancel a reused local claim tag.".
t_claim_tag_after_node_change(Config) ->
    check_delayed_release(Config, tag).

-doc "An old node timing out an ACK must not release the new node's pending delivery.".
t_claim_release_after_node_change(Config) ->
    check_delayed_release(Config, delivery).

check_delayed_release(Config, Kind) ->
    [N1, N2] = emqx_cth_cluster:start(?config(cluster, Config)),
    settle_cluster([N1, N2]),
    PK = <<"default">>,
    DN = device_on_node(N1, N1, PK, 0),
    Key = {PK, DN},
    Owner = emqx_bcast_index_owner,
    ok = publish_message(N1, PK, [DN], undefined, 1),
    ?assert(wait_until(fun() -> erpc:call(N1, Owner, pending_count_for, [Key]) =:= 1 end, 100)),
    Tag = 41,
    Claim = #{product_key => PK, clientid => DN, topics => [{topic(DN), 1}], claim_tag => Tag},
    Take = fun(Node) ->
        [{DN, {ok, [#{delivery_id := Id}]}}] =
            erpc:call(Node, emqx_bcast_storage, claim_want_next_batch, [[Claim#{restage => true}]]),
        Id
    end,
    Did = Take(N1),
    Did = Take(N2),
    ok = erpc:call(N1, fun() ->
        case Kind of
            tag ->
                Entries = [{PK, DN, Tag}],
                ok = Owner:release_client_claims_async(Entries),
                ok = Owner:release_client_claims_sync(Entries),
                Owner:release_client_claims(PK, DN, Tag);
            delivery ->
                ok = Owner:release_claims_async([{PK, DN, Did}]),
                ?assertMatch(
                    {ok, [{Did, {pending, _, Tag}}]}, Owner:device_delivery_entries(Key)
                ),
                Owner:release_claim(PK, DN, Did)
        end
    end),
    ?assertMatch(
        {ok, [{Did, {pending, _, Tag}}]}, erpc:call(N1, Owner, device_delivery_entries, [Key])
    ),
    ok = erpc:call(N2, Owner, release_client_claims_sync, [[{PK, DN, Tag}]]),
    ?assertEqual({ok, [{Did, stored}]}, erpc:call(N1, Owner, device_delivery_entries, [Key])).

-doc "An RPC timeout before the release reaches the owner falls back to a tagged cast.".
t_remote_release_timeout(Config) ->
    check_release_timeout(Config, false).

-doc "Losing both remote release attempts does not prevent the pull worker from rearming.".
t_remote_release_fallback_failure(Config) ->
    check_release_timeout(Config, true).

check_release_timeout(Config, LoseCast) ->
    [N1, N2] = emqx_cth_cluster:start(?config(cluster, Config)),
    settle_cluster([N1, N2]),
    PK = <<"default">>,
    DN = device_on_node(N1, N1, PK, 0),
    Key = {PK, DN},
    Owner = emqx_bcast_index_owner,
    ok = publish_message(N1, PK, [DN], undefined, 1),
    ?assert(wait_until(fun() -> erpc:call(N1, Owner, pending_count_for, [Key]) =:= 1 end, 100)),
    Claim = #{product_key => PK, clientid => DN, topics => [{topic(DN), 1}], claim_tag => 41},
    [{DN, {ok, [#{delivery_id := Did}]}}] =
        erpc:call(N2, emqx_bcast_storage, claim_want_next_batch, [[Claim]]),
    ok = erpc:call(N2, fun() ->
        Caller = self(),
        ok = meck:new(emqx_rpc, [passthrough, no_link]),
        try
            ok = meck:expect(emqx_rpc, call, fun
                (
                    _,
                    Node,
                    emqx_bcast_index_owner,
                    local_handle,
                    [_, {release_client_claims_batch, _}, _],
                    _
                ) when
                    Node =:= N1
                ->
                    Caller ! timeout_injected,
                    {badrpc, timeout};
                (M, Node, Mod, F, Args, Timeout) ->
                    meck:passthrough([M, Node, Mod, F, Args, Timeout])
            end),
            case LoseCast of
                false ->
                    ok = Owner:release_client_claims_sync([{PK, DN, 41}]);
                true ->
                    ok = meck:expect(emqx_rpc, cast, fun
                        (Node, emqx_bcast_index_owner, local_cast, [_, {release_batch, _}]) when
                            Node =:= N1
                        ->
                            Caller ! cast_failed,
                            meck:exception(error, injected_cast_failure);
                        (Node, M, F, Args) ->
                            meck:passthrough([Node, M, F, Args])
                    end),
                    check_release_rearm(PK, DN),
                    receive
                        cast_failed -> ok
                    after 0 -> error(no_fallback_cast)
                    end
            end,
            receive
                timeout_injected -> ok
            after 0 -> error(no_release_rpc)
            end
        after
            meck:unload(emqx_rpc)
        end
    end),
    case LoseCast of
        true ->
            ?assertMatch(
                {ok, [{Did, {pending, _, 41}}]},
                erpc:call(N1, Owner, device_delivery_entries, [Key])
            );
        false ->
            ?assert(
                wait_until(
                    fun() ->
                        erpc:call(N1, Owner, device_delivery_entries, [Key]) =:=
                            {ok, [{Did, stored}]}
                    end,
                    40
                )
            )
    end.

check_release_rearm(PK, DN) ->
    Shard = emqx_bcast_pull_shard:shard_of(PK, DN),
    Tab = emqx_bcast_pull_shard:tab(Shard, bcast_client_state),
    Key = {PK, DN},
    _ = emqx_bcast:register_device(PK, DN, self()),
    try
        true = ets:insert(Tab, #bcast_client_state{
            key = Key, clientid = DN, product_key = PK, pid = self(), topics = [{topic(DN), 1}]
        }),
        ok = emqx_bcast_pull_shard:do_release_tags_confirm(Shard, [{DN, 41, PK}]),
        ?assert(
            wait_until(
                fun() ->
                    case ets:lookup(Tab, Key) of
                        [#bcast_client_state{rearm_at = {_, residual}}] -> true;
                        _ -> false
                    end
                end,
                40
            )
        )
    after
        emqx_bcast:unregister_device(PK, DN, self()),
        ets:delete(Tab, Key)
    end.
