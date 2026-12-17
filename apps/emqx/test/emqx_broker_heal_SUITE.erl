%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_broker_heal_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include("emqx.hrl").
-include_lib("snabbkaffe/include/snabbkaffe.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("common_test/include/ct.hrl").
-include("emqx_cm.hrl").
-include("emqx_shared_sub.hrl").
-include_lib("emqx_bpapi/include/emqx_bpapi.hrl").

-define(GROUP, <<"heal_group">>).
-define(TOPIC, <<"t/heal">>).
-define(SHARE, <<"$share/heal_group/t/heal">>).

suite() -> [{timetrap, {minutes, 2}}].

all() -> emqx_common_test_helpers:all(?MODULE).

init_per_testcase(Name, Config) when
    Name =:= t_heal_survives_mass_unregister;
    Name =:= t_heal_ends_while_clients_reconnect
->
    Apps = emqx_cth_suite:start([emqx], #{work_dir => emqx_cth_suite:work_dir(Name, Config)}),
    [{apps, Apps} | Config];
init_per_testcase(Name, Config) ->
    Apps = [emqx],
    Cluster = emqx_cth_cluster:mk_nodespecs(
        [
            {core1, #{role => core, apps => Apps}},
            {core2, #{role => core, apps => Apps}},
            {repl1, #{role => replicant, apps => Apps}},
            {repl2, #{role => replicant, apps => Apps}}
        ],
        #{work_dir => emqx_cth_suite:work_dir(Name, Config)}
    ),
    [{cluster, Cluster} | Config].

end_per_testcase(Name, Config) when
    Name =:= t_heal_survives_mass_unregister;
    Name =:= t_heal_ends_while_clients_reconnect
->
    emqx_cth_suite:stop(proplists:get_value(apps, Config));
end_per_testcase(_, Config) ->
    emqx_cth_cluster:stop(proplists:get_value(cluster, Config)).

%% This testcase verifies basic functioning of emqx_broker_heal
%% process. It emulates loss of client information that occurs after
%% network partition is healed, then it triggers the heal and verifies
%% that clients restore their information.
t_heal_on_core_partition(Config) ->
    Cluster = proplists:get_value(cluster, Config),
    [N1 | Rest] = Nodes = emqx_cth_cluster:start(Cluster),
    Clients = [
        element(
            2,
            emqtt:start_link(
                [{port, emqx_cth_cluster:get_tcp_mqtt_port(Node)}]
            )
        )
     || Node <- Nodes
    ],
    [{ok, _} = emqtt:connect(Conn) || Conn <- Clients],
    %% 1. Verify that all 4 clients are present:
    ?assertEqual(
        4,
        erpc:call(N1, emqx_cm_registry, table_size, [])
    ),
    %% 2. Emulate a simple case of table corruption that may happen
    %% after cluster heal:
    ?assertEqual(
        {atomic, ok},
        erpc:call(N1, mria, clear_table, [?CHAN_REG_TAB])
    ),
    ?assertEqual(
        0,
        erpc:call(N1, emqx_cm_registry, table_size, [])
    ),
    %% 3. Trigger heal:
    ok = erpc:call(N1, emqx_broker_heal, on_autoheal, [{[N1], [Rest]}]),
    ct:sleep(5_000),
    %% 4. Clients should re-register:
    ?assertMatch(
        [#channel{}, #channel{}, #channel{}, #channel{}],
        erpc:call(N1, ets, tab2list, [?CHAN_REG_TAB])
    ),
    [emqtt:stop(Conn) || Conn <- Clients],
    Config.

%% This testcase verifies that replicants attempt to heal channel registry after mria re-bootstrap.
t_heal_on_replicant_bootstrap(Config) ->
    Cluster = proplists:get_value(cluster, Config),
    [C1, C2, R1, _] = Nodes = emqx_cth_cluster:start(Cluster),
    ?check_trace(
        #{timetrap => 30_000},
        begin
            NClients = 10,
            #{shards_in_sync := Shards} = erpc:call(R1, mria_rlog, status, []),
            erpc:call(
                R1,
                fun() ->
                    %% Tune mria for faster reconnects:
                    application:set_env(mria, rlog_lb_update_timeout, 10),
                    application:set_env(mria, rlog_lb_update_timeout, 100)
                end
            ),
            %% Connect a number of clients to R1:
            Clients = [
                element(
                    2,
                    emqtt:start_link(
                        [{port, emqx_cth_cluster:get_tcp_mqtt_port(R1)}]
                    )
                )
             || _ <- lists:seq(1, NClients)
            ],
            [{ok, _} = emqtt:connect(Conn) || Conn <- Clients],
            ct:sleep(1_000),
            ?assertEqual(
                [{ok, NClients}, {ok, NClients}, {ok, NClients}, {ok, NClients}],
                erpc:multicall(Nodes, emqx_cm_registry, table_size, [])
            ),
            %% Shut down mria upstream on the cores:
            [
                ?assertMatch(
                    ok,
                    erpc:call(N, supervisor, terminate_child, [mria_sup, mria_rlog_sup])
                )
             || N <- [C1, C2]
            ],
            %% While the upstream is down, clear the table to imitate registry cleanup logic:
            ?assertEqual(
                {atomic, ok},
                erpc:call(C1, mria, clear_table, [?CHAN_REG_TAB])
            ),
            ?assertEqual(
                0,
                erpc:call(C1, emqx_cm_registry, table_size, [])
            ),
            %% Restart replication. R1 should re-boostrap, execute
            %% consistency check, and repair the registry:
            [
                erpc:call(
                    N,
                    fun() ->
                        ?assertMatch(
                            {ok, _},
                            erpc:call(N, supervisor, restart_child, [mria_sup, mria_rlog_sup])
                        ),
                        ok = mria_rlog:wait_for_shards(Shards, 5_000)
                    end
                )
             || N <- [C1, C2]
            ],
            ?retry(
                1_000,
                10,
                ?assertEqual(
                    [{ok, NClients}, {ok, NClients}, {ok, NClients}, {ok, NClients}],
                    erpc:multicall(Nodes, emqx_cm_registry, table_size, [])
                )
            ),
            [emqtt:stop(Conn) || Conn <- Clients],
            Config
        end,
        []
    ).

%% This testcase verifies that the clients write their shared
%% subscriptions to the cluster again when the heal is triggered. It
%% emulates the loss of shared subscription members that occurs after
%% a network partition is healed: the member tables of the nodes keep
%% the members, and the cluster table does not.
t_heal_shared_sub_on_core_partition(Config) ->
    Cluster = proplists:get_value(cluster, Config),
    [N1 | Rest] = Nodes = emqx_cth_cluster:start(Cluster),
    Clients = [connect(Node) || Node <- Nodes],
    [?assertMatch({ok, _, [1]}, emqtt:subscribe(Conn, ?SHARE, 1)) || Conn <- Clients],
    %% 1. Verify that all nodes have the 4 members:
    Members = wait_shared_members(4, Nodes),
    %% 2. Emulate the loss of the members from the cluster:
    ?assertEqual(
        {atomic, ok},
        erpc:call(N1, mria, clear_table, [?SHARED_SUBSCRIPTION])
    ),
    ?assertEqual([], wait_shared_members(0, Nodes)),
    %% 3. Trigger heal:
    ok = erpc:call(N1, emqx_broker_heal, on_autoheal, [{[N1], [Rest]}]),
    %% 4. Clients should write the same members again:
    ?assertEqual(Members, wait_shared_members(4, Nodes)),
    %% 5. A message to the group should reach one member:
    _ = erpc:call(N1, emqx, publish, [emqx_message:make(<<"heal">>, 1, ?TOPIC, <<"1">>)]),
    ?assertMatch([_], receive_publishes(2_000)),
    [emqtt:stop(Conn) || Conn <- Clients],
    Config.

-doc """
Only one core and its downstream replicant retain a dead member after rejoin.
The core has no local channels. Heal must still remove the dead member and
keep the live members, including the new subscriber on the rejoined core.
""".
t_heal_stale_shared_sub_on_core_partition(Config) ->
    Cluster = proplists:get_value(cluster, Config),
    [C1, C2, R1, R2] = Nodes = emqx_cth_cluster:start(Cluster),
    {ok, Core} = erpc:call(R2, mria_status, upstream_node, [?SHARED_SUB_SHARD]),
    [Owner] = [C1, C2] -- [Core],
    Old = connect(Owner),
    {ok, _, [0]} = emqtt:subscribe(Old, ?SHARE, 0),
    [Dead] = wait_shared_members(1, Nodes),
    ok = emqtt:stop(Old),
    [] = wait_shared_members(0, Nodes),
    ?retry(100, 10, ?assertNot(erpc:call(Owner, erlang, is_process_alive, [Dead]))),
    Clients = [connect(Node) || Node <- [Owner, R1]],
    [{ok, _, [0]} = emqtt:subscribe(Conn, ?SHARE, 0) || Conn <- Clients],
    Live = wait_shared_members(2, Nodes),
    %% Insert the old row locally to reproduce the difference between copies.
    Stale = {?SHARED_SUBSCRIPTION, ?GROUP, ?TOPIC, Dead},
    Affected = [Core, R2],
    [true = erpc:call(Node, ets, insert, [?SHARED_SUBSCRIPTION, Stale]) || Node <- Affected],
    ?assertEqual(lists:sort([Dead | Live]), wait_shared_members(3, Affected)),
    ok = erpc:call(Core, emqx_config, put, [[broker, heal, interval], 1]),
    ok = erpc:call(Core, emqx_broker_heal, on_autoheal, [{[Core], [[Owner]]}]),
    ?assertEqual(Live, wait_shared_members(2, Nodes)),
    lists:foreach(fun check_round_robin_delivery/1, Affected),
    [emqtt:stop(Conn) || Conn <- Clients],
    ok.

check_round_robin_delivery(Node) ->
    %% Routes and shared members replicate on different shards.
    ?retry(100, 100, ?assertMatch([_, _], erpc:call(Node, emqx_router, match_routes, [?TOPIC]))),
    Payloads = [<<I>> || I <- lists:seq(1, 30)],
    erpc:call(Node, fun() ->
        ok = emqx_config:put([mqtt, shared_subscription_strategy], round_robin),
        ok = emqx_config:put([broker, shared_dispatch_ack_enabled], false),
        lists:foreach(
            fun(P) ->
                Msg = emqx_message:make(<<"heal">>, 1, ?TOPIC, P),
                ?assertMatch([{share, ?TOPIC, {ok, 1}}], emqx:publish(Msg))
            end,
            Payloads
        )
    end),
    Received = [P || #{payload := P} <- receive_publishes(2_000)],
    ?assertEqual(Payloads, lists:sort(Received)).

-doc """
Hold the subscriber check while the heal worker finishes. The owner should
get all its distinct PIDs in one request even with a channel batch size of one.
""".
t_heal_shared_sub_async_check(Config) ->
    [Core, Owner | _] = Nodes = emqx_cth_cluster:start(?config(cluster, Config)),
    Pids = [dead_pid(Owner), dead_pid(Owner)],
    Records = [
        {?SHARED_SUBSCRIPTION, ?GROUP, Topic, Pid}
     || Pid <- Pids, Topic <- [?TOPIC, <<"t/other">>]
    ],
    [ok = erpc:call(Core, mria, dirty_write, [Record]) || Record <- Records],
    wait_shared_members(2, Nodes),
    ok = erpc:call(Core, emqx_config, put, [[broker, heal, batch_size], 1]),
    ok = erpc:call(Core, emqx_config, put, [[broker, heal, interval], 1]),
    Parent = self(),
    Proto = emqx_shared_sub_proto_v2,
    ok = erpc:call(Core, meck, new, [Proto, [passthrough, no_link]]),
    ok = erpc:call(Core, meck, expect, [
        Proto,
        dead_pids,
        fun(Node, Members) ->
            Parent ! {checking, self(), Node, Members},
            receive
                proceed -> meck:passthrough([Node, Members])
            after 10_000 -> error(timeout)
            end
        end
    ]),
    ok = erpc:call(Core, emqx_broker_heal, start_local, [{[Core], [[Owner]]}]),
    receive
        {checking, Worker, Owner, Members} ->
            try
                ?retry(
                    50,
                    40,
                    ?assertEqual(undefined, erpc:call(Core, erlang, whereis, [emqx_broker_heal]))
                ),
                ?assertEqual(lists:sort(Pids), lists:sort(Members))
            after
                Worker ! proceed
            end
    after 5_000 -> error(check_not_started)
    end,
    [] = wait_shared_members(0, Nodes),
    ?assertEqual(1, erpc:call(Core, meck, num_calls, [Proto, dead_pids, 2])),
    ok = erpc:call(Core, meck, unload, [Proto]).

-doc """
During a rolling upgrade, remove dead members of nodes that support the
check and leave members of older nodes alone.
""".
t_heal_shared_sub_mixed_versions(Config) ->
    Cluster = proplists:get_value(cluster, Config),
    [Core, Older, Replicant, _] = Nodes = emqx_cth_cluster:start(Cluster),
    Client = connect(Core),
    {ok, _, [0]} = emqtt:subscribe(Client, ?SHARE, 0),
    [Live] = wait_shared_members(1, Nodes),
    Unknown = dead_pid(Older),
    Stale = [
        {?SHARED_SUBSCRIPTION, ?GROUP, ?TOPIC, Pid}
     || Pid <- [Unknown, dead_pid(Core), dead_pid(Replicant)]
    ],
    [ok = erpc:call(Core, mria, dirty_write, [Record]) || Record <- Stale],
    wait_shared_members(4, Nodes),
    %% Only this core runs the check. Give it the older node's version.
    true = erpc:call(Core, ets, update_element, [
        bpapi, {Older, emqx_shared_sub}, {#bpapi.version, 1}
    ]),
    ok = erpc:call(Core, emqx_broker_heal, start_local, [{[Core], [[Older]]}]),
    ?assertEqual(lists:sort([Live, Unknown]), wait_shared_members(2, Nodes)),
    ok = emqtt:stop(Client).

dead_pid(Node) ->
    {Pid, Ref} = spawn_monitor(Node, fun() -> ok end),
    receive
        {'DOWN', Ref, process, Pid, normal} -> Pid
    end.

%% This testcase verifies that the clients of a replicant write their
%% shared subscriptions to the cluster again after mria re-bootstrap.
t_heal_shared_sub_on_replicant_bootstrap(Config) ->
    Cluster = proplists:get_value(cluster, Config),
    [C1, C2, R1, _] = Nodes = emqx_cth_cluster:start(Cluster),
    ?check_trace(
        #{timetrap => 30_000},
        begin
            NClients = 10,
            #{shards_in_sync := Shards} = erpc:call(R1, mria_rlog, status, []),
            %% Connect a number of clients to R1:
            Clients = [connect(R1) || _ <- lists:seq(1, NClients)],
            [?assertMatch({ok, _, [1]}, emqtt:subscribe(Conn, ?SHARE, 1)) || Conn <- Clients],
            Members = wait_shared_members(NClients, Nodes),
            %% Shut down mria upstream on the cores:
            [
                ?assertMatch(
                    ok,
                    erpc:call(N, supervisor, terminate_child, [mria_sup, mria_rlog_sup])
                )
             || N <- [C1, C2]
            ],
            %% While the upstream is down, clear the table to imitate
            %% the purge of the members of a replicant that is down:
            ?assertEqual(
                {atomic, ok},
                erpc:call(C1, mria, clear_table, [?SHARED_SUBSCRIPTION])
            ),
            ?assertEqual([], wait_shared_members(0, [C1, C2])),
            %% Restart replication. R1 should re-boostrap, and its
            %% clients should write their members again:
            [
                erpc:call(
                    N,
                    fun() ->
                        ?assertMatch(
                            {ok, _},
                            erpc:call(N, supervisor, restart_child, [mria_sup, mria_rlog_sup])
                        ),
                        ok = mria_rlog:wait_for_shards(Shards, 5_000)
                    end
                )
             || N <- [C1, C2]
            ],
            ?assertEqual(Members, wait_shared_members(NClients, Nodes)),
            [emqtt:stop(Conn) || Conn <- Clients],
            Config
        end,
        []
    ).

-doc """
Verify that the heal scan continues when most channels unregister between two
batches. The case calls the callbacks of `emqx_broker_heal` from the test
process, so that the deletes happen at a known point of the scan. Each
remaining channel must get `heal_cluster_partition`, and the scan must stop
with reason `normal`.
""".
t_heal_survives_mass_unregister(_Config) ->
    NChans = 20_000,
    BatchSize = 100,
    emqx_config:put([broker, heal, batch_size], BatchSize),
    emqx_config:put([broker, heal, interval], 1),
    Chans = [register_fake_channel(I) || I <- lists:seq(1, NChans)],
    %% Scan the first half of the channels:
    {ok, S0, {continue, Continue}} = emqx_broker_heal:init([]),
    {noreply, S1} = emqx_broker_heal:handle_continue(Continue, S0),
    S2 = heal_next_batches(NChans div BatchSize div 2 - 1, S1),
    %% Unregister all channels except each 100th one, as a mass disconnect does:
    {Kept, Removed} = lists:partition(fun({I, _}) -> I rem 100 =:= 0 end, Chans),
    lists:foreach(fun unregister_fake_channel/1, Removed),
    ?assertEqual(length(Kept), ets:info(?CHAN_CONN_TAB, size)),
    %% The scan must continue to the end of the table:
    ?assertEqual(normal, heal_until_stop(S2)),
    ?assertEqual([], [Pid || {_, Pid} <- Kept, not is_healed(Pid)]),
    process_flag(trap_exit, false),
    lists:foreach(
        fun({_, Pid}) ->
            unlink(Pid),
            exit(Pid, kill)
        end,
        Chans
    ).

-doc """
Verify that the heal scan ends while clients keep reconnecting. Before each
batch, 100 clients reconnect: each gets a new channel with the same client ID.
The scan must stop within the number of batches that the table had at the
start, and each stable channel must get `heal_cluster_partition`.
""".
t_heal_ends_while_clients_reconnect(_Config) ->
    NChans = 1_000,
    BatchSize = 100,
    emqx_config:put([broker, heal, batch_size], BatchSize),
    emqx_config:put([broker, heal, interval], 1),
    Chans = [register_fake_channel(I) || I <- lists:seq(1, NChans)],
    {Stable, Reconnecting} = lists:split(NChans - BatchSize, Chans),
    {ok, S0, {continue, Continue}} = emqx_broker_heal:init([]),
    {noreply, S1} = emqx_broker_heal:handle_continue(Continue, S0),
    MaxBatches = NChans div BatchSize + 1,
    {Result, Last} = heal_while_reconnecting(MaxBatches, Reconnecting, S1),
    ?assertEqual({stop, normal}, Result),
    ?assertEqual([], [Pid || {_, Pid} <- Stable, not is_healed(Pid)]),
    lists:foreach(fun kill_fake_channel/1, Stable ++ Last).

%% Before each batch, replace the channels of `Chans` with new ones for the
%% same client IDs.
heal_while_reconnecting(0, Chans, _S) ->
    {not_stopped, Chans};
heal_while_reconnecting(N, Chans0, S0) ->
    Chans = [reconnect_fake_channel(C) || C <- Chans0],
    case emqx_broker_heal:handle_info(to_next, S0) of
        {noreply, S} ->
            heal_while_reconnecting(N - 1, Chans, S);
        {stop, Reason, S} ->
            ok = emqx_broker_heal:terminate(Reason, S),
            {{stop, Reason}, Chans}
    end.

reconnect_fake_channel({I, _} = Chan) ->
    unregister_fake_channel(Chan),
    kill_fake_channel(Chan),
    register_fake_channel(I).

kill_fake_channel({_, Pid}) ->
    unlink(Pid),
    exit(Pid, kill).

%% Insert a channel into the local channel tables as `emqx_cm:register_channel/3` does.
%% The channel process sends `{healed, Pid}` to the test process for each heal request.
register_fake_channel(I) ->
    Parent = self(),
    Pid = spawn_link(fun() -> fake_channel_loop(Parent) end),
    ClientId = integer_to_binary(I),
    true = ets:insert(
        ?CHAN_CONN_TAB, #chan_conn{pid = Pid, mod = emqx_connection, clientid = ClientId}
    ),
    true = ets:insert(?CHAN_TAB, {ClientId, Pid}),
    {I, Pid}.

%% Delete a channel from the local channel tables as `emqx_cm` does on unregister.
unregister_fake_channel({I, Pid}) ->
    true = ets:delete(?CHAN_CONN_TAB, Pid),
    true = ets:delete_object(?CHAN_TAB, {integer_to_binary(I), Pid}).

fake_channel_loop(Parent) ->
    receive
        heal_cluster_partition ->
            Parent ! {healed, self()},
            fake_channel_loop(Parent);
        {ping, Ref} ->
            Parent ! {pong, Ref},
            fake_channel_loop(Parent)
    end.

%% The test process sent each heal request before the ping. The channel answers in the
%% same order, so the `healed` message, if any, is in the mailbox when `pong` arrives.
is_healed(Pid) ->
    Ref = make_ref(),
    Pid ! {ping, Ref},
    receive
        {pong, Ref} -> ok
    end,
    receive
        {healed, Pid} -> true
    after 0 -> false
    end.

heal_next_batches(0, S) ->
    S;
heal_next_batches(N, S0) ->
    {noreply, S} = emqx_broker_heal:handle_info(to_next, S0),
    heal_next_batches(N - 1, S).

heal_until_stop(S0) ->
    case emqx_broker_heal:handle_info(to_next, S0) of
        {noreply, S} ->
            heal_until_stop(S);
        {stop, Reason, S} ->
            ok = emqx_broker_heal:terminate(Reason, S),
            Reason
    end.

connect(Node) ->
    {ok, Conn} = emqtt:start_link([{port, emqx_cth_cluster:get_tcp_mqtt_port(Node)}]),
    {ok, _} = emqtt:connect(Conn),
    Conn.

%% Wait until every node has the same `N` members of the group, and return them.
wait_shared_members(N, Nodes) ->
    ?retry(
        500,
        30,
        begin
            [Members | _] =
                All = [
                    lists:sort(erpc:call(Node, emqx_shared_sub, subscribers, [?GROUP, ?TOPIC]))
                 || Node <- Nodes
                ],
            ?assertEqual(N, length(Members)),
            ?assertEqual([Members || _ <- Nodes], All),
            Members
        end
    ).

receive_publishes(Timeout) ->
    receive
        {publish, Msg} -> [Msg | receive_publishes(Timeout)]
    after Timeout -> []
    end.
