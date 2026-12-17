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

init_per_testcase(Name = t_rejoin_mixed_versions, Config) ->
    Cluster = emqx_cth_cluster:mk_nodespecs(
        [{N, #{role => core, apps => [emqx]}} || N <- [core1, core2, core3]],
        #{work_dir => emqx_cth_suite:work_dir(Name, Config)}
    ),
    [{cluster, Cluster} | Config];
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
One core and its downstream replicant retain a member that the restarting
core cannot see. Remove it before the first client reconnects.
""".
t_rejoin_stale_shared_sub(Config) ->
    [C1, C2, R1, R2] = Nodes = emqx_cth_cluster:start(?config(cluster, Config)),
    {ok, Core} = erpc:call(R2, mria_status, upstream_node, [?SHARED_SUB_SHARD]),
    [Owner] = [C1, C2] -- [Core],
    Old = connect(Owner),
    {ok, _, [0]} = emqtt:subscribe(Old, ?SHARE, 0),
    [Dead] = wait_shared_members(1, Nodes),
    ok = emqtt:stop(Old),
    [] = wait_shared_members(0, Nodes),
    ?retry(100, 10, ?assertNot(erpc:call(Owner, erlang, is_process_alive, [Dead]))),
    Other = connect(R1),
    {ok, _, [0]} = emqtt:subscribe(Other, ?SHARE, 0),
    [Live] = wait_shared_members(1, Nodes),
    ok = erpc:call(Owner, application, stop, [emqx]),
    Affected = [Core, R2],
    insert_local_member(Dead, Affected),
    ?assertEqual(lists:sort([Dead, Live]), wait_shared_members(2, Affected)),
    ok = erpc:call(Owner, application, start, [emqx]),
    ?assertEqual([Live], wait_shared_members(1, Nodes)),
    New = connect(Owner),
    {ok, _, [0]} = emqtt:subscribe(New, ?SHARE, 0),
    Members = wait_shared_members(2, Nodes),
    ok = erpc:call(Core, emqx_broker_heal, on_autoheal, [{[Core], [[Owner]]}]),
    lists:foreach(fun check_round_robin_delivery/1, Affected),
    ?assertEqual(Members, wait_shared_members(2, Nodes)),
    [emqtt:stop(Conn) || Conn <- [Other, New]],
    ok.

insert_local_member(Pid, Nodes) ->
    Record = {?SHARED_SUBSCRIPTION, ?GROUP, ?TOPIC, Pid},
    [true = erpc:call(Node, ets, insert, [?SHARED_SUBSCRIPTION, Record]) || Node <- Nodes].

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
Hold a core's reply during startup. The rejoining core must finish cleanup
before it opens the MQTT listener to reconnecting clients.
""".
t_rejoin_waits_for_peer(Config) ->
    [Core, Owner | _] = Nodes = emqx_cth_cluster:start(?config(cluster, Config)),
    Port = emqx_cth_cluster:get_tcp_mqtt_port(Owner),
    ok = erpc:call(Owner, application, stop, [emqx]),
    insert_local_member(dead_pid(Owner), [Core]),
    Parent = self(),
    ok = erpc:call(Core, meck, new, [emqx_shared_sub, [passthrough, non_strict, no_link]]),
    ok = erpc:call(Core, meck, expect, [
        emqx_shared_sub,
        members_of,
        fun(Node) ->
            Parent ! {reading, self(), Node},
            receive
                proceed -> meck:passthrough([Node])
            after 10_000 -> error(timeout)
            end
        end
    ]),
    Start = erpc:send_request(Owner, application, start, [emqx]),
    receive
        {reading, Worker, Owner} ->
            try
                ?assertEqual(
                    {error, econnrefused}, gen_tcp:connect({127, 0, 0, 1}, Port, [], 1_000)
                )
            after
                Worker ! proceed
            end
    after 10_000 -> error(peer_not_queried)
    end,
    ok = erpc:receive_response(Start, 10_000),
    ok = erpc:call(Core, meck, unload, [emqx_shared_sub]),
    [] = wait_shared_members(0, Nodes),
    Conn = connect(Owner),
    {ok, _, [0]} = emqtt:subscribe(Conn, ?SHARE, 0),
    [Live] = wait_shared_members(1, Nodes),
    ?assertEqual(Owner, node(Live)),
    ok = emqtt:stop(Conn).

-doc """
With an older core in the cluster, still clean up records on supported
cores. A record visible only on the older core remains there.
""".
t_rejoin_mixed_versions(Config) ->
    [Owner, Core, Older] = emqx_cth_cluster:start(?config(cluster, Config)),
    Unknown = dead_pid(Owner),
    insert_local_member(Unknown, [Older]),
    insert_local_member(dead_pid(Owner), [Core]),
    true = erpc:call(Owner, ets, update_element, [
        bpapi, {Older, emqx_shared_sub}, {#bpapi.version, 1}
    ]),
    ignore = erpc:call(Owner, emqx_shared_sub, post_start, []),
    ?assertEqual([Unknown], wait_shared_members(1, [Older])),
    ?assertEqual([], wait_shared_members(0, [Owner, Core])).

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
