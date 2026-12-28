%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

%% Retained messages that a client publishes on a replicant are written with one
%% call to a core node.
-module(emqx_retainer_cluster_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("emqx/include/asserts.hrl").
-include("emqx_retainer.hrl").

-define(ON(NODE, BODY), erpc:call(NODE, fun() -> BODY end)).
-define(N_TOPICS, 40).
%% The number of the default `retainer.backend.index_specs'.
-define(N_INDICES, 4).

suite() -> [{timetrap, {minutes, 3}}].

all() -> emqx_common_test_helpers:all(?MODULE).

init_per_suite(Config) ->
    %% Without the retained `$SYS' messages, the tables hold only the rows of the test case.
    Apps = [
        {emqx, "sys_topics.sys_msg_interval = disabled"},
        emqx_conf,
        {emqx_retainer, #{config => #{retainer => #{enable => true, max_publish_rate => infinity}}}}
    ],
    Specs = emqx_cth_cluster:mk_nodespecs(
        [
            {emqx_retainer_cluster_core1, #{role => core, apps => Apps}},
            {emqx_retainer_cluster_core2, #{role => core, apps => Apps}},
            {emqx_retainer_cluster_repl, #{role => replicant, apps => Apps}}
        ],
        #{work_dir => emqx_cth_suite:work_dir(Config)}
    ),
    [Core1, Core2, Repl] = Nodes = emqx_cth_cluster:start(Specs),
    ok = wait_running_cores(Repl, [Core1, Core2]),
    [{cores, [Core1, Core2]}, {repl, Repl}, {nodes, Nodes}, {specs, Specs} | Config].

end_per_suite(Config) ->
    emqx_cth_cluster:stop(?config(nodes, Config)).

init_per_testcase(_TestCase, Config) ->
    Config.

end_per_testcase(_TestCase, Config) ->
    [_ = erpc:call(N, meck, unload, []) || N <- ?config(nodes, Config)],
    ok = ?ON(hd(?config(cores, Config)), emqx_retainer:clean()),
    ?retry(
        100, 50, [?assertEqual({0, 0}, table_sizes(N)) || N <- ?config(nodes, Config)]
    ).

%%--------------------------------------------------------------------
%% Test cases
%%--------------------------------------------------------------------

-doc """
A retained publish on a replicant makes one call to its upstream core node. The message and its
index rows reach all nodes, and a subscriber on the replicant receives the message.
""".
t_store_one_call(Config) ->
    Repl = ?config(repl, Config),
    Topics = topics(<<"store">>),
    C = connect(Repl),
    Calls = core_calls(Repl, fun() -> publish(C, Topics, <<"payload">>) end),
    ?assertEqual(lists:duplicate(?N_TOPICS, upstream(Repl)), Calls),
    ok = wait_stored(Config, Topics),
    {ok, _, [1]} = emqtt:subscribe(C, <<"store/+/a/b">>, 1),
    Received = [T || #{topic := T, retain := true} <- receive_messages(?N_TOPICS)],
    ?assertEqual(lists:sort(Topics), lists:sort(Received)),
    ok = emqtt:stop(C).

-doc "A delete on a replicant makes one call to a core node, not one for each index row.".
t_delete_one_call(Config) ->
    Repl = ?config(repl, Config),
    Topics = topics(<<"delete">>),
    C = connect(Repl),
    ok = publish(C, Topics, <<"payload">>),
    ok = wait_stored(Config, Topics),
    Calls = core_calls(Repl, fun() -> publish(C, Topics, <<>>) end),
    ?assertEqual(lists:duplicate(?N_TOPICS, upstream(Repl)), Calls),
    ok = wait_empty(Config),
    ok = emqtt:stop(C).

-doc """
A delete that follows a store of the same topic on a replicant leaves no message and
no index row on any node, also when the replicant has not received the message yet.
""".
t_store_then_delete(Config) ->
    Repl = ?config(repl, Config),
    C = connect(Repl),
    Topics = topics(<<"store-delete">>),
    [{_Upstream, Replica}] = ?ON(Repl, mria_rlog_replica:ls(?RETAINER_SHARD)),
    ok = sys:suspend(Replica),
    try
        lists:foreach(
            fun(Topic) ->
                ok = publish(C, [Topic], <<"payload">>),
                ok = publish(C, [Topic], <<>>)
            end,
            Topics
        )
    after
        ok = sys:resume(Replica)
    end,
    ok = wait_empty(Config),
    %% The replicant receives the writes in order, so a late row cannot appear after this one.
    Last = <<"store-delete/last/a/b">>,
    ok = publish(C, [Last], <<"payload">>),
    ok = wait_stored(Config, [Last]),
    ok = emqtt:stop(C).

-doc "A client on a core node writes on that node, without a call to another node.".
t_client_on_core(Config) ->
    [Core1 | _] = ?config(cores, Config),
    Topics = topics(<<"on-core">>),
    C = connect(Core1),
    ?assertEqual([], core_calls(Core1, fun() -> publish(C, Topics, <<"payload">>) end)),
    ok = wait_stored(Config, Topics),
    ?assertEqual([], core_calls(Core1, fun() -> publish(C, Topics, <<>>) end)),
    ok = wait_empty(Config),
    ok = emqtt:stop(C).

-doc """
When the upstream core of the replicant stops, the replicant writes through the other
core node.
""".
t_core_down(Config) ->
    Cores = ?config(cores, Config),
    Repl = ?config(repl, Config),
    Down = upstream(Repl),
    [Other] = Cores -- [Down],
    [DownSpec] = [S || #{name := N} = S <- ?config(specs, Config), N =:= Down],
    C = connect(Repl),
    Topics = topics(<<"down">>),
    {Topics1, Topics2} = lists:split(?N_TOPICS div 2, Topics),
    ok = publish(C, Topics1, <<"payload">>),
    ok = emqx_cth_cluster:stop_node(Down),
    ok = publish(C, Topics2, <<"payload">>),
    ?retry(200, 100, ?assertEqual(Other, upstream(Repl))),
    ok = wait_stored([Other, Repl], Topics),
    [Down] = emqx_cth_cluster:restart(DownSpec),
    ok = wait_running_cores(Repl, Cores),
    ok = wait_stored(Config, Topics),
    ok = publish(C, Topics, <<>>),
    ok = wait_empty(Config),
    ok = emqtt:stop(C).

%%--------------------------------------------------------------------
%% Helpers
%%--------------------------------------------------------------------

topics(Prefix) ->
    [
        emqx_topic:join([Prefix, integer_to_binary(I), <<"a">>, <<"b">>])
     || I <- lists:seq(1, ?N_TOPICS)
    ].

connect(Node) ->
    {ok, C} = emqtt:start_link([
        {port, emqx_cth_cluster:get_tcp_mqtt_port(Node)}, {proto_ver, v5}
    ]),
    {ok, _} = emqtt:connect(C),
    C.

publish(C, Topics, Payload) ->
    lists:foreach(
        fun(Topic) ->
            {ok, _} = emqtt:publish(C, Topic, Payload, [{qos, 1}, {retain, true}])
        end,
        Topics
    ).

receive_messages(0) ->
    [];
receive_messages(N) ->
    receive
        {publish, Msg} -> [Msg | receive_messages(N - 1)]
    after 5_000 -> []
    end.

%% The core nodes that `Node' calls for the retainer shard while `Fun' runs, one element
%% for each call.
core_calls(Node, Fun) ->
    ok = erpc:call(Node, meck, new, [mria_lib, [passthrough, no_link]]),
    try
        ok = Fun(),
        [
            Core
         || {_Pid, {_, rpc_call_nothrow, [{Core, ?RETAINER_SHARD} | _]}, _Result} <-
                erpc:call(Node, meck, history, [mria_lib])
        ]
    after
        erpc:call(Node, meck, unload, [mria_lib])
    end.

upstream(Repl) ->
    {ok, Core} = ?ON(Repl, mria_status:upstream_node(?RETAINER_SHARD)),
    Core.

wait_running_cores(Repl, Cores) ->
    Expected = lists:sort(Cores),
    ?retry(200, 100, begin
        ?assertEqual(Expected, lists:sort(?ON(Repl, mria_membership:running_core_nodelist()))),
        ?assertMatch({ok, _}, ?ON(Repl, mria_status:upstream_node(?RETAINER_SHARD)))
    end),
    ok.

wait_stored([Node | _] = Nodes, Topics) when is_atom(Node) ->
    Expected = lists:sort(Topics),
    ?retry(
        100,
        50,
        lists:foreach(
            fun(N) ->
                ?assertEqual(Expected, lists:sort(?ON(N, emqx_retainer_mnesia:topics()))),
                ?assertEqual(
                    {length(Topics), length(Topics) * ?N_INDICES}, table_sizes(N), #{node => N}
                )
            end,
            Nodes
        )
    );
wait_stored(Config, Topics) ->
    wait_stored(?config(nodes, Config), Topics).

wait_empty(Config) ->
    ?retry(
        100,
        50,
        lists:foreach(
            fun(N) -> ?assertEqual({0, 0}, table_sizes(N), #{node => N}) end,
            ?config(nodes, Config)
        )
    ).

table_sizes(Node) ->
    {
        erpc:call(Node, ets, info, [?TAB_MESSAGE, size]),
        erpc:call(Node, ets, info, [?TAB_INDEX, size])
    }.
