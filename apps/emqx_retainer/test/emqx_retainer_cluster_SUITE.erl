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
A retained publish on a replicant makes one call to a core node. The message and its
index rows reach all nodes, and a subscriber on the replicant receives the message.
""".
t_store_one_call(Config) ->
    Repl = ?config(repl, Config),
    Topics = topics(<<"store">>),
    C = connect(Repl),
    NCalls = count_calls(Repl, fun() -> publish(C, Topics, <<"payload">>) end),
    ?assertEqual(?N_TOPICS, NCalls),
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
    NCalls = count_calls(Repl, fun() -> publish(C, Topics, <<>>) end),
    ?assertEqual(?N_TOPICS, NCalls),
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

-doc """
The writes are spread over the core nodes. A store and a delete of one topic go to the
same core node.
""".
t_spread(Config) ->
    [Core1, Core2] = Cores = ?config(cores, Config),
    Topics = topics(<<"spread">>),
    [ok = mock_writes(N) || N <- Cores],
    C = connect(?config(repl, Config)),
    ok = publish(C, Topics, <<"payload">>),
    ok = publish(C, Topics, <<>>),
    Stored1 = stored_topics(Core1),
    Stored2 = stored_topics(Core2),
    ct:pal("core1: ~p, core2: ~p", [length(Stored1), length(Stored2)]),
    ?assertNotEqual([], Stored1),
    ?assertNotEqual([], Stored2),
    ?assertEqual(lists:sort(Topics), lists:sort(Stored1 ++ Stored2)),
    ?assertEqual(Stored1, deleted_topics(Core1)),
    ?assertEqual(Stored2, deleted_topics(Core2)),
    ok = emqtt:stop(C).

-doc "A client on a core node writes on that node, without a call to another node.".
t_client_on_core(Config) ->
    [Core1 | _] = ?config(cores, Config),
    Topics = topics(<<"on-core">>),
    C = connect(Core1),
    ?assertEqual(0, count_calls(Core1, fun() -> publish(C, Topics, <<"payload">>) end)),
    ok = wait_stored(Config, Topics),
    ?assertEqual(0, count_calls(Core1, fun() -> publish(C, Topics, <<>>) end)),
    ok = wait_empty(Config),
    ok = emqtt:stop(C).

-doc """
When a core node does not support the new call, the other one gets all the writes. When
no core node supports it, the replicant writes through mria.
""".
t_rolling_upgrade(Config) ->
    [Core1, Core2] = Cores = ?config(cores, Config),
    Repl = ?config(repl, Config),
    [ok = mock_writes(N) || N <- Cores],
    C = connect(Repl),
    ok = mock_bpapi_v2(Repl, [Core1]),
    Topics1 = topics(<<"one-old">>),
    ok = publish(C, Topics1, <<"payload">>),
    ?assertEqual([], stored_topics(Core1)),
    ?assertEqual(Topics1, stored_topics(Core2)),
    ok = mock_bpapi_v2(Repl, Cores),
    Topics2 = topics(<<"all-old">>),
    ok = publish(C, Topics2, <<"payload">>),
    ?assertEqual([], stored_topics(Core1)),
    ?assertEqual(Topics1, stored_topics(Core2)),
    ok = wait_stored(Config, Topics1 ++ Topics2),
    ok = publish(C, Topics1 ++ Topics2, <<>>),
    ok = wait_empty(Config),
    ok = emqtt:stop(C).

-doc """
A replicant that runs an older release writes through `emqx_retainer_mnesia', which sends
an anonymous function to a core node. The core node can call it.
""".
t_old_replicant(Config) ->
    Repl = ?config(repl, Config),
    Topic = <<"old-replicant/1/a/b">>,
    Msg = emqx_message:make(<<"client">>, 1, Topic, <<"payload">>, #{retain => true}, #{}),
    State = #{storage_type => ram, max_retained_messages => 0},
    ?assertEqual(ok, ?ON(Repl, emqx_retainer_mnesia:store_retained(State, Msg))),
    ok = wait_stored(Config, [Topic]),
    ?assertEqual(ok, ?ON(Repl, emqx_retainer_mnesia:delete_message(State, Topic))),
    ok = wait_empty(Config).

-doc """
When the call fails on the core node, or the core node refuses it, the replicant writes
through mria, and the message is stored and deleted.
""".
t_call_fails(Config) ->
    Cores = ?config(cores, Config),
    C = connect(?config(repl, Config)),
    lists:foreach(
        fun({Prefix, Result}) ->
            [ok = mock_write_result(N, Result) || N <- Cores],
            Topics = topics(Prefix),
            ok = publish(C, Topics, <<"payload">>),
            ok = wait_stored(Config, Topics),
            ok = publish(C, Topics, <<>>),
            ok = wait_empty(Config)
        end,
        [
            {<<"crash">>, meck:raise(error, injected)},
            {<<"refuse">>, meck:val({error, tables_not_loaded})}
        ]
    ),
    ok = emqtt:stop(C).

-doc """
A core node refuses the write, and writes nothing, when its writes do not reach the
upstream core of the replicant, or when its retainer tables are not loaded.
""".
t_core_not_ready(Config) ->
    [Core1, Core2] = ?config(cores, Config),
    Topic = <<"not-ready/1/a/b">>,
    Msg = emqx_message:make(<<"client">>, 1, Topic, <<"payload">>, #{retain => true}, #{}),
    Store = fun(Upstream) ->
        ?ON(Core1, emqx_retainer_mnesia_v2:do_store_retained_on_core(Msg, 0, Upstream))
    end,
    Delete = fun(Upstream) ->
        ?ON(Core1, emqx_retainer_mnesia_v2:do_delete_message_on_core(Topic, Upstream))
    end,
    Unknown = 'unknown@127.0.0.1',
    ?assertEqual({error, {not_replicated_to, Unknown}}, Store(Unknown)),
    ?assertEqual({error, {not_replicated_to, Unknown}}, Delete(Unknown)),
    lists:foreach(
        fun(Tab) ->
            ok = set_where_to_read(Core1, Tab, Core2),
            try
                ?assertEqual({error, tables_not_loaded}, Store(Core2)),
                ?assertEqual({error, tables_not_loaded}, Delete(Core2))
            after
                ok = set_where_to_read(Core1, Tab, Core1)
            end
        end,
        [?TAB_INDEX_META, ?TAB_MESSAGE, ?TAB_INDEX]
    ),
    ?assertEqual({0, 0}, table_sizes(Core1)),
    ?assertEqual(ok, Store(Core2)),
    ?assertEqual({1, ?N_INDICES}, table_sizes(Core1)),
    ?assertEqual(ok, Delete(Core2)),
    ?assertEqual({0, 0}, table_sizes(Core1)).

-doc """
The replicant stores the messages for all topics while one core node is down, and uses
both core nodes again after that node starts.
""".
t_core_down(Config) ->
    Cores = ?config(cores, Config),
    Repl = ?config(repl, Config),
    {ok, Upstream} = ?ON(Repl, mria_status:upstream_node(?RETAINER_SHARD)),
    [Down] = Cores -- [Upstream],
    [DownSpec] = [S || #{name := N} = S <- ?config(specs, Config), N =:= Down],
    C = connect(Repl),
    ok = emqx_cth_cluster:stop_node(Down),
    Topics1 = topics(<<"down">>),
    ok = publish(C, Topics1, <<"payload">>),
    ok = wait_stored([Upstream, Repl], Topics1),
    [Down] = emqx_cth_cluster:restart(DownSpec),
    ok = wait_running_cores(Repl, Cores),
    [ok = mock_writes(N) || N <- Cores],
    Topics2 = topics(<<"up">>),
    ok = publish(C, Topics2, <<"payload">>),
    [?assertNotEqual([], stored_topics(N)) || N <- Cores],
    ok = wait_stored(Config, Topics1 ++ Topics2),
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

%% Count the calls for retained messages that `Node' makes to a core node, through mria
%% and through `emqx_retainer_proto_v3'.
count_calls(Node, Fun) ->
    Mods = [mria_lib, emqx_retainer_proto_v3],
    ok = erpc:call(Node, meck, new, [Mods, [passthrough, no_link]]),
    try
        ok = Fun(),
        length([
            call
         || Mod <- Mods,
            {_Pid, {_, Function, Args}, _Result} <- erpc:call(Node, meck, history, [Mod]),
            is_retainer_call(Function, Args)
        ])
    after
        erpc:call(Node, meck, unload, [Mods])
    end.

is_retainer_call(rpc_call_nothrow, [{_Core, ?RETAINER_SHARD}, _M, _F, _A]) -> true;
is_retainer_call(store_retained, _) -> true;
is_retainer_call(delete_message, _) -> true;
is_retainer_call(_, _) -> false.

wait_running_cores(Repl, Cores) ->
    Expected = lists:sort(Cores),
    ?retry(200, 100, begin
        ?assertEqual(Expected, lists:sort(?ON(Repl, mria_membership:running_core_nodelist()))),
        ?assertEqual(
            [3, 3], [?ON(Repl, emqx_bpapi:supported_version(N, emqx_retainer)) || N <- Expected]
        ),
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
                ?assertEqual(Expected, lists:sort(?ON(N, emqx_retainer_mnesia_v2:topics()))),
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

mock_writes(Node) ->
    erpc:call(Node, meck, new, [emqx_retainer_mnesia_v2, [passthrough, no_link]]).

mock_write_result(Node, Result) ->
    _ = erpc:call(Node, meck, unload, []),
    ok = mock_writes(Node),
    ok = erpc:call(Node, meck, expect, [
        emqx_retainer_mnesia_v2, do_store_retained_on_core, 3, Result
    ]),
    ok = erpc:call(Node, meck, expect, [
        emqx_retainer_mnesia_v2, do_delete_message_on_core, 2, Result
    ]).

mock_bpapi_v2(Node, OldNodes) ->
    _ = erpc:call(Node, meck, unload, []),
    ?ON(Node, begin
        ok = meck:new(emqx_bpapi, [passthrough, no_link]),
        ok = meck:expect(emqx_bpapi, supported_version, fun
            (N, emqx_retainer) ->
                case lists:member(N, OldNodes) of
                    true -> 2;
                    false -> 3
                end;
            (N, API) ->
                meck:passthrough([N, API])
        end)
    end).

stored_topics(Node) ->
    [
        Topic
     || {_, {_, do_store_retained_on_core, [#message{topic = Topic}, _, _]}, ok} <- history(Node)
    ].

deleted_topics(Node) ->
    [Topic || {_, {_, do_delete_message_on_core, [Topic, _]}, ok} <- history(Node)].

history(Node) ->
    erpc:call(Node, meck, history, [emqx_retainer_mnesia_v2]).

%% The state of a table that mnesia has not loaded on `Node' yet.
set_where_to_read(Node, Tab, ReadNode) ->
    _ = erpc:call(Node, mnesia_lib, set, [{Tab, where_to_read}, ReadNode]),
    ok.
