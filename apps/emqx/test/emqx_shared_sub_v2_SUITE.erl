%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_shared_sub_v2_SUITE).

-include_lib("proper/include/proper.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("emqx/include/asserts.hrl").

-include("emqx.hrl").
-include("emqx_shared_sub.hrl").

-compile(export_all).
-compile(nowarn_export_all).

-define(onExit(EXPR), emqx_common_test_helpers:on_exit(fun() -> EXPR end)).

-define(ON(NODE, BODY), erpc:call(NODE, fun() -> BODY end)).

all() ->
    emqx_common_test_helpers:all(?MODULE).

init_per_suite(Config) ->
    Apps = emqx_cth_suite:start(
        [emqx],
        #{work_dir => emqx_cth_suite:work_dir(Config)}
    ),
    [{apps, Apps} | Config].

end_per_suite(Config) ->
    emqx_cth_suite:stop(proplists:get_value(apps, Config)).

init_per_testcase(_, Config) ->
    ?retry(10, 100, ?assertEqual(0, emqx_shared_sub_sticky:num_bindings())),
    Config.

end_per_testcase(_, _) ->
    emqx_common_test_helpers:call_janitor().

-doc """
This testcase verifies local membership updates.
- Subscribe and unsubscribe operations are idempotent.
- Removing a subscriber keeps slots consecutive and indexes consistent.
- Local and aggregate counts reflect the membership.
""".
t_subscribe_unsubscribe(_) ->
    G = ~"subunsub",
    T = ~"t",
    A = self(),
    B = spawn_link(fun() ->
        receive
            stop -> ok
        end
    end),
    ?onExit(B ! stop),
    ok = emqx_shared_sub:subscribe(G, T, A),
    ?onExit(emqx_shared_sub:unsubscribe(G, T, A)),
    ok = emqx_shared_sub:subscribe(G, T, B),
    ?onExit(emqx_shared_sub:unsubscribe(G, T, B)),
    ok = emqx_shared_sub:subscribe(G, T, A),
    ?assertMatch({_, 2}, emqx_shared_sub_v2:lookup_population(G, T)),
    ?assertEqual(2, emqx_shared_sub_v2:subscription_count()),
    ?assertEqual([{node(), 2}], emqx_shared_sub_v2:owners(G, T)),
    Pids = emqx_shared_sub_v2:list_local_subscribers(G, T),
    ?assertSameSet([A, B], Pids),
    ok = emqx_shared_sub:unsubscribe(G, T, A),
    ok = emqx_shared_sub:unsubscribe(G, T, A),
    ?assertEqual(B, emqx_shared_sub_v2:lookup_subscriber(G, T, 0)),
    ?assertEqual(0, emqx_shared_sub_v2:lookup_slot(G, T, B)),
    ?assertEqual(false, emqx_shared_sub_v2:lookup_subscriber(G, T, 1)),
    ?assertEqual(false, emqx_shared_sub_v2:lookup_slot(G, T, A)),
    ?assertEqual(1, emqx_shared_sub_v2:subscription_count()),
    ok = emqx_shared_sub:unsubscribe(G, T, B),
    ?assertEqual(false, emqx_shared_sub_v2:lookup_population(G, T)),
    ?assertEqual(0, emqx_shared_sub_v2:subscription_count()).

-doc """
This testcase verifies V2 membership under concurrent MQTT traffic.
- With a subscriber remaining on every owner node, each publication reaches
  one client while other clients subscribe and unsubscribe.
- After churn, each owner's published count and both local indexes agree
  with its subscribed channels. Removing the last member clears the population
  and the owner's count.
""".
t_concurrent_membership(Config) ->
    G = ~"concurrent",
    T = ~"shared/concurrent",
    Share = emqx_topic:maybe_format_share(emqx_topic:make_shared_record(G, T)),
    %% Start a 3-node cluster:
    Nodes = emqx_cth_cluster:start(
        [
            {shared_core, #{role => core, apps => [emqx]}},
            {shared_repl1, #{role => replicant, apps => [emqx]}},
            {shared_repl2, #{role => replicant, apps => [emqx]}}
        ],
        #{work_dir => emqx_cth_suite:work_dir(?FUNCTION_NAME, Config)}
    ),
    ?onExit(emqx_cth_cluster:stop(Nodes)),
    %% Join "stable" clients last so that removing earlier members also moves stable
    %% subscribers:
    {ClientsChurn, ChansChurn} = lists:unzip([
        connect_member(Node, I, Share)
     || Node <- Nodes, I <- [1, 2, 3]
    ]),
    {ClientsStable, ChansStable} = lists:unzip([
        connect_member(Node, 0, Share)
     || Node <- Nodes
    ]),
    Chans = ChansChurn ++ ChansStable,
    assert_membership(Nodes, G, T, Chans),
    %% Give cluster-wide routing information time to converge:
    ok = emqx_cth_cluster:sync_routes(Nodes),
    %% Publish independently on every node as well as between leaving and rejoining:
    Jobs = [{publish, C} || C <- ClientsStable] ++ [{churn, C} || C <- ClientsChurn],
    Sent = emqx_utils:pmap(
        fun
            ({publish, Client}) ->
                [publish_message(Client, T, I) || I <- lists:seq(1, 150)];
            ({churn, Client}) ->
                lists:map(
                    fun(I) ->
                        {ok, _, [0]} = emqtt:unsubscribe(Client, Share),
                        Payload = publish_message(Client, T, I),
                        {ok, _, [1]} = emqtt:subscribe(Client, Share, 1),
                        Payload
                    end,
                    lists:seq(1, 50)
                )
        end,
        Jobs,
        30_000
    ),
    %% Verify no message was dropped or duplicated / membership is consistent:
    Expected = lists:append(Sent),
    Received = lists:map(
        fun(_) ->
            {publish, Msg} = ?assertReceive({publish, #{topic := T}}, 5_000),
            maps:get(payload, Msg)
        end,
        Expected
    ),
    ?assertSameSet(Expected, Received),
    assert_membership(Nodes, G, T, Chans),
    ?assertNotReceive({publish, #{topic := T}}, 1_000),
    %% Verify concurrent unsubscribes preserve consistency:
    ok = emqx_utils:pforeach(
        fun(Client) -> {ok, _, [0]} = emqtt:unsubscribe(Client, Share) end,
        ClientsChurn
    ),
    assert_membership(Nodes, G, T, ChansStable),
    ok = emqx_utils:pforeach(
        fun(Client) -> {ok, _, [0]} = emqtt:unsubscribe(Client, Share) end,
        ClientsStable
    ),
    assert_membership(Nodes, G, T, []).

connect_member(Node, I, Share) ->
    Port = emqx_cth_cluster:get_tcp_mqtt_port(Node),
    ClientId = iolist_to_binary([atom_to_binary(Node), "-", integer_to_binary(I)]),
    {ok, Client} = emqtt:start_link([{port, Port}, {clientid, ClientId}, {proto_ver, v5}]),
    ?onExit(emqtt:stop(Client)),
    {ok, _} = emqtt:connect(Client),
    {ok, _, [1]} = emqtt:subscribe(Client, Share, 1),
    {Client, ?ON(Node, emqx_cth_broker:connection_chanpid(ClientId))}.

publish_message(Client, Topic, Seq) ->
    Payload = term_to_binary({Client, Seq}),
    {ok, #{reason_code := 0}} = emqtt:publish(Client, Topic, Payload, 1),
    Payload.

assert_membership(Nodes, G, T, Channels) ->
    lists:foreach(
        fun(Node) ->
            Pids = [Pid || Pid <- Channels, node(Pid) =:= Node],
            ok = ?ON(Node, assert_local_membership(G, T, Pids))
        end,
        Nodes
    ).

assert_local_membership(G, T, []) ->
    ?assertNot(lists:keymember(node(), 1, emqx_shared_sub_v2:owners(G, T))),
    ?assertEqual(false, emqx_shared_sub_v2:lookup_population(G, T));
assert_local_membership(G, T, Pids) ->
    Count = length(Pids),
    Slots = [{emqx_shared_sub_v2:lookup_slot(G, T, Pid), Pid} || Pid <- Pids],
    ?assertEqual(Count, proplists:get_value(node(), emqx_shared_sub_v2:owners(G, T))),
    ?assertMatch({_, Count}, emqx_shared_sub_v2:lookup_population(G, T)),
    ?assertSameSet(Pids, emqx_shared_sub_v2:list_local_subscribers(G, T)),
    ?assertSameSet(lists:seq(0, Count - 1), [Slot || {Slot, _} <- Slots]),
    lists:foreach(
        fun({Slot, Pid}) ->
            ?assertEqual(Pid, emqx_shared_sub_v2:lookup_subscriber(G, T, Slot))
        end,
        Slots
    ),
    ?assertEqual(false, emqx_shared_sub_v2:lookup_subscriber(G, T, Count)).

-doc """
This testcase verifies that a partial result includes the local subscriber PID
and the RPC error from the unreachable owner node.
""".
t_list_subscribers_partial(_) ->
    G = ~"partial",
    T = ~"t",
    Pid = self(),
    AbsentNode = 'absent_owner@127.0.0.1',
    Key = {G, T, AbsentNode},
    ok = subscribe(G, T, Pid),
    %% An unreachable owner node's count is still visible to the caller.
    ok = mnesia:dirty_write({?SHARED_SUBSCRIPTION_V2, Key, 1}),
    ?onExit(mnesia:dirty_delete(?SHARED_SUBSCRIPTION_V2, Key)),
    ?assertEqual(
        {partial, [Pid], [{AbsentNode, {error, {erpc, noconnection}}}]},
        emqx_shared_sub:list_subscribers(G, T)
    ).

-doc """
This testcase verifies per-publisher round-robin with one or more owner nodes.
- Each aligned cycle visits every subscriber exactly once.
- Any window of K cycle lengths gives each owner node K times its weight
  in picks and each subscriber between K - 1 and K + 1 visits.
""".
t_round_robin(_) ->
    ?assert(proper:quickcheck(prop_round_robin(round_robin))).

-doc """
This testcase verifies per-group round-robin with one or more owner nodes.
- Each aligned cycle visits every subscriber exactly once.
- Any window of K cycle lengths gives each owner node K times its weight
  in picks and each subscriber between K - 1 and K + 1 visits.
""".
t_round_robin_per_group(_) ->
    ok = suspend_counter_gc(),
    ?assert(proper:quickcheck(prop_round_robin(round_robin_per_group))).

prop_round_robin(Strategy) ->
    ?FORALL(
        {Weights, Cycle},
        owner_weights_t(),
        ?FORALL(
            {K, N0},
            {range(2, 5), non_neg_integer()},
            begin
                NPicks = K * Cycle + N0,
                Picks = [
                    emqx_shared_sub_v2:choose(Strategy, ~"rr", ~"cycles", Weights)
                 || _ <- lists:seq(1, NPicks)
                ],
                Choices = [
                    {Node, S rem proplists:get_value(Node, Weights)}
                 || {Node, S} <- Picks
                ],
                Expected = [
                    {Node, I}
                 || {Node, W} <- Weights, I <- lists:seq(0, W - 1)
                ],
                proper:conjunction([
                    {aligned_cycles, aligned_cycles_p(Choices, Expected)},
                    {owner_weights, owner_weights_p(Choices, Weights, Cycle, K)},
                    {subscriber_visits, subscriber_visits_p(Choices, Expected, Cycle, K)}
                ])
            end
        )
    ).

owner_weights_t() ->
    Nodes = [a, b, c, d, e, f, g, h],
    Weight = ?SIZED(Size, range(1, max(1, Size))),
    ?LET(Sizes, non_empty(list(Weight)), begin
        Weights = lists:zip(Nodes, Sizes, trim),
        Cycle = lists:sum([N || {_, N} <- Weights]),
        {Weights, Cycle}
    end).

%% Alignment exists where every complete window visits each subscriber once:
aligned_cycles_p(Choices, ExpectedChoices) ->
    NPicks = length(Choices),
    Cycle = length(ExpectedChoices),
    Expected = lists:sort(ExpectedChoices),
    lists:any(
        fun(Start) ->
            lists:all(
                fun(Pos) ->
                    lists:sort(lists:sublist(Choices, Pos, Cycle)) =:= Expected
                end,
                lists:seq(Start, NPicks - Cycle + 1, Cycle)
            )
        end,
        lists:seq(1, Cycle)
    ).

%% In every window of K × Cycle consecutive picks,
%% Each owner node is picked exactly K times its weight:
owner_weights_p(Choices, Weights, Cycle, K) ->
    WindowSize = K * Cycle,
    lists:all(
        fun(Start) ->
            Window = lists:sublist(Choices, Start, WindowSize),
            lists:all(
                fun({Node, Weight}) ->
                    length([1 || {N, _} <- Window, N =:= Node]) =:= K * Weight
                end,
                Weights
            )
        end,
        lists:seq(1, length(Choices) - WindowSize + 1)
    ).

%% In every window of K × Cycle consecutive picks,
%% Each subscriber receives between K - 1 and K + 1 visits:
%% Unaligned window has K - 1 full cycles and two partial cycles.
subscriber_visits_p(Choices, Expected, Cycle, K) ->
    WindowSize = Cycle * K,
    lists:all(
        fun(Start) ->
            Window = lists:sublist(Choices, Start, WindowSize),
            Visits = lists:foldl(
                fun(Subscriber, Acc) ->
                    maps:update_with(Subscriber, fun(N) -> N + 1 end, 1, Acc)
                end,
                #{},
                Window
            ),
            lists:all(
                fun(Subscriber) ->
                    Count = maps:get(Subscriber, Visits, 0),
                    Count >= K - 1 andalso Count =< K + 1
                end,
                Expected
            )
        end,
        lists:seq(1, length(Choices) - WindowSize + 1)
    ).

-doc """
This testcase verifies that per-publisher round-robin applies new weights
immediately and respects them over two consecutive cycles.
""".
t_round_robin_weight_change(_) ->
    G = ~"round_robin",
    T = ~"weight_change",
    Pick = fun(W) -> emqx_shared_sub_v2:choose(round_robin, G, T, W) end,
    assert_weight_change(Pick).

-doc """
This testcase verifies that per-group round-robin applies new weights
immediately and respects them over two consecutive cycles.
""".
t_round_robin_per_group_weight_change(_) ->
    ok = suspend_counter_gc(),
    G = ~"round_robin_per_group",
    T = ~"weight_change",
    Pick = fun(W) -> emqx_shared_sub_v2:choose(round_robin_per_group, G, T, W) end,
    assert_weight_change(Pick).

assert_weight_change(Pick) ->
    {d, _} = Pick([{d, 42}]),
    {d, _} = Pick([{d, 43}]),
    {d, _} = Pick([{d, 44}]),
    Weights = [{a, 1}, {b, 2}, {c, 3}],
    Expected = [a, b, b, c, c, c],
    Cycle = length(Expected),
    First = [Pick(Weights) || _ <- lists:seq(1, Cycle)],
    Second = [Pick(Weights) || _ <- lists:seq(1, Cycle)],
    ?assertEqual(Expected, lists:sort([N || {N, _} <- First])),
    ?assertEqual(Expected, lists:sort([N || {N, _} <- Second])).

-doc """
This testcase verifies per-group round-robin counter reclamation.
- The publisher keeps the counter while the only subscriber is on a remote node.
- The publisher reclaims the counter when the last subscriber leaves,
  whether that subscriber is local or remote.
""".
t_round_robin_counter_gc(Config) ->
    Nodes = emqx_cth_cluster:start(
        [
            {counter_core, #{role => core, apps => [emqx]}},
            {counter_repl, #{role => replicant, apps => [emqx]}}
        ],
        #{work_dir => emqx_cth_suite:work_dir(?FUNCTION_NAME, Config)}
    ),
    ?onExit(emqx_cth_cluster:stop(Nodes)),
    [Publisher, Owner] = Nodes,
    G = ~"counter-gc",
    Local = ~"a",
    Remote = ~"b",
    Self = self(),
    A = ?ON(Publisher, spawn(fun() -> forward(Self) end)),
    B = ?ON(Owner, spawn(fun() -> forward(Self) end)),
    ok = ?ON(Publisher, emqx_shared_sub:subscribe(G, Local, A)),
    ok = ?ON(Owner, emqx_shared_sub:subscribe(G, Remote, B)),
    ?retry(200, 50, ?assert(?ON(Publisher, emqx_shared_sub_v2:has_owners(G, Remote)))),
    ?assertEqual(0, ?ON(Publisher, emqx_shared_sub_counter:next_counter(G, Local))),
    ?assertEqual(0, ?ON(Publisher, emqx_shared_sub_counter:next_counter(G, Remote))),
    ?assertEqual(
        #{
            {G, Local} => 0,
            {G, Remote} => 0
        },
        ?ON(Publisher, emqx_shared_sub_counter:all())
    ),
    ok = ?ON(Publisher, emqx_shared_sub:unsubscribe(G, Local, A)),
    ?retry(
        100,
        20,
        ?assertEqual(#{{G, Remote} => 0}, ?ON(Publisher, emqx_shared_sub_counter:all()))
    ),
    ?assertEqual(1, ?ON(Publisher, emqx_shared_sub_counter:next_counter(G, Remote))),
    ok = ?ON(Owner, emqx_shared_sub:unsubscribe(G, Remote, B)),
    ?retry(
        100,
        20,
        ?assertEqual(#{}, ?ON(Publisher, emqx_shared_sub_counter:all()))
    ).

-doc """
This testcase verifies subscriber selection after a slot disappears.
- A missing slot falls back to slot zero.
- Selection skips the excluded PID even during fallback.
- Stale population yields no destination after the last subscriber leaves.
- Local dispatch returns `{error, no_subscribers}` after last subscriber leaves.
""".
t_stale_slot(_) ->
    G = ~"stale",
    T = ~"t",
    A = self(),
    B = spawn_link(fun() ->
        receive
            stop -> ok
        end
    end),
    ?onExit(B ! stop),
    ok = subscribe(G, T, A),
    ok = subscribe(G, T, B),
    {Alias, 2} = emqx_shared_sub_v2:lookup_population(G, T),
    %% A stale selection refers to the tail that just moved to slot zero.
    ok = emqx_shared_sub:unsubscribe(G, T, A),
    ?assertEqual(B, emqx_shared_sub_v2:pick_slot(Alias, 1, undefined)),
    ?assertEqual(excluded, emqx_shared_sub_v2:pick_slot(Alias, 1, B)),
    ok = emqx_shared_sub:subscribe(G, T, A),
    ?assertEqual(A, emqx_shared_sub_v2:pick_slot(Alias, 2, B)),
    ?assertEqual(B, emqx_shared_sub_v2:pick_slot(Alias, 1, A)),
    ok = emqx_shared_sub:unsubscribe(G, T, B),
    ?assertEqual(excluded, emqx_shared_sub_v2:pick_slot(Alias, 1, A)),
    ?assertEqual(false, emqx_shared_sub_v2:destination_local(G, T, {Alias, 1}, 0, A)),
    ok = emqx_shared_sub:unsubscribe(G, T, A),
    ?assertEqual(empty, emqx_shared_sub_v2:pick_slot(Alias, 1, undefined)),
    ?assertEqual(false, emqx_shared_sub_v2:destination_local(G, T, {Alias, 1}, 0, undefined)),
    ?assertEqual({error, no_subscribers}, emqx_shared_sub_v2:dispatch_local(G, T, 0, #message{})).

-doc """
This testcase verifies that selection finds the replacement subscriber
when the local population is recreated, unless that subscriber is excluded.
""".
t_select_across_recreation(_) ->
    G = ~"recreate",
    T = ~"t",
    A = self(),
    B = forwarder(A),
    ?onExit(B ! stop),
    ok = subscribe(G, T, A),
    Population = emqx_shared_sub_v2:lookup_population(G, T),
    ok = emqx_shared_sub:unsubscribe(G, T, A),
    ok = subscribe(G, T, B),
    {Alias, 1} = emqx_shared_sub_v2:lookup_population(G, T),
    ?assertEqual({Alias, B}, emqx_shared_sub_v2:destination_local(G, T, Population, 0, undefined)),
    ?assertEqual(false, emqx_shared_sub_v2:destination_local(G, T, Population, 0, B)).

-doc """
This testcase verifies sticky delivery across membership changes.
- A subscriber that rejoins in a different slot before the next dispatch
  keeps its binding.
- If it stays unsubscribed, the next message goes to another subscriber.
""".
t_sticky_membership_changes(_) ->
    G = ~"sticky-membership",
    T = ~"t",
    Self = self(),
    A = forwarder(Self),
    B = forwarder(Self),
    ?onExit(A ! stop),
    ?onExit(B ! stop),
    ok = subscribe(G, T, A),
    ok = subscribe(G, T, B),
    Selection = {sticky, Self, 0},
    D = emqx_shared_sub:delivery(G, T, #message{}),
    {ok, 1} = emqx_shared_sub_v2:dispatch_local(G, T, Selection, #message{}),
    ?assertReceive({A, D}),
    %% B moves to slot zero. A rejoins in slot one before the next delivery.
    ok = emqx_shared_sub:unsubscribe(G, T, A),
    ok = emqx_shared_sub:subscribe(G, T, A),
    {ok, 1} = emqx_shared_sub_v2:dispatch_local(G, T, Selection, #message{}),
    ?assertReceive({A, D}),
    ok = emqx_shared_sub:unsubscribe(G, T, A),
    {ok, 1} = emqx_shared_sub_v2:dispatch_local(G, T, Selection, #message{}),
    ?assertReceive({B, D}).

-doc """
This testcase verifies the lifetime of a publisher's sticky bindings.
- Dispatching to two topics creates two bindings for the same publisher.
- Both bindings disappear after the publisher exits.
""".
t_sticky_publisher_lifetime(_) ->
    G = ~"sticky",
    Publisher = spawn_link(fun() ->
        receive
            stop -> ok
        end
    end),
    ?onExit(Publisher ! stop),
    Msg = #message{},
    Selection = {sticky, Publisher, 0},
    ok = subscribe(G, ~"a", self()),
    DeliveryA = emqx_shared_sub:delivery(G, ~"a", Msg),
    {ok, 1} = emqx_shared_sub_v2:dispatch_local(G, ~"a", Selection, Msg),
    ?assertReceive(DeliveryA),
    ok = subscribe(G, ~"b", self()),
    DeliveryB = emqx_shared_sub:delivery(G, ~"b", Msg),
    {ok, 1} = emqx_shared_sub_v2:dispatch_local(G, ~"b", Selection, Msg),
    ?assertReceive(DeliveryB),
    ?assertEqual(2, emqx_shared_sub_sticky:num_bindings()),
    Publisher ! stop,
    ?retry(10, 100, ?assertEqual(0, emqx_shared_sub_sticky:num_bindings())).

-doc "A stale DOWN and unexpected messages leave the publisher's sticky binding intact.".
t_sticky_unexpected(_) ->
    Key = {self(), ~"sticky-unexpected", ~"t"},
    Binding = {1, self()},
    ok = emqx_shared_sub_sticky:bind(Key, Binding),
    Worker = whereis(emqx_shared_sub_sticky),
    Worker ! {'DOWN', make_ref(), process, self(), normal},
    ok = gen_server:cast(Worker, unexpected),
    Worker ! unexpected,
    _ = sys:get_state(Worker),
    ?assertEqual(Binding, emqx_shared_sub_sticky:lookup(Key)).

-doc """
This testcase verifies that a replacement subscriber receives sticky
delivery after population recreation without adding another binding.
""".
t_sticky_replace_binding(_) ->
    G = ~"sticky-replace",
    T = ~"t",
    A = self(),
    B = forwarder(A),
    ?onExit(B ! stop),
    Msg = #message{},
    D = emqx_shared_sub:delivery(G, T, Msg),
    Selection = {sticky, A, 0},
    ok = subscribe(G, T, A),
    {ok, 1} = emqx_shared_sub_v2:dispatch_local(G, T, Selection, Msg),
    ?assertReceive(D),
    ok = emqx_shared_sub:unsubscribe(G, T, A),
    ok = subscribe(G, T, B),
    {ok, 1} = emqx_shared_sub_v2:dispatch_local(G, T, Selection, Msg),
    ?assertReceive({B, D}),
    ?assertEqual(1, emqx_shared_sub_sticky:num_bindings()).

-doc """
This testcase verifies that sticky delivery resumes after the worker restarts.
""".
t_sticky_restart(_) ->
    G = ~"restart",
    T = ~"t",
    D = emqx_shared_sub:delivery(G, T, #message{}),
    Selection = {sticky, self(), 0},
    ok = subscribe(G, T, self()),
    {ok, 1} = emqx_shared_sub_v2:dispatch_local(G, T, Selection, #message{}),
    ?assertReceive(D),
    ok = gen_server:stop(emqx_shared_sub_sticky),
    ?retry(10, 100, ?assert(is_pid(whereis(emqx_shared_sub_sticky)))),
    {ok, 1} = emqx_shared_sub_v2:dispatch_local(G, T, Selection, #message{}),
    ?assertReceive(D).

subscribe(G, T, Pid) ->
    ?onExit(emqx_shared_sub:unsubscribe(G, T, Pid)),
    emqx_shared_sub:subscribe(G, T, Pid).

forwarder(Self) ->
    spawn_link(fun() -> forward(Self) end).

forward(Parent) ->
    receive
        stop ->
            ok;
        D ->
            Parent ! {self(), D},
            forward(Parent)
    end.

suspend_counter_gc() ->
    ?onExit(sys:resume(emqx_shared_sub_counter)),
    sys:suspend(emqx_shared_sub_counter).
