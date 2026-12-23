%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_shared_sub_v2_SUITE).

-include_lib("stdlib/include/assert.hrl").
-include("emqx.hrl").
-include("emqx_shared_sub.hrl").
-include_lib("emqx/include/asserts.hrl").

-compile(export_all).
-compile(nowarn_export_all).

-define(onExit(EXPR), emqx_common_test_helpers:on_exit(fun() -> EXPR end)).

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
This testcase verifies per-publisher round-robin selection.
- Each aligned cycle of `N` picks, where `N` is total nodes population, visits
  every subscriber exactly once.
- In any `2N` consecutive picks, each subscriber receives one to three visits
  and each owner node receives exactly twice its weight in picks.
""".
t_round_robin(_) ->
    G = ~"round_robin",
    T = ~"cycles",
    Weights = [{a, 2}, {b, 3}, {c, 4}],
    Picks = [
        emqx_shared_sub_v2:choose(round_robin, G, T, Weights)
     || _ <- lists:seq(1, 100)
    ],
    assert_weighted_cycles(Picks, Weights).

-doc """
This testcase verifies per-group round-robin selection.
- Each aligned cycle of `N` picks, where `N` is total nodes population, visits
  every subscriber exactly once.
- In any `2N` consecutive picks, each subscriber receives one to three visits
  and each owner node receives exactly twice its weight in picks.
""".
t_round_robin_per_group(_) ->
    G = ~"round_robin_per_group",
    T = ~"cycles",
    Weights = [{a, 2}, {b, 3}, {c, 4}],
    Picks = [
        emqx_shared_sub_v2:choose(round_robin_per_group, G, T, Weights)
     || _ <- lists:seq(1, 100)
    ],
    assert_weighted_cycles(Picks, Weights).

assert_weighted_cycles(Picks, Weights) ->
    NPicks = length(Picks),
    Choices = [
        {Node, Selection rem proplists:get_value(Node, Weights)}
     || {Node, Selection} <- Picks
    ],
    ExpectedChoices = [
        {Node, Sub}
     || {Node, N} <- Weights,
        Sub <- lists:seq(0, N - 1)
    ],
    Cycle = length(ExpectedChoices),
    %% Alignment exists where every complete window visits each subscriber once:
    Expected = lists:sort(ExpectedChoices),
    ?assert(NPicks >= 2 * Cycle),
    ?assert(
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
        )
    ),
    %% In any consecutive 2×Cycle picks:
    lists:foreach(
        fun(Offset) ->
            Window = lists:sublist(Choices, Offset + 1, 2 * Cycle),
            %% Each owner node receives exactly twice its weight:
            lists:foreach(
                fun({Node, Weight}) ->
                    ?assertEqual(
                        2 * Weight,
                        length([1 || {N, _Sub} <- Window, N =:= Node])
                    )
                end,
                Weights
            ),
            %% Each subscriber receives one to three visits:
            lists:foreach(
                fun(Choice) ->
                    ?assertMatch(
                        C when C >= 1 andalso C =< 3,
                        length([1 || S <- Window, S =:= Choice])
                    )
                end,
                ExpectedChoices
            )
        end,
        lists:seq(0, NPicks - 2 * Cycle)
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
This testcase verifies subscriber selection after a slot disappears.
- A missing slot falls back to slot zero.
- Selection skips the excluded PID even during fallback.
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
    ?assertEqual({error, no_subscribers}, emqx_shared_sub_v2:dispatch_local(G, T, 0, #message{})).

-doc """
This testcase verifies that selection finds the replacement subscriber
when the local population is recreated after the initial lookup.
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
    ?assertEqual({Alias, B}, emqx_shared_sub_v2:destination_local(G, T, Population, 0, undefined)).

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
