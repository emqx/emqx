%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_shared_sub_v2).

-moduledoc """
Two-tier dispatch for shared subscriptions.

An owner node is a cluster node that has at least one local subscriber for a
given group-topic.

* **Global membership** in Mria has `K` rows for `K` owner nodes, one count
  per node.
* **Local membership** in ETS on an owner node with `N` subscribers has `1 + 2N`
  rows, one count and two index entries (forward and reverse) per subscriber.

1. Publisher chooses an owner node using the counts as weights and sends it the
   message and a "selection" integer.
2. Owner node picks a slot using its current local count.

For sticky delivery, the publisher remembers the owner node, and the owner node
remembers the subscriber PID.
""".

-behaviour(emqx_shared_sub).

-include("emqx.hrl").
-include("emqx_shared_sub.hrl").

-export([
    child_specs/0,
    create_tables/0,
    init_local/0,
    subscribe/4,
    unsubscribe/4,
    list_subscribers/2,
    list_local_subscribers/2,
    subscription_count/0,
    dispatch/5
]).

%% Membership introspection
-export([
    owners/2,
    population/2,
    lookup_subscriber/3,
    lookup_slot/3
]).

%% RPC targets
-export([
    dispatch_local/4
]).

-ifdef(TEST).
-export([
    pick_slot/4,
    choose/4
]).
-endif.

-export_type([local_state/0, dispatch_selection/0]).

-opaque local_state() :: ets:tid().

-type dispatch_selection() ::
    %% Underspecified integer affinity:
    %% Owner node should generally use `Selection rem Count` for local picks.
    non_neg_integer()
    %% Sticky selection + integer affinity:
    %% Owner node should bind the publisher to a specific subscriber first.
    | {sticky, _Publisher :: pid(), non_neg_integer()}.

-doc "Number of subscribers on an owner node for a group and topic filter.".
-type population() :: pos_integer().

-doc "Zero-based index of a local subscriber for a group and topic filter.".
-type slot() :: non_neg_integer().

-record(?SHARED_SUBSCRIPTION_V2, {key, count}).

%%

-spec child_specs() -> [supervisor:child_spec()].
child_specs() ->
    [
        #{
            id => emqx_shared_sub_sticky,
            start => {emqx_shared_sub_sticky, start_link, []}
        }
    ].

-spec create_tables() ->
    [mria:table()].
create_tables() ->
    ok = mria:create_table(?SHARED_SUBSCRIPTION_V2, [
        {storage, ram_copies},
        {type, ordered_set},
        {rlog_shard, ?SHARED_SUB_SHARD_V2},
        {merge_table, true},
        {auto_clean, true},
        {node_pattern, #?SHARED_SUBSCRIPTION_V2{key = {'_', '_', '$1'}, _ = '_'}},
        {attributes, record_info(fields, ?SHARED_SUBSCRIPTION_V2)}
    ]),
    [?SHARED_SUBSCRIPTION_V2].

-spec init_local() ->
    local_state().
init_local() ->
    ok = mria:wait_for_tables([?SHARED_SUBSCRIPTION_V2]),
    %% Local membership for each group and topic filter:
    %%   {{Group, Topic}, Count}      number of local subscribers
    %%   {{Group, Topic, Slot}, Pid}  subscriber at slot 0..Count-1
    %%   {{Group, Topic, Pid}, Slot}  reverse index for validation and removal
    ok = emqx_utils_ets:new(?SHARED_SUBSCRIBER, [
        protected, set, {read_concurrency, true}
    ]),
    %%   {{Group, Topic}, Counter}    shared by all `round_robin_per_group`
    %%                                publishers on this node.
    ok = emqx_utils_ets:new(?SHARED_SUBS_ROUND_ROBIN_COUNTER, [
        public, set, {write_concurrency, true}
    ]),
    ets:whereis(?SHARED_SUBSCRIBER).

-spec subscribe(emqx_types:group(), emqx_types:topic(), pid(), local_state()) ->
    {_FirstLocal :: boolean(), local_state()}.
subscribe(G, T, Pid, Tab) when node(Pid) =:= node() ->
    %% NOTE
    %% Shared subscription manager serializes `subscribe/4` and `unsubscribe/4`.
    %% Concurrent ETS readers may observe intermediate states.
    case ets:member(Tab, {G, T, Pid}) of
        true ->
            {false, Tab};
        false ->
            Slot = population(G, T),
            Count = Slot + 1,
            true = ets:insert(Tab, [
                {{G, T, Slot}, Pid},
                {{G, T, Pid}, Slot},
                {{G, T}, Count}
            ]),
            ok = update_global(G, T, Count),
            {Slot =:= 0, Tab}
    end.

-spec unsubscribe(emqx_types:group(), emqx_types:topic(), pid(), local_state()) ->
    {_LastLocal :: boolean(), local_state()}.
unsubscribe(G, T, Pid, Tab) ->
    %% NOTE
    %% Shared subscription manager serializes `subscribe/4` and `unsubscribe/4`.
    %% Concurrent ETS readers may observe intermediate states.
    maybe
        [{_, Slot}] ?= ets:take(Tab, {G, T, Pid}),
        LastSlot = population(G, T) - 1,
        %% Keep slots consecutive:
        %% If another subscriber occupies the last slot, move it into the vacated
        %% slot before deleting the last slot.
        case Slot of
            LastSlot when LastSlot =:= 0 ->
                ets:delete(Tab, {G, T});
            LastSlot ->
                ets:insert(Tab, {{G, T}, LastSlot});
            _ ->
                Swap = ets:lookup_element(Tab, {G, T, LastSlot}, 2),
                ets:insert(Tab, [
                    {{G, T, Slot}, Swap},
                    {{G, T, Swap}, Slot},
                    {{G, T}, LastSlot}
                ])
        end,
        ets:delete(Tab, {G, T, LastSlot}),
        ok = update_global(G, T, LastSlot),
        {LastSlot =:= 0, Tab}
    else
        [] ->
            {false, Tab}
    end.

-doc "Return the local subscriber count for the group and topic filter.".
-spec population(emqx_types:group(), emqx_types:topic()) -> 0 | population().
population(G, T) ->
    ets:lookup_element(?SHARED_SUBSCRIBER, {G, T}, 2, 0).

update_global(G, T, 0) ->
    mria:dirty_delete(?SHARED_SUBSCRIPTION_V2, {G, T, node()});
update_global(G, T, Count) ->
    mria:dirty_write(#?SHARED_SUBSCRIPTION_V2{key = {G, T, node()}, count = Count}).

-spec subscription_count() -> non_neg_integer().
subscription_count() ->
    %% NOTE: Each aggregate row counts the subscriptions on one owner node for a group-topic.
    ets:foldl(
        fun(#?SHARED_SUBSCRIPTION_V2{count = N}, Sum) -> Sum + N end,
        0,
        ?SHARED_SUBSCRIPTION_V2
    ).

-spec list_subscribers(emqx_types:group(), emqx_types:topic()) ->
    {ok, [pid()]} | {partial, [pid()], nonempty_list({_Unavail :: node(), term()})}.
list_subscribers(G, T) ->
    %% NOTE: Each queried owner node scans its entire local membership table.
    Nodes = [Node || {Node, _} <- owners(G, T)],
    Replies = emqx_shared_sub_proto_v2:list_subscribers(Nodes, G, T),
    {Subscribers, Errors} = lists:foldr(
        fun
            ({_, {ok, Pids}}, {Acc, ErrAcc}) -> {Pids ++ Acc, ErrAcc};
            ({Node, Error}, {Acc, ErrAcc}) -> {Acc, [{Node, Error} | ErrAcc]}
        end,
        {[], []},
        lists:zip(Nodes, Replies)
    ),
    case Errors of
        [] ->
            {ok, Subscribers};
        _ ->
            {partial, Subscribers, Errors}
    end.

-doc """
BPAPI v2 target: owner node queries @ `emqx_shared_sub_proto_v2:list_subscribers/3`.
""".
-spec list_local_subscribers(emqx_types:group(), emqx_types:topic()) -> [pid()].
list_local_subscribers(G, T) ->
    ets:select(?SHARED_SUBSCRIBER, [{{{G, T, '$1'}, '_'}, [{is_pid, '$1'}], ['$1']}]).

%% Publisher-side dispatch

-spec dispatch(
    emqx_shared_sub:strategy(),
    emqx_types:group(),
    emqx_types:topic(),
    emqx_types:message(),
    pid() | undefined
) -> emqx_types:deliver_result().
dispatch(Strategy, G, T, Msg, Exclude) ->
    case destination(Strategy, G, T, Msg, Exclude) of
        false ->
            {error, no_subscribers};
        {Node, Selection} when Node =:= node() ->
            dispatch_local(G, T, Selection, Msg, Exclude);
        {Node, Selection} ->
            true = emqx_shared_sub_proto_v2:dispatch(Node, G, T, Selection, Msg),
            {ok, 1}
    end.

destination(sticky, G, T, Msg, Exclude) ->
    Key = {shared_sub_sticky, G, T},
    Node = get(Key),
    Initial = emqx_shared_sub:initial_sticky_pick(G),
    case Node =/= undefined andalso ets:member(?SHARED_SUBSCRIPTION_V2, {G, T, Node}) of
        true ->
            {Node, {sticky, self(), selection(Initial, Msg)}};
        false ->
            case destination(Initial, G, T, Msg, Exclude) of
                false ->
                    erase(Key),
                    false;
                {OwnerNode, Selection} ->
                    put(Key, OwnerNode),
                    {OwnerNode, {sticky, self(), Selection}}
            end
    end;
destination(local, G, T, _Msg, Exclude) ->
    case has_local(G, T, Exclude) of
        true ->
            {node(), selection_random()};
        false ->
            RemoteOwnerNodes = lists:keydelete(node(), 1, owners(G, T)),
            choose(random, G, T, RemoteOwnerNodes)
    end;
destination(hash_clientid, G, T, Msg, _) ->
    choose(hash(Msg#message.from), G, T, owners(G, T));
destination(hash_topic, G, T, Msg, _) ->
    choose(hash(Msg#message.topic), G, T, owners(G, T));
destination(Strategy, G, T, _, _) ->
    choose(Strategy, G, T, owners(G, T)).

-doc "Return global subscriber counts by owner node.".
-spec owners(emqx_types:group(), emqx_types:topic()) -> [{node(), population()}].
owners(G, T) ->
    Pattern = #?SHARED_SUBSCRIPTION_V2{key = {G, T, '$1'}, count = '$2'},
    ets:select(?SHARED_SUBSCRIPTION_V2, [{Pattern, [], [{{'$1', '$2'}}]}]).

has_local(G, T, Exclude) ->
    case population(G, T) of
        0 ->
            false;
        1 when is_pid(Exclude) ->
            not ets:member(?SHARED_SUBSCRIBER, {G, T, Exclude});
        _ ->
            true
    end.

-spec choose(
    random | round_robin | round_robin_per_group | _Hash :: non_neg_integer(),
    emqx_types:group(),
    emqx_types:topic(),
    [{node(), population()}]
) -> {node(), non_neg_integer()} | false.
choose(_, _, _, []) ->
    false;
choose(Strategy, G, T, Weights) ->
    S = lists:foldl(fun({_, N}, Sum) -> Sum + N end, 0, Weights),
    {Index, Selection} =
        case Strategy of
            random ->
                {rand:uniform(S) - 1, selection_random()};
            round_robin ->
                %% NOTE
                %% Contiguous ranges: each owner node gets consecutive counters across
                %% its slots.
                Counter = next_counter(G, T, S),
                {Counter rem S, Counter};
            round_robin_per_group ->
                %% NOTE
                %% Contiguous ranges: each owner node gets consecutive counters across
                %% its slots.
                Counter = next_group_counter(G, T),
                {Counter rem S, Counter};
            Hash ->
                {Hash rem S, Hash}
        end,
    {pick_weighted(Weights, Index), Selection}.

pick_weighted([{X, Count} | _], Index) when Index < Count ->
    X;
pick_weighted([{_, Count} | Rest], Index) ->
    pick_weighted(Rest, Index - Count).

next_counter(G, T, S) ->
    Key = {shared_sub_round_robin, G, T},
    N =
        case get(Key) of
            undefined -> rand:uniform(S) - 1;
            Prev -> Prev + 1
        end,
    put(Key, N),
    N.

next_group_counter(G, T) ->
    Key = {G, T},
    ets:update_counter(?SHARED_SUBS_ROUND_ROBIN_COUNTER, Key, 1, {Key, -1}).

selection(random, _) ->
    selection_random();
selection(local, _) ->
    selection_random();
selection(hash_clientid, Msg) ->
    hash(Msg#message.from);
selection(hash_topic, Msg) ->
    hash(Msg#message.topic).

selection_random() ->
    %% NOTE
    %% 108_108_000 fits a small integer even on 32-bit BEAM and has 768 divisors.
    %% For any such local count (e.g. 100, 500 or 1000), `Selection rem Count`
    %% gives every slot the same number of possible draws.
    rand:uniform(108_108_000) - 1.

hash(Input) ->
    erlang:phash2(Input, 1 bsl 32).

%% Local process dispatch

-doc """
BPAPI v2 target: ordered casts from publishers @ `emqx_shared_sub_proto_v2:dispatch/5`.
""".
-spec dispatch_local(
    emqx_types:group(),
    emqx_types:topic(),
    dispatch_selection(),
    emqx_types:message()
) ->
    emqx_types:deliver_result().
dispatch_local(G, T, Selection, Msg) ->
    case emqx:is_running() of
        true ->
            dispatch_local(G, T, Selection, Msg, undefined);
        false ->
            {error, not_running}
    end.

dispatch_local(G, T, Selection, Msg, Exclude) ->
    case destination_local(G, T, Selection, Exclude) of
        false ->
            redispatch(G, T, Selection, Msg, Exclude);
        Pid ->
            Pid ! emqx_shared_sub:delivery(G, T, Msg),
            {ok, 1}
    end.

redispatch(_G, _T, _Selection, _Msg, _Exclude) ->
    %% TODO
    %% Define a redispatch policy when the selected node cannot pick a subscriber.
    {error, no_subscribers}.

destination_local(G, T, {sticky, Publisher, Selection}, Exclude) ->
    Key = {Publisher, G, T},
    maybe
        Pid = emqx_shared_sub_sticky:lookup(Key),
        true ?= is_pid(Pid),
        true ?= Pid =/= Exclude,
        true ?= is_process_alive(Pid),
        true ?= ets:member(?SHARED_SUBSCRIBER, {G, T, Pid}),
        Pid
    else
        false ->
            emqx_shared_sub_sticky:bind(Key, pick_subscriber(G, T, Selection, Exclude))
    end;
destination_local(G, T, Selection, Exclude) ->
    pick_subscriber(G, T, Selection, Exclude).

pick_subscriber(G, T, Selection, Exclude) ->
    case population(G, T) of
        0 ->
            false;
        Count ->
            pick_slot(G, T, Selection rem Count, Exclude)
    end.

-spec pick_slot(
    emqx_types:group(),
    emqx_types:topic(),
    slot(),
    pid() | undefined
) -> pid() | false.
pick_slot(G, T, Slot, Exclude) ->
    case lookup_subscriber(G, T, Slot) of
        false when Slot =/= 0 ->
            %% Concurrent `unsubscribe/4` may have deleted this slot since we read
            %% the count. Use slot 0, as it stays occupied as long as any local
            %% subscriber remains.
            pick_slot(G, T, 0, Exclude);
        false ->
            %% Slot 0 is unavailable, no more local subscribers.
            false;
        Exclude ->
            %% Try the lowest other slot once, bounding the search to three reads.
            AltSlot =
                case Slot of
                    0 -> 1;
                    _ -> 0
                end,
            %% Concurrent `unsubscribe/4` may have moved the excluded PID here.
            AltPid = lookup_subscriber(G, T, AltSlot),
            AltPid =/= Exclude andalso AltPid;
        Pid ->
            Pid
    end.

-doc "Return the local subscriber at this slot, or `false` if the slot is empty.".
-spec lookup_subscriber(emqx_types:group(), emqx_types:topic(), slot()) ->
    pid() | false.
lookup_subscriber(G, T, Slot) ->
    ets:lookup_element(?SHARED_SUBSCRIBER, {G, T, Slot}, 2, false).

-doc "Return the subscriber's local slot, or `false` if the PID is absent.".
-spec lookup_slot(emqx_types:group(), emqx_types:topic(), pid()) ->
    slot() | false.
lookup_slot(G, T, Pid) ->
    ets:lookup_element(?SHARED_SUBSCRIBER, {G, T, Pid}, 2, false).
