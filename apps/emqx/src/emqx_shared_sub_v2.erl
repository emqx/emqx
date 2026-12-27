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

For sticky delivery, the publisher remembers the owner node and initial selection,
while the owner node remembers the subscriber PID and reuses the initial selection
if it needs to bind another subscriber.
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
    has_owners/2,
    lookup_population/2,
    lookup_subscriber/3,
    lookup_slot/3
]).

%% RPC targets
-export([
    dispatch_local/4
]).

-ifdef(TEST).

-include_lib("proper/include/proper.hrl").
-include_lib("eunit/include/eunit.hrl").

-export([
    destination_local/5,
    pick_slot/3,
    choose/4
]).

-endif.

-export_type([local_state/0, dispatch_selection/0, group_alias/0]).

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

-doc "Node-local alias for a group and topic filter, valid until the last local subscriber leaves.".
-type group_alias() :: pos_integer().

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
        },
        #{
            id => emqx_shared_sub_counter,
            start => {emqx_shared_sub_counter, start_link, []}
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
    %%   {{Group, Topic}, {Alias, Count}}  local population and its alias
    %%   {{Alias, Slot}, Pid}              subscriber at slot 0..Count-1
    %%   {{Alias, Pid}, Slot}              reverse index for validation and removal
    ok = emqx_utils_ets:new(?SHARED_SUBSCRIBER, [
        protected, set, {read_concurrency, true}
    ]),
    ok = emqx_shared_sub_counter:init_table(),
    ets:whereis(?SHARED_SUBSCRIBER).

-spec subscribe(emqx_types:group(), emqx_types:topic(), pid(), local_state()) ->
    {_FirstLocal :: boolean(), local_state()}.
subscribe(G, T, Pid, Tab) when node(Pid) =:= node() ->
    %% NOTE
    %% Shared subscription manager serializes `subscribe/4` and `unsubscribe/4`.
    %% Concurrent ETS readers may observe intermediate states.
    case lookup_population(G, T) of
        false ->
            Alias = erlang:unique_integer([positive]),
            insert_subscriber(Tab, G, T, Alias, 0, Pid);
        {Alias, Count} ->
            case ets:member(Tab, {Alias, Pid}) of
                true ->
                    {false, Tab};
                false ->
                    insert_subscriber(Tab, G, T, Alias, Count, Pid)
            end
    end.

insert_subscriber(Tab, G, T, Alias, Slot, Pid) ->
    Count = Slot + 1,
    true = ets:insert(Tab, [
        {{Alias, Slot}, Pid},
        {{Alias, Pid}, Slot},
        {{G, T}, {Alias, Count}}
    ]),
    ok = update_global(G, T, Count),
    {Slot =:= 0, Tab}.

-spec unsubscribe(emqx_types:group(), emqx_types:topic(), pid(), local_state()) ->
    {_LastLocal :: boolean(), local_state()}.
unsubscribe(G, T, Pid, Tab) ->
    %% NOTE
    %% Shared subscription manager serializes `subscribe/4` and `unsubscribe/4`.
    %% Concurrent ETS readers may observe intermediate states.
    maybe
        {Alias, Count} ?= lookup_population(G, T),
        [{_, Slot}] ?= ets:take(Tab, {Alias, Pid}),
        LastSlot = Count - 1,
        %% Keep slots consecutive:
        %% If another subscriber occupies the last slot, move it into the vacated
        %% slot before deleting the last slot.
        case Slot of
            LastSlot when LastSlot =:= 0 ->
                ets:delete(Tab, {G, T});
            LastSlot ->
                ets:insert(Tab, {{G, T}, {Alias, LastSlot}});
            _ ->
                Swap = ets:lookup_element(Tab, {Alias, LastSlot}, 2),
                ets:insert(Tab, [
                    {{Alias, Slot}, Swap},
                    {{Alias, Swap}, Slot},
                    {{G, T}, {Alias, LastSlot}}
                ])
        end,
        ets:delete(Tab, {Alias, LastSlot}),
        ok = update_global(G, T, LastSlot),
        {LastSlot =:= 0, Tab}
    else
        _ ->
            {false, Tab}
    end.

-doc "Return the local alias and count together, or `false` if there are no local members.".
-spec lookup_population(emqx_types:group(), emqx_types:topic()) ->
    {group_alias(), population()} | false.
lookup_population(G, T) ->
    ets:lookup_element(?SHARED_SUBSCRIBER, {G, T}, 2, false).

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
    case lookup_population(G, T) of
        false ->
            [];
        {Alias, _} ->
            ets:select(?SHARED_SUBSCRIBER, [{{{Alias, '$1'}, '_'}, [{is_pid, '$1'}], ['$1']}])
    end.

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
    maybe
        {Node, Selection} ?= get(Key),
        true ?= ets:member(?SHARED_SUBSCRIPTION_V2, {G, T, Node}),
        true ?= Node =/= node() orelse has_local(G, T, Exclude),
        {Node, {sticky, self(), Selection}}
    else
        _ ->
            Strategy = emqx_shared_sub:initial_sticky_pick(G),
            case destination(Strategy, G, T, Msg, Exclude) of
                false ->
                    erase(Key),
                    false;
                {OwnerNode, InitialSelection} = Binding ->
                    put(Key, Binding),
                    {OwnerNode, {sticky, self(), InitialSelection}}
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
destination(hash_clientid, G, T, Msg, Exclude) ->
    choose(hash(Msg#message.from), G, T, owners(G, T, Exclude));
destination(hash_topic, G, T, Msg, Exclude) ->
    choose(hash(Msg#message.topic), G, T, owners(G, T, Exclude));
destination(Strategy, G, T, _, Exclude) ->
    choose(Strategy, G, T, owners(G, T, Exclude)).

owners(G, T, undefined) ->
    owners(G, T);
owners(G, T, Exclude) when is_pid(Exclude) ->
    Owners = owners(G, T),
    case has_local(G, T, Exclude) of
        true -> Owners;
        false -> lists:keydelete(node(), 1, Owners)
    end.

-doc "Return whether this group and topic filter have any owner nodes.".
-spec has_owners(emqx_types:group(), emqx_types:topic()) -> boolean().
has_owners(G, T) ->
    %% NOTE: Numbers sort before all node names in the ordered set.
    case ets:next(?SHARED_SUBSCRIPTION_V2, {G, T, 0}) of
        {G, T, _Node} ->
            true;
        _ ->
            false
    end.

-doc "Return global subscriber counts by owner node.".
-spec owners(emqx_types:group(), emqx_types:topic()) -> [{node(), population()}].
owners(G, T) ->
    Pattern = #?SHARED_SUBSCRIPTION_V2{key = {G, T, '$1'}, count = '$2'},
    ets:select(?SHARED_SUBSCRIPTION_V2, [{Pattern, [], [{{'$1', '$2'}}]}]).

has_local(G, T, Exclude) ->
    case lookup_population(G, T) of
        false ->
            false;
        {Alias, 1} when is_pid(Exclude) ->
            not ets:member(?SHARED_SUBSCRIBER, {Alias, Exclude});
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
choose(Strategy, G, T, [{Node, Count}]) ->
    %% NOTE
    %% With one owner node there are no destinations to interleave.
    Selection =
        case Strategy of
            random ->
                selection_random();
            round_robin ->
                next_counter(G, T, Count);
            round_robin_per_group ->
                emqx_shared_sub_counter:next_counter(G, T);
            Hash ->
                Hash
        end,
    {Node, Selection};
choose(Strategy, G, T, Weights) ->
    S = lists:foldl(fun({_, N}, Sum) -> Sum + N end, 0, Weights),
    {Index, Selection} =
        case Strategy of
            random ->
                {rand:uniform(S) - 1, selection_random()};
            round_robin ->
                %% NOTE
                %% Index into node weights is permuted to avoid long same-node pick sequences.
                Counter = next_counter(G, T, S),
                {Epoch, I} = permute_epoch_counter(Counter, S),
                {I, Epoch * S + I};
            round_robin_per_group ->
                %% NOTE
                %% Index into node weights is permuted to avoid long same-node pick sequences.
                Counter = emqx_shared_sub_counter:next_counter(G, T),
                {Epoch, I} = permute_epoch_counter(Counter, S),
                {I, Epoch * S + I};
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

permute_epoch_counter(I, EpochSize) ->
    Epoch = I div EpochSize,
    EpochI = I rem EpochSize,
    {Epoch, permute_index(EpochI, 0, EpochSize)}.

%% Permute the index I ∈ [0, EpochSize) by recursively partitioning [Start, End).
%% Even inputs select the lower half [Start, Mid), odd inputs the upper half
%% [Mid, End). The lower half gets the extra position when the range size is odd.
permute_index(_, Start, End) when End - Start =:= 1 ->
    Start;
permute_index(I, Start, End) ->
    Mid = (Start + End + 1) bsr 1,
    case I band 1 of
        0 -> permute_index(I bsr 1, Start, Mid);
        1 -> permute_index(I bsr 1, Mid, End)
    end.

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
        {_Alias, Pid} ->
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
        {Alias, Pid} = Binding ?= emqx_shared_sub_sticky:lookup(Key),
        true ?= Pid =/= Exclude,
        true ?= ets:member(?SHARED_SUBSCRIBER, {Alias, Pid}),
        Binding
    else
        _ ->
            case destination_local(G, T, Selection, Exclude) of
                false ->
                    false;
                NBinding ->
                    ok = emqx_shared_sub_sticky:bind(Key, NBinding),
                    NBinding
            end
    end;
destination_local(G, T, Selection, Exclude) ->
    case lookup_population(G, T) of
        false ->
            false;
        Population ->
            destination_local(G, T, Population, Selection, Exclude)
    end.

-spec destination_local(
    emqx_types:group(),
    emqx_types:topic(),
    {group_alias(), population()},
    non_neg_integer(),
    pid() | undefined
) -> {group_alias(), pid()} | false.
destination_local(G, T, Population, Selection, Exclude) ->
    case pick_local(Population, Selection, Exclude) of
        excluded ->
            false;
        empty ->
            %% Last subscriber may have left and a new one joined during selection:
            case lookup_population(G, T) of
                false ->
                    false;
                NPopulation ->
                    case pick_local(NPopulation, Selection, Exclude) of
                        empty -> false;
                        excluded -> false;
                        Binding -> Binding
                    end
            end;
        Binding ->
            Binding
    end.

pick_local({Alias, Count}, Selection, Exclude) ->
    case pick_slot(Alias, Selection rem Count, Exclude) of
        Pid when is_pid(Pid) ->
            {Alias, Pid};
        Reason ->
            Reason
    end.

-spec pick_slot(group_alias(), slot(), pid() | undefined) -> pid() | empty | excluded.
pick_slot(Alias, Slot, Exclude) ->
    case lookup_subscriber(Alias, Slot) of
        false when Slot =/= 0 ->
            %% Concurrent `unsubscribe/4` may have deleted this slot since we read
            %% the count. Use slot 0, as it stays occupied as long as any local
            %% subscriber remains.
            pick_slot(Alias, 0, Exclude);
        false ->
            %% No subscribers remain under this alias.
            empty;
        Exclude ->
            %% Try the lowest other slot once, bounding the search to three reads.
            AltSlot =
                case Slot of
                    0 -> 1;
                    _ -> 0
                end,
            %% Concurrent `unsubscribe/4` may have moved the excluded PID here.
            case lookup_subscriber(Alias, AltSlot) of
                false when AltSlot =:= 0 -> empty;
                false -> excluded;
                Exclude -> excluded;
                AltPid -> AltPid
            end;
        Pid ->
            Pid
    end.

-doc "Return the local subscriber at this slot, or `false` if the slot is empty.".
-spec lookup_subscriber(emqx_types:group(), emqx_types:topic(), slot()) ->
    pid() | false.
lookup_subscriber(G, T, Slot) ->
    maybe
        {Alias, _} ?= lookup_population(G, T),
        lookup_subscriber(Alias, Slot)
    end.

lookup_subscriber(Alias, Slot) ->
    ets:lookup_element(?SHARED_SUBSCRIBER, {Alias, Slot}, 2, false).

-doc "Return the subscriber's local slot, or `false` if the PID is absent.".
-spec lookup_slot(emqx_types:group(), emqx_types:topic(), pid()) ->
    slot() | false.
lookup_slot(G, T, Pid) ->
    maybe
        {Alias, _} ?= lookup_population(G, T),
        ets:lookup_element(?SHARED_SUBSCRIBER, {Alias, Pid}, 2, false)
    end.

-ifdef(TEST).

permute_index_test() ->
    ?assert(proper:quickcheck(prop_permute_index())).

prop_permute_index() ->
    ?FORALL(
        Size,
        range(1, 1024),
        begin
            Is = lists:seq(0, Size - 1),
            Ps = [permute_index(I, 0, Size) || I <- Is],
            proper:conjunction([
                %% Resulting sequence is a permutation:
                {permutation, lists:sort(Ps) =:= Is},
                %% Permutation is not identical to the input sequence:
                %% With the exception of {0} and {0, 1}, where is nothing to interleave.
                {non_identity, Size =< 2 orelse Ps =/= Is}
            ])
        end
    ).

-endif.
