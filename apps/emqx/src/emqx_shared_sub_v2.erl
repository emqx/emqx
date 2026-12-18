%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_shared_sub_v2).

%% TODO: Revisit local token index recovery if emqx_shared_sub can restart
%% while local subscribers and their merge table entries survive.

-behaviour(emqx_shared_sub).

-include("emqx.hrl").
-include("emqx_shared_sub.hrl").

-export([
    create_tables/0,
    init_local/0,
    subscribe/4,
    unsubscribe/4,
    list_subscribers/2,
    subscription_count/0
]).

-export([
    member_pick/4,
    member_validate/3,
    member_pidof/1
]).

%% Mnesia requires at least one attribute in addition to the key.
-record(?SHARED_SUBSCRIPTION_V2, {key, unused = []}).

-export_type([member/0, local_state/0]).
-opaque local_state() :: ets:tid().
-opaque member() :: {emqx_types:group(), emqx_types:topic(), float(), pid()}.

-define(PROBES, 5).
-define(WINDOW, 5).
-define(CURSOR_ATTEMPTS, 5).

-spec create_tables() ->
    [mria:table()].
create_tables() ->
    ok = mria:create_table(?SHARED_SUBSCRIPTION_V2, [
        {storage, ram_copies},
        {type, ordered_set},
        {rlog_shard, ?SHARED_SUB_SHARD_V2},
        {merge_table, true},
        {auto_clean, true},
        {node_pattern, #{
            match => #?SHARED_SUBSCRIPTION_V2{key = {'_', '_', '_', '$1'}, _ = '_'},
            owner => {node, '$1'}
        }},
        {attributes, record_info(fields, ?SHARED_SUBSCRIPTION_V2)}
    ]),
    [?SHARED_SUBSCRIPTION_V2].

-spec init_local() ->
    local_state().
init_local() ->
    ok = mria:wait_for_tables([?SHARED_SUBSCRIPTION_V2]),
    ok = emqx_utils_ets:new(?SHARED_SUBSCRIBER, [
        protected,
        ordered_set
    ]),
    ok = emqx_utils_ets:new(?SHARED_SUBS_ROUND_ROBIN_COUNTER, [
        public,
        set,
        {write_concurrency, true}
    ]),
    ets:whereis(?SHARED_SUBSCRIBER).

-spec list_subscribers(emqx_types:group(), emqx_types:topic()) ->
    [pid()].
list_subscribers(Group, Topic) ->
    Pattern = #?SHARED_SUBSCRIPTION_V2{key = {Group, Topic, '_', '$1'}, _ = '_'},
    ets:select(?SHARED_SUBSCRIPTION_V2, [{Pattern, [], ['$1']}]).

-spec subscription_count() ->
    non_neg_integer().
subscription_count() ->
    ets:info(?SHARED_SUBSCRIPTION_V2, size).

-spec subscribe(emqx_types:group(), emqx_types:topic(), pid(), local_state()) ->
    {_FirstLocal :: boolean(), local_state()}.
subscribe(Group, Topic, SubPid, Local) ->
    LocalKey = {Group, Topic, SubPid},
    maybe
        false ?= ets:member(Local, LocalKey),
        R = ring_token(emqx_shared_sub:strategy(Group), Group, Topic),
        ok = mria:dirty_write(#?SHARED_SUBSCRIPTION_V2{key = {Group, Topic, R, SubPid}}),
        First = not has_local(Local, Group, Topic),
        true = ets:insert(Local, {LocalKey, R}),
        {First, Local}
    else
        true ->
            {false, Local}
    end.

-spec unsubscribe(emqx_types:group(), emqx_types:topic(), pid(), local_state()) ->
    {_LastLocal :: boolean(), local_state()}.
unsubscribe(Group, Topic, SubPid, Local) ->
    LocalKey = {Group, Topic, SubPid},
    maybe
        [{_, R}] ?= ets:lookup(Local, LocalKey),
        ok = mria:dirty_delete_object(#?SHARED_SUBSCRIPTION_V2{key = {Group, Topic, R, SubPid}}),
        true = ets:delete(Local, LocalKey),
        Last = not has_local(Local, Group, Topic),
        case Last andalso not has_members(Group, Topic) of
            true ->
                ets:delete(?SHARED_SUBS_ROUND_ROBIN_COUNTER, {Group, Topic});
            false ->
                ok
        end,
        {Last, Local}
    else
        [] ->
            {false, Local}
    end.

ring_token(random, Group, Topic) ->
    emqx_shared_sub_ring:sample_insertion(?SHARED_SUBSCRIPTION_V2, Group, Topic, ?PROBES);
ring_token(_Strategy, _, _) ->
    rand:uniform().

%% Subscriber pick:

-spec member_pidof(member()) ->
    pid().
member_pidof({_, _, _, Pid}) ->
    Pid.

-spec member_validate(emqx_types:group(), emqx_types:topic(), member()) ->
    boolean().
member_validate(G, T, Key = {G, T, _, _}) ->
    ets:member(?SHARED_SUBSCRIPTION_V2, Key);
member_validate(_, _, _) ->
    false.

-spec member_pick(emqx_shared_sub:selection(), emqx_types:group(), emqx_types:topic(), [pid()]) ->
    member() | false.
member_pick(local, G, T, Excludes) ->
    Local = ets:select(?SHARED_SUBSCRIBER, [
        {{{G, T, '$1'}, '$2'}, [], [{{G, T, '$2', '$1'}}]}
    ]),
    case [M || M <- Local, not lists:member(member_pidof(M), Excludes)] of
        [] ->
            member_pick(random, G, T, Excludes);
        [Member] ->
            Member;
        Members ->
            lists:nth(rand:uniform(length(Members)), Members)
    end;
member_pick(round_robin, G, T, Excludes) ->
    Slot = {shared_sub_round_robin, G, T},
    case next_member({G, T}, get(Slot), Excludes) of
        false ->
            erase(Slot),
            false;
        Member ->
            put(Slot, Member),
            Member
    end;
member_pick(round_robin_per_group, G, T, Excludes) ->
    pick_group({G, T}, Excludes, 1, undefined);
member_pick(random, G, T, Excludes) ->
    pick_ring(G, T, rand:uniform(), rand:uniform(), Excludes);
member_pick({hash, Input}, G, T, Excludes) ->
    R0 = hash_float(Input),
    pick_ring(G, T, R0, hash_float(R0), Excludes).

hash_float(Input) ->
    Range = 1 bsl 32,
    erlang:phash2(Input, Range) / Range.

pick_group(GT, Excludes, Attempt, Fallback) ->
    Tab = ?SHARED_SUBS_ROUND_ROBIN_COUNTER,
    Previous = ets:lookup_element(Tab, GT, 2, undefined),
    case next_member(GT, Previous, Excludes) of
        false ->
            Excludes =:= [] andalso ets:delete_object(Tab, {GT, Previous}),
            false;
        Member ->
            case advance_cursor(Tab, GT, Previous, Member) of
                true -> Member;
                false -> retry_group(GT, Excludes, Attempt, Fallback, Member)
            end
    end.

advance_cursor(Tab, GT, undefined, Member) ->
    ets:insert_new(Tab, {GT, Member});
advance_cursor(Tab, GT, Previous, Member) ->
    ets:select_replace(Tab, [{{GT, Previous}, [], [{const, {GT, Member}}]}]) =:= 1.

%% Draw the fallback attempt once, on the first conflict. If all attempts lose,
%% return that attempt's candidate without moving the winning publisher's cursor.
retry_group(GT, Excludes, 1, undefined, Member) ->
    retry_group(GT, Excludes, 1, {rand:uniform(?CURSOR_ATTEMPTS), undefined}, Member);
retry_group(GT, Excludes, Attempt, {Index, Saved}, Member) ->
    Selected =
        case Attempt =:= Index of
            true -> Member;
            false -> Saved
        end,
    case Attempt of
        ?CURSOR_ATTEMPTS -> Selected;
        _ -> pick_group(GT, Excludes, Attempt + 1, {Index, Selected})
    end.

next_member({G, T}, undefined, Excludes) ->
    pick_ring(G, T, rand:uniform(), rand:uniform(), Excludes);
next_member(_, Previous, Excludes) ->
    emqx_shared_sub_ring:next_member(?SHARED_SUBSCRIPTION_V2, Previous, eligible(Excludes)).

pick_ring(G, T, R, Offset, Excludes) ->
    emqx_shared_sub_ring:sample_member(
        ?SHARED_SUBSCRIPTION_V2, G, T, R, Offset, ?WINDOW, eligible(Excludes)
    ).

eligible(Excludes) ->
    fun(Pid) -> not lists:member(Pid, Excludes) end.

has_members(G, T) ->
    case ets:next(?SHARED_SUBSCRIPTION_V2, {G, T, 0, 0}) of
        {G, T, _, _} ->
            true;
        _ ->
            false
    end.

has_local(Local, G, T) ->
    case ets:next(Local, {G, T, 0}) of
        {G, T, _} ->
            true;
        _ ->
            false
    end.
