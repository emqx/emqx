%%--------------------------------------------------------------------
%% Copyright (c) 2018-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_shared_sub_v1).

-behaviour(emqx_shared_sub).

-include("emqx.hrl").
-include("emqx_shared_sub.hrl").
-include_lib("stdlib/include/ms_transform.hrl").

-export([
    child_specs/0,
    create_tables/0,
    init_local/0,
    subscribe/4,
    unsubscribe/4,
    list_subscribers/2,
    list_local_subscribers/2,
    subscription_count/0
]).

-export([
    dispatch/4,
    redispatch/4
]).

-export([
    orphan_nodes/1,
    needs_purge/1,
    purge_node/1
]).

-record(?SHARED_SUBSCRIPTION_V1, {group, topic, subpid}).

-export_type([
    local_state/0
]).

-opaque local_state() :: ets:tid().
-type selection() ::
    random
    | local
    | {hash, term()}
    | round_robin
    | round_robin_per_group.

%% Global / local state initialization:

-spec child_specs() -> [supervisor:child_spec()].
child_specs() ->
    [].

-spec create_tables() -> [mria:table()].
create_tables() ->
    ok = mria:create_table(?SHARED_SUBSCRIPTION_V1, [
        {storage, ram_copies},
        {type, bag},
        {rlog_shard, ?SHARED_SUB_SHARD_V1},
        {record_name, ?SHARED_SUBSCRIPTION_V1},
        {attributes, record_info(fields, ?SHARED_SUBSCRIPTION_V1)}
    ]),
    [?SHARED_SUBSCRIPTION_V1].

-spec init_local() -> local_state().
init_local() ->
    ok = mria:wait_for_tables([?SHARED_SUBSCRIPTION_V1]),
    ok = emqx_utils_ets:new(?SHARED_SUBSCRIBER, [protected, bag]),
    ok = emqx_utils_ets:new(?SHARED_SUBS_ROUND_ROBIN_COUNTER, [
        public, set, {write_concurrency, true}
    ]),
    ets:whereis(?SHARED_SUBSCRIBER).

%% Subscriptions:

-spec subscribe(emqx_types:group(), emqx_types:topic(), pid(), local_state()) ->
    {_FirstLocal :: boolean(), local_state()}.
subscribe(Group, Topic, SubPid, Local) ->
    GroupTopic = {Group, Topic},
    mria:dirty_write(?SHARED_SUBSCRIPTION_V1, record(Group, Topic, SubPid)),
    First = not ets:member(Local, GroupTopic),
    maybe_insert_round_robin_count(GroupTopic),
    ets:insert(Local, {GroupTopic, SubPid}),
    {First, Local}.

-spec unsubscribe(emqx_types:group(), emqx_types:topic(), pid(), local_state()) ->
    {_LastLocal :: boolean(), local_state()}.
unsubscribe(Group, Topic, SubPid, Local) ->
    GroupTopic = {Group, Topic},
    mria:dirty_delete_object(?SHARED_SUBSCRIPTION_V1, record(Group, Topic, SubPid)),
    true = ets:delete_object(Local, {GroupTopic, SubPid}),
    Last = not ets:member(Local, GroupTopic),
    Last andalso maybe_delete_round_robin_count(GroupTopic),
    {Last, Local}.

-spec list_subscribers(emqx_types:group(), emqx_types:topic()) -> {ok, [pid()]}.
list_subscribers(Group, Topic) ->
    {ok, subscribers(Group, Topic)}.

-spec list_local_subscribers(emqx_types:group(), emqx_types:topic()) -> [pid()].
list_local_subscribers(Group, Topic) ->
    ets:lookup_element(?SHARED_SUBSCRIBER, {Group, Topic}, 2, []).

-spec subscription_count() -> non_neg_integer().
subscription_count() ->
    ets:info(?SHARED_SUBSCRIPTION_V1, size).

maybe_insert_round_robin_count({Group, _Topic} = GroupTopic) ->
    emqx_shared_sub:strategy(Group) =:= round_robin_per_group andalso
        ets:insert(?SHARED_SUBS_ROUND_ROBIN_COUNTER, {GroupTopic, 0}).

maybe_delete_round_robin_count({Group, _Topic} = GroupTopic) ->
    emqx_shared_sub:strategy(Group) =:= round_robin_per_group andalso
        ets:delete(?SHARED_SUBS_ROUND_ROBIN_COUNTER, GroupTopic).

%% Subscriber pick:

dispatch(Strategy, Group, Topic, Msg) ->
    dispatch(Strategy, Group, Topic, Msg, []).

redispatch(Strategy, Group, Topic, Msg) ->
    %% NOTE
    %% Replicant may still see the terminating PID until the unsubscribe reaches
    %% its local table replica.
    dispatch(Strategy, Group, Topic, Msg, [self()]).

dispatch(Strategy, Group, Topic, Msg, Excludes) ->
    case pick(Strategy, Msg, Group, Topic, Excludes) of
        false ->
            {error, no_subscribers};
        Pid ->
            _ = send(Pid, Topic, emqx_shared_sub:delivery(Group, Topic, Msg)),
            {ok, 1}
    end.

send(Pid, Topic, Msg) ->
    Node = node(Pid),
    case Node =:= node() of
        true ->
            Pid ! Msg;
        false ->
            emqx_shared_sub_proto_v2:send(Node, Pid, Topic, Msg)
    end.

-spec pick(
    emqx_shared_sub:strategy(),
    emqx_types:message(),
    emqx_types:group(),
    emqx_types:topic(),
    _Excludes :: [pid()]
) ->
    pid() | false.
pick(sticky, Msg, Group, Topic, Excludes) ->
    Key = {shared_sub_sticky, Group, Topic},
    case erlang:get(Key) of
        Pid when is_pid(Pid) ->
            Alive = is_alive_sub(Pid),
            case
                Alive andalso
                    not lists:member(Pid, Excludes) andalso
                    member_validate(Group, Topic, Pid)
            of
                true ->
                    Pid;
                false ->
                    %% NOTE
                    %% Dead subscriber can still be present until `unsubscribe_down`.
                    erlang:erase(Key),
                    pick(sticky, Msg, Group, Topic, [Pid || not Alive] ++ Excludes)
            end;
        undefined ->
            Pick = pick(emqx_shared_sub:initial_sticky_pick(Group), Msg, Group, Topic, Excludes),
            case Pick of
                Pid when is_pid(Pid) ->
                    erlang:put(Key, Pid),
                    Pid;
                false ->
                    false
            end
    end;
pick(hash_clientid, Msg, Group, Topic, Excludes) ->
    member_pick({hash, Msg#message.from}, Group, Topic, Excludes);
pick(hash_topic, Msg, Group, Topic, Excludes) ->
    member_pick({hash, Msg#message.topic}, Group, Topic, Excludes);
pick(Strategy, _Msg, Group, Topic, Excludes) ->
    member_pick(Strategy, Group, Topic, Excludes).

is_alive_sub(Pid) ->
    node(Pid) =/= node() orelse erlang:is_process_alive(Pid).

-spec member_validate(emqx_types:group(), emqx_types:topic(), pid()) ->
    boolean().
member_validate(Group, Topic, Pid) ->
    ets:match(?SHARED_SUBSCRIPTION_V1, record(Group, Topic, Pid)) =/= [] andalso
        emqx_router_helper:is_reachable(node(Pid)).

-spec member_pick(selection(), emqx_types:group(), emqx_types:topic(), [pid()]) ->
    pid() | false.
member_pick(Strategy, Group, Topic, Excludes) ->
    pick_subscriber(Group, Topic, Strategy, subscribers(Group, Topic, Excludes)).

pick_subscriber(_Group, _Topic, _Strategy, []) ->
    false;
pick_subscriber(_Group, _Topic, _Strategy, [Sub]) ->
    Sub;
pick_subscriber(Group, Topic, local, Subs) ->
    case lists:filter(fun(Pid) -> node(Pid) =:= node() end, Subs) of
        [_ | _] = LocalSubs ->
            pick_subscriber(Group, Topic, random, LocalSubs);
        [] ->
            pick_subscriber(Group, Topic, random, Subs)
    end;
pick_subscriber(Group, Topic, Strategy, Subs) ->
    Nth = do_pick_subscriber(Group, Topic, Strategy, length(Subs)),
    lists:nth(Nth, Subs).

do_pick_subscriber(_Group, _Topic, random, Count) ->
    rand:uniform(Count);
do_pick_subscriber(_Group, _Topic, {hash, Input}, Count) ->
    1 + erlang:phash2(Input) rem Count;
do_pick_subscriber(Group, Topic, round_robin, Count) ->
    Rem =
        case erlang:get({shared_sub_round_robin, Group, Topic}) of
            undefined -> rand:uniform(Count) - 1;
            N -> (N + 1) rem Count
        end,
    _ = erlang:put({shared_sub_round_robin, Group, Topic}, Rem),
    Rem + 1;
do_pick_subscriber(Group, Topic, round_robin_per_group, Count) ->
    %% reset the counter to 1 if counter > subscriber count to avoid the counter to grow larger
    %% than the current subscriber count.
    %% if no counter for the given group topic exists - due to a configuration change - create a new one starting at 0
    ets:update_counter(?SHARED_SUBS_ROUND_ROBIN_COUNTER, {Group, Topic}, {2, 1, Count, 1}, {
        {Group, Topic}, 0
    }).

subscribers(Group, Topic, Excludes) ->
    %% The legacy table can retain unreachable members until a core purges them.
    Unreachable = emqx_router_helper:unreachable_nodes(),
    lists:filter(
        fun(P) ->
            not lists:member(P, Excludes) andalso
                not lists:member(node(P), Unreachable)
        end,
        subscribers(Group, Topic)
    ).

subscribers(Group, Topic) ->
    Pattern = #?SHARED_SUBSCRIPTION_V1{group = Group, topic = Topic, subpid = '$1'},
    ets:select(?SHARED_SUBSCRIPTION_V1, [{Pattern, [], ['$1']}]).

record(Group, Topic, SubPid) ->
    #?SHARED_SUBSCRIPTION_V1{group = Group, topic = Topic, subpid = SubPid}.

%% Node purging:
%% See `emqx_router_helper` for further details.

-spec purge_node(node()) -> ok.
purge_node(Node) ->
    Records = mnesia:dirty_select(
        ?SHARED_SUBSCRIPTION_V1,
        ets:fun2ms(
            fun(Record = #?SHARED_SUBSCRIPTION_V1{subpid = SubPid}) when node(SubPid) == Node ->
                Record
            end
        )
    ),
    lists:foreach(
        fun(Record) -> mria:dirty_delete_object(?SHARED_SUBSCRIPTION_V1, Record) end,
        Records
    ).

-spec orphan_nodes([node()]) -> [node()].
orphan_nodes(Exclude) ->
    case ets:whereis(?SHARED_SUBSCRIPTION_V1) of
        undefined -> [];
        _ -> member_nodes(Exclude, [])
    end.

-spec member_nodes([node()], [node()]) -> [node()].
member_nodes(Exclude, Acc) ->
    Guard = lists:foldl(
        fun(Node, G) -> {'andalso', {'=/=', {node, '$1'}, {const, Node}}, G} end,
        true,
        Exclude
    ),
    MS = [{#?SHARED_SUBSCRIPTION_V1{subpid = '$1', _ = '_'}, [Guard], [{node, '$1'}]}],
    case ets:select(?SHARED_SUBSCRIPTION_V1, MS, 1) of
        {[Node], _Continuation} ->
            member_nodes([Node | Exclude], [Node | Acc]);
        '$end_of_table' ->
            lists:reverse(Acc)
    end.

-doc "Return `true` when the node owns at least one member in the shared subscription table.".
-spec needs_purge(node()) -> boolean().
needs_purge(Node) ->
    Guard = {'=:=', {node, '$1'}, {const, Node}},
    MS = [{#?SHARED_SUBSCRIPTION_V1{subpid = '$1', _ = '_'}, [Guard], [true]}],
    ets:whereis(?SHARED_SUBSCRIPTION_V1) =/= undefined andalso
        ets:select(?SHARED_SUBSCRIPTION_V1, MS, 1) =/= '$end_of_table'.
