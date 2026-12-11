%%--------------------------------------------------------------------
%% Copyright (c) 2018-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_shared_sub).

-behaviour(gen_server).

-include("emqx.hrl").
-include("emqx_mqtt.hrl").
-include("emqx_shared_sub.hrl").
-include("logger.hrl").
-include("types.hrl").

-include_lib("stdlib/include/ms_transform.hrl").

%% Mnesia bootstrap
-export([
    create_tables/0,
    init_schema/0,
    get_schema_vsn/0
]).

%% APIs
-export([
    start_link/0
]).

-export([
    subscribe/3,
    subscribers/2,
    unsubscribe/3,
    unsubscribe_down/3
]).

-export([
    dispatch/3,
    dispatch/4,
    redispatch/1
]).

-export([
    maybe_ack/1,
    nack_message_dropped/1,
    nack_message_no_connection/1,
    is_ack_required/1
]).

%% Legacy (v1) membership cleanup / recovery
-export([
    post_start/0,
    orphan_nodes/1,
    needs_purge/1,
    purge_node/1,
    heal_subscriptions/1
]).

%% RPC Targets
-export([
    %% RPC target @ `emqx_shared_sub_proto_v1:dispatch_with_ack/5`
    %% Unused: broker has always called `do_dispatch_with_ack/4` locally.
    do_dispatch_with_ack/4
]).

%% for testing
-ifdef(TEST).
-export([
    create_tables/1,
    membership_table/0,
    strategy/1,
    initial_sticky_pick/1
]).
-endif.

%% gen_server callbacks
-export([
    init/1,
    handle_call/3,
    handle_cast/2,
    handle_info/2
]).

-export_type([schemavsn/0, strategy/0]).

-type schemavsn() :: v1 | v2.

-type strategy() ::
    random
    | round_robin
    | round_robin_per_group
    | sticky
    | local
    | hash_clientid
    | hash_topic.

-export_type([initial_sticky_pick/0]).

-type initial_sticky_pick() ::
    random
    | local
    | hash_clientid
    | hash_topic.

-define(SERVER, ?MODULE).

-define(SHARED_SUB_QOS1_DISPATCH_TIMEOUT_SECONDS, 5).
-define(ACK, shared_sub_ack).
-define(NACK(Reason), {shared_sub_nack, Reason}).
-define(NO_ACK, no_ack).
-define(SUBSCRIBER_DOWN, noproc).

-type redispatch_to() :: ?REDISPATCH_TO(emqx_types:group(), emqx_types:topic()).

-record(state, {pmon}).

-record(?SHARED_SUBSCRIPTION_V1, {group, topic, subpid}).
-record(?SHARED_SUBSCRIPTION_V2, {group, topic, subpid, owner}).

-define(PT_SCHEMA_VSN, emqx_shared_sub_pt_schema_vsn).

%%--------------------------------------------------------------------
%% Mnesia bootstrap
%%--------------------------------------------------------------------

-spec init_schema() -> ok.
init_schema() ->
    ClusterView = discover_cluster_schema_vsn(),
    ok = validate_cluster_schema_view(ClusterView),
    MriaVersions = discover_mria_tables(),
    SchemaVsn =
        case ClusterView of
            #{v1 := [_ | _]} ->
                v1;
            #{} ->
                case MriaVersions of
                    #{v1 := _} ->
                        v1;
                    #{} ->
                        v2
                end
        end,
    SchemaVsn =:= v2 orelse
        warn_outdated_schema_vsn(ClusterView, MriaVersions),
    persistent_term:put(?PT_SCHEMA_VSN, SchemaVsn).

-spec get_schema_vsn() -> schemavsn().
get_schema_vsn() ->
    persistent_term:get(?PT_SCHEMA_VSN).

create_tables() ->
    Version = get_schema_vsn(),
    ok = create_tables(Version),
    [membership_table(Version)].

membership_table() ->
    membership_table(get_schema_vsn()).

membership_table(v1) ->
    ?SHARED_SUBSCRIPTION_V1;
membership_table(v2) ->
    ?SHARED_SUBSCRIPTION_V2.

create_tables(SchemaVsn) ->
    Options = [
        {type, bag},
        {storage, ram_copies}
        | membership_table_options(SchemaVsn)
    ],
    mria:create_table(membership_table(SchemaVsn), Options).

membership_table_options(v2) ->
    [
        {rlog_shard, ?SHARED_SUB_SHARD_V2},
        {merge_table, true},
        {auto_clean, true},
        {node_pattern, #?SHARED_SUBSCRIPTION_V2{owner = '$1', _ = '_'}},
        {attributes, record_info(fields, ?SHARED_SUBSCRIPTION_V2)}
    ];
membership_table_options(v1) ->
    [
        {rlog_shard, ?SHARED_SUB_SHARD_V1},
        {record_name, ?SHARED_SUBSCRIPTION_V1},
        {attributes, record_info(fields, ?SHARED_SUBSCRIPTION_V1)}
    ].

%%--------------------------------------------------------------------
%% API
%%--------------------------------------------------------------------

-spec start_link() -> startlink_ret().
start_link() ->
    gen_server:start_link({local, ?SERVER}, ?MODULE, [], []).

-spec post_start() -> ignore.
post_start() ->
    ok = purge_node(node()),
    ignore.

-spec subscribe(emqx_types:group(), emqx_types:topic(), pid()) -> ok.
subscribe(Group, Topic, SubPid) when is_pid(SubPid) ->
    gen_server:call(?SERVER, {subscribe, Group, Topic, SubPid}).

-spec unsubscribe(emqx_types:group(), emqx_types:topic(), pid()) -> ok.
unsubscribe(Group, Topic, SubPid) when is_pid(SubPid) ->
    gen_server:call(?SERVER, {unsubscribe, Group, Topic, SubPid}).

-spec unsubscribe_down(emqx_types:group(), emqx_types:topic(), pid()) -> ok.
unsubscribe_down(Group, Topic, SubPid) when is_pid(SubPid) ->
    gen_server:cast(?SERVER, {unsubscribe, Group, Topic, SubPid}).

-doc """
Return the subscriber PIDs recorded in the membership table for this group and
topic filter.
""".
-spec subscribers(emqx_types:group(), emqx_types:topic()) -> [pid()].
subscribers(Group, Topic) ->
    case get_schema_vsn() of
        v1 -> subscribers_v1(Group, Topic);
        v2 -> subscribers_v2(Group, Topic)
    end.

-doc """
Write the shared subscriptions of the local subscriber `SubPid` to the cluster again
when using shared subscription schema v1.

The cluster can lose them while the subscriber stays connected. When a network
partition between core nodes heals, the core node that rejoins takes the tables of
the other side. The shared subscriptions that were made through this core node
during the partition are then gone from the cluster.

With shared subscription schema v2, each node owns its shared subscriptions and
Mria publishes them again.
""".
-spec heal_subscriptions(pid()) -> ok.
heal_subscriptions(SubPid) when is_pid(SubPid) ->
    case get_schema_vsn() of
        v2 ->
            ok;
        v1 ->
            lists:foreach(
                fun
                    (#share{group = Group, topic = Topic}) ->
                        %% Writes the same record again, so it is safe when nothing is lost.
                        ok = subscribe(Group, Topic, SubPid);
                    (_) ->
                        ok
                end,
                emqx_broker:subscription_topics(SubPid)
            )
    end.

-doc """
Return nodes outside `Exclude` whose shared memberships require explicit cleanup.
""".
-spec orphan_nodes([node()]) -> [node()].
orphan_nodes(Exclude) ->
    case get_schema_vsn() of
        v1 -> member_nodes_v1(Exclude, []);
        v2 -> []
    end.

-doc """
Return whether the node has shared memberships that require explicit cleanup.
""".
-spec needs_purge(node()) -> boolean().
needs_purge(Node) ->
    case get_schema_vsn() of
        v1 -> has_members_on_v1(Node);
        v2 -> false
    end.

-spec purge_node(node()) -> ok.
purge_node(Node) ->
    case get_schema_vsn() of
        v2 ->
            ok;
        v1 ->
            gen_server:call(?SERVER, {purge, Node}, infinity)
    end.

%% Each scan stops at the first matching row. The final scan finds no more nodes.
member_nodes_v1(Exclude, Acc) ->
    Pat = #?SHARED_SUBSCRIPTION_V1{subpid = '$1', _ = '_'},
    NodeBinding = {node, '$1'},
    Guard = lists:foldl(
        fun(Node, G) -> {'andalso', {'=/=', NodeBinding, {const, Node}}, G} end,
        true,
        Exclude
    ),
    MS = [{Pat, [Guard], [NodeBinding]}],
    case ets:select(?SHARED_SUBSCRIPTION_V1, MS, 1) of
        {[Node], _Continuation} ->
            member_nodes_v1([Node | Exclude], [Node | Acc]);
        '$end_of_table' ->
            lists:reverse(Acc)
    end.

has_members_on_v1(Node) ->
    Pat = #?SHARED_SUBSCRIPTION_V1{subpid = '$1', _ = '_'},
    MS = [{Pat, [{'=:=', {node, '$1'}, {const, Node}}], [true]}],
    ets:select(?SHARED_SUBSCRIPTION_V1, MS, 1) =/= '$end_of_table'.

-spec dispatch(emqx_types:group(), emqx_types:topic(), emqx_types:delivery()) ->
    emqx_types:deliver_result().
dispatch(Group, Topic, Delivery) ->
    dispatch(Group, Topic, Delivery, _FailedSubs = #{}).

dispatch(Group, Topic, Delivery = #delivery{message = Msg}, FailedSubs) ->
    #message{from = ClientId, topic = SourceTopic} = Msg,
    case pick(strategy(Group), ClientId, SourceTopic, Group, Topic, FailedSubs) of
        false ->
            {error, no_subscribers};
        {Type, SubPid} ->
            Msg1 = with_redispatch_to(Msg, Group, Topic),
            case do_dispatch(SubPid, Group, Topic, Msg1, Type) of
                ok ->
                    {ok, 1};
                {error, Reason} ->
                    %% Failed to dispatch to this sub, try next.
                    dispatch(Group, Topic, Delivery, FailedSubs#{SubPid => Reason})
            end
    end.

-spec strategy(emqx_types:group()) -> strategy().
strategy(Group) ->
    try binary_to_existing_atom(Group) of
        GroupAtom ->
            Key = [broker, shared_subscription_group, GroupAtom, strategy],
            case emqx_config:get(Key, undefined) of
                undefined -> get_default_shared_subscription_strategy();
                Strategy -> Strategy
            end
    catch
        error:badarg ->
            get_default_shared_subscription_strategy()
    end.

-spec initial_sticky_pick(emqx_types:group()) -> initial_sticky_pick().
initial_sticky_pick(Group) ->
    try binary_to_existing_atom(Group) of
        GroupAtom ->
            Key = [broker, shared_subscription_group, GroupAtom, initial_sticky_pick],
            case emqx_config:get(Key, undefined) of
                undefined -> get_default_shared_subscription_initial_sticky_pick();
                InitialStickyPick -> InitialStickyPick
            end
    catch
        error:badarg ->
            get_default_shared_subscription_initial_sticky_pick()
    end.

-spec ack_enabled() -> boolean().
ack_enabled() ->
    emqx:get_config([broker, shared_dispatch_ack_enabled], false).

do_dispatch(SubPid, _Group, Topic, Msg, _Type) when SubPid =:= self() ->
    %% Deadlock otherwise
    SubPid ! {deliver, Topic, Msg},
    ok;
%% return either 'ok' (when everything is fine) or 'error'
do_dispatch(SubPid, _Group, Topic, #message{qos = ?QOS_0} = Msg, _Type) ->
    %% For QoS 0 message, send it as regular dispatch
    send(SubPid, Topic, {deliver, Topic, Msg});
do_dispatch(SubPid, _Group, Topic, Msg, retry) ->
    %% Retry implies all subscribers nack:ed, send again without ack
    send(SubPid, Topic, {deliver, Topic, Msg});
do_dispatch(SubPid, Group, Topic, Msg, fresh) ->
    case ack_enabled() of
        true ->
            %% TODO: delete this case after 5.1.0
            do_dispatch_with_ack(SubPid, Group, Topic, Msg);
        false ->
            send(SubPid, Topic, {deliver, Topic, Msg})
    end.

-spec do_dispatch_with_ack(pid(), emqx_types:group(), emqx_types:topic(), emqx_types:message()) ->
    ok | {error, _}.
do_dispatch_with_ack(SubPid, Group, Topic, Msg) ->
    %% For QoS 1/2 message, expect an ack
    Ref = erlang:monitor(process, SubPid),
    Sender = self(),
    %% FIXME: replace with regular send in 5.2
    send(SubPid, Topic, {deliver, Topic, with_group_ack(Msg, Group, Sender, Ref)}),
    Timeout =
        case Msg#message.qos of
            ?QOS_2 -> infinity;
            _ -> timer:seconds(?SHARED_SUB_QOS1_DISPATCH_TIMEOUT_SECONDS)
        end,
    try
        receive
            {Ref, ?ACK} ->
                ok;
            {Ref, ?NACK(Reason)} ->
                %% the receive session may nack this message when its queue is full
                {error, Reason};
            {'DOWN', Ref, process, SubPid, Reason} ->
                {error, Reason}
        after Timeout ->
            {error, timeout}
        end
    after
        erlang:demonitor(Ref, [flush])
    end.

with_group_ack(Msg, Group, Sender, Ref) ->
    emqx_message:set_headers(#{shared_dispatch_ack => {Group, Sender, Ref}}, Msg).

-spec without_group_ack(emqx_types:message()) -> emqx_types:message().
without_group_ack(Msg) ->
    emqx_message:set_headers(#{shared_dispatch_ack => ?NO_ACK}, Msg).

get_group_ack(Msg) ->
    emqx_message:get_header(shared_dispatch_ack, Msg, ?NO_ACK).

%% always add `redispatch_to` header to the message
%% for QOS_0 msgs, redispatch_to is not needed and filtered out in is_redispatch_needed/1
with_redispatch_to(Msg, Group, Topic) ->
    emqx_message:set_headers(#{redispatch_to => ?REDISPATCH_TO(Group, Topic)}, Msg).

%% @hidden Redispatch is needed only for the messages which not QOS_0
is_redispatch_needed(#message{qos = ?QOS_0}) ->
    false;
is_redispatch_needed(#message{headers = #{redispatch_to := ?REDISPATCH_TO(_, _)}}) ->
    true;
is_redispatch_needed(#message{}) ->
    false.

%% @doc Redispatch shared deliveries to other members in the group.
redispatch(Messages0) ->
    Messages = lists:filter(fun is_redispatch_needed/1, Messages0),
    case length(Messages) of
        L when L > 0 ->
            ?SLOG(info, #{
                msg => "redispatching_shared_subscription_message",
                count => L
            }),
            lists:foreach(fun redispatch_shared_message/1, Messages);
        _ ->
            ok
    end.

redispatch_shared_message(#message{} = Msg) ->
    %% As long as it's still a #message{} record in inflight,
    %% we should try to re-dispatch
    ?REDISPATCH_TO(Group, Topic) = get_redispatch_to(Msg),
    %% Note that dispatch is called with self() in failed subs
    %% This is done to avoid dispatching back to caller
    Delivery = #delivery{sender = self(), message = Msg},
    %% Self is terminating, it makes no sense to loop-back the dispatch
    FailedSubs = #{self() => ?SUBSCRIBER_DOWN},
    dispatch(Group, Topic, Delivery, FailedSubs).

%% @hidden Return the `redispatch_to` group-topic in the message header.
%% `false` is returned if the message is not a shared dispatch.
%% or when it's a QoS 0 message.
-spec get_redispatch_to(emqx_types:message()) -> redispatch_to() | false.
get_redispatch_to(Msg) ->
    emqx_message:get_header(redispatch_to, Msg, false).

-spec is_ack_required(emqx_types:message()) -> boolean().
is_ack_required(Msg) ->
    ?NO_ACK =/= get_group_ack(Msg).

%% @doc Negative ack dropped message due to inflight window or message queue being full.
-spec nack_message_dropped(emqx_types:message()) -> boolean().
nack_message_dropped(Msg) ->
    nack_message(Msg, dropped).

%% @doc Negative ack a message when the connection is down.
-spec nack_message_no_connection(emqx_types:message()) -> boolean().
nack_message_no_connection(Msg) ->
    nack_message(Msg, no_connection).

-spec nack_message(emqx_types:message(), dropped | no_connection) -> boolean().
nack_message(Msg, Reason) ->
    case get_group_ack(Msg) of
        ?NO_ACK ->
            false;
        {_Group, Sender, Ref} ->
            Sender ! {Ref, ?NACK(Reason)},
            true
    end.

-spec maybe_ack(emqx_types:message()) -> emqx_types:message().
maybe_ack(Msg) ->
    case get_group_ack(Msg) of
        ?NO_ACK ->
            Msg;
        {_Group, Sender, Ref} ->
            Sender ! {Ref, ?ACK},
            without_group_ack(Msg)
    end.

pick(sticky, ClientId, SourceTopic, Group, Topic, FailedSubs) ->
    Sub0 = erlang:get({shared_sub_sticky, Group, Topic}),
    All = subscribers(Group, Topic, FailedSubs),
    case is_active_sub(Sub0, FailedSubs, All) of
        true ->
            %% the old subscriber is still alive
            %% keep using it for sticky strategy
            {fresh, Sub0};
        false ->
            %% pick the initial subscriber by the configured strategy
            InitialStrategy = initial_sticky_pick(Group),
            FailedSubs1 = FailedSubs#{Sub0 => ?SUBSCRIBER_DOWN},
            Res = do_pick(All, InitialStrategy, ClientId, SourceTopic, Group, Topic, FailedSubs1),
            case Res of
                {_, Sub} ->
                    %% stick to whatever pick result
                    erlang:put({shared_sub_sticky, Group, Topic}, Sub);
                _ ->
                    ok
            end,
            Res
    end;
pick(Strategy, ClientId, SourceTopic, Group, Topic, FailedSubs) ->
    All = subscribers(Group, Topic, FailedSubs),
    do_pick(All, Strategy, ClientId, SourceTopic, Group, Topic, FailedSubs).

subscribers(Group, Topic, FailedSubs) ->
    case get_schema_vsn() of
        v1 -> subscribers_v1(Group, Topic, FailedSubs);
        v2 -> subscribers_v2(Group, Topic, FailedSubs)
    end.

do_pick([], _Strategy, _ClientId, _SourceTopic, _Group, _Topic, _FailedSubs) ->
    false;
do_pick(All, Strategy, ClientId, SourceTopic, Group, Topic, FailedSubs) ->
    case lists:filter(fun(Sub) -> not maps:is_key(Sub, FailedSubs) end, All) of
        [] ->
            %% All offline? pick one anyway
            {retry, pick_subscriber(Group, Topic, Strategy, ClientId, SourceTopic, All)};
        Subs ->
            %% More than one available
            {fresh, pick_subscriber(Group, Topic, Strategy, ClientId, SourceTopic, Subs)}
    end.

pick_subscriber(_Group, _Topic, _Strategy, _ClientId, _SourceTopic, [Sub]) ->
    Sub;
pick_subscriber(Group, Topic, local, ClientId, SourceTopic, Subs) ->
    case lists:filter(fun(Pid) -> erlang:node(Pid) =:= node() end, Subs) of
        [_ | _] = LocalSubs ->
            pick_subscriber(Group, Topic, random, ClientId, SourceTopic, LocalSubs);
        [] ->
            pick_subscriber(Group, Topic, random, ClientId, SourceTopic, Subs)
    end;
pick_subscriber(Group, Topic, Strategy, ClientId, SourceTopic, Subs) ->
    Nth = do_pick_subscriber(Group, Topic, Strategy, ClientId, SourceTopic, length(Subs)),
    lists:nth(Nth, Subs).

do_pick_subscriber(_Group, _Topic, random, _ClientId, _SourceTopic, Count) ->
    rand:uniform(Count);
do_pick_subscriber(_Group, _Topic, hash_clientid, ClientId, _SourceTopic, Count) ->
    1 + erlang:phash2(ClientId) rem Count;
do_pick_subscriber(_Group, _Topic, hash_topic, _ClientId, SourceTopic, Count) ->
    1 + erlang:phash2(SourceTopic) rem Count;
do_pick_subscriber(Group, Topic, round_robin, _ClientId, _SourceTopic, Count) ->
    Rem =
        case erlang:get({shared_sub_round_robin, Group, Topic}) of
            undefined -> rand:uniform(Count) - 1;
            N -> (N + 1) rem Count
        end,
    _ = erlang:put({shared_sub_round_robin, Group, Topic}, Rem),
    Rem + 1;
do_pick_subscriber(Group, Topic, round_robin_per_group, _ClientId, _SourceTopic, Count) ->
    %% reset the counter to 1 if counter > subscriber count to avoid the counter to grow larger
    %% than the current subscriber count.
    %% if no counter for the given group topic exists - due to a configuration change - create a new one starting at 0
    ets:update_counter(?SHARED_SUBS_ROUND_ROBIN_COUNTER, {Group, Topic}, {2, 1, Count, 1}, {
        {Group, Topic}, 0
    }).

%%--------------------------------------------------------------------
%% gen_server callbacks
%%--------------------------------------------------------------------

init([]) ->
    %% Set up tables:
    ok = mria:wait_for_tables([membership_table()]),
    ok = emqx_utils_ets:new(?SHARED_SUBSCRIBER, [protected, bag]),
    ok = emqx_utils_ets:new(?SHARED_SUBS_ROUND_ROBIN_COUNTER, [
        public, set, {write_concurrency, true}
    ]),
    %% Let `emqx_stats` periodically update stats instead of relying on mnesia events:
    ok = emqx_stats:update_interval(?MODULE, fun() -> update_stats(get_schema_vsn()) end),
    {ok, #state{}}.

handle_call({subscribe, Group, Topic, SubPid}, _From, State) ->
    SchemaVsn = get_schema_vsn(),
    handle_subscribe(SchemaVsn, Group, Topic, SubPid),
    update_stats(SchemaVsn),
    {reply, ok, State};
handle_call({unsubscribe, Group, Topic, SubPid}, _From, State) ->
    SchemaVsn = get_schema_vsn(),
    handle_unsubscribe(SchemaVsn, Group, Topic, SubPid),
    update_stats(SchemaVsn),
    {reply, ok, State};
handle_call({purge, Node}, _From, State) ->
    handle_purge_node(Node),
    update_stats(v1),
    {reply, ok, State};
handle_call(Req, _From, State) ->
    ?SLOG(error, #{msg => "unexpected_call", req => Req}),
    {reply, ignored, State}.

handle_cast({unsubscribe, Group, Topic, SubPid}, State) ->
    SchemaVsn = get_schema_vsn(),
    handle_unsubscribe(SchemaVsn, Group, Topic, SubPid),
    update_stats(SchemaVsn),
    {noreply, State};
handle_cast(Msg, State) ->
    ?SLOG(error, #{msg => "unexpected_cast", req => Msg}),
    {noreply, State}.

handle_info(_Info, State) ->
    {noreply, State}.

%%--------------------------------------------------------------------
%% Internal functions
%%--------------------------------------------------------------------

discover_cluster_schema_vsn() ->
    Peers = emqx:running_nodes() -- [node()],
    Replies = emqx_shared_sub_proto_v2:get_membership_schema_vsn(Peers),
    Results = lists:zipwith(fun peer_schema_vsn/2, Peers, Replies),
    ClusterView = maps:groups_from_list(
        fun({_Node, Vsn, _Details}) -> Vsn end,
        fun({Node, _Vsn, Details}) -> {Node, Details} end,
        Results
    ),
    case ClusterView of
        #{timeout := TimedOut} ->
            ?SLOG(warning, #{
                msg => "shared_subscription_schema_discovery_timeout",
                peers => TimedOut
            }),
            discover_cluster_schema_vsn();
        #{} ->
            ClusterView
    end.

peer_schema_vsn(Node, {ok, Version}) when Version =:= v1; Version =:= v2 ->
    {Node, Version, configured};
peer_schema_vsn(Node, {error, {erpc, timeout}}) ->
    {Node, timeout, timeout};
peer_schema_vsn(Node, {error, {exception, badarg, _Stacktrace}}) ->
    %% Peer implements this API and has yet to select its schema.
    {Node, unknown, starting};
peer_schema_vsn(Node, Error) ->
    %% Peer likely does not understand this API.
    {Node, v1, Error}.

validate_cluster_schema_view(#{v1 := V1 = [_ | _], v2 := V2 = [_ | _]} = ClusterView) ->
    Message = io_lib:format(
        """
        Peer nodes have shared subscription storage schema resolved into
        conflicting versions.

        Nodes using V2 schema: ~0p
        Nodes using V1 schema: ~0p

        This node cannot boot before the conflicts are resolved.

        Situation requires manual intervention:
        1. Upgrade all nodes to 6.3.5 or newer.
        2. Stop ALL running nodes, then restart them one by one.
        """,
        [V1, V2]
    ),
    io:format(standard_error, "Error: ~ts", [Message]),
    ?SLOG(critical, #{
        msg => "conflicting_shared_subscription_schemas_in_cluster",
        responses => ClusterView,
        description => Message
    }),
    error(conflicting_shared_subscription_schemas_configured_in_cluster);
validate_cluster_schema_view(#{}) ->
    ok.

warn_outdated_schema_vsn(ClusterView, MriaVersions) ->
    Message = io_lib:format(
        """
        This node is running in compatibility mode with outdated (v1) shared
        subscription storage schema.

        Versions in the cluster: ~0p
        Versions in the Mria schema: ~0p

        Complete upgade to the current (v2) schema, with the following steps:
        1. Upgrade all nodes to 6.3.5 or newer.
        2. Stop ALL running nodes, then restart them one by one.
        """,
        [ClusterView, MriaVersions]
    ),
    io:put_chars(standard_error, Message),
    ?SLOG(warning, #{msg => Message}).

discover_mria_tables() ->
    %% Read the registered tables on a core, including when starting a replicant.
    Ret = mria:transaction('$mria_meta_shard', fun mnesia:all_keys/1, [mria_schema]),
    case Ret of
        {atomic, Tables} ->
            Versions = [V || V <- [v1, v2], lists:member(membership_table(V), Tables)],
            maps:from_keys(Versions, true);
        {aborted, Reason} ->
            ?SLOG(info, #{
                msg =>
                    "Waiting for core node to get decision which"
                    " shared subscription schema to use",
                reason => Reason
            }),
            timer:sleep(5_000),
            discover_mria_tables()
    end.

%%--------------------------------------------------------------------

send(Pid, Topic, Msg) ->
    Node = node(Pid),
    _ =
        case Node =:= node() of
            true ->
                Pid ! Msg;
            false ->
                emqx_shared_sub_proto_v2:send(Node, Pid, Topic, Msg)
        end,
    ok.

record(v2, Group, Topic, SubPid) ->
    #?SHARED_SUBSCRIPTION_V2{group = Group, topic = Topic, subpid = SubPid, owner = node(SubPid)};
record(v1, Group, Topic, SubPid) ->
    #?SHARED_SUBSCRIPTION_V1{group = Group, topic = Topic, subpid = SubPid}.

subscribers_v1(Group, Topic, FailedSubs) ->
    %% The legacy table can retain unreachable members until a core purges them.
    Unreachable = emqx_router_helper:unreachable_nodes(),
    [
        Pid
     || Pid <- subscribers_v1(Group, Topic),
        maps:get(Pid, FailedSubs, false) =/= ?SUBSCRIBER_DOWN,
        not lists:member(node(Pid), Unreachable)
    ].

subscribers_v1(Group, Topic) ->
    Pattern = #?SHARED_SUBSCRIPTION_V1{group = Group, topic = Topic, subpid = '$1'},
    ets:select(?SHARED_SUBSCRIPTION_V1, [{Pattern, [], ['$1']}]).

subscribers_v2(Group, Topic, FailedSubs) ->
    %% Mria removes unreachable owners from the merge table.
    [
        Pid
     || Pid <- subscribers_v2(Group, Topic),
        maps:get(Pid, FailedSubs, false) =/= ?SUBSCRIBER_DOWN
    ].

subscribers_v2(Group, Topic) ->
    Pattern = #?SHARED_SUBSCRIPTION_V2{group = Group, topic = Topic, subpid = '$1', owner = '_'},
    ets:select(?SHARED_SUBSCRIPTION_V2, [{Pattern, [], ['$1']}]).

handle_subscribe(SchemaVsn, Group, Topic, SubPid) ->
    mria:dirty_write(record(SchemaVsn, Group, Topic, SubPid)),
    case ets:member(?SHARED_SUBSCRIBER, {Group, Topic}) of
        true ->
            ok;
        false ->
            ok = emqx_router:do_add_route(Topic, {Group, node()}),
            emqx_external_broker:add_shared_route(Topic, Group)
    end,
    maybe_insert_round_robin_count({Group, Topic}),
    ets:insert(?SHARED_SUBSCRIBER, {{Group, Topic}, SubPid}).

maybe_insert_round_robin_count({Group, _Topic} = GroupTopic) ->
    strategy(Group) =:= round_robin_per_group andalso
        ets:insert(?SHARED_SUBS_ROUND_ROBIN_COUNTER, {GroupTopic, 0}).

maybe_delete_round_robin_count({Group, _Topic} = GroupTopic) ->
    strategy(Group) =:= round_robin_per_group andalso
        ets:delete(?SHARED_SUBS_ROUND_ROBIN_COUNTER, GroupTopic).

handle_unsubscribe(SchemaVsn, Group, Topic, SubPid) ->
    GroupTopic = {Group, Topic},
    mria:dirty_delete_object(record(SchemaVsn, Group, Topic, SubPid)),
    true = ets:delete_object(?SHARED_SUBSCRIBER, {GroupTopic, SubPid}),
    if_no_more_subscribers(GroupTopic, fun() ->
        maybe_delete_round_robin_count(GroupTopic),
        delete_route(Group, Topic)
    end).

if_no_more_subscribers(GroupTopic, Fn) ->
    case ets:member(?SHARED_SUBSCRIBER, GroupTopic) of
        true -> ok;
        false -> Fn()
    end,
    ok.

handle_purge_node(Node) ->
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

update_stats(SchemaVsn) ->
    emqx_stats:setstat(
        'subscriptions.shared.count',
        'subscriptions.shared.max',
        ets:info(membership_table(SchemaVsn), size)
    ).

%% Return 'true' if the subscriber process is alive AND not in the failed list
is_active_sub(Pid, FailedSubs, All) ->
    lists:member(Pid, All) andalso
        (not maps:is_key(Pid, FailedSubs)) andalso
        is_alive_sub(Pid).

%% erlang:is_process_alive/1 does not work with remote pid.
is_alive_sub(Pid) when node(Pid) == node() ->
    %% The race is when the pid is actually down cleanup_down is not evaluated yet.
    erlang:is_process_alive(Pid);
is_alive_sub(Pid) ->
    %% When process is not local, the best guess is it's alive.
    emqx_router_helper:is_routable(node(Pid)).

delete_route(Group, Topic) ->
    delete_route(Group, Topic, node()).

delete_route(Group, Topic, Node) ->
    ok = emqx_router:do_delete_route(Topic, {Group, Node}),
    _ = emqx_external_broker:delete_shared_route(Topic, Group),
    ok.

get_default_shared_subscription_strategy() ->
    emqx:get_config([mqtt, shared_subscription_strategy]).

get_default_shared_subscription_initial_sticky_pick() ->
    emqx:get_config([mqtt, shared_subscription_initial_sticky_pick]).
