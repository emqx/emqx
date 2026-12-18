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
    unsubscribe/3,
    unsubscribe_down/3,
    list_subscribers/2
]).

-export([
    dispatch/3,
    dispatch/4,
    redispatch/1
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

%% Used by the membership implementations
-export([strategy/1]).

%% for testing
-ifdef(TEST).
-export([
    create_tables/1,
    membership_table/0,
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

-export_type([selection/0]).

%% Schema-specific membership operations.
-type local_state() :: emqx_shared_sub_v1:local_state() | emqx_shared_sub_v2:local_state().

-callback create_tables() ->
    [mria:table()].
-callback init_local() ->
    local_state().

-callback subscribe(emqx_types:group(), emqx_types:topic(), pid(), local_state()) ->
    {_FirstLocal :: boolean(), local_state()}.
-callback unsubscribe(emqx_types:group(), emqx_types:topic(), pid(), local_state()) ->
    {_LastLocal :: boolean(), local_state()}.

-callback list_subscribers(emqx_types:group(), emqx_types:topic()) ->
    [pid()].
-callback subscription_count() ->
    non_neg_integer().

-type selection() ::
    random
    | local
    | {hash, term()}
    | round_robin
    | round_robin_per_group.

-type member() :: emqx_shared_sub_v1:member() | emqx_shared_sub_v2:member().

-callback member_pick(selection(), emqx_types:group(), emqx_types:topic(), [pid()]) ->
    member() | false.
-callback member_validate(emqx_types:group(), emqx_types:topic(), member()) ->
    boolean().
-callback member_pidof(member()) ->
    pid().

-define(SERVER, ?MODULE).

-type redispatch_to() :: ?REDISPATCH_TO(emqx_types:group(), emqx_types:topic()).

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
    create_tables(get_schema_vsn()).

-ifdef(TEST).
membership_table() ->
    membership_table(get_schema_vsn()).
-endif.

membership_table(v1) ->
    ?SHARED_SUBSCRIPTION_V1;
membership_table(v2) ->
    ?SHARED_SUBSCRIPTION_V2.

create_tables(SchemaVsn) ->
    Mod = get_impl_mod(SchemaVsn),
    Mod:create_tables().

get_impl_mod(v1) ->
    emqx_shared_sub_v1;
get_impl_mod(v2) ->
    emqx_shared_sub_v2.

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
-spec list_subscribers(emqx_types:group(), emqx_types:topic()) -> [pid()].
list_subscribers(Group, Topic) ->
    Mod = get_impl_mod(get_schema_vsn()),
    Mod:list_subscribers(Group, Topic).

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
        v1 -> emqx_shared_sub_v1:orphan_nodes(Exclude);
        v2 -> []
    end.

-doc """
Return whether the node has shared memberships that require explicit cleanup.
""".
-spec needs_purge(node()) -> boolean().
needs_purge(Node) ->
    case get_schema_vsn() of
        v1 -> emqx_shared_sub_v1:needs_purge(Node);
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

-spec dispatch(emqx_types:group(), emqx_types:topic(), emqx_types:delivery()) ->
    emqx_types:deliver_result().
dispatch(Group, Topic, #delivery{message = Msg}) ->
    dispatch(Group, Topic, Msg, []).

-spec dispatch(emqx_types:group(), emqx_types:topic(), emqx_types:message(), [pid()]) ->
    emqx_types:deliver_result().
dispatch(Group, Topic, Msg, Excludes) when is_list(Excludes) ->
    case pick(strategy(Group), Msg, Group, Topic, Excludes) of
        false ->
            {error, no_subscribers};
        Member ->
            SubPid = member_pidof(Member),
            ok = send(SubPid, Topic, #deliver{
                topic = Topic,
                message = with_redispatch_to(Msg, Group, Topic)
            }),
            {ok, 1}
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

-spec do_dispatch_with_ack(pid(), emqx_types:group(), emqx_types:topic(), emqx_types:message()) ->
    ok | {error, _}.
do_dispatch_with_ack(_SubPid, _Group, _Topic, _Msg) ->
    {error, unsupported}.

%% The session needs the group and topic filter to look up shared
%% subscription options for all QoS levels, including QoS 0.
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
    %% Exclude the terminating session from its own redispatch.
    dispatch(Group, Topic, Msg, [self()]).

%% Return the shared subscription group and topic filter
%% from the `redispatch_to` header, or `false` if absent.
-spec get_redispatch_to(emqx_types:message()) -> redispatch_to() | false.
get_redispatch_to(Msg) ->
    emqx_message:get_header(redispatch_to, Msg, false).

-spec pick(strategy(), emqx_types:message(), emqx_types:group(), emqx_types:topic(), [pid()]) ->
    member() | false.
pick(sticky, Msg, Group, Topic, Excludes) ->
    Key = {shared_sub_sticky, Group, Topic},
    case erlang:get(Key) of
        Stick when Stick =/= undefined ->
            Pid = member_pidof(Stick),
            Alive = is_alive_sub(Pid),
            case
                Alive andalso
                    not lists:member(Pid, Excludes) andalso
                    member_validate(Group, Topic, Stick)
            of
                true ->
                    Stick;
                false ->
                    %% NOTE
                    %% Dead subscriber can still be present until `unsubscribe_down`.
                    erlang:erase(Key),
                    pick(sticky, Msg, Group, Topic, [Pid || not Alive] ++ Excludes)
            end;
        undefined ->
            Pick = pick(initial_sticky_pick(Group), Msg, Group, Topic, Excludes),
            case Pick of
                M when M =/= false ->
                    erlang:put(Key, Pick),
                    Pick;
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

member_pick(Selection, Group, Topic, Excludes) ->
    Mod = get_impl_mod(get_schema_vsn()),
    Mod:member_pick(Selection, Group, Topic, Excludes).

member_validate(Group, Topic, Member) ->
    Mod = get_impl_mod(get_schema_vsn()),
    Mod:member_validate(Group, Topic, Member).

member_pidof(Member) ->
    Mod = get_impl_mod(get_schema_vsn()),
    Mod:member_pidof(Member).

%%--------------------------------------------------------------------
%% gen_server callbacks
%%--------------------------------------------------------------------

init([]) ->
    %% Set up tables:
    Schema = get_schema_vsn(),
    Mod = get_impl_mod(Schema),
    LocalState = Mod:init_local(),
    %% Let `emqx_stats` periodically update stats instead of relying on mnesia events:
    ok = emqx_stats:update_interval(?MODULE, fun() -> update_stats(Schema) end),
    {ok, LocalState}.

handle_call({subscribe, Group, Topic, SubPid}, _From, State) ->
    {reply, ok, handle_subscribe(Group, Topic, SubPid, State)};
handle_call({unsubscribe, Group, Topic, SubPid}, _From, State) ->
    {reply, ok, handle_unsubscribe(Group, Topic, SubPid, State)};
handle_call({purge, Node}, _From, State) ->
    emqx_shared_sub_v1:purge_node(Node),
    update_stats(v1),
    {reply, ok, State};
handle_call(Req, _From, State) ->
    ?SLOG(error, #{msg => "unexpected_call", req => Req}),
    {reply, ignored, State}.

handle_cast({unsubscribe, Group, Topic, SubPid}, State) ->
    {noreply, handle_unsubscribe(Group, Topic, SubPid, State)};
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

handle_subscribe(Group, Topic, Pid, Local) ->
    Schema = get_schema_vsn(),
    Mod = get_impl_mod(Schema),
    {First, NewLocal} = Mod:subscribe(Group, Topic, Pid, Local),
    First andalso add_route(Group, Topic),
    update_stats(Schema),
    NewLocal.

handle_unsubscribe(Group, Topic, Pid, Local) ->
    Schema = get_schema_vsn(),
    Mod = get_impl_mod(Schema),
    {Last, NewLocal} = Mod:unsubscribe(Group, Topic, Pid, Local),
    Last andalso delete_route(Group, Topic),
    update_stats(Schema),
    NewLocal.

add_route(Group, Topic) ->
    ok = emqx_router:do_add_route(Topic, {Group, node()}),
    emqx_external_broker:add_shared_route(Topic, Group).

update_stats(SchemaVsn) ->
    Mod = get_impl_mod(SchemaVsn),
    emqx_stats:setstat(
        'subscriptions.shared.count',
        'subscriptions.shared.max',
        Mod:subscription_count()
    ).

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
