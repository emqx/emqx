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
    child_specs/0,
    start_link/0
]).

-export([
    subscribe/3,
    unsubscribe/3,
    unsubscribe_down/3,
    list_subscribers/2,
    list_local_subscribers/2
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
-export([
    strategy/1,
    initial_sticky_pick/1,
    delivery/3
]).

%% for testing
-ifdef(TEST).
-export([
    create_tables/1,
    membership_table/0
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

%% Schema-specific membership operations.
-type local_state() :: emqx_shared_sub_v1:local_state() | emqx_shared_sub_v2:local_state().

-callback child_specs() ->
    [supervisor:child_spec()].
-callback create_tables() ->
    [mria:table()].
-callback init_local() ->
    local_state().

-callback subscribe(emqx_types:group(), emqx_types:topic(), pid(), local_state()) ->
    {_FirstLocal :: boolean(), local_state()}.
-callback unsubscribe(emqx_types:group(), emqx_types:topic(), pid(), local_state()) ->
    {_LastLocal :: boolean(), local_state()}.

-callback list_subscribers(emqx_types:group(), emqx_types:topic()) ->
    {ok, [pid()]} | {partial, [pid()], term()}.
-callback list_local_subscribers(emqx_types:group(), emqx_types:topic()) ->
    [pid()].
-callback subscription_count() ->
    non_neg_integer().

-callback dispatch(
    strategy(),
    emqx_types:group(),
    emqx_types:topic(),
    emqx_types:message(),
    _Exclude :: pid() | undefined
) ->
    emqx_types:deliver_result().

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

-spec child_specs() -> [supervisor:child_spec()].
child_specs() ->
    Mod = get_impl_mod(get_schema_vsn()),
    Mod:child_specs().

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
Return subscriber PIDs for this group-topic on the local node.
""".
-spec list_local_subscribers(emqx_types:group(), emqx_types:topic()) -> [pid()].
list_local_subscribers(Group, Topic) ->
    Mod = get_impl_mod(get_schema_vsn()),
    Mod:list_local_subscribers(Group, Topic).

-doc """
Return subscriber PIDs for this group-topic across the cluster.
If listing is incomplete, return `{partial, Pids, Details}` with the available PIDs
and implementation-specific details.
Successful enumeration does not imply a consistent snapshot. Can be expensive even
for small groups: avoid calling it where performance matters.
""".
-spec list_subscribers(emqx_types:group(), emqx_types:topic()) ->
    {ok, [pid()]} | {partial, [pid()], term()}.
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
    dispatch(Group, Topic, Msg, undefined).

-spec dispatch(emqx_types:group(), emqx_types:topic(), emqx_types:message(), pid() | undefined) ->
    emqx_types:deliver_result().
dispatch(Group, Topic, Msg, Exclude) ->
    Mod = get_impl_mod(get_schema_vsn()),
    Mod:dispatch(strategy(Group), Group, Topic, Msg, Exclude).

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
-spec delivery(emqx_types:group(), emqx_types:topic(), emqx_types:message()) ->
    emqx_types:deliver().
delivery(Group, Topic, Msg) ->
    #deliver{
        topic = Topic,
        message = emqx_message:set_headers(#{redispatch_to => ?REDISPATCH_TO(Group, Topic)}, Msg)
    }.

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
    %% delivery/3 restores the header after subscriber selection.
    Raw = emqx_message:remove_header(redispatch_to, Msg),
    %% Exclude the terminating session from its own redispatch.
    dispatch(Group, Topic, Raw, self()).

%% Return the shared subscription group and topic filter
%% from the `redispatch_to` header, or `false` if absent.
-spec get_redispatch_to(emqx_types:message()) -> redispatch_to() | false.
get_redispatch_to(Msg) ->
    emqx_message:get_header(redispatch_to, Msg, false).

%%--------------------------------------------------------------------
%% gen_server callbacks
%%--------------------------------------------------------------------

init([]) ->
    %% Set up tables:
    Mod = get_impl_mod(get_schema_vsn()),
    LocalState = Mod:init_local(),
    %% Let `emqx_stats` periodically update stats instead of relying on mnesia events:
    ok = emqx_stats:update_interval(?MODULE, fun() -> update_stats(Mod) end),
    {ok, LocalState}.

handle_call({subscribe, Group, Topic, SubPid}, _From, State) ->
    {reply, ok, handle_subscribe(Group, Topic, SubPid, State)};
handle_call({unsubscribe, Group, Topic, SubPid}, _From, State) ->
    {reply, ok, handle_unsubscribe(Group, Topic, SubPid, State)};
handle_call({purge, Node}, _From, State) ->
    emqx_shared_sub_v1:purge_node(Node),
    update_stats(emqx_shared_sub_v1),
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
        [V2, V1]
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

handle_subscribe(Group, Topic, Pid, Local) ->
    Mod = get_impl_mod(get_schema_vsn()),
    {First, NewLocal} = Mod:subscribe(Group, Topic, Pid, Local),
    First andalso add_route(Group, Topic),
    update_stats(Mod),
    NewLocal.

handle_unsubscribe(Group, Topic, Pid, Local) ->
    Mod = get_impl_mod(get_schema_vsn()),
    {Last, NewLocal} = Mod:unsubscribe(Group, Topic, Pid, Local),
    Last andalso delete_route(Group, Topic),
    update_stats(Mod),
    NewLocal.

add_route(Group, Topic) ->
    ok = emqx_router:do_add_route(Topic, {Group, node()}),
    emqx_external_broker:add_shared_route(Topic, Group).

update_stats(Mod) ->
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
