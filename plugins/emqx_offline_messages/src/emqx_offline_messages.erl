%%--------------------------------------------------------------------
%% Copyright (c) 2025-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_offline_messages).

-include("emqx_offline_messages.hrl").
-include("emqx_omp.hrl").
-include_lib("emqx/include/logger.hrl").

-behaviour(gen_server).

%% API
-export([
    current_config/0,
    need_handle_persistence/0,
    need_direct_delivery/2,
    start_link/0,
    child_spec/0,
    validate_backends/1,
    health_check/1
]).

%% Plugin callbacks
-export([
    on_config_changed/2,
    on_health_check/0
]).

%% gen_server callbacks
-export([
    init/1,
    handle_call/3,
    handle_cast/2,
    handle_info/2,
    terminate/2
]).

-define(SERVER, ?MODULE).
-define(TIMEOUT, 15000).
-define(HEALTH_CHECK_TIMEOUT, 5000).

%%--------------------------------------------------------------------
%% Events
%%--------------------------------------------------------------------

-record(state, {}).

-record(on_config_changed, {
    old_conf :: map(),
    new_conf :: map()
}).

-record(on_health_check, {}).

%%--------------------------------------------------------------------
%% API
%%--------------------------------------------------------------------

-spec start_link() -> {ok, pid()} | {error, term()}.
start_link() ->
    gen_server:start_link({local, ?SERVER}, ?MODULE, [], []).

-spec child_spec() -> supervisor:child_spec().
child_spec() ->
    #{
        id => ?SERVER,
        start => {?MODULE, start_link, []},
        type => worker,
        modules => [?MODULE],
        restart => permanent,
        shutdown => ?TIMEOUT
    }.

-doc "Return the plugin configuration of the running plugin version.".
-spec current_config() -> map().
current_config() ->
    emqx_plugins:get_config(name_vsn(), #{}).

-doc "Check whether the plugin should manage subscriptions and replay for this channel.".
-spec need_handle_persistence() -> boolean().
need_handle_persistence() ->
    %% Deliberately ignore sessions opened before the plugin started until they reconnect.
    get(?SESSION_IMPL_PD_KEY) =:= emqx_session_mem.

-doc """
Check whether a live batch should go directly to the session.
Ask the session for its implementation when it was opened before the plugin hooks.
""".
-spec need_direct_delivery(emqx_types:topic(), fun((impl) -> module())) -> boolean().
need_direct_delivery(Filter, SessionInfoFn) ->
    Impl =
        case get(?SESSION_IMPL_PD_KEY) of
            undefined -> SessionInfoFn(impl);
            Recorded -> Recorded
        end,
    %% Durable sessions register only QoS 0 subscriptions with the direct router.
    case Impl of
        emqx_session_mem -> emqx_topic:wildcard(Filter);
        emqx_persistent_session_ds -> true;
        _ -> false
    end.

-doc "Reject intersecting topic filters before changing any storage runtime.".
-spec validate_backends(map()) -> ok | {error, term()}.
validate_backends(Config) ->
    Enabled = [
        {Id, maps:get(<<"topics">>, Raw, [])}
     || Id <- [<<"postgresql">>, <<"mysql">>, <<"redis">>],
        #{Id := #{<<"enable">> := true} = Raw} <- [Config]
    ],
    Overlaps = [
        {Left, Right, A, B}
     || {Left, FiltersA} <- Enabled,
        {Right, FiltersB} <- Enabled,
        Left < Right,
        A <- FiltersA,
        B <- FiltersB,
        emqx_topic:intersection(A, B) =/= false
    ],
    case Overlaps of
        [] -> ok;
        _ -> {error, {overlapping_backend_topics, Overlaps}}
    end.

-doc "Check the backends in parallel. Each check fails after `HEALTH_CHECK_TIMEOUT`.".
-spec health_check(map()) -> ok | {error, binary()}.
health_check(Config) ->
    Checks = [
        {<<"mysql">>, fun(Conf) -> emqx_omp:on_health_check(mysql, Conf) end},
        {<<"redis">>, fun(Conf) -> emqx_omp:on_health_check(redis, Conf) end},
        {<<"postgresql">>, fun(Conf) -> emqx_omp:on_health_check(postgresql, Conf) end}
    ],
    Statuses = emqx_utils:pmap(
        fun({Id, Check}) ->
            Conf = maps:get(Id, Config, #{<<"enable">> => false}),
            try
                emqx_utils:nolink_apply(fun() -> Check(Conf) end, ?HEALTH_CHECK_TIMEOUT)
            catch
                exit:timeout -> {error, <<Id/binary, " health check timed out">>}
            end
        end,
        Checks,
        infinity
    ),
    Errors = lists:append([status_to_error_list(Status) || Status <- Statuses]),
    case Errors of
        [] ->
            ok;
        Errors ->
            {error, iolist_to_binary(lists:join(",", Errors))}
    end.

%%--------------------------------------------------------------------
%% EMQX Plugin callbacks
%%--------------------------------------------------------------------

-doc "Apply a changed plugin configuration. Return `ok` when the plugin is not running.".
-spec on_config_changed(map(), map()) -> ok | {error, term()}.
on_config_changed(OldConf, NewConf) ->
    try
        gen_server:call(
            ?SERVER, #on_config_changed{old_conf = OldConf, new_conf = NewConf}, ?TIMEOUT
        )
    catch
        exit:{noproc, _} ->
            ok
    end.

-doc "Check the health of all enabled backends.".
-spec on_health_check() -> ok | {error, term()}.
on_health_check() ->
    try
        gen_server:call(?SERVER, #on_health_check{}, ?TIMEOUT)
    catch
        exit:{noproc, _} ->
            {error, <<"Plugin is not running">>}
    end.

%%--------------------------------------------------------------------
%% gen_server callbacks
%%--------------------------------------------------------------------

init([]) ->
    erlang:process_flag(trap_exit, true),
    ok = handle_on_config_changed(#{}, current_config()),
    {ok, #state{}}.

handle_call(#on_config_changed{old_conf = OldConf, new_conf = NewConf}, _From, State) ->
    {reply, handle_on_config_changed(OldConf, NewConf), State};
handle_call(#on_health_check{}, _From, State) ->
    {reply, handle_on_health_check(), State};
handle_call(Request, From, State) ->
    ?SLOG(error, #{
        msg => "offline_messages_unexpected_call", request => Request, from => From
    }),
    {reply, {error, unexpected_call}, State}.

handle_cast(Request, State) ->
    ?SLOG(error, #{
        msg => "offline_messages_unexpected_cast", request => Request
    }),
    {noreply, State}.

handle_info(Info, State) ->
    ?SLOG(error, #{
        msg => "offline_messages_unexpected_info", info => Info
    }),
    {noreply, State}.

terminate(_Reason, _State) ->
    ok = handle_on_config_changed(current_config(), #{}),
    ok.

%%--------------------------------------------------------------------
%% Private
%%--------------------------------------------------------------------

-spec handle_on_config_changed(map(), map()) -> ok | {error, term()}.
handle_on_config_changed(OldConf, NewConf) ->
    case validate_backends(NewConf) of
        ok -> apply_config_changed(OldConf, NewConf);
        {error, _} = Error -> Error
    end.

apply_config_changed(OldConf, NewConf) ->
    ?SLOG(info, #{
        msg => "offline_messages_config_changed", old_conf => OldConf, new_conf => NewConf
    }),
    DefaultConf = #{<<"enable">> => false},
    Changes = [
        #config_change{
            id = Id,
            module = Module,
            old = maps:get(atom_to_binary(Id), OldConf, DefaultConf),
            new = maps:get(atom_to_binary(Id), NewConf, DefaultConf)
        }
     || {Id, Module} <- [
            {mysql, emqx_omp_mysql_config},
            {postgresql, emqx_omp_pg_config},
            {redis, emqx_omp_redis_config}
        ]
    ],
    emqx_omp:apply_changes(Changes).

handle_on_health_check() ->
    health_check(current_config()).

status_to_error_list(ok) -> [];
status_to_error_list({error, Error}) -> [Error].

name_vsn() ->
    {ok, Vsn} = application:get_key(?PLUGIN_NAME, vsn),
    iolist_to_binary([atom_to_binary(?PLUGIN_NAME), <<"-">>, Vsn]).

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").

%% Only in-memory sessions need plugin persistence.
need_handle_persistence_test() ->
    ClientInfo = #{clientid => <<"session">>, protocol => mqtt},
    ?assertNot(need_handle_persistence()),
    ok = emqx_omp:on_session(ClientInfo, #{impl => emqx_session_mem}),
    ?assert(need_handle_persistence()),
    ok = emqx_omp:on_session(ClientInfo, #{impl => emqx_persistent_session_ds}),
    ?assertNot(need_handle_persistence()),
    erase(?SESSION_IMPL_PD_KEY),
    ok.

%% Live delivery asks the session for its implementation only when none was recorded.
need_direct_delivery_test() ->
    ClientInfo = #{clientid => <<"session">>, protocol => mqtt},
    Mem = fun(impl) -> emqx_session_mem end,
    DS = fun(impl) -> emqx_persistent_session_ds end,
    %% Sessions opened before the plugin hooks.
    ?assert(need_direct_delivery(<<"offline/#">>, Mem)),
    ?assertNot(need_direct_delivery(<<"offline/1">>, Mem)),
    ?assert(need_direct_delivery(<<"offline/1">>, DS)),
    %% The recorded implementation takes precedence.
    ok = emqx_omp:on_session(ClientInfo, #{impl => emqx_session_mem}),
    ?assertNot(need_direct_delivery(<<"offline/1">>, DS)),
    erase(?SESSION_IMPL_PD_KEY),
    ok.

main_callbacks_handle_stopped_server_test() ->
    ?assertEqual(ok, on_config_changed(#{}, #{})),
    ?assertEqual({error, <<"Plugin is not running">>}, on_health_check()).

-endif.
