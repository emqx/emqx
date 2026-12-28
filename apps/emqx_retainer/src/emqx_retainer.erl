%%--------------------------------------------------------------------
%% Copyright (c) 2020-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_retainer).

-behaviour(gen_server).

%% Backend size/1 calls do not call erlang:size/1.
-elvis([{elvis_style, no_common_caveats_call, disable}]).

-include("emqx_retainer.hrl").
-include_lib("emqx/include/logger.hrl").
-include_lib("emqx/include/emqx_mqtt.hrl").
-include_lib("emqx/include/emqx_hooks.hrl").
-include_lib("snabbkaffe/include/snabbkaffe.hrl").

-export([start_link/0]).

-export([
    get_expiry_time/1,
    clean/0,
    delete/1,
    read_message/1,
    page_read/3,
    page_read/4,
    match_messages/3,
    store_retained/1,
    retained_count/0,
    cached_retained_count/0,
    put_cached_retained_count/1,
    is_enabled/0,
    is_started/0,
    batch_read_number/0
]).

%% Hooks
-export([
    on_message_publish/1,
    on_message_retained_cleanup/1,
    pre_config_update/3,
    post_config_update/5
]).

%% Internal APIs
-export([
    update_config/1,
    stats_fun/0,
    backend_module/0,
    backend_module/1,
    backend_state/1,
    context/0,
    with_backend/1,
    with_backend/2
]).

%% gen_server callbacks
-export([
    init/1,
    handle_call/3,
    handle_cast/2,
    handle_info/2,
    terminate/2
]).

-export_type([
    deadline/0,
    cursor/0,
    context/0,
    index_incarnation/0,
    backend_state/0,
    match_opts/0,
    match_result/1,
    read_cost/0
]).

%% exported for `emqx_telemetry'
-export([get_basic_usage_info/0]).

-type state() :: #{
    is_started := boolean(),
    clear_timer := undefined | reference(),
    size_timer := undefined | reference()
}.

-type backend_state() :: term().

-type context() ::
    #{
        module := module(),
        state := backend_state()
    }
    | undefined.

-type topic() :: emqx_types:topic().
-type message() :: emqx_types:message().
-type deadline() :: emqx_utils_calendar:epoch_millisecond().
-type cursor() :: undefined | term().
-type has_next() :: boolean().
-type index_incarnation() :: integer().
%% `tokens': the topic filter split into words, so that the backend need not split it again.
-type match_opts() :: #{
    batch_read_number => pos_integer() | all_remaining,
    tokens => emqx_types:words()
}.
-type read_cost() :: non_neg_integer().
-type match_result(Cursor) :: {ok, [message()], Cursor, read_cost()}.

-define(CONTEXT_KEY, {?MODULE, context}).
-define(BATCH_READ_NUM_PD_KEY, {?MODULE, batch_read_num}).
-define(SIZE_CACHE_KEY, {?MODULE, size_cache}).
-define(SIZE_REFRESH_INTERVAL, 1000).

-callback create(hocon:config()) -> backend_state().
-callback update(backend_state(), hocon:config()) -> ok | need_recreate.
-callback close(backend_state()) -> ok.
-callback delete_message(backend_state(), topic()) -> ok.
-callback store_retained(backend_state(), message()) -> ok.
-callback page_read(
    backend_state(),
    emqx_maybe:t(topic()),
    deadline(),
    non_neg_integer(),
    non_neg_integer()
) ->
    {ok, has_next(), list(message())}.
-callback read_message(backend_state(), topic()) -> {ok, list(message())}.
-callback match_messages(backend_state(), topic(), cursor(), match_opts()) ->
    match_result(cursor()).
-callback clean(backend_state()) -> ok.
-callback size(backend_state()) -> non_neg_integer().
-callback current_index_incarnation(backend_state()) -> index_incarnation().

%%------------------------------------------------------------------------------
%% Hook API
%%------------------------------------------------------------------------------

%% A retained publish with a zero Message Expiry Interval deletes any
%% retained message for its (possibly rewritten) topic and stops the
%% hook chain. This clause must come before the empty-payload clause
%% below, so an empty expired publish is also stopped here instead of
%% continuing the chain. `emqx_broker:publish2/2' drops the message
%% itself as expired without dispatching it, and normally reaches this
%% code through the dedicated `message.retained_cleanup' hook rather
%% than `message.publish'.
on_message_publish(
    Msg = #message{
        flags = #{retain := true},
        headers = #{properties := #{'Message-Expiry-Interval' := 0}}
    }
) ->
    on_message_retained_cleanup(Msg);
%% RETAIN flag set to 1 and payload containing zero bytes
on_message_publish(
    Msg = #message{
        flags = #{retain := true},
        topic = Topic,
        payload = <<>>
    }
) ->
    emqx_retainer_publisher:delete_message(Topic),
    case get_stop_publish_clear_msg() of
        true ->
            {ok, emqx_message:set_header(allow_publish, false, Msg)};
        _ ->
            {ok, Msg}
    end;
on_message_publish(Msg = #message{flags = #{retain := true}}) ->
    Msg1 = emqx_message:set_header(retained, true, Msg),
    emqx_retainer_publisher:store_retained(Msg1),
    {ok, Msg};
on_message_publish(Msg) ->
    {ok, Msg}.

%% Dedicated retained cleanup for a publish that expired on receipt:
%% delete the retained message for its (possibly rewritten) topic and
%% stop the cleanup chain. Nothing is stored.
on_message_retained_cleanup(Msg = #message{flags = #{retain := true}, topic = Topic}) ->
    ok = emqx_retainer_publisher:delete_message(Topic),
    {stop, emqx_message:set_header(allow_publish, false, Msg)};
on_message_retained_cleanup(Msg) ->
    {ok, Msg}.

%%------------------------------------------------------------------------------
%% Config API
%%------------------------------------------------------------------------------

pre_config_update([retainer], Update, OldConf) when is_map(Update), is_map(OldConf) ->
    %% Normalize before merging so a legacy-only request can still update a
    %% previously configured canonical value.
    {ok,
        maps:merge(
            emqx_retainer_schema:normalize_delivery_rate(OldConf),
            emqx_retainer_schema:normalize_delivery_rate(Update)
        )};
pre_config_update([retainer], Update, _OldConf) ->
    {ok, Update}.

post_config_update([retainer], _UpdateReq, NewConf, OldConf, _AppEnvs) ->
    ok = call({update_config, NewConf, OldConf}).

%%------------------------------------------------------------------------------
%% APIs
%%------------------------------------------------------------------------------

%% @doc Start the retainer
-spec start_link() -> emqx_types:startlink_ret().
start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-spec get_expiry_time(message()) -> non_neg_integer().
get_expiry_time(#message{headers = #{properties := #{'Message-Expiry-Interval' := 0}}}) ->
    0;
get_expiry_time(#message{
    headers = #{properties := #{'Message-Expiry-Interval' := Interval}},
    timestamp = Ts
}) ->
    Ts + Interval * 1000;
get_expiry_time(#message{timestamp = Ts}) ->
    Interval = emqx_conf:get([retainer, msg_expiry_interval]),
    case Interval of
        0 -> 0;
        _ -> Ts + Interval
    end.

-spec update_config(hocon:config()) -> {ok, _} | {error, _}.
update_config(Conf) ->
    emqx_conf:update([retainer], Conf, #{override_to => cluster}).

-spec clean() -> ok.
clean() ->
    with_backend(fun(Mod, BackendState) -> Mod:clean(BackendState) end).

-spec delete(topic()) -> ok.
delete(Topic) ->
    with_backend(fun(Mod, BackendState) -> Mod:delete_message(BackendState, Topic) end).

-spec retained_count() -> non_neg_integer().
retained_count() ->
    with_backend(fun(Mod, BackendState) -> Mod:size(BackendState) end, 0).

-doc """
Return the retained message count that was saved last. This call does not read the
backend.

When the backend is the built-in database and `max_retained_messages` is above 0, the
retainer process saves the size of the message table when it starts. After each save it
starts a 1-second timer for the next one. When the process is busy, the next save
comes later. `emqx_retainer_publisher` also saves the size each time it reads it.
""".
-spec cached_retained_count() -> non_neg_integer().
cached_retained_count() ->
    atomics:get(size_cache(), 1).

-doc "Save a retained message count that the caller read from the backend.".
-spec put_cached_retained_count(non_neg_integer()) -> ok.
put_cached_retained_count(Count) ->
    atomics:put(size_cache(), 1, Count).

-spec read_message(topic()) -> {ok, list(message())}.
read_message(Topic) ->
    with_backend(
        fun(Mod, BackendState) -> Mod:read_message(BackendState, Topic) end,
        {ok, []}
    ).

-spec page_read(emqx_maybe:t(topic()), non_neg_integer(), non_neg_integer()) ->
    {ok, has_next(), list(message())}.
page_read(Topic, Page, Limit) ->
    page_read(Topic, erlang:system_time(millisecond), Page, Limit).

-spec page_read(emqx_maybe:t(topic()), deadline(), non_neg_integer(), non_neg_integer()) ->
    {ok, has_next(), list(message())}.
page_read(Topic, Deadline, Page, Limit) ->
    with_backend(
        fun(Mod, BackendState) -> Mod:page_read(BackendState, Topic, Deadline, Page, Limit) end,
        {ok, false, []}
    ).

-spec match_messages(topic(), cursor(), match_opts()) ->
    {ok, [message()], cursor()} | {error, any()}.
match_messages(TopicFilter, Cursor, Opts) ->
    emqx_retainer:with_backend(
        fun(Mod, State) ->
            {ok, Messages, NextCursor, _ReadCost} = Mod:match_messages(
                State, TopicFilter, Cursor, Opts
            ),
            {ok, Messages, NextCursor}
        end,
        {error, no_backend}
    ).

-spec store_retained(message()) -> ok | {error, any()}.
store_retained(Msg) ->
    emqx_retainer:with_backend(
        fun(Mod, State) ->
            Mod:store_retained(State, Msg)
        end,
        {error, no_backend}
    ).

-spec context() -> context().
context() ->
    persistent_term:get(?CONTEXT_KEY, undefined).

-spec is_started() -> boolean().
is_started() ->
    call(?FUNCTION_NAME).

-spec is_enabled() -> boolean().
is_enabled() ->
    emqx_conf:get([retainer, enable], true).

%%------------------------------------------------------------------------------
%% Internal APIs
%%------------------------------------------------------------------------------

stats_fun() ->
    emqx_stats:setstat('retained.count', 'retained.max', retained_count()).

-spec get_basic_usage_info() -> #{retained_messages => non_neg_integer()}.
get_basic_usage_info() ->
    try
        #{retained_messages => retained_count()}
    catch
        _:_ ->
            #{retained_messages => 0}
    end.

with_backend(Fun, Default) ->
    Context = context(),
    case backend_module(Context) of
        undefined ->
            Default;
        Mod ->
            BackendState = backend_state(Context),
            Fun(Mod, BackendState)
    end.

with_backend(Fun) ->
    with_backend(Fun, ok).

batch_read_number() ->
    case emqx:get_config([retainer, flow_control, batch_read_number]) of
        0 ->
            all_remaining;
        BatchNum when is_integer(BatchNum) ->
            BatchNum
    end.

%%------------------------------------------------------------------------------
%% gen_server callbacks
%%------------------------------------------------------------------------------

init([]) ->
    erlang:process_flag(trap_exit, true),
    ok = ensure_size_cache(),
    emqx_conf:add_handler([retainer], ?MODULE),
    ok = emqx_retainer_channel:register_unsubscribe_hook(),
    State = new_state(),
    RetainerConfig = emqx:get_config([retainer]),
    {ok,
        case maps:get(enable, RetainerConfig) of
            false ->
                %% Cleanup in case of previous crash
                stop_retainer(State);
            true ->
                BackendConfig = enabled_backend_config(RetainerConfig),
                start_retainer(State, RetainerConfig, BackendConfig)
        end}.

handle_call({update_config, NewConf, OldConf}, _From, State) ->
    State2 = update_config(State, NewConf, OldConf),
    case maps:get(enable, NewConf) of
        true -> ok = emqx_retainer_limiter:update(NewConf);
        false -> ok
    end,
    {reply, ok, State2};
handle_call(is_started, _From, State = #{is_started := IsStarted}) ->
    {reply, IsStarted, State};
handle_call(Req, _From, State) ->
    ?SLOG(error, #{msg => "unexpected_call", call => Req}),
    {reply, ignored, State}.
handle_cast(Msg, State) ->
    ?SLOG(error, #{msg => "unexpected_cast", cast => Msg}),
    {noreply, State}.

handle_info(
    {timeout, TRef, clear_expired}, #{clear_timer := TRef, is_started := IsStarted} = State
) ->
    IsStarted andalso start_clear_expired(),
    ClearInterval = emqx_conf:get([retainer, msg_clear_interval]),
    {noreply, State#{clear_timer := maybe_start_timer(ClearInterval, clear_expired)}};
handle_info({timeout, TRef, refresh_size}, #{size_timer := TRef} = State) ->
    {noreply, State#{size_timer := refresh_size_cache()}};
handle_info(Info, State) ->
    ?SLOG(error, #{msg => "unexpected_info", info => Info}),
    {noreply, State}.

terminate(_Reason, #{is_started := IsStarted} = State) ->
    emqx_conf:remove_handler([retainer]),
    IsStarted andalso stop_retainer(State),
    ok = emqx_retainer_channel:unregister_unsubscribe_hook(),
    ok.

%%------------------------------------------------------------------------------
%% Internal functions
%%------------------------------------------------------------------------------

call(Req) ->
    gen_server:call(?MODULE, Req, infinity).

get_stop_publish_clear_msg() ->
    emqx_conf:get([retainer, stop_publish_clear_msg], false).

-spec new_state() -> state().
new_state() ->
    #{
        is_started => false,
        clear_timer => undefined,
        size_timer => undefined
    }.

-spec start_clear_expired() -> ok.
start_clear_expired() ->
    Opts = #{
        deadline => erlang:system_time(millisecond),
        limit => emqx_conf:get([retainer, msg_clear_limit], all)
    },
    _Result = emqx_retainer_sup:start_gc(context(), Opts),
    ok.

-spec update_config(state(), hocon:config(), hocon:config()) -> state().
update_config(State, NewConfig, OldConfig) ->
    update_config(
        maps:get(enable, NewConfig),
        maps:get(enable, OldConfig),
        State,
        NewConfig,
        OldConfig
    ).

-spec update_config(boolean(), boolean(), state(), hocon:config(), hocon:config()) -> state().
update_config(false, _, State, _, _) ->
    stop_retainer(State);
update_config(true, false, State, NewConfig, _) ->
    start_retainer(State, NewConfig, enabled_backend_config(NewConfig));
update_config(
    true,
    true,
    #{clear_timer := ClearTimer} = State,
    NewConfig,
    OldConfig
) ->
    #{msg_clear_interval := ClearInterval} = NewConfig,
    OldBackendConfig = enabled_backend_config(OldConfig),
    NewBackendConfig = enabled_backend_config(NewConfig),
    OldMod = config_backend_module(OldBackendConfig),
    NewMod = config_backend_module(NewBackendConfig),

    SameBackendType = NewMod =:= OldMod,
    case SameBackendType andalso ok =:= OldMod:update(context(), NewBackendConfig) of
        true ->
            State#{
                clear_timer := update_timer(
                    ClearTimer,
                    ClearInterval,
                    clear_expired
                )
            };
        false ->
            State2 = stop_retainer(State),
            start_retainer(State2, NewConfig, NewBackendConfig)
    end.

-spec start_retainer(state(), hocon:config(), hocon:config()) -> state().
start_retainer(
    State,
    #{msg_clear_interval := ClearInterval} = _RetainerConfig,
    BackendConfig
) ->
    ok = create_context(BackendConfig),
    SizeTimer = refresh_size_cache(),
    ok = emqx_retainer_sup:start_workers(),
    ok = load_hooks(),
    State#{
        is_started := true,
        clear_timer := maybe_start_timer(ClearInterval, clear_expired),
        size_timer := SizeTimer
    }.

-spec stop_retainer(state()) -> state().
stop_retainer(
    #{
        clear_timer := ClearTimer,
        size_timer := SizeTimer
    } = State
) ->
    ok = unload_hooks(),
    ok = emqx_retainer_sup:stop_workers(),
    ok = close_context(),
    State#{
        is_started := false,
        clear_timer := stop_timer(ClearTimer),
        size_timer := stop_timer(SizeTimer)
    }.

-spec stop_timer(undefined | reference()) -> undefined.
stop_timer(undefined) ->
    undefined;
stop_timer(TimerRef) ->
    _ = emqx_utils:cancel_timer(TimerRef),
    undefined.

maybe_start_timer(0, _) ->
    undefined;
maybe_start_timer(undefined, _) ->
    undefined;
maybe_start_timer(Ms, Content) ->
    start_timer(Ms, Content).

start_timer(Ms, Content) ->
    emqx_utils:start_timer(Ms, self(), Content).

update_timer(undefined, Ms, Context) ->
    maybe_start_timer(Ms, Context);
update_timer(Timer, 0, _) ->
    stop_timer(Timer);
update_timer(Timer, undefined, _) ->
    stop_timer(Timer);
update_timer(Timer, _, _) ->
    Timer.

-spec enabled_backend_config(hocon:config()) -> hocon:config() | no_return().
enabled_backend_config(#{backend := Backend, external_backends := ExternalBackends} = Config) ->
    AllBackends = [Backend | maps:values(ExternalBackends)],
    case lists:search(fun(#{enable := Enable}) -> Enable end, AllBackends) of
        {value, EnabledBackend} -> EnabledBackend;
        false -> error({no_enabled_backend, Config})
    end.

-spec config_backend_module(hocon:config()) -> module().
config_backend_module(Config) ->
    case Config of
        #{type := built_in_database} -> emqx_retainer_mnesia;
        #{module := Module} -> Module
    end.

-spec backend_module(context()) -> module() | undefined.
backend_module(#{module := Module}) -> Module;
backend_module(undefined) -> undefined.

-spec backend_state(context()) -> backend_state().
backend_state(#{state := State}) -> State.

-spec backend_module() -> module() | no_return().
backend_module() ->
    Config = enabled_backend_config(emqx:get_config([retainer])),
    config_backend_module(Config).

-spec create_context(hocon:config()) -> ok.
create_context(Cfg) ->
    Mod = config_backend_module(Cfg),
    Context = #{
        module => Mod,
        state => Mod:create(Cfg)
    },
    _ = persistent_term:put(?CONTEXT_KEY, Context),
    ok.

%% The atomics is created once and never erased, so a reader never finds the key
%% missing, and the update of the count does not touch persistent_term.
ensure_size_cache() ->
    case persistent_term:get(?SIZE_CACHE_KEY, undefined) of
        undefined -> persistent_term:put(?SIZE_CACHE_KEY, atomics:new(1, []));
        _ -> ok
    end.

size_cache() ->
    persistent_term:get(?SIZE_CACHE_KEY).

%% Only `emqx_retainer_publisher' reads the cached count, for the built-in database
%% backend when `max_retained_messages' is above 0. Read the backend size only then.
-spec refresh_size_cache() -> undefined | reference().
refresh_size_cache() ->
    case context() of
        #{module := Mod, state := #{max_retained_messages := Max} = BackendState} when
            Mod =:= emqx_retainer_mnesia, Max > 0
        ->
            ok = put_cached_retained_count(Mod:size(BackendState)),
            start_timer(?SIZE_REFRESH_INTERVAL, refresh_size);
        _ ->
            undefined
    end.

-spec close_context() -> ok | {error, term()}.
close_context() ->
    try
        with_backend(fun(Mod, BackendState) -> Mod:close(BackendState) end)
    after
        persistent_term:erase(?CONTEXT_KEY)
    end.

-spec load_hooks() -> ok.
load_hooks() ->
    %% TODO: customize buffer size?
    ok = emqx_extsub_handler_registry:register(emqx_retainer_extsub_handler, #{
        handle_generic_messages => false,
        multi_topic => false,
        ignore_resubscribe => false
    }),
    ok = emqx_retainer_channel:register_hooks(),
    ok = emqx_hooks:put('message.publish', {?MODULE, on_message_publish, []}, ?HP_RETAINER),
    ok = emqx_hooks:put(
        'message.retained_cleanup', {?MODULE, on_message_retained_cleanup, []}, ?HP_RETAINER
    ),
    emqx_stats:update_interval(emqx_retainer_stats, fun ?MODULE:stats_fun/0),
    ok.

-spec unload_hooks() -> ok.
unload_hooks() ->
    ok = emqx_hooks:del('message.publish', {?MODULE, on_message_publish}),
    ok = emqx_hooks:del('message.retained_cleanup', {?MODULE, on_message_retained_cleanup}),
    ok = emqx_retainer_channel:unregister_hooks(),
    ok = emqx_extsub_handler_registry:unregister(emqx_retainer_extsub_handler),
    emqx_stats:cancel_update(emqx_retainer_stats),
    ok.
