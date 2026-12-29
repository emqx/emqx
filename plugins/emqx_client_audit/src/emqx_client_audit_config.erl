%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.

-module(emqx_client_audit_config).

-moduledoc """
Parse and check the plugin config, and keep the result in a persistent term.
""".

-export([load/0, update/1, settings/0]).

-export_type([settings/0, output/0]).

-type output() ::
    stdout
    | #{path := file:filename_all(), max_bytes := pos_integer(), max_files := pos_integer()}.
-type settings() :: #{
    connected := boolean(),
    disconnected := boolean(),
    subscribed := boolean(),
    published := boolean(),
    max_topics := pos_integer(),
    topic_set_reset_ms := pos_integer(),
    max_queue_bytes := pos_integer(),
    output := output(),
    %% Identifies one start of the plugin. A connection drops the topic set
    %% that an earlier start left in its process.
    epoch := non_neg_integer()
}.

-define(PT_KEY, ?MODULE).
-define(DEFAULT_PATH, <<"${EMQX_LOG_DIR}/client_audit.log">>).
-define(MB, 1048576).
-define(MAX_INT32, 16#7FFFFFFF).

-doc "Read the config of the plugin at plugin start.".
-spec load() -> ok | {error, term()}.
load() ->
    {ok, Vsn} = application:get_key(emqx_client_audit, vsn),
    NameVsn = iolist_to_binary(["emqx_client_audit-", Vsn]),
    apply_config(emqx_plugins:get_config(NameVsn, #{}), rand:uniform(1 bsl 27)).

-doc "Check a new config and use it. A refused config changes nothing.".
-spec update(map()) -> ok | {error, term()}.
update(Raw) ->
    #{epoch := Epoch} = settings(),
    apply_config(Raw, Epoch).

-spec settings() -> settings().
settings() ->
    persistent_term:get(?PT_KEY).

apply_config(Raw, Epoch) ->
    try parse(Raw) of
        #{output := Output} = Settings ->
            maybe
                ok ?= emqx_client_audit_writer:check_output(Output),
                persistent_term:put(?PT_KEY, Settings#{epoch => Epoch})
            end
    catch
        throw:Reason -> {error, Reason}
    end.

parse(Raw) ->
    Events = maps:get(<<"events">>, Raw, #{}),
    #{
        connected => bool(<<"connected">>, Events),
        disconnected => bool(<<"disconnected">>, Events),
        subscribed => bool(<<"subscribed">>, Events),
        published => bool(<<"published">>, Events),
        max_topics => int(<<"max_topics_per_connection">>, Raw, 1024, 1, 65536),
        topic_set_reset_ms =>
            60_000 * int(<<"topic_set_reset_minutes">>, Raw, 10, 1, 525600),
        max_queue_bytes => int(<<"max_queue_bytes">>, Raw, 16 * ?MB, 2 * ?MB, ?MAX_INT32),
        output => output(maps:get(<<"output">>, Raw, <<"file">>), Raw)
    }.

output(<<"stdout">>, _Raw) ->
    stdout;
output(<<"file">>, Raw) ->
    File = maps:get(<<"file">>, Raw, #{}),
    #{
        path => path(maps:get(<<"path">>, File, ?DEFAULT_PATH)),
        max_bytes => ?MB * int(<<"max_size_mb">>, File, 100, 1, 1024 * 1024),
        max_files => int(<<"max_files">>, File, 10, 1, 1000)
    };
output(Other, _Raw) ->
    throw(#{reason => invalid_config, field => <<"output">>, value => Other}).

path(<<>>) ->
    path(?DEFAULT_PATH);
path(Path) when is_binary(Path) ->
    %% The function resolves the default log directory when EMQX_LOG_DIR is not set.
    emqx_schema:naive_env_interpolation(Path);
path(Other) ->
    throw(#{reason => invalid_config, field => <<"path">>, value => Other}).

bool(Name, Map) ->
    case maps:get(Name, Map, true) of
        Value when is_boolean(Value) -> Value;
        Value -> throw(#{reason => invalid_config, field => Name, value => Value})
    end.

int(Name, Map, Default, Min, Max) ->
    case maps:get(Name, Map, Default) of
        Value when is_integer(Value), Value >= Min, Value =< Max -> Value;
        Value ->
            throw(#{reason => invalid_config, field => Name, value => Value, range => [Min, Max]})
    end.
