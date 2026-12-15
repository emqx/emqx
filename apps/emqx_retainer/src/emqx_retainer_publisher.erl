%%--------------------------------------------------------------------
%% Copyright (c) 2025-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

%% @doc
%% This module limits the rate of retained messages publishing
%% (deletion is a special case of publishing) using a simple token bucket algorithm.
%%
%% Each second at most `max_publish_rate` tokens are refilled. Each publish
%% consumes one token. If there are no tokens available, the publish is dropped.

-module(emqx_retainer_publisher).

-include("emqx_retainer.hrl").
-include_lib("emqx/include/logger.hrl").
-include_lib("snabbkaffe/include/snabbkaffe.hrl").

%% API
-export([
    store_retained/1,
    delete_message/1
]).

%% The publisher calls the configured retainer backend. Its size/1 callback
%% reads the message count.
-elvis([
    {elvis_style, no_invalid_dynamic_calls, disable},
    {elvis_style, no_common_caveats_call, #{
        ignore => [{emqx_retainer_publisher, is_table_full_now, 3}]
    }}
]).

%%--------------------------------------------------------------------
%% Constants
%%--------------------------------------------------------------------

-define(LIMITER_ID, {?RETAINER_LIMITER_GROUP, ?PUBLISHER_LIMITER_NAME}).
%% 1MB
-define(DEF_MAX_PAYLOAD_SIZE, (1024 * 1024)).

%%--------------------------------------------------------------------
%% API
%%--------------------------------------------------------------------

-spec store_retained(emqx_types:message()) -> ok.
store_retained(#message{topic = Topic, payload = Payload} = Msg) ->
    Size = iolist_size(Payload),
    case payload_size_limit() of
        PayloadSizeLimit when PayloadSizeLimit > 0 andalso PayloadSizeLimit < Size ->
            ?SLOG_THROTTLE(warning, #{
                msg => retain_failed_for_payload_size_exceeded_limit,
                topic => Topic,
                config => "retainer.max_payload_size",
                size => Size,
                limit => PayloadSizeLimit
            }),
            ok;
        _ ->
            WithinLimits = with_limiter(fun() ->
                _ = emqx_retainer:with_backend(
                    fun(Mod, State) -> store_retained(Mod, State, Msg) end
                )
            end),
            case WithinLimits of
                true ->
                    ?tp(retain_within_limit, #{topic => Topic}),
                    emqx_metrics:inc_global('messages.retained');
                {false, Reason} ->
                    ?tp(retain_failed_for_rate_exceeded_limit, #{topic => Topic}),
                    ?SLOG_THROTTLE(warning, #{
                        msg => retain_failed_for_rate_exceeded_limit,
                        topic => Topic,
                        config => "retainer.max_publish_rate",
                        reason => Reason
                    })
            end
    end.

-spec delete_message(binary()) -> ok.
delete_message(Topic) ->
    WithinLimits = with_limiter(fun() ->
        _ = emqx_retainer:with_backend(
            fun(Mod, State) -> Mod:delete_message(State, Topic) end
        )
    end),
    case WithinLimits of
        true ->
            ok;
        {false, Reason} ->
            ?tp(retained_delete_failed_for_rate_exceeded_limit, #{topic => Topic}),
            ?SLOG_THROTTLE(info, #{
                msg => retained_delete_failed_for_rate_exceeded_limit,
                topic => Topic,
                config => "retainer.max_publish_rate",
                reason => Reason
            })
    end.

%%--------------------------------------------------------------------
%% Internal functions
%%--------------------------------------------------------------------

%% The built-in database backend checks `max_retained_messages' with a size read of its
%% message table. That read suspends the caller until all schedulers make thread
%% progress. So check the limit here, and give the backend a limit of 0, which makes it
%% skip its own check.
store_retained(
    emqx_retainer_mnesia = Mod, #{max_retained_messages := MaxRetainedMessages} = State, Msg
) when MaxRetainedMessages > 0 ->
    case is_table_full(Mod, State, MaxRetainedMessages, Msg) of
        true ->
            ?SLOG_THROTTLE(
                error,
                #{
                    msg => failed_to_retain_message,
                    reason => table_is_full
                },
                #{topic => Msg#message.topic}
            ),
            ok;
        false ->
            Mod:store_retained(State#{max_retained_messages := 0}, Msg)
    end;
store_retained(Mod, State, Msg) ->
    Mod:store_retained(State, Msg).

%% The cached count can be up to about one second old. Read the size of the table only
%% when the cached count says that the table is full and the topic is new, and save it,
%% so that a count that is too high does not refuse a message.
is_table_full(Mod, State, MaxRetainedMessages, Msg) ->
    emqx_retainer:cached_retained_count() >= MaxRetainedMessages andalso
        is_new_topic(Msg) andalso
        is_table_full_now(Mod, State, MaxRetainedMessages).

is_table_full_now(Mod, State, MaxRetainedMessages) ->
    Size = Mod:size(State),
    ok = emqx_retainer:put_cached_retained_count(Size),
    Size >= MaxRetainedMessages.

%% Same read as `emqx_retainer_mnesia:is_new_topic/1'.
is_new_topic(#message{topic = Topic}) ->
    mnesia:dirty_read(?TAB_MESSAGE, emqx_topic:words(Topic)) =:= [].

with_limiter(Fun) ->
    Client = emqx_limiter:connect(?LIMITER_ID),
    case emqx_limiter_client:try_consume(Client, 1) of
        {true, _Client} ->
            Fun(),
            true;
        {false, _Client, Reason} ->
            {false, Reason}
    end.

payload_size_limit() ->
    emqx_conf:get([retainer, max_payload_size], ?DEF_MAX_PAYLOAD_SIZE).
