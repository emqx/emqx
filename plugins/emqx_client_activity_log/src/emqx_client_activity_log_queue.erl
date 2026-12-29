%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.

-module(emqx_client_activity_log_queue).

-moduledoc """
The bounded queue between the client processes and the writer.

The queue is the mailbox of the writer. An atomic counter holds the number of
bytes in it. A caller that finds the queue full drops its line and counts it.
A caller never waits for the writer.
""".

-include_lib("emqx/include/logger.hrl").

-export([create/0, push/2, count_over_cap/0, info/0]).
%% Called by the writer
-export([done/3, reset/0]).

-export_type([type/0]).

-type type() :: connected | disconnected | subscribed | published | topic_cap_reached.

-define(PT_KEY, ?MODULE).
-define(WRITER, emqx_client_activity_log_writer).
-define(TYPES, [connected, disconnected, subscribed, published, topic_cap_reached]).

%% Slots of the atomics array. Each per-type counter has its own block of slots.
-define(BYTES, 1).
-define(OVER_CAP, 2).
-define(LAST_ERROR, 3).
-define(LOGGED(Type), (10 + idx(Type))).
-define(DROPPED(Type), (20 + idx(Type))).
-define(FAILED(Type), (30 + idx(Type))).
-define(PENDING(Type), (40 + idx(Type))).
-define(SLOTS, 50).

-define(ERROR_LOG_INTERVAL_S, 60).

%% The queue counts as full when less space is free. Most lines are shorter. Without this
%% margin, each new line is encoded and then dropped when the free space is a bit too small.
-define(MIN_FREE_BYTES, 1024).

-doc "Create the counters, or set them to zero at a restart of the plugin.".
-spec create() -> ok.
create() ->
    %% Keep the array of an earlier plugin start: replacing a persistent term makes the
    %% VM scan all processes.
    case persistent_term:get(?PT_KEY, undefined) of
        undefined ->
            persistent_term:put(?PT_KEY, atomics:new(?SLOTS, [{signed, true}]));
        Ref ->
            lists:foreach(fun(Slot) -> atomics:put(Ref, Slot, 0) end, lists:seq(1, ?SLOTS))
    end.

-doc """
Encode a line and send it to the writer. `Encode` does not run when the queue
is full. A crash of `Encode` is counted and does not reach the caller.
""".
-spec push(type(), fun(() -> iodata())) -> ok | dropped | failed.
push(Type, Encode) ->
    Ref = ref(),
    #{max_queue_bytes := Max} = emqx_client_activity_log_config:settings(),
    case atomics:get(Ref, ?BYTES) > Max - ?MIN_FREE_BYTES of
        true -> drop(Ref, Type);
        false -> encode_and_send(Ref, Type, Encode, Max)
    end.

encode_and_send(Ref, Type, Encode, Max) ->
    try iolist_to_binary(Encode()) of
        Line -> send(Ref, Type, Line, Max)
    catch
        Class:Reason:Stacktrace ->
            ok = atomics:add(Ref, ?FAILED(Type), 1),
            log_encode_error(Ref, Type, Class, Reason, Stacktrace),
            failed
    end.

send(Ref, Type, Line, Max) ->
    Size = byte_size(Line),
    Writer = whereis(?WRITER),
    case atomics:add_get(Ref, ?BYTES, Size) =< Max andalso is_pid(Writer) of
        true ->
            ok = atomics:add(Ref, ?PENDING(Type), 1),
            Writer ! {line, Type, Line},
            ok;
        false ->
            ok = atomics:sub(Ref, ?BYTES, Size),
            drop(Ref, Type)
    end.

drop(Ref, Type) ->
    ok = atomics:add(Ref, ?DROPPED(Type), 1),
    dropped.

-doc "Count a publish to a topic over the per-connection cap.".
-spec count_over_cap() -> ok.
count_over_cap() ->
    atomics:add(ref(), ?OVER_CAP, 1).

-doc "Release the bytes of a batch, and count its lines as logged or dropped.".
-spec done(logged | dropped, [type()], non_neg_integer()) -> ok.
done(Result, Types, Bytes) ->
    Ref = ref(),
    lists:foreach(
        fun(Type) ->
            ok = atomics:sub(Ref, ?PENDING(Type), 1),
            ok = atomics:add(Ref, result_slot(Result, Type), 1)
        end,
        Types
    ),
    atomics:sub(Ref, ?BYTES, Bytes).

result_slot(logged, Type) -> ?LOGGED(Type);
result_slot(dropped, Type) -> ?DROPPED(Type).

-doc """
Start with an empty queue. The lines in the mailbox of a crashed writer are
lost, so count them as dropped.

This is not exact. A client process can find the old writer, and add its line to the
counters after the reset. The counters then stay too high by that line. It needs a
writer crash at that moment, so it is not worth a lock.
""".
-spec reset() -> ok.
reset() ->
    Ref = ref(),
    ok = atomics:put(Ref, ?BYTES, 0),
    lists:foreach(
        fun(Type) ->
            Lost = atomics:exchange(Ref, ?PENDING(Type), 0),
            ok = atomics:add(Ref, ?DROPPED(Type), Lost)
        end,
        ?TYPES
    ).

-spec info() -> map().
info() ->
    Ref = ref(),
    #{
        queued_bytes => atomics:get(Ref, ?BYTES),
        publishes_over_topic_cap => atomics:get(Ref, ?OVER_CAP),
        events => [
            {Type, #{
                logged => atomics:get(Ref, ?LOGGED(Type)),
                dropped => atomics:get(Ref, ?DROPPED(Type)),
                failed => atomics:get(Ref, ?FAILED(Type))
            }}
         || Type <- ?TYPES
        ]
    }.

ref() ->
    persistent_term:get(?PT_KEY).

idx(connected) -> 1;
idx(disconnected) -> 2;
idx(subscribed) -> 3;
idx(published) -> 4;
idx(topic_cap_reached) -> 5.

%% At most one error log per interval for the node.
log_encode_error(Ref, Type, Class, Reason, Stacktrace) ->
    Now = erlang:system_time(second),
    Last = atomics:get(Ref, ?LAST_ERROR),
    Due = abs(Now - Last) >= ?ERROR_LOG_INTERVAL_S,
    case Due andalso atomics:compare_exchange(Ref, ?LAST_ERROR, Last, Now) of
        ok ->
            ?SLOG(error, #{
                msg => "client_activity_log_encode_failed",
                event => Type,
                exception => Class,
                reason => Reason,
                %% Without arguments: they can hold client data.
                stacktrace => [{M, F, arity(A)} || {M, F, A, _} <- Stacktrace]
            });
        _ ->
            ok
    end.

arity(Args) when is_list(Args) -> length(Args);
arity(Arity) -> Arity.
