%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.

-module(emqx_client_audit).

-moduledoc """
Hook callbacks that turn MQTT client activity into JSON lines.

The callbacks run in the process of the client connection. That process
dictionary holds the set of topics that the connection published to.
""".

-include_lib("emqx/include/emqx.hrl").
-include_lib("emqx/include/emqx_hooks.hrl").

-export([hook/0, unhook/0]).
-export([on_connected/2, on_disconnected/3, on_subscribed/3, on_publish/1]).

%% `emqx_delayed' stops the hook chain, so the publish hook must run before it.
-define(HP_PUBLISH, (?HP_DELAY_PUB + 1)).

-define(HOOKS, [
    {'client.connected', on_connected, ?HP_LOWEST},
    {'client.disconnected', on_disconnected, ?HP_LOWEST},
    {'session.subscribed', on_subscribed, ?HP_LOWEST},
    {'message.publish', on_publish, ?HP_PUBLISH}
]).

%% The client of the connection, in the process dictionary
-define(PD_CLIENT, {?MODULE, client}).

%% The topic set in the process dictionary
-define(PD_TOPICS, ?MODULE).
-record(topics, {
    %% The plugin start that created the set
    epoch :: non_neg_integer(),
    %% Monotonic time in milliseconds
    started_at :: integer(),
    %% Topic hashes. A binary with 4 bytes for each hash after the disconnect.
    seen = #{} :: #{non_neg_integer() => []} | binary(),
    %% The `topic_cap_reached' line of this set is logged
    cap_logged = false :: boolean(),
    %% Number of publishes of the connection to topics that were not in a full set
    over_cap = 0 :: non_neg_integer()
}).

-define(HASH_RANGE, (1 bsl 32)).

-spec hook() -> ok.
hook() ->
    lists:foreach(
        fun({Hook, Function, Priority}) ->
            ok = emqx_hooks:put(Hook, {?MODULE, Function, []}, Priority)
        end,
        ?HOOKS
    ).

-spec unhook() -> ok.
unhook() ->
    lists:foreach(
        fun({Hook, Function, _Priority}) ->
            ok = emqx_hooks:del(Hook, {?MODULE, Function, []})
        end,
        ?HOOKS
    ).

%%--------------------------------------------------------------------
%% Hook callbacks
%%--------------------------------------------------------------------

on_connected(#{protocol := mqtt} = ClientInfo, ConnInfo) ->
    %% For the will message. Needed also when `connected' events are off.
    _ = put(?PD_CLIENT, maps:with([clientid, username, peerhost, peerport], ClientInfo)),
    log_client_event(connected, ClientInfo, fun() ->
        [
            {<<"listener">>, maps:get(listener, ClientInfo, undefined)},
            {<<"protocol">>, maps:get(proto_name, ConnInfo, undefined)},
            {<<"proto_ver">>, maps:get(proto_ver, ConnInfo, undefined)}
        ]
    end);
on_connected(_ClientInfo, _ConnInfo) ->
    ok.

on_disconnected(#{protocol := mqtt} = ClientInfo, Reason, _ConnInfo) ->
    OverCap = pack_topics(),
    log_client_event(disconnected, ClientInfo, fun() ->
        [
            {<<"reason">>, reason(Reason)},
            {<<"publishes_over_topic_cap">>, OverCap}
        ]
    end);
on_disconnected(_ClientInfo, _Reason, _ConnInfo) ->
    ok.

on_subscribed(#{protocol := mqtt} = ClientInfo, TopicFilter, SubOpts) ->
    log_client_event(subscribed, ClientInfo, fun() ->
        [
            {<<"topic_filter">>, emqx_topic:maybe_format_share(TopicFilter)},
            {<<"qos">>, maps:get(qos, SubOpts, undefined)}
        ]
    end);
on_subscribed(_ClientInfo, _TopicFilter, _SubOpts) ->
    ok.

%% A PUBLISH packet from an MQTT client gives a message with these headers. A will
%% message does not have them. A message from the rule engine, a bridge, the REST API or
%% the broker itself does not have them either, and is not logged.
on_publish(#message{headers = #{protocol := mqtt, peername := Peer}} = Msg) ->
    on_client_publish(Msg, Peer);
on_publish(#message{headers = #{protocol := _}}) ->
    ok;
%% A will message can trigger a rule, which publishes in the same process.
on_publish(#message{headers = #{republish_by := _}}) ->
    ok;
on_publish(#message{headers = Headers} = Msg) ->
    %% The connection process publishes the will message, except for a durable session.
    case get('$initial_call') of
        {emqx_durable_timer_worker, init, 1} -> on_durable_will(Msg);
        _ when is_map_key(username, Headers) -> on_will(Msg);
        _ -> ok
    end.

on_client_publish(Msg, Peer) ->
    case emqx_client_audit_config:settings() of
        #{published := true} = Settings -> check_topic(Msg, Peer, Settings);
        #{published := false} -> ok
    end.

%% A durable timer worker publishes the will messages of many connections, so there is no
%% topic set: log each will message. The peer is not known there, and the message has no
%% `username' header when the client has no username.
on_durable_will(Msg) ->
    case emqx_client_audit_config:settings() of
        #{published := true} ->
            _ = log_publish(published, Msg, {undefined, undefined}, []),
            ok;
        #{published := false} ->
            ok
    end.

%% The will message has the client ID and the username of the CONNECT packet. The broker
%% or the authentication can replace them, so use the values of the connection.
on_will(#message{from = From, headers = Headers} = Msg) ->
    case get(?PD_CLIENT) of
        #{clientid := ClientId, username := Name, peerhost := Host, peerport := Port} ->
            NMsg = Msg#message{from = ClientId, headers = Headers#{username := Name}},
            on_client_publish(NMsg, {Host, Port});
        _ ->
            case client_from_metadata(From) of
                {ok, ClientId, Peer} -> on_client_publish(Msg#message{from = ClientId}, Peer);
                not_client -> ok
            end
    end.

%% For a client that connected before the plugin started. Each MQTT connection process puts
%% its peer and client ID in the logger metadata, see `emqx_connection_util:label_process/2'
%% and `emqx_channel:set_log_meta/2'. A gateway connection has no `listener' there.
%% `emqx_cm' cannot give the peer: a takeover removes the channel before the will message.
client_from_metadata(From) ->
    case logger:get_process_metadata() of
        #{listener := _, peername := Peername, clientid := ClientId} ->
            {ok, will_clientid(From, ClientId), parse_peername(Peername)};
        _ ->
            not_client
    end.

%% `From' is the client ID in the CONNECT packet. It is empty when the broker assigned
%% the client ID, and different when the broker or the authentication replaced it.
%% The metadata has the final client ID, but `emqx_logger' cuts an ID of 64 bytes or more
%% to 64 characters. Use `From' only when it is the full form of such an ID.
will_clientid(From, ClientId) when byte_size(ClientId) >= 64 ->
    case string:prefix(From, ClientId) of
        nomatch -> ClientId;
        _ -> From
    end;
will_clientid(_From, ClientId) ->
    ClientId.

parse_peername(Peername) ->
    maybe
        [Host, PortBin] ?= string:split(Peername, ":", trailing),
        {ok, IP} ?= inet:parse_address(binary_to_list(Host)),
        {Port, <<>>} ?= string:to_integer(PortBin),
        {IP, Port}
    else
        _ -> {undefined, undefined}
    end.

%%--------------------------------------------------------------------
%% First publish to each topic
%%--------------------------------------------------------------------

check_topic(#message{topic = Topic} = Msg, Peer, Settings) ->
    #{epoch := Epoch, max_topics := Max} = Settings,
    #topics{seen = Seen} = Topics = get_topics(Epoch),
    %% Use a different salt for each plugin start.
    Hash = erlang:phash2({Epoch, Topic}, ?HASH_RANGE),
    case Seen of
        #{Hash := _} ->
            ok;
        #{} ->
            case is_delayed_republish() of
                true -> ok;
                false when map_size(Seen) < Max -> log_new_topic(Msg, Peer, Hash, Topics);
                false -> set_full(Msg, Peer, Hash, Settings, Topics)
            end
    end.

%% Start a new set when the full one is old enough. A set that is not full stays, so that
%% a client with few topics does not log them again.
set_full(Msg, Peer, Hash, Settings, #topics{started_at = StartedAt} = Topics) ->
    #{max_topics := Max, topic_set_reset_ms := ResetMs} = Settings,
    Now = erlang:monotonic_time(millisecond),
    case Now - StartedAt >= ResetMs of
        true ->
            NewSet = Topics#topics{started_at = Now, seen = #{}, cap_logged = false},
            log_new_topic(Msg, Peer, Hash, NewSet);
        false ->
            over_cap(Msg, Peer, Max, Topics)
    end.

get_topics(Epoch) ->
    case get(?PD_TOPICS) of
        #topics{epoch = Epoch, seen = Packed} = Topics when is_binary(Packed) ->
            Topics#topics{seen = #{Hash => [] || <<Hash:32>> <= Packed}};
        #topics{epoch = Epoch} = Topics ->
            Topics;
        _ ->
            #topics{epoch = Epoch, started_at = erlang:monotonic_time(millisecond)}
    end.

%% `emqx_delayed' publishes a delayed message a second time, from an `emqx_pool' worker,
%% and removes the delayed header first. The process is then the only difference.
%% The first publish, from the client connection, is already logged. The other users of
%% `emqx_pool' (`emqx_broker_helper', `emqx_gateway_cm' and the reply callbacks of
%% `emqx_resource_buffer_worker') do not publish messages with client headers.
is_delayed_republish() ->
    get('$initial_call') =:= {emqx_pool, init, 1}.

%% When the line is dropped, do not add the topic to the set. The next publish to the
%% topic is then logged.
log_new_topic(Msg, Peer, Hash, #topics{seen = Seen} = Topics) ->
    case log_publish(published, Msg, Peer, []) of
        dropped -> ok;
        _ -> put_topics(Topics#topics{seen = Seen#{Hash => []}})
    end.

over_cap(Msg, Peer, Max, #topics{over_cap = Count, cap_logged = CapLogged} = Topics) ->
    NewCapLogged =
        CapLogged orelse
            log_publish(topic_cap_reached, Msg, Peer, [{<<"max_topics">>, Max}]) =/= dropped,
    ok = emqx_client_audit_queue:count_over_cap(),
    put_topics(Topics#topics{over_cap = Count + 1, cap_logged = NewCapLogged}).

put_topics(Topics) ->
    _ =
        case get(?PD_TOPICS) of
            %% This is the delayed will message, the last publish of the connection.
            #topics{seen = Packed} when is_binary(Packed) -> erase(?PD_TOPICS);
            _ -> put(?PD_TOPICS, Topics)
        end,
    ok.

%% After the disconnect, the process of a persistent session lives on, and can publish a
%% delayed will message. Keep the topics for it, in less memory. Return the number of
%% publishes over the cap.
pack_topics() ->
    #{epoch := Epoch} = emqx_client_audit_config:settings(),
    case get_topics(Epoch) of
        #topics{seen = Seen} when map_size(Seen) =:= 0 ->
            _ = erase(?PD_TOPICS),
            0;
        #topics{seen = Seen, over_cap = OverCap} = Topics ->
            Packed = <<<<Hash:32>> || Hash := _ <- Seen>>,
            _ = put(?PD_TOPICS, Topics#topics{seen = Packed}),
            OverCap
    end.

%%--------------------------------------------------------------------
%% Lines
%%--------------------------------------------------------------------

log_client_event(Event, ClientInfo, ExtraFields) ->
    case emqx_client_audit_config:settings() of
        #{Event := true} ->
            _ = emqx_client_audit_queue:push(Event, fun() ->
                #{clientid := ClientId, username := Username, peerhost := Host, peerport := Port} =
                    ClientInfo,
                line(Event, ClientId, Username, {Host, Port}, ExtraFields())
            end),
            ok;
        #{Event := false} ->
            ok
    end.

log_publish(Event, Msg, Peer, ExtraFields) ->
    #message{topic = Topic, from = ClientId, headers = Headers} = Msg,
    emqx_client_audit_queue:push(Event, fun() ->
        Username = maps:get(username, Headers, undefined),
        line(Event, ClientId, Username, Peer, [{<<"topic">>, Topic} | ExtraFields])
    end).

line(Event, ClientId, Username, {Host, Port}, ExtraFields) ->
    Fields = [
        {<<"log">>, client_audit},
        {<<"event">>, Event},
        {<<"time">>, timestamp()},
        {<<"node">>, node()},
        {<<"clientid">>, ClientId},
        {<<"username">>, Username},
        {<<"peerhost">>, format_ip(Host)},
        {<<"peerport">>, Port}
        | ExtraFields
    ],
    [${, lists:join($,, [field(Name, Value) || {Name, Value} <- Fields]), "}\n"].

field(Name, undefined) ->
    [$", Name, "\":null"];
field(Name, Value) when is_integer(Value) ->
    [$", Name, "\":", integer_to_binary(Value)];
field(Name, Value) when is_atom(Value) ->
    field(Name, atom_to_binary(Value));
field(Name, Value) when is_binary(Value) ->
    try
        [$", Name, "\":", json:encode_binary_escape_all(Value)]
    catch
        %% Not valid UTF-8. The broker accepts it when MQTT strict mode is off.
        error:_ -> [$", Name, "_base64\":\"", base64:encode(Value), $"]
    end.

timestamp() ->
    Now = erlang:system_time(millisecond),
    calendar:system_time_to_rfc3339(Now, [{unit, millisecond}, {offset, "Z"}, {return, binary}]).

%% Write an IPv4-mapped IPv6 address as IPv4.
format_ip(undefined) ->
    undefined;
format_ip({0, 0, 0, 0, 0, 16#FFFF, AB, CD}) ->
    format_ip({AB bsr 8, AB band 16#FF, CD bsr 8, CD band 16#FF});
format_ip(Host) ->
    list_to_binary(inet:ntoa(Host)).

%% Log only names from a fixed set. Any other term can hold data from the client, for
%% example a part of a malformed packet or the payload of a WebSocket close frame.
reason(Reason) when is_atom(Reason) -> Reason;
reason({shutdown, Reason}) -> reason(Reason);
reason(#{shutdown_count := Kind}) when is_atom(Kind) -> Kind;
reason({Reason, _}) when is_atom(Reason) -> Reason;
reason(<<"normal">>) -> normal;
reason(Code) when is_integer(Code) -> <<"websocket_close_", (integer_to_binary(Code))/binary>>;
reason(_) -> other.
