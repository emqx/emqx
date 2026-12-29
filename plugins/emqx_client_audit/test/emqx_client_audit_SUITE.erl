%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.

-module(emqx_client_audit_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("emqx/include/asserts.hrl").
-include_lib("emqx/include/emqx.hrl").

-define(APP, emqx_client_audit).
-define(WRITER, emqx_client_audit_writer).
-define(QUEUE, emqx_client_audit_queue).
-define(TCP_PORT, 18885).
-define(WS_PORT, 18886).

all() ->
    emqx_common_test_helpers:all(?MODULE).

init_per_suite(Config) ->
    Apps = emqx_cth_suite:start(
        [
            emqx_conf,
            {emqx, #{
                config => #{
                    listeners => #{
                        tcp => #{default => #{bind => ?TCP_PORT}},
                        ws => #{default => #{bind => ?WS_PORT}},
                        ssl => #{default => #{bind => 0}},
                        wss => #{default => #{bind => 0}}
                    }
                }
            }},
            emqx_ctl,
            {emqx_modules, "delayed.enable = true"},
            emqx_rule_engine
        ],
        #{work_dir => emqx_cth_suite:work_dir(Config)}
    ),
    [{apps, Apps}, {old_log_dir, set_log_dir(Config)} | Config].

end_per_suite(Config) ->
    ok = restore_log_dir(?config(old_log_dir, Config)),
    emqx_cth_suite:stop(?config(apps, Config)).

init_per_testcase(Case, Config) ->
    {ok, _} = application:ensure_all_started(?APP),
    Path = filename:join([?config(priv_dir, Config), Case, "activity.log"]),
    ok = configure(#{}, Path),
    [{path, Path} | Config].

end_per_testcase(_Case, _Config) ->
    emqx_common_test_helpers:call_janitor(),
    _ = application:stop(?APP),
    ok.

%%--------------------------------------------------------------------
%% Events
%%--------------------------------------------------------------------

-doc "A connect and a disconnect write one line each, with all the fields.".
t_connect_disconnect(Config) ->
    C = connect(<<"c1">>, #{username => <<"u1">>}),
    ok = emqtt:disconnect(C),
    [Connected, Disconnected] = wait_lines(Config, 2),
    Node = atom_to_binary(node()),
    ?assertMatch(
        #{
            <<"log">> := <<"client_audit">>,
            <<"event">> := <<"connected">>,
            <<"node">> := Node,
            <<"clientid">> := <<"c1">>,
            <<"username">> := <<"u1">>,
            <<"peerhost">> := <<"127.0.0.1">>,
            <<"listener">> := <<"tcp:default">>,
            <<"protocol">> := <<"MQTT">>,
            <<"proto_ver">> := 5
        },
        Connected
    ),
    ?assertMatch(
        #{
            <<"event">> := <<"disconnected">>,
            <<"clientid">> := <<"c1">>,
            <<"username">> := <<"u1">>,
            <<"peerhost">> := <<"127.0.0.1">>,
            <<"reason">> := <<"normal">>,
            <<"publishes_over_topic_cap">> := 0
        },
        Disconnected
    ),
    PeerPort = maps:get(<<"peerport">>, Connected),
    ?assert(is_integer(PeerPort)),
    ?assertEqual(PeerPort, maps:get(<<"peerport">>, Disconnected)),
    lists:foreach(
        fun(#{<<"time">> := Time}) ->
            Ms = calendar:rfc3339_to_system_time(binary_to_list(Time), [{unit, millisecond}]),
            ?assert(abs(erlang:system_time(millisecond) - Ms) < 60_000),
            ?assertEqual($Z, binary:last(Time))
        end,
        [Connected, Disconnected]
    ).

-doc "A client without a username has a null username. A WebSocket client is logged too.".
t_websocket(Config) ->
    {ok, C} = emqtt:start_link([
        {clientid, <<"ws1">>}, {port, ?WS_PORT}, {ws_path, "/mqtt"}, {proto_ver, v4}
    ]),
    {ok, _} = emqtt:ws_connect(C),
    _ = emqtt:publish(C, <<"ws/t">>, <<"x">>, 1),
    ok = emqtt:disconnect(C),
    ?assertMatch(
        [
            #{
                <<"event">> := <<"connected">>,
                <<"username">> := null,
                <<"listener">> := <<"ws:default">>,
                <<"proto_ver">> := 4
            },
            #{<<"event">> := <<"published">>, <<"topic">> := <<"ws/t">>},
            #{<<"event">> := <<"disconnected">>, <<"reason">> := <<"normal">>}
        ],
        wait_lines(Config, 3)
    ).

-doc "One SUBSCRIBE packet with several filters writes one line for each filter.".
t_subscribe_multiple_filters(Config) ->
    C = connect(<<"sub">>),
    Filters = [{<<"a/+">>, 0}, {<<"b/#">>, 1}, {<<"$share/g/c">>, 2}],
    {ok, _, [0, 1, 2]} = emqtt:subscribe(C, Filters),
    Lines = wait_events(Config, <<"subscribed">>, 3),
    ?assertEqual(Filters, [{F, Q} || #{<<"topic_filter">> := F, <<"qos">> := Q} <- Lines]),
    ?assertMatch(
        #{
            <<"clientid">> := <<"sub">>,
            <<"username">> := null,
            <<"peerhost">> := <<"127.0.0.1">>,
            <<"peerport">> := _
        },
        hd(Lines)
    ),
    ok = emqtt:disconnect(C).

-doc "Only the first publish to a topic is logged, for each QoS level and each connection.".
t_first_publish_only(Config) ->
    C1 = connect(<<"pub">>, #{username => <<"u">>}),
    lists:foreach(
        fun(QoS) ->
            Topic = <<"t/", (integer_to_binary(QoS))/binary>>,
            [_ = emqtt:publish(C1, Topic, <<"x">>, QoS) || _ <- lists:seq(1, 3)]
        end,
        [0, 1, 2]
    ),
    ok = emqtt:disconnect(C1),
    _ = wait_events(Config, <<"disconnected">>, 1),
    Lines = events(Config, <<"published">>),
    ?assertEqual([<<"t/0">>, <<"t/1">>, <<"t/2">>], topics(Lines)),
    ?assertMatch(
        #{
            <<"clientid">> := <<"pub">>,
            <<"username">> := <<"u">>,
            <<"peerhost">> := <<"127.0.0.1">>
        },
        hd(Lines)
    ),
    %% A new connection of the same client starts with an empty set.
    C2 = connect(<<"pub">>),
    {ok, _} = emqtt:publish(C2, <<"t/1">>, <<"x">>, 1),
    ok = emqtt:disconnect(C2),
    _ = wait_events(Config, <<"disconnected">>, 2),
    ?assertEqual(
        [<<"t/0">>, <<"t/1">>, <<"t/2">>, <<"t/1">>], topics(events(Config, <<"published">>))
    ).

-doc """
At the topic cap, one line names the first topic that is not logged. The
disconnected line has the number of publishes over the cap. A topic in the set
does not count.
""".
t_topic_cap(Config) ->
    ok = configure(#{<<"max_topics_per_connection">> => 2}, ?config(path, Config)),
    C = connect(<<"cap">>),
    Publish = fun(T) -> {ok, _} = emqtt:publish(C, T, <<"x">>, 1) end,
    lists:foreach(Publish, [<<"1">>, <<"2">>, <<"3">>, <<"4">>, <<"3">>, <<"1">>]),
    ok = emqtt:disconnect(C),
    [Disconnected] = wait_events(Config, <<"disconnected">>, 1),
    ?assertMatch(#{<<"publishes_over_topic_cap">> := 3}, Disconnected),
    ?assertEqual([<<"1">>, <<"2">>], topics(events(Config, <<"published">>))),
    ?assertMatch(
        [#{<<"topic">> := <<"3">>, <<"max_topics">> := 2, <<"clientid">> := <<"cap">>}],
        events(Config, <<"topic_cap_reached">>)
    ),
    ?assertMatch(#{publishes_over_topic_cap := 3}, ?QUEUE:info()).

-doc """
When the `topic_cap_reached` line is dropped, the next publish over the cap logs it, and
only once.
""".
t_topic_cap_line_dropped(Config) ->
    Max = 2097152,
    Overrides = #{<<"max_topics_per_connection">> => 2, <<"max_queue_bytes">> => Max},
    ok = configure(Overrides, ?config(path, Config)),
    C = connect(<<"capdrop">>),
    Publish = fun(T) -> {ok, _} = emqtt:publish(C, T, <<"x">>, 1) end,
    lists:foreach(Publish, [<<"1">>, <<"2">>]),
    ?assertMatch(#{queued_bytes := 0}, idle_info()),
    %% Fill the queue.
    ok = sys:suspend(?WRITER),
    ok = ?QUEUE:push(published, fun() -> binary:copy(<<"\n">>, Max - 52) end),
    Publish(<<"3">>),
    ?assertMatch(#{logged := 0, dropped := 1}, counters(topic_cap_reached)),
    ok = sys:resume(?WRITER),
    ?assertMatch(#{queued_bytes := 0}, idle_info()),
    lists:foreach(Publish, [<<"4">>, <<"5">>]),
    ok = emqtt:disconnect(C),
    [Disconnected] = wait_events(Config, <<"disconnected">>, 1),
    ?assertMatch(#{<<"publishes_over_topic_cap">> := 3}, Disconnected),
    ?assertEqual([<<"4">>], topics(events(Config, <<"topic_cap_reached">>))),
    ?assertMatch(#{logged := 1, dropped := 1}, counters(topic_cap_reached)).

-doc """
A client that keeps publishing to new topics gets a new topic set after the reset time.
The count of publishes over the cap is for the whole connection.
""".
t_topic_set_reset(Config) ->
    ok = configure(#{<<"max_topics_per_connection">> => 2}, ?config(path, Config)),
    ok = set_topic_set_reset_ms(1_000),
    C = connect(<<"reset">>),
    Publish = fun(T) -> {ok, _} = emqtt:publish(C, T, <<"x">>, 1) end,
    lists:foreach(Publish, [<<"1">>, <<"2">>, <<"3">>, <<"4">>]),
    timer:sleep(1_100),
    %% The old set stays until a publish to a topic that is not in it.
    lists:foreach(Publish, [<<"1">>, <<"5">>, <<"1">>, <<"1">>, <<"6">>]),
    ok = emqtt:disconnect(C),
    [Disconnected] = wait_events(Config, <<"disconnected">>, 1),
    ?assertMatch(#{<<"publishes_over_topic_cap">> := 3}, Disconnected),
    ?assertEqual([<<"1">>, <<"2">>, <<"5">>, <<"1">>], topics(published(Config))),
    ?assertEqual([<<"3">>, <<"6">>], topics(events(Config, <<"topic_cap_reached">>))).

-doc "A topic set that is not full is not reset, so a client with few topics logs each once.".
t_topic_set_no_reset_when_not_full(Config) ->
    ok = configure(#{<<"max_topics_per_connection">> => 3}, ?config(path, Config)),
    ok = set_topic_set_reset_ms(1),
    C = connect(<<"few">>),
    lists:foreach(
        fun(T) ->
            {ok, _} = emqtt:publish(C, T, <<"x">>, 1),
            timer:sleep(5)
        end,
        [<<"1">>, <<"2">>, <<"1">>, <<"3">>, <<"1">>, <<"2">>, <<"3">>]
    ),
    ok = emqtt:disconnect(C),
    _ = wait_events(Config, <<"disconnected">>, 1),
    ?assertEqual([<<"1">>, <<"2">>, <<"3">>], topics(published(Config))).

-doc "The payload of a publish or a will message is never in the log.".
t_no_payload(Config) ->
    Secret = <<"SECRET-PAYLOAD">>,
    C = connect(<<"np">>, #{will_topic => <<"will/t">>, will_payload => Secret}),
    {ok, _} = emqtt:publish(C, <<"np/t">>, Secret, 1),
    %% An abnormal disconnect publishes the will message, after the disconnected line.
    ok = emqtt:disconnect(C, 4),
    Published = wait_events(Config, <<"published">>, 2),
    ?assertEqual([<<"np/t">>, <<"will/t">>], topics(Published)),
    ?assertMatch([_], events(Config, <<"disconnected">>)),
    {ok, Content} = file:read_file(?config(path, Config)),
    ?assertEqual(nomatch, binary:match(Content, Secret)),
    ?assertEqual(nomatch, binary:match(Content, base64:encode(Secret))).

-doc """
A will message is logged with the peer address of the connection, for each way
that a connection can end. The line can come after the disconnected line.
""".
t_will_message(Config) ->
    Ends = [
        {<<"disconnect">>, fun(C, _) -> emqtt:disconnect(C, 4) end},
        {<<"socket">>, fun(C, _) -> exit(C, kill) end},
        {<<"kick">>, fun(_, Id) -> emqx_cm:kick_session(Id) end},
        {<<"discard">>, fun(_, Id) -> emqtt:disconnect(connect(Id)) end},
        {<<"takeover">>, fun(_, Id) -> emqtt:disconnect(connect(Id, #{clean_start => false})) end}
    ],
    lists:foreach(
        fun({Id, End}) ->
            C = connect(Id, #{
                username => <<"w">>,
                will_topic => <<"will/", Id/binary>>,
                will_payload => <<"x">>,
                properties => #{'Session-Expiry-Interval' => 60}
            }),
            _ = End(C, Id),
            [Line] = ?retry(
                100, 50, [_] = [L || #{<<"clientid">> := I} = L <- published(Config), I =:= Id]
            ),
            [Connected | _] = [
                L
             || #{<<"clientid">> := I} = L <- events(Config, <<"connected">>), I =:= Id
            ],
            Keys = [<<"clientid">>, <<"username">>, <<"peerhost">>, <<"peerport">>],
            ?assertEqual(maps:with(Keys, Connected), maps:with(Keys, Line), Id),
            ?assertEqual(<<"will/", Id/binary>>, maps:get(<<"topic">>, Line))
        end,
        Ends
    ).

-doc """
The line of a will message has the client ID of the connection, also when the CONNECT
packet has no client ID, when the ID is replaced, and when the ID is long.
""".
t_will_clientid(Config) ->
    LongId = binary:copy(<<"long">>, 50),
    Override = fun(Value) ->
        emqx_config:put_zone_conf(default, [mqtt, clientid_override], Value)
    end,
    {ok, Expression} = emqx_variform:compile(<<"username">>),
    Cases = [
        {<<>>, disabled},
        {<<"orig">>, Expression},
        %% The new ID is a prefix of the original ID.
        {<<"new-id-orig">>, Expression},
        {LongId, disabled}
    ],
    on_exit(fun() -> Override(disabled) end),
    lists:foreach(
        fun({N, {ConnectId, Conf}}) ->
            ok = Override(Conf),
            Topic = <<"wc/", (integer_to_binary(N))/binary>>,
            C = connect(ConnectId, #{
                username => <<"new-id">>, will_topic => Topic, will_payload => <<"x">>
            }),
            {ok, _} = emqtt:publish(C, <<Topic/binary, "/own">>, <<"x">>, 1),
            ok = emqtt:disconnect(C, 4),
            _ = wait_events(Config, <<"published">>, 2 * N),
            _ = wait_events(Config, <<"disconnected">>, N),
            #{<<"clientid">> := Expected} = lists:last(events(Config, <<"connected">>)),
            Ids = [I || #{<<"clientid">> := I} <- lists:nthtail(2 * N - 2, published(Config))],
            ?assertEqual([Expected, Expected], Ids)
        end,
        lists:enumerate(Cases)
    ).

-doc """
The line of a will message has the full client ID when the broker replaced it with a
long one, also when connected events are off.
""".
t_will_long_clientid_override(Config) ->
    {ok, Expression} = emqx_variform:compile(<<"username">>),
    Override = fun(Value) ->
        emqx_config:put_zone_conf(default, [mqtt, clientid_override], Value)
    end,
    on_exit(fun() -> Override(disabled) end),
    ok = Override(Expression),
    ok = configure(#{<<"events">> => #{<<"connected">> => false}}, ?config(path, Config)),
    Id = binary:copy(<<"q">>, 80),
    C = connect(<<"orig">>, #{username => Id, will_topic => <<"w">>, will_payload => <<"x">>}),
    ok = emqtt:disconnect(C, 4),
    ?assertMatch([#{<<"clientid">> := Id}], wait_events(Config, <<"published">>, 1)),
    ?assertMatch([#{<<"clientid">> := Id}], wait_events(Config, <<"disconnected">>, 1)).

-doc "The line of a will message has the username of the connection, not of the CONNECT packet.".
t_will_replaced_username(Config) ->
    ClientInfo = #{
        protocol => mqtt,
        clientid => <<"c">>,
        username => <<"new">>,
        peerhost => {127, 0, 0, 1},
        peerport => 1234
    },
    ok = ?APP:on_connected(ClientInfo, #{}),
    Headers = #{username => <<"old">>, properties => #{}},
    ok = ?APP:on_publish(emqx_message:make(<<>>, 0, <<"w">>, <<>>, #{}, Headers)),
    Keys = [<<"clientid">>, <<"username">>, <<"peerhost">>, <<"peerport">>],
    [Connected, Will] = wait_lines(Config, 2),
    ?assertMatch(#{<<"username">> := <<"new">>, <<"topic">> := <<"w">>}, Will),
    ?assertEqual(maps:with(Keys, Connected), maps:with(Keys, Will)).

-doc "The will message of a client that connected before the plugin started is logged.".
t_will_connected_before_start(Config) ->
    ok = application:stop(?APP),
    Id = binary:copy(<<"long">>, 50),
    C = connect(Id, #{username => <<"u">>, will_topic => <<"w">>, will_payload => <<"x">>}),
    ok = application:start(?APP),
    ok = configure(#{}, ?config(path, Config)),
    ok = emqtt:disconnect(C, 4),
    [Disconnected] = wait_events(Config, <<"disconnected">>, 1),
    [Will] = wait_events(Config, <<"published">>, 1),
    Keys = [<<"clientid">>, <<"username">>, <<"peerhost">>, <<"peerport">>],
    ?assertMatch(#{<<"clientid">> := Id, <<"topic">> := <<"w">>}, Will),
    ?assertEqual(maps:with(Keys, Disconnected), maps:with(Keys, Will)).

-doc """
A delayed will message is published after the disconnect. It is logged only when the
connection did not publish to the topic before.
""".
t_delayed_will(Config) ->
    Sub = connect(<<"dwsub">>),
    {ok, _, _} = emqtt:subscribe(Sub, <<"dw/#">>, 1),
    lists:foreach(
        fun({N, WillTopic, Expected}) ->
            C = connect(<<"dw">>, #{
                will_topic => WillTopic,
                will_payload => <<"will">>,
                properties => #{'Session-Expiry-Interval' => 60},
                will_props => #{'Will-Delay-Interval' => 1}
            }),
            {ok, _} = emqtt:publish(C, <<"dw/seen">>, <<"x">>, 1),
            %% The PUBACK does not wait for the writer. Each connection logs this topic once.
            Before = length(wait_events(Config, <<"published">>, N)),
            ok = emqtt:disconnect(C, 4),
            _ = wait_events(Config, <<"disconnected">>, N),
            ?assertReceive({publish, #{topic := WillTopic, payload := <<"will">>}}, 10_000),
            _ = idle_info(),
            ?assertEqual(Expected, topics(lists:nthtail(Before, published(Config))))
        end,
        [{1, <<"dw/seen">>, []}, {2, <<"dw/new">>, [<<"dw/new">>]}]
    ),
    ok = emqtt:disconnect(Sub).

-doc "A peer address that cannot be parsed gives a null peer and no crash.".
t_will_unknown_peer(Config) ->
    on_exit(fun() -> logger:unset_process_metadata() end),
    lists:foreach(
        fun({N, Peername}) ->
            ok = logger:set_process_metadata(#{
                listener => 'tcp:default', clientid => <<"p">>, peername => Peername
            }),
            Will = emqx_message:make(<<"p">>, 0, topic(N), <<>>, #{}, #{username => undefined}),
            ok = ?APP:on_publish(Will)
        end,
        lists:enumerate([<<"unknown">>, <<"local:1">>, <<"127.0.0.1:x">>])
    ),
    logger:unset_process_metadata(),
    Lines = wait_lines(Config, 3),
    [?assertMatch(#{<<"peerhost">> := null, <<"peerport">> := null}, L) || L <- Lines].

-doc "Each event type has its own enable flag.".
t_event_flags(Config) ->
    All = [<<"connected">>, <<"disconnected">>, <<"subscribed">>, <<"published">>],
    lists:foreach(
        fun(Disabled) ->
            Path = filename:join(filename:dirname(?config(path, Config)), Disabled),
            ok = configure(#{<<"events">> => #{Disabled => false}}, Path),
            Before = resolved(),
            C = connect(<<"flags">>),
            {ok, _, _} = emqtt:subscribe(C, <<"f">>, 1),
            {ok, _} = emqtt:publish(C, <<"f">>, <<"x">>, 1),
            ok = emqtt:disconnect(C),
            ?retry(100, 50, ?assertEqual(Before + 3, resolved())),
            ?assertEqual(
                lists:sort(All -- [Disabled]),
                lists:sort([E || #{<<"event">> := E} <- read_lines(Path)])
            )
        end,
        All
    ).

-doc "A delayed publish writes one line when the client sends it, and none when it is due.".
t_delayed_publish(Config) ->
    Sub = connect(<<"dsub">>),
    {ok, _, _} = emqtt:subscribe(Sub, <<"d/t">>, 1),
    C = connect(<<"delayed">>),
    {ok, _} = emqtt:publish(C, <<"$delayed/1/d/t">>, <<"x">>, 1),
    [Line] = wait_events(Config, <<"published">>, 1),
    ?assertMatch(#{<<"topic">> := <<"d/t">>, <<"clientid">> := <<"delayed">>}, Line),
    ?assertReceive({publish, #{topic := <<"d/t">>}}, 10_000),
    ok = emqtt:disconnect(C),
    _ = wait_events(Config, <<"disconnected">>, 1),
    ?assertMatch([_], events(Config, <<"published">>)),
    ok = emqtt:disconnect(Sub).

-doc "Messages that no MQTT client sent are not logged.".
t_skip_internal_messages(Config) ->
    {ok, _} = emqx_rule_engine:create_rule(#{
        id => <<"rule1">>,
        namespace => global,
        name => <<"rule1">>,
        description => <<>>,
        enable => true,
        sql => <<"select * from \"in/t\"">>,
        actions => [
            #{
                function => republish,
                args => #{
                    topic => <<"out/t">>,
                    qos => 1,
                    payload => <<"x">>,
                    retain => false,
                    mqtt_properties => #{},
                    user_properties => <<"${user_properties}">>,
                    direct_dispatch => false
                }
            }
        ]
    }),
    on_exit(fun() -> emqx_rule_engine:delete_rule(global, <<"rule1">>) end),
    Sub = connect(<<"isub">>),
    {ok, _, _} = emqtt:subscribe(Sub, <<"out/t">>, 1),
    C = connect(<<"int">>),
    _ = emqx:publish(emqx_message:make(<<"api">>, 1, <<"api/t">>, <<"x">>)),
    {ok, _} = emqtt:publish(C, <<"in/t">>, <<"x">>, 1),
    ?assertReceive({publish, #{topic := <<"out/t">>}}, 5_000),
    ok = emqtt:disconnect(C),
    _ = wait_events(Config, <<"disconnected">>, 1),
    ?assertEqual([<<"in/t">>], topics(events(Config, <<"published">>))),
    ok = emqtt:disconnect(Sub).

-doc "A gateway client is not logged.".
t_skip_gateway_client(_Config) ->
    Info = #{
        protocol => stomp,
        clientid => <<"g">>,
        username => undefined,
        peerhost => {127, 0, 0, 1},
        peerport => 1
    },
    Before = resolved(),
    ok = ?APP:on_connected(Info, #{}),
    ok = ?APP:on_subscribed(Info, <<"t">>, #{qos => 0}),
    ok = ?APP:on_disconnected(Info, normal, #{}),
    ok = ?APP:on_publish(
        emqx_message:make(<<"g">>, 0, <<"t">>, <<>>, #{}, #{
            protocol => stomp, peername => {{127, 0, 0, 1}, 1}
        })
    ),
    _ = sys:get_state(?WRITER),
    ?assertEqual(Before, resolved()).

%%--------------------------------------------------------------------
%% Line format
%%--------------------------------------------------------------------

-doc "Each line is ASCII and valid JSON for any client ID, username and topic.".
t_line_encoding(Config) ->
    Invalid = <<"bad", 16#FF, "\n">>,
    Unicode = <<"温度/\"q\"\n"/utf8>>,
    ok = ?APP:on_publish(message(Invalid, Unicode)),
    ok = ?APP:on_publish(message(Unicode, Invalid)),
    [L1, L2] = wait_lines(Config, 2),
    ?assertMatch(#{<<"topic">> := Unicode}, L1),
    ?assertEqual(Invalid, base64:decode(maps:get(<<"clientid_base64">>, L1))),
    ?assertNot(is_map_key(<<"clientid">>, L1)),
    ?assertMatch(#{<<"clientid">> := Unicode}, L2),
    ?assertEqual(Invalid, base64:decode(maps:get(<<"topic_base64">>, L2))),
    {ok, Content} = file:read_file(?config(path, Config)),
    ?assert(lists:all(fun(Char) -> Char < 128 end, binary_to_list(Content))).

-doc "An IPv4-mapped IPv6 address is written as IPv4. An IPv6 address is not changed.".
t_ip_format(Config) ->
    Peers = [{0, 0, 0, 0, 0, 16#FFFF, 16#C000, 16#0201}, {16#2001, 16#DB8, 0, 0, 0, 0, 0, 1}],
    [ok = ?APP:on_publish(message(<<"ip">>, list_to_binary(inet:ntoa(P)), P)) || P <- Peers],
    ?assertMatch(
        [#{<<"peerhost">> := <<"192.0.2.1">>}, #{<<"peerhost">> := <<"2001:db8::1">>}],
        wait_lines(Config, 2)
    ).

-doc "A disconnect reason that is not an atom does not put its data in the line.".
t_disconnect_reason(Config) ->
    Info = #{
        protocol => mqtt,
        clientid => <<"r">>,
        username => undefined,
        peerhost => {127, 0, 0, 1},
        peerport => 1
    },
    Reasons = [
        {takenover, <<"takenover">>},
        {{shutdown, tcp_closed}, <<"tcp_closed">>},
        {{frame_error, #{data => <<"DATA">>}}, <<"frame_error">>},
        {
            {shutdown, #{shutdown_count => frame_too_large, data => <<"DATA">>}},
            <<"frame_too_large">>
        },
        {<<"normal">>, <<"normal">>},
        {1006, <<"websocket_close_1006">>},
        {<<"DATA">>, <<"other">>},
        {#{d => <<"DATA">>}, <<"other">>}
    ],
    [ok = ?APP:on_disconnected(Info, R, #{}) || {R, _} <- Reasons],
    ?assertEqual(
        [Expected || {_, Expected} <- Reasons],
        [R || #{<<"reason">> := R} <- wait_lines(Config, length(Reasons))]
    ).

-doc "A failure to encode a line is counted and does not reach the caller.".
t_encode_failure(Config) ->
    ?assertEqual(failed, ?QUEUE:push(published, fun() -> error(test) end)),
    ?assertMatch(#{failed := 1, dropped := 0}, counters(published)),
    %% The next line is written.
    ok = ?QUEUE:push(published, fun() -> <<"{}\n">> end),
    ?assertEqual([#{}], wait_lines(Config, 1)).

%%--------------------------------------------------------------------
%% Output
%%--------------------------------------------------------------------

-doc "The stdout output writes complete JSON lines, and nothing to the file.".
t_stdout(Config) ->
    with_fake_stdout(fun(Device) ->
        ok = configure(#{<<"output">> => <<"stdout">>}, ?config(path, Config)),
        ?assertMatch(#{queued_bytes := 0}, idle_info()),
        FileBefore = lines(Config),
        C = connect(<<"out">>),
        {ok, _} = emqtt:publish(C, <<"t/é"/utf8>>, <<"secret">>, 1),
        ok = emqtt:disconnect(C),
        ?retry(
            100,
            50,
            ?assertMatch(
                [
                    #{<<"log">> := <<"client_audit">>, <<"event">> := <<"connected">>},
                    #{<<"event">> := <<"published">>, <<"topic">> := <<"t/é"/utf8>>},
                    #{<<"event">> := <<"disconnected">>}
                ],
                stdout_lines(Device)
            )
        ),
        ?assertEqual(FileBefore, lines(Config)),
        Status = cli_status(),
        ?assertMatch({match, _}, re:run(Status, "configured output: stdout")),
        ?assertMatch({match, _}, re:run(Status, "active output: stdout"))
    end).

-doc "When stdout returns an error, the lines are dropped. Later lines are written.".
t_stdout_error(Config) ->
    with_fake_stdout(fun(Device) ->
        ok = configure(#{<<"output">> => <<"stdout">>}, ?config(path, Config)),
        ok = set_fake_stdout(Device, error),
        push_numbered(1, 3, 10),
        ?assertMatch(#{queued_bytes := 0}, idle_info()),
        ?assertMatch(#{dropped := 3, logged := 0}, counters(published)),
        ok = set_fake_stdout(Device, ok),
        push_numbered(4, 4, 10),
        ?assertMatch(#{queued_bytes := 0}, idle_info()),
        ?assertMatch(#{dropped := 3, logged := 1}, counters(published)),
        ?assertMatch([#{<<"n">> := 4}], stdout_lines(Device))
    end).

-doc """
When the stdout device is gone, the lines are dropped and the writer stays alive. A change
to the file output then works.
""".
t_stdout_gone(Config) ->
    Writer = whereis(?WRITER),
    with_fake_stdout(fun(Device) ->
        ok = configure(#{<<"output">> => <<"stdout">>}, ?config(path, Config)),
        _ = sys:get_state(Writer),
        unlink(Device),
        exit(Device, kill),
        push_numbered(1, 3, 10),
        ?assertMatch(#{queued_bytes := 0}, idle_info()),
        ?assertMatch(#{dropped := 3, logged := 0}, counters(published)),
        ok = configure(#{}, ?config(path, Config)),
        push_numbered(4, 4, 10),
        ?assertMatch([#{<<"n">> := 4}], wait_lines(Config, 1)),
        ?assertEqual(Writer, whereis(?WRITER))
    end).

-doc "The writer rotates the file by size and keeps the configured number of files.".
t_rotation(Config) ->
    Path = ?config(path, Config),
    ok = file_config(Path, #{<<"max_size_mb">> => 1, <<"max_files">> => 3}),
    ok = sys:suspend(?WRITER),
    push_numbered(1, 60, 100_000),
    ok = sys:resume(?WRITER),
    ?retry(100, 50, ?assertMatch(#{logged := 60}, counters(published))),
    ?assertEqual(["activity.log", "activity.log.1", "activity.log.2"], list_dir(Path)),
    [?assert(filelib:file_size(F) =< 1048576) || F <- [Path, Path ++ ".1", Path ++ ".2"]],
    %% The files hold the newest lines, in order.
    Numbers = [
        N
     || F <- [Path ++ ".2", Path ++ ".1", Path], #{<<"n">> := N} <- read_lines(F)
    ],
    ?assertEqual(lists:seq(hd(Numbers), 60), Numbers),
    %% A smaller file count removes the extra files.
    ok = file_config(Path, #{<<"max_size_mb">> => 1, <<"max_files">> => 1}),
    push_numbered(61, 61, 10),
    ?retry(100, 50, ?assertEqual(["activity.log"], list_dir(Path))).

-doc "A batch of queued lines does not make the file larger than its limit.".
t_rotation_batch_limit(Config) ->
    Path = ?config(path, Config),
    ok = file_config(Path, #{<<"max_size_mb">> => 1, <<"max_files">> => 3}),
    ok = sys:suspend(?WRITER),
    push_numbered(1, 21, 50_000),
    ok = sys:resume(?WRITER),
    ?assertMatch(#{queued_bytes := 0}, idle_info()),
    ?assertMatch(#{logged := 21, dropped := 0}, counters(published)),
    ?assertEqual(["activity.log", "activity.log.1"], list_dir(Path)),
    [?assert(filelib:file_size(F) =< 1048576) || F <- [Path, Path ++ ".1"]],
    ?assertEqual(
        lists:seq(1, 21),
        [N || F <- [Path ++ ".1", Path], #{<<"n">> := N} <- read_lines(F)]
    ).

-doc "A line larger than the file limit is written, alone in its file.".
t_rotation_oversize_line(Config) ->
    Path = ?config(path, Config),
    ok = file_config(Path, #{<<"max_size_mb">> => 1, <<"max_files">> => 3}),
    ok = sys:suspend(?WRITER),
    push_numbered(1, 1, 10),
    push_numbered(2, 2, 1_100_000),
    push_numbered(3, 3, 10),
    ok = sys:resume(?WRITER),
    ?assertMatch(#{queued_bytes := 0}, idle_info()),
    ?assertEqual(
        [[1], [2], [3]],
        [[N || #{<<"n">> := N} <- read_lines(F)] || F <- [Path ++ ".2", Path ++ ".1", Path]]
    ).

-doc """
When a rotation fails, the file does not grow over its limit, the lines are dropped and
counted, and no rotated file is lost. The rotation works again after the cause is gone.
""".
t_rotation_error(Config) ->
    Path = ?config(path, Config),
    Blocker = Path ++ ".2",
    ok = filelib:ensure_path(Blocker),
    ok = file:write_file(Path ++ ".1", <<"{\"n\":0}\n">>),
    ok = file_config(Path, #{<<"max_size_mb">> => 1, <<"max_files">> => 3}),
    lists:foreach(
        fun(N) ->
            push_numbered(N, N, 60_000),
            _ = idle_info()
        end,
        lists:seq(1, 50)
    ),
    #{logged := Logged, dropped := Dropped} = counters(published),
    ?assertEqual({17, 33}, {Logged, Dropped}),
    ?assertMatch(#{queued_bytes := 0}, ?QUEUE:info()),
    ?assert(filelib:file_size(Path) =< 1048576),
    %% The writer tries again once per second, and still fails.
    timer:sleep(1_100),
    push_numbered(51, 51, 60_000),
    ?assertMatch(#{queued_bytes := 0}, idle_info()),
    ?assertMatch(#{logged := 17, dropped := 34}, counters(published)),
    ?assertEqual([#{<<"n">> => 0}], read_lines(Path ++ ".1")),
    ?assertEqual(lists:seq(1, 17), [N || #{<<"n">> := N} <- read_lines(Path)]),
    ok = file:del_dir(Blocker),
    ?retry(200, 20, begin
        push_numbered(52, 52, 60_000),
        ?assertMatch([#{<<"n">> := 52} | _], read_lines(Path))
    end),
    ?assertEqual([#{<<"n">> => 0}], read_lines(Path ++ ".2")),
    ?assertEqual(lists:seq(1, 17), [N || #{<<"n">> := N} <- read_lines(Path ++ ".1")]).

-doc "Lines are dropped and counted when the disk is full.".
t_disk_full(Config) ->
    Path = ?config(path, Config) ++ ".full",
    ok = file:make_symlink("/dev/full", Path),
    ok = configure(#{}, Path),
    push_numbered(1, 3, 10),
    ?assertMatch(#{queued_bytes := 0}, idle_info()),
    ?assertMatch(#{logged := 0, dropped := 3}, counters(published)).

-doc "A directory at a rotation path stays in place.".
t_rotation_directory(Config) ->
    Path = ?config(path, Config),
    ok = file_config(Path, #{<<"max_size_mb">> => 1, <<"max_files">> => 3}),
    ok = file:make_dir(Path ++ ".1"),
    push_numbered(1, 1, 600_000),
    _ = idle_info(),
    push_numbered(2, 2, 600_000),
    _ = idle_info(),
    ?assert(filelib:is_dir(Path ++ ".1")),
    ?assertNot(filelib:is_dir(Path ++ ".2")),
    ?assertMatch(#{logged := 1, dropped := 1}, counters(published)).

-doc "The writer opens a new file after another program moved the file.".
t_file_moved(Config) ->
    Path = ?config(path, Config),
    push_numbered(1, 1, 10),
    ?assertMatch([_], wait_lines(Config, 1)),
    ok = file:rename(Path, Path ++ ".moved"),
    %% The writer checks the file once per second.
    ?retry(200, 20, begin
        push_numbered(2, 2, 10),
        ?assertMatch([_ | _], read_lines(Path))
    end).

-doc "A file that cannot be written drops and counts the lines. The writer recovers later.".
t_file_error(Config) ->
    Path = ?config(path, Config),
    Dir = filename:dirname(Path),
    push_numbered(1, 1, 10),
    _ = wait_lines(Config, 1),
    ok = file:del_dir_r(Dir),
    ok = file:write_file(Dir, <<"not a directory">>),
    ?retry(200, 20, begin
        push_numbered(2, 2, 10),
        ?assertMatch(#{dropped := N} when N > 0, counters(published))
    end),
    ok = file:delete(Dir),
    ?retry(200, 20, begin
        push_numbered(3, 3, 10),
        ?assertMatch([_ | _], read_lines(Path))
    end),
    ?assertMatch(#{queued_bytes := 0}, idle_info()).

%%--------------------------------------------------------------------
%% Runtime changes
%%--------------------------------------------------------------------

-doc "A batch stops at each output change, even when the writer has a backlog.".
t_output_backlog(Config) ->
    Path = ?config(path, Config),
    Path2 = Path ++ ".second",
    Path3 = Path ++ ".third",
    _ = sys:get_state(?WRITER),
    ok = sys:suspend(?WRITER),
    try
        push_numbered(1, 1, 10),
        ok = configure(#{}, Path2),
        push_numbered(2, 2, 10),
        ok = configure(#{}, Path3),
        push_numbered(3, 3, 10)
    after
        ok = sys:resume(?WRITER)
    end,
    ?assertMatch(#{queued_bytes := 0}, idle_info()),
    ?assertMatch([#{<<"n">> := 1}], read_lines(Path)),
    ?assertMatch([#{<<"n">> := 2}], read_lines(Path2)),
    ?assertMatch([#{<<"n">> := 3}], read_lines(Path3)).

-doc "A config update changes the output of a running plugin.".
t_change_output(Config) ->
    C = connect(<<"chg">>),
    _ = wait_lines(Config, 1),
    Path2 = ?config(path, Config) ++ "2",
    ok = configure(#{}, Path2),
    {ok, _} = emqtt:publish(C, <<"after">>, <<"x">>, 1),
    ?retry(100, 50, ?assertMatch([#{<<"topic">> := <<"after">>}], read_lines(Path2))),
    ?assertMatch([#{<<"event">> := <<"connected">>}], lines(Config)),
    ok = emqtt:disconnect(C).

-doc """
A config update returns while the writer is blocked. The status shows the old output
as the active one until the writer is free.
""".
t_change_blocked_output(Config) ->
    Path = ?config(path, Config),
    Path2 = Path ++ "2",
    _ = sys:get_state(?WRITER),
    ok = sys:suspend(?WRITER),
    push_numbered(1, 1, 10),
    ok = configure(#{}, Path2),
    push_numbered(2, 2, 10),
    ?assertMatch(#{output := #{path := Path2}}, emqx_client_audit_config:settings()),
    ?assertMatch(#{path := Path}, ?WRITER:active_output()),
    ok = sys:resume(?WRITER),
    ?assertMatch(#{queued_bytes := 0}, idle_info()),
    ?assertMatch(#{path := Path2}, ?WRITER:active_output()),
    ?assertMatch([#{<<"n">> := 1}], read_lines(Path)),
    ?assertMatch([#{<<"n">> := 2}], read_lines(Path2)).

-doc "Queued lines go to the output of their time when it changes to stdout and back.".
t_switch_stdout_backlog(Config) ->
    Path = ?config(path, Config),
    Stdout = #{<<"output">> => <<"stdout">>},
    with_fake_stdout(fun(Device) ->
        _ = sys:get_state(?WRITER),
        ok = sys:suspend(?WRITER),
        push_numbered(1, 2, 10),
        ok = configure(Stdout, Path),
        push_numbered(3, 4, 10),
        ok = configure(#{}, Path),
        push_numbered(5, 6, 10),
        ok = configure(Stdout, Path),
        push_numbered(7, 8, 10),
        ok = sys:resume(?WRITER),
        ?assertMatch(#{queued_bytes := 0}, idle_info()),
        ?assertEqual([1, 2, 5, 6], numbers(lines(Config))),
        ?assertEqual([3, 4, 7, 8], numbers(stdout_lines(Device))),
        ?assertEqual(stdout, ?WRITER:active_output()),
        ?assertMatch(#{logged := 8, dropped := 0}, counters(published))
    end).

-doc """
A change from a blocked stdout to the file returns at once. The writer changes to the file
when stdout accepts the lines before the change.
""".
t_change_blocked_stdout(Config) ->
    Path = ?config(path, Config),
    with_fake_stdout(fun(Device) ->
        ok = configure(#{<<"output">> => <<"stdout">>}, Path),
        _ = sys:get_state(?WRITER),
        ok = set_fake_stdout(Device, blocked),
        push_numbered(1, 1, 10),
        ok = configure(#{}, Path),
        push_numbered(2, 2, 10),
        ?assertMatch(#{output := #{path := Path}}, emqx_client_audit_config:settings()),
        ?assertEqual(stdout, ?WRITER:active_output()),
        ?assertEqual([], lines(Config)),
        ok = set_fake_stdout(Device, ok),
        ?assertMatch([#{<<"n">> := 2}], wait_lines(Config, 1)),
        ?assertMatch(#{path := Path}, ?WRITER:active_output()),
        ?assertMatch([#{<<"n">> := 1}], stdout_lines(Device))
    end).

-doc "A config that is not valid is refused, and the settings do not change.".
t_refuse_config(Config) ->
    Before = emqx_client_audit_config:settings(),
    Update = fun(Conf) -> emqx_client_audit_app:on_config_changed(#{}, Conf) end,
    NotADir = filename:join(?config(path, Config), "x.log"),
    push_numbered(1, 1, 10),
    _ = wait_lines(Config, 1),
    lists:foreach(
        fun(Conf) -> ?assertMatch({error, #{reason := _}}, Update(Conf)) end,
        [
            #{<<"max_topics_per_connection">> => 0},
            #{<<"topic_set_reset_minutes">> => 0},
            #{<<"max_queue_bytes">> => 1},
            #{<<"output">> => <<"syslog">>},
            #{<<"events">> => #{<<"connected">> => 1}},
            #{<<"file">> => #{<<"max_files">> => 0}},
            #{<<"file">> => #{<<"path">> => list_to_binary(NotADir)}}
        ]
    ),
    ?assertEqual(Before, emqx_client_audit_config:settings()).

-doc "The default path is resolved to the EMQX log directory.".
t_default_path(Config) ->
    LogDir = os:getenv("EMQX_LOG_DIR"),
    Dir = filename:join(?config(priv_dir, Config), "default_log_dir"),
    true = os:putenv("EMQX_LOG_DIR", Dir),
    try
        ok = emqx_client_audit_app:on_config_changed(#{}, #{}),
        #{output := #{path := Path}} = emqx_client_audit_config:settings(),
        ?assertEqual(filename:join(Dir, "client_audit.log"), Path)
    after
        restore_log_dir(LogDir)
    end.

-doc "The packaged config file is accepted by the plugin and by its Avro schema.".
t_packaged_config(_Config) ->
    Priv = filename:join([emqx_common_test_helpers:proj_root(), "plugins", ?APP, "priv"]),
    {ok, Conf} = hocon:load(filename:join(Priv, "config.hocon")),
    {ok, Avsc} = file:read_file(filename:join(Priv, "config_schema.avsc")),
    NameVsn = <<"emqx_client_audit-1.0.0">>,
    ?assertEqual(ok, emqx_plugins_serde:check_schema(NameVsn, Avsc)),
    ?assertMatch({ok, _}, emqx_plugins_serde:decode(NameVsn, Avsc, emqx_utils_json:encode(Conf))),
    Stdout = emqx_utils_json:encode(Conf#{<<"output">> := <<"stdout">>}),
    ?assertMatch({ok, _}, emqx_plugins_serde:decode(NameVsn, Avsc, Stdout)),
    %% The defaults are not merged into a config that the API saved for a pinned plugin. Such a
    %% config from an earlier version has no `output'.
    NoOutput = maps:remove(<<"output">>, Conf),
    ?assertMatch(
        {ok, _}, emqx_plugins_serde:decode(NameVsn, Avsc, emqx_utils_json:encode(NoOutput))
    ),
    ?assertEqual(ok, emqx_client_audit_app:on_config_changed(#{}, NoOutput)),
    ?assertMatch(#{output := #{path := _}}, emqx_client_audit_config:settings()),
    ?assertEqual(ok, emqx_client_audit_app:on_config_changed(#{}, Conf)),
    ?assertMatch(
        #{
            output := #{max_files := 10},
            max_topics := 1024,
            topic_set_reset_ms := 600_000,
            max_queue_bytes := 16777216
        },
        emqx_client_audit_config:settings()
    ).

-doc """
A stop and a start with a client online: the client stays connected, and its
topics are logged again.
""".
t_restart_with_client_online(Config) ->
    Path = ?config(path, Config),
    C = connect(<<"online">>),
    {ok, _} = emqtt:publish(C, <<"r/t">>, <<"x">>, 1),
    _ = wait_lines(Config, 2),
    ok = application:stop(?APP),
    {ok, _} = emqtt:publish(C, <<"stopped">>, <<"x">>, 1),
    ok = application:start(?APP),
    ok = configure(#{}, Path),
    [{ok, _} = emqtt:publish(C, <<"r/t">>, <<"x">>, 1) || _ <- [1, 2]],
    ok = emqtt:disconnect(C),
    ?assertMatch(
        [
            #{<<"event">> := <<"connected">>},
            #{<<"event">> := <<"published">>, <<"topic">> := <<"r/t">>},
            #{<<"event">> := <<"published">>, <<"topic">> := <<"r/t">>},
            #{<<"event">> := <<"disconnected">>}
        ],
        wait_lines(Config, 4)
    ).

-doc "Lines that are in the queue at plugin stop are written.".
t_stop_writes_queue(Config) ->
    ok = sys:suspend(?WRITER),
    push_numbered(1, 1000, 10),
    ok = sys:resume(?WRITER),
    ok = application:stop(?APP),
    ?assertEqual(1000, length(lines(Config))).

%%--------------------------------------------------------------------
%% Overload
%%--------------------------------------------------------------------

-doc """
A blocked writer does not slow down clients. The queue stays inside its limit,
the drops are counted, and a dropped topic is logged at its next publish.
""".
t_overload(Config) ->
    ok = configure(#{<<"max_queue_bytes">> => 2097152}, ?config(path, Config)),
    _ = sys:get_state(?WRITER),
    Block = fun() -> sys:suspend(?WRITER) end,
    Unblock = fun() -> sys:resume(?WRITER) end,
    overload(Block, Unblock, fun() -> lines(Config) end).

-doc "The same as `t_overload`, with a blocked stdout.".
t_overload_stdout(Config) ->
    with_fake_stdout(fun(Device) ->
        Conf = #{<<"output">> => <<"stdout">>, <<"max_queue_bytes">> => 2097152},
        ok = configure(Conf, ?config(path, Config)),
        Block = fun() -> set_fake_stdout(Device, blocked) end,
        Unblock = fun() -> set_fake_stdout(Device, ok) end,
        overload(Block, Unblock, fun() -> stdout_lines(Device) end)
    end).

overload(Block, Unblock, Lines) ->
    ok = Block(),
    C = connect(<<"over">>),
    %% Fill the queue.
    push_numbered(1, 30, 100_000),
    #{dropped := Dropped0} = counters(published),
    ?assert(Dropped0 > 0),
    #{queued_bytes := Queued} = ?QUEUE:info(),
    ?assert(Queued =< 2097152),
    push_numbered(31, 31, 2097152 - Queued - 100),
    %% The client gets each PUBACK while the writer is blocked.
    {Time, _} = timer:tc(fun() ->
        [{ok, _} = emqtt:publish(C, topic(N), <<"x">>, 1) || N <- lists:seq(1, 100)]
    end),
    ?assert(Time < 5_000_000),
    #{dropped := Dropped1} = counters(published),
    ?assert(Dropped1 - Dropped0 >= 99),
    ok = Unblock(),
    ?assertMatch(#{queued_bytes := 0}, idle_info()),
    {ok, _} = emqtt:publish(C, topic(100), <<"x">>, 1),
    ?retry(100, 50, ?assert(lists:member(topic(100), topics(Lines())))),
    ok = emqtt:disconnect(C).

-doc "A line is not encoded when the queue has almost no free space.".
t_full_queue_skips_encoding(Config) ->
    Max = 2097152,
    ok = configure(#{<<"max_queue_bytes">> => Max}, ?config(path, Config)),
    ok = sys:suspend(?WRITER),
    ok = ?QUEUE:push(published, fun() -> binary:copy(<<"\n">>, Max - 52) end),
    Self = self(),
    Encode = fun() ->
        Self ! encoded,
        binary:copy(<<"x">>, 300)
    end,
    [?assertEqual(dropped, ?QUEUE:push(published, Encode)) || _ <- lists:seq(1, 1000)],
    ?assertNotReceive(encoded, 0),
    ?assertMatch(#{queued_bytes := B} when B =:= Max - 52, ?QUEUE:info()),
    ?assertMatch(#{dropped := 1000}, counters(published)),
    ok = sys:resume(?WRITER),
    ?assertMatch(#{queued_bytes := 0}, idle_info()),
    ok = ?QUEUE:push(published, Encode),
    ?assertReceive(encoded).

-doc "After a crash of the writer, its lost lines count as dropped and the queue is empty.".
t_writer_crash(Config) ->
    Writer = whereis(?WRITER),
    ok = sys:suspend(Writer),
    push_numbered(1, 10, 10),
    ?assertMatch(#{queued_bytes := B} when B > 0, ?QUEUE:info()),
    exit(Writer, kill),
    ?retry(50, 100, ?assert(is_pid(whereis(?WRITER)) andalso whereis(?WRITER) =/= Writer)),
    ?assertMatch(#{queued_bytes := 0}, idle_info()),
    ?assertMatch(#{dropped := 10, logged := 0}, counters(published)),
    push_numbered(11, 11, 10),
    ?assertMatch([#{<<"n">> := 11}], wait_lines(Config, 1)).

-doc "A line that is sent while no writer runs counts as dropped.".
t_no_writer(_Config) ->
    ok = supervisor:terminate_child(emqx_client_audit_sup, ?WRITER),
    push_numbered(1, 5, 10),
    ?assertMatch(#{dropped := 5}, counters(published)),
    ?assertMatch(#{queued_bytes := 0}, ?QUEUE:info()),
    {ok, _} = supervisor:restart_child(emqx_client_audit_sup, ?WRITER).

%%--------------------------------------------------------------------
%% Cost and CLI
%%--------------------------------------------------------------------

-doc "The topic set of a connection at the default cap stays small.".
t_topic_set_memory(Config) ->
    ok = emqx_client_audit_app:on_config_changed(#{}, #{
        <<"file">> => #{<<"path">> => list_to_binary(?config(path, Config))}
    }),
    [ok = ?APP:on_publish(message(<<"mem">>, topic(N))) || N <- lists:seq(1, 1024)],
    Bytes = erts_debug:flat_size(get(?APP)) * erlang:system_info(wordsize),
    ct:pal("topic set: ~b bytes for 1024 topics, ~.1f bytes per topic", [Bytes, Bytes / 1024]),
    ?assert(Bytes < 48 * 1024),
    %% After the disconnect, the set is packed.
    ClientInfo = #{
        protocol => mqtt,
        clientid => <<"mem">>,
        username => undefined,
        peerhost => {127, 0, 0, 1},
        peerport => 1234
    },
    ok = ?APP:on_disconnected(ClientInfo, normal, #{}),
    ?assert(erlang:external_size(get(?APP)) < 5 * 1024),
    %% The packed set still has all topics.
    _ = wait_lines(Config, 1025),
    [ok = ?APP:on_publish(message(<<"mem">>, topic(N))) || N <- lists:seq(1, 1024)],
    _ = idle_info(),
    ?assertEqual(1025, length(lines(Config))),
    erase(?APP).

-doc "The status command prints the output and the counters.".
t_cli_status(Config) ->
    push_numbered(1, 3, 10),
    _ = wait_lines(Config, 3),
    Out = cli_status(),
    ?assertMatch({match, _}, re:run(Out, "configured output: file .*activity.log")),
    ?assertMatch({match, _}, re:run(Out, "active output: file .*activity.log")),
    ?assertMatch({match, _}, re:run(Out, "published +3 +0 +0")).

cli_status() ->
    ok = meck:new(emqx_ctl, [passthrough, no_link]),
    on_exit(fun() -> meck:unload(emqx_ctl) end),
    Self = self(),
    ok = meck:expect(emqx_ctl, print, fun(Fmt, Args) ->
        Self ! {out, io_lib:format(Fmt, Args)},
        ok
    end),
    ok = emqx_ctl:run_command(["client_audit", "status"]),
    Out = iolist_to_binary(collect_out()),
    ct:pal("~ts", [Out]),
    Out.

%%--------------------------------------------------------------------
%% Helpers
%%--------------------------------------------------------------------

on_exit(Fun) ->
    emqx_common_test_helpers:on_exit(Fun).

%% The plugin starts with the default path. Keep that file in the CT directory. Return the
%% old value for `restore_log_dir/1'.
set_log_dir(Config) ->
    Old = os:getenv("EMQX_LOG_DIR"),
    true = os:putenv("EMQX_LOG_DIR", ?config(priv_dir, Config)),
    Old.

restore_log_dir(false) ->
    true = os:unsetenv("EMQX_LOG_DIR"),
    ok;
restore_log_dir(Old) ->
    true = os:putenv("EMQX_LOG_DIR", Old),
    ok.

configure(Overrides, Path) ->
    Conf = maps:merge(
        #{<<"file">> => #{<<"path">> => iolist_to_binary(Path)}},
        Overrides
    ),
    emqx_client_audit_app:on_config_changed(#{}, Conf).

%% The config has minutes, which is too long for a test.
set_topic_set_reset_ms(Ms) ->
    Settings = emqx_client_audit_config:settings(),
    persistent_term:put(emqx_client_audit_config, Settings#{topic_set_reset_ms := Ms}).

file_config(Path, File) ->
    configure(#{<<"file">> => File#{<<"path">> => iolist_to_binary(Path)}}, Path).

connect(ClientId) ->
    connect(ClientId, #{}).

connect(ClientId, Opts) ->
    {ok, C} = emqtt:start_link(
        maps:merge(#{clientid => ClientId, port => ?TCP_PORT, proto_ver => v5}, Opts)
    ),
    true = unlink(C),
    {ok, _} = emqtt:connect(C),
    C.

message(ClientId, Topic) ->
    message(ClientId, Topic, {127, 0, 0, 1}).

message(ClientId, Topic, Host) ->
    Headers = #{protocol => mqtt, peername => {Host, 1234}, username => undefined},
    emqx_message:make(ClientId, 0, Topic, <<"payload">>, #{}, Headers).

topic(N) ->
    <<"topic/", (integer_to_binary(N))/binary>>.

%% Push lines with a sequence number and about `Size' bytes of filler.
push_numbered(From, To, Size) ->
    Filler = binary:copy(<<"x">>, Size),
    lists:foreach(
        fun(N) ->
            _ = ?QUEUE:push(published, fun() ->
                io_lib:format("{\"n\":~b,\"f\":\"~s\"}~n", [N, Filler])
            end)
        end,
        lists:seq(From, To)
    ).

counters(Type) ->
    #{events := Events} = ?QUEUE:info(),
    proplists:get_value(Type, Events).

%% Number of lines that are logged, dropped or failed
resolved() ->
    #{events := Events} = ?QUEUE:info(),
    lists:sum([lists:sum(maps:values(Counters)) || {_Type, Counters} <- Events]).

%% Info when the writer is idle
idle_info() ->
    _ = sys:get_state(?WRITER),
    ?QUEUE:info().

lines(Config) ->
    read_lines(?config(path, Config)).

read_lines(Path) ->
    case file:read_file(Path) of
        {ok, Content} -> decode_lines(Content);
        {error, enoent} -> []
    end.

decode_lines(Content) ->
    [json:decode(L) || L <- binary:split(Content, <<"\n">>, [global, trim_all])].

events(Config, Event) ->
    [L || #{<<"event">> := E} = L <- lines(Config), E =:= Event].

published(Config) ->
    events(Config, <<"published">>).

numbers(Lines) ->
    [N || #{<<"n">> := N} <- Lines].

topics(Lines) ->
    [T || #{<<"topic">> := T} <- Lines].

wait_lines(Config, N) ->
    ?retry(100, 50, begin
        Lines = lines(Config),
        ?assertEqual(N, length(Lines), Lines),
        Lines
    end).

wait_events(Config, Event, N) ->
    ?retry(100, 50, begin
        Lines = events(Config, Event),
        ?assertEqual(N, length(Lines), Lines),
        Lines
    end).

list_dir(Path) ->
    {ok, Files} = file:list_dir(filename:dirname(Path)),
    lists:sort(Files).

collect_out() ->
    receive
        {out, Data} -> [Data | collect_out()]
    after 0 -> []
    end.

%% Point the stdout output at a process that keeps what the writer prints. In the mode
%% `blocked', the process does not answer. In the mode `error', it answers with an error.
with_fake_stdout(Fun) ->
    Device = spawn_link(fun() -> fake_stdout_loop(ok, <<>>) end),
    ok = application:set_env(?APP, stdout_device, Device),
    try
        Fun(Device)
    after
        ok = application:unset_env(?APP, stdout_device),
        unlink(Device),
        exit(Device, kill)
    end.

fake_stdout_loop(Mode, Out) ->
    receive
        {io_request, From, Ref, {put_chars, unicode, Data}} when Mode =:= ok ->
            From ! {io_reply, Ref, ok},
            fake_stdout_loop(Mode, iolist_to_binary([Out, Data]));
        {io_request, From, Ref, _Request} when Mode =:= error ->
            From ! {io_reply, Ref, {error, eio}},
            fake_stdout_loop(Mode, Out);
        {get, From} ->
            From ! {self(), Out},
            fake_stdout_loop(Mode, Out);
        {set, From, NewMode} ->
            From ! {self(), ok},
            fake_stdout_loop(NewMode, Out)
    end.

stdout_lines(Device) ->
    decode_lines(call_fake_stdout(Device, {get, self()})).

set_fake_stdout(Device, Mode) ->
    call_fake_stdout(Device, {set, self(), Mode}).

call_fake_stdout(Device, Request) ->
    Device ! Request,
    receive
        {Device, Reply} -> Reply
    after 5_000 -> error(timeout)
    end.
