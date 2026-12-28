%%--------------------------------------------------------------------
%% Copyright (c) 2020-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_retainer_mqtt_v5_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").

all() -> emqx_common_test_helpers:all(?MODULE).

init_per_suite(Config) ->
    Apps = emqx_cth_suite:start(
        [emqx, emqx_conf, emqx_retainer_SUITE:emqx_retainer_app_spec()],
        #{work_dir => emqx_cth_suite:work_dir(Config)}
    ),
    [{suite_apps, Apps} | Config].

end_per_suite(Config) ->
    emqx_cth_suite:stop(?config(suite_apps, Config)).

client_info(Key, Client) ->
    maps:get(Key, maps:from_list(emqtt:info(Client)), undefined).

receive_messages(Count) ->
    receive_messages(Count, []).

receive_messages(0, Msgs) ->
    Msgs;
receive_messages(Count, Msgs) ->
    receive
        {publish, Msg} ->
            receive_messages(Count - 1, [Msg | Msgs]);
        _Other ->
            receive_messages(Count, Msgs)
    after 300 ->
        Msgs
    end.

receive_disconnect_reasoncode() ->
    receive
        {disconnected, ReasonCode, _} -> ReasonCode;
        _Other -> receive_disconnect_reasoncode()
    after 100 ->
        error("no disconnect packet")
    end.

clean_retained(Topic) ->
    {ok, Clean} = emqtt:start_link([{clean_start, true}]),
    {ok, _} = emqtt:connect(Clean),
    {ok, _} = emqtt:publish(Clean, Topic, #{}, <<"">>, [{qos, qos2}, {retain, true}]),
    ok = emqtt:disconnect(Clean).

%%--------------------------------------------------------------------
%% Publish
%%--------------------------------------------------------------------

-doc """
A retained publish with a zero Message Expiry Interval is acknowledged as
success, is not dispatched to a live subscriber, is not stored, and
deletes the retained message it would have replaced, for both a
non-empty and an empty payload. A non-retained zero-expiry QoS 2
publish is likewise acknowledged and not dispatched.
""".
t_retained_zero_message_expiry_interval(_) ->
    Topic = <<"Topic/ZeroExpiry">>,
    clean_retained(Topic),
    {ok, Pub} = emqtt:start_link([{proto_ver, v5}]),
    {ok, _} = emqtt:connect(Pub),
    {ok, _} = emqtt:publish(
        Pub, Topic, #{}, <<"old retained">>, [{qos, 1}, {retain, true}]
    ),
    {ok, Sub} = emqtt:start_link([{proto_ver, v5}]),
    {ok, _} = emqtt:connect(Sub),
    {ok, _, _} = emqtt:subscribe(Sub, Topic, 1),
    [Old] = receive_messages(1),
    ?assertEqual(<<"old retained">>, maps:get(payload, Old)),
    {ok, _} = emqtt:publish(
        Pub,
        Topic,
        #{'Message-Expiry-Interval' => 0},
        <<"expired retained">>,
        [{qos, 1}, {retain, true}]
    ),
    {ok, _} = emqtt:publish(
        Pub,
        Topic,
        #{'Message-Expiry-Interval' => 0},
        <<"expired live">>,
        [{qos, 2}, {retain, false}]
    ),
    ?assertEqual([], receive_messages(1)),
    %% Store a retained message again, then clear it with an empty
    %% zero-expiry retained publish: it must delete the retained
    %% message without being dispatched to the live subscriber.
    {ok, _} = emqtt:publish(
        Pub, Topic, #{}, <<"old retained again">>, [{qos, 1}, {retain, true}]
    ),
    [OldAgain] = receive_messages(1),
    ?assertEqual(<<"old retained again">>, maps:get(payload, OldAgain)),
    {ok, _} = emqtt:publish(
        Pub,
        Topic,
        #{'Message-Expiry-Interval' => 0},
        <<>>,
        [{qos, 1}, {retain, true}]
    ),
    ?assertEqual([], receive_messages(1)),
    ok = emqtt:disconnect(Pub),
    ok = emqtt:disconnect(Sub),
    {ok, Sub2} = emqtt:start_link([{proto_ver, v5}]),
    {ok, _} = emqtt:connect(Sub2),
    {ok, _, _} = emqtt:subscribe(Sub2, Topic, 1),
    ?assertEqual([], receive_messages(1)),
    ok = emqtt:disconnect(Sub2).

t_publish_retain_message(_) ->
    Topic = <<"Topic/A">>,

    {ok, Client1} = emqtt:start_link([{proto_ver, v5}]),
    {ok, _} = emqtt:connect(Client1),
    {ok, _} = emqtt:publish(
        Client1,
        Topic,
        #{},
        <<"retained message">>,
        [{qos, 2}, {retain, true}]
    ),
    {ok, _} = emqtt:publish(
        Client1,
        Topic,
        #{},
        <<"new retained message">>,
        [{qos, 2}, {retain, true}]
    ),
    {ok, _} = emqtt:publish(
        Client1,
        Topic,
        #{},
        <<"not retained message">>,
        [{qos, 2}, {retain, false}]
    ),
    {ok, _, [2]} = emqtt:subscribe(Client1, Topic, 2),

    [Msg] = receive_messages(3),
    %% [MQTT-3.3.1-5] [MQTT-3.3.1-8]
    ?assertEqual(<<"new retained message">>, maps:get(payload, Msg)),

    {ok, _, [0]} = emqtt:unsubscribe(Client1, Topic),
    {ok, _} = emqtt:publish(Client1, Topic, #{}, <<"">>, [{qos, 2}, {retain, true}]),
    {ok, _, [2]} = emqtt:subscribe(Client1, Topic, 2),

    %% [MQTT-3.3.1-6] [MQTT-3.3.1-7]
    ?assertEqual(0, length(receive_messages(1))),

    ok = emqtt:disconnect(Client1).

t_publish_message_expiry_interval(_) ->
    {ok, Client1} = emqtt:start_link([{proto_ver, v5}]),
    {ok, _} = emqtt:connect(Client1),
    {ok, _} = emqtt:publish(
        Client1,
        <<"topic/A">>,
        #{'Message-Expiry-Interval' => 1},
        <<"retained message">>,
        [{qos, 1}, {retain, true}]
    ),
    {ok, _} = emqtt:publish(
        Client1,
        <<"topic/B">>,
        #{'Message-Expiry-Interval' => 1},
        <<"retained message">>,
        [{qos, 2}, {retain, true}]
    ),
    {ok, _} = emqtt:publish(
        Client1,
        <<"topic/C">>,
        #{'Message-Expiry-Interval' => 10},
        <<"retained message">>,
        [{qos, 1}, {retain, true}]
    ),
    {ok, _} = emqtt:publish(
        Client1,
        <<"topic/D">>,
        #{'Message-Expiry-Interval' => 10},
        <<"retained message">>,
        [{qos, 2}, {retain, true}]
    ),
    timer:sleep(1500),
    {ok, _, [2]} = emqtt:subscribe(Client1, <<"topic/+">>, 2),
    Msgs = receive_messages(6),
    %% [MQTT-3.3.2-5]
    ?assertEqual(2, length(Msgs)),

    L = lists:map(
        fun(Msg) ->
            MessageExpiryInterval = maps:get(
                'Message-Expiry-Interval',
                maps:get(properties, Msg)
            ),
            MessageExpiryInterval < 10
        end,
        Msgs
    ),
    %% [MQTT-3.3.2-6]
    ?assertEqual(2, length(L)),

    ok = emqtt:disconnect(Client1),
    clean_retained(<<"topic/C">>),
    clean_retained(<<"topic/D">>).

%%--------------------------------------------------------------------
%% Subsctibe
%%--------------------------------------------------------------------

t_subscribe_retain_handing(_) ->
    {ok, Client1} = emqtt:start_link([{proto_ver, v5}]),
    {ok, _} = emqtt:connect(Client1),
    ok = emqtt:publish(
        Client1,
        <<"topic/A">>,
        #{},
        <<"retained message">>,
        [{qos, 0}, {retain, true}]
    ),
    {ok, _} = emqtt:publish(
        Client1,
        <<"topic/B">>,
        #{},
        <<"retained message">>,
        [{qos, 1}, {retain, true}]
    ),
    {ok, _} = emqtt:publish(
        Client1,
        <<"topic/C">>,
        #{},
        <<"retained message">>,
        [{qos, 2}, {retain, true}]
    ),

    timer:sleep(200),

    {ok, _, [2]} = emqtt:subscribe(Client1, #{}, [{<<"topic/+">>, [{rh, 1}, {qos, 2}]}]),
    %% [MQTT-3.3.1-10]
    ?assertEqual(3, length(receive_messages(3))),

    {ok, _, [2]} = emqtt:subscribe(Client1, #{}, [{<<"topic/+">>, [{rh, 2}, {qos, 2}]}]),
    %% [MQTT-3.3.1-11]
    ?assertEqual(0, length(receive_messages(3))),

    {ok, _, [2]} = emqtt:subscribe(Client1, #{}, [{<<"topic/+">>, [{rh, 0}, {qos, 2}]}]),
    %% [MQTT-3.3.1-9]
    ?assertEqual(3, length(receive_messages(3))),

    {ok, _, [2]} = emqtt:subscribe(Client1, #{}, [{<<"topic/+">>, [{rh, 1}, {qos, 2}]}]),
    %% [MQTT-3.3.1-10]
    ?assertEqual(0, length(receive_messages(3))),

    {ok, _, [2]} = emqtt:subscribe(Client1, #{}, [{<<"topic/+">>, [{rh, 0}, {qos, 2}]}]),
    %% [MQTT-3.8.4-4]
    ?assertEqual(3, length(receive_messages(3))),

    ok = emqtt:disconnect(Client1),
    clean_retained(<<"topic/A">>),
    clean_retained(<<"topic/B">>),
    clean_retained(<<"topic/C">>).

t_subscribe_wildcard_caps_retained_qos(_) ->
    Topic = <<"retainer/qos/1">>,
    TopicFilter = <<"retainer/qos/+">>,

    {ok, Client} = emqtt:start_link([{proto_ver, v5}]),
    {ok, _} = emqtt:connect(Client),
    {ok, _} = emqtt:publish(
        Client,
        Topic,
        #{},
        <<"retained message">>,
        [{qos, 2}, {retain, true}]
    ),

    {ok, _, [0]} = emqtt:subscribe(Client, #{}, [{TopicFilter, [{rh, 0}, {qos, 0}]}]),
    [Msg] = receive_messages(1),
    ?assertEqual(Topic, maps:get(topic, Msg)),
    ?assertEqual(<<"retained message">>, maps:get(payload, Msg)),
    ?assertEqual(0, maps:get(qos, Msg)),

    ok = emqtt:disconnect(Client),
    clean_retained(Topic).
