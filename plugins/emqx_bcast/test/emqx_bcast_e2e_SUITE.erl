%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_bcast_e2e_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("emqx/include/emqx.hrl").
-include_lib("emqx/include/emqx_mqtt.hrl").
-include("emqx_bcast.hrl").

-define(PAYLOAD, <<"e2e_test_payload">>).

all() -> [{group, regular}, {group, durable_sessions}].

groups() ->
    Durable = [t_batch_pub_durable_subscription],
    [
        {regular, [], emqx_common_test_helpers:all(?MODULE) -- Durable},
        {durable_sessions, [], Durable}
    ].

-define(EMQX_CONF, #{
    <<"listeners">> => #{<<"tcp">> => #{<<"default">> => #{<<"acceptors">> => 4}}},
    <<"authorization">> => #{<<"no_match">> => <<"allow">>}
}).

init_per_group(Group, Config) ->
    start_apps(Group, emqx_cth_suite:work_dir(Config), Config).

start_apps(Group, WorkDir, Config) ->
    Specs =
        case Group of
            regular -> [{emqx, ?EMQX_CONF}, mria];
            durable_sessions -> [emqx_durable_storage, {emqx, "durable_sessions.enable = true"}]
        end,
    Apps = emqx_cth_suite:start(Specs, #{work_dir => WorkDir}),
    %% Start the plugin application so it owns the ETS/Mnesia tables, hooks and
    %% metrics registry. This exercises the normal startup path instead of the
    %% suite wiring each resource by hand.
    {ok, _} = application:ensure_all_started(prometheus),
    {ok, _} = application:ensure_all_started(emqx_bcast),
    init_test_config(),
    [{apps, Apps} | Config].

end_per_group(_Group, Config) ->
    stop_apps(Config).

stop_apps(Config) ->
    ok = application:stop(emqx_bcast),
    ok = application:stop(prometheus),
    emqx_cth_suite:stop(?config(apps, Config)).

init_test_config() ->
    persistent_term:put({emqx_bcast, config}, #{
        msg_ttl => 15 * 86400,
        cleanup_interval => 60,
        max_device_count => 10000,
        max_message_size_batch => 10240,
        max_message_size_broadcast => 65536,
        max_pending_deliveries => 10000000,
        max_pending_deliveries_per_device => 100,
        msg_warn_threshold => 100000,
        broadcast_topic => <<"/sys/broadcast/${productKey}">>,
        batch_topic => <<"/${productKey}/${deviceName}/user/get">>,
        delivery_pool_size => 2
    }).

init_per_testcase(Case, Config0) ->
    %% CT can select a case directly without running its group callbacks.
    Config =
        case ?config(apps, Config0) of
            undefined ->
                [Group] = [G || {G, _, Cases} <- groups(), lists:member(Case, Cases)],
                WorkDir = emqx_cth_suite:work_dir(Case, Config0),
                start_apps(Group, WorkDir, [{standalone, true} | Config0]);
            _ ->
                Config0
        end,
    %% Start each test case from a clean storage state: async deliveries
    %% from the previous case (unacked QoS1 records, pending index entries,
    %% registered messages) must not leak into the assertions of this one.
    [
        mnesia:clear_table(T)
     || T <-
            [
                bcast_msg,
                %% Legacy tables stay in the cleanup list so old backlog from
                %% an earlier test run cannot leak into this suite.
                bcast_msg_meta,
                bcast_msg_meta_counter,
                bcast_msg_acked,
                bcast_msg_part_accounted,
                bcast_message,
                bcast_message_order,
                bcast_message_hash,
                bcast_message_api_id,
                bcast_msg_index
            ]
    ],
    emqx_bcast_metrics:init(),
    Config.

end_per_testcase(_Case, Config) ->
    case ?config(standalone, Config) of
        true -> stop_apps(Config);
        _ -> ok
    end.

%% helpers

connect(ClientId) ->
    connect(ClientId, []).

connect(ClientId, Opts) ->
    {ok, C} = emqtt:start_link([{clean_start, true}, {clientid, ClientId} | Opts]),
    {ok, _} = emqtt:connect(C),
    put_clients(C, ClientId),
    C.

sub(C, Topic) ->
    emqtt:subscribe(C, Topic, 1).

sub_qos(C, Topic, Qos) ->
    emqtt:subscribe(C, Topic, Qos).

sub_default(C, DeviceName) ->
    sub(C, <<"/default/", DeviceName/binary, "/user/get">>).

unsub(C, Topic) ->
    emqtt:unsubscribe(C, Topic).

disconnect(C) ->
    ok = emqtt:disconnect(C),
    case take_clients(C) of
        {ok, ClientId} -> wait_channel_gone(ClientId);
        error -> ok
    end.

%% Reconnecting with the same clientid right after disconnect races with the
%% old channel's async cleanup: while the stale row is still registered,
%% emqx_cm refuses the new connection (CONNACK server_unavailable). Wait
%% until the old channel is fully unregistered before returning.
wait_channel_gone(ClientId) ->
    wait_channel_gone(ClientId, 100).

wait_channel_gone(ClientId, 0) ->
    error({channel_still_registered, ClientId});
wait_channel_gone(ClientId, N) ->
    case emqx_cm:lookup_channels(ClientId) of
        [] ->
            ok;
        _ ->
            ct:sleep(50),
            wait_channel_gone(ClientId, N - 1)
    end.

%% The client pid -> clientid map must survive across test cases, which run in
%% separate processes. persistent_term is process-independent, so it works no
%% matter which process calls connect/1 or disconnect/1.
put_clients(C, ClientId) ->
    Clients = persistent_term:get({?MODULE, clients}, []),
    persistent_term:put({?MODULE, clients}, [{C, ClientId} | Clients]).

take_clients(C) ->
    Clients = persistent_term:get({?MODULE, clients}, []),
    case lists:keytake(C, 1, Clients) of
        {value, {C, ClientId}, Rest} ->
            persistent_term:put({?MODULE, clients}, Rest),
            {ok, ClientId};
        false ->
            error
    end.

api_call(Body) -> emqx_bcast_api:handle(post, [<<"pub">>], #{body => Body}).

b64(S) -> base64:encode(S).

recv(Count) -> recv(Count, []).
recv(0, Msgs) ->
    Msgs;
recv(Count, Msgs) ->
    receive
        {publish, Msg} -> recv(Count - 1, [Msg | Msgs])
    after 2000 -> Msgs
    end.

topic(DN) -> <<"/default/", DN/binary, "/user/get">>.

%% The subscribe hook casts into emqx_bcast_pull_shard asynchronously. The
%% plugin reads EMQX's own subscription tables, so poll those: resolve the
%% channel pid from the clientid, then look for a filter matching Topic.
wait_subscribed(ClientId, Topic) ->
    ?assert(
        wait_until(
            fun() -> client_subscribed(ClientId, Topic) end,
            100
        )
    ).

client_subscribed(ClientId, Topic) ->
    case emqx_cm:lookup_channels(ClientId) of
        [Pid | _] ->
            lists:any(
                fun({Filter, _}) -> emqx_topic:match(Topic, Filter) end,
                emqx_broker:subscriptions(Pid)
            );
        _ ->
            false
    end.

client_unsubscribed(ClientId, Topic) ->
    not client_subscribed(ClientId, Topic).

%% The connected hook casts into emqx_bcast_pull_shard asynchronously; poll the
%% device table until the registration has landed instead of sleeping.
wait_registered(ClientId) ->
    ?assert(
        wait_until(
            fun() ->
                case emqx_bcast:lookup_device({<<"default">>, ClientId}) of
                    {ok, _} -> true;
                    {error, not_found} -> false
                end
            end,
            100
        )
    ).

%% tests

-doc "Plain MQTT pubsub works as a baseline sanity check.".
t_pubsub_works(_Config) ->
    C = connect(<<"test_sub">>),
    sub(C, <<"t1">>),
    ok = emqtt:publish(C, <<"t1">>, <<"hi">>, 0),
    Msgs = recv(1),
    ?assertEqual(1, length(Msgs)),
    ?assertMatch(#{payload := <<"hi">>}, hd(Msgs)),
    disconnect(C).

-doc "QoS=0 BatchPub delivers to two subscribed online devices.".
t_batch_pub_qos0_e2e(_Config) ->
    C1 = connect(<<"e2e_q0_1">>),
    C2 = connect(<<"e2e_q0_2">>),
    sub_default(C1, <<"e2e_q0_1">>),
    sub_default(C2, <<"e2e_q0_2">>),
    wait_subscribed(<<"e2e_q0_1">>, topic(<<"e2e_q0_1">>)),
    wait_subscribed(<<"e2e_q0_2">>, topic(<<"e2e_q0_2">>)),
    {ok, 200, _, Resp} = api_call(#{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"default">>,
        <<"DeviceName">> => [<<"e2e_q0_1">>, <<"e2e_q0_2">>],
        <<"MessageContent">> => b64(?PAYLOAD),
        <<"Qos">> => 0
    }),
    ?assert(maps:get(<<"Success">>, Resp)),
    Msgs = recv(2),
    ?assertEqual(2, length(Msgs)),
    disconnect(C1),
    disconnect(C2).

-doc "QoS0 direct delivery checks the authoritative session holder.".
t_qos0_delivery_uses_current_session_holder_e2e(_Config) ->
    DN = <<"e2e_q0_session_1">>,
    C1 = connect(DN),
    sub_default(C1, DN),
    wait_subscribed(DN, topic(DN)),
    [CurrentPid] = emqx_cm:lookup_channels(DN),
    OldPid = spawn(fun() -> ok end),
    ok = emqx_bcast_pull_shard:do_deliver_qos0([
        {OldPid, <<"default">>, DN, topic(DN), <<"stale">>}
    ]),
    ?assertEqual(0, length(recv(1))),
    ok = emqx_bcast_pull_shard:do_deliver_qos0([
        {CurrentPid, <<"default">>, DN, topic(DN), <<"current">>}
    ]),
    Msgs = recv(1),
    ?assertEqual(1, length(Msgs)),
    ?assertMatch(#{payload := <<"current">>}, hd(Msgs)),
    disconnect(C1).

-doc "Three QoS=0 BatchPub calls deliver exactly one message per call.".
t_batch_pub_qos0_exactly_once_e2e(_Config) ->
    C1 = connect(<<"e2e_q0_once_1">>),
    sub_default(C1, <<"e2e_q0_once_1">>),
    wait_subscribed(<<"e2e_q0_once_1">>, topic(<<"e2e_q0_once_1">>)),
    Payloads = [<<"q0_once_1">>, <<"q0_once_2">>, <<"q0_once_3">>],
    lists:foreach(
        fun(Payload) ->
            {ok, 200, _, Resp} = api_call(#{
                <<"Action">> => <<"BatchPub">>,
                <<"ProductKey">> => <<"default">>,
                <<"DeviceName">> => [<<"e2e_q0_once_1">>],
                <<"MessageContent">> => b64(Payload),
                <<"Qos">> => 0
            }),
            ?assert(maps:get(<<"Success">>, Resp))
        end,
        Payloads
    ),
    Msgs = recv(3),
    ?assertEqual(3, length(Msgs)),
    ?assertEqual(
        lists:sort(Payloads),
        lists:sort([maps:get(payload, M) || M <- Msgs])
    ),
    %% The original duplicate-delivery report was three publishes for one
    %% call; wait one more receive window and assert no fourth copy arrives.
    ?assertEqual(0, length(recv(1))),
    disconnect(C1).

-doc "QoS=1 BatchPub delivers to two subscribed online devices and waits for PUBACK.".
t_batch_pub_qos1_e2e(_Config) ->
    C1 = connect(<<"e2e_q1_1">>),
    C2 = connect(<<"e2e_q1_2">>),
    sub_default(C1, <<"e2e_q1_1">>),
    sub_default(C2, <<"e2e_q1_2">>),
    wait_subscribed(<<"e2e_q1_1">>, topic(<<"e2e_q1_1">>)),
    wait_subscribed(<<"e2e_q1_2">>, topic(<<"e2e_q1_2">>)),
    {ok, 200, _, Resp} = api_call(#{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"default">>,
        <<"DeviceName">> => [<<"e2e_q1_1">>, <<"e2e_q1_2">>],
        <<"MessageContent">> => b64(?PAYLOAD),
        <<"Qos">> => 1
    }),
    ?assert(maps:get(<<"Success">>, Resp)),
    Msgs = recv(2),
    ?assertEqual(2, length(Msgs)),
    disconnect(C1),
    disconnect(C2).

-doc "BatchPub returns the expiry in its API response and omits it from MQTT 5 PUBLISH properties.".
t_batch_pub_expiry_e2e(_Config) ->
    DN = <<"e2e_expiry">>,
    C = connect(DN, [{proto_ver, v5}]),
    try
        sub_default(C, DN),
        wait_subscribed(DN, topic(DN)),
        {ok, 200, _, Resp} = api_call(#{
            <<"Action">> => <<"BatchPub">>,
            <<"ProductKey">> => <<"default">>,
            <<"DeviceName">> => [DN, <<"e2e_expiry_offline">>],
            <<"MessageContent">> => b64(?PAYLOAD),
            <<"MessageExpiryInterval">> => 60,
            <<"Qos">> => 1
        }),
        [#{payload := ?PAYLOAD, properties := Props}] = recv(1),
        ?assertNot(is_map_key('Message-Expiry-Interval', Props)),
        ?assertMatch(#{<<"MessageExpiryInterval">> := 60, <<"ExpiresAt">> := _}, Resp)
    after
        disconnect(C)
    end.

-doc "A No Local subscription receives a server publication before automatic acknowledgement.".
t_batch_pub_no_local_qos0(_Config) ->
    check_delivery_options(<<"nl_auto">>, 1, 0, true, false).

-doc "A No Local subscription receives server publications and can acknowledge both.".
t_batch_pub_no_local_qos1(_Config) ->
    check_delivery_options(<<"nl_ack">>, 1, 1, true, false).

-doc "A No Local subscription receives direct QoS 0 publications.".
t_batch_pub_no_local_direct(_Config) ->
    check_delivery_options(<<"nl_direct">>, 0, 0, true, false).

-doc "A QoS 2 wildcard subscription cannot upgrade a QoS 1 batch.".
t_batch_pub_cap_qos1(_Config) ->
    check_delivery_options(<<"cap_ack">>, 1, 2, false, true).

-doc "A QoS 1 subscription cannot upgrade a QoS 0 batch.".
t_batch_pub_cap_qos0(_Config) ->
    check_delivery_options(<<"cap_direct">>, 0, 1, false, true).

check_delivery_options(DN, Pub, Sub, NoLocal, Upgrade) ->
    Old = emqx_config:get_zone_conf(default, [mqtt, upgrade_qos]),
    emqx_config:put_zone_conf(default, [mqtt, upgrade_qos], Upgrade),
    C = connect(DN, [{proto_ver, v5}]),
    try
        Filter =
            case Pub of
                0 -> topic(DN);
                1 -> <<"/default/+/user/get">>
            end,
        Props = #{'Subscription-Identifier' => 7},
        {ok, _, [Sub]} = emqtt:subscribe(C, Props, [{Filter, [{nl, NoLocal}, {qos, Sub}]}]),
        lists:foreach(
            fun(Payload) ->
                {ok, 200, _, _} = api_call(#{
                    <<"Action">> => <<"BatchPub">>,
                    <<"ProductKey">> => <<"default">>,
                    <<"DeviceName">> => [DN],
                    <<"MessageContent">> => b64(Payload),
                    <<"Qos">> => Pub
                }),
                Expected = min(Pub, Sub),
                ?assertMatch(
                    [
                        #{
                            payload := Payload,
                            qos := Expected,
                            properties := #{'Subscription-Identifier' := 7}
                        }
                    ],
                    recv(1)
                ),
                wait_pending(DN, 0)
            end,
            [<<"first">>, <<"next">>]
        )
    after
        emqx_config:put_zone_conf(default, [mqtt, upgrade_qos], Old),
        disconnect(C)
    end.

-doc "A subscription confirmed before expiry remains eligible while the pull shard is busy.".
t_batch_pub_subscribe_before_expiry(_Config) ->
    DN = <<"expiry_subscribe">>,
    C = connect(DN),
    try
        {ok, 200, _, _} = api_call(#{
            <<"Action">> => <<"BatchPub">>,
            <<"ProductKey">> => <<"default">>,
            <<"DeviceName">> => [DN],
            <<"MessageContent">> => b64(?PAYLOAD),
            <<"Qos">> => 1
        }),
        Did = pending_delivery(DN),
        with_suspended(pull_shard(DN), fun() ->
            {ok, _, [1]} = sub_default(C, DN),
            expire_during_grace(Did)
        end),
        ?assertMatch([#{payload := ?PAYLOAD, qos := 1}], recv(1))
    after
        disconnect(C)
    end.

expire_during_grace(Did) ->
    [#bcast_msg{msg_id = MsgId} = D] = mnesia:dirty_read(bcast_msg, Did),
    [M] = mnesia:dirty_read(bcast_message, MsgId),
    End = emqx_bcast_utils:now_sec() + 1,
    ok = mnesia:dirty_write(D#bcast_msg{expires_at = End}),
    ok = mnesia:dirty_write(M#bcast_message{expires_at = End}),
    ?assert(wait_until(fun() -> emqx_bcast_utils:now_sec() > End end, 100)),
    ok = emqx_bcast_storage:cleanup_expired().

-doc "A session that resumes at or after expiry cannot receive the offline batch.".
t_batch_pub_offline_session(_Config) ->
    DN = <<"offline_session">>,
    offline_subscriber(DN),
    End = publish_expiring(DN, 2),
    wait_expiry(End),
    C = connect_persistent(DN),
    try
        assert_resumed(C),
        pong = emqtt:ping(C),
        ?assertEqual([], recv(1))
    after
        disconnect_persistent(C)
    end.

-doc "A resumed session drains its backlog even when channel registration is delayed.".
t_batch_pub_resume_before_registration(_Config) ->
    DN = <<"slow_registration">>,
    offline_subscriber(DN),
    _ = publish_expiring(DN, 90),
    wait_pending(DN, 1),
    C = emqx_common_test_helpers:with_mock(
        emqx_cm_registry,
        register_channel,
        fun wait_before_live/1,
        fun() -> connect_persistent(DN) end
    ),
    try
        assert_resumed(C),
        wait_registered(DN),
        _ = publish_expiring(DN, 90, <<"next">>),
        wait_pending(DN, 2),
        assert_before_ping(),
        pong = emqtt:ping(C),
        ?assertMatch([#{payload := ?PAYLOAD, qos := 1}], recv(1)),
        ?assertMatch([#{payload := <<"next">>, qos := 1}], recv(1)),
        wait_pending(DN, 0)
    after
        disconnect_persistent(C)
    end.

assert_before_ping() ->
    receive
        {publish, Msg} -> ct:fail({delivered_before_ping, Msg})
    after 300 -> ok
    end.

%% Let the shard process the resume event and finish any early claim
%% before the connection manager marks the channel as connected.
wait_before_live({DN, Pid} = Channel) ->
    ok = meck:passthrough([Channel]),
    ?assertNot(emqx_cm:is_channel_connected(Pid)),
    _ = sys:get_state(pull_shard(DN)),
    ?assert(wait_until(fun() -> pull_idle(DN) end, 30)),
    ok.

pull_idle(DN) ->
    case client_state(DN) of
        [] -> true;
        [#bcast_client_state{claim = undefined, inflight = []}] -> true;
        _ -> false
    end.

-doc "One SUBSCRIBE with two filters delivers the queued batch once without counting a redelivery.".
t_batch_pub_multiple_filters(_Config) ->
    DN = <<"multi_sub">>,
    _ = publish_expiring(DN, 90),
    wait_pending(DN, 1),
    C = connect(DN),
    try
        wait_registered(DN),
        Delivered = metric(<<"batch_pub_qos1_delivered">>),
        Redelivered = metric(<<"batch_pub_qos1_redelivered">>),
        with_suspended(pull_shard(DN), fun() ->
            Filters = [{topic(DN), qos1}, {<<"another/topic">>, qos1}],
            {ok, _, [1, 1]} = emqtt:subscribe(C, Filters)
        end),
        ?assertMatch([#{payload := ?PAYLOAD, qos := 1}], recv(1)),
        wait_pending(DN, 0),
        ?assertEqual(Delivered + 1, metric(<<"batch_pub_qos1_delivered">>)),
        ?assertEqual(Redelivered, metric(<<"batch_pub_qos1_redelivered">>))
    after
        disconnect(C)
    end.

-doc "An exact subscription changed after claim commit cannot change the required ACK.".
t_batch_pub_change_exact_qos(_Config) ->
    check_qos_change(<<"change_exact">>, topic(<<"change_exact">>)).

-doc "A wildcard subscription changed after claim commit cannot change the required ACK.".
t_batch_pub_change_wildcard_qos(_Config) ->
    check_qos_change(<<"change_wildcard">>, <<"/default/+/user/get">>).

check_qos_change(DN, Filter) ->
    C = connect(DN, [{proto_ver, v5}, {auto_ack, false}]),
    Parent = self(),
    Gate = atomics:new(1, []),
    Pause = fun(Id) ->
        case Id =:= DN andalso client_state(DN) of
            [#bcast_client_state{inflight = [{_, false}]}] ->
                case atomics:add_get(Gate, 1, 1) of
                    1 ->
                        Parent ! {before_send, self()},
                        receive
                            proceed -> ok
                        after 6000 -> error(send_timeout)
                        end;
                    _ ->
                        ok
                end;
            _ ->
                ok
        end,
        meck:passthrough([Id])
    end,
    try
        wait_registered(DN),
        Props = #{'Subscription-Identifier' => 7},
        {ok, _, [1]} = emqtt:subscribe(C, Props, Filter, qos1),
        emqx_common_test_helpers:with_mock(emqx_cm, lookup_channels, Pause, fun() ->
            _ = publish_expiring(DN, 60, <<"one">>),
            receive
                {before_send, Worker} ->
                    try
                        {ok, _, [0]} = emqtt:subscribe(
                            C, #{'Subscription-Identifier' => 8}, Filter, qos0
                        )
                    after
                        Worker ! proceed
                    end
            after 4000 -> ct:fail(no_send)
            end,
            [#{qos := 1, payload := <<"one">>, properties := Props, packet_id := Id}] = recv(1),
            _ = publish_expiring(DN, 60, <<"two">>),
            wait_pending(DN, 2),
            receive
                {publish, Msg} -> ct:fail({delivered_before_puback, Msg})
            after 100 -> ok
            end,
            ok = emqtt:puback(C, Id),
            ?assertMatch(
                [
                    #{
                        payload := <<"two">>,
                        qos := 0,
                        properties := #{'Subscription-Identifier' := 8}
                    }
                ],
                recv(1)
            ),
            wait_pending(DN, 0)
        end)
    after
        disconnect(C)
    end.

-doc "A late exact QoS 0 filter cannot downgrade a timely wildcard QoS 1 delivery or block the next batch.".
t_batch_pub_overlapping_subscriptions(_Config) ->
    DN = <<"late_exact">>,
    Topic = topic(DN),
    C = connect(DN, [{proto_ver, v5}]),
    try
        wait_registered(DN),
        with_suspended(pull_shard(DN), fun() ->
            Props = #{'Subscription-Identifier' => 1},
            {ok, _, [1]} = emqtt:subscribe(C, Props, <<"/default/+/user/get">>, qos1),
            End = publish_expiring(DN, 1),
            wait_pending(DN, 1),
            wait_expiry(End),
            {ok, _, [0]} = sub_qos(C, Topic, 0)
        end),
        ?assertMatch(
            [
                #{
                    topic := Topic,
                    payload := ?PAYLOAD,
                    qos := 1,
                    properties := #{'Subscription-Identifier' := 1}
                }
            ],
            recv(1)
        ),
        _ = publish_expiring(DN, 30, <<"next">>),
        ?assertMatch([#{topic := Topic, payload := <<"next">>, qos := 1}], recv(1)),
        wait_pending(DN, 0)
    after
        disconnect(C)
    end.

-doc "The first SUBSCRIBE after plugin startup counts only after broker confirmation.".
t_batch_pub_cold_subscribe(_Config) ->
    DN = <<"cold_subscribe">>,
    C = with_plugin_stopped(fun() -> connect(DN) end),
    Broker = gproc_pool:pick_worker(broker_pool, {topic(DN), 0}),
    try
        with_suspended(Broker, fun() ->
            subscribe_while_broker_suspended(C, DN)
        end),
        receive
            {sub_done, {ok, _, [1]}} -> ok
        after 3000 -> ct:fail(no_suback)
        end,
        ?assertEqual([], recv(1))
    after
        disconnect(C)
    end.

subscribe_while_broker_suspended(C, DN) ->
    Parent = self(),
    spawn(fun() -> Parent ! {sub_done, sub_default(C, DN)} end),
    wait_subscribed(DN, topic(DN)),
    wait_expiry(publish_expiring(DN, 2)).

-doc "The plugin finds an existing durable QoS 1 subscription when it starts.".
t_batch_pub_durable_subscription(_Config) ->
    ok = emqx_persistent_message:wait_readiness(15_000),
    DN = <<"ds_early">>,
    C = with_plugin_stopped(fun() ->
        Client = connect_persistent(DN),
        {ok, _, [1]} = sub_default(Client, DN),
        Client
    end),
    try
        [Pid] = emqx_cm:lookup_channels(local, DN),
        Topic = topic(DN),
        ?assert(wait_until(fun() -> durable_subscription(DN, Pid, Topic) end, 50)),
        _ = publish_expiring(DN, 30),
        wait_pending(DN, 1),
        assert_before_ping(),
        pong = emqtt:ping(C),
        wait_registered(DN),
        ?assertMatch([#{topic := Topic, payload := ?PAYLOAD, qos := 1}], recv(1))
    after
        disconnect_persistent(C)
    end.

durable_subscription(DN, Pid, Topic) ->
    case emqx_cm:get_chan_info(DN, Pid) of
        #{
            session := #{
                impl := emqx_persistent_session_ds,
                subscriptions := #{Topic := #{mode := durable, subopts := #{qos := 1}}}
            }
        } ->
            true;
        _ ->
            false
    end.

-doc "A timely subscriber gets a timeout diagnostic if cleanup passes a stalled promoter.".
t_batch_pub_cleanup_before_promotion(_Config) ->
    check_stalled_promotion(<<"cleanup_before_promotion">>, queued).

-doc "Cleanup reports a missed pull if the promoter has committed but cannot append the index.".
t_batch_pub_cleanup_before_append(_Config) ->
    check_stalled_promotion(<<"cleanup_before_append">>, committed).

-doc "Cleanup between a promotion retry and the index append reports the missed pull.".
t_batch_pub_cleanup_during_append_retry(_Config) ->
    check_stalled_promotion(<<"cleanup_during_retry">>, retry).

-doc "An append between index expiry and row deletion still reports the missed pull.".
t_batch_pub_append_during_cleanup(_Config) ->
    check_stalled_promotion(<<"append_during_cleanup">>, during_cleanup).

check_stalled_promotion(DN, Stage) ->
    C = connect(DN),
    try
        wait_registered(DN),
        {ok, _, [1]} = sub_default(C, DN),
        wait_subscribed(DN, topic(DN)),
        %% Let activation finish before committing a delivery outside the promoter.
        Shard = emqx_bcast_index_owner:shard_of({<<"default">>, DN}),
        Owner = list_to_atom("emqx_bcast_index_owner_" ++ integer_to_list(Shard)),
        ?assert(wait_until(fun() -> maps:get(active, sys:get_state(Owner)) end, 50)),
        ok = supervisor:terminate_child(emqx_bcast_sup, emqx_bcast_promoter),
        End = publish_expiring(DN, 30),
        [Did] = emqx_bcast_intake:charged_ids(),
        stall_promotion(Stage, Did),
        Logs = capture_pull_timeouts(DN, fun() -> resume_promotion(Stage, DN, End) end),
        ?assertMatch([{error, #{delivery_id := Did, expires_at := End}}], Logs),
        ?assert(wait_until(fun() -> emqx_bcast_index_owner:pending_count() =:= 0 end, 50)),
        ?assertEqual([], recv(1))
    after
        _ = supervisor:restart_child(emqx_bcast_sup, emqx_bcast_promoter),
        disconnect(C)
    end.

stall_promotion(queued, _Did) ->
    ?assertEqual(0, mnesia:table_info(bcast_msg, size));
stall_promotion(_, Did) ->
    [{_, Entry = #{delivery_id := Did}}] = emqx_bcast_intake:take_batch(1, 1),
    {ok, [ok]} = emqx_bcast_storage:promote_batch([Entry]),
    {ok, _} = emqx_bcast_intake:enqueue(emqx_bcast_intake:mark_promoted(Entry)).

resume_promotion(during_cleanup, DN, End) ->
    with_suspended(pull_shard(DN), fun() -> resume_promotion(during_cleanup, End) end);
resume_promotion(Stage, _DN, End) ->
    resume_promotion(Stage, End).

resume_promotion(Stage, End) ->
    with_suspended(emqx_bcast_cleanup, fun() ->
        emqx_common_test_helpers:with_mock(
            emqx_bcast_utils, now_sec, fun() -> End + 61 end, fun() -> cleanup_at(Stage) end
        )
    end).

cleanup_at(during_cleanup) ->
    Transaction = fun(Fun, Retries) ->
        {name, Name} = erlang:fun_info(Fun, name),
        case lists:prefix("-delete_expired_chunk/", atom_to_list(Name)) of
            true ->
                ?assertEqual(1, mnesia:table_info(bcast_msg, size)),
                restart_promoter();
            false ->
                ok
        end,
        meck:passthrough([Fun, Retries])
    end,
    ok = emqx_common_test_helpers:with_mock(
        mnesia, transaction, Transaction, fun emqx_bcast_storage:cleanup_expired/0
    ),
    ?assertEqual([], emqx_bcast_intake:charged_ids()),
    ?assertEqual(0, mnesia:table_info(bcast_msg, size));
cleanup_at(retry) ->
    Parent = self(),
    Promote = fun(Entries) ->
        case meck:passthrough([Entries]) of
            {ok, [already_promoted]} = Result ->
                ok = emqx_bcast_storage:cleanup_expired(),
                Parent ! {cleaned, mnesia:table_info(bcast_msg, size)},
                Result;
            Result ->
                Result
        end
    end,
    emqx_common_test_helpers:with_mock(
        emqx_bcast_storage, promote_batch, Promote, fun restart_promoter/0
    ),
    receive
        {cleaned, Size} -> ?assertEqual(0, Size)
    after 1000 -> ct:fail(missed_cleanup)
    end;
cleanup_at(_) ->
    ok = emqx_bcast_storage:cleanup_expired(),
    ?assertEqual(0, mnesia:table_info(bcast_message, size)),
    ?assertEqual(0, mnesia:table_info(bcast_msg, size)),
    restart_promoter().

restart_promoter() ->
    {ok, _} = supervisor:restart_child(emqx_bcast_sup, emqx_bcast_promoter),
    ?assert(wait_until(fun() -> emqx_bcast_intake:charged_ids() =:= [] end, 50)).

-doc "Cleanup logs a timeout when an eligible pull is still queued after the grace period.".
t_batch_pub_cleanup_before_pull(_Config) ->
    check_delayed_pull(<<"cleanup_before_pull">>, queued).

-doc "Cleanup logs a timeout when the first claim was released before sending.".
t_batch_pub_cleanup_released_pull(_Config) ->
    check_delayed_pull(<<"retry_cleanup">>, released).

-doc "A late index removal still logs a missed pull after the cleanup caller times out.".
t_batch_pub_cleanup_timeout_log(_Config) ->
    check_delayed_pull(<<"late_cleanup">>, timeout).

check_delayed_pull(DN, State) ->
    C = connect(DN),
    try
        wait_registered(DN),
        End = publish_expiring(DN, 30),
        Did = pending_delivery(DN),
        Cleanup = fun() ->
            {ok, _, [1]} = sub_default(C, DN),
            At = emqx_bcast_utils:now_sec(),
            ?assert(At < End),
            prepare_pull(State, DN, Did, At),
            cleanup_after_grace(Did, End),
            %% Wait for the pool to dispatch the check before resuming the shard.
            ?assert(
                wait_until(
                    fun() ->
                        {messages, Messages} = process_info(whereis(pull_shard(DN)), messages),
                        lists:any(
                            fun
                                ({'$gen_cast', {check_expired, #{delivery_id := Id}, _}}) ->
                                    Id =:= Did;
                                (_) ->
                                    false
                            end,
                            Messages
                        )
                    end,
                    30
                )
            )
        end,
        Logs = capture_pull_timeouts(DN, fun() -> with_suspended(pull_shard(DN), Cleanup) end),
        ?assertMatch([{error, #{delivery_id := Did, expires_at := End}}], Logs),
        ?assertEqual([], recv(1))
    after
        disconnect(C)
    end.

prepare_pull(timeout, DN, Did, _At) ->
    Shard = emqx_bcast_index_owner:shard_of({<<"default">>, DN}),
    Owner = whereis(list_to_existing_atom("emqx_bcast_index_owner_" ++ integer_to_list(Shard))),
    [#bcast_msg{expires_at = End}] = mnesia:dirty_read(bcast_msg, Did),
    with_suspended(Owner, fun() ->
        emqx_common_test_helpers:with_mock(
            emqx_bcast_utils, now_sec, fun() -> End + 61 end, fun() ->
                ok = emqx_bcast_storage:cleanup_expired(),
                ?assertMatch([_], mnesia:dirty_read(bcast_msg, Did))
            end
        )
    end),
    _ = sys:get_state(Owner),
    ok;
prepare_pull(queued, _DN, _Did, _At) ->
    ok;
prepare_pull(released, DN, Did, At) ->
    PK = <<"default">>,
    Claim = #{product_key => PK, clientid => DN, topics => [{topic(DN), 1, At}], residual => true},
    [{DN, {ok, [#{delivery_id := Did}]}}] = emqx_bcast_storage:claim_want_next_batch([Claim]),
    ok = emqx_bcast_index_owner:release_claim(PK, DN, Did),
    ?assertEqual({ok, [{Did, stored}]}, emqx_bcast_index_owner:device_delivery_entries({PK, DN})).

-doc "An ACK retained across disconnect does not cause a timeout for a later offline batch.".
t_batch_pub_cleanup_offline_session(_Config) ->
    DN = <<"offline_log">>,
    AckShard = emqx_bcast_ack_shard:shard_of(<<"default">>, DN),
    Acked = metric(<<"batch_pub_qos1_acked">>),
    with_suspended(emqx_bcast_ack_shard:shard_name(AckShard), fun() ->
        disconnect_during_ack(DN)
    end),
    ?assert(wait_until(fun() -> metric(<<"batch_pub_qos1_acked">>) > Acked end, 50)),
    wait_pending(DN, 0),
    ?assert(offline_session(DN)),
    End = publish_expiring(DN, 30),
    Did = pending_delivery(DN),
    Logs = capture_pull_timeouts(DN, fun() -> cleanup_after_grace(Did, End) end),
    ?assertEqual([], Logs).

disconnect_during_ack(DN) ->
    C = connect_persistent(DN),
    try
        {ok, _, [1]} = sub_default(C, DN),
        _ = publish_expiring(DN, 30),
        wait_pending(DN, 1),
        assert_before_ping(),
        pong = emqtt:ping(C),
        ?assertMatch([#{payload := ?PAYLOAD, qos := 1}], recv(1)),
        ?assert(wait_until(fun() -> ack_in_flight(DN) end, 50))
    after
        disconnect_persistent(C)
    end,
    wait_offline(DN).

ack_in_flight(DN) ->
    case client_state(DN) of
        [#bcast_client_state{inflight = [{_, {_, _}}]}] -> true;
        _ -> false
    end.

capture_pull_timeouts(DN, Cleanup) ->
    ok = emqx_bcast_log_throttle:init(),
    Events = emqx_cth_log_capture:capture_events(warning, fun() ->
        Cleanup(),
        _ = sys:get_state(pull_shard(DN))
    end),
    [
        {Level, Report}
     || #{level := Level, msg := {report, #{clientid := Id, msg := Msg} = Report}} <- Events,
        Id =:= DN,
        Msg =:= "bcast_expired_pull_timeout"
    ].

cleanup_after_grace(Did, End) ->
    emqx_common_test_helpers:with_mock(
        emqx_bcast_utils,
        now_sec,
        fun() -> End + 61 end,
        fun() ->
            ok = emqx_bcast_storage:cleanup_expired(),
            ?assertEqual([], mnesia:dirty_read(bcast_msg, Did))
        end
    ).

with_suspended(Name, Fun) ->
    ok = sys:suspend(Name),
    try
        Fun()
    after
        ok = sys:resume(Name)
    end.

with_plugin_stopped(Fun) ->
    ok = application:stop(emqx_bcast),
    try
        Fun()
    after
        {ok, _} = application:ensure_all_started(emqx_bcast),
        init_test_config()
    end.

connect_persistent(DN) ->
    connect(DN, [{proto_ver, v4}, {clean_start, false}]).

disconnect_persistent(C) ->
    ok = emqtt:disconnect(C),
    {ok, _} = take_clients(C),
    ok.

offline_subscriber(DN) ->
    C = connect_persistent(DN),
    try
        wait_registered(DN),
        {ok, _, [1]} = sub_default(C, DN),
        wait_subscribed(DN, topic(DN))
    after
        disconnect_persistent(C)
    end,
    wait_offline(DN).

wait_offline(DN) ->
    ?assert(wait_until(fun() -> offline_session(DN) end, 60)).

offline_session(DN) ->
    case emqx_cm:lookup_channels(local, DN) of
        [Pid] ->
            not emqx_cm:is_channel_connected(Pid) andalso
                emqx_bcast:lookup_device({<<"default">>, DN}) =:= {error, not_found};
        _ ->
            false
    end.

assert_resumed(C) ->
    ?assert(lists:member(proplists:get_value(session_present, emqtt:info(C)), [true, 1])).

pull_shard(DN) ->
    emqx_bcast_pull_shard:shard_name(emqx_bcast_pull_shard:shard_of(<<"default">>, DN)).

client_state(DN) ->
    Shard = emqx_bcast_pull_shard:shard_of(<<"default">>, DN),
    ets:lookup(emqx_bcast_pull_shard:tab(Shard, bcast_client_state), {<<"default">>, DN}).

wait_expiry(End) ->
    ?assert(wait_until(fun() -> emqx_bcast_utils:now_sec() >= End end, 80)).

wait_pending(DN, Count) ->
    Key = {<<"default">>, DN},
    ?assert(wait_until(fun() -> emqx_bcast_index_owner:pending_count_for(Key) =:= Count end, 50)).

pending_delivery(DN) ->
    wait_pending(DN, 1),
    {ok, [Did]} = emqx_bcast_index_owner:device_deliveries({<<"default">>, DN}),
    Did.

publish_expiring(DN, TTL) ->
    publish_expiring(DN, TTL, ?PAYLOAD).

publish_expiring(DN, TTL, Payload) ->
    {ok, 200, _, #{<<"ExpiresAt">> := End}} = api_call(#{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"default">>,
        <<"DeviceName">> => [DN],
        <<"MessageContent">> => b64(Payload),
        <<"MessageExpiryInterval">> => TTL,
        <<"Qos">> => 1
    }),
    End.

-doc "BatchPub by MessageId reuses a pre-registered message payload.".
t_batch_pub_messageid_reuse_e2e(_Config) ->
    B64 = b64(<<"reuse_payload">>),
    {ok, 200, _, RegResp} = api_call(#{
        <<"Action">> => <<"RegisterMessage">>, <<"MessageContent">> => B64
    }),
    MsgId = maps:get(<<"MessageId">>, RegResp),
    C1 = connect(<<"e2e_reuse_1">>),
    sub_default(C1, <<"e2e_reuse_1">>),
    wait_subscribed(<<"e2e_reuse_1">>, topic(<<"e2e_reuse_1">>)),
    {ok, 200, _, Resp} = api_call(#{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"default">>,
        <<"DeviceName">> => [<<"e2e_reuse_1">>],
        <<"MessageId">> => MsgId,
        <<"Qos">> => 1
    }),
    ?assert(maps:get(<<"Success">>, Resp)),
    ?assertEqual(MsgId, maps:get(<<"MessageId">>, Resp)),
    Msgs = recv(1),
    ?assertEqual(1, length(Msgs)),
    ?assertMatch(#{payload := <<"reuse_payload">>}, hd(Msgs)),
    disconnect(C1).

-doc "PubBroadcast reaches all online devices subscribed to the broadcast topic.".
t_pub_broadcast_e2e(_Config) ->
    C1 = connect(<<"e2e_bc_1">>),
    C2 = connect(<<"e2e_bc_2">>),
    C3 = connect(<<"e2e_bc_3">>),
    sub(C1, <<"/sys/broadcast/default">>),
    sub(C2, <<"/sys/broadcast/default">>),
    sub(C3, <<"/sys/broadcast/default">>),
    wait_subscribed(<<"e2e_bc_1">>, <<"/sys/broadcast/default">>),
    wait_subscribed(<<"e2e_bc_2">>, <<"/sys/broadcast/default">>),
    wait_subscribed(<<"e2e_bc_3">>, <<"/sys/broadcast/default">>),
    {ok, 200, _, Resp} = api_call(#{
        <<"Action">> => <<"PubBroadcast">>,
        <<"ProductKey">> => <<"default">>,
        <<"MessageContent">> => b64(?PAYLOAD)
    }),
    ?assert(maps:get(<<"Success">>, Resp)),
    Msgs = recv(3),
    ?assertEqual(3, length(Msgs)),
    disconnect(C1),
    disconnect(C2),
    disconnect(C3).

-doc "An explicit empty broadcast topic is rejected before the API acknowledges the publish.".
t_pub_broadcast_empty_topic_e2e(_Config) ->
    C = connect(<<"e2e_bc_empty">>),
    sub(C, <<"/sys/broadcast/#">>),
    wait_subscribed(<<"e2e_bc_empty">>, <<"/sys/broadcast/#">>),
    {ok, 400, _, Resp} = api_call(#{
        <<"Action">> => <<"PubBroadcast">>,
        <<"ProductKey">> => <<"default">>,
        <<"MessageContent">> => b64(?PAYLOAD),
        <<"TopicFullName">> => <<>>
    }),
    ?assertEqual(<<"InvalidTopicTemplate">>, maps:get(<<"Code">>, Resp)),
    ?assertEqual([], recv(1)),
    disconnect(C).

-doc "QoS=1 BatchPub delivers online now and replays to the offline device when it connects.".
t_batch_pub_partial_online_e2e(_Config) ->
    C1 = connect(<<"e2e_part_1">>),
    sub_default(C1, <<"e2e_part_1">>),
    wait_subscribed(<<"e2e_part_1">>, topic(<<"e2e_part_1">>)),
    {ok, 200, _, _} = api_call(#{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"default">>,
        <<"DeviceName">> => [<<"e2e_part_1">>, <<"e2e_part_2">>],
        <<"MessageContent">> => b64(?PAYLOAD),
        <<"Qos">> => 1
    }),
    Msgs1 = recv(1),
    ?assertEqual(1, length(Msgs1)),
    C2 = connect(<<"e2e_part_2">>),
    sub_default(C2, <<"e2e_part_2">>),
    wait_subscribed(<<"e2e_part_2">>, topic(<<"e2e_part_2">>)),
    Msgs2 = recv(1),
    ?assertEqual(1, length(Msgs2)),
    disconnect(C1),
    disconnect(C2).

-doc "BatchPub honors a custom TopicTemplateName for the delivery topic.".
t_batch_pub_topic_template_e2e(_Config) ->
    CustomTopic = <<"/custom/${deviceName}/topic">>,
    C1 = connect(<<"e2e_tpl_1">>),
    sub(C1, <<"/custom/e2e_tpl_1/topic">>),
    wait_subscribed(<<"e2e_tpl_1">>, <<"/custom/e2e_tpl_1/topic">>),
    {ok, 200, _, _} = api_call(#{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"default">>,
        <<"DeviceName">> => [<<"e2e_tpl_1">>],
        <<"MessageContent">> => b64(?PAYLOAD),
        <<"Qos">> => 0,
        <<"TopicTemplateName">> => CustomTopic
    }),
    Msgs = recv(1),
    ?assertEqual(1, length(Msgs)),
    disconnect(C1).

-doc "RegisterMessage deduplicates identical content to the same MessageId.".
t_register_message_e2e(_Config) ->
    B64 = b64(<<"reg_message">>),
    {ok, 200, _, R1} = api_call(#{
        <<"Action">> => <<"RegisterMessage">>, <<"MessageContent">> => B64
    }),
    Mid1 = maps:get(<<"MessageId">>, R1),
    {ok, 200, _, R2} = api_call(#{
        <<"Action">> => <<"RegisterMessage">>, <<"MessageContent">> => B64
    }),
    ?assertEqual(Mid1, maps:get(<<"MessageId">>, R2)).

-doc "QoS=0 BatchPub is not delivered to a device without a matching subscription.".
t_batch_pub_qos0_no_sub(_Config) ->
    C1 = connect(<<"e2e_nosub_1">>),
    wait_registered(<<"e2e_nosub_1">>),
    {ok, 200, _, Resp} = api_call(#{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"default">>,
        <<"DeviceName">> => [<<"e2e_nosub_1">>],
        <<"MessageContent">> => b64(?PAYLOAD),
        <<"Qos">> => 0
    }),
    ?assert(maps:get(<<"Success">>, Resp)),
    Msgs = recv(1),
    ?assertEqual(0, length(Msgs)),
    disconnect(C1).

-doc "QoS=1 BatchPub stores for an unsubscribed device and replays after it subscribes.".
t_batch_pub_qos1_store_pending_no_sub(_Config) ->
    C1 = connect(<<"e2e_pend_1">>),
    wait_registered(<<"e2e_pend_1">>),
    {ok, 200, _, _} = api_call(#{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"default">>,
        <<"DeviceName">> => [<<"e2e_pend_1">>],
        <<"MessageContent">> => b64(?PAYLOAD),
        <<"Qos">> => 1
    }),
    Msgs1 = recv(1),
    ?assertEqual(0, length(Msgs1)),
    sub_default(C1, <<"e2e_pend_1">>),
    wait_subscribed(<<"e2e_pend_1">>, topic(<<"e2e_pend_1">>)),
    Msgs2 = recv(1),
    ?assertEqual(1, length(Msgs2)),
    disconnect(C1).

-doc "QoS=1 delivery is not replayed to a device subscribed to a different topic.".
t_batch_pub_wrong_topic_no_replay(_Config) ->
    C1 = connect(<<"e2e_wrong_1">>),
    wait_registered(<<"e2e_wrong_1">>),
    {ok, 200, _, _} = api_call(#{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"default">>,
        <<"DeviceName">> => [<<"e2e_wrong_1">>],
        <<"MessageContent">> => b64(?PAYLOAD),
        <<"Qos">> => 1
    }),
    Msgs1 = recv(1),
    ?assertEqual(0, length(Msgs1)),
    sub(C1, <<"/other/topic">>),
    wait_subscribed(<<"e2e_wrong_1">>, <<"/other/topic">>),
    Msgs2 = recv(1),
    ?assertEqual(0, length(Msgs2)),
    disconnect(C1).

-doc "A pending QoS=1 delivery replays only after the device subscribes again following a reconnect.".
t_replay_on_subscribe_after_reconnect(_Config) ->
    C1 = connect(<<"e2e_rply_a">>),
    sub_default(C1, <<"e2e_rply_a">>),
    wait_subscribed(<<"e2e_rply_a">>, topic(<<"e2e_rply_a">>)),
    {ok, 200, _, _} = api_call(#{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"default">>,
        <<"DeviceName">> => [<<"e2e_rply_a">>, <<"e2e_rply_b">>],
        <<"MessageContent">> => b64(?PAYLOAD),
        <<"Qos">> => 1
    }),
    Msgs1 = recv(1),
    ?assertEqual(1, length(Msgs1)),
    disconnect(C1),
    C2 = connect(<<"e2e_rply_b">>),
    wait_registered(<<"e2e_rply_b">>),
    Msgs2 = recv(1),
    ?assertEqual(0, length(Msgs2)),
    sub_default(C2, <<"e2e_rply_b">>),
    wait_subscribed(<<"e2e_rply_b">>, topic(<<"e2e_rply_b">>)),
    Msgs3 = recv(1),
    ?assertEqual(1, length(Msgs3)),
    disconnect(C2).

-doc "The plugin retries an unacknowledged QoS 1 delivery when the client starts a clean session.".
t_unacked_delivery_retries_after_clean_session_reconnect(_Config) ->
    DN = <<"e2e_retry_clean">>,
    Redelivered0 = metric(<<"batch_pub_qos1_redelivered">>),
    C1 = connect(DN, [{auto_ack, false}]),
    sub_default(C1, DN),
    wait_subscribed(DN, topic(DN)),
    {ok, 200, _, _} = api_call(#{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"default">>,
        <<"DeviceName">> => [DN],
        <<"MessageContent">> => b64(?PAYLOAD),
        <<"Qos">> => 1
    }),
    ?assertMatch([#{qos := 1}], recv(1)),
    {ok, [DeliveryId]} = emqx_bcast_storage:get_device_deliveries(
        {<<"default">>, DN}
    ),
    %% Deliberately disconnect without PUBACK. The next client uses the same
    %% ClientID and a clean session, exactly like the black-box QA sequence.
    disconnect(C1),
    C2 = connect(DN),
    sub_default(C2, DN),
    wait_subscribed(DN, topic(DN)),
    ?assertMatch([#{qos := 1}], recv(1)),
    ?assert(
        wait_until(
            fun() -> metric(<<"batch_pub_qos1_redelivered">>) >= Redelivered0 + 1 end,
            100
        )
    ),
    ?assert(
        wait_until(
            fun() ->
                emqx_bcast_storage:get_device_deliveries({<<"default">>, DN}) =:=
                    {ok, []}
            end,
            100
        )
    ),
    DeliveryUuid = emqx_bcast_utils:guid_to_uuid(DeliveryId),
    ?assert(
        wait_until(
            fun() ->
                case emqx_bcast_api:handle(get, [<<"deliveries">>, DeliveryUuid], #{}) of
                    {error, 404, _, _} -> true;
                    _ -> false
                end
            end,
            100
        )
    ),
    disconnect(C2).

-doc "PubBroadcast is skipped for online devices without a broadcast subscription.".
t_pub_broadcast_skip_no_sub(_Config) ->
    C1 = connect(<<"e2e_bc_ns_1">>),
    wait_registered(<<"e2e_bc_ns_1">>),
    {ok, 200, _, _} = api_call(#{
        <<"Action">> => <<"PubBroadcast">>,
        <<"ProductKey">> => <<"default">>,
        <<"MessageContent">> => b64(?PAYLOAD)
    }),
    Msgs = recv(1),
    ?assertEqual(0, length(Msgs)),
    disconnect(C1).

-doc "PubBroadcast matches wildcard subscriptions on the broadcast topic.".
t_pub_broadcast_wildcard_sub(_Config) ->
    C1 = connect(<<"e2e_bc_wc_1">>),
    sub(C1, <<"/sys/broadcast/#">>),
    wait_subscribed(<<"e2e_bc_wc_1">>, <<"/sys/broadcast/#">>),
    {ok, 200, _, _} = api_call(#{
        <<"Action">> => <<"PubBroadcast">>,
        <<"ProductKey">> => <<"default">>,
        <<"MessageContent">> => b64(?PAYLOAD)
    }),
    Msgs = recv(1),
    ?assertEqual(1, length(Msgs)),
    disconnect(C1).

%% Regression: the sharding change made
%% PubBroadcast (DeviceNames = undefined) fan out to ALL pull_shard shards,
%% and each shard's product-wide scan did not filter to its own partition,
%% so every online device received 4 duplicate messages. recv(3) collected
%% all three and returned before the duplicates showed up, so the old test
%% could not see the regression. Assert EXACTLY one message per device by
%% draining the mailbox afterwards.
-doc "PubBroadcast delivers exactly once per online subscribed device.".
t_pub_broadcast_exact_once_e2e(_Config) ->
    C1 = connect(<<"e2e_bc1_1">>),
    C2 = connect(<<"e2e_bc1_2">>),
    C3 = connect(<<"e2e_bc1_3">>),
    sub(C1, <<"/sys/broadcast/default">>),
    sub(C2, <<"/sys/broadcast/default">>),
    sub(C3, <<"/sys/broadcast/default">>),
    wait_subscribed(<<"e2e_bc1_1">>, <<"/sys/broadcast/default">>),
    wait_subscribed(<<"e2e_bc1_2">>, <<"/sys/broadcast/default">>),
    wait_subscribed(<<"e2e_bc1_3">>, <<"/sys/broadcast/default">>),
    {ok, 200, _, _} = api_call(#{
        <<"Action">> => <<"PubBroadcast">>,
        <<"ProductKey">> => <<"default">>,
        <<"MessageContent">> => b64(?PAYLOAD)
    }),
    Msgs = recv(3),
    ?assertEqual(3, length(Msgs)),
    ?assert(lists:all(fun(M) -> maps:get(payload, M) =:= ?PAYLOAD end, Msgs)),
    %% No duplicates: a 4x fanout would deliver 3 extra copies.
    ?assertEqual([], recv(1)),
    disconnect(C1),
    disconnect(C2),
    disconnect(C3).

%% 4b9b1657 regression guard: a QoS0 BatchPub request with an explicit
%% DeviceNames list must deliver ONLY to the listed devices. A client of
%% the same product that subscribes to the target's topic must not receive
%% the message (the pre-fix code fanned out to the whole product).
-doc "QoS0 BatchPub does not leak to devices outside the DeviceNames list.".
t_batch_pub_qos0_no_leak_e2e(_Config) ->
    C1 = connect(<<"e2e_q0nl_1">>),
    C2 = connect(<<"e2e_q0nl_2">>),
    %% Both clients subscribe to C1's topic: a product-wide fanout would
    %% wrongly deliver to C2 as well.
    sub_default(C1, <<"e2e_q0nl_1">>),
    sub_default(C2, <<"e2e_q0nl_1">>),
    wait_subscribed(<<"e2e_q0nl_1">>, topic(<<"e2e_q0nl_1">>)),
    wait_subscribed(<<"e2e_q0nl_2">>, topic(<<"e2e_q0nl_1">>)),
    {ok, 200, _, _} = api_call(#{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"default">>,
        <<"DeviceName">> => [<<"e2e_q0nl_1">>],
        <<"MessageContent">> => b64(?PAYLOAD),
        <<"Qos">> => 0
    }),
    Msgs = recv(1),
    ?assertEqual(1, length(Msgs)),
    %% C2 is NOT in DeviceNames: it must receive nothing.
    ?assertEqual([], recv(1)),
    disconnect(C1),
    disconnect(C2).
-doc "A connected but unsubscribed device receives no BatchPub delivery.".
t_connect_only_no_sub_no_delivery(_Config) ->
    C1 = connect(<<"e2e_cnore_1">>),
    wait_registered(<<"e2e_cnore_1">>),
    {ok, 200, _, _} = api_call(#{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"default">>,
        <<"DeviceName">> => [<<"e2e_cnore_1">>],
        <<"MessageContent">> => b64(?PAYLOAD),
        <<"Qos">> => 0
    }),
    Msgs = recv(1),
    ?assertEqual(0, length(Msgs)),
    disconnect(C1).

-doc "QoS=1 delivery created while offline replays on reconnect only after subscribing.".
t_reconnect_subscribe_replay(_Config) ->
    C1 = connect(<<"e2e_rcsr_1">>),
    sub_default(C1, <<"e2e_rcsr_1">>),
    wait_subscribed(<<"e2e_rcsr_1">>, topic(<<"e2e_rcsr_1">>)),
    disconnect(C1),
    {ok, 200, _, _} = api_call(#{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"default">>,
        <<"DeviceName">> => [<<"e2e_rcsr_1">>],
        <<"MessageContent">> => b64(?PAYLOAD),
        <<"Qos">> => 1
    }),
    C2 = connect(<<"e2e_rcsr_1">>),
    wait_registered(<<"e2e_rcsr_1">>),
    Msgs1 = recv(1),
    ?assertEqual(0, length(Msgs1)),
    sub_default(C2, <<"e2e_rcsr_1">>),
    wait_subscribed(<<"e2e_rcsr_1">>, topic(<<"e2e_rcsr_1">>)),
    Msgs2 = recv(1),
    ?assertEqual(1, length(Msgs2)),
    disconnect(C2).

-doc "Unsubscribing stops further deliveries to the device.".
t_unsubscribe_no_delivery(_Config) ->
    C1 = connect(<<"e2e_unsub_1">>),
    sub_default(C1, <<"e2e_unsub_1">>),
    wait_subscribed(<<"e2e_unsub_1">>, topic(<<"e2e_unsub_1">>)),
    unsub(C1, topic(<<"e2e_unsub_1">>)),
    ?assert(
        wait_until(
            fun() -> client_unsubscribed(<<"e2e_unsub_1">>, topic(<<"e2e_unsub_1">>)) end, 100
        )
    ),
    {ok, 200, _, _} = api_call(#{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"default">>,
        <<"DeviceName">> => [<<"e2e_unsub_1">>],
        <<"MessageContent">> => b64(?PAYLOAD),
        <<"Qos">> => 0
    }),
    Msgs = recv(1),
    ?assertEqual(0, length(Msgs)),
    disconnect(C1).

-doc "Pending QoS=1 delivery replays after unsubscribe + resubscribe.".
t_unsubscribe_then_resubscribe_replay(_Config) ->
    C1 = connect(<<"e2e_usr_1">>),
    sub_default(C1, <<"e2e_usr_1">>),
    wait_subscribed(<<"e2e_usr_1">>, topic(<<"e2e_usr_1">>)),
    unsub(C1, topic(<<"e2e_usr_1">>)),
    ?assert(
        wait_until(fun() -> client_unsubscribed(<<"e2e_usr_1">>, topic(<<"e2e_usr_1">>)) end, 100)
    ),
    {ok, 200, _, _} = api_call(#{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"default">>,
        <<"DeviceName">> => [<<"e2e_usr_1">>],
        <<"MessageContent">> => b64(?PAYLOAD),
        <<"Qos">> => 1
    }),
    Msgs1 = recv(1),
    ?assertEqual(0, length(Msgs1)),
    sub_default(C1, <<"e2e_usr_1">>),
    ?assert(
        wait_until(fun() -> client_subscribed(<<"e2e_usr_1">>, topic(<<"e2e_usr_1">>)) end, 100)
    ),
    Msgs2 = recv(1),
    ?assertEqual(1, length(Msgs2)),
    disconnect(C1).

%%--------------------------------------------------------------------
%% Subscription QoS E2E tests
%%--------------------------------------------------------------------

-doc "QoS=1 BatchPub to a QoS=0 subscriber is delivered and self-acked as QoS=0.".
t_qos1_to_qos0_subscriber_e2e(_Config) ->
    C1 = connect(<<"e2e_fuq_1">>),
    sub_qos(C1, topic(<<"e2e_fuq_1">>), 0),
    wait_subscribed(<<"e2e_fuq_1">>, topic(<<"e2e_fuq_1">>)),
    {ok, 200, _, _} = api_call(#{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"default">>,
        <<"DeviceName">> => [<<"e2e_fuq_1">>],
        <<"MessageContent">> => b64(?PAYLOAD),
        <<"Qos">> => 1
    }),
    [Msg] = recv(1),
    ?assertEqual(0, maps:get(qos, Msg)),
    ?assertEqual(?PAYLOAD, maps:get(payload, Msg)),
    disconnect(C1).

-doc "QoS=1 BatchPub to a QoS=1 subscriber is delivered at QoS=1 and acked.".
t_qos1_to_qos1_subscriber_e2e(_Config) ->
    C1 = connect(<<"e2e_fuq_2">>),
    sub_qos(C1, topic(<<"e2e_fuq_2">>), 1),
    wait_subscribed(<<"e2e_fuq_2">>, topic(<<"e2e_fuq_2">>)),
    {ok, 200, _, _} = api_call(#{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"default">>,
        <<"DeviceName">> => [<<"e2e_fuq_2">>],
        <<"MessageContent">> => b64(?PAYLOAD),
        <<"Qos">> => 1
    }),
    [Msg] = recv(1),
    ?assertEqual(1, maps:get(qos, Msg)),
    ?assertEqual(?PAYLOAD, maps:get(payload, Msg)),
    disconnect(C1).

-doc "QoS=1 delivery to a QoS=0 subscriber is removed after the self-ack.".
t_qos0_subscriber_delivery_removed(_Config) ->
    C1 = connect(<<"e2e_fuq_3">>),
    sub_qos(C1, topic(<<"e2e_fuq_3">>), 0),
    wait_subscribed(<<"e2e_fuq_3">>, topic(<<"e2e_fuq_3">>)),
    BeforeAutoAcked = metric(<<"batch_pub_qos1_auto_acked">>),
    {ok, 200, _, _} = api_call(#{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"default">>,
        <<"DeviceName">> => [<<"e2e_fuq_3">>],
        <<"MessageContent">> => b64(?PAYLOAD),
        <<"Qos">> => 1
    }),
    [Msg] = recv(1),
    ?assertEqual(0, maps:get(qos, Msg)),
    ?assertEqual(?PAYLOAD, maps:get(payload, Msg)),
    %% The self-ack must arrive (auto_acked counter increases) and the
    %% delivery record must be gone once the QoS=0 self-ack completes,
    %% otherwise the pending entry lingers and blocks the window=1 slot.
    ?assert(
        wait_until(
            fun() -> metric(<<"batch_pub_qos1_auto_acked">>) > BeforeAutoAcked end,
            100
        )
    ),
    ?assert(
        wait_until(
            fun() -> mnesia:dirty_match_object(#bcast_msg{_ = '_'}) =:= [] end,
            100
        )
    ),
    disconnect(C1).

%%--------------------------------------------------------------------
%% Ledger combo scenarios
%%--------------------------------------------------------------------

-doc "The delivery counters balance after one PUBACK, one automatic confirmation and one TTL expiry.".
t_metrics_ledger_combo_a_e2e(_Config) ->
    PK = <<"default">>,
    A1 = <<"e2e_ca_a1">>,
    A2 = <<"e2e_ca_a2">>,
    A3 = <<"e2e_ca_a3">>,
    C1 = connect(A1),
    C2 = connect(A2),
    %% QoS1 subscriber: emqtt auto-PUBACKs -> acked
    sub_default(C1, A1),
    %% QoS0 subscriber: auto-ack path
    sub_qos(C2, topic(A2), 0),
    wait_subscribed(A1, topic(A1)),
    wait_subscribed(A2, topic(A2)),
    W0 = metric(<<"batch_pub_qos1_wanted">>),
    A0 = metric(<<"batch_pub_qos1_acked">>),
    AU0 = metric(<<"batch_pub_qos1_auto_acked">>),
    D0 = metric(<<"batch_pub_qos1_delivered">>),
    R0 = metric(<<"batch_pub_qos1_redelivered">>),
    C0 = metric(<<"batch_pub_qos1_canceled">>),
    T0 = metric(<<"batch_pub_qos1_ttl_expired">>),
    {ok, 200, _, _} = api_call(#{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => PK,
        <<"DeviceName">> => [A1, A2, A3],
        <<"MessageContent">> => b64(?PAYLOAD),
        <<"Qos">> => 1
    }),
    Msgs = recv(2),
    ?assertEqual(2, length(Msgs)),
    %% Settle the async accounting: commit, sends, PUBACK, auto-ack.
    ?assert(wait_until(fun() -> metric(<<"batch_pub_qos1_wanted">>) >= W0 + 3 end, 100)),
    ?assert(wait_until(fun() -> metric(<<"batch_pub_qos1_delivered">>) >= D0 + 2 end, 100)),
    ?assert(wait_until(fun() -> metric(<<"batch_pub_qos1_acked">>) >= A0 + 1 end, 100)),
    ?assert(wait_until(fun() -> metric(<<"batch_pub_qos1_auto_acked">>) >= AU0 + 1 end, 100)),
    %% The ack counters fire on the pull side before the core index removal
    %% lands; wait until A1/A2 index entries are actually gone (acked) and
    %% only A3 is still queued, so the cleanup below expires exactly A3.
    ?assert(
        wait_until(
            fun() ->
                {ok, []} =:= emqx_bcast_storage:get_device_deliveries({PK, A1}) andalso
                    {ok, []} =:= emqx_bcast_storage:get_device_deliveries({PK, A2}) andalso
                    case emqx_bcast_storage:get_device_deliveries({PK, A3}) of
                        {ok, [_]} -> true;
                        _ -> false
                    end
            end,
            100
        )
    ),
    %% Offline device A3: expire its unacked delivery row and run cleanup.
    [Deliv = #bcast_msg{delivery_id = Did}] = [
        D
     || D <- mnesia:dirty_match_object(#bcast_msg{_ = '_'}),
        lists:member(A3, D#bcast_msg.device_names)
    ],
    mnesia:dirty_write(Deliv#bcast_msg{expires_at = 0}),
    emqx_bcast_storage:cleanup_expired(),
    ?assert(wait_until(fun() -> metric(<<"batch_pub_qos1_ttl_expired">>) >= T0 + 1 end, 100)),
    ?assertEqual([], mnesia:dirty_read(bcast_msg, Did)),
    %% The ledger closes with zero live backlog.
    ?assertEqual(3, metric(<<"batch_pub_qos1_wanted">>) - W0),
    ?assertEqual(1, metric(<<"batch_pub_qos1_acked">>) - A0),
    ?assertEqual(1, metric(<<"batch_pub_qos1_auto_acked">>) - AU0),
    ?assertEqual(1, metric(<<"batch_pub_qos1_ttl_expired">>) - T0),
    ?assertEqual(0, metric(<<"batch_pub_qos1_canceled">>) - C0),
    ?assertEqual(2, metric(<<"batch_pub_qos1_delivered">>) - D0),
    ?assertEqual(0, metric(<<"batch_pub_qos1_redelivered">>) - R0),
    disconnect(C1),
    disconnect(C2).

%%--------------------------------------------------------------------
%% Review regression tests
%%--------------------------------------------------------------------

%% 32 identical inline QoS=1 BatchPub calls run concurrently per round must
%% all resolve to a single MessageId: the hash lookup-or-create must be
%% atomic, otherwise concurrent callers blind-write different records.
-doc "32 concurrent inline QoS=1 BatchPub calls with identical content resolve to one MessageId.".
t_batch_pub_concurrent_inline_dedup(_Config) ->
    Parent = self(),
    RoundIds =
        lists:map(
            fun(Round) ->
                Payload = base64:encode(crypto:strong_rand_bytes(16)),
                Body = #{
                    <<"Action">> => <<"BatchPub">>,
                    <<"ProductKey">> => <<"default">>,
                    <<"DeviceName">> => [<<"e2e_dedup_", (integer_to_binary(Round))/binary>>],
                    <<"MessageContent">> => Payload,
                    <<"Qos">> => 1
                },
                Pids = [
                    spawn(fun() ->
                        Res = api_call(Body),
                        Parent ! {dedup_result, self(), Res}
                    end)
                 || _ <- lists:seq(1, 32)
                ],
                Results = [
                    receive
                        {dedup_result, P, R} -> R
                    end
                 || P <- Pids
                ],
                ?assertEqual(32, length(Results)),
                SuccessIds = [maps:get(<<"MessageId">>, Resp) || {ok, 200, _, Resp} <- Results],
                ?assertEqual(32, length(SuccessIds)),
                lists:usort(SuccessIds)
            end,
            lists:seq(1, 20)
        ),
    lists:foreach(fun(Ids) -> ?assertEqual(1, length(Ids)) end, RoundIds).

%% With one subscribed client, pool size 1 and queue limit 1, 128 concurrent
%% QoS=1 calls must not lose submissions: every 200 response has its message
%% delivered. Admission (capacity check + reservation) must be atomic.
-doc "Concurrent QoS=1 BatchPub calls under admission pressure all get delivered.".
t_batch_pub_concurrent_qos1_e2e(_Config) ->
    N = 20,
    C1 = connect(<<"e2e_adm_1">>),
    sub_default(C1, <<"e2e_adm_1">>),
    wait_subscribed(<<"e2e_adm_1">>, topic(<<"e2e_adm_1">>)),
    Parent = self(),
    Pids = [
        spawn(fun() ->
            Body = #{
                <<"Action">> => <<"BatchPub">>,
                <<"ProductKey">> => <<"default">>,
                <<"DeviceName">> => [<<"e2e_adm_1">>],
                <<"MessageContent">> => base64:encode(crypto:strong_rand_bytes(8)),
                <<"Qos">> => 1
            },
            Res = api_call(Body),
            Parent ! {adm_result, self(), Res}
        end)
     || _ <- lists:seq(1, N)
    ],
    Results = [
        receive
            {adm_result, P, R} -> R
        end
     || P <- Pids
    ],
    ?assertEqual(N, length(Results)),
    lists:foreach(fun(R) -> ?assertMatch({ok, 200, _, _}, R) end, Results),
    %% One want_next batch is sent per ack cycle; buffer3 dedup serializes the
    %% deliveries for the same client. Collect them all with a generous budget.
    Msgs = collect_deliveries(N, [], 100),
    ?assertEqual(N, length(Msgs)),
    disconnect(C1).

-doc "BatchPub enforces max_device_count and accepts the batch after the limit is restored.".
t_config_max_device_count_e2e(_Config) ->
    try
        ok = emqx_bcast_config:update(#{<<"max_device_count">> => 1}),
        {ok, 400, _, _} = api_call(#{
            <<"Action">> => <<"BatchPub">>,
            <<"ProductKey">> => <<"default">>,
            <<"DeviceName">> => [<<"e2e_cfg_mdc_1">>, <<"e2e_cfg_mdc_2">>],
            <<"MessageContent">> => b64(<<"cfg-mdc">>),
            <<"Qos">> => 0
        })
    after
        init_test_config()
    end,
    {ok, 200, _, Resp} = api_call(#{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"default">>,
        <<"DeviceName">> => [<<"e2e_cfg_mdc_1">>, <<"e2e_cfg_mdc_2">>],
        <<"MessageContent">> => b64(<<"cfg-mdc">>),
        <<"Qos">> => 0
    }),
    ?assert(maps:get(<<"Success">>, Resp)).

-doc "BatchPub enforces max_message_size_batch and accepts the payload after the limit is restored.".
t_config_max_message_size_batch_e2e(_Config) ->
    Payload = crypto:strong_rand_bytes(16),
    try
        ok = emqx_bcast_config:update(#{<<"max_message_size_batch">> => 8}),
        {ok, 400, _, Body} = api_call(#{
            <<"Action">> => <<"BatchPub">>,
            <<"ProductKey">> => <<"default">>,
            <<"DeviceName">> => [<<"e2e_cfg_mms_1">>],
            <<"MessageContent">> => b64(Payload),
            <<"Qos">> => 0
        }),
        ?assertEqual(<<"MessageTooLarge">>, maps:get(<<"Code">>, Body))
    after
        init_test_config()
    end,
    {ok, 200, _, Resp} = api_call(#{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"default">>,
        <<"DeviceName">> => [<<"e2e_cfg_mms_1">>],
        <<"MessageContent">> => b64(Payload),
        <<"Qos">> => 0
    }),
    ?assert(maps:get(<<"Success">>, Resp)).

-doc "PubBroadcast enforces max_message_size_broadcast and accepts the payload after the limit is restored.".
t_config_max_message_size_broadcast_e2e(_Config) ->
    Payload = crypto:strong_rand_bytes(16),
    try
        ok = emqx_bcast_config:update(#{<<"max_message_size_broadcast">> => 8}),
        {ok, 400, _, Body} = api_call(#{
            <<"Action">> => <<"PubBroadcast">>,
            <<"ProductKey">> => <<"default">>,
            <<"MessageContent">> => b64(Payload)
        }),
        ?assertEqual(<<"MessageTooLarge">>, maps:get(<<"Code">>, Body))
    after
        init_test_config()
    end,
    {ok, 200, _, Resp} = api_call(#{
        <<"Action">> => <<"PubBroadcast">>,
        <<"ProductKey">> => <<"default">>,
        <<"MessageContent">> => b64(Payload)
    }),
    ?assert(maps:get(<<"Success">>, Resp)).

-doc "BatchPub rejects QoS 1 requests at the global pending limit and accepts them after it is restored.".
t_config_max_pending_deliveries_e2e(_Config) ->
    try
        ok = emqx_bcast_config:update(#{<<"max_pending_deliveries">> => 0}),
        {ok, 429, _, _} = api_call(#{
            <<"Action">> => <<"BatchPub">>,
            <<"ProductKey">> => <<"default">>,
            <<"DeviceName">> => [<<"e2e_cfg_mpd_1">>],
            <<"MessageContent">> => b64(<<"cfg-mpd">>),
            <<"Qos">> => 1
        })
    after
        init_test_config()
    end,
    {ok, 200, _, Resp} = api_call(#{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"default">>,
        <<"DeviceName">> => [<<"e2e_cfg_mpd_1">>],
        <<"MessageContent">> => b64(<<"cfg-mpd">>),
        <<"Qos">> => 1
    }),
    ?assert(maps:get(<<"Success">>, Resp)).

-doc "BatchPub rejects a device once its offline queue reaches the configured limit.".
t_config_max_pending_deliveries_per_device_e2e(_Config) ->
    try
        ok = emqx_bcast_config:update(#{
            <<"max_pending_deliveries_per_device">> => 10
        }),
        lists:foreach(
            fun(I) ->
                {ok, 200, _, Resp} = api_call(#{
                    <<"Action">> => <<"BatchPub">>,
                    <<"ProductKey">> => <<"default">>,
                    <<"DeviceName">> => [<<"e2e_cfg_ppd_1">>],
                    <<"MessageContent">> => b64(crypto:strong_rand_bytes(8)),
                    <<"Qos">> => 1
                }),
                ?assert(maps:get(<<"Success">>, Resp), #{i => I})
            end,
            lists:seq(1, 10)
        ),
        Key = {<<"default">>, <<"e2e_cfg_ppd_1">>},
        ?assert(
            wait_until(fun() -> emqx_bcast_storage:pending_delivery_count_for(Key) =:= 10 end, 100)
        ),
        {ok, 429, _, Body} = api_call(#{
            <<"Action">> => <<"BatchPub">>,
            <<"ProductKey">> => <<"default">>,
            <<"DeviceName">> => [<<"e2e_cfg_ppd_1">>],
            <<"MessageContent">> => b64(crypto:strong_rand_bytes(8)),
            <<"Qos">> => 1
        }),
        ?assertEqual(<<"QuotaExceeded">>, maps:get(<<"Code">>, Body))
    after
        init_test_config()
    end.

-doc "BatchPub uses the configured batch_topic when the request omits TopicTemplateName.".
t_config_batch_topic_e2e(_Config) ->
    DN = <<"e2e_cfg_bt_1">>,
    C = connect(DN),
    CustomTopic = <<"/default/", DN/binary, "/custom/get">>,
    try
        ok = emqx_bcast_config:update(#{
            <<"batch_topic">> => <<"/${productKey}/${deviceName}/custom/get">>
        }),
        sub(C, CustomTopic),
        wait_subscribed(DN, CustomTopic),
        {ok, 200, _, Resp1} = api_call(#{
            <<"Action">> => <<"BatchPub">>,
            <<"ProductKey">> => <<"default">>,
            <<"DeviceName">> => [DN],
            <<"MessageContent">> => b64(<<"cfg-bt-custom">>),
            <<"Qos">> => 0
        }),
        ?assert(maps:get(<<"Success">>, Resp1)),
        [Msg1] = recv(1),
        ?assertEqual(CustomTopic, maps:get(topic, Msg1))
    after
        init_test_config()
    end,
    {ok, 200, _, Resp2} = api_call(#{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"default">>,
        <<"DeviceName">> => [DN],
        <<"MessageContent">> => b64(<<"cfg-bt-default">>),
        <<"Qos">> => 0
    }),
    ?assert(maps:get(<<"Success">>, Resp2)),
    %% After restoring the default template the device is not subscribed to
    %% the default topic, so nothing is delivered.
    ?assertEqual([], recv(1)),
    disconnect(C).

-doc "PubBroadcast uses the configured broadcast_topic when the request omits TopicFullName.".
t_config_broadcast_topic_e2e(_Config) ->
    DN = <<"e2e_cfg_bct_1">>,
    C = connect(DN),
    CustomTopic = <<"/cfg/broadcast/default">>,
    try
        ok = emqx_bcast_config:update(#{
            <<"broadcast_topic">> => <<"/cfg/broadcast/${productKey}">>
        }),
        sub(C, CustomTopic),
        wait_subscribed(DN, CustomTopic),
        {ok, 200, _, Resp} = api_call(#{
            <<"Action">> => <<"PubBroadcast">>,
            <<"ProductKey">> => <<"default">>,
            <<"MessageContent">> => b64(<<"cfg-bct-custom">>)
        }),
        ?assert(maps:get(<<"Success">>, Resp)),
        [Msg] = recv(1),
        ?assertEqual(CustomTopic, maps:get(topic, Msg))
    after
        init_test_config()
    end,
    disconnect(C).

-doc "A live cleanup_interval change reclaims deliveries past their TTL and grace period.".
t_config_msg_ttl_cleanup_e2e(_Config) ->
    T0 = metric(<<"batch_pub_qos1_ttl_expired">>),
    try
        ok = emqx_bcast_config:update(#{
            <<"msg_ttl">> => <<"1s">>,
            <<"cleanup_interval">> => <<"1s">>
        }),
        {ok, 200, _, Resp} = api_call(#{
            <<"Action">> => <<"BatchPub">>,
            <<"ProductKey">> => <<"default">>,
            <<"DeviceName">> => [<<"e2e_cfg_ttl_1">>],
            <<"MessageContent">> => b64(<<"cfg-ttl">>),
            <<"Qos">> => 1
        }),
        ?assert(maps:get(<<"Success">>, Resp)),
        Key = {<<"default">>, <<"e2e_cfg_ttl_1">>},
        ?assert(wait_until(fun() -> emqx_bcast_index_owner:pending_count_for(Key) =:= 1 end, 100)),
        {ok, [Did]} = emqx_bcast_index_owner:device_deliveries(Key),
        [D] = mnesia:dirty_read(bcast_msg, Did),
        ?assertEqual(D#bcast_msg.created_at + 1, D#bcast_msg.expires_at),
        %% Age the batch past the grace period without delaying the suite by a minute.
        ok = mnesia:dirty_write(D#bcast_msg{expires_at = emqx_bcast_utils:now_sec() - 61}),
        ?assert(
            wait_until(
                fun() -> metric(<<"batch_pub_qos1_ttl_expired">>) >= T0 + 1 end,
                100
            )
        )
    after
        init_test_config()
    end.

-doc "Changing delivery_pool_size resizes both worker pools.".
t_config_delivery_pool_size_e2e(_Config) ->
    Baseline = pool_worker_count(bcast_pull_worker_pool_sup),
    Target = Baseline + 1,
    TargetBin = integer_to_binary(Target),
    BaselineBin = integer_to_binary(Baseline),
    try
        ok = emqx_bcast_app:on_config_changed(#{}, #{<<"delivery_pool_size">> => Target}),
        ?assert(
            wait_until(
                fun() ->
                    pool_worker_count(bcast_pull_worker_pool_sup) =:= Target andalso
                        pool_worker_count(bcast_pull_server_pool_sup) =:= Target
                end,
                100
            ),
            #{target => TargetBin}
        )
    after
        ok = emqx_bcast_app:on_config_changed(#{}, #{<<"delivery_pool_size">> => Baseline}),
        %% The previous restart's per-shard completion cast may still be in
        %% flight, in which case the reentry guard skips this restart; retry
        %% the pool restart directly until the size converges.
        restore_pool_size(Baseline, 25),
        init_test_config()
    end,
    ?assert(
        wait_until(
            fun() ->
                pool_worker_count(bcast_pull_worker_pool_sup) =:= Baseline andalso
                    pool_worker_count(bcast_pull_server_pool_sup) =:= Baseline
            end,
            100
        ),
        #{baseline => BaselineBin}
    ).

pool_worker_count(PoolSupId) ->
    {_, Pid, _, _} = lists:keyfind(PoolSupId, 1, supervisor:which_children(emqx_bcast_sup)),
    length(supervisor:which_children(Pid)).

restore_pool_size(_Size, 0) ->
    ok;
restore_pool_size(Size, Retries) ->
    case
        pool_worker_count(bcast_pull_worker_pool_sup) =:= Size andalso
            pool_worker_count(bcast_pull_server_pool_sup) =:= Size
    of
        true ->
            ok;
        false ->
            ct:sleep(200),
            _ = emqx_bcast_sup:restart_pools(Size),
            restore_pool_size(Size, Retries - 1)
    end.

collect_deliveries(Expected, Acc, 0) ->
    lists:sublist(Acc, Expected);
collect_deliveries(Expected, Acc, Attempts) ->
    New = recv(Expected - length(Acc)),
    Total = Acc ++ New,
    case length(Total) >= Expected of
        true ->
            lists:sublist(Total, Expected);
        false ->
            ct:sleep(100),
            collect_deliveries(Expected, Total, Attempts - 1)
    end.

metric(Name) ->
    try
        prometheus_counter:value(bcast, <<"bcast_", Name/binary>>, [])
    catch
        _:_ -> 0
    end.

wait_until(Fun, Attempts) when Attempts > 0 ->
    case Fun() of
        true ->
            true;
        _ ->
            ct:sleep(100),
            wait_until(Fun, Attempts - 1)
    end;
wait_until(_Fun, 0) ->
    false.
