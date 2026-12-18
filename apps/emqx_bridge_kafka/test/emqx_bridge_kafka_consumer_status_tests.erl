%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_bridge_kafka_consumer_status_tests).

-include_lib("eunit/include/eunit.hrl").
-include_lib("kafka_protocol/include/kpro.hrl").

status_reason_test_() ->
    Broker = {"broker.example", 9092},
    Stack = [
        {kpro_lib, send_and_recv_raw, 4, [{file, "kpro_lib.erl"}, {line, 70}]},
        {kpro_connection, init, 4, [{file, "kpro_connection.erl"}, {line, 206}]}
    ],
    Request = #kpro_req{ref = make_ref(), api = api_versions, vsn = 0},
    Closed = [{Broker, {{Request, closed}, Stack}}],
    ReqTimeout = [{Broker, {{Request, timeout}, Stack}}],
    Refused = [{Broker, {econnrefused, Stack}}],
    ConnectTimeout = [{Broker, {timeout, Stack}}],
    DNS = [{Broker, {nxdomain, Stack}}],
    TlsFailure = [
        {Broker, {{failed_to_upgrade_to_ssl, {tls_alert, {handshake_failure, "alert"}}}, Stack}}
    ],
    SaslMsgFailure = [{Broker, {{sasl_auth_error, ~"Invalid credentials"}, Stack}}],
    SaslRawFailure = [{Broker, {{sasl_auth_error, {closed, Stack}}, Stack}}],
    MultiBrokers = [
        {{"broker-b.example", 9092}, {econnrefused, Stack}},
        {{"broker-a.example", 9092}, {{Request, closed}, Stack}}
    ],
    SendDown =
        {connection_down,
            {shutdown, [
                {api, find_coordinator},
                {vsn, 2},
                {caller, self()},
                {reason, closed}
            ]}},
    ExpectedClientDownProbe =
        ~"""
    Failed to connect partition 0; topic=t; error={client_down,{<<"broker.example:9092">>,closed}}
    """,
    [
        {"closed during version probe",
            ?_assertEqual(
                {disconnected, {~"broker.example:9092", closed}},
                status({error, {client_down, Closed}})
            )},
        {"timeout during version probe",
            ?_assertEqual(
                {disconnected, {~"broker.example:9092", timeout}},
                status({error, {client_down, ReqTimeout}})
            )},
        {"connect timeout strips stacktrace",
            ?_assertEqual(
                {disconnected, {~"broker.example:9092", timeout}},
                status({error, {client_down, ConnectTimeout}})
            )},
        {"TLS upgrade failure strips stacktrace",
            ?_assertEqual(
                {disconnected, {
                    ~"broker.example:9092",
                    {failed_to_upgrade_to_ssl, {tls_alert, {handshake_failure, "alert"}}}
                }},
                status({error, {client_down, TlsFailure}})
            )},
        {"SASL auth failure with binary message strips stacktrace",
            ?_assertEqual(
                {disconnected, {~"broker.example:9092", {sasl_auth_error, ~"Invalid credentials"}}},
                status({error, {client_down, SaslMsgFailure}})
            )},
        {"SASL raw auth failure strips outer and inner stacktraces",
            ?_assertEqual(
                {disconnected, {~"broker.example:9092", {sasl_auth_error, closed}}},
                status({error, {client_down, SaslRawFailure}})
            )},
        {"multiple bootstrap brokers keep all endpoints sorted",
            ?_assertEqual(
                {disconnected, [
                    {~"broker-a.example:9092", closed},
                    {~"broker-b.example:9092", econnrefused}
                ]},
                status({error, {client_down, MultiBrokers}})
            )},
        {"refused connection to an IPv6 broker",
            ?_assertEqual(
                {disconnected, {~"[::1]:9092", econnrefused}},
                status({error, [{{"::1", 9092}, {econnrefused, Stack}}]})
            )},
        {"atom and IPv6 tuple broker hosts format safely",
            ?_assertEqual(
                {disconnected, [
                    {~"[::1]:9092", closed},
                    {~"localhost:9092", econnrefused}
                ]},
                status(
                    {error, [
                        {{localhost, 9092}, {econnrefused, Stack}},
                        {{{0, 0, 0, 0, 0, 0, 0, 1}, 9092}, {{Request, closed}, Stack}}
                    ]}
                )
            )},
        {"refused connection in client termination",
            ?_assertEqual(
                {disconnected, {~"broker.example:9092", econnrefused}},
                status({error, {client_down, Refused}})
            )},
        {"existing DNS diagnostic",
            ?_assertEqual(
                {disconnected, {~"broker.example:9092", nxdomain}},
                status({error, {client_down, DNS}})
            )},
        {"active connection send failure strips shutdown wrapper and caller pid",
            ?_assertEqual(
                {disconnected, {connection_down, closed}},
                status({error, SendDown})
            )},
        {"active connection close strips shutdown wrapper",
            ?_assertEqual(
                {disconnected, {connection_down, tcp_closed}},
                status({error, {connection_down, {shutdown, tcp_closed}}})
            )},
        {"group authorization error keeps connector connected",
            ?_assertEqual(
                connected,
                status({error, [{error_code, group_authorization_failed}, {error_msg, ~"acl"}]})
            )},
        {"stack-wrapped group ACL reason does not promote transport failure to connected",
            ?_assertEqual(
                {disconnected, {group_authorization_failed, ~"acl"}},
                status({error, {{group_authorization_failed, ~"acl"}, Stack}})
            )},
        {"an improper stack-like list is kept as data",
            ?_assertEqual(
                {disconnected, {custom_error, [hd(Stack) | unexpected_tail]}},
                status({error, {custom_error, [hd(Stack) | unexpected_tail]}})
            )},
        {"a malformed broker host retains the original diagnostic",
            ?_assertEqual(
                {disconnected, [{{[$a | unexpected_tail], 9092}, {econnrefused, Stack}}]},
                status({error, [{{[$a | unexpected_tail], 9092}, {econnrefused, Stack}}]})
            )},
        {"bare client_down reason unchanged",
            ?_assertEqual(
                {disconnected, client_down},
                status({error, client_down})
            )},
        {"missing client process reports restarting",
            ?_assertEqual(
                {disconnected, ~"kafka client restarting"},
                emqx_bridge_kafka_impl_consumer:on_get_status(~"kafka_consumer:test", #{
                    kafka_client_id => nonexistent_kafka_consumer_test_client
                })
            )},
        {"two-tuple with string second element is not treated as stacktrace",
            ?_assertEqual(
                {disconnected, {custom_error, "not a stacktrace"}},
                status({error, {client_down, {custom_error, "not a stacktrace"}}})
            )},
        {"unknown reason unchanged",
            ?_assertEqual(
                {disconnected, unknown_broker_error},
                status({error, {client_down, unknown_broker_error}})
            )},
        {"healthy connector unchanged", ?_assertEqual(connected, status({ok, #{}}))},
        {"dry-run source probe strips leader stacktrace",
            ?_assertEqual(
                {disconnected, ~"Failed to connect partition 0; topic=t; error=econnrefused"},
                channel_status(
                    ~"PROBE_12345678:kafka_consumer:test",
                    {error, {econnrefused, Stack}}
                )
            )},
        {"dry-run source probe strips client_down broker stacktrace",
            ?_assertEqual(
                {disconnected, ExpectedClientDownProbe},
                channel_status(
                    ~"PROBE_12345678:kafka_consumer:test",
                    {error, {client_down, Closed}}
                )
            )},
        {"live source status cleans non-client_down connection drop",
            ?_assertEqual(
                {disconnected, {connection_down, closed}},
                channel_status(
                    ~"connector:kafka_consumer:test",
                    {error, SendDown}
                )
            )}
    ].

status(Reply) ->
    with_fake_client(Reply, fun(Name) ->
        emqx_bridge_kafka_impl_consumer:on_get_status(~"kafka_consumer:test", #{
            kafka_client_id => Name
        })
    end).

channel_status(ConnResId, Reply) ->
    SourceResId = ~"source:kafka_consumer:s1",
    with_fake_client(Reply, fun(Name) ->
        emqx_bridge_kafka_impl_consumer:on_get_channel_status(
            ConnResId,
            SourceResId,
            #{
                kafka_client_id => Name,
                installed_sources => #{
                    SourceResId => #{
                        kafka_client_id => Name,
                        kafka_topics => [~"t"],
                        subscriber_id => ~"kafka_subscriber:s1"
                    }
                }
            }
        )
    end).

with_fake_client(Reply, Fun) ->
    Name = ?MODULE,
    Parent = self(),
    {Pid, Ref} = spawn_monitor(fun() ->
        _ = ets:new(Name, [named_table, protected]),
        Parent ! {ready, self()},
        fake_client_loop(Reply)
    end),
    try
        receive
            {ready, Pid} -> ok
        end,
        true = register(Name, Pid),
        Fun(Name)
    after
        exit(Pid, kill),
        receive
            {'DOWN', Ref, process, Pid, _} -> ok
        end
    end.

fake_client_loop(Reply) ->
    receive
        {'$gen_call', From, {get_group_coordinator, _GroupId}} ->
            gen_server:reply(From, Reply);
        {'$gen_call', From, {get_leader_connection, _Topic, 0}} ->
            gen_server:reply(From, Reply);
        {'$gen_call', From, {get_metadata, _Topics}} ->
            gen_server:reply(From, Reply)
    end.
