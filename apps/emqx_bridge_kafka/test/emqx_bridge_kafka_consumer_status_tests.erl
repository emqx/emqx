%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_bridge_kafka_consumer_status_tests).

-include_lib("eunit/include/eunit.hrl").

status_reason_test_() ->
    Broker = {"broker.example", 9092},
    Endpoint = ~"broker.example:9092",
    Closed = [{Broker, {closed, api_versions}}],
    Refused = [{Broker, {econnrefused, connect}}],
    Auth = {sasl_auth_error, ~"Invalid credentials"},
    TLS = {failed_to_upgrade_to_ssl, {tls_alert, {handshake_failure, "alert"}}},
    ACL = [{error_code, group_authorization_failed}, {error_msg, ~"acl"}],
    Malformed = [{{[$a | unexpected_tail], 9092}, {timeout, connect}}],
    SendDown =
        {connection_down,
            {shutdown, [{api, find_coordinator}, {vsn, 2}, {caller, self()}, {reason, closed}]}},
    [
        {"version probe failure keeps the Kafka API",
            ?_assertEqual(
                {disconnected, {Endpoint, {closed, api_versions}}},
                status({error, {client_down, Closed}})
            )},
        {"bootstrap errors are stable across attempts and include IPv6",
            ?_assertEqual(
                {disconnected, [{~"[::1]:9092", nxdomain}, {Endpoint, econnrefused}]},
                status({error, {client_down, Refused ++ [{{"::1", 9092}, {nxdomain, connect}}]}})
            )},
        {"DNS errors keep their existing short reason",
            ?_assertEqual(
                {disconnected, {Endpoint, nxdomain}},
                status({error, {client_down, [{Broker, {nxdomain, connect}}]}})
            )},
        {"TLS alert details are preserved",
            ?_assertEqual(
                {disconnected, {Endpoint, TLS}},
                status({error, {client_down, [{Broker, {TLS, connect}}]}})
            )},
        {"SASL handshake error keeps the stage",
            ?_assertEqual(
                {disconnected, {Endpoint, {{sasl_auth_error, illegal_sasl_state}, sasl_handshake}}},
                status(
                    {error,
                        {client_down, [
                            {Broker, {{sasl_auth_error, illegal_sasl_state}, sasl_handshake}}
                        ]}}
                )
            )},
        {"credential file errors preserve the cause",
            ?_assertEqual(
                {disconnected, {Endpoint, enoent}},
                status({error, {client_down, [{Broker, {enoent, connect}}]}})
            )},
        {"only a direct group ACL denial confirms connectivity",
            ?_assertEqual(connected, status({error, ACL}))},
        {"client exit with an ACL error stays disconnected",
            ?_assertEqual(
                {disconnected, {group_authorization_failed, ~"acl"}},
                status({error, {client_down, ACL}})
            )},
        {"a transport error cannot become a successful probe after formatting",
            ?_assertEqual(
                {disconnected, {group_authorization_failed, ~"acl"}},
                status({error, {{group_authorization_failed, ~"acl"}, connect}})
            )},
        {"invalid broker data does not crash the status check",
            ?_assertEqual({disconnected, Malformed}, status({error, Malformed}))},
        {"dry-run source reports the topic and transport error",
            ?_assertEqual(
                {disconnected, ~"Failed to connect partition 0; topic=t; error=econnrefused"},
                channel_status(
                    ~"PROBE_12345678:kafka_consumer:test", {error, {econnrefused, connect}}
                )
            )},
        {"live source retains the connection refused hint",
            ?_assertMatch(
                {disconnected, "Connection refused." ++ _},
                channel_status(~"connector:kafka_consumer:test", {error, {client_down, Refused}})
            )},
        {"live source retains the authentication message",
            ?_assertMatch(
                {disconnected, "Invalid credentials;" ++ _},
                channel_status(
                    ~"connector:kafka_consumer:test",
                    {error, {client_down, [{Broker, {Auth, sasl_authenticate}}]}}
                )
            )},
        {"live source omits the caller pid on send failure",
            ?_assertEqual(
                {disconnected, {connection_down, closed}},
                channel_status(~"connector:kafka_consumer:test", {error, SendDown})
            )}
    ].

%% Exercise the released protocol library against a broker that explicitly rejects
%% ApiVersions. The same reason must survive the consumer and producer status paths.
api_versions_rejection_test() ->
    with_version_probe_broker(
        fun(Socket, CorrelationId) ->
            %% ApiVersions v0 response: UNSUPPORTED_VERSION (35), empty API list.
            gen_tcp:send(Socket, <<CorrelationId:32, 35:16, 0:32>>)
        end,
        fun(Broker, Endpoint) ->
            Config = #{nolink => true, connect_timeout => 1000},
            Reason = {{failed_to_query_api_versions, unsupported_version}, api_versions},
            ?assertEqual({error, Reason}, kpro:connect(Broker, Config)),
            ?assertEqual(
                {disconnected, {Endpoint, Reason}},
                status({error, {client_down, [{Broker, Reason}]}})
            ),
            ?assertEqual(
                {disconnected,
                    iolist_to_binary(
                        io_lib:format(
                            "Failed to connect partition 0; topic=t; error=~0p",
                            [{client_down, {Endpoint, Reason}}]
                        )
                    )},
                channel_status(
                    ~"PROBE_12345678:kafka_consumer:test",
                    {error, {client_down, [{Broker, Reason}]}}
                )
            ),
            ?assertEqual(
                {error, [#{host => Endpoint, reason => Reason}]},
                wolff_client:check_connectivity([Broker], Config)
            )
        end
    ).

%% A TCP connection alone does not establish Kafka connectivity. A silent broker
%% must retain the failed operation and Wolff must still classify the timeout.
api_versions_timeout_test() ->
    with_version_probe_broker(
        fun(Socket, _CorrelationId) ->
            {error, closed} = gen_tcp:recv(Socket, 0, 2000),
            ok
        end,
        fun(Broker, Endpoint) ->
            Config = #{nolink => true, connect_timeout => 500},
            Reason = {timeout, api_versions},
            ?assertEqual({error, Reason}, kpro:connect(Broker, Config)),
            ?assertEqual(
                {disconnected, {Endpoint, Reason}},
                status({error, {client_down, [{Broker, Reason}]}})
            ),
            ?assertEqual(
                {error, [#{host => Endpoint, reason => connection_timed_out}]},
                wolff_client:check_connectivity([Broker], Config)
            )
        end
    ).

with_version_probe_broker(Reply, Fun) ->
    {ok, Listener} = gen_tcp:listen(0, [
        binary, {packet, 4}, {active, false}, {ip, {127, 0, 0, 1}}
    ]),
    {ok, Port} = inet:port(Listener),
    Broker = {"127.0.0.1", Port},
    Endpoint = iolist_to_binary(["127.0.0.1:", integer_to_binary(Port)]),
    {Pid, Ref} = spawn_monitor(fun() -> version_probe_broker(Listener, Reply) end),
    try
        Fun(Broker, Endpoint)
    after
        gen_tcp:close(Listener),
        receive
            {'DOWN', Ref, process, Pid, normal} -> ok;
            {'DOWN', Ref, process, Pid, Reason} -> error({broker_failed, Reason})
        after 3000 ->
            exit(Pid, kill),
            error(broker_timeout)
        end
    end.

version_probe_broker(Listener, Reply) ->
    case gen_tcp:accept(Listener) of
        {ok, Socket} ->
            try
                {ok, <<18:16, 0:16, CorrelationId:32, _/binary>>} =
                    gen_tcp:recv(Socket, 0, 1000),
                ok = Reply(Socket, CorrelationId)
            after
                gen_tcp:close(Socket)
            end,
            version_probe_broker(Listener, Reply);
        {error, closed} ->
            ok
    end.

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
