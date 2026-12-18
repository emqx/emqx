%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_cowboy_esockd_tests).

-include_lib("eunit/include/eunit.hrl").
-include_lib("esockd/include/esockd.hrl").

-define(SRC, {10, 0, 0, 1}).
-define(DST, {10, 0, 0, 2}).

proxy_socket(TLVs) ->
    #proxy_socket{
        inet = inet4,
        socket = undefined,
        src_addr = ?SRC,
        src_port = 50000,
        dst_addr = ?DST,
        dst_port = 8083,
        pp2_additional_info = TLVs
    }.

%% A v1 header has no TLVs.
proxy_info_v1_test() ->
    ?assertEqual(
        #{
            version => 1,
            command => proxy,
            transport_family => ipv4,
            transport_protocol => stream,
            src_address => ?SRC,
            src_port => 50000,
            dest_address => ?DST,
            dest_port => 8083
        },
        emqx_cowboy_esockd:proxy_info(proxy_socket([]))
    ).

%% The TLVs that the WebSocket handlers read (`authority' and `ssl.cn') get the
%% keys of ranch_proxy_header:proxy_info().
proxy_info_v2_tlvs_test() ->
    TLVs = [
        {pp2_authority, <<"example.com">>},
        {pp2_alpn, <<"h2">>},
        {pp2_crc32c, 42},
        {{pp2_raw, 16#05}, <<"id">>},
        {{pp2_raw, 16#EE}, <<"x">>},
        {pp2_ssl, [
            {pp2_ssl_client, true},
            {pp2_ssl_client_cert_conn, true},
            {pp2_ssl_client_cert_sess, false},
            {pp2_ssl_verify, success},
            {pp2_ssl_version, <<"TLSv1.3">>},
            {pp2_ssl_cn, <<"client1">>}
        ]}
    ],
    Info = emqx_cowboy_esockd:proxy_info(proxy_socket(TLVs)),
    ?assertMatch(
        #{
            version := 2,
            authority := <<"example.com">>,
            alpn := <<"h2">>,
            unique_id := <<"id">>,
            raw_tlvs := [{16#EE, <<"x">>}],
            ssl := #{
                client := [ssl, cert_conn],
                verified := true,
                version := <<"TLSv1.3">>,
                cn := <<"client1">>
            }
        },
        Info
    ),
    ?assertNot(maps:is_key(crc32c, Info)).

esockd_options_test() ->
    Opts = emqx_cowboy_esockd:esockd_options(
        'ws:t',
        #{env => #{}, proxy_header => false},
        [
            {proxy_protocol, true},
            {shutdown, brutal_kill},
            {tcp_options, [{backlog, 10}]},
            {ssl_options, [{verify, verify_none}]}
        ]
    ),
    {emqx_cowboy_esockd, start_link, ['ws:t', ProtoOpts]} =
        proplists:get_value(connection_mfargs, Opts),
    %% The esockd option decides, so the two cannot disagree.
    ?assertMatch(#{proxy_header := true, ranch_remove_connection := false}, ProtoOpts),
    ?assertEqual(
        [fun emqx_cowboy_esockd:classify_shutdown/1],
        proplists:get_all_values(classify_shutdown, Opts)
    ),
    ?assertEqual([5000], proplists:get_all_values(shutdown, Opts)),
    TcpOpts = proplists:get_value(tcp_options, Opts),
    ?assertEqual(10, proplists:get_value(backlog, TcpOpts)),
    ?assertEqual(true, proplists:get_value(nodelay, TcpOpts)),
    %% No ALPN: a WebSocket client that prefers h2 must get HTTP/1.1.
    ?assertEqual(
        undefined,
        proplists:get_value(alpn_preferred_protocols, proplists:get_value(ssl_options, Opts))
    ).

%% A configured ALPN list is kept.
esockd_options_keeps_alpn_test() ->
    Opts = emqx_cowboy_esockd:esockd_options(
        'wss:t', #{}, [{ssl_options, [{alpn_preferred_protocols, [<<"http/1.1">>]}]}]
    ),
    ?assertEqual(
        [{alpn_preferred_protocols, [<<"http/1.1">>]}], proplists:get_value(ssl_options, Opts)
    ).

%% Refused before esockd is called, as ranch_ssl:listen/1 refuses it.
open_without_cert_test() ->
    ?assertEqual(
        {error, no_cert},
        emqx_cowboy_esockd:open('wss:t', 0, [{ssl_options, [{keyfile, "key.pem"}]}])
    ).

classify_shutdown_test() ->
    C = fun emqx_cowboy_esockd:classify_shutdown/1,
    ?assertEqual(closed, C({socket_error, closed, 'The socket has been closed.'})),
    ?assertEqual(etimedout, C({socket_error, etimedout, 'An error has occurred on the socket.'})),
    ?assertEqual(
        unknown_ca,
        C({socket_error, {tls_alert, {unknown_ca, "TLS client: ..."}}, 'An error has occurred.'})
    ),
    ?assertEqual(sock_error, C({socket_error, {weird, 1}, 'An error has occurred.'})),
    ?assertEqual(protocol_error, C({connection_error, protocol_error, 'Bad frame.'})),
    ?assertEqual(timeout, C({internal_error, timeout, 'No message or data received.'})),
    ?assertEqual(timeout, C({stop, timeout, 'Connection idle.'})),
    ?assertEqual(stop, C({stop, {exit, shutdown}, 'Parent process requested shutdown.'})),
    %% WebSocket closes.
    ?assertEqual(remote, C(1000)),
    ?assertEqual(remote, C(4000)),
    ?assertEqual(sock_closed, C({error, sock_closed})),
    ?assertEqual(econnreset, C({error, {sock_error, econnreset}})),
    ?assertEqual(sock_error, C({error, {sock_error, {weird, 1}}})),
    ?assertEqual(badframe, C({error, badframe})),
    %% esockd reports anything else at error level.
    ?assertError(function_clause, C({internal_error, invalid_response_header, 'Bad header.'})).
