%%--------------------------------------------------------------------
%% Copyright (c) 2023-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_connector_lib_tests).

-include_lib("eunit/include/eunit.hrl").

http_connectivity_ok_test() ->
    {ok, Socket} = gen_tcp:listen(0, []),
    {ok, Port} = inet:port(Socket),
    ?assertEqual(
        ok,
        emqx_connector_lib:http_connectivity("http://127.0.0.1:" ++ integer_to_list(Port), 1000)
    ),
    gen_tcp:close(Socket).

http_connectivity_error_test() ->
    {ok, Socket} = gen_tcp:listen(0, []),
    {ok, Port} = inet:port(Socket),
    ok = gen_tcp:close(Socket),
    ?assertEqual(
        {error, econnrefused},
        emqx_connector_lib:http_connectivity("http://127.0.0.1:" ++ integer_to_list(Port), 1000)
    ).

tcp_connectivity_ok_test() ->
    {ok, Socket} = gen_tcp:listen(0, []),
    {ok, Port} = inet:port(Socket),
    ?assertEqual(
        ok,
        emqx_connector_lib:tcp_connectivity("127.0.0.1", Port, 1000)
    ),
    ok = gen_tcp:close(Socket).

tcp_connectivity_error_test() ->
    {ok, Socket} = gen_tcp:listen(0, []),
    {ok, Port} = inet:port(Socket),
    ok = gen_tcp:close(Socket),
    ?assertEqual(
        {error, econnrefused},
        emqx_connector_lib:tcp_connectivity("127.0.0.1", Port, 1000)
    ).

%% Disabled SSL options with an `https' URL: the signature schemes only.
to_hackney_tls_client_opts_disabled_test_() ->
    Disabled = #{enable => false},
    [
        ?_assertEqual(
            emqx_tls_lib:to_disabled_client_signature_opts(undefined),
            emqx_connector_lib:to_hackney_tls_client_opts(Disabled)
        ),
        %% `["default"]' turns off the SLH-DSA default.
        ?_assertEqual(
            [],
            emqx_connector_lib:to_hackney_tls_client_opts(Disabled#{signature_algs => [default]})
        )
    ].

%% `hackney' keeps its defaults (verification, CA certificates, hostname check,
%% ciphers) when it gets the signature schemes only.
to_hackney_tls_client_opts_keeps_hackney_defaults_test() ->
    SigOpts = [{signature_algs, [rsa_pss_rsae_sha256]}, {signature_algs_cert, [rsa_pkcs1_sha1]}],
    Host = "example.com",
    Defaults = hackney_connection:ssl_opts(Host, [{ssl_options, []}]),
    WithSig = hackney_connection:ssl_opts(Host, [{ssl_options, SigOpts}]),
    ?assertEqual(lists:sort(Defaults ++ SigOpts), lists:sort(WithSig)).
