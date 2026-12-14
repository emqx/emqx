%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_exhook_server_tests).

-include_lib("eunit/include/eunit.hrl").

https_without_ssl_options_test_() ->
    Opts = #{url => <<"https://127.0.0.1:9001">>, socket_options => #{}},
    Expected = maps:to_list(emqx_tls_lib:resolve_signature_algs(#{})),
    [
        ?_assertEqual(Expected, tls_opts(Opts)),
        ?_assertEqual(Expected, tls_opts(Opts#{ssl => #{enable => false}})),
        %% `["default"]' turns off the SLH-DSA default.
        ?_assertEqual(
            [], tls_opts(Opts#{ssl => #{enable => false, signature_algs => [default]}})
        )
    ].

https_with_ssl_options_test() ->
    Opts = #{
        url => <<"https://127.0.0.1:9001">>,
        socket_options => #{},
        ssl => #{enable => true, verify => verify_none, signature_algs => [default]}
    },
    TlsOpts = tls_opts(Opts),
    ?assertEqual(verify_none, proplists:get_value(verify, TlsOpts)),
    ?assertNot(proplists:is_defined(signature_algs, TlsOpts)).

tls_opts(Opts) ->
    {ok, {_, #{gun_opts := #{transport := ssl, tls_opts := TlsOpts}}}} =
        emqx_exhook_server:channel_opts(Opts),
    TlsOpts.
