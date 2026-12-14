%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_tls_signature_algs_SUITE).

-moduledoc """
TLS handshakes with an SLH-DSA server certificate on an MQTT SSL listener.

The default signature scheme list of `ssl` does not include SLH-DSA. The
`signature_algs` SSL option must add it on the listener and on the client.
The cases skip when the `crypto` library or the `openssl` command cannot
make SLH-DSA keys.
""".

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").

-define(SLH_DSA_SCHEME, slh_dsa_sha2_128f).
-define(SLH_DSA_ALG, "SLH-DSA-SHA2-128f").
-define(WITH_SLH_DSA, <<"default,slh_dsa_sha2_128f">>).

all() -> emqx_common_test_helpers:all(?MODULE).

init_per_suite(Config) ->
    case slh_dsa_unsupported_reason() of
        false ->
            CertDir = ?config(priv_dir, Config),
            ok = gen_certs(CertDir),
            Apps = emqx_cth_suite:start([emqx], #{work_dir => emqx_cth_suite:work_dir(Config)}),
            [{apps, Apps}, {cert_dir, CertDir} | Config];
        Reason ->
            {skip, Reason}
    end.

end_per_suite(Config) ->
    ok = emqx_cth_suite:stop(?config(apps, Config)).

init_per_testcase(_Case, Config) ->
    ct:timetrap({seconds, 30}),
    Config.

end_per_testcase(_Case, _Config) ->
    ok.

-doc """
The listener and the client both add the SLH-DSA scheme: the handshake succeeds.
""".
t_slh_dsa_both_sides(Config) ->
    with_listener(slh_dsa, #{<<"signature_algs">> => ?WITH_SLH_DSA}, Config, fun(Port) ->
        ?assertEqual(
            ok, mqtt_connect(Port, slh_dsa, #{<<"signature_algs">> => ?WITH_SLH_DSA}, Config)
        )
    end).

-doc """
The listener does not set `signature_algs`: the listener has no scheme for its
own certificate, so it rejects the handshake.
""".
t_slh_dsa_listener_not_set(Config) ->
    with_listener(slh_dsa, #{}, Config, fun(Port) ->
        ?assertMatch(
            {error, {tls_alert, {insufficient_security, _}}},
            mqtt_connect(Port, slh_dsa, #{<<"signature_algs">> => ?WITH_SLH_DSA}, Config)
        )
    end).

-doc """
The client does not set `signature_algs`: the client does not offer the
SLH-DSA scheme, so the listener rejects the handshake.
""".
t_slh_dsa_client_not_set(Config) ->
    with_listener(slh_dsa, #{<<"signature_algs">> => ?WITH_SLH_DSA}, Config, fun(Port) ->
        ?assertMatch(
            {error, {tls_alert, {insufficient_security, _}}},
            mqtt_connect(Port, slh_dsa, #{}, Config)
        )
    end).

-doc """
A listener with an ECDSA certificate and `default` plus the SLH-DSA scheme
still accepts a client that uses the default list.
""".
t_default_keeps_default_clients(Config) ->
    with_listener(ecdsa, #{<<"signature_algs">> => ?WITH_SLH_DSA}, Config, fun(Port) ->
        ?assertEqual(ok, mqtt_connect(Port, ecdsa, #{}, Config))
    end).

%%--------------------------------------------------------------------
%% Helpers
%%--------------------------------------------------------------------

with_listener(CertType, SSLOpts, Config, Fun) ->
    Dir = ?config(cert_dir, Config),
    Port = emqx_common_test_helpers:select_free_port(ssl),
    Name = ?FUNCTION_NAME,
    Conf = #{
        <<"bind">> => iolist_to_binary(["127.0.0.1:", integer_to_list(Port)]),
        <<"ssl_options">> => SSLOpts#{
            <<"cacertfile">> => cert_path(Dir, CertType, "ca.pem"),
            <<"certfile">> => cert_path(Dir, CertType, "server.pem"),
            <<"keyfile">> => cert_path(Dir, CertType, "server.key")
        }
    },
    {ok, _} = emqx:update_config([listeners, ssl, Name], {create, Conf}),
    try
        Fun(Port)
    after
        emqx:remove_config([listeners, ssl, Name])
    end.

%% The client options go through the client SSL schema and
%% `emqx_tls_lib:to_client_opts/2', as the options of a connector do.
mqtt_connect(Port, CertType, SSLOpts, Config) ->
    Dir = ?config(cert_dir, Config),
    RawConf = SSLOpts#{
        <<"enable">> => true,
        <<"verify">> => <<"verify_peer">>,
        <<"cacertfile">> => cert_path(Dir, CertType, "ca.pem"),
        <<"server_name_indication">> => <<"localhost">>
    },
    ClientOpts = emqx_tls_lib:to_client_opts(tls, check_client_ssl_opts(RawConf)),
    {ok, Client} = emqtt:start_link(#{
        hosts => [{{127, 0, 0, 1}, Port}],
        connect_timeout => 5,
        ssl => true,
        ssl_opts => ClientOpts
    }),
    true = unlink(Client),
    case emqtt:connect(Client) of
        {ok, _} ->
            pong = emqtt:ping(Client),
            ok = emqtt:disconnect(Client);
        {error, Reason} ->
            {error, Reason}
    end.

check_client_ssl_opts(RawConf) ->
    Schema = #{
        roots => [ssl],
        fields => #{ssl => emqx_schema:client_ssl_opts_schema(#{})}
    },
    #{ssl := Checked} = hocon_tconf:check_plain(
        Schema, #{<<"ssl">> => RawConf}, #{atom_key => true}
    ),
    Checked.

cert_path(Dir, CertType, File) ->
    iolist_to_binary(filename:join([Dir, atom_to_list(CertType), File])).

slh_dsa_unsupported_reason() ->
    PubKeys = proplists:get_value(public_keys, crypto:supports()),
    case lists:member(?SLH_DSA_SCHEME, PubKeys) of
        true ->
            case os:find_executable("openssl") of
                false -> "no openssl command";
                _ -> false
            end;
        false ->
            {_, _, LibName} = hd(crypto:info_lib()),
            "crypto has no SLH-DSA support: " ++ binary_to_list(LibName)
    end.

gen_certs(Dir) ->
    ok = gen_cert_chain(filename:join(Dir, "slh_dsa"), ["-newkey", ?SLH_DSA_ALG]),
    ok = gen_cert_chain(
        filename:join(Dir, "ecdsa"),
        ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256"]
    ).

%% A CA and a server certificate for `localhost', signed by the CA. The
%% certificates are valid for one day, so they cannot expire in CI.
gen_cert_chain(Dir, NewKey) ->
    ok = filelib:ensure_path(Dir),
    F = fun(Name) -> filename:join(Dir, Name) end,
    ok = openssl(
        ["req", "-x509", "-nodes", "-days", "1", "-subj", "/CN=emqx-test-ca"] ++
            NewKey ++ ["-keyout", F("ca.key"), "-out", F("ca.pem")]
    ),
    ok = openssl(
        ["req", "-new", "-nodes", "-subj", "/CN=localhost"] ++
            ["-addext", "subjectAltName=DNS:localhost"] ++
            NewKey ++ ["-keyout", F("server.key"), "-out", F("server.csr")]
    ),
    openssl([
        "x509",
        "-req",
        "-days",
        "1",
        "-copy_extensions",
        "copyall",
        "-in",
        F("server.csr"),
        "-CA",
        F("ca.pem"),
        "-CAkey",
        F("ca.key"),
        "-CAcreateserial",
        "-out",
        F("server.pem")
    ]).

openssl(Args) ->
    Port = open_port(
        {spawn_executable, os:find_executable("openssl")},
        [{args, Args}, exit_status, stderr_to_stdout, binary]
    ),
    collect_output(Port, Args, []).

collect_output(Port, Args, Acc) ->
    receive
        {Port, {data, Data}} ->
            collect_output(Port, Args, [Data | Acc]);
        {Port, {exit_status, 0}} ->
            ok;
        {Port, {exit_status, Status}} ->
            error(#{openssl => Args, status => Status, output => lists:reverse(Acc)})
    end.
