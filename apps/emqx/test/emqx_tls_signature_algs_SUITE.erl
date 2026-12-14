%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_tls_signature_algs_SUITE).

-moduledoc """
TLS handshakes on an MQTT SSL listener with the default signature schemes of
EMQX, and with the `signature_algs` SSL option.

The default signature scheme list of `ssl` does not include SLH-DSA. EMQX adds
the SLH-DSA schemes when `crypto` supports them. `signature_algs = [default]`
restores the default list of `ssl`.

The SLH-DSA cases skip when the `crypto` library or the `openssl` command cannot
make SLH-DSA keys.
""".

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").

-define(SLH_DSA_SCHEME, slh_dsa_sha2_128f).
-define(SLH_DSA_ALG, "SLH-DSA-SHA2-128f").
-define(OPT_OUT, #{<<"signature_algs">> => [<<"default">>]}).
-define(LISTENER, signature_algs_test).
-define(NO_SUITABLE_SIGALG, "no_suitable_signature_algorithm").

all() -> emqx_common_test_helpers:all(?MODULE).

init_per_suite(Config) ->
    CertDir = ?config(priv_dir, Config),
    ok = gen_cert_chain(
        filename:join(CertDir, "ecdsa"),
        ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256"],
        []
    ),
    ok = gen_cert_chain(filename:join(CertDir, "rsa_sha1"), ["-newkey", "rsa:2048"], ["-sha1"]),
    SlhDsa =
        case slh_dsa_unsupported_reason() of
            false ->
                ok = gen_cert_chain(
                    filename:join(CertDir, "slh_dsa"), ["-newkey", ?SLH_DSA_ALG], []
                ),
                supported;
            Reason ->
                {unsupported, Reason}
        end,
    Apps = emqx_cth_suite:start([emqx], #{work_dir => emqx_cth_suite:work_dir(Config)}),
    [{apps, Apps}, {cert_dir, CertDir}, {slh_dsa, SlhDsa} | Config].

end_per_suite(Config) ->
    ok = emqx_cth_suite:stop(?config(apps, Config)).

init_per_testcase(Case, Config) ->
    ct:timetrap({seconds, 30}),
    case {lists:prefix("t_slh_dsa_", atom_to_list(Case)), ?config(slh_dsa, Config)} of
        {true, {unsupported, Reason}} -> {skip, Reason};
        _ -> Config
    end.

end_per_testcase(_Case, _Config) ->
    ok.

-doc """
Neither the listener nor the client sets `signature_algs`: the default schemes
of EMQX include SLH-DSA, so the handshake with an SLH-DSA certificate succeeds.
""".
t_slh_dsa_default(Config) ->
    with_listener(slh_dsa, #{}, Config, fun(Port) ->
        ?assertEqual(ok, mqtt_connect(Port, slh_dsa, #{}, Config))
    end).

-doc """
The listener sets `signature_algs = [default]`: it uses the default list of
`ssl`, which has no scheme for its own SLH-DSA certificate, so it rejects the
handshake.
""".
t_slh_dsa_listener_opt_out(Config) ->
    with_listener(slh_dsa, ?OPT_OUT, Config, fun(Port) ->
        ?assertMatch(
            {error, {tls_alert, {insufficient_security, _}}},
            mqtt_connect(Port, slh_dsa, #{}, Config)
        )
    end).

-doc """
The client sets `signature_algs = [default]`: it does not offer an SLH-DSA
scheme, so the listener rejects the handshake.
""".
t_slh_dsa_client_opt_out(Config) ->
    with_listener(slh_dsa, #{}, Config, fun(Port) ->
        ?assertMatch(
            {error, {tls_alert, {insufficient_security, _}}},
            mqtt_connect(Port, slh_dsa, ?OPT_OUT, Config)
        )
    end).

-doc """
A running listener that opts out of SLH-DSA rejects the handshake with
`no_suitable_signature_algorithm`. After its SSL options are updated to add an
SLH-DSA scheme, the same client connects, and the listener does not report the
error again.
""".
t_slh_dsa_listener_ssl_options_update(Config) ->
    with_listener(slh_dsa, ?OPT_OUT, Config, fun(Port) ->
        with_log_capture(fun() ->
            ?assertMatch(
                {error, {tls_alert, {insufficient_security, _}}},
                mqtt_connect(Port, slh_dsa, #{}, Config)
            ),
            ?assertMatch({ok, _}, wait_server_alert_log(?NO_SUITABLE_SIGALG, 5_000)),
            {ok, _} = emqx:update_config(
                [listeners, ssl, ?LISTENER],
                {update, #{
                    <<"ssl_options">> => #{
                        <<"signature_algs">> => <<"default,slh_dsa_sha2_128f">>
                    }
                }}
            ),
            ?assertEqual(ok, mqtt_connect(Port, slh_dsa, #{}, Config)),
            ?assertEqual(timeout, wait_server_alert_log(?NO_SUITABLE_SIGALG, 1_000))
        end)
    end).

-doc """
Both sides set an explicit list with `default` and one SLH-DSA scheme: the
handshake succeeds.
""".
t_slh_dsa_explicit_list(Config) ->
    SSLOpts = #{<<"signature_algs">> => <<"default,slh_dsa_sha2_128f">>},
    with_listener(slh_dsa, SSLOpts, Config, fun(Port) ->
        ?assertEqual(ok, mqtt_connect(Port, slh_dsa, SSLOpts, Config))
    end).

-doc """
A listener with an ECDSA certificate and the default schemes of EMQX accepts a
client that uses the default list of `ssl`.
""".
t_opt_out_client_connects_to_default_listener(Config) ->
    with_listener(ecdsa, #{}, Config, fun(Port) ->
        ?assertEqual(ok, mqtt_connect(Port, ecdsa, ?OPT_OUT, Config))
    end).

-doc """
With TLS 1.2 only, a listener and a client that list the TLS 1.3 name of an
ECDSA scheme connect. `ssl` takes this scheme only in the TLS 1.2 form
`{sha256, ecdsa}` when TLS 1.3 is disabled, so EMQX converts the name.
""".
t_tls12_only_tls13_scheme_name(Config) ->
    SSLOpts = #{
        <<"versions">> => [<<"tlsv1.2">>],
        <<"signature_algs">> => [<<"ecdsa_secp256r1_sha256">>]
    },
    with_listener(ecdsa, SSLOpts, Config, fun(Port) ->
        ?assertEqual(ok, mqtt_connect(Port, ecdsa, SSLOpts, Config))
    end).

-doc """
A client with the default schemes of EMQX accepts a server certificate that is
signed with SHA-1 RSA, as the default of `ssl` does.
""".
t_default_accepts_sha1_rsa_cert(Config) ->
    with_listener(rsa_sha1, #{}, Config, fun(Port) ->
        ?assertEqual(ok, mqtt_connect(Port, rsa_sha1, #{}, Config))
    end).

%%--------------------------------------------------------------------
%% Helpers
%%--------------------------------------------------------------------

with_listener(CertType, SSLOpts, Config, Fun) ->
    Dir = ?config(cert_dir, Config),
    Port = emqx_common_test_helpers:select_free_port(ssl),
    Name = ?LISTENER,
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

%% Forwards each log event to the test process.
with_log_capture(Fun) ->
    #{level := PrimaryLevel} = logger:get_primary_config(),
    ok = logger:add_handler(?MODULE, ?MODULE, #{
        level => all,
        config => #{pid => self()}
    }),
    ok = logger:set_primary_config(level, all),
    try
        Fun()
    after
        logger:set_primary_config(level, PrimaryLevel),
        logger:remove_handler(?MODULE)
    end.

%% logger handler callback
log(Event, #{config := #{pid := Pid}}) ->
    Text = logger_formatter:format(Event, #{single_line => true, template => [msg]}),
    Pid ! {log, unicode:characters_to_list(Text)}.

%% Waits for the log event of `ssl' for an alert that the listener sends.
%% `ssl' logs one such event for each alert, and its text starts with
%% "TLS server:". Other events, such as the report of the connection
%% supervisor, can repeat the alert text, so they are skipped.
wait_server_alert_log(Pattern, Timeout) ->
    receive
        {log, "TLS server:" ++ _ = Text} ->
            case string:find(Text, Pattern) of
                nomatch -> wait_server_alert_log(Pattern, Timeout);
                _ -> {ok, Text}
            end;
        {log, _} ->
            wait_server_alert_log(Pattern, Timeout)
    after Timeout ->
        timeout
    end.

cert_path(Dir, CertType, File) ->
    iolist_to_binary(filename:join([Dir, atom_to_list(CertType), File])).

slh_dsa_unsupported_reason() ->
    PubKeys = proplists:get_value(public_keys, crypto:supports()),
    case lists:member(?SLH_DSA_SCHEME, PubKeys) of
        true ->
            case openssl_can_make_slh_dsa_key() of
                true -> false;
                false -> "the openssl command cannot make SLH-DSA keys"
            end;
        false ->
            {_, _, LibName} = hd(crypto:info_lib()),
            "crypto has no SLH-DSA support: " ++ binary_to_list(LibName)
    end.

openssl_can_make_slh_dsa_key() ->
    try
        ok = openssl(["genpkey", "-algorithm", ?SLH_DSA_ALG, "-out", "/dev/null"]),
        true
    catch
        error:_ -> false
    end.

%% A CA and a server certificate for `localhost', signed by the CA. The
%% certificates are valid for one day, so they cannot expire in CI.
gen_cert_chain(Dir, NewKey, SignOpts) ->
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
    openssl(
        ["x509", "-req", "-days", "1", "-copy_extensions", "copyall"] ++
            SignOpts ++
            ["-in", F("server.csr"), "-CA", F("ca.pem"), "-CAkey", F("ca.key")] ++
            ["-CAcreateserial", "-out", F("server.pem")]
    ).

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
