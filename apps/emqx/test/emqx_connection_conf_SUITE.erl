%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_connection_conf_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("emqx/include/asserts.hrl").
-include_lib("emqx/include/emqx_mqtt.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("emqx/include/emqx_connection_conf.hrl").
-include_lib("emqx/include/emqx_session_mem.hrl").
-include_lib("emqx/include/emqx_schema.hrl").

-define(FRAME_KEY(Zone), {emqx_connection_conf, Zone, frame}).
-define(CONN_KEY(Listener, Zone), {emqx_connection_conf, Listener, Zone, conf}).
-define(SESSION_KEY(Zone), {emqx_connection_conf, Zone, session}).
-define(SOCKET_LISTENER, {tcp, socket}).
-define(PROTO_VERS, [v3, v4, v5]).

-define(SOCKET_PORT, 21883).
-define(GEN_TCP_FRAME_PORT, 21884).
-define(GEN_TCP_CHUNK_PORT, 21885).
-define(WS_PORT, 21886).
-define(QUIC_PORT, 21887).

-define(TCP_CASES, [
    t_shared_after_connect,
    t_absent_entry,
    t_client_max_packet_size,
    t_connection_min_heap_size,
    t_pre_connect_strict_mode,
    t_parse_error,
    t_zone_conf_shared,
    t_zone_conf_absent_entry,
    t_zone_changed,
    t_global_config_change,
    t_zone_config_change
]).

-define(QUIC_CASES, [
    t_zone_conf_shared,
    t_zone_changed
]).

-define(WS_CASES, [
    t_shared_after_connect,
    t_absent_entry,
    t_client_max_packet_size
]).

all() ->
    [
        {group, socket},
        {group, gen_tcp_frame},
        {group, gen_tcp_chunk},
        {group, ws}
    ] ++ quic_groups() ++
        [
            t_first_connection_registers,
            t_frame_registration_uses_current_config,
            t_conn_registration_uses_current_config,
            t_session_registration_uses_current_config,
            t_registration_after_zone_removal,
            t_build_matches_frame,
            t_session_retry_interval_zero,
            t_zone_conf_change_keeps_frame_shared,
            t_listener_config_change,
            t_listener_unrelated_change_keeps_entry,
            t_listener_delete_erases_entry,
            t_zone_removal,
            t_shutdown_erases_entries,
            t_restart_rebuilds_entries
        ].

groups() ->
    [
        {socket, [], ?TCP_CASES},
        {gen_tcp_frame, [], ?TCP_CASES},
        {gen_tcp_chunk, [], ?TCP_CASES},
        {ws, [], ?WS_CASES},
        {quic, [], ?QUIC_CASES}
    ].

-ifndef(BUILD_WITHOUT_QUIC).
quic_groups() -> [{group, quic}].
-else.
quic_groups() -> [].
-endif.

init_per_group(socket, Config) ->
    [
        {port, ?SOCKET_PORT},
        {transport, tcp},
        {conn_mod, emqx_socket_connection},
        {listener, ?SOCKET_LISTENER}
        | Config
    ];
init_per_group(gen_tcp_frame, Config) ->
    [
        {port, ?GEN_TCP_FRAME_PORT},
        {transport, tcp},
        {conn_mod, emqx_connection},
        {listener, {tcp, frame}}
        | Config
    ];
init_per_group(gen_tcp_chunk, Config) ->
    [
        {port, ?GEN_TCP_CHUNK_PORT},
        {transport, tcp},
        {conn_mod, emqx_connection},
        {listener, {tcp, chunk}}
        | Config
    ];
init_per_group(quic, Config) ->
    [
        {port, ?QUIC_PORT},
        {transport, quic},
        {conn_mod, emqx_connection},
        {listener, {quic, default}}
        | Config
    ];
init_per_group(ws, Config) ->
    [{port, ?WS_PORT}, {transport, ws}, {conn_mod, emqx_ws_connection} | Config].

end_per_group(_Group, _Config) ->
    ok.

init_per_testcase(Case, Config) ->
    Apps = emqx_cth_suite:start(
        [{emqx, listeners_conf()}],
        #{work_dir => emqx_cth_suite:work_dir(Case, Config)}
    ),
    %% Start each case with the entries of the zone in place, as on a node
    %% that has served a connection before. A case about the first connection
    %% erases them itself.
    _ = emqx_connection_conf:pre_connect_codec(default),
    _ = emqx_connection_conf:session_conf(default),
    case proplists:get_value(listener, Config) of
        undefined -> ok;
        Listener -> _ = emqx_connection_conf:conn_conf(Listener, default)
    end,
    ok = emqx_connection_conf:sync(),
    [{apps, Apps} | Config].

end_per_testcase(_Case, Config) ->
    catch meck:unload(),
    emqx_cth_suite:stop(?config(apps, Config)).

listeners_conf() ->
    """
    listeners.tcp.default.enable = false
    listeners.ssl.default.enable = false
    listeners.wss.default.enable = false
    listeners.tcp.socket {
      bind = "127.0.0.1:21883"
      tcp_backend = socket
    }
    listeners.tcp.frame {
      bind = "127.0.0.1:21884"
      tcp_backend = gen_tcp
      parse_unit = frame
    }
    listeners.tcp.chunk {
      bind = "127.0.0.1:21885"
      tcp_backend = gen_tcp
      parse_unit = chunk
    }
    listeners.ws.default.bind = "127.0.0.1:21886"
    listeners.quic.default {
      enable = true
      bind = "127.0.0.1:21887"
      ssl_options.hibernate_after = 1h
    }
    """.

%%--------------------------------------------------------------------
%% Test cases
%%--------------------------------------------------------------------

-doc """
With no entries for its listener and zone, the first connection builds and
registers all three, and the next connection shares them.
""".
t_first_connection_registers(_Config) ->
    Config = socket_config(),
    _ = persistent_term:erase(?FRAME_KEY(default)),
    _ = persistent_term:erase(?CONN_KEY(?SOCKET_LISTENER, default)),
    _ = persistent_term:erase(?SESSION_KEY(default)),
    C1 = connect(Config, v5),
    ok = emqx_connection_conf:sync(),
    Frame = persistent_term:get(?FRAME_KEY(default)),
    Conf = persistent_term:get(?CONN_KEY(?SOCKET_LISTENER, default)),
    SessionConf = persistent_term:get(?SESSION_KEY(default)),
    ?assertMatch(
        #{connect := #{initial_parse_state := _, serialize_opts := _}, common := Common} when
            map_size(Common) =:= 3,
        Frame
    ),
    ?assertMatch(#conf{listener = ?SOCKET_LISTENER, zone = default}, Conf),
    %% The first connection's own terms equal the registered ones.
    ?assertEqual(Conf, conn_conf_of(C1)),
    ?assertEqual(SessionConf, session_conf_of(C1)),
    #{common := #{?MQTT_PROTO_V5 := #{initial_parse_state := ParseState}}} = Frame,
    ?assertMatch({ParseState, _}, frame_state(Config, C1)),
    C2 = connect(Config, v5),
    ?assertEqual(#{initial_parse_state => true, serialize_opts => true}, held_shared(C2, 5)),
    ?assert(held_conn_conf(C2, ?SOCKET_LISTENER, default)),
    ?assert(held_session_conf(C2, default)),
    ok = emqtt:stop(C1),
    ok = emqtt:stop(C2).
-doc """
The cached terms match, term for term, what `emqx_frame` builds from the zone
config: before CONNECT and after CONNECT for each protocol version.
""".
t_build_matches_frame(_Config) ->
    {ok, _} = emqx:update_config([mqtt, strict_mode], true),
    FrameOpts = emqx_connection_conf:frame_opts(default),
    ?assertMatch(#{strict_mode := true, expect_connect := true}, FrameOpts),
    #{connect := PreConnect, common := Common} = persistent_term:get(?FRAME_KEY(default)),
    InitialParseState = emqx_frame:initial_parse_state(FrameOpts),
    ?assertEqual(
        #{
            initial_parse_state => InitialParseState,
            serialize_opts => emqx_frame:initial_serialize_opts(FrameOpts)
        },
        PreConnect
    ),
    ?assertEqual(
        #{
            ProtoVer => #{
                initial_parse_state => emqx_frame:post_connect_parse_state(
                    ProtoVer, InitialParseState
                ),
                serialize_opts => emqx_frame:serialize_opts(ProtoVer, ?MAX_PACKET_SIZE)
            }
         || ProtoVer <- [?MQTT_PROTO_V3, ?MQTT_PROTO_V4, ?MQTT_PROTO_V5]
        },
        Common
    ),
    maps:foreach(
        fun(_ProtoVer, #{serialize_opts := SerializeOpts}) ->
            ?assertMatch(#{max_size := ?MAX_PACKET_SIZE}, SerializeOpts)
        end,
        Common
    ).

-doc """
Two connections of each protocol version in the same zone share their
codec and session settings, and messages flow for all three protocol versions.
""".
t_shared_after_connect(Config) ->
    lists:foreach(
        fun(ProtoVer) ->
            C1 = connect(Config, ProtoVer),
            C2 = connect(Config, ProtoVer),
            V = proto_ver(ProtoVer),
            ?assertEqual(
                #{initial_parse_state => true, serialize_opts => true}, held_shared(C1, V)
            ),
            ?assertEqual(
                #{initial_parse_state => true, serialize_opts => true}, held_shared(C2, V)
            ),
            ?assert(held_session_conf(C1, default)),
            ?assert(held_session_conf(C2, default)),
            {_ParseState, SerializeOpts} = frame_state(Config, C1),
            ?assertMatch(
                #{version := V, max_size := ?MAX_PACKET_SIZE},
                SerializeOpts
            ),
            ok = assert_pubsub(C1, C2),
            ok = emqtt:stop(C1),
            ok = emqtt:stop(C2)
        end,
        ?PROTO_VERS
    ).

-doc """
A connection whose zone has no cache entry builds the same terms locally and
behaves the same as one whose zone has an entry.
""".
t_absent_entry(Config) ->
    Present = [
        {ProtoVer, frame_state(Config, C), C}
     || ProtoVer <- ?PROTO_VERS, C <- [connect(Config, ProtoVer)]
    ],
    lists:foreach(
        fun({ProtoVer, PresentState, PresentClient}) ->
            _ = persistent_term:erase(?FRAME_KEY(default)),
            C = connect(Config, ProtoVer),
            ?assertEqual(PresentState, frame_state(Config, C)),
            ok = assert_pubsub(C, PresentClient),
            ok = assert_pubsub(PresentClient, C),
            ok = emqtt:stop(C),
            ok = emqtt:stop(PresentClient)
        end,
        Present
    ).

-doc """
An MQTT 5 client that sends `Maximum-Packet-Size` keeps its own serializer
options and does not receive larger packets. A client that does not send it
gets the default limit and the shared serializer options.
""".
t_client_max_packet_size(Config) ->
    Small = connect(Config, v5, [{properties, #{'Maximum-Packet-Size' => 1024}}]),
    Default = connect(Config, v5),
    ?assertEqual(#{initial_parse_state => true, serialize_opts => false}, held_shared(Small, 5)),
    ?assertEqual(#{initial_parse_state => true, serialize_opts => true}, held_shared(Default, 5)),
    {_, SmallSerialize} = frame_state(Config, Small),
    ?assertMatch(#{max_size := 1024}, SmallSerialize),
    {_, DefaultSerialize} = frame_state(Config, Default),
    ?assertMatch(#{max_size := ?MAX_PACKET_SIZE}, DefaultSerialize),
    Topic = <<"t/max_packet_size">>,
    {ok, _, [0]} = emqtt:subscribe(Small, Topic, 0),
    {ok, _, [0]} = emqtt:subscribe(Default, Topic, 0),
    Big = binary:copy(<<"x">>, 2048),
    ok = emqtt:publish(Default, Topic, Big, 0),
    ?assertReceive({publish, #{client_pid := Default, payload := Big}}),
    ?assertNotReceive({publish, #{client_pid := Small}}, 500),
    ok = emqtt:publish(Default, Topic, <<"small">>, 0),
    ?assertReceive({publish, #{client_pid := Small, payload := <<"small">>}}),
    ok = emqtt:stop(Small),
    ok = emqtt:stop(Default).

-doc """
Before CONNECT a connection holds the shared pre-CONNECT terms: a parser that
is strict when the zone says so, and a serializer without a strict mode.
""".
t_pre_connect_strict_mode(Config) ->
    {ok, _} = emqx:update_config([mqtt, strict_mode], true),
    #{connect := PreConnect} = persistent_term:get(?FRAME_KEY(default)),
    #{initial_parse_state := PreParseState, serialize_opts := PreSerialize} = PreConnect,
    ?assertMatch(#{strict_mode := true}, emqx_connection_conf:frame_opts(default)),
    ?assertNot(is_map_key(strict_mode, PreSerialize)),
    {Sock, Pid} = raw_connect(Config),
    ?assertEqual({PreParseState, PreSerialize}, frame_state(Config, Pid)),
    ?assertEqual(#{initial_parse_state => true, serialize_opts => true}, held_pre_connect(Pid)),
    ConnPkt = ?CONNECT_PACKET(#mqtt_packet_connect{
        proto_ver = ?MQTT_PROTO_V5,
        proto_name = <<"MQTT">>,
        clientid = <<"strict_mode_client">>
    }),
    ok = gen_tcp:send(Sock, emqx_frame:serialize(ConnPkt, ?MQTT_PROTO_V5)),
    {ok, ConnAckBin} = gen_tcp:recv(Sock, 0, 5000),
    ?assertMatch(
        {?CONNACK_PACKET(?RC_SUCCESS), _, _},
        emqx_frame:parse(ConnAckBin, emqx_frame:initial_parse_state(#{version => ?MQTT_PROTO_V5}))
    ),
    {_, PostSerialize} = frame_state(Config, Pid),
    ?assertMatch(#{version := ?MQTT_PROTO_V5}, PostSerialize),
    ?assertEqual(#{initial_parse_state => true, serialize_opts => true}, held_shared(Pid, 5)),
    ok = gen_tcp:close(Sock).

-doc """
A CONNECT that fails to parse after its protocol version is read closes the
connection without a crash. The connection keeps its shared pre-CONNECT
terms up to the end.
""".
t_parse_error(Config) ->
    {Sock, Pid} = raw_connect(Config),
    ?assertEqual(#{initial_parse_state => true, serialize_opts => true}, held_pre_connect(Pid)),
    MRef = monitor(process, Pid),
    %% MQTT 5 CONNECT with the reserved connect flag set.
    ok = gen_tcp:send(Sock, <<16, 10, 0, 4, "MQTT", 5, 1, 0, 60>>),
    ?assertReceive({'DOWN', MRef, process, Pid, _}, 5000),
    ?assertEqual({error, closed}, gen_tcp:recv(Sock, 0, 5000)).

-doc """
A change to the global `mqtt.max_packet_size` rebuilds the entry of every
zone. An existing connection keeps working with its own terms. A new connection
shares the new terms and uses the configured heap floor.
""".
t_global_config_change(Config) ->
    Listener = ?config(listener, Config),
    {ok, _} = emqx:update_config([zones], #{<<"other">> => #{}}),
    ok = ensure_entries(Listener, [default, other]),
    Old = persistent_term:get(?FRAME_KEY(default)),
    OldOther = persistent_term:get(?FRAME_KEY(other)),
    OldSession = persistent_term:get(?SESSION_KEY(default)),
    OldOtherSession = persistent_term:get(?SESSION_KEY(other)),
    #{common := #{?MQTT_PROTO_V5 := #{initial_parse_state := OldParseState}}} = Old,
    C1 = connect(Config, v5),
    {ok, _} = emqx:update_config([mqtt, max_packet_size], <<"2MB">>),
    {ok, _} = emqx:update_config([mqtt, min_heap_size], 987),
    ?assertEqual([{min_heap_size, 987}], emqx_connection_conf:spawn_opts(Listener, other)),
    assert_zone_entry(default, 2 * 1024 * 1024, Old),
    assert_zone_entry(other, 2 * 1024 * 1024, OldOther),
    ?assert(erts_debug:same(OldSession, persistent_term:get(?SESSION_KEY(default)))),
    ?assert(erts_debug:same(OldOtherSession, persistent_term:get(?SESSION_KEY(other)))),
    %% Existing connection keeps the terms it had: runtime copied them into its heap
    %% when the old entry was replaced.
    ?assertMatch({OldParseState, _}, frame_state(Config, C1)),
    ?assertEqual(#{initial_parse_state => false, serialize_opts => false}, held_shared(C1, 5)),
    C2 = connect(Config, v5),
    ?assertEqual({min_heap_size, 987}, process_info(conn_pid(C2), min_heap_size)),
    ?assertEqual(#{initial_parse_state => true, serialize_opts => true}, held_shared(C2, 5)),
    ?assert(held_session_conf(C2, default)),
    ok = assert_pubsub(C1, C2),
    ok = assert_pubsub(C2, C1),
    ok = emqtt:stop(C1),
    ok = emqtt:stop(C2).

-doc """
A change to one zone rebuilds its frame and session entries. Existing
connections keep their settings. New connections use the new heap floor
and share the new terms.
""".
t_zone_config_change(Config) ->
    Listener = ?config(listener, Config),
    ok = ensure_entries(Listener, [default]),
    Old = persistent_term:get(?FRAME_KEY(default)),
    OldSession = persistent_term:get(?SESSION_KEY(default)),
    #{common := #{?MQTT_PROTO_V5 := #{initial_parse_state := OldParseState}}} = Old,
    C1 = connect(Config, v5),
    {ok, _} = emqx:update_config(
        [zones],
        #{
            <<"default">> => #{
                <<"mqtt">> => #{
                    <<"max_packet_size">> => <<"3MB">>,
                    <<"min_heap_size">> => 1598,
                    <<"max_subscriptions">> => 25,
                    <<"retry_interval">> => <<"25s">>,
                    <<"await_rel_timeout">> => <<"5s">>
                }
            }
        }
    ),
    assert_zone_entry(default, 3 * 1024 * 1024, Old),
    ?assertEqual(
        OldSession#session_conf{
            max_subscriptions = 25,
            retry_interval = 25000,
            await_rel_timeout = 5000
        },
        emqx_connection_conf:session_conf(default)
    ),
    ?assertEqual(OldSession, session_conf_of(C1)),
    ?assertNot(held_session_conf(C1, default)),
    %% Existing connection keeps the terms it had: runtime copied them into its heap
    %% when the old entry was replaced.
    ?assertMatch({OldParseState, _}, frame_state(Config, C1)),
    ?assertEqual(#{initial_parse_state => false, serialize_opts => false}, held_shared(C1, 5)),
    C2 = connect(Config, v5),
    ?assertEqual({min_heap_size, 1598}, process_info(conn_pid(C2), min_heap_size)),
    ?assertEqual(#{initial_parse_state => true, serialize_opts => true}, held_shared(C2, 5)),
    ?assert(held_session_conf(C2, default)),
    ok = assert_pubsub(C1, C2),
    ok = assert_pubsub(C2, C1),
    ok = emqtt:stop(C1),
    ok = emqtt:stop(C2).

-doc "A new connection uses the default minimum heap size.".
t_connection_min_heap_size(Config) ->
    C = connect(Config, v5),
    ?assertEqual({min_heap_size, 233}, process_info(conn_pid(C), min_heap_size)),
    ok = emqtt:stop(C).

-doc "Session retry intervals normalize zero to infinity and preserve other values.".
t_session_retry_interval_zero(_Config) ->
    {ok, _} = emqx:update_config(
        [zones],
        #{
            <<"zero">> => #{<<"mqtt">> => #{<<"retry_interval">> => <<"0ms">>}},
            <<"finite">> => #{<<"mqtt">> => #{<<"retry_interval">> => <<"1s">>}},
            <<"inf">> => #{<<"mqtt">> => #{<<"retry_interval">> => <<"infinity">>}}
        }
    ),
    ok = emqx_connection_conf:sync(),
    ?assertMatch(#session_conf{retry_interval = infinity}, emqx_connection_conf:session_conf(zero)),
    ?assertMatch(#session_conf{retry_interval = 1000}, emqx_connection_conf:session_conf(finite)),
    ?assertMatch(#session_conf{retry_interval = infinity}, emqx_connection_conf:session_conf(inf)).

-doc """
A change to a listener setting held in `#conf{}` rebuilds the entry of that
listener, and a new connection shares the new record.
""".
t_listener_config_change(_Config) ->
    Config = socket_config(),
    {tcp, Name} = ?SOCKET_LISTENER,
    OldRaw = emqx_config:get_raw([listeners, tcp, Name]),
    ok = ensure_entries(?SOCKET_LISTENER, [default]),
    Old = persistent_term:get(?CONN_KEY(?SOCKET_LISTENER, default)),
    ?assertNotMatch(#conf{active_n = 77}, Old),
    TcpOpts = maps:get(<<"tcp_options">>, OldRaw, #{}),
    {ok, _} = emqx:update_config(
        [listeners, tcp, Name],
        {update, OldRaw#{<<"tcp_options">> => TcpOpts#{<<"active_n">> => 77}}}
    ),
    %% The update rebuilds the entry in place, before the call returns.
    New = persistent_term:get(?CONN_KEY(?SOCKET_LISTENER, default)),
    ?assertEqual(Old#conf{active_n = 77}, New),
    C = connect(Config, v5),
    ?assert(held_conn_conf(C, ?SOCKET_LISTENER, default)),
    ok = emqtt:stop(C).

-doc """
A listener update that leaves every setting held in `#conf{}` as it was keeps
the entry: the same instance stays shared, nothing is rewritten.
""".
t_listener_unrelated_change_keeps_entry(_Config) ->
    Config = socket_config(),
    {tcp, Name} = ?SOCKET_LISTENER,
    OldRaw = emqx_config:get_raw([listeners, tcp, Name]),
    ok = ensure_entries(?SOCKET_LISTENER, [default]),
    Old = persistent_term:get(?CONN_KEY(?SOCKET_LISTENER, default)),
    ?assertNotEqual(7777, maps:get(<<"max_connections">>, OldRaw, undefined)),
    {ok, _} = emqx:update_config(
        [listeners, tcp, Name],
        {update, OldRaw#{<<"max_connections">> => 7777}}
    ),
    ?assert(erts_debug:same(Old, persistent_term:get(?CONN_KEY(?SOCKET_LISTENER, default)))),
    C = connect(Config, v5),
    ?assert(held_conn_conf(C, ?SOCKET_LISTENER, default)),
    ok = emqtt:stop(C).

-doc "Deleting a listener erases its entries. The entries of the other listeners stay.".
t_listener_delete_erases_entry(_Config) ->
    Listener = {tcp, tmp_listener},
    {ok, _} = emqx:update_config(
        [listeners, tcp, tmp_listener],
        {create, #{<<"bind">> => <<"127.0.0.1:21887">>, <<"enable">> => false}}
    ),
    ok = ensure_entries(?SOCKET_LISTENER, [default]),
    ok = ensure_entries(Listener, [default]),
    Kept = persistent_term:get(?CONN_KEY(?SOCKET_LISTENER, default)),
    ?assertMatch(#conf{listener = Listener}, persistent_term:get(?CONN_KEY(Listener, default))),
    {ok, _} = emqx:update_config([listeners, tcp, tmp_listener], ?TOMBSTONE_CONFIG_CHANGE_REQ),
    ?assertEqual(undefined, persistent_term:get(?CONN_KEY(Listener, default), undefined)),
    ?assert(erts_debug:same(Kept, persistent_term:get(?CONN_KEY(?SOCKET_LISTENER, default)))).

-doc """
A new zone gets its entries on first use, and removing the zone deletes
them. The entries of the other zones stay.
""".
t_zone_removal(_Config) ->
    ok = ensure_entries(?SOCKET_LISTENER, [default]),
    {ok, _} = emqx:update_config([zones], #{<<"tmpzone">> => #{}}),
    ?assertEqual(undefined, persistent_term:get(?FRAME_KEY(tmpzone), undefined)),
    ?assertEqual(undefined, persistent_term:get(?CONN_KEY(?SOCKET_LISTENER, tmpzone), undefined)),
    ?assertEqual(undefined, persistent_term:get(?SESSION_KEY(tmpzone), undefined)),
    ok = ensure_entries(?SOCKET_LISTENER, [tmpzone]),
    ?assertMatch(#session_conf{}, persistent_term:get(?SESSION_KEY(tmpzone))),
    ?assertMatch(#{connect := _, common := _}, persistent_term:get(?FRAME_KEY(tmpzone))),
    ?assertMatch(
        #conf{listener = ?SOCKET_LISTENER, zone = tmpzone},
        persistent_term:get(?CONN_KEY(?SOCKET_LISTENER, tmpzone))
    ),
    {ok, _} = emqx:update_config([zones], #{}),
    ?assertEqual(undefined, persistent_term:get(?FRAME_KEY(tmpzone), undefined)),
    ?assertEqual(undefined, persistent_term:get(?CONN_KEY(?SOCKET_LISTENER, tmpzone), undefined)),
    ?assertEqual(undefined, persistent_term:get(?SESSION_KEY(tmpzone), undefined)),
    ?assertMatch(#session_conf{}, persistent_term:get(?SESSION_KEY(default))),
    ?assertMatch(#{connect := _, common := _}, persistent_term:get(?FRAME_KEY(default))),
    ?assertMatch(#conf{zone = default}, persistent_term:get(?CONN_KEY(?SOCKET_LISTENER, default))).

-doc """
Two connections on the same listener and zone hold the same shared `#conf{}`,
and its fields match the listener and zone config.
""".
t_zone_conf_shared(Config) ->
    Listener = ?config(listener, Config),
    C1 = connect(Config, v5),
    C2 = connect(Config, v4),
    ?assert(held_conn_conf(C1, Listener, default)),
    ?assert(held_conn_conf(C2, Listener, default)),
    ?assertEqual(expected_conn_conf(Listener, default), conn_conf_of(C1)),
    ok = emqtt:stop(C1),
    ok = emqtt:stop(C2).

-doc """
A connection whose listener and zone have no `#conf{}` entry builds an equal
record locally and behaves the same.
""".
t_zone_conf_absent_entry(Config) ->
    Listener = ?config(listener, Config),
    _ = persistent_term:erase(?CONN_KEY(Listener, default)),
    C1 = connect(Config, v5),
    ok = emqx_connection_conf:sync(),
    C2 = connect(Config, v5),
    ?assertEqual(expected_conn_conf(Listener, default), conn_conf_of(C1)),
    ?assert(held_conn_conf(C2, Listener, default)),
    ok = assert_pubsub(C1, C2),
    ok = emqtt:stop(C1),
    ok = emqtt:stop(C2).

-doc """
A zone change on a live connection moves it to the shared `#conf{}` of its
listener and the new zone.
""".
t_zone_changed(Config) ->
    {ok, _} = emqx:update_config(
        [zones],
        #{<<"other">> => #{<<"force_gc">> => #{<<"count">> => 1234}}}
    ),
    Listener = ?config(listener, Config),
    C = connect(Config, v5),
    ?assert(held_conn_conf(C, Listener, default)),
    conn_pid(C) ! {event, {zone_changed, other}},
    ?retry(50, 20, ?assertMatch(#conf{zone = other}, conn_conf_of(C))),
    ?assertMatch(#conf{listener = Listener, zone = other, force_gc = {1234, _}}, conn_conf_of(C)),
    ok = emqx_connection_conf:sync(),
    ?assertEqual(conn_conf_of(C), persistent_term:get(?CONN_KEY(Listener, other))),
    ok = assert_pubsub(C, C),
    ok = emqtt:stop(C).

-doc """
A change to a zone setting held in `#conf{}` replaces only the connection
settings entries. Existing connections keep the shared frame terms, and new
connections share the new `#conf{}`.
""".
t_zone_conf_change_keeps_frame_shared(_Config) ->
    Config = socket_config(),
    ok = ensure_entries(?SOCKET_LISTENER, [default]),
    OldFrame = persistent_term:get(?FRAME_KEY(default)),
    OldZoneConf = persistent_term:get(?CONN_KEY(?SOCKET_LISTENER, default)),
    OldForceGc = emqx_config:get_raw([force_gc]),
    C1 = connect(Config, v5),
    {ok, _} = emqx:update_config([force_gc], OldForceGc#{<<"count">> => 4321}),
    ?assertMatch(
        #conf{force_gc = {4321, _}}, persistent_term:get(?CONN_KEY(?SOCKET_LISTENER, default))
    ),
    ?assertNotEqual(OldZoneConf, persistent_term:get(?CONN_KEY(?SOCKET_LISTENER, default))),
    ?assert(erts_debug:same(OldFrame, persistent_term:get(?FRAME_KEY(default)))),
    %% The existing connection still shares the frame terms and keeps its own
    %% copy of the old zone settings.
    ?assertEqual(#{initial_parse_state => true, serialize_opts => true}, held_shared(C1, 5)),
    ?assertNot(held_conn_conf(C1, ?SOCKET_LISTENER, default)),
    ?assertEqual(OldZoneConf, conn_conf_of(C1)),
    C2 = connect(Config, v5),
    ?assert(held_conn_conf(C2, ?SOCKET_LISTENER, default)),
    ok = assert_pubsub(C1, C2),
    ok = emqtt:stop(C1),
    ok = emqtt:stop(C2).

-doc "An orderly stop of the server erases the entries it owns.".
t_shutdown_erases_entries(_Config) ->
    ok = ensure_entries(?SOCKET_LISTENER, [default]),
    ok = supervisor:terminate_child(emqx_kernel_sup, emqx_connection_conf),
    ?assertEqual(undefined, persistent_term:get(?CONN_KEY(?SOCKET_LISTENER, default), undefined)),
    ?assertEqual(undefined, persistent_term:get(?FRAME_KEY(default), undefined)),
    ?assertEqual(undefined, persistent_term:get(?SESSION_KEY(default), undefined)),
    {ok, _} = supervisor:restart_child(emqx_kernel_sup, emqx_connection_conf),
    C = connect(socket_config(), v5),
    ok = emqx_connection_conf:sync(),
    ?assertEqual(expected_conn_conf(?SOCKET_LISTENER, default), conn_conf_of(C)),
    ok = emqtt:stop(C).

-doc """
A server restarted after a crash rebuilds the entries it takes back from
`persistent_term` for the current config, and drops the ones whose zone is
gone. An entry left by an earlier application run with another config must
not survive.
""".
t_restart_rebuilds_entries(_Config) ->
    ok = ensure_entries(?SOCKET_LISTENER, [default]),
    Conf = persistent_term:get(?CONN_KEY(?SOCKET_LISTENER, default)),
    Frame = persistent_term:get(?FRAME_KEY(default)),
    SessionConf = persistent_term:get(?SESSION_KEY(default)),
    %% Plant entries of a config that is not the current one.
    persistent_term:put(?CONN_KEY(?SOCKET_LISTENER, default), Conf#conf{sendq_watermark = 5}),
    persistent_term:put(?FRAME_KEY(gone_zone), Frame),
    persistent_term:put(?CONN_KEY(?SOCKET_LISTENER, gone_zone), Conf#conf{zone = gone_zone}),
    persistent_term:put(?SESSION_KEY(default), SessionConf#session_conf{max_subscriptions = 3}),
    persistent_term:put(?SESSION_KEY(gone_zone), SessionConf),
    Pid = whereis(emqx_connection_conf),
    exit(Pid, kill),
    ?retry(50, 100, true = is_restarted(Pid)),
    ?assertEqual(Conf, persistent_term:get(?CONN_KEY(?SOCKET_LISTENER, default))),
    ?assert(erts_debug:same(Frame, persistent_term:get(?FRAME_KEY(default)))),
    ?assertEqual(SessionConf, persistent_term:get(?SESSION_KEY(default))),
    ?assertEqual(undefined, persistent_term:get(?FRAME_KEY(gone_zone), undefined)),
    ?assertEqual(undefined, persistent_term:get(?CONN_KEY(?SOCKET_LISTENER, gone_zone), undefined)),
    ?assertEqual(undefined, persistent_term:get(?SESSION_KEY(gone_zone), undefined)),
    %% The rebuilt entries are the ones the server owns from now on.
    C = connect(socket_config(), v5),
    ?assert(held_conn_conf(C, ?SOCKET_LISTENER, default)),
    ok = emqtt:stop(C).

-doc "A delayed frame registration uses the active packet size limit.".
t_frame_registration_uses_current_config(_Config) ->
    NewZones = #{
        <<"tmpzone">> => #{<<"mqtt">> => #{<<"max_packet_size">> => <<"3MB">>}}
    },
    GetConf = fun() -> emqx_connection_conf:pre_connect_codec(tmpzone) end,
    Old = register_after_config_change([zones, tmpzone], GetConf, NewZones),
    ok = emqx_connection_conf:sync(),
    #{connect := New = #{initial_parse_state := ParseState}} = persistent_term:get(
        ?FRAME_KEY(tmpzone)
    ),
    ?assertNotEqual(Old, New),
    ?assertEqual(
        emqx_frame:initial_parse_state(emqx_connection_conf:frame_opts(tmpzone)),
        ParseState
    ).

-doc "A delayed connection registration uses the active garbage collection settings.".
t_conn_registration_uses_current_config(_Config) ->
    NewZones = #{<<"tmpzone">> => #{<<"force_gc">> => #{<<"count">> => 1234}}},
    GetConf = fun() -> emqx_connection_conf:conn_conf(?SOCKET_LISTENER, tmpzone) end,
    Old = register_after_config_change([zones, tmpzone], GetConf, NewZones),
    ok = emqx_connection_conf:sync(),
    New = persistent_term:get(?CONN_KEY(?SOCKET_LISTENER, tmpzone)),
    ?assertNotEqual(Old, New),
    ?assertEqual(expected_conn_conf(?SOCKET_LISTENER, tmpzone), New).

-doc "A delayed session registration uses the active subscription limit.".
t_session_registration_uses_current_config(_Config) ->
    NewZones = #{<<"tmpzone">> => #{<<"mqtt">> => #{<<"max_subscriptions">> => 25}}},
    GetConf = fun() -> emqx_connection_conf:session_conf(tmpzone) end,
    Old = register_after_config_change([zones, tmpzone, mqtt], GetConf, NewZones),
    ok = emqx_connection_conf:sync(),
    New = persistent_term:get(?SESSION_KEY(tmpzone)),
    ?assertNotEqual(Old, New),
    ?assertEqual(Old#session_conf{max_subscriptions = 25}, New).

-doc "A delayed frame registration does not recreate an entry of a removed zone.".
t_registration_after_zone_removal(_Config) ->
    GetConf = fun() -> emqx_connection_conf:pre_connect_codec(tmpzone) end,
    _ = register_after_config_change([zones, tmpzone], GetConf, #{}),
    ok = emqx_connection_conf:sync(),
    ?assertEqual(undefined, persistent_term:get(?FRAME_KEY(tmpzone), undefined)).

%%--------------------------------------------------------------------
%% Helpers
%%--------------------------------------------------------------------

register_after_config_change(ReadPath, GetConf, NewZones) ->
    {ok, _} = emqx:update_config([zones], #{}),
    {ok, _} = emqx:update_config([zones], #{<<"tmpzone">> => #{}}),
    Caller = self(),
    ok = meck:new(emqx_config, [passthrough]),
    ok = meck:expect(emqx_config, get, fun(Path) ->
        Conf = meck:passthrough([Path]),
        case {self(), Path} of
            {Caller, ReadPath} ->
                %% Complete the update before the caller registers its old terms.
                {ok, _} = emqx:update_config([zones], NewZones);
            _ ->
                ok
        end,
        Conf
    end),
    try
        GetConf()
    after
        meck:unload(emqx_config)
    end.

assert_zone_entry(Zone, MaxSize, Old) ->
    New = persistent_term:get(?FRAME_KEY(Zone)),
    ?assertNotEqual(Old, New),
    FrameOpts = emqx_connection_conf:frame_opts(Zone),
    ?assertMatch(#{max_size := MaxSize}, FrameOpts),
    #{common := #{?MQTT_PROTO_V5 := #{initial_parse_state := ParseState}}} = New,
    ?assertEqual(
        emqx_frame:post_connect_parse_state(
            ?MQTT_PROTO_V5, emqx_frame:initial_parse_state(FrameOpts)
        ),
        ParseState
    ).

connect(Config, ProtoVer) ->
    connect(Config, ProtoVer, []).

connect(Config, ProtoVer, Opts) ->
    ClientId = iolist_to_binary(io_lib:format("c-~p", [erlang:unique_integer([positive])])),
    {ok, C} = emqtt:start_link([
        {clientid, ClientId},
        {host, "127.0.0.1"},
        {port, ?config(port, Config)},
        {proto_ver, ProtoVer}
        | Opts
    ]),
    unlink(C),
    {ok, _} =
        case ?config(transport, Config) of
            tcp -> emqtt:connect(C);
            ws -> emqtt:ws_connect(C);
            quic -> emqtt:quic_connect(C)
        end,
    C.

proto_ver(v3) -> ?MQTT_PROTO_V3;
proto_ver(v4) -> ?MQTT_PROTO_V4;
proto_ver(v5) -> ?MQTT_PROTO_V5.

assert_pubsub(Pub, Sub) ->
    Topic = iolist_to_binary(io_lib:format("t/~p", [erlang:unique_integer([positive])])),
    {ok, _, [1]} = emqtt:subscribe(Sub, Topic, 1),
    {ok, _} = emqtt:publish(Pub, Topic, <<"hello">>, 1),
    ?assertReceive({publish, #{client_pid := Sub, topic := Topic, payload := <<"hello">>}}),
    ok.

conn_pid(Client) when is_pid(Client) ->
    case proc_lib:initial_call(Client) of
        {emqtt, _, _} ->
            ClientId = proplists:get_value(clientid, emqtt:info(Client)),
            ?retry(50, 20, [_] = emqx_cm:lookup_channels(ClientId)),
            [Pid] = emqx_cm:lookup_channels(ClientId),
            Pid;
        _ ->
            Client
    end.

%% Open a TCP socket to the listener without sending CONNECT, and return it
%% with the connection process that serves it.
raw_connect(Config) ->
    Mod = ?config(conn_mod, Config),
    Before = conn_pids(Mod),
    {ok, Sock} = gen_tcp:connect(
        "127.0.0.1", ?config(port, Config), [binary, {active, false}, {packet, raw}]
    ),
    ?retry(50, 20, [_] = conn_pids(Mod) -- Before),
    [Pid] = conn_pids(Mod) -- Before,
    {Sock, Pid}.

conn_pids(Mod) ->
    [P || P <- erlang:processes(), is_conn_of(Mod, P)].

is_conn_of(Mod, Pid) ->
    case proc_lib:initial_call(Pid) of
        {Mod, _, _} -> true;
        _ -> false
    end.

%% The parse state (unwrapped from `{frame, _}') and the serializer options that
%% the connection process holds.
frame_state(_Config, Client) ->
    Pid = conn_pid(Client),
    Elements = state_elements(sys:get_state(Pid)),
    [ParseState] = [unwrap(E) || E <- Elements, is_parse_state(unwrap(E))],
    [SerializeOpts] = [E || E = #{version := _, max_size := _} <- Elements],
    {ParseState, SerializeOpts}.

held_shared(Client, ProtoVer) ->
    held(Client, fun() ->
        #{common := #{ProtoVer := Shared}} = persistent_term:get(?FRAME_KEY(default)),
        Shared
    end).

held_pre_connect(Pid) ->
    held(Pid, fun() ->
        #{connect := Shared} = persistent_term:get(?FRAME_KEY(default)),
        Shared
    end).

%% Check inside the connection process whether its state refers to the shared
%% terms themselves, not to equal copies.
held(Client, GetShared) ->
    Pid = conn_pid(Client),
    Self = self(),
    Ref = make_ref(),
    _ = sys:replace_state(Pid, fun(Misc) ->
        #{initial_parse_state := ParseState, serialize_opts := SerializeOpts} = GetShared(),
        Elements = state_elements(Misc),
        Self !
            {Ref, #{
                initial_parse_state => lists:any(
                    fun(E) -> erts_debug:same(unwrap(E), ParseState) end, Elements
                ),
                serialize_opts => lists:any(
                    fun(E) -> erts_debug:same(E, SerializeOpts) end, Elements
                )
            }},
        Misc
    end),
    receive
        {Ref, Result} -> Result
    after 5000 -> error(timeout)
    end.

is_restarted(OldPid) ->
    case whereis(emqx_connection_conf) of
        undefined -> false;
        OldPid -> false;
        _NewPid -> true
    end.

%% Register the entries of the listener in each zone through the API, as a
%% connection does, and wait for the server to write them.
ensure_entries(Listener, Zones) ->
    lists:foreach(
        fun(Zone) ->
            _ = emqx_connection_conf:pre_connect_codec(Zone),
            _ = emqx_connection_conf:conn_conf(Listener, Zone),
            _ = emqx_connection_conf:session_conf(Zone)
        end,
        Zones
    ),
    emqx_connection_conf:sync().

socket_config() ->
    [
        {port, ?SOCKET_PORT},
        {transport, tcp},
        {conn_mod, emqx_socket_connection},
        {listener, ?SOCKET_LISTENER}
    ].

expected_conn_conf(Listener, Zone) ->
    {ActiveN, Watermark} = expected_listener_settings(Listener),
    #conf{
        listener = Listener,
        zone = Zone,
        active_n = ActiveN,
        sendq_watermark = Watermark,
        hibernate_after = emqx_config:get_zone_conf(Zone, [mqtt, hibernate_after]),
        minor_gc_every = emqx_config:get_zone_conf(Zone, [mqtt, minor_gc_every]),
        minor_gc_after = emqx_config:get_zone_conf(Zone, [mqtt, minor_gc_after]),
        force_gc =
            case emqx_config:get_zone_conf(Zone, [force_gc]) of
                #{enable := false} -> false;
                #{enable := true, count := Count, bytes := Bytes} -> {Count, Bytes}
            end,
        force_shutdown = emqx_config:get_zone_conf(Zone, [force_shutdown])
    }.

expected_listener_settings({quic, _Name}) ->
    {10, 0};
expected_listener_settings({Type, Name}) ->
    TcpOpts = emqx_config:get_listener_conf(Type, Name, [tcp_options]),
    {emqx_listeners:clamp_active_n(maps:get(active_n, TcpOpts)), maps:get(high_watermark, TcpOpts)}.

%% The `#conf{}' held by a TCP connection process or a QUIC control stream.
conn_conf_of(Client) ->
    find_conf(sys:get_state(conn_pid(Client))).

find_conf(State) ->
    [Conf] = [E || E <- tuple_to_list(State), is_record(E, conf)],
    Conf.

session_conf_of(Client) ->
    find_session_conf(sys:get_state(conn_pid(Client))).

find_session_conf(State) ->
    [Channel] = [
        E
     || E <- state_elements(State), is_tuple(E), tuple_size(E) > 0, element(1, E) =:= channel
    ],
    #session{conf = Conf} = emqx_channel:info(session_state, Channel),
    Conf.

%% Compare inside the connection process, before its state is copied to the test process.
held_session_conf(Client, Zone) ->
    Self = self(),
    Ref = make_ref(),
    _ = sys:replace_state(conn_pid(Client), fun(State) ->
        Shared = persistent_term:get(?SESSION_KEY(Zone)),
        Self ! {Ref, erts_debug:same(find_session_conf(State), Shared)},
        State
    end),
    receive
        {Ref, Result} -> Result
    after 5000 -> error(timeout)
    end.

%% Check inside the connection process whether it holds the shared `#conf{}'
%% of the listener and zone itself, not an equal copy.
held_conn_conf(Client, Listener, Zone) ->
    Pid = conn_pid(Client),
    Self = self(),
    Ref = make_ref(),
    _ = sys:replace_state(Pid, fun(State) ->
        Shared = persistent_term:get(?CONN_KEY(Listener, Zone)),
        Self ! {Ref, erts_debug:same(find_conf(State), Shared)},
        State
    end),
    receive
        {Ref, Result} -> Result
    after 5000 -> error(timeout)
    end.

%% A cowboy websocket process keeps `{State, HandlerState, ParseState}'; the
%% TCP connection processes keep their `#state{}' record.
state_elements({_CowboyState, HandlerState, _ParseState}) when is_tuple(HandlerState) ->
    tuple_to_list(HandlerState);
state_elements(State) ->
    tuple_to_list(State).

unwrap({frame, ParseState}) -> ParseState;
unwrap(Other) -> Other.

is_parse_state(Term) ->
    is_tuple(Term) andalso tuple_size(Term) > 0 andalso element(1, Term) =:= options.
