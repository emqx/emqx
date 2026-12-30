%%--------------------------------------------------------------------
%% Copyright (c) 2019-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_trace_handler_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("kernel/include/file.hrl").
-include_lib("emqx/include/emqx_schema.hrl").
-include_lib("emqx/include/emqx_mqtt.hrl").

-define(CLIENT, [
    {host, "localhost"},
    {clientid, <<"client">>},
    {username, <<"testuser">>},
    {password, <<"pass">>}
]).

all() ->
    emqx_common_test_helpers:all(?MODULE).

init_per_suite(Config) ->
    Apps = emqx_cth_suite:start(
        [emqx],
        #{work_dir => emqx_cth_suite:work_dir(Config)}
    ),
    [{apps, Apps} | Config].

end_per_suite(Config) ->
    Apps = ?config(apps, Config),
    ok = emqx_cth_suite:stop(Apps),
    ok.

init_per_testcase(_Case, Config) ->
    Config.

end_per_testcase(_Case, _Config) ->
    [logger:remove_handler(Id) || #{id := Id} <- emqx_trace_handler:running()],
    ok.

t_trace_clientid(_Config) ->
    %% Start tracing
    %% add list clientid

    Filename1 = "tmp/client.log",
    Filename2 = "tmp/client2.log",
    Filename3 = "tmp/client3.log",
    ok = install_handler("CLI-client1", {clientid, "client"}, debug, Filename1),
    ok = install_handler("CLI-client2", {clientid, <<"client2">>}, all, Filename2),
    ok = install_handler("CLI-client3", {clientid, <<"client3">>}, all, Filename3),
    ?assertMatch(
        {error, {handler_not_added, {open_failed, _, eisdir}}},
        install_handler("CLI-client4", {clientid, <<"client4">>}, debug, ".")
    ),

    %% Update trace handlers pterm.
    emqx_trace:check(),

    %% Verify the tracing file exits
    ok = wait_filesync(),
    ?assert(filelib:is_regular(Filename1)),
    ?assert(filelib:is_regular(Filename2)),
    ?assert(filelib:is_regular(Filename3)),

    %% Get current traces
    Filepath1 = filename:absname(Filename1),
    Filepath2 = filename:absname(Filename2),
    Filepath3 = filename:absname(Filename3),
    ?assertMatch(
        [
            #{
                name := <<"CLI-client1">>,
                filter := {clientid, <<"client">>},
                level := debug,
                dst := Filepath1
            },
            #{
                name := <<"CLI-client2">>,
                filter := {clientid, <<"client2">>},
                level := debug,
                dst := Filepath2
            },
            #{
                name := <<"CLI-client3">>,
                filter := {clientid, <<"client3">>},
                level := debug,
                dst := Filepath3
            }
        ],
        sorted_running_handlers()
    ),

    %% Client with clientid = "client" publishes a "hi" message to "a/b/c".
    {ok, T} = emqtt:start_link(?CLIENT),
    emqtt:connect(T),
    emqtt:publish(T, <<"a/b/c">>, <<"hi">>),
    emqtt:ping(T),

    %% Verify messages are logged to the topmost "tmp/client.log" but not "tmp/client2.log".
    ok = wait_filesync(),
    {ok, _, _, Frag0} = emqx_trace_handler:find_log_fragment(first, Filename1),
    {ok, Bin, Frag1} = emqx_trace_handler:read_log_fragment_at(Frag0, Filename1, 0, 1 bsl 24),
    ct:pal("bin:\n~s", [Bin]),
    ?assertNotEqual(nomatch, binary:match(Bin, [<<"CONNECT">>])),
    ?assertNotEqual(nomatch, binary:match(Bin, [<<"CONNACK">>])),
    ?assertNotEqual(nomatch, binary:match(Bin, [<<"PUBLISH">>])),
    ?assertNotEqual(nomatch, binary:match(Bin, [<<"PINGREQ">>])),
    ?assert(filelib:file_size(Filename2) == 0),

    %% No rotations should have happened.
    ?assertEqual(none, emqx_trace_handler:find_log_fragment({next, Frag1}, Filename1)),
    ?assertEqual({error, enoent}, file:read_file(Filename1 ++ ".0")),

    %% Stop tracing
    ok = uninstall_handler("CLI-client1"),
    ok = uninstall_handler("CLI-client2"),
    ok = uninstall_handler("CLI-client3"),

    emqtt:disconnect(T),
    ?assertEqual([], emqx_trace_handler:running()).

t_trace_clientid_utf8(_) ->
    Utf8Id = <<"client 漢字編碼"/utf8>>,
    ok = install_handler("CLI-UTF8", {clientid, Utf8Id}, debug, "tmp/client-utf8.log"),
    emqx_trace:check(),
    {ok, T} = emqtt:start_link([{clientid, Utf8Id}]),
    emqtt:connect(T),
    [
        begin
            emqtt:publish(T, <<"a/b/c">>, <<"hi">>)
        end
     || _ <- lists:seq(1, 10)
    ],
    emqtt:ping(T),

    ok = uninstall_handler("CLI-UTF8"),
    emqtt:disconnect(T),
    ?assertEqual([], emqx_trace_handler:running()),
    ok.

t_trace_topic(_Config) ->
    {ok, T} = emqtt:start_link(?CLIENT),
    emqtt:connect(T),

    %% Start tracing
    Filename1 = "tmp/topic_trace_x.log",
    Filename2 = "tmp/topic_trace_y.log",
    ok = install_handler("CLI-TOPIC-1", {topic, <<"x/#">>}, all, Filename1),
    ok = install_handler("CLI-TOPIC-2", {topic, <<"y/#">>}, all, Filename2),
    emqx_trace:check(),

    %% Verify the tracing file exits
    ok = wait_filesync(),
    ?assert(filelib:is_regular(Filename1)),
    ?assert(filelib:is_regular(Filename2)),

    %% Get current traces
    Filepath1 = filename:absname(Filename1),
    Filepath2 = filename:absname(Filename2),
    ?assertMatch(
        [
            #{
                name := <<"CLI-TOPIC-1">>,
                filter := {topic, <<"x/#">>},
                level := debug,
                dst := Filepath1
            },
            #{
                name := <<"CLI-TOPIC-2">>,
                filter := {topic, <<"y/#">>},
                level := debug,
                dst := Filepath2
            }
        ],
        sorted_running_handlers()
    ),

    %% Client with clientid = "client" publishes a "hi" message to "x/y/z".
    emqtt:publish(T, <<"x/y/z">>, <<"hi1">>),
    emqtt:publish(T, <<"x/y/z">>, <<"hi2">>),
    emqtt:subscribe(T, <<"x/y/z">>),
    emqtt:unsubscribe(T, <<"x/y/z">>),

    %% Inspect the topmost tracing file.
    ok = wait_filesync(),
    {ok, _, _, Frag0} = emqx_trace_handler:find_log_fragment(first, Filename1),
    {ok, Bin, Frag1} = emqx_trace_handler:read_log_fragment_at(Frag0, Filename1, 0, 1 bsl 24),
    ?assertNotEqual(nomatch, binary:match(Bin, [<<"hi1">>])),
    ?assertNotEqual(nomatch, binary:match(Bin, [<<"hi2">>])),
    ?assertNotEqual(nomatch, binary:match(Bin, [<<"PUBLISH">>])),
    ?assertNotEqual(nomatch, binary:match(Bin, [<<"SUBSCRIBE">>])),
    ?assertNotEqual(nomatch, binary:match(Bin, [<<"UNSUBSCRIBE">>])),
    ?assert(filelib:file_size(Filename2) =:= 0),

    %% No rotations should have happened.
    ?assertEqual(none, emqx_trace_handler:find_log_fragment({next, Frag1}, Filename1)),
    ?assertEqual({error, enoent}, file:read_file(Filename1 ++ ".0")),

    %% Stop tracing
    ok = uninstall_handler("CLI-TOPIC-1"),
    ok = uninstall_handler("CLI-TOPIC-2"),
    {error, _Reason} = uninstall_handler("z/#"),
    ?assertEqual([], emqx_trace_handler:running()),
    emqtt:disconnect(T).

t_trace_ip_address(_Config) ->
    test_trace_ip_address("tcp_default", tcp, get_listener_port(tcp, default)).

t_trace_ip_address_gen_tcp(_Config) ->
    with_tcp_listener(gen_tcp, fun(Port) ->
        test_trace_ip_address("gen_tcp", tcp, Port)
    end).

t_trace_ip_address_ws(_Config) ->
    test_trace_ip_address("ws", ws, get_listener_port(ws, default)).

test_trace_ip_address(Name, Transport, Port) ->
    T = connect_client(Transport, Port, [{clientid, Name}]),

    %% Start tracing
    Filename1 = "tmp/ip_trace_" ++ Name ++ "_x.log",
    Filename2 = "tmp/ip_trace_" ++ Name ++ "_y.log",
    Handler1 = emqx_utils:format("CLI-IP-~s-1", [Name]),
    Handler2 = emqx_utils:format("CLI-IP-~s-2", [Name]),
    ok = install_handler(Handler1, {ip_address, "127.0.0.1"}, all, Filename1),
    ok = install_handler(Handler2, {ip_address, "192.168.1.1"}, all, Filename2),
    emqx_trace:check(),

    %% Verify the topmost tracing file exits
    ok = wait_filesync(),
    ?assert(filelib:is_regular(Filename1)),
    ?assert(filelib:is_regular(Filename2)),

    %% Get current traces
    Filepath1 = filename:absname(Filename1),
    Filepath2 = filename:absname(Filename2),
    ?assertMatch(
        [
            #{
                name := Handler1,
                filter := {ip_address, <<"127.0.0.1">>},
                level := debug,
                dst := Filepath1
            },
            #{
                name := Handler2,
                filter := {ip_address, <<"192.168.1.1">>},
                level := debug,
                dst := Filepath2
            }
        ],
        sorted_running_handlers()
    ),

    %% Client with clientid = "client" publishes a "hi" message to "x/y/z".
    emqtt:publish(T, <<"x/y/z">>, <<"hi1">>),
    emqtt:publish(T, <<"x/y/z">>, <<"hi2">>),
    emqtt:subscribe(T, <<"x/y/z">>),
    emqtt:unsubscribe(T, <<"x/y/z">>),

    %% Inspect the topmost tracing file.
    ok = wait_filesync(),
    {ok, _, _, Frag0} = emqx_trace_handler:find_log_fragment(first, Filename1),
    {ok, Bin, _Frag1} = emqx_trace_handler:read_log_fragment_at(Frag0, Filename1, 0, 1 bsl 24),
    ?assertNotEqual(nomatch, binary:match(Bin, [<<"hi1">>])),
    ?assertNotEqual(nomatch, binary:match(Bin, [<<"hi2">>])),
    ?assertNotEqual(nomatch, binary:match(Bin, [<<"PUBLISH">>])),
    ?assertNotEqual(nomatch, binary:match(Bin, [<<"SUBSCRIBE">>])),
    ?assertNotEqual(nomatch, binary:match(Bin, [<<"UNSUBSCRIBE">>])),
    ?assert(filelib:file_size(Filename2) =:= 0),

    %% Stop tracing
    emqtt:disconnect(T),
    ok = uninstall_handler(Handler1),
    ok = uninstall_handler(Handler2),
    ?assertEqual([], emqx_trace_handler:running()).

-doc """
A trace by client ID has the parse error of a malformed CONNECT, for a listener
with the `gen_tcp` backend.
""".
t_trace_clientid_malformed_connect_gen_tcp(_Config) ->
    with_tcp_listener(gen_tcp, fun(Port) ->
        test_trace_clientid_malformed_connect("gen_tcp", tcp, Port)
    end).

-doc """
A trace by client ID has the parse error of a malformed CONNECT, for a listener
with the `socket` backend.
""".
t_trace_clientid_malformed_connect_socket(_Config) ->
    with_tcp_listener(socket, fun(Port) ->
        test_trace_clientid_malformed_connect("socket", tcp, Port)
    end).

-doc """
A trace by client ID has the parse error of a malformed CONNECT, for a WebSocket
listener.
""".
t_trace_clientid_malformed_connect_ws(_Config) ->
    test_trace_clientid_malformed_connect("ws", ws, get_listener_port(ws, default)).

test_trace_clientid_malformed_connect(Name, Transport, Port) ->
    ClientId = iolist_to_binary(["malformed_", Name]),
    Password = <<"ab\r\ncd">>,
    TraceFile = "tmp/malformed_connect_" ++ Name ++ ".log",
    OtherFile = "tmp/malformed_connect_" ++ Name ++ "_other.log",
    ok = install_handler("CLI-malformed", {clientid, ClientId}, all, TraceFile),
    ok = install_handler("CLI-other", {clientid, <<"other">>}, all, OtherFile),
    emqx_trace:check(),
    process_flag(trap_exit, true),
    {ok, Client} = emqtt:start_link([
        {hosts, [{"127.0.0.1", Port}]},
        {clientid, ClientId},
        {username, <<"testuser">>},
        {password, Password}
    ]),
    Result =
        case Transport of
            tcp -> emqtt:connect(Client);
            ws -> emqtt:ws_connect(Client)
        end,
    ?assertMatch({error, _}, Result),
    ok = wait_filesync(),
    {ok, Trace} = file:read_file(TraceFile),
    lists:foreach(
        fun(Text) -> ?assertNotEqual(nomatch, binary:match(Trace, Text), #{text => Text}) end,
        [
            <<ClientId/binary, "@127.0.0.1:">>,
            <<"frame_parse_error">>,
            <<"cause: utf8_string_invalid">>,
            <<"field: password">>
        ]
    ),
    %% The event does not have the packet data.
    ?assertEqual(nomatch, binary:match(Trace, [Password, binary:encode_hex(Password)])),
    ?assertEqual(0, filelib:file_size(OtherFile)),
    ok = uninstall_handler("CLI-malformed"),
    ok = uninstall_handler("CLI-other").

-doc """
A malformed CONNECT from a client that is already connected stays in the trace of
that client, not in the trace of the client ID in the packet.
""".
t_trace_clientid_malformed_second_connect(_Config) ->
    ok = install_handler("CLI-first", {clientid, <<"first">>}, all, "tmp/first.log"),
    ok = install_handler("CLI-second", {clientid, <<"second">>}, all, "tmp/second.log"),
    emqx_trace:check(),
    {ok, Socket} = gen_tcp:connect(
        {127, 0, 0, 1}, get_listener_port(tcp, default), [binary, {active, false}]
    ),
    ok = gen_tcp:send(Socket, connect_packet(<<"first">>, <<"pass">>)),
    {ok, <<16#20, _/binary>>} = gen_tcp:recv(Socket, 0, 5000),
    ok = gen_tcp:send(Socket, connect_packet(<<"second">>, <<"ab\r\ncd">>)),
    {error, closed} = gen_tcp:recv(Socket, 0, 5000),
    ok = wait_filesync(),
    {ok, Trace} = file:read_file("tmp/first.log"),
    ?assertNotEqual(nomatch, binary:match(Trace, <<"frame_parse_error">>)),
    ?assertEqual(0, filelib:file_size("tmp/second.log")),
    ok = uninstall_handler("CLI-first"),
    ok = uninstall_handler("CLI-second").

connect_packet(ClientId, Password) ->
    emqx_frame:serialize(
        ?CONNECT_PACKET(#mqtt_packet_connect{
            clientid = ClientId,
            username = <<"testuser">>,
            password = Password
        })
    ).

with_tcp_listener(Backend, Fun) ->
    Port = emqx_common_test_helpers:select_free_port(tcp),
    ConfPath = [listeners, tcp, Backend],
    RawConf = maps:merge(
        emqx:get_raw_config([listeners, tcp, default]),
        #{
            <<"bind">> => format_bind({{127, 0, 0, 1}, Port}),
            <<"tcp_backend">> => atom_to_binary(Backend)
        }
    ),
    ?assertMatch({ok, _}, emqx:update_config(ConfPath, {create, RawConf})),
    try
        Fun(Port)
    after
        _ = emqx:update_config(ConfPath, ?TOMBSTONE_CONFIG_CHANGE_REQ)
    end.

connect_client(Transport, Port, Opts0) ->
    {ok, Client} = emqtt:start_link([
        {hosts, [{"127.0.0.1", Port}]},
        {username, <<"testuser">>},
        {password, <<"pass">>}
        | Opts0
    ]),
    case Transport of
        tcp -> {ok, _} = emqtt:connect(Client);
        ws -> {ok, _} = emqtt:ws_connect(Client)
    end,
    Client.

get_listener_port(Type, Name) ->
    case emqx_config:get([listeners, Type, Name, bind]) of
        Port when is_integer(Port) ->
            Port;
        {_Host, Port} ->
            Port
    end.

t_trace_max_file_size(_Config) ->
    Name = <<"CLI-trace_max_file_size">>,
    Filename = "tmp/trace_max_file_size.log",
    %% Configure relatively low size limit:
    MaxSize = 10 * 1024,
    PayloadLimit = 400,
    MaxSizeDefault = emqx_config:get([trace, max_file_size]),
    ok = emqx_config:put([trace, max_file_size], MaxSize),
    %% Start tracing:
    ok = emqx_trace_handler:install(
        ?FUNCTION_NAME,
        #{
            name => Name,
            filter => {topic, <<"t/#">>},
            formatter => text,
            payload_encode => text,
            payload_limit => PayloadLimit
        },
        all,
        Filename
    ),
    ok = emqx_trace:check(),
    ?assertMatch(
        [#{name := Name, filter := {topic, <<"t/#">>}}],
        sorted_running_handlers()
    ),
    %% Start publisher publishing 50 messages with non-trivial payload:
    {ok, C} = emqtt:start_link(?CLIENT),
    {ok, _} = emqtt:connect(C),
    ok = lists:foreach(
        fun(N) ->
            Topic = emqx_topic:join(["t", "topic", integer_to_list(N)]),
            {ok, _} = emqtt:publish(C, Topic, binary:copy(<<"HELLO!">>, N), qos1)
        end,
        lists:seq(1, 80)
    ),
    %% At that point max size should already have been reached:
    ok = wait_filesync(),
    Fragments1 = enum_fragments(Filename),
    TotalSize1 = lists:sum([Size || {_FN, #file_info{size = Size}} <- Fragments1]),
    ?assertMatch(
        %% NOTE
        %% Small overspill is currently expected due to how `logger_std_h` works.
        %% Estimate it as `PayloadLimit * 4`.
        FS when FS < MaxSize + PayloadLimit * 4 andalso FS > MaxSize div 2,
        TotalSize1,
        #{max_file_size => MaxSize, payload_limit => PayloadLimit}
    ),
    %% Verify log does really grow:
    {ok, _} = emqtt:publish(C, <<"t/lastone">>, binary:copy(<<"BYE!">>, 10), qos1),
    ok = wait_filesync(),
    Fragments2 = enum_fragments(Filename),
    TotalSize2 = lists:sum([Size || {_FN, #file_info{size = Size}} <- Fragments2]),
    ?assertMatch(
        FS when FS < MaxSize + PayloadLimit * 4 andalso FS > MaxSize div 2,
        TotalSize2,
        #{max_file_size => MaxSize, payload_limit => PayloadLimit}
    ),
    %% Cleanup:
    ok = emqtt:disconnect(C),
    ok = emqx_trace_handler:uninstall(?FUNCTION_NAME),
    ok = emqx_config:put([trace, max_file_size], MaxSizeDefault).

enum_fragments(Basename) ->
    enum_fragments(first, Basename).

enum_fragments(Which, Basename) ->
    case emqx_trace_handler:find_log_fragment(Which, Basename) of
        {ok, Filename, Info, Frag} ->
            [{Filename, Info} | enum_fragments({next, Frag}, Basename)];
        none ->
            []
    end.

wait_filesync() ->
    %% NOTE: Twice as long as `?LOG_HANDLER_FILESYNC_INTERVAL` in `emqx_trace_handler`.
    timer:sleep(2 * 100).

sorted_running_handlers() ->
    lists:sort(
        fun(#{name := NameA}, #{name := NameB}) -> NameA =< NameB end,
        emqx_trace_handler:running()
    ).

install_handler(Name, Filter, Level, LogFile) ->
    HandlerId = binary_to_atom(iolist_to_binary([?MODULE_STRING, ":", Name])),
    emqx_trace_handler:install(HandlerId, Name, Filter, Level, LogFile, text).

uninstall_handler(Name) ->
    HandlerId = binary_to_atom(iolist_to_binary([?MODULE_STRING, ":", Name])),
    emqx_trace_handler:uninstall(HandlerId).

format_bind(Bind) ->
    iolist_to_binary(emqx_listeners:format_bind(Bind)).
