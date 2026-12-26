%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_stomp_crash_report_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("emqx/include/asserts.hrl").
-include("emqx_stomp.hrl").

-define(SECRET, <<"client-data-7d2f9a1c">>).
-define(TCP_PORT, 61613).
-define(WS_PORT, 61615).

%% `tcp' is `emqx_gateway_conn' and `ws' is `emqx_gateway_conn_ws'.
all() ->
    [
        t_tcp_crash_keeps_no_client_data,
        t_tcp_terminate_crash_keeps_no_client_data,
        t_ws_crash_keeps_no_client_data
    ].

%% `emqx_machine' adds this filter when a node boots.
init_per_suite(Config) ->
    Filter = {fun emqx_utils_scrub:crash_report_filter/2, []},
    ok = logger:add_primary_filter(?MODULE, Filter),
    application:load(emqx_gateway_stomp),
    Conf = "gateway.stomp { listeners.tcp.default { bind = 61613 } }",
    Apps = emqx_cth_suite:start(
        [{emqx_conf, Conf}, emqx_gateway, emqx_auth, gun],
        #{work_dir => emqx_cth_suite:work_dir(Config)}
    ),
    Opts = #{
        frame_mod => emqx_stomp_frame,
        chann_mod => emqx_stomp_channel,
        ctx => #{gwname => stomp},
        enable_stats => false,
        websocket => #{
            compress => false,
            check_origin_enable => false,
            proxy_address_header => <<"x-forwarded-for">>,
            proxy_port_header => <<"x-forwarded-port">>,
            supported_subprotocols => ["stomp"],
            fail_if_no_subprotocol => true
        }
    },
    Dispatch = cowboy_router:compile([{'_', [{"/stomp", emqx_gateway_conn_ws, Opts}]}]),
    {ok, _} = cowboy:start_clear(?MODULE, [{port, ?WS_PORT}], #{env => #{dispatch => Dispatch}}),
    [{apps, Apps} | Config].

end_per_suite(Config) ->
    ok = cowboy:stop_listener(?MODULE),
    emqx_cth_suite:stop(?config(apps, Config)),
    ok = logger:remove_primary_filter(?MODULE).

init_per_testcase(_TestCase, Config) ->
    ok = meck:new(emqx_stomp_channel, [passthrough, no_history, no_link]),
    TestPid = self(),
    ok = meck:expect(emqx_stomp_channel, handle_in, fun
        (Frame = #stomp_frame{command = <<"SEND">>}, Channel) ->
            TestPid ! {crashing, self()},
            receive
                crash -> erlang:error({test_crash, Frame}, [Frame, Channel])
            end;
        (Frame, Channel) ->
            meck:passthrough([Frame, Channel])
    end),
    Config.

end_per_testcase(_TestCase, _Config) ->
    ok = meck:unload(emqx_stomp_channel).

-doc """
A TCP gateway connection that fails while it handles a frame logs the shape of
the exception reason only, so no log event holds the client's data.
""".
t_tcp_crash_keeps_no_client_data(_Config) ->
    {ok, Sock} = gen_tcp:connect({127, 0, 0, 1}, ?TCP_PORT, [binary, {active, false}]),
    ok = gen_tcp:send(Sock, serialize(connect_frame())),
    {ok, _Connected} = gen_tcp:recv(Sock, 0, 5000),
    ok = gen_tcp:send(Sock, serialize(send_frame())),
    assert_crash_keeps_no_client_data(),
    ok = gen_tcp:close(Sock).

-doc "The same when the channel fails while the TCP connection terminates.".
t_tcp_terminate_crash_keeps_no_client_data(_Config) ->
    TestPid = self(),
    ok = meck:expect(emqx_stomp_channel, terminate, fun(_Reason, Channel) ->
        TestPid ! {crashing, self()},
        receive
            crash -> erlang:error({test_crash, ?SECRET, Channel}, [?SECRET, Channel])
        end
    end),
    {ok, Sock} = gen_tcp:connect({127, 0, 0, 1}, ?TCP_PORT, [binary, {active, false}]),
    ok = gen_tcp:send(Sock, serialize(connect_frame())),
    {ok, _Connected} = gen_tcp:recv(Sock, 0, 5000),
    ok = gen_tcp:close(Sock),
    assert_crash_keeps_no_client_data().

-doc "The same for a WebSocket gateway connection.".
t_ws_crash_keeps_no_client_data(_Config) ->
    {ok, Gun} = gun:open("127.0.0.1", ?WS_PORT, #{retry => 0, protocols => [http]}),
    {ok, http} = gun:await_up(Gun),
    Ref = gun:ws_upgrade(Gun, "/stomp", [], #{protocols => [{<<"stomp">>, gun_ws_h}]}),
    ?assertReceive({gun_upgrade, Gun, Ref, [<<"websocket">>], _}, 5000),
    ok = gun:ws_send(Gun, Ref, {binary, serialize(connect_frame())}),
    ?assertReceive({gun_ws, Gun, Ref, _Connected}, 5000),
    ok = gun:ws_send(Gun, Ref, {binary, serialize(send_frame())}),
    assert_crash_keeps_no_client_data(),
    ok = gun:close(Gun).

%%--------------------------------------------------------------------
%% Helpers
%%--------------------------------------------------------------------

connect_frame() ->
    emqx_stomp_frame:make(<<"CONNECT">>, [
        {<<"accept-version">>, <<"1.2">>},
        {<<"host">>, <<"localhost">>}
    ]).

send_frame() ->
    emqx_stomp_frame:make(<<"SEND">>, [{<<"destination">>, <<"t">>}], ?SECRET).

serialize(Frame) ->
    iolist_to_binary(emqx_stomp_frame:serialize_pkt(Frame, #{})).

assert_crash_keeps_no_client_data() ->
    {crashing, ConnPid} = ?assertReceive({crashing, _}, 5000),
    MRef = monitor(process, ConnPid),
    Events = emqx_cth_log_capture:capture_events(info, fun() ->
        ConnPid ! crash,
        ?assertReceive({'DOWN', MRef, process, ConnPid, _}, 5000),
        %% The reports of the processes above are written after the exit.
        timer:sleep(500)
    end),
    Printed = [emqx_utils:format(Event) || Event <- Events],
    %% The crash is logged, and no event holds the client's data.
    ?assert(lists:any(fun(E) -> binary:match(E, <<"test_crash">>) =/= nomatch end, Printed)),
    ?assertEqual([], [E || E <- Printed, binary:match(E, ?SECRET) =/= nomatch]).
