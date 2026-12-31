%%--------------------------------------------------------------------
%% Copyright (c) 2020-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_stomp_ws_SUITE).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").
-include("emqx_stomp.hrl").

-compile(export_all).
-compile(nowarn_export_all).

-define(HEARTBEAT_INTERVAL, 1000).

all() ->
    emqx_common_test_helpers:all(?MODULE).

init_per_suite(Config) ->
    application:load(emqx_gateway_stomp),
    Apps = emqx_cth_suite:start(
        [
            {emqx_conf, "gateway.stomp {}"},
            emqx_gateway,
            emqx_auth,
            gun
        ],
        #{work_dir => emqx_cth_suite:work_dir(Config)}
    ),
    %% Use STOMP's packet-based heartbeat handling to exercise the generic WS connection.
    Opts = #{
        frame_mod => emqx_stomp_frame,
        chann_mod => emqx_stomp_channel,
        ctx => #{
            gwname => stomp,
            metrics_tab => emqx_gateway_metrics:tabname(stomp)
        },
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
    Dispatch = cowboy_router:compile([
        {'_', [{"/stomp", emqx_gateway_conn_ws, Opts}]}
    ]),
    {ok, _} = cowboy:start_clear(?MODULE, [{port, 61614}], #{env => #{dispatch => Dispatch}}),
    [{suite_apps, Apps} | Config].

end_per_suite(Config) ->
    ok = cowboy:stop_listener(?MODULE),
    emqx_cth_suite:stop(?config(suite_apps, Config)).

-doc "Client heartbeats keep the connection alive; stopping them causes a timely disconnect.".
t_heartbeat_timeout(_) ->
    with_connection(fun(ConnPid, StreamRef) ->
        lists:foreach(
            fun(_) ->
                ?assertEqual(
                    {binary, <<$\n>>}, recv(ConnPid, StreamRef, 2 * ?HEARTBEAT_INTERVAL)
                ),
                ok = gun:ws_send(ConnPid, StreamRef, {binary, <<$\r, $\n>>})
            end,
            lists:seq(1, 3)
        ),
        %% Allow half an interval of scheduling margin after the two idle checks.
        Timeout = 2 * ?HEARTBEAT_INTERVAL + ?HEARTBEAT_INTERVAL div 2,
        Deadline = erlang:monotonic_time(millisecond) + Timeout,
        await_close(ConnPid, StreamRef, Deadline)
    end).

-doc "Complete STOMP messages keep the connection alive without client heartbeats.".
t_traffic_keepalive(_) ->
    with_connection(fun(ConnPid, StreamRef) ->
        lists:foreach(
            fun(N) ->
                ?assertEqual(
                    {binary, <<$\n>>}, recv(ConnPid, StreamRef, 2 * ?HEARTBEAT_INTERVAL)
                ),
                Receipt = integer_to_binary(N),
                Frame = emqx_stomp_frame:make(
                    <<"SEND">>,
                    [{<<"destination">>, <<"/ws/keepalive">>}, {<<"receipt">>, Receipt}],
                    <<"hello">>
                ),
                ok = send(ConnPid, StreamRef, Frame),
                Reply = recv_frame(ConnPid, StreamRef, ?HEARTBEAT_INTERVAL),
                ?assertEqual(<<"RECEIPT">>, Reply#stomp_frame.command),
                ?assertEqual(
                    Receipt, proplists:get_value(<<"receipt-id">>, Reply#stomp_frame.headers)
                )
            end,
            lists:seq(1, 4)
        )
    end).

-doc """
A STOMP WebSocket upgrade gets HTTP 503 when the process count is close to
the process limit, and succeeds once it drops.
""".
t_process_limit_refusal(_) ->
    ok = meck:new(emqx_node_readiness, [passthrough, no_history, no_link]),
    try
        ok = meck:expect(emqx_node_readiness, process_usage, 0, {95, 100}),
        {ok, ConnPid} = gun:open("127.0.0.1", 61614, #{retry => 0, protocols => [http]}),
        try
            {ok, http} = gun:await_up(ConnPid),
            StreamRef = gun:ws_upgrade(
                ConnPid, "/stomp", [], #{protocols => [{<<"stomp">>, gun_ws_h}]}
            ),
            receive
                {gun_response, ConnPid, StreamRef, _, Status, _Headers} ->
                    ?assertEqual(503, Status)
            after 5000 ->
                ct:fail(no_http_response)
            end
        after
            gun:close(ConnPid)
        end
    after
        meck:unload(emqx_node_readiness)
    end,
    with_connection(fun(_ConnPid, _StreamRef) -> ok end).

-doc "The connection info keeps the cookies of the upgrade request, except `emqx_auth`.".
t_cookies(_) ->
    Headers = [{<<"cookie">>, <<"a=1; emqx_auth=v; b=2">>}],
    with_connection(Headers, fun(_ConnPid, _StreamRef) ->
        [WsPid] = ranch:procs(?MODULE, connections),
        #{conninfo := ConnInfo} = emqx_gateway_conn_ws:info(WsPid),
        ?assertMatch(#{ws_cookie := [{<<"a">>, <<"1">>}, {<<"b">>, <<"2">>}]}, ConnInfo)
    end).

with_connection(Fun) ->
    with_connection([], Fun).

with_connection(Headers, Fun) ->
    {ok, ConnPid} = gun:open("127.0.0.1", 61614, #{retry => 0, protocols => [http]}),
    try
        {ok, http} = gun:await_up(ConnPid),
        StreamRef = gun:ws_upgrade(ConnPid, "/stomp", Headers, #{
            protocols => [{<<"stomp">>, gun_ws_h}]
        }),
        receive
            {gun_upgrade, ConnPid, StreamRef, [<<"websocket">>], _} ->
                ok;
            {gun_response, ConnPid, StreamRef, _, Status, RespHeaders} ->
                ct:fail({websocket_upgrade_failed, Status, RespHeaders})
        after 5000 ->
            ct:fail(websocket_upgrade_timeout)
        end,
        Interval = integer_to_binary(?HEARTBEAT_INTERVAL),
        Connect = emqx_stomp_frame:make(<<"CONNECT">>, [
            {<<"accept-version">>, <<"1.2">>},
            {<<"host">>, <<"localhost">>},
            {<<"heart-beat">>, <<Interval/binary, ",", Interval/binary>>}
        ]),
        ok = send(ConnPid, StreamRef, Connect),
        Reply = recv_frame(ConnPid, StreamRef, 5000),
        ?assertEqual(<<"CONNECTED">>, Reply#stomp_frame.command),
        Fun(ConnPid, StreamRef)
    after
        gun:close(ConnPid)
    end.

send(ConnPid, StreamRef, Frame) ->
    Data = emqx_stomp_frame:serialize_pkt(Frame, #{}),
    gun:ws_send(ConnPid, StreamRef, {binary, Data}).

recv_frame(ConnPid, StreamRef, Timeout) ->
    {binary, Data} = recv(ConnPid, StreamRef, Timeout),
    {ok, Frame, <<>>, _} = emqx_stomp_frame:parse(
        Data, emqx_stomp_frame:initial_parse_state(#{})
    ),
    Frame.

recv(ConnPid, StreamRef, Timeout) ->
    receive
        {gun_ws, ConnPid, StreamRef, Frame} -> Frame;
        {gun_down, ConnPid, _, Reason, _} -> {closed, Reason}
    after Timeout ->
        ct:fail(websocket_receive_timeout)
    end.

await_close(ConnPid, StreamRef, Deadline) ->
    Timeout = max(0, Deadline - erlang:monotonic_time(millisecond)),
    case recv(ConnPid, StreamRef, Timeout) of
        close -> ok;
        {close, _, _} -> ok;
        {closed, _} -> ok;
        {binary, <<$\n>>} -> await_close(ConnPid, StreamRef, Deadline)
    end.
