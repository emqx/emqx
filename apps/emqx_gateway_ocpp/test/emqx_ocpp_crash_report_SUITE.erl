%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_ocpp_crash_report_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("emqx/include/asserts.hrl").

-define(SECRET, <<"client-data-4b6e0c83">>).
-define(PORT, 33033).

all() ->
    [t_crash_keeps_no_client_data].

%% `emqx_machine' adds this filter when a node boots.
init_per_suite(Config) ->
    Filter = {fun emqx_utils_scrub:crash_report_filter/2, []},
    ok = logger:add_primary_filter(?MODULE, Filter),
    Conf =
        "gateway.ocpp {\n"
        "  message_format_checking = disable\n"
        "  listeners.ws.default { bind = 33033, websocket.path = \"/ocpp\" }\n"
        "}",
    Apps = emqx_cth_suite:start(
        [{emqx_conf, Conf}, emqx_gateway_ocpp, emqx_gateway, emqx_auth, gun],
        #{work_dir => emqx_cth_suite:work_dir(Config)}
    ),
    [{apps, Apps} | Config].

end_per_suite(Config) ->
    emqx_cth_suite:stop(?config(apps, Config)),
    ok = logger:remove_primary_filter(?MODULE).

init_per_testcase(_TestCase, Config) ->
    ok = meck:new(emqx_ocpp_channel, [passthrough, no_history, no_link]),
    TestPid = self(),
    ok = meck:expect(emqx_ocpp_channel, handle_in, fun(Frame, Channel) ->
        TestPid ! {crashing, self()},
        receive
            crash -> erlang:error({test_crash, Frame}, [Frame, Channel])
        end
    end),
    Config.

end_per_testcase(_TestCase, _Config) ->
    ok = meck:unload(emqx_ocpp_channel).

-doc """
An OCPP connection that fails while it handles a message logs the shape of the
exception reason only, so no log event holds the client's data.
""".
t_crash_keeps_no_client_data(_Config) ->
    {ok, Gun} = gun:open("127.0.0.1", ?PORT, #{retry => 0, protocols => [http]}),
    {ok, http} = gun:await_up(Gun),
    Ref = gun:ws_upgrade(Gun, "/ocpp/crash-client", [], #{
        protocols => [{<<"ocpp1.6">>, gun_ws_h}]
    }),
    ?assertReceive({gun_upgrade, Gun, Ref, [<<"websocket">>], _}, 5000),
    Payload = #{<<"chargePointVendor">> => ?SECRET, <<"chargePointModel">> => <<"m">>},
    Frame = emqx_utils_json:encode([2, <<"1">>, <<"BootNotification">>, Payload]),
    ok = gun:ws_send(Gun, Ref, {text, Frame}),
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
    ?assertEqual([], [E || E <- Printed, binary:match(E, ?SECRET) =/= nomatch]),
    ok = gun:close(Gun).
