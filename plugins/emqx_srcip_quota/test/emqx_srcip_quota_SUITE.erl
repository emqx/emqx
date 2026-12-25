%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.

-module(emqx_srcip_quota_SUITE).
-compile(export_all).
-compile(nowarn_export_all).
-include_lib("eunit/include/eunit.hrl").
-include_lib("emqx/include/emqx.hrl").
-include_lib("emqx/include/emqx_mqtt.hrl").
-define(IP, {127, 0, 0, 1}).
-define(OWNER, emqx_srcip_quota_owner).

all() -> emqx_common_test_helpers:all(?MODULE).

init_per_suite(Config) ->
    Apps = emqx_cth_suite:start([emqx_conf, emqx, emqx_plugins], #{
        work_dir => emqx_cth_suite:work_dir(Config)
    }),
    [{apps, Apps} | Config].

end_per_suite(Config) ->
    emqx_cth_suite:stop(proplists:get_value(apps, Config)).

init_per_testcase(_, Config) ->
    ok = application:start(emqx_srcip_quota),
    ok = configure(1, []),
    Config.

end_per_testcase(_, _Config) ->
    ok = application:stop(emqx_srcip_quota).

-doc "A full source IP receives Quota exceeded and its first client remains connected.".
t_limit(_) ->
    _ = process_flag(trap_exit, true),
    C = connect(<<"one">>),
    ?assertMatch({error, {quota_exceeded, _}}, attempt(<<"two">>)),
    ?assertEqual(pong, emqtt:ping(C)),
    emqtt:disconnect(C).

-doc "A refused client occupies the last tarpit slot and the next gets Quota exceeded.".
t_last_tarpit_slot(_) ->
    _ = process_flag(trap_exit, true),
    C = connect(<<"at-limit">>),
    Original = emqx_config:get([banned, tarpit]),
    {ok, Socket} = gen_tcp:connect(?IP, 1883, [binary, {active, false}]),
    try
        Delay = 2000,
        ok = emqx_config:put([banned, tarpit], #{delay => Delay, max => 1}),
        Packet = ?CONNECT_PACKET(#mqtt_packet_connect{
            proto_ver = ?MQTT_PROTO_V5, clientid = <<"last-slot">>
        }),
        Start = erlang:monotonic_time(millisecond),
        ok = gen_tcp:send(Socket, emqx_frame:serialize(Packet, ?MQTT_PROTO_V5)),
        emqx_common_test_helpers:wait_for(
            ?FUNCTION_NAME, ?LINE, fun() -> emqx_banned_tarpit:count() =:= 1 end, 1000
        ),
        ?assertMatch({error, {quota_exceeded, _}}, attempt(<<"full-tarpit">>)),
        ?assertEqual({error, closed}, gen_tcp:recv(Socket, 0, Delay + 5000)),
        ?assert(erlang:monotonic_time(millisecond) - Start >= Delay),
        ?assertMatch(#{rejected := 2, tarpitted := 1}, emqx_srcip_quota:metrics())
    after
        gen_tcp:close(Socket),
        emqtt:disconnect(C),
        emqx_config:put([banned, tarpit], Original)
    end.

-doc "A refused QUIC connection receives Quota exceeded even with a free tarpit slot.".
t_quic_skips_tarpit(_) ->
    C = connect(<<"at-limit">>),
    Original = emqx_config:get([banned, tarpit]),
    try
        ok = emqx_config:put([banned, tarpit], #{delay => 2000, max => 1}),
        Info = #{conn_mod => emqx_connection, socktype => quic, peername => {?IP, 1}},
        ?assertEqual({stop, {error, ?RC_QUOTA_EXCEEDED}}, emqx_srcip_quota:connect(Info, #{})),
        ?assertEqual(0, emqx_banned_tarpit:count())
    after
        emqx_config:put([banned, tarpit], Original),
        emqtt:disconnect(C)
    end.

-doc "An exception taking a tarpit slot returns Quota exceeded to the client.".
t_tarpit_exception(_) ->
    _ = process_flag(trap_exit, true),
    C = connect(<<"at-limit">>),
    meck:new(emqx_banned_tarpit, [passthrough]),
    try
        lists:foreach(
            fun(Class) ->
                meck:expect(emqx_banned_tarpit, admit, fun() -> meck:exception(Class, undef) end),
                ?assertMatch({error, {quota_exceeded, _}}, attempt(<<"no-slot">>))
            end,
            [error, exit, throw]
        ),
        ?assertEqual(3, meck:num_calls(emqx_banned_tarpit, admit, [])),
        ?assertMatch(#{rejected := 3, tarpitted := 0}, emqx_srcip_quota:metrics())
    after
        meck:unload(emqx_banned_tarpit),
        emqtt:disconnect(C)
    end.

-doc "A clean disconnect releases a slot while the offline session remains.".
t_disconnect(_) ->
    {ok, C} = emqtt:start_link([{proto_ver, v5}, {properties, #{'Session-Expiry-Interval' => 60}}]),
    {ok, _} = emqtt:connect(C),
    wait_count(1),
    ok = emqtt:disconnect(C),
    wait_count(0).

-doc "A zero-expiry disconnect keeps the quota slot until the channel exits.".
t_zero_expiry_disconnect(_) ->
    Hook = {?MODULE, report_disconnect_count, [self()]},
    ok = emqx_hooks:put('client.disconnected', Hook, 0),
    try
        C = connect(<<"zero-expiry">>),
        wait_count(1),
        ok = emqtt:disconnect(C),
        receive
            {disconnect_count, Count} -> ?assertEqual(1, Count)
        after 3000 ->
            ct:fail(disconnect_hook_not_called)
        end,
        wait_count(0)
    after
        emqx_hooks:del('client.disconnected', Hook)
    end.

report_disconnect_count(#{clientid := <<"zero-expiry">>}, _, #{expiry_interval := 0}, Parent) ->
    %% Let the owner process any cast from this channel before reading its count.
    _ = sys:get_state(?OWNER),
    Parent ! {disconnect_count, ?OWNER:count(?IP)},
    ok;
report_disconnect_count(_, _, _, _) ->
    ok.

-doc "A killed channel releases its slot even when no disconnect hook runs.".
t_kill(_) ->
    _ = process_flag(trap_exit, true),
    _ = connect(<<"kill">>),
    [Pid] = emqx_cm:lookup_channels(local, <<"kill">>),
    wait_count(1),
    exit(Pid, kill),
    wait_count(0).

-doc "Failed authentication releases the reservation.".
t_auth_failure(_) ->
    _ = process_flag(trap_exit, true),
    meck:new(emqx_access_control, [passthrough, no_history]),
    try
        meck:expect(emqx_access_control, authenticate, fun(_) ->
            {error, bad_username_or_password}
        end),
        ?assertMatch({error, {bad_username_or_password, _}}, attempt(<<"auth">>)),
        ?assertMatch(#{accepted := 1}, emqx_srcip_quota:metrics()),
        wait_count(0)
    after
        meck:unload(emqx_access_control)
    end.

-doc "The reservation for a banned client ends with the refused connection.".
t_banned(_) ->
    _ = process_flag(trap_exit, true),
    Who = emqx_banned:who(clientid, <<"banned">>),
    {ok, _} = emqx_banned:create(#banned{who = Who}),
    try
        ?assertMatch({error, {banned, _}}, attempt(<<"banned">>)),
        ?assertMatch(#{accepted := 1}, emqx_srcip_quota:metrics()),
        wait_count(0)
    after
        emqx_banned:delete(Who)
    end.

-doc "Starting the plugin on a running broker counts existing sockets.".
t_rebuild(_) ->
    _ = process_flag(trap_exit, true),
    ok = application:stop(emqx_srcip_quota),
    C = connect(<<"existing">>),
    ok = application:start(emqx_srcip_quota),
    ok = configure(1, []),
    wait_count(1),
    ?assertMatch({error, {quota_exceeded, _}}, attempt(<<"new">>)),
    emqtt:disconnect(C).

-doc "A timed-out CONNECT succeeds at capacity and appears in counts after the owner resumes.".
t_fail_open(_) ->
    C1 = connect(<<"first">>),
    ok = sys:suspend(?OWNER),
    C2 =
        try
            connect(<<"second">>)
        after
            sys:resume(?OWNER)
        end,
    ?assertMatch(#{accepted := 1, fail_open_timeout := 1}, emqx_srcip_quota:metrics()),
    wait_count(2),
    emqtt:disconnect(C1),
    emqtt:disconnect(C2).

-doc "A more specific CIDR overrides the wider network, including after a live update.".
t_override(_) ->
    _ = process_flag(trap_exit, true),
    Rules = [rule(<<"127.0.0.0/8">>, 3), rule(<<"127.0.0.1/32">>, 2)],
    ok = configure(1, Rules),
    C1 = connect(<<"override1">>),
    C2 = connect(<<"override2">>),
    ?assertMatch({error, {quota_exceeded, _}}, attempt(<<"override3">>)),
    ok = configure(1, [rule(<<"127.0.0.0/8">>, 0)]),
    C3 = connect(<<"override3">>),
    wait_count(3),
    lists:foreach(fun emqtt:disconnect/1, [C1, C2, C3]).

-doc "An invalid CIDR leaves the active configuration intact.".
t_invalid_config(_) ->
    ?assertMatch({error, _}, configure(3, [rule(<<"127.0.0.1/33">>, 2)])),
    ?assertEqual(1, emqx_srcip_quota_config:limit(?IP)).

-doc "An IPv4-mapped IPv6 address uses the IPv4 connection count.".
t_mapped_ip(_) ->
    C = connect(<<"mapped">>),
    ?assertEqual(
        {stop, {error, 16#97}},
        emqx_srcip_quota:connect(
            #{conn_mod => emqx_connection, peername => {inet:ipv4_mapped_ipv6_address(?IP), 1}}, #{}
        )
    ),
    emqtt:disconnect(C).

-doc "The broker admits a client during owner downtime and counts it after the owner restarts.".
t_owner_unavailable(_) ->
    ok = supervisor:terminate_child(emqx_srcip_quota_sup, ?OWNER),
    C =
        try
            connect(<<"gap">>)
        after
            {ok, _} = supervisor:restart_child(emqx_srcip_quota_sup, ?OWNER)
        end,
    ?assertMatch(#{fail_open_unavailable := 1}, emqx_srcip_quota:metrics()),
    wait_count(1),
    emqtt:disconnect(C).

-doc "An IPv6 /48 applies only to addresses sharing all three network words.".
t_ipv6_prefix(_) ->
    ok = configure(1, [rule(<<"2001:db8:1234::/48">>, 9)]),
    ?assertEqual(9, emqx_srcip_quota_config:limit({16#2001, 16#db8, 16#1234, 0, 0, 0, 0, 1})),
    ?assertEqual(1, emqx_srcip_quota_config:limit({16#2001, 16#db8, 16#1235, 0, 0, 0, 0, 1})).

-doc "Peers without an IP address leave the owner and admission counters unchanged.".
t_non_ip_peer(_) ->
    ok = configure(1, [rule(<<"127.0.0.1">>, 2)]),
    Owner = whereis(?OWNER),
    Before = emqx_srcip_quota:metrics(),
    ?assertEqual(
        ok, emqx_srcip_quota:connect(#{conn_mod => emqx_connection, peername => {local, <<>>}}, #{})
    ),
    ?assertEqual(Owner, whereis(?OWNER)),
    ?assertEqual(Before, emqx_srcip_quota:metrics()).

-doc "A disconnect during rebuild wins over a channel row that still says connected.".
t_disconnect_during_scan(_) ->
    ok = application:stop(emqx_srcip_quota),
    ID = <<"disconnect-during-scan">>,
    {ok, C} = emqtt:start_link([
        {clientid, ID}, {proto_ver, v5}, {properties, #{'Session-Expiry-Interval' => 300}}
    ]),
    {ok, _} = emqtt:connect(C),
    [Channel] = emqx_cm:lookup_channels(local, ID),
    Parent = self(),
    Hook = {?MODULE, hold_disconnect, [Parent]},
    ok = emqx_hooks:put('client.disconnected', Hook, 0),
    meck:new(emqx_srcip_quota, [passthrough, no_history]),
    try
        meck:expect(emqx_srcip_quota, hook, fun() ->
            ok = meck:passthrough([]),
            Parent ! {hooks_ready, self()},
            receive
                start_scan -> ok
            after 5000 -> error(scan_not_started)
            end
        end),
        spawn_link(fun() -> Parent ! {started, application:start(emqx_srcip_quota)} end),
        Owner =
            receive
                {hooks_ready, Pid} -> Pid
            after 5000 -> error(hooks_not_ready)
            end,
        ok = emqtt:disconnect(C),
        receive
            {disconnect_held, Channel} -> ok
        after 5000 -> error(disconnect_not_seen)
        end,
        ?assertMatch(#{conn_state := connected}, emqx_cm:do_get_chan_info(ID, Channel)),
        Owner ! start_scan,
        receive
            {started, ok} -> ok
        after 5000 -> error(start_timeout)
        end,
        emqx_common_test_helpers:wait_for(?FUNCTION_NAME, ?LINE, fun ?OWNER:scan_done/0, 3000),
        ?assertEqual(0, ?OWNER:count(?IP))
    after
        Channel ! finish_disconnect,
        emqx_hooks:del('client.disconnected', Hook),
        meck:unload(emqx_srcip_quota)
    end.

hold_disconnect(_, _, _, Parent) ->
    Parent ! {disconnect_held, self()},
    receive
        finish_disconnect -> ok
    after 8000 -> ok
    end.

rule(CIDR, Max) -> #{<<"cidr">> => CIDR, <<"max_connections">> => Max}.

configure(Max, Rules) ->
    emqx_srcip_quota_app:on_config_changed(#{}, #{
        <<"max_connections">> => Max, <<"allow_list">> => Rules
    }).

attempt(ID) ->
    {ok, C} = emqtt:start_link([{proto_ver, v5}, {clientid, ID}]),
    case emqtt:connect(C) of
        {ok, _} -> {ok, C};
        Error -> Error
    end.

connect(ID) ->
    {ok, C} = attempt(ID),
    C.

wait_count(N) ->
    emqx_common_test_helpers:wait_for(
        ?FUNCTION_NAME, ?LINE, fun() -> ?OWNER:count(?IP) =:= N end, 3000
    ).
