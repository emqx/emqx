%%--------------------------------------------------------------------
%% Copyright (c) 2020-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_exhook_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("emqx/include/emqx_access_control.hrl").

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("emqx/include/emqx_hooks.hrl").
-include_lib("snabbkaffe/include/snabbkaffe.hrl").
-include_lib("emqx_exhook/include/emqx_exhook.hrl").

-define(OTHER_CLUSTER_NAME_STRING, "test_emqx_cluster").

-define(CONF_DEFAULT, <<"""
    exhook {
      servers = [
        { name = default,
          url = "http://127.0.0.1:9000"
        },
        { name = enable,
          enable = false,
          url = "http://127.0.0.1:9000"
        },
        { name = error,
          url = "http://127.0.0.1:9001"
        },
        { name = not_reconnect,
          auto_reconnect = false,
          url = "http://127.0.0.1:9001"
        }
      ]
    }
""">>).

-define(CONF_TWO_SERVERS, <<"""
    exhook {
      servers = [
        { name = default,
          url = "http://127.0.0.1:9000"
        },
        { name = test1,
          url = "http://127.0.0.1:9001"
        }
      ]
    }
""">>).

%%--------------------------------------------------------------------
%% Setups
%%--------------------------------------------------------------------

all() ->
    ProfileCases = profile_cases(),
    (emqx_common_test_helpers:all(?MODULE) -- ProfileCases) ++
        [{group, legacy}, {group, hardened}].

groups() ->
    ProfileCases = profile_cases(),
    [{legacy, [], ProfileCases}, {hardened, [], ProfileCases}].

init_per_suite(Config) ->
    {ok, Apps} = application:ensure_all_started(grpc),
    [{suite_apps, Apps} | Config].

end_per_suite(Config) ->
    ok = emqx_cth_suite:stop(?config(suite_apps, Config)).

init_per_group(Profile, Config) when Profile =:= legacy; Profile =:= hardened ->
    ok = emqx_common_test_helpers:set_security_profile(Profile),
    [{security_profile, Profile} | Config].

end_per_group(Profile, _Config) when Profile =:= legacy; Profile =:= hardened ->
    emqx_common_test_helpers:clear_security_profile().

init_per_testcase(t_health_check = TC, Config) ->
    common_init(TC, Config);
init_per_testcase(TC, Config) when TC == t_handler_tcp; TC == t_handler_ws ->
    _ = emqx_exhook_demo_svr:start(),
    Config1 = common_init(TC, Config),
    emqx_common_test_helpers:listeners_enable_authn_scoped(),
    Config1;
init_per_testcase(TC, Config) when
    TC =:= t_update_order_with_unhealthy_server; TC =:= t_shared_hookpoint_owners
->
    _ = emqx_exhook_demo_svr:start(),
    _ = emqx_exhook_demo_svr:start(<<"test1">>, 9001),
    common_init(TC, Config);
init_per_testcase(TC, Config) ->
    _ = emqx_exhook_demo_svr:start(),
    common_init(TC, Config).

end_per_testcase(t_health_check = TC, Config) ->
    common_stop(TC, Config);
end_per_testcase(t_health_check_reload_timer = TC, Config) ->
    ok = emqx_exhook_demo_svr:stop(),
    common_stop(TC, Config);
end_per_testcase(TC, Config) when
    TC =:= t_update_order_with_unhealthy_server; TC =:= t_shared_hookpoint_owners
->
    common_stop(TC, Config),
    ok = emqx_exhook_demo_svr:stop(<<"test1">>),
    ok = emqx_exhook_demo_svr:stop();
end_per_testcase(TC, Config) ->
    common_stop(TC, Config),
    ok = emqx_exhook_demo_svr:stop().

emqx_conf(t_cluster_name) ->
    io_lib:format("cluster.name = ~p", [?OTHER_CLUSTER_NAME_STRING]);
emqx_conf(t_access_failed_if_no_server_running) ->
    "authorization.sources = []";
emqx_conf(_) ->
    #{}.

common_init(TC, Config) ->
    ExHookConf =
        case TC of
            t_update_order_with_unhealthy_server -> ?CONF_TWO_SERVERS;
            t_shared_hookpoint_owners -> ?CONF_TWO_SERVERS;
            t_health_check_reload_timer -> #{};
            t_reload_releases_dropped_hookpoints -> #{};
            _ -> ?CONF_DEFAULT
        end,
    Apps = emqx_cth_suite:start(
        [
            emqx,
            {emqx_conf, emqx_conf(TC)}
        ] ++
            [emqx_auth || TC =:= t_access_failed_if_no_server_running] ++
            [
                {emqx_exhook, ExHookConf}
            ],
        #{work_dir => emqx_cth_suite:work_dir(TC, Config)}
    ),
    emqx_common_test_helpers:init_per_testcase(?MODULE, TC, [{tc_apps, Apps} | Config]).

common_stop(TC, Config) ->
    emqx_common_test_helpers:end_per_testcase(?MODULE, TC, Config),
    emqx_common_test_helpers:call_janitor(),
    ok = emqx_cth_suite:stop(?config(tc_apps, Config)).

profile_cases() ->
    [
        t_access_failed_if_no_server_running,
        t_no_running_server_honors_failed_action,
        t_handler_tcp,
        t_handler_ws
    ].

%%--------------------------------------------------------------------
%% Test cases
%%--------------------------------------------------------------------

t_access_failed_if_no_server_running(Config) ->
    ClientInfo = #{
        clientid => <<"user-id-1">>,
        username => <<"usera">>,
        peername => {{127, 0, 0, 1}, 3456},
        peerhost => {127, 0, 0, 1},
        sockport => 1883,
        protocol => mqtt,
        mountpoint => undefined
    },
    ?assertMatch(
        allow,
        emqx_access_control:authorize(
            emqx_authz_context:make(ClientInfo#{username => <<"gooduser">>}),
            ?AUTHZ_PUBLISH,
            <<"acl/1">>
        )
    ),

    ?assertMatch(
        deny,
        emqx_access_control:authorize(
            emqx_authz_context:make(ClientInfo#{username => <<"baduser">>}),
            ?AUTHZ_PUBLISH,
            <<"acl/2">>
        )
    ),

    emqx_exhook_mgr:disable(<<"default">>),
    ?assertMatch(
        {stop, {error, not_authorized}},
        emqx_exhook_handler:on_client_authenticate(ClientInfo, #{auth_result => success})
    ),

    ?assertMatch(
        {stop, #{result := deny, from := exhook}},
        emqx_exhook_handler:on_client_authorize(ClientInfo, ?AUTHZ_PUBLISH, <<"t/1">>, #{
            result => allow, from => exhook
        })
    ),

    Message = emqx_message:make(<<"t/1">>, <<"abc">>),
    ?assertEqual(
        {stop, Message},
        emqx_common_test_helpers:with_security_profile("legacy", fun() ->
            emqx_exhook_handler:on_message_publish(Message)
        end)
    ),
    {stop, DeniedMessage} = emqx_common_test_helpers:with_security_profile("hardened", fun() ->
        emqx_exhook_handler:on_message_publish(Message)
    end),
    ?assertEqual(false, emqx_message:get_header(allow_publish, DeniedMessage)),
    ?assertMatch(
        {stop, {error, not_authorized}},
        emqx_exhook_handler:on_message_ingress(
            #{authz_ctx => emqx_authz_context:make(ClientInfo)}, Message
        )
    ),
    emqx_exhook_mgr:enable(<<"default">>),
    assert_get_basic_usage_info(Config).

t_no_running_server_honors_failed_action(_) ->
    ClientInfo = #{
        clientid => <<"user-id-1">>,
        username => <<"usera">>,
        peername => {{127, 0, 0, 1}, 3456},
        peerhost => {127, 0, 0, 1},
        sockport => 1883,
        protocol => mqtt,
        mountpoint => undefined
    },
    ok = disable_server(<<"default">>),
    ok = disable_server(<<"not_reconnect">>),
    ok = disable_server(<<"error">>),
    ?assertEqual([], emqx_exhook_mgr:running()),
    ?assertEqual(
        ignore,
        emqx_common_test_helpers:with_security_profile("legacy", fun() ->
            emqx_exhook_handler:on_client_authenticate(ClientInfo, #{auth_result => success})
        end)
    ),
    ?assertEqual(
        {stop, {error, not_authorized}},
        emqx_common_test_helpers:with_security_profile("hardened", fun() ->
            emqx_exhook_handler:on_client_authenticate(ClientInfo, #{auth_result => success})
        end)
    ),
    ok = update_failed_action(<<"error">>, <<"ignore">>),
    ?assertEqual([], emqx_exhook_mgr:running()),
    ?assertEqual(
        ignore,
        emqx_common_test_helpers:with_security_profile("legacy", fun() ->
            emqx_exhook_handler:on_client_authenticate(ClientInfo, #{auth_result => success})
        end)
    ),
    ?assertEqual(
        {stop, {error, not_authorized}},
        emqx_common_test_helpers:with_security_profile("hardened", fun() ->
            emqx_exhook_handler:on_client_authenticate(ClientInfo, #{auth_result => success})
        end)
    ),
    ?assertEqual(
        ignore,
        emqx_common_test_helpers:with_security_profile("legacy", fun() ->
            emqx_exhook_handler:on_client_authorize(
                ClientInfo,
                ?AUTHZ_PUBLISH,
                <<"t/1">>,
                #{result => allow, from => exhook}
            )
        end)
    ),
    Message = emqx_message:make(<<"t/1">>, <<"abc">>),
    ?assertEqual(
        ignore,
        emqx_common_test_helpers:with_security_profile("legacy", fun() ->
            emqx_exhook_handler:on_message_ingress(
                #{authz_ctx => emqx_authz_context:make(ClientInfo)},
                Message
            )
        end)
    ),
    ?assertEqual(
        ignore,
        emqx_common_test_helpers:with_security_profile("legacy", fun() ->
            emqx_exhook_handler:on_message_publish(Message)
        end)
    ),
    ok = update_failed_action(<<"not_reconnect">>, <<"deny">>),
    ?assertEqual([], emqx_exhook_mgr:running()),
    ?assertEqual(
        {stop, {error, not_authorized}},
        emqx_common_test_helpers:with_security_profile("legacy", fun() ->
            emqx_exhook_handler:on_client_authenticate(ClientInfo, #{auth_result => success})
        end)
    ).

disable_server(Name) ->
    {ok, _} = emqx_exhook_mgr:disable(Name),
    ok.

update_failed_action(Name, FailedAction) ->
    {ok, _} = emqx_exhook_mgr:update_config(
        [exhook, servers],
        {update, Name, #{
            <<"name">> => Name,
            <<"url">> => <<"http://127.0.0.1:9001">>,
            <<"failed_action">> => FailedAction
        }}
    ),
    ok.

t_message_ingress(_) ->
    _ = emqx_exhook_demo_svr:flush(),
    AuthzContext = #{
        clientid => <<"ingress-client">>,
        username => <<"ingress-user">>,
        peername => {{127, 0, 0, 1}, 3456},
        sockport => 1883,
        protocol => mqtt,
        mountpoint => undefined
    },
    Message = emqx_message:make(<<"ingress-client">>, 0, <<"/ingress">>, <<"payload">>),
    {ok, IngressedMessage} = emqx_message_ingress:ingress(AuthzContext, Message),
    ?assertEqual(<<"/ingressed">>, emqx_message:topic(IngressedMessage)),
    ?assertMatch(
        {on_message_ingress, #{
            clientinfo := #{clientid := <<"ingress-client">>, password := <<>>},
            message := #{topic := <<"/ingress">>}
        }},
        emqx_exhook_demo_svr:take()
    ),
    MessageMap = emqx_message:to_map(Message),
    DeniedMessage = emqx_message:from_map(MessageMap#{topic => <<"/denied-ingress">>}),
    ?assertEqual(
        {error, not_authorized},
        emqx_message_ingress:ingress(AuthzContext, DeniedMessage)
    ),
    InvalidMessage = emqx_message:from_map(MessageMap#{topic => <<"/invalid-ingress">>}),
    ?assertMatch(
        {error, {invalid_exhook_response, _}},
        emqx_message_ingress:ingress(AuthzContext, InvalidMessage)
    ).

t_lookup(_) ->
    Result = emqx_exhook_mgr:lookup(<<"default">>),
    ?assertMatch(#{name := <<"default">>, status := _}, Result),
    not_found = emqx_exhook_mgr:lookup(<<"not_found">>).

t_list(_) ->
    [H | _] = emqx_exhook_mgr:list(),
    ?assertMatch(
        #{
            name := _,
            status := _,
            hooks := _
        },
        H
    ).

t_unexpected(_) ->
    ok = gen_server:cast(emqx_exhook_mgr, unexpected),
    unexpected = erlang:send(erlang:whereis(emqx_exhook_mgr), unexpected),
    Result = gen_server:call(emqx_exhook_mgr, unexpected),
    ?assertEqual(Result, ok).

t_timer(_) ->
    Pid = erlang:whereis(emqx_exhook_mgr),
    refresh_tick = erlang:send(Pid, refresh_tick),
    _ = erlang:send(Pid, {timeout, undefined, {reload, <<"default">>}}),
    _ = erlang:send(Pid, {timeout, undefined, {reload, <<"not_found">>}}),
    _ = erlang:send(Pid, {timeout, undefined, {reload, <<"error">>}}),
    ok.

t_running_deduplicated_after_successful_reload(_) ->
    Name = <<"default">>,
    Pid = erlang:whereis(emqx_exhook_mgr),

    ?assertEqual([Name], emqx_exhook_mgr:running()),

    ok = emqx_exhook_demo_svr:stop(),
    refresh_tick = erlang:send(Pid, refresh_tick),

    #{status := connecting, timer := Timer} = emqx_exhook_mgr:lookup(Name),
    ?assertNotEqual(undefined, Timer),

    {ok, _} = emqx_exhook_demo_svr:start(),
    _ = erlang:send(Pid, {timeout, undefined, {reload, Name}}),
    timer:sleep(200),

    ?assertMatch(#{status := connected}, emqx_exhook_mgr:lookup(Name)),
    ?assertEqual([Name], emqx_exhook_mgr:running()).

t_update_order_with_unhealthy_server(_) ->
    Name = <<"test1">>,
    MgrPid = erlang:whereis(emqx_exhook_mgr),

    ?assertEqual([<<"default">>, Name], emqx_exhook_mgr:running()),

    ok = emqx_exhook_demo_svr:stop(Name),
    refresh_tick = erlang:send(MgrPid, refresh_tick),
    ?retry(
        100,
        20,
        begin
            #{status := Status} = emqx_exhook_mgr:lookup(Name),
            ?assert(lists:member(Status, [connecting, disconnected]))
        end
    ),

    ?assertEqual(
        {ok, ok},
        emqx_exhook_mgr:update_config([exhook, servers], {move, Name, front})
    ),
    ?assertEqual(MgrPid, erlang:whereis(emqx_exhook_mgr)),
    ?assertEqual([Name, <<"default">>], emqx_exhook_mgr:running()).

t_health_check('init', Config) ->
    %% health_check and auto_reconnect logic:
    %% assume auto_reconnect = 7.5s
    %% It takes too much time to perform health checks manually.
    %%
    %% Status:
    %% C: Connected
    %% R: (re)Connecting
    %% D: Disconnected
    %%
    %% Time (s) 0.0   2.5   5.0   7.5  10.0  12.5  15.0  17.5  20.0  22.5  25.0
    %%          |-----|-----|-----|-----|-----|-----|-----|-----|-----|-----|
    %%      Stop Server  ^                      Start Server ^
    %% Health Check timer:
    %%          |           |           |           |           |           |
    %%          C1          C2         C3          C4          C5          C6
    %%          |---------->|---------->|---------->|---------->|---------->|
    %%          |           |           |           |           |           |
    %% Status:  |---- C ----|---- R ----|- D -|- R -|---- D ----|---- C ----|
    %%          |           |           |           |           |           |
    %% Reconnect Interval:  |           |           |           |           |
    %%                      |---- 7.5s ------>|---- 7.5s ------>| Cancaled

    emqx_exhook_mgr:disable(<<"default">>),
    _ = emqx_exhook_demo_svr:start(),
    Config;
t_health_check('end', _Config) ->
    ok.

t_health_check(_Config) ->
    %% before time C1
    Name = <<"default">>,
    ?assertMatch(#{status := disabled}, emqx_exhook_mgr:lookup(Name)),

    emqx_exhook_mgr:enable(Name),

    timer:sleep(200),
    %% will be `connecting` and then changed to `connected` very soon
    %% disabled -> connected
    ?assertMatch(#{status := connected}, emqx_exhook_mgr:lookup(Name)),

    %% stop server
    _ = emqx_exhook_demo_svr:stop(),

    %% manually perform health_check
    %% health_check found it unhealthy and then start a reload timer,
    %% the reload timer marked it `connecting`
    %% connected -> connecting
    erlang:send(erlang:whereis(emqx_exhook_mgr), refresh_tick),
    ?assertMatch(#{status := connecting}, emqx_exhook_mgr:lookup(Name)),

    %% still unhealthy after next health_check, then mark `disconnected` (reload timer still working)
    %% connecting -> disconnected
    erlang:send(erlang:whereis(emqx_exhook_mgr), refresh_tick),
    ?assertMatch(#{status := disconnected}, emqx_exhook_mgr:lookup(Name)),

    emqx_exhook_mgr:disable(Name),
    emqx_exhook_mgr:enable(Name),

    %% re-enable, will be `connecting` if server is not started
    ?assertMatch(#{status := connecting}, emqx_exhook_mgr:lookup(Name)),

    %% still unhealthy after next health_check
    %% connecting -> disconnected
    erlang:send(erlang:whereis(emqx_exhook_mgr), refresh_tick),
    ?assertMatch(#{status := disconnected}, emqx_exhook_mgr:lookup(Name)),

    ok.

-doc """
Attempts to reproduce the scenario in https://github.com/emqx/emqx/issues/20458

Previously, each the reload timer fired, it would reload the servers, and that would
blindly update the hookpoint counter, leaking it.
""".
t_health_check_reload_timer(_TCConfig) ->
    %% sanity checks: no hooks nor servers configured
    ?assertMatch([], emqx_hooks:lookup('message.publish')),
    ?assertMatch([], emqx_exhook_mgr:list()),

    Name = ~"to_be_removed",
    Cfg = #{~"name" => Name, ~"url" => "http://127.0.0.1:9000"},
    {ok, _} = emqx_exhook_mgr:update_config([exhook, servers], {add, Cfg}),
    ?retry(200, 10, ?assertMatch(#{status := connected}, emqx_exhook_mgr:lookup(Name))),

    %% stop server
    _ = emqx_exhook_demo_svr:stop(),
    erlang:send(erlang:whereis(emqx_exhook_mgr), refresh_tick),
    ?assertMatch(#{status := connecting}, emqx_exhook_mgr:lookup(Name)),

    %% let a reload timer "fire"
    erlang:send(erlang:whereis(emqx_exhook_mgr), {timeout, mocked, {reload, Name}}),
    ?assertMatch(#{status := connecting}, emqx_exhook_mgr:lookup(Name)),

    %% restart
    _ = emqx_exhook_demo_svr:start(),
    erlang:send(erlang:whereis(emqx_exhook_mgr), {timeout, mocked, {reload, Name}}),
    ?assertMatch(#{status := connected}, emqx_exhook_mgr:lookup(Name)),

    %% remove server
    {ok, _} = emqx_exhook_mgr:update_config(
        [exhook, servers],
        {delete, Name}
    ),

    %% should have correctly removed hooks
    ?assertMatch(not_found, emqx_exhook_mgr:lookup(Name)),
    ?assertMatch([], emqx_exhook_mgr:list()),
    ?assertMatch([], emqx_hooks:lookup('message.publish')),
    ok.

-doc """
Two providers declare the same hookpoint. When one of them is deleted, the hookpoint stays
registered and the other provider still gets the callback. This is checked for both deletion
orders. When the last provider is deleted, the hookpoint is unregistered.
""".
t_shared_hookpoint_owners(_) ->
    Default = <<"default">>,
    Test1 = <<"test1">>,
    DefaultCfg = #{<<"name">> => Default, <<"url">> => <<"http://127.0.0.1:9000">>},
    ?assertEqual([Default, Test1], emqx_exhook_mgr:running()),
    ?assertMatch([_], exhook_callbacks('message.publish')),

    %% delete `default` first: `test1` keeps the hookpoint
    ok = delete_server(Default),
    ok = assert_publish_callback(Test1),

    %% add `default` again, then delete `test1` first: `default` keeps the hookpoint
    {ok, _} = emqx_exhook_mgr:update_config([exhook, servers], {add, DefaultCfg}),
    ?retry(200, 10, ?assertMatch(#{status := connected}, emqx_exhook_mgr:lookup(Default))),
    ok = delete_server(Test1),
    ok = assert_publish_callback(Default),

    %% the last owner releases the hookpoint
    ok = delete_server(Default),
    ?assertEqual([], emqx_exhook_mgr:running()),
    ?assertEqual([], exhook_callbacks('message.publish')),
    ok.

-doc """
A provider reloads after a failed health check and declares fewer hookpoints than before.
The hookpoints that it no longer declares are unregistered, and the others stay registered.
""".
t_reload_releases_dropped_hookpoints(_) ->
    Name = <<"reload_fewer_hooks">>,
    Cfg = #{<<"name">> => Name, <<"url">> => <<"http://127.0.0.1:9000">>},
    {ok, _} = emqx_exhook_mgr:update_config([exhook, servers], {add, Cfg}),
    ?retry(200, 10, ?assertMatch(#{status := connected}, emqx_exhook_mgr:lookup(Name))),
    ?assertMatch([_], exhook_callbacks('message.publish')),
    ?assertMatch([_], exhook_callbacks('client.connect')),

    %% the provider goes down, and comes back with only `client.connect`
    MgrPid = erlang:whereis(emqx_exhook_mgr),
    _ = emqx_exhook_demo_svr:stop(),
    MgrPid ! refresh_tick,
    ?assertMatch(#{status := connecting}, emqx_exhook_mgr:lookup(Name)),
    emqx_common_test_helpers:on_exit(fun meck:unload/0),
    ok = meck:new(emqx_exhook_demo_svr, [passthrough, no_history]),
    meck:expect(
        emqx_exhook_demo_svr,
        on_provider_loaded,
        fun(_Req, Md) -> {ok, #{hooks => [#{name => <<"client.connect">>}]}, Md} end
    ),
    _ = emqx_exhook_demo_svr:start(),
    MgrPid ! {timeout, mocked, {reload, Name}},
    ?assertMatch(#{status := connected}, emqx_exhook_mgr:lookup(Name)),
    ?assertEqual([], exhook_callbacks('message.publish')),
    ?assertMatch([_], exhook_callbacks('client.connect')),

    ok = delete_server(Name),
    ?assertEqual([], exhook_callbacks('client.connect')),
    ok.

t_error_update_conf(_) ->
    Path = [exhook, servers],
    Name = <<"error_update">>,
    ErrorCfg = #{<<"name">> => Name},
    {error, not_found} = emqx_exhook_mgr:update_config(Path, {update, Name, ErrorCfg}),
    {error, not_found} = emqx_exhook_mgr:update_config(Path, {move, Name, top}),
    {error, not_found} = emqx_exhook_mgr:update_config(Path, {enable, Name, true}),

    ErrorAnd = #{<<"name">> => Name, <<"url">> => <<"http://127.0.0.1:9001">>},
    {ok, _} = emqx_exhook_mgr:update_config(Path, {add, ErrorAnd}),

    DisableAnd = #{
        <<"name">> => Name,
        <<"url">> => <<"http://127.0.0.1:9001">>,
        <<"enable">> => false
    },
    {ok, _} = emqx_exhook_mgr:update_config(Path, {update, Name, DisableAnd}),

    {ok, _} = emqx_exhook_mgr:update_config(Path, {delete, Name}),
    {error, not_found} = emqx_exhook_mgr:update_config(Path, {delete, Name}),
    ok.

t_update_conf(_Config) ->
    Path = [exhook],
    Conf = #{<<"servers">> := Servers} = emqx_config:get_raw(Path),
    ?assert(length(Servers) > 1),
    Servers1 = shuffle(Servers),
    ReOrderedConf = Conf#{<<"servers">> => Servers1},
    validate_servers(Path, ReOrderedConf, Servers1),
    [_ | Servers2] = Servers,
    DeletedConf = Conf#{<<"servers">> => Servers2},
    validate_servers(Path, DeletedConf, Servers2),
    [L1, L2 | Servers3] = Servers,
    UpdateL2 = L2#{<<"pool_size">> => 1, <<"request_timeout">> => <<"1s">>},
    UpdatedServers = [L1, UpdateL2 | Servers3],
    UpdatedConf = Conf#{<<"servers">> => UpdatedServers},
    validate_servers(Path, UpdatedConf, UpdatedServers),
    %% reset
    validate_servers(Path, Conf, Servers),
    ok.

validate_servers(Path, ReOrderConf, Servers1) ->
    {ok, _} = emqx_exhook_mgr:update_config(Path, ReOrderConf),
    ?assertEqual(ReOrderConf, emqx_config:get_raw(Path)),
    List = emqx_exhook_mgr:list(),
    ExpectL = lists:map(fun(#{<<"name">> := Name}) -> Name end, Servers1),
    L1 = lists:map(fun(#{name := Name}) -> Name end, List),
    ?assertEqual(ExpectL, L1).

t_error_server_info(_) ->
    not_found = emqx_exhook_mgr:server_info(<<"not_exists">>),
    ok.

t_metrics(_) ->
    ok = emqx_exhook_metrics:succeed(<<"default">>, 'client.connect'),
    ok = emqx_exhook_metrics:failed(<<"default">>, 'client.connect'),
    true = emqx_exhook_metrics:update(1000),
    timer:sleep(100),
    SvrMetrics = emqx_exhook_metrics:server_metrics(<<"default">>),
    ?assertMatch(#{succeed := _, failed := _, rate := _, max_rate := _}, SvrMetrics),

    SvrsMetrics = emqx_exhook_metrics:servers_metrics(),
    ?assertMatch(#{<<"default">> := #{succeed := _}}, SvrsMetrics),

    HooksMetrics = emqx_exhook_metrics:hooks_metrics(<<"default">>),
    ?assertMatch(#{'client.connect' := #{succeed := _}}, HooksMetrics),
    ok.

t_handler_tcp(_) ->
    t_handler(fun emqtt:connect/1, 1883, <<"exhook_tcp">>).

t_handler_ws(_) ->
    t_handler(fun emqtt:ws_connect/1, 8083, <<"exhook_ws">>).

t_handler(ConnFun, Port, CId) ->
    ?assertMatch(
        [{on_provider_loaded, #{broker := _Broker}}],
        emqx_exhook_demo_svr:flush()
    ),

    %% connect
    {ok, C} = emqtt:start_link([
        {host, "localhost"},
        {port, Port},
        {username, <<"gooduser">>},
        {clientid, CId}
    ]),
    {ok, _} = ConnFun(C),

    ?assertMatch(
        [
            {on_client_connect, #{conninfo := #{sockport := Port}}},
            {on_client_authenticate, #{
                clientinfo := #{sockport := Port, peerport := _, clientid := CId}
            }},
            {on_session_created, #{clientinfo := #{clientid := CId}}},
            {on_client_connected, #{clientinfo := #{clientid := CId}}},
            {on_client_connack, #{conninfo := #{}}}
        ],
        emqx_exhook_demo_svr:flush()
    ),

    %% pub/sub
    {ok, _, _} = emqtt:subscribe(C, <<"/exhook">>, qos0),
    timer:sleep(100),
    ok = emqtt:publish(C, <<"/exhook">>, <<>>, qos0),
    ok = emqtt:publish(C, <<"/ignore">>, <<>>, qos0),
    timer:sleep(100),
    {ok, _, _} = emqtt:unsubscribe(C, <<"/exhook">>),

    Events1 = emqx_exhook_demo_svr:flush(),
    ?assertMatch(
        [
            {on_client_authorize, #{type := 'SUBSCRIBE', clientinfo := #{clientid := CId}}},
            {on_client_subscribe, #{
                topic_filters := [#{name := <<"/exhook">>}],
                clientinfo := #{clientid := CId}
            }},
            {on_session_subscribed, #{
                topic := <<"/exhook">>,
                clientinfo := #{clientid := CId}
            }},
            {on_message_ingress, #{message := #{topic := <<"/exhook">>, qos := 0}}},
            {on_client_authorize, #{
                type := 'PUBLISH',
                topic := <<"/exhook">>,
                clientinfo := #{clientid := CId}
            }},
            {on_message_publish, #{message := #{topic := <<"/exhook">>, qos := 0}}},
            {on_message_ingress, #{message := #{topic := <<"/ignore">>, qos := 0}}},
            {on_client_authorize, #{
                type := 'PUBLISH',
                topic := <<"/ignore">>,
                clientinfo := #{clientid := CId}
            }},
            {on_message_publish, #{message := #{topic := <<"/ignore">>, qos := 0}}},
            {on_client_unsubscribe, #{
                topic_filters := [#{name := <<"/exhook">>}],
                clientinfo := #{clientid := CId}
            }},
            {on_session_unsubscribed, #{
                topic := <<"/exhook">>,
                clientinfo := #{clientid := CId}
            }}
        ],
        [E || {ET, _} = E <- Events1, ET /= on_message_dropped, ET /= on_message_delivered]
    ),
    ?assertMatch(
        [{on_message_delivered, #{message := #{topic := <<"/exhook">>, qos := 0}}}],
        [E || {ET, _} = E <- Events1, ET == on_message_delivered]
    ),
    ?assertMatch(
        [{on_message_dropped, #{message := #{topic := <<"/ignore">>, qos := 0}}}],
        [E || {ET, _} = E <- Events1, ET == on_message_dropped]
    ),

    %% sys pub/sub
    ok = emqtt:publish(C, <<"$SYS">>, <<>>, qos0),
    {ok, _, _} = emqtt:subscribe(C, <<"$SYS/systest">>, qos1),
    timer:sleep(100),
    {ok, _} = emqtt:publish(C, <<"$SYS/systest">>, <<>>, qos1),
    ok = emqtt:publish(C, <<"$SYS/ignore">>, <<>>, qos0),
    timer:sleep(100),
    {ok, _, _} = emqtt:unsubscribe(C, <<"$SYS/systest">>),

    ?assertMatch(
        [
            {on_message_ingress, #{message := #{topic := <<"$SYS">>, qos := 0}}},
            {on_client_authorize, #{
                type := 'PUBLISH',
                topic := <<"$SYS">>,
                clientinfo := #{clientid := CId}
            }},
            {on_message_publish, #{message := #{topic := <<"$SYS">>, qos := 0}}},
            {on_message_dropped, #{message := #{topic := <<"$SYS">>, qos := 0}}},
            {on_client_authorize, #{type := 'SUBSCRIBE', clientinfo := #{clientid := CId}}},
            {on_client_subscribe, #{
                topic_filters := [#{name := <<"$SYS/systest">>}],
                clientinfo := #{clientid := CId}
            }},
            {on_session_subscribed, #{
                topic := <<"$SYS/systest">>,
                clientinfo := #{clientid := CId}
            }},
            {on_client_authorize, #{
                type := 'PUBLISH',
                topic := <<"$SYS/systest">>,
                clientinfo := #{clientid := CId}
            }},
            {on_client_authorize, #{
                type := 'PUBLISH',
                topic := <<"$SYS/ignore">>,
                clientinfo := #{clientid := CId}
            }},
            %% No publishes.
            {on_client_unsubscribe, #{
                topic_filters := [#{name := <<"$SYS/systest">>}],
                clientinfo := #{clientid := CId}
            }},
            {on_session_unsubscribed, #{
                topic := <<"$SYS/systest">>,
                clientinfo := #{clientid := CId}
            }}
        ],
        emqx_exhook_demo_svr:flush()
    ),

    %% ack
    {ok, _, _} = emqtt:subscribe(C, <<"/exhook1">>, qos1),
    timer:sleep(100),
    {ok, _} = emqtt:publish(C, <<"/exhook1">>, <<>>, qos1),
    timer:sleep(100),
    emqtt:stop(C),
    timer:sleep(100),

    ?assertMatch(
        [
            {on_client_authorize, #{type := 'SUBSCRIBE', clientinfo := #{clientid := CId}}},
            {on_client_subscribe, #{
                topic_filters := [#{name := <<"/exhook1">>}],
                clientinfo := #{clientid := CId}
            }},
            {on_session_subscribed, #{
                topic := <<"/exhook1">>,
                clientinfo := #{clientid := CId}
            }},
            {on_message_ingress, #{message := #{topic := <<"/exhook1">>, qos := 1}}},
            {on_client_authorize, #{
                type := 'PUBLISH',
                topic := <<"/exhook1">>,
                clientinfo := #{clientid := CId}
            }},
            {on_message_publish, #{message := #{topic := <<"/exhook1">>, qos := 1}}},
            {on_message_delivered, #{message := #{topic := <<"/exhook1">>, qos := 1}}},
            {on_message_acked, #{
                message := #{topic := <<"/exhook1">>, qos := 1},
                clientinfo := #{clientid := CId}
            }},
            {on_client_disconnected, #{clientinfo := #{clientid := CId}}},
            {on_session_terminated, #{clientinfo := #{clientid := CId}}}
        ],
        emqx_exhook_demo_svr:flush()
    ).

t_simulated_handler(_) ->
    ClientInfo = #{
        clientid => <<"user-id-1">>,
        username => <<"usera">>,
        peername => {{127, 0, 0, 1}, 3456},
        peerhost => {127, 0, 0, 1},
        sockport => 1883,
        protocol => mqtt,
        mountpoint => undefined
    },
    %% resume/takeover
    ok = emqx_exhook_handler:on_session_resumed(ClientInfo, undefined),
    ok = emqx_exhook_handler:on_session_discarded(ClientInfo, undefined),
    ok = emqx_exhook_handler:on_session_takenover(ClientInfo, undefined),
    ok.

t_misc_test(_) ->
    "5.0.0" = emqx_exhook_proto_v1:introduced_in(),
    <<"test">> = emqx_exhook_server:name(#{name => <<"test">>}),
    _ = emqx_exhook_server:format(#{name => <<"test">>, hookspec => #{}}),
    ok.

t_cluster_name(_) ->
    ?assertEqual(?OTHER_CLUSTER_NAME_STRING, emqx_sys:cluster_name()),

    emqx_exhook_mgr:disable(<<"default">>),
    emqx_exhook_mgr:enable(<<"default">>),
    %% See emqx_exhook_demo_svr:on_provider_loaded/2
    ?assertEqual([], emqx_hooks:lookup('session.created')),
    ?assertEqual([], emqx_hooks:lookup('message_publish')),
    ?assert(
        lists:any(
            fun(Callback) ->
                element(1, emqx_hooks:callback_action(Callback)) =:= emqx_exhook_handler
            end,
            emqx_hooks:lookup('client.connected')
        )
    ),
    emqx_exhook_mgr:disable(<<"default">>).

t_stop_timeout('init', Config) ->
    ok = snabbkaffe:start_trace(),
    ok = meck:new(emqx_exhook_demo_svr, [passthrough, no_history]),
    Config;
t_stop_timeout('end', _Config) ->
    %% ensure started for other tests
    {ok, _} = application:ensure_all_started(emqx_exhook),
    ok = snabbkaffe:stop(),
    ok = meck:unload(emqx_exhook_demo_svr).

t_stop_timeout(_) ->
    TestPid = self(),
    Ref = make_ref(),
    meck:expect(
        emqx_exhook_demo_svr,
        on_provider_unloaded,
        fun(Req, Md) ->
            TestPid ! {Ref, self()},
            receive
                Ref -> ok
            end,
            meck:passthrough([Req, Md])
        end
    ),

    %% stop application
    ok = application:stop(emqx_exhook),
    {ok, _} = ?block_until(#{?snk_kind := exhook_mgr_terminated}, 20000),
    receive
        {Ref, CallbackPid} -> CallbackPid ! Ref
    after 1000 ->
        ct:fail("Provider unload callback was not called")
    end,

    %% all exhook hooked point should be unloaded
    Hooks = lists:flatmap(
        fun emqx_hooks:lookup/1,
        maps:keys(emqx_hookpoints:registered_hookpoints())
    ),
    ?assertEqual(
        [],
        [H || H = {callback, {emqx_exhook_handler, _, _}, _, _} <- Hooks]
    ).

t_ssl_clear(_) ->
    SvrName = <<"ssl_test">>,
    SSLConf = #{
        <<"enable">> => true,
        <<"cacertfile">> => cert_file("cacert.pem"),
        <<"certfile">> => cert_file("cert.pem"),
        <<"keyfile">> => cert_file("key.pem"),
        <<"verify">> => <<"verify_peer">>
    },
    AddConf = #{
        <<"auto_reconnect">> => <<"60s">>,
        <<"enable">> => false,
        <<"failed_action">> => <<"deny">>,
        <<"name">> => <<"ssl_test">>,
        <<"pool_size">> => 16,
        <<"request_timeout">> => <<"5s">>,
        <<"ssl">> => SSLConf,
        <<"url">> => <<"http://127.0.0.1:9000">>
    },
    emqx_exhook_mgr:update_config([exhook, servers], {add, AddConf}),
    ListResult1 = list_pem_dir(SvrName),
    ?assertMatch({ok, [_, _, _]}, ListResult1),
    {ok, ResultList1} = ListResult1,

    %% Any other key: the case checks that a changed key is written anew.
    UpdateConf = AddConf#{<<"ssl">> => SSLConf#{<<"keyfile">> => cert_file("client-key.pem")}},
    emqx_exhook_mgr:update_config([exhook, servers], {update, SvrName, UpdateConf}),
    {ok, _} = emqx_tls_certfile_gc:force(),
    ListResult2 = list_pem_dir(SvrName),
    ?assertMatch({ok, [_, _, _]}, ListResult2),
    {ok, ResultList2} = ListResult2,

    FindKeyFile = fun(List) ->
        case lists:search(fun(E) -> lists:prefix("key", E) end, List) of
            {value, Value} ->
                Value;
            _ ->
                ?assert(false, "Can't find keyfile")
        end
    end,

    ?assertNotEqual(FindKeyFile(ResultList1), FindKeyFile(ResultList2)),

    emqx_exhook_mgr:update_config([exhook, servers], {delete, SvrName}),
    {ok, _} = emqx_tls_certfile_gc:force(),
    ?assertMatch({error, enoent}, list_pem_dir(SvrName)),
    ok.

delete_server(Name) ->
    {ok, _} = emqx_exhook_mgr:update_config([exhook, servers], {delete, Name}),
    ?assertEqual(not_found, emqx_exhook_mgr:lookup(Name)),
    ok.

exhook_callbacks(Hookpoint) ->
    [C || C = {callback, {emqx_exhook_handler, _, _}, _, _} <- emqx_hooks:lookup(Hookpoint)].

%% Publish one message and check that the provider `Name` got the `message.publish` callback.
assert_publish_callback(Name) ->
    ?assertMatch([_], exhook_callbacks('message.publish')),
    Before = publish_callbacks(Name),
    _ = emqx:publish(emqx_message:make(<<"c1">>, <<"t/1">>, <<"hello">>)),
    ?assertEqual(Before + 1, publish_callbacks(Name)),
    ok.

publish_callbacks(Name) ->
    Metrics = maps:get('message.publish', emqx_exhook_metrics:hooks_metrics(Name), #{}),
    maps:get(succeed, Metrics, 0).

t_format_props(_) ->
    ?assertMatch(
        [{on_provider_loaded, #{broker := _Broker}}],
        emqx_exhook_demo_svr:flush()
    ),

    %% connect
    ClientId = <<"exhook_format_props">>,
    {ok, C} = emqtt:start_link([
        {host, "localhost"},
        {port, 1883},
        {username, <<"gooduser">>},
        {clientid, ClientId},
        {proto_ver, v5},
        {properties, #{
            'User-Property' => [{<<"k1">>, <<"v1">>}],
            'Session-Expiry-Interval' => 100
        }}
    ]),
    %% assert the connect/connack props
    {ok, _} = emqtt:connect(C),
    Events1 = get_props_from_events(
        [on_client_connect, on_client_connack],
        emqx_exhook_demo_svr:flush()
    ),
    ?assertMatch(
        [
            %% assert the requested props
            {on_client_connect, #{
                props := [#{name := <<"Session-Expiry-Interval">>, value := <<"100">>}],
                user_props := [#{name := <<"k1">>, value := <<"v1">>}]
            }},
            %% broker will modify/add some props
            {on_client_connack, #{props := _, user_props := []}}
        ],
        Events1
    ),
    %% assert the subscribe props
    SubReqProps = #{
        'Subscription-Identifier' => 1,
        'User-Property' => [{<<"k2">>, <<"v2">>}]
    },
    {ok, _, _} = emqtt:subscribe(C, SubReqProps, <<"t/a">>, qos0),
    Events2 = get_props_from_events(
        [on_client_subscribe],
        emqx_exhook_demo_svr:flush()
    ),
    ?assertMatch(
        [
            {on_client_subscribe, #{
                props := [#{name := <<"Subscription-Identifier">>, value := <<"1">>}],
                user_props := [#{name := <<"k2">>, value := <<"v2">>}]
            }}
        ],
        Events2
    ),
    %% assert the unsubscribe props
    UnsubReqProps = #{
        'Subscription-Identifier' => 1,
        'User-Property' => [{<<"k3">>, <<"v3">>}]
    },
    {ok, _, _} = emqtt:unsubscribe(C, UnsubReqProps, <<"t/a">>),
    Events3 = get_props_from_events(
        [on_client_unsubscribe],
        emqx_exhook_demo_svr:flush()
    ),
    ?assertMatch(
        [
            {on_client_unsubscribe, #{
                props := [#{name := <<"Subscription-Identifier">>, value := <<"1">>}],
                user_props := [#{name := <<"k3">>, value := <<"v3">>}]
            }}
        ],
        Events3
    ),
    %% assert the publish props
    PubReqProps = #{
        'Message-Expiry-Interval' => 300,
        'User-Property' => [{<<"k4">>, <<"v4">>}]
    },
    ok = emqtt:publish(C, <<"t/a">>, PubReqProps, <<"payload">>, []),
    timer:sleep(500),
    Events4 = get_props_from_events(
        [on_message_publish],
        emqx_exhook_demo_svr:flush()
    ),
    ?assertMatch(
        [
            {on_message_publish, #{
                props := [#{name := <<"Message-Expiry-Interval">>, value := <<"300">>}],
                user_props := [#{name := <<"k4">>, value := <<"v4">>}]
            }}
        ],
        Events4
    ),
    timer:sleep(100),
    emqtt:stop(C),
    timer:sleep(100),
    ok.

%%--------------------------------------------------------------------
%% Cases Helpers
%%--------------------------------------------------------------------

assert_get_basic_usage_info(_Config) ->
    #{
        num_servers := NumServers,
        servers := Servers
    } = emqx_exhook:get_basic_usage_info(),
    ?assertEqual(1, NumServers),
    ?assertMatch([_], Servers),
    [#{driver := Driver, hooks := Hooks}] = Servers,
    ?assertEqual(grpc, Driver),
    ?assertEqual(
        [
            'client.authenticate',
            'client.authorize',
            'client.connack',
            'client.connect',
            'client.connected',
            'client.disconnected',
            'client.subscribe',
            'client.unsubscribe',
            'message.acked',
            'message.delivered',
            'message.dropped',
            'message.ingress',
            'message.publish',
            'session.created',
            'session.discarded',
            'session.resumed',
            'session.subscribed',
            'session.takenover',
            'session.terminated',
            'session.unsubscribed'
        ],
        lists:sort(Hooks)
    ).

%%--------------------------------------------------------------------
%% Utils
%%--------------------------------------------------------------------

list_pem_dir(Name) ->
    Dir = filename:join([emqx:mutable_certs_dir(), "exhook", Name]),
    file:list_dir(Dir).

%% Contents of a file from the generated test certificate set. The case
%% checks that contents given inline end up as files under the managed
%% certificate directory; which certificate it is does not matter.
cert_file(Name) ->
    {ok, Bin} = file:read_file(emqx_common_test_helpers:test_cert(Name)),
    Bin.

shuffle(List) ->
    Sorted = lists:sort(lists:map(fun(L) -> {rand:uniform(), L} end, List)),
    lists:map(fun({_, L}) -> L end, Sorted).

get_props_from_events(Names, Events) ->
    lists:filtermap(
        fun({Name, Req}) ->
            case lists:member(Name, Names) of
                true ->
                    {true, {Name, maps:with([props, user_props], Req)}};
                false ->
                    false
            end
        end,
        Events
    ).
