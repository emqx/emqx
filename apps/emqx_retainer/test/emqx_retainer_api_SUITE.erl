%%--------------------------------------------------------------------
%% Copyright (c) 2020-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_retainer_api_SUITE).

-compile(nowarn_export_all).
-compile(export_all).

-include("emqx_retainer.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("snabbkaffe/include/snabbkaffe.hrl").
-include_lib("emqx/include/asserts.hrl").
-include_lib("emqx_utils/include/emqx_api_key_scopes.hrl").

-import(emqx_mgmt_api_test_util, [
    request_api/2, request_api/3, request_api/4, request_api/5, api_path/1, auth_header_/0
]).

all() ->
    emqx_common_test_helpers:all(?MODULE).

init_per_suite(Config) ->
    Apps = emqx_cth_suite:start(
        [
            emqx_conf,
            emqx,
            emqx_retainer,
            emqx_management,
            {emqx_dashboard, "dashboard.listeners.http { enable = true, bind = 18083 }"},
            %% Needed for namespaced user / role parsing in the namespaced-user
            %% denial test cases.
            emqx_dashboard_rbac
        ],
        #{
            work_dir => emqx_cth_suite:work_dir(Config)
        }
    ),
    _ = emqx_common_test_http:create_default_app(),
    %% make sure no "$SYS/#" topics
    _ = emqx_conf:update([sys_topics], raw_systopic_conf(), #{override_to => cluster}),
    [{apps, Apps} | Config].

end_per_suite(Config) ->
    emqx_common_test_http:delete_default_app(),
    emqx_cth_suite:stop(?config(apps, Config)).

init_per_testcase(_, Config) ->
    snabbkaffe:start_trace(),
    emqx_retainer:clean(),
    {ok, C} = emqtt:start_link([{clean_start, true}, {proto_ver, v5}]),
    {ok, _} = emqtt:connect(C),
    [{client, C} | Config].

end_per_testcase(_, Config) ->
    ok = emqtt:disconnect(?config(client, Config)),
    snabbkaffe:stop(),
    ok.

%%------------------------------------------------------------------------------
%% Test Cases
%%------------------------------------------------------------------------------

t_config(_Config) ->
    Path = api_path(["mqtt", "retainer"]),
    {ok, ConfJson} = request_api(get, Path),
    ReturnConf = decode_json(ConfJson),
    ?assertMatch(
        #{
            backend := _,
            max_payload_size := _,
            msg_clear_interval := _,
            msg_expiry_interval := _
        },
        ReturnConf
    ),

    RawConf = emqx_utils_json:decode(ConfJson),
    UpdateJson = RawConf#{<<"max_payload_size">> => 54321},
    {ok, UpdateResJson} = request_api(
        put,
        Path,
        [],
        auth_header_(),
        UpdateJson
    ),
    UpdateRawConf = emqx_utils_json:decode(UpdateResJson),
    ?assertEqual(54321, maps:get(<<"max_payload_size">>, UpdateRawConf)).

-doc """
A global caller can read the retainer settings with the `connections` scope or
with the `system` scope. A namespaced caller needs `connections`. A global
administrator needs `system` to change the settings. The retained messages are
available to global callers with `connections` only.

The rules are the same for an API key and for a Dashboard login user.
""".
t_config_scopes(_Config) ->
    ConfPath = api_path(["mqtt", "retainer"]),
    MsgsPath = api_path(["mqtt", "retainer", "messages"]),
    {ok, ConfJson} = request_api(get, ConfPath),
    Conf = emqx_utils_json:decode(ConfJson),
    StatusCode = fun
        ({ok, _}) -> 200;
        ({error, {_, Code, _}}) -> Code
    end,
    NsAdmin = <<"ns:ns1::administrator">>,
    NsViewer = <<"ns:ns1::viewer">>,
    Cases = [
        {<<"administrator">>, undefined, #{read => 200, update => 200, messages => 200}},
        {<<"administrator">>, [?SCOPE_SYSTEM], #{read => 200, update => 200, messages => 403}},
        {<<"administrator">>, [?SCOPE_CONNECTIONS], #{
            read => 200, update => 403, messages => 200
        }},
        {<<"administrator">>, [?SCOPE_MONITORING], #{
            read => 403, update => 403, messages => 403
        }},
        {<<"viewer">>, [?SCOPE_SYSTEM], #{read => 200, update => 403, messages => 403}},
        {NsAdmin, undefined, #{read => 200, update => 403, messages => 403}},
        {NsAdmin, [?SCOPE_CONNECTIONS], #{read => 200, update => 403, messages => 403}},
        {NsAdmin, [?SCOPE_CONNECTIONS, ?SCOPE_MONITORING], #{
            read => 200, update => 403, messages => 403
        }},
        {NsAdmin, [?SCOPE_SYSTEM], #{read => 403, update => 403, messages => 403}},
        {NsViewer, [?SCOPE_CONNECTIONS], #{read => 200, update => 403, messages => 403}},
        {NsViewer, [?SCOPE_SYSTEM], #{read => 403, update => 403, messages => 403}}
    ],
    lists:foreach(
        fun({Caller, Role, Scopes, Expected}) ->
            Actual = with_scoped_caller(Caller, Role, Scopes, fun(Auth) ->
                #{
                    read => StatusCode(request_api(get, ConfPath, Auth)),
                    update => StatusCode(request_api(put, ConfPath, [], Auth, Conf)),
                    messages => StatusCode(request_api(get, MsgsPath, Auth))
                }
            end),
            ?assertEqual(Expected, Actual, #{caller => Caller, role => Role, scopes => Scopes})
        end,
        [
            {Caller, Role, Scopes, Expected}
         || Caller <- [api_key, login_user], {Role, Scopes, Expected} <- Cases
        ]
    ).

t_config_enable_toggle_with_retain_available(Config) ->
    Path = api_path(["mqtt", "retainer"]),
    Client = ?config(client, Config),
    TopicDisabled = <<"retained_api_enable_off">>,
    TopicEnabled = <<"retained_api_enable_on">>,
    {ok, ConfJson} = request_api(get, Path),
    RawConf = emqx_utils_json:decode(ConfJson),
    MqttRawConf0 = emqx_config:get_raw([mqtt]),
    try
        MqttRawConf = maps:put(<<"retain_available">>, true, MqttRawConf0),
        {ok, _} = emqx_conf:update([mqtt], MqttRawConf, #{override_to => cluster}),

        DisabledConf = RawConf#{<<"enable">> => false},
        {ok, DisabledJson} = request_api(
            put,
            Path,
            [],
            auth_header_(),
            DisabledConf
        ),
        ?assertEqual(false, maps:get(<<"enable">>, emqx_utils_json:decode(DisabledJson))),

        {ok, _} = emqtt:publish(Client, TopicDisabled, <<"disabled">>, [{qos, 1}, {retain, true}]),
        ?assertMatch(
            {error, {"HTTP/1.1", 404, "Not Found"}},
            request_api(
                get,
                api_path(["mqtt", "retainer", "message", binary_to_list(TopicDisabled)])
            )
        ),

        EnabledConf = DisabledConf#{<<"enable">> => true},
        {ok, EnabledJson} = request_api(
            put,
            Path,
            [],
            auth_header_(),
            EnabledConf
        ),
        ?assertEqual(true, maps:get(<<"enable">>, emqx_utils_json:decode(EnabledJson))),

        ?assertWaitEvent(
            emqtt:publish(Client, TopicEnabled, <<"enabled">>, [{qos, 0}, {retain, true}]),
            #{?snk_kind := message_retained, topic := TopicEnabled},
            500
        ),
        {ok, LookupJson} = request_api(
            get,
            api_path(["mqtt", "retainer", "message", binary_to_list(TopicEnabled)])
        ),
        ?assertMatch(
            #{
                topic := TopicEnabled,
                payload := <<"ZW5hYmxlZA==">>
            },
            decode_json(LookupJson)
        )
    after
        _ = request_api(put, Path, [], auth_header_(), RawConf),
        _ = emqx_conf:update([mqtt], MqttRawConf0, #{override_to => cluster}),
        _ = emqx_retainer:delete(TopicDisabled),
        _ = emqx_retainer:delete(TopicEnabled)
    end.

t_messages1(Config) ->
    C = ?config(client, Config),

    Each = fun(I) ->
        emqtt:publish(
            C,
            <<"retained/", (I + 60)>>,
            <<"retained">>,
            [{qos, 0}, {retain, true}]
        )
    end,

    ?assertWaitEvent(
        lists:foreach(Each, lists:seq(1, 5)),
        #{?snk_kind := message_retained, topic := <<"retained/A">>},
        500
    ),

    {ok, MsgsJson} = request_api(get, api_path(["mqtt", "retainer", "messages"])),
    #{data := Msgs, meta := _} = decode_json(MsgsJson),
    MsgLen = erlang:length(Msgs),
    ?assert(
        MsgLen =:= 5,
        io_lib:format("message length is:~p~n", [MsgLen])
    ),

    [First | _] = Msgs,
    ?assertMatch(
        #{
            msgid := _,
            topic := _,
            qos := _,
            publish_at := _,
            from_clientid := _,
            from_username := _
        },
        First
    ).

t_messages2(Config) ->
    C = ?config(client, Config),

    ok = lists:foreach(
        fun(Topic) ->
            ?assertWaitEvent(
                emqtt:publish(C, Topic, <<"retained">>, [{qos, 0}, {retain, true}]),
                #{?snk_kind := message_retained, topic := Topic},
                500
            )
        end,
        [<<"c">>, <<"c/1">>, <<"c/1/1">>]
    ),

    {ok, MsgsJson} = request_api(get, api_path(["mqtt", "retainer", "messages?topic=c"])),

    #{data := Msgs, meta := _} = decode_json(MsgsJson),

    ?assertEqual(1, length(Msgs)).

t_message1(Config) ->
    C = ?config(client, Config),

    ?assertWaitEvent(
        emqtt:publish(C, <<"c/1">>, <<"retained">>, [{qos, 0}, {retain, true}]),
        #{?snk_kind := message_retained, topic := <<"c/1">>},
        500
    ),

    ?assertMatch(
        {error, {_, 404, _}},
        request_api(
            get,
            api_path(["mqtt", "retainer", "message", "c"])
        )
    ),

    {ok, Json} =
        request_api(
            get,
            api_path(["mqtt", "retainer", "message", "c%2F1"])
        ),

    ?assertMatch(
        #{
            topic := <<"c/1">>,
            payload := <<"cmV0YWluZWQ=">>
        },
        decode_json(Json)
    ).

t_message2(Config) ->
    C = ?config(client, Config),

    ?assertWaitEvent(
        emqtt:publish(C, <<"c">>, <<"retained">>, [{qos, 0}, {retain, true}]),
        #{?snk_kind := message_retained, topic := <<"c">>},
        500
    ),

    ?assertMatch(
        {error, {_, 404, _}},
        request_api(
            get,
            api_path(["mqtt", "retainer", "message", "c%2F%2B"])
        )
    ),

    {ok, Json0} =
        request_api(
            get,
            api_path(["mqtt", "retainer", "message", "c"])
        ),

    ?assertMatch(
        #{
            topic := <<"c">>,
            payload := <<"cmV0YWluZWQ=">>
        },
        decode_json(Json0)
    ),

    {ok, Json1} =
        request_api(
            get,
            api_path(["mqtt", "retainer", "message", "c%2F%23"])
        ),

    ?assertMatch(
        #{
            topic := <<"c">>,
            payload := <<"cmV0YWluZWQ=">>
        },
        decode_json(Json1)
    ).

t_messages_page(Config) ->
    C = ?config(client, Config),

    Each = fun(I) ->
        emqtt:publish(
            C,
            <<"retained/", (I + 60)>>,
            <<"retained">>,
            [{qos, 0}, {retain, true}]
        )
    end,

    ?assertWaitEvent(
        lists:foreach(Each, lists:seq(1, 5)),
        #{?snk_kind := message_retained, topic := <<"retained/A">>},
        500
    ),
    Page = 4,

    {ok, MsgsJson} = request_api(
        get,
        api_path([
            "mqtt", "retainer", "messages?page=" ++ erlang:integer_to_list(Page) ++ "&limit=1"
        ])
    ),
    #{data := Msgs, meta := #{page := Page, limit := 1}} = decode_json(MsgsJson),
    MsgLen = erlang:length(Msgs),
    ?assert(
        MsgLen =:= 1,
        io_lib:format("message length is:~p~n", [MsgLen])
    ),

    [OnlyOne] = Msgs,
    Topic = <<"retained/", (Page + 60)>>,
    ?assertMatch(
        #{
            msgid := _,
            topic := Topic,
            qos := _,
            publish_at := _,
            from_clientid := _,
            from_username := _
        },
        OnlyOne
    ).

t_lookup_and_delete(Config) ->
    C = ?config(client, Config),
    timer:sleep(300),

    emqtt:publish(C, <<"retained/api">>, <<"retained">>, [{qos, 0}, {retain, true}]),
    timer:sleep(300),

    API = api_path(["mqtt", "retainer", "message", "retained%2Fapi"]),
    {ok, LookupJson} = request_api(get, API),
    LookupResult = decode_json(LookupJson),

    ?assertMatch(
        #{
            msgid := _,
            topic := _,
            qos := _,
            payload := _,
            publish_at := _,
            from_clientid := _,
            from_username := _
        },
        LookupResult
    ),

    {ok, []} = request_api(delete, API),

    {error, {"HTTP/1.1", 404, "Not Found"}} = request_api(get, API),
    {error, {"HTTP/1.1", 404, "Not Found"}} = request_api(delete, API).

t_change_storage_type(_Config) ->
    Path = api_path(["mqtt", "retainer"]),
    {ok, ConfJson} = request_api(get, Path),
    RawConf = emqx_utils_json:decode(ConfJson),
    %% pre-conditions
    ?assertMatch(
        #{
            <<"backend">> := #{
                <<"type">> := <<"built_in_database">>,
                <<"storage_type">> := <<"ram">>
            }
        },
        RawConf
    ),
    ?assertEqual(ram_copies, mnesia:table_info(?TAB_INDEX_META, storage_type)),
    ?assertEqual(ram_copies, mnesia:table_info(?TAB_MESSAGE, storage_type)),
    ?assertEqual(ram_copies, mnesia:table_info(?TAB_INDEX, storage_type)),
    %% insert some retained messages
    {ok, C0} = emqtt:start_link([{clean_start, true}, {proto_ver, v5}]),
    {ok, _} = emqtt:connect(C0),
    ok = snabbkaffe:start_trace(),
    Topic = <<"retained">>,
    Payload = <<"retained">>,
    {ok, {ok, _}} =
        ?wait_async_action(
            emqtt:publish(C0, Topic, Payload, [{qos, 0}, {retain, true}]),
            #{?snk_kind := message_retained, topic := Topic},
            500
        ),
    emqtt:stop(C0),
    ok = snabbkaffe:stop(),
    {ok, MsgsJson0} = request_api(get, api_path(["mqtt", "retainer", "messages"])),
    #{data := Msgs0, meta := _} = decode_json(MsgsJson0),
    ?assertEqual(1, length(Msgs0)),

    ChangedConf = emqx_utils_maps:deep_merge(
        RawConf,
        #{
            <<"backend">> =>
                #{<<"storage_type">> => <<"disc">>}
        }
    ),
    {ok, UpdateResJson} = request_api(
        put,
        Path,
        [],
        auth_header_(),
        ChangedConf
    ),
    UpdatedRawConf = emqx_utils_json:decode(UpdateResJson),
    ?assertMatch(
        #{
            <<"backend">> := #{
                <<"type">> := <<"built_in_database">>,
                <<"storage_type">> := <<"disc">>
            }
        },
        UpdatedRawConf
    ),
    ?assertEqual(disc_copies, mnesia:table_info(?TAB_INDEX_META, storage_type)),
    ?assertEqual(disc_copies, mnesia:table_info(?TAB_MESSAGE, storage_type)),
    ?assertEqual(disc_copies, mnesia:table_info(?TAB_INDEX, storage_type)),
    %% keep retained messages
    {ok, MsgsJson1} = request_api(get, api_path(["mqtt", "retainer", "messages"])),
    #{data := Msgs1, meta := _} = decode_json(MsgsJson1),
    ?assertEqual(1, length(Msgs1)),
    {ok, C1} = emqtt:start_link([{clean_start, true}, {proto_ver, v5}]),
    {ok, _} = emqtt:connect(C1),
    {ok, _, _} = emqtt:subscribe(C1, Topic),

    receive
        {publish, #{topic := T, payload := P, retain := R}} ->
            ?assertEqual(Payload, P),
            ?assertEqual(Topic, T),
            ?assert(R),
            ok
    after 500 ->
        emqtt:stop(C1),
        ct:fail("should have preserved retained messages")
    end,
    emqtt:stop(C1),

    ok.

t_match_and_clean(Config) ->
    C = ?config(client, Config),
    timer:sleep(300),

    _ = [
        emqtt:publish(C, <<P/binary, "/", S/binary>>, <<"retained">>, [{qos, 0}, {retain, true}])
     || P <- [<<"t">>, <<"f">>], S <- [<<"1">>, <<"2">>, <<"3">>]
    ],

    timer:sleep(1000),

    API = api_path(["mqtt", "retainer", "messages"]),
    {ok, LookupJson} = request_api(get, API, "topic=t/%2B", auth_header_()),
    LookupResult = decode_json(LookupJson),

    Expected = lists:usort([<<"t/1">>, <<"t/2">>, <<"t/3">>]),
    ?assertMatch(
        Expected,
        lists:usort([Topic || #{topic := Topic} <- maps:get(data, LookupResult)])
    ),

    CleanAPI = api_path(["mqtt", "retainer", "messages"]),
    {ok, []} = request_api(delete, CleanAPI),

    {ok, LookupJson2} = request_api(get, API),
    ?assertMatch(#{data := []}, decode_json(LookupJson2)).

%% Checks that we can see `$SYS' messages in the API.
%% https://emqx.atlassian.net/browse/EMQX-13399
t_retained_sys_messages(_Config) ->
    Msg0 = emqx_message:make(emqx_sys, <<"$SYS/brokers">>, atom_to_binary(node())),
    Msg = emqx_message:set_flags(#{sys => true, retain => true}, Msg0),
    _ = emqx:publish(Msg),
    API = api_path(["mqtt", "retainer", "messages"]),
    {ok, LookupJson} = request_api(get, API, "", auth_header_()),
    ?assertMatch(
        #{
            data := [_ | _],
            meta := #{count := N}
        } when N > 0,
        decode_json(LookupJson)
    ),
    ok.

-doc """
Namespaced users (admin or viewer) must not be able to reach the retained
message endpoints, because the retained store is global and exposes MQTT
payloads from other namespaces. RBAC owns this whole-endpoint restriction,
so all methods on those paths return `403` -- including the `DELETE`
variants that would let a namespaced caller wipe other-namespace retained
messages.
""".
t_namespaced_user_forbidden(_Config) ->
    %% No slash in the topic so we don't have to URL-encode it just to
    %% exercise the RBAC gate; it fires before any topic parsing happens.
    Topic = <<"sometopic">>,
    lists:foreach(
        fun(AuthHeader) ->
            ?assertMatch({403, _}, retainer_messages_get(AuthHeader)),
            ?assertMatch({403, _}, retainer_messages_delete(AuthHeader)),
            ?assertMatch({403, _}, retainer_message_get(Topic, AuthHeader)),
            ?assertMatch({403, _}, retainer_message_delete(Topic, AuthHeader))
        end,
        [namespaced_admin_headers(), namespaced_viewer_headers()]
    ),
    ok.

%%--------------------------------------------------------------------
%% Internal funcs
%%--------------------------------------------------------------------

%% Call `Fun' with the authorization header of an API key or of a Dashboard
%% login user that has the given role and scope list.
with_scoped_caller(api_key, Role, Scopes, Fun) ->
    Name = <<"retainer_scopes_key">>,
    {ok, Key} = emqx_mgmt_auth:create(Name, true, infinity, <<>>, Role, Scopes),
    try
        Fun(emqx_common_test_http:auth_header(Key))
    after
        {ok, _} = emqx_mgmt_auth:delete(Name)
    end;
with_scoped_caller(login_user, Role, Scopes, Fun) ->
    Username = <<"retainer_scopes_user">>,
    Password = <<"SuperP@ss!1">>,
    {ok, _} = emqx_dashboard_admin:add_user(Username, Password, Role, <<>>),
    try
        {ok, ok} =
            case Scopes of
                undefined -> emqx_dashboard_admin:clear_user_scopes(Username);
                _ -> emqx_dashboard_admin:set_user_scopes(Username, Scopes)
            end,
        {ok, #{token := Token}} = emqx_dashboard_admin:sign_token(Username, Password),
        Fun({"Authorization", "Bearer " ++ binary_to_list(Token)})
    after
        {ok, _} = emqx_dashboard_admin:remove_user(Username)
    end.

namespaced_admin_headers() ->
    emqx_bridge_v2_testlib:create_namespaced_admin_headers(#{}).

namespaced_viewer_headers() ->
    emqx_bridge_v2_testlib:create_namespaced_admin_headers(#{
        params => #{
            <<"username">> => <<"nsviewer">>,
            <<"role">> => <<"ns:ns1::viewer">>
        }
    }).

retainer_messages_get(AuthHeader) ->
    emqx_mgmt_api_test_util:simple_request(#{
        method => get,
        url => emqx_mgmt_api_test_util:api_path(["mqtt", "retainer", "messages"]),
        auth_header => AuthHeader
    }).

retainer_messages_delete(AuthHeader) ->
    emqx_mgmt_api_test_util:simple_request(#{
        method => delete,
        url => emqx_mgmt_api_test_util:api_path(["mqtt", "retainer", "messages"]),
        auth_header => AuthHeader
    }).

retainer_message_get(Topic, AuthHeader) ->
    emqx_mgmt_api_test_util:simple_request(#{
        method => get,
        url => emqx_mgmt_api_test_util:api_path(["mqtt", "retainer", "message", Topic]),
        auth_header => AuthHeader
    }).

retainer_message_delete(Topic, AuthHeader) ->
    emqx_mgmt_api_test_util:simple_request(#{
        method => delete,
        url => emqx_mgmt_api_test_util:api_path(["mqtt", "retainer", "message", Topic]),
        auth_header => AuthHeader
    }).

decode_json(Data) ->
    BinJson = emqx_utils_json:decode(Data),
    emqx_utils_maps:unsafe_atom_key_map(BinJson).

raw_systopic_conf() ->
    #{
        <<"sys_event_messages">> =>
            #{
                <<"client_connected">> => false,
                <<"client_disconnected">> => false,
                <<"client_subscribed">> => false,
                <<"client_unsubscribed">> => false
            },
        <<"sys_heartbeat_interval">> => <<"1440m">>,
        <<"sys_msg_interval">> => <<"1440m">>
    }.
