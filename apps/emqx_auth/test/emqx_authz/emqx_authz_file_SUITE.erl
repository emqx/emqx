%%--------------------------------------------------------------------
%% Copyright (c) 2020-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_authz_file_SUITE).

-compile(nowarn_export_all).
-compile(export_all).
-compile(nowarn_update_literal).

-include_lib("emqx_auth/include/emqx_authz.hrl").
-include_lib("emqx/include/emqx_mqtt.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").

-define(RAW_SOURCE, #{
    <<"type">> => <<"file">>,
    <<"enable">> => true,
    <<"rules">> =>
        <<
            "{allow,{username,\"^dashboard?\"},subscribe,[\"$SYS/#\"]}."
            "\n{allow,{ipaddr,\"127.0.0.1\"},all,[\"$SYS/#\",\"#\"]}."
        >>
}).

all() ->
    [{group, hardened}, {group, legacy}].

groups() ->
    All = emqx_common_test_helpers:all(?MODULE),
    [{hardened, All}, {legacy, All}].

init_per_group(Group, Config) ->
    emqx_common_test_helpers:set_security_profile(atom_to_list(Group)),
    [{security_profile, Group} | Config].

end_per_group(_Group, _Config) ->
    emqx_common_test_helpers:clear_security_profile().

init_per_testcase(TestCase, Config) ->
    WorkDirScope =
        atom_to_list(?config(security_profile, Config)) ++ "__" ++ atom_to_list(TestCase),
    Apps = emqx_cth_suite:start(
        [
            emqx,
            {emqx_conf, "authorization.no_match = deny, authorization.cache.enable = false"},
            emqx_auth
        ],
        #{work_dir => filename:join(?config(priv_dir, Config), WorkDirScope)}
    ),
    [{tc_apps, Apps} | Config].

end_per_testcase(_TestCase, Config) ->
    emqx_common_test_helpers:clear_security_profile(),
    emqx_cth_suite:stop(?config(tc_apps, Config)).

%%------------------------------------------------------------------------------
%% Testcases
%%------------------------------------------------------------------------------

t_ok(_Config) ->
    ClientInfo = emqx_authz_test_lib:base_client_info(),
    AuthzContext = emqx_authz_context:make(ClientInfo),

    ok = setup_config(?RAW_SOURCE#{
        <<"rules">> => <<"{allow, {user, \"username\"}, publish, [\"t\"]}.">>
    }),

    ?assertEqual(
        allow,
        emqx_access_control:authorize(AuthzContext, ?AUTHZ_PUBLISH, <<"t">>)
    ),

    ?assertEqual(
        deny,
        emqx_access_control:authorize(
            AuthzContext, ?AUTHZ_SUBSCRIBE, <<"t">>
        )
    ).

t_client_attrs(_Config) ->
    ClientInfo0 = emqx_authz_test_lib:base_client_info(),
    ClientInfo = ClientInfo0#{client_attrs => #{<<"device_id">> => <<"id1">>}},
    AuthzContext = emqx_authz_context:make(ClientInfo),

    ok = setup_config(?RAW_SOURCE#{
        <<"rules">> => <<"{allow, all, all, [\"t/${client_attrs.device_id}/#\"]}.">>
    }),

    ?assertEqual(
        allow,
        emqx_access_control:authorize(
            AuthzContext, ?AUTHZ_PUBLISH, <<"t/id1/1">>
        )
    ),

    ?assertEqual(
        allow,
        emqx_access_control:authorize(
            AuthzContext, ?AUTHZ_SUBSCRIBE, <<"t/id1/#">>
        )
    ),

    ?assertEqual(
        deny,
        emqx_access_control:authorize(
            AuthzContext, ?AUTHZ_SUBSCRIBE, <<"t/id2/#">>
        )
    ),
    ok.

t_zone_as_who_condition(_Config) ->
    ClientInfo0 = emqx_authz_test_lib:base_client_info(),
    ClientInfo = ClientInfo0#{zone => zone1},
    AuthzContext = emqx_authz_context:make(ClientInfo),

    ok = setup_config(?RAW_SOURCE#{
        <<"rules">> => <<"{allow, {zone, zone1}, all, [\"t/1/#\"]}.">>
    }),

    ?assertEqual(
        allow,
        emqx_access_control:authorize(
            AuthzContext, ?AUTHZ_PUBLISH, <<"t/1">>
        )
    ),

    ?assertEqual(
        allow,
        emqx_access_control:authorize(
            AuthzContext, ?AUTHZ_SUBSCRIBE, <<"t/1/#">>
        )
    ),

    ?assertEqual(
        deny,
        emqx_access_control:authorize(
            emqx_authz_context:make(ClientInfo#{zone => ''}), ?AUTHZ_SUBSCRIBE, <<"t/1/#">>
        )
    ),

    ?assertEqual(
        deny,
        emqx_access_control:authorize(
            AuthzContext, ?AUTHZ_SUBSCRIBE, <<"t/#">>
        )
    ),
    ok.

t_zone_as_who_condition_re(_Config) ->
    ClientInfo0 = emqx_authz_test_lib:base_client_info(),
    ClientInfo = ClientInfo0#{zone => zone1},
    AuthzContext = emqx_authz_context:make(ClientInfo),

    ok = setup_config(?RAW_SOURCE#{
        <<"rules">> => <<"{allow, {zone, {re, \"^zone1$\"}}, all, [\"t/1/#\"]}.">>
    }),

    ?assertEqual(
        allow,
        emqx_access_control:authorize(
            AuthzContext, ?AUTHZ_PUBLISH, <<"t/1">>
        )
    ),

    ?assertEqual(
        allow,
        emqx_access_control:authorize(
            AuthzContext, ?AUTHZ_SUBSCRIBE, <<"t/1/#">>
        )
    ),

    ?assertEqual(
        deny,
        emqx_access_control:authorize(
            emqx_authz_context:make(ClientInfo#{zone => zone2}), ?AUTHZ_SUBSCRIBE, <<"t/1/#">>
        )
    ),

    ?assertEqual(
        deny,
        emqx_access_control:authorize(
            AuthzContext, ?AUTHZ_SUBSCRIBE, <<"t/#">>
        )
    ),
    ok.

t_listener(_Config) ->
    ClientInfo0 = emqx_authz_test_lib:base_client_info(),
    ClientInfo = ClientInfo0#{listener => 'tcp:a'},
    AuthzContext = emqx_authz_context:make(ClientInfo),

    ok = setup_config(?RAW_SOURCE#{
        <<"rules">> => <<"{allow, {listener, \"tcp:a\"}, all, [\"t/1/#\"]}.">>
    }),

    ?assertEqual(
        allow,
        emqx_access_control:authorize(
            AuthzContext, ?AUTHZ_PUBLISH, <<"t/1">>
        )
    ),

    ?assertEqual(
        allow,
        emqx_access_control:authorize(
            AuthzContext, ?AUTHZ_SUBSCRIBE, <<"t/1/#">>
        )
    ),

    ?assertEqual(
        deny,
        emqx_access_control:authorize(
            emqx_authz_context:make(ClientInfo#{listener => 'ssl:a'}),
            ?AUTHZ_SUBSCRIBE,
            <<"t/1/#">>
        )
    ),

    ?assertEqual(
        deny,
        emqx_access_control:authorize(
            AuthzContext, ?AUTHZ_SUBSCRIBE, <<"t/#">>
        )
    ),
    ok.

t_listener_re(_Config) ->
    ClientInfo0 = emqx_authz_test_lib:base_client_info(),
    ClientInfo = ClientInfo0#{listener => 'tcp:a'},
    AuthzContext = emqx_authz_context:make(ClientInfo),

    ok = setup_config(?RAW_SOURCE#{
        <<"rules">> => <<"{allow, {listener, {re, \"^tcp:.*\"}}, all, [\"t/1/#\"]}.">>
    }),

    ?assertEqual(
        allow,
        emqx_access_control:authorize(
            AuthzContext, ?AUTHZ_PUBLISH, <<"t/1">>
        )
    ),

    ?assertEqual(
        allow,
        emqx_access_control:authorize(
            AuthzContext, ?AUTHZ_SUBSCRIBE, <<"t/1/#">>
        )
    ),

    ?assertEqual(
        deny,
        emqx_access_control:authorize(
            emqx_authz_context:make(ClientInfo#{listener => 'ssl:a'}),
            ?AUTHZ_SUBSCRIBE,
            <<"t/1/#">>
        )
    ),

    ?assertEqual(
        deny,
        emqx_access_control:authorize(
            AuthzContext, ?AUTHZ_SUBSCRIBE, <<"t/#">>
        )
    ),
    ok.

t_security_profile(_Config) ->
    ClientInfo = emqx_authz_test_lib:base_client_info(),

    ok = setup_config(?RAW_SOURCE#{
        <<"rules">> => <<"{allow, {security_profile, legacy}, all, [\"t/#\"]}.">>
    }),

    emqx_common_test_helpers:with_security_profile("legacy", fun() ->
        ?assertEqual(
            allow,
            emqx_access_control:authorize(
                emqx_authz_context:make(ClientInfo), ?AUTHZ_PUBLISH, <<"t/1">>
            )
        )
    end),

    emqx_common_test_helpers:with_security_profile("hardened", fun() ->
        ?assertEqual(
            deny,
            emqx_access_control:authorize(
                emqx_authz_context:make(ClientInfo), ?AUTHZ_PUBLISH, <<"t/1">>
            )
        )
    end).

t_cert_common_name(_Config) ->
    ClientInfo0 = emqx_authz_test_lib:base_client_info(),
    ClientInfo = ClientInfo0#{cn => <<"mycn">>},
    AuthzContext = emqx_authz_context:make(ClientInfo),
    ok = setup_config(?RAW_SOURCE#{
        <<"rules">> => <<"{allow, all, all, [\"t/${cert_common_name}/#\"]}.">>
    }),

    ?assertEqual(
        allow,
        emqx_access_control:authorize(
            AuthzContext, ?AUTHZ_PUBLISH, <<"t/mycn/1">>
        )
    ),

    ?assertEqual(
        allow,
        emqx_access_control:authorize(
            AuthzContext, ?AUTHZ_SUBSCRIBE, <<"t/mycn/#">>
        )
    ),

    ?assertEqual(
        deny,
        emqx_access_control:authorize(
            AuthzContext, ?AUTHZ_SUBSCRIBE, <<"t/othercn/1">>
        )
    ),
    ok.

t_zone_in_topic_template(_Config) ->
    ClientInfo0 = emqx_authz_test_lib:base_client_info(),
    ClientInfo = ClientInfo0#{zone => <<"zone1">>},
    AuthzContext = emqx_authz_context:make(ClientInfo),
    ok = setup_config(?RAW_SOURCE#{
        <<"rules">> => <<"{allow, all, all, [\"t/${zone}/#\"]}.">>
    }),

    ?assertEqual(
        allow,
        emqx_access_control:authorize(
            AuthzContext, ?AUTHZ_PUBLISH, <<"t/zone1/1">>
        )
    ),

    ?assertEqual(
        allow,
        emqx_access_control:authorize(
            AuthzContext, ?AUTHZ_SUBSCRIBE, <<"t/zone1/#">>
        )
    ),

    ?assertEqual(
        deny,
        emqx_access_control:authorize(
            emqx_authz_context:make(ClientInfo#{zone => other}),
            ?AUTHZ_SUBSCRIBE,
            <<"t/zone1/1">>
        )
    ),

    ?assertEqual(
        deny,
        emqx_access_control:authorize(
            AuthzContext, ?AUTHZ_SUBSCRIBE, <<"t/otherzone/1">>
        )
    ),
    ok.

t_authz_context_variables(_Config) ->
    ClientInfo0 = emqx_authz_test_lib:base_client_info(),
    ClientInfo = ClientInfo0#{
        cn => <<"mycn">>,
        zone => zone1,
        client_attrs => #{<<"device_id">> => <<"id1">>}
    },
    ok = setup_config(?RAW_SOURCE#{
        <<"rules">> =>
            <<
                "{allow, all, all, "
                "[\"${username}/${clientid}/${cert_common_name}/${zone}/"
                "${client_attrs.device_id}/#\"]}."
            >>
    }),
    ?assertEqual(
        allow,
        emqx_access_control:authorize(
            emqx_authz_context:make(ClientInfo),
            ?AUTHZ_PUBLISH,
            <<"username/clientid/mycn/zone1/id1/topic">>
        )
    ).

t_extended_actions(_Config) ->
    ClientInfo = emqx_authz_test_lib:base_client_info(),
    AuthzContext = emqx_authz_context:make(ClientInfo),

    ok = setup_config(?RAW_SOURCE#{
        <<"rules">> =>
            <<"{allow, {user, \"username\"}, {publish, [{qos, 1}, {retain, false}]}, [\"t\"]}.">>
    }),

    ?assertEqual(
        allow,
        emqx_access_control:authorize(
            AuthzContext, ?AUTHZ_PUBLISH(1, false), <<"t">>
        )
    ),

    ?assertEqual(
        deny,
        emqx_access_control:authorize(
            AuthzContext, ?AUTHZ_PUBLISH(0, false), <<"t">>
        )
    ),

    ?assertEqual(
        deny,
        emqx_access_control:authorize(
            AuthzContext, ?AUTHZ_SUBSCRIBE, <<"t">>
        )
    ).

t_superuser(_Config) ->
    ClientInfo =
        emqx_authz_test_lib:client_info(#{is_superuser => true}),
    AuthzContext = emqx_authz_context:make(ClientInfo),

    %% no rules apply to superuser
    ok = setup_config(?RAW_SOURCE#{
        <<"rules">> => <<"{deny, {user, \"username\"}, publish, [\"t\"]}.">>
    }),

    ?assertEqual(
        allow,
        emqx_access_control:authorize(AuthzContext, ?AUTHZ_PUBLISH, <<"t">>)
    ),

    ?assertEqual(
        allow,
        emqx_access_control:authorize(
            AuthzContext, ?AUTHZ_SUBSCRIBE, <<"t">>
        )
    ).

-doc """
An allow rule grants a SUBSCRIBE only for a topic filter that is a subset of the rule filter.
A deny rule refuses a topic filter that has a topic in common with its filter, also when a
later allow rule covers the topic filter.
""".
t_subscribe_subset(_Config) ->
    ok = setup_config(?RAW_SOURCE#{
        <<"rules">> =>
            <<
                "{deny, all, subscribe, [\"d/+\"]}.\n"
                "{allow, all, subscribe, [\"public/+\", \"d/#\"]}."
            >>
    }),
    {ok, C} = emqtt:start_link([{proto_ver, v5}]),
    {ok, _} = emqtt:connect(C),
    try
        lists:foreach(
            fun({Expected, Topic}) ->
                ?assertMatch(
                    {ok, _, [Expected]}, emqtt:subscribe(C, Topic, 0), #{topic => Topic}
                )
            end,
            [
                {?RC_NOT_AUTHORIZED, <<"public/#">>},
                {?RC_NOT_AUTHORIZED, <<"#">>},
                {?RC_NOT_AUTHORIZED, <<"$share/g/public/#">>},
                {?RC_GRANTED_QOS_0, <<"public/a">>},
                {?RC_GRANTED_QOS_0, <<"public/+">>},
                {?RC_GRANTED_QOS_0, <<"$share/g/public/+">>},
                {?RC_NOT_AUTHORIZED, <<"d/#">>},
                {?RC_NOT_AUTHORIZED, <<"d/a">>},
                {?RC_NOT_AUTHORIZED, <<"d/+/#">>},
                {?RC_NOT_AUTHORIZED, <<"$share/g/d/+/#">>},
                {?RC_GRANTED_QOS_0, <<"d/a/b">>},
                {?RC_GRANTED_QOS_0, <<"d/+/b">>}
            ]
        )
    after
        ok = emqtt:disconnect(C)
    end.

t_invalid_file(_Config) ->
    ?assertMatch(
        {error,
            {pre_config_update, emqx_authz,
                {bad_acl_file_content, {1, erl_parse, ["syntax error before: ", "term"]}}}},
        emqx_authz:update(?CMD_REPLACE, [?RAW_SOURCE#{<<"rules">> => <<"{{invalid term">>}])
    ).

t_update(_Config) ->
    ok = setup_config(?RAW_SOURCE#{
        <<"rules">> => <<"{allow, {user, \"username\"}, publish, [\"t\"]}.">>
    }),

    ?assertMatch(
        {error, _},
        emqx_authz:update(
            {?CMD_REPLACE, file},
            ?RAW_SOURCE#{<<"rules">> => <<"{{invalid term">>}
        )
    ),

    ?assertMatch(
        {ok, _},
        emqx_authz:update(
            {?CMD_REPLACE, file}, ?RAW_SOURCE
        )
    ).

%%------------------------------------------------------------------------------
%% Helpers
%%------------------------------------------------------------------------------

setup_config(SpecialParams) ->
    emqx_authz_test_lib:setup_config(
        ?RAW_SOURCE,
        SpecialParams
    ).

stop_apps(Apps) ->
    lists:foreach(fun application:stop/1, Apps).
