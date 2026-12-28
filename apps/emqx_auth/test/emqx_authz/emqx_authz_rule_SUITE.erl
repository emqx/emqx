%%--------------------------------------------------------------------
%% Copyright (c) 2020-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_authz_rule_SUITE).

-compile(nowarn_export_all).
-compile(export_all).

-include_lib("proper/include/proper.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("emqx/include/emqx_placeholder.hrl").
-include_lib("emqx/include/emqx_mqtt.hrl").

-define(CLIENT_INFO_BASE, #{
    clientid => <<"test">>,
    username => <<"test">>,
    peerhost => {127, 0, 0, 1},
    zone => default,
    listener => 'tcp:default'
}).

-define(PROFILE_ENV_VAR, "EMQX_SECURITY_PROFILE").
-define(SUB, #{action_type => subscribe, qos => 0}).

all() ->
    emqx_common_test_helpers:all(?MODULE).

init_per_suite(Config) ->
    Apps = emqx_cth_suite:start(
        [
            {emqx_conf, #{
                config => #{
                    authorization =>
                        #{
                            cache => #{enable => false},
                            no_match => deny,
                            sources => []
                        }
                }
            }},
            emqx_auth,
            emqx_management,
            emqx_mgmt_api_test_util:emqx_dashboard()
        ],
        #{work_dir => emqx_cth_suite:work_dir(Config)}
    ),
    [{apps, Apps} | Config].

end_per_suite(Config) ->
    Apps = ?config(apps, Config),
    emqx_cth_suite:stop(Apps),
    ok.

init_per_testcase(_TestCase, Config) ->
    Config.
end_per_testcase(_TestCase, _Config) ->
    ok.

t_compile(_) ->
    % NOTE
    % Some of the following testcase are relying on the internal representation of
    % `emqx_template:t()`. If the internal representation is changed, these testcases
    % may fail.
    ?assertEqual({deny, all, all, ['ALL_TOPICS']}, emqx_authz_rule:compile({deny, all})),
    ?assertEqual({deny, all, all, ['ALL_TOPICS']}, emqx_authz_rule:compile({deny, all, all, all})),
    ?assertEqual(
        {deny, all, subscribe, ['ALL_TOPICS']}, emqx_authz_rule:compile({deny, all, subscribe, all})
    ),

    ?assertEqual(
        {allow, {ipaddr, {{127, 0, 0, 1}, {127, 0, 0, 1}, 32}}, all, [{eq, <<"#">>}, {eq, <<"+">>}]},
        emqx_authz_rule:compile({allow, {ipaddr, "127.0.0.1"}, all, [{eq, "#"}, {eq, "+"}]})
    ),

    %% A filter with a wildcard is split, a filter without one becomes a topic name.
    ?assertEqual(
        {allow, all, all, [
            [<<"a">>, '+', <<"b">>], [<<"a">>, '#'], {topic, <<"a/b">>}, {eq, <<"a/#">>}
        ]},
        emqx_authz_rule:compile({allow, all, all, ["a/+/b", "a/#", "a/b", {eq, "a/#"}]})
    ),

    ?assertMatch(
        {allow,
            {ipaddrs, [
                {{127, 0, 0, 1}, {127, 0, 0, 1}, 32},
                {{192, 168, 1, 0}, {192, 168, 1, 255}, 24}
            ]},
            subscribe, [{pattern, [{var, "clientid", [_]}]}]},
        emqx_authz_rule:compile(
            {allow, {ipaddrs, ["127.0.0.1", "192.168.1.0/24"]}, subscribe, [?PH_S_CLIENTID]}
        )
    ),

    ?assertEqual(
        {allow, {'and', [{clientid, {eq, <<"test">>}}, {username, {eq, <<"test">>}}]}, publish, [
            {topic, <<"topic/test">>}
        ]},
        emqx_authz_rule:compile(
            {allow, {'and', [{client, "test"}, {user, "test"}]}, publish, ["topic/test"]}
        )
    ),

    ?assertMatch(
        {allow,
            {'or', [
                {username, {re_pattern, _, _, _, _}},
                {clientid, {re_pattern, _, _, _, _}}
            ]},
            publish, [
                {pattern, [{var, "username", [_]}]}, {pattern, [{var, "clientid", [_]}]}
            ]},
        emqx_authz_rule:compile(
            {allow,
                {'or', [
                    {username, {re, "^test"}},
                    {clientid, {re, "test?"}}
                ]},
                publish, [?PH_S_USERNAME, ?PH_S_CLIENTID]}
        )
    ),

    ?assertMatch(
        {allow, {username, {eq, <<"test">>}}, publish, [
            {pattern, [<<"t/foo">>, {var, "username", [_]}, <<"boo">>]}
        ]},
        emqx_authz_rule:compile({allow, {username, "test"}, publish, ["t/foo${username}boo"]})
    ),

    ?assertEqual(
        {allow, {username, {eq, <<"test">>}},
            #{action_type => publish, qos => [0, 1, 2], retain => all}, [{topic, <<"topic/test">>}]},
        emqx_authz_rule:compile(
            {allow, {username, "test"}, {publish, [{retain, all}]}, ["topic/test"]}
        )
    ),

    ?assertEqual(
        {allow, {username, {eq, <<"test">>}}, #{action_type => publish, qos => [1], retain => true},
            [
                {topic, <<"topic/test">>}
            ]},
        emqx_authz_rule:compile(
            {allow, {username, "test"}, {publish, [{qos, 1}, {retain, true}]}, ["topic/test"]}
        )
    ),

    ?assertEqual(
        {allow, {username, {eq, <<"test">>}}, #{action_type => subscribe, qos => [1, 2]}, [
            {topic, <<"topic/test">>}
        ]},
        emqx_authz_rule:compile(
            {allow, {username, "test"}, {subscribe, [{qos, 1}, {qos, 2}]}, ["topic/test"]}
        )
    ),

    ?assertEqual(
        {allow, {username, {eq, <<"test">>}}, #{action_type => subscribe, qos => [1]}, [
            {topic, <<"topic/test">>}
        ]},
        emqx_authz_rule:compile(
            {allow, {username, "test"}, {subscribe, [{qos, 1}]}, ["topic/test"]}
        )
    ),

    ?assertEqual(
        {allow, {username, {eq, <<"test">>}}, #{action_type => all, qos => [2], retain => true}, [
            {topic, <<"topic/test">>}
        ]},
        emqx_authz_rule:compile(
            {allow, {username, "test"}, {all, [{qos, 2}, {retain, true}]}, ["topic/test"]}
        )
    ),

    ?assertEqual(
        {allow, {client_attr, <<"a1">>, {eq, <<"v1">>}}, all, [{topic, <<"topic/test">>}]},
        emqx_authz_rule:compile(
            {allow, {client_attr, "a1", "v1"}, all, ["topic/test"]}
        )
    ),

    ?assertMatch(
        {allow, {client_attr, <<"a2">>, {re_pattern, _, _, _, _}}, all, [{topic, <<"topic/test">>}]},
        emqx_authz_rule:compile(
            {allow, {client_attr, "a2", {re, "v2.*"}}, all, ["topic/test"]}
        )
    ),

    ?assertMatch(
        {allow, {client_attr, <<"a2">>, {re_pattern, _, _, _, _}}, all, ['ALL_TOPICS']},
        emqx_authz_rule:compile(
            {allow, {client_attr, "a2", {re, "v2.*"}}, all, all}
        )
    ),

    ?assertEqual(
        {allow, {security_profile, legacy}, all, ['ALL_TOPICS']},
        emqx_authz_rule:compile({allow, {security_profile, legacy}})
    ),

    ?assertEqual(
        {allow, {security_profile, hardened}, all, ['ALL_TOPICS']},
        emqx_authz_rule:compile({allow, {security_profile, hardened}, all, all})
    ),
    ok.

t_match(_) ->
    ?assertEqual(
        {matched, deny},
        emqx_authz_rule:match(
            client_info(),
            #{action_type => subscribe, qos => 0},
            <<"#">>,
            emqx_authz_rule:compile({deny, all})
        )
    ),

    ?assertEqual(
        {matched, deny},
        emqx_authz_rule:match(
            client_info(#{peerhost => {192, 168, 1, 10}}),
            #{action_type => subscribe, qos => 0},
            <<"+">>,
            emqx_authz_rule:compile({deny, all})
        )
    ),

    ?assertEqual(
        {matched, deny},
        emqx_authz_rule:match(
            client_info(#{username => <<"fake">>}),
            #{action_type => subscribe, qos => 0},
            <<"topic/test">>,
            emqx_authz_rule:compile({deny, all})
        )
    ),

    ?assertEqual(
        {matched, allow},
        emqx_authz_rule:match(
            client_info(),
            #{action_type => subscribe, qos => 0},
            <<"#">>,
            emqx_authz_rule:compile({allow, {ipaddr, "127.0.0.1"}, all, [{eq, "#"}, {eq, "+"}]})
        )
    ),

    ?assertEqual(
        nomatch,
        emqx_authz_rule:match(
            client_info(),
            #{action_type => subscribe, qos => 0},
            <<"topic/test">>,
            emqx_authz_rule:compile({allow, {ipaddr, "127.0.0.1"}, all, [{eq, "#"}, {eq, "+"}]})
        )
    ),

    ?assertEqual(
        nomatch,
        emqx_authz_rule:match(
            client_info(#{peerhost => {192, 168, 1, 10}}),
            #{action_type => subscribe, qos => 0},
            <<"#">>,
            emqx_authz_rule:compile({allow, {ipaddr, "127.0.0.1"}, all, [{eq, "#"}, {eq, "+"}]})
        )
    ),

    ?assertEqual(
        {matched, allow},
        emqx_authz_rule:match(
            client_info(),
            #{action_type => subscribe, qos => 0},
            <<"test">>,
            emqx_authz_rule:compile(
                {allow, {ipaddrs, ["127.0.0.1", "192.168.1.0/24"]}, subscribe, [?PH_S_CLIENTID]}
            )
        )
    ),

    ?assertEqual(
        {matched, allow},
        emqx_authz_rule:match(
            client_info(#{peerhost => {192, 168, 1, 10}}),
            #{action_type => subscribe, qos => 0},
            <<"test">>,
            emqx_authz_rule:compile(
                {allow, {ipaddrs, ["127.0.0.1", "192.168.1.0/24"]}, subscribe, [?PH_S_CLIENTID]}
            )
        )
    ),

    ?assertEqual(
        nomatch,
        emqx_authz_rule:match(
            client_info(#{peerhost => {192, 168, 1, 10}}),
            #{action_type => subscribe, qos => 0},
            <<"topic/test">>,
            emqx_authz_rule:compile(
                {allow, {ipaddrs, ["127.0.0.1", "192.168.1.0/24"]}, subscribe, [?PH_S_CLIENTID]}
            )
        )
    ),

    ?assertEqual(
        {matched, allow},
        emqx_authz_rule:match(
            client_info(),
            #{action_type => publish, qos => 0, retain => false},
            <<"topic/test">>,
            emqx_authz_rule:compile(
                {allow, {'and', [{client, "test"}, {user, "test"}]}, publish, ["topic/test"]}
            )
        )
    ),

    ?assertEqual(
        {matched, allow},
        emqx_authz_rule:match(
            client_info(#{peerhost => {192, 168, 1, 10}}),
            #{action_type => publish, qos => 0, retain => false},
            <<"topic/test">>,
            emqx_authz_rule:compile(
                {allow, {'and', [{client, "test"}, {user, "test"}]}, publish, ["topic/test"]}
            )
        )
    ),

    ?assertEqual(
        nomatch,
        emqx_authz_rule:match(
            client_info(#{username => <<"fake">>}),
            #{action_type => publish, qos => 0, retain => false},
            <<"topic/test">>,
            emqx_authz_rule:compile(
                {allow, {'and', [{client, "test"}, {user, "test"}]}, publish, ["topic/test"]}
            )
        )
    ),

    ?assertEqual(
        nomatch,
        emqx_authz_rule:match(
            client_info(#{clientid => <<"fake">>}),
            #{action_type => publish, qos => 0, retain => false},
            <<"topic/test">>,
            emqx_authz_rule:compile(
                {allow, {'and', [{client, "test"}, {user, "test"}]}, publish, ["topic/test"]}
            )
        )
    ),

    ?assertEqual(
        {matched, allow},
        emqx_authz_rule:match(
            client_info(),
            #{action_type => publish, qos => 0, retain => false},
            <<"test">>,
            emqx_authz_rule:compile(
                {allow,
                    {'or', [
                        {username, {re, "^test"}},
                        {clientid, {re, "test?"}}
                    ]},
                    publish, [?PH_S_USERNAME, ?PH_S_CLIENTID]}
            )
        )
    ),

    ?assertEqual(
        {matched, allow},
        emqx_authz_rule:match(
            client_info(#{peerhost => {192, 168, 1, 10}}),
            #{action_type => publish, qos => 0, retain => false},
            <<"test">>,
            emqx_authz_rule:compile(
                {allow,
                    {'or', [
                        {username, {re, "^test"}},
                        {clientid, {re, "test?"}}
                    ]},
                    publish, [?PH_S_USERNAME, ?PH_S_CLIENTID]}
            )
        )
    ),

    ?assertEqual(
        {matched, allow},
        emqx_authz_rule:match(
            client_info(#{username => <<"fake">>}),
            #{action_type => publish, qos => 0, retain => false},
            <<"test">>,
            emqx_authz_rule:compile(
                {allow,
                    {'or', [
                        {username, {re, "^test"}},
                        {clientid, {re, "test?"}}
                    ]},
                    publish, [?PH_S_USERNAME, ?PH_S_CLIENTID]}
            )
        )
    ),

    ?assertEqual(
        {matched, allow},
        emqx_authz_rule:match(
            client_info(#{username => <<"fake">>}),
            #{action_type => publish, qos => 0, retain => false},
            <<"fake">>,
            emqx_authz_rule:compile(
                {allow,
                    {'or', [
                        {username, {re, "^test"}},
                        {clientid, {re, "test?"}}
                    ]},
                    publish, [?PH_S_USERNAME, ?PH_S_CLIENTID]}
            )
        )
    ),

    ?assertEqual(
        {matched, allow},
        emqx_authz_rule:match(
            client_info(#{clientid => <<"fake">>}),
            #{action_type => publish, qos => 0, retain => false},
            <<"test">>,
            emqx_authz_rule:compile(
                {allow,
                    {'or', [
                        {username, {re, "^test"}},
                        {clientid, {re, "test?"}}
                    ]},
                    publish, [?PH_S_USERNAME, ?PH_S_CLIENTID]}
            )
        )
    ),

    ?assertEqual(
        {matched, allow},
        emqx_authz_rule:match(
            client_info(#{clientid => <<"fake">>}),
            #{action_type => publish, qos => 0, retain => false},
            <<"fake">>,
            emqx_authz_rule:compile(
                {allow,
                    {'or', [
                        {username, {re, "^test"}},
                        {clientid, {re, "test?"}}
                    ]},
                    publish, [?PH_S_USERNAME, ?PH_S_CLIENTID]}
            )
        )
    ),

    ?assertEqual(
        nomatch,
        emqx_authz_rule:match(
            client_info(),
            #{action_type => publish, qos => 0, retain => false},
            <<"t/foo${username}boo">>,
            emqx_authz_rule:compile({allow, {username, "test"}, publish, ["t/foo${username}boo"]})
        )
    ),

    ?assertEqual(
        {matched, allow},
        emqx_authz_rule:match(
            client_info(#{clientid => <<"fake">>}),
            #{action_type => publish, qos => 0, retain => false},
            <<"t/footestboo">>,
            emqx_authz_rule:compile({allow, {username, "test"}, publish, ["t/foo${username}boo"]})
        )
    ),

    ?assertEqual(
        {matched, allow},
        emqx_authz_rule:match(
            client_info(#{clientid => <<"fake">>}),
            #{action_type => publish, qos => 1, retain => false},
            <<"topic/test">>,
            emqx_authz_rule:compile(
                {allow, {username, "test"}, {publish, [{retain, all}]}, ["topic/test"]}
            )
        )
    ),

    ?assertEqual(
        {matched, allow},
        emqx_authz_rule:match(
            client_info(#{clientid => <<"fake">>}),
            #{action_type => publish, qos => 0, retain => true},
            <<"topic/test">>,
            emqx_authz_rule:compile(
                {allow, {username, "test"}, {publish, [{retain, all}]}, ["topic/test"]}
            )
        )
    ),

    ?assertEqual(
        {matched, allow},
        emqx_authz_rule:match(
            client_info(#{clientid => <<"fake">>}),
            #{action_type => publish, qos => 1, retain => true},
            <<"topic/test">>,
            emqx_authz_rule:compile(
                {allow, {username, "test"}, {publish, [{qos, 1}, {retain, true}]}, ["topic/test"]}
            )
        )
    ),

    ?assertEqual(
        nomatch,
        emqx_authz_rule:match(
            client_info(#{clientid => <<"fake">>}),
            #{action_type => publish, qos => 0, retain => true},
            <<"topic/test">>,
            emqx_authz_rule:compile(
                {allow, {username, "test"}, {publish, [{qos, 1}, {retain, true}]}, ["topic/test"]}
            )
        )
    ),

    ?assertEqual(
        nomatch,
        emqx_authz_rule:match(
            client_info(#{clientid => <<"fake">>}),
            #{action_type => publish, qos => 1, retain => false},
            <<"topic/test">>,
            emqx_authz_rule:compile(
                {allow, {username, "test"}, {publish, [{qos, 1}, {retain, true}]}, ["topic/test"]}
            )
        )
    ),

    ?assertEqual(
        {matched, allow},
        emqx_authz_rule:match(
            client_info(#{clientid => <<"fake">>}),
            #{action_type => subscribe, qos => 0},
            <<"topic/test">>,
            emqx_authz_rule:compile(
                {allow, {username, "test"}, {subscribe, []}, ["topic/test"]}
            )
        )
    ),

    ?assertEqual(
        {matched, allow},
        emqx_authz_rule:match(
            client_info(#{clientid => <<"fake">>}),
            #{action_type => subscribe, qos => 2},
            <<"topic/test">>,
            emqx_authz_rule:compile(
                {allow, {username, "test"}, {subscribe, []}, ["topic/test"]}
            )
        )
    ),

    ?assertEqual(
        {matched, allow},
        emqx_authz_rule:match(
            client_info(#{clientid => <<"fake">>}),
            #{action_type => subscribe, qos => 1},
            <<"topic/test">>,
            emqx_authz_rule:compile(
                {allow, {username, "test"}, {subscribe, [{qos, 1}]}, ["topic/test"]}
            )
        )
    ),

    ?assertEqual(
        nomatch,
        emqx_authz_rule:match(
            client_info(#{clientid => <<"fake">>}),
            #{action_type => subscribe, qos => 0},
            <<"topic/test">>,
            emqx_authz_rule:compile(
                {allow, {username, "test"}, {subscribe, [{qos, 1}]}, ["topic/test"]}
            )
        )
    ),

    ?assertEqual(
        {matched, allow},
        emqx_authz_rule:match(
            client_info(#{clientid => <<"fake">>}),
            #{action_type => subscribe, qos => 2},
            <<"topic/test">>,
            emqx_authz_rule:compile(
                {allow, {username, "test"}, {all, [{qos, 2}, {retain, true}]}, ["topic/test"]}
            )
        )
    ),

    ?assertEqual(
        nomatch,
        emqx_authz_rule:match(
            client_info(#{clientid => <<"fake">>}),
            #{action_type => subscribe, qos => 0},
            <<"topic/test">>,
            emqx_authz_rule:compile(
                {allow, {username, "test"}, {all, [{qos, 2}, {retain, true}]}, ["topic/test"]}
            )
        )
    ),

    ?assertEqual(
        nomatch,
        emqx_authz_rule:match(
            client_info(#{clientid => <<"fake">>}),
            #{action_type => publish, qos => 1, retain => true},
            <<"topic/test">>,
            emqx_authz_rule:compile(
                {allow, {username, "test"}, {all, [{qos, 2}, {retain, true}]}, ["topic/test"]}
            )
        )
    ),

    ?assertEqual(
        {matched, allow},
        emqx_authz_rule:match(
            client_info(#{clientid => <<"fake">>}),
            #{action_type => publish, qos => 2, retain => true},
            <<"topic/test">>,
            emqx_authz_rule:compile(
                {allow, {username, "test"}, {all, [{qos, 2}, {retain, true}]}, ["topic/test"]}
            )
        )
    ),

    ?assertEqual(
        {matched, allow},
        emqx_authz_rule:match(
            client_info(#{clientid => <<"fake">>}),
            #{action_type => publish, qos => 2, retain => true},
            <<"topic/test">>,
            emqx_authz_rule:compile({allow, all, publish, ["#"]})
        )
    ),

    ?assertEqual(
        nomatch,
        emqx_authz_rule:match(
            client_info(#{clientid => <<"fake">>}),
            #{action_type => subscribe, qos => 2},
            <<"topic/test">>,
            emqx_authz_rule:compile({allow, all, publish, ["#"]})
        )
    ),

    ?assertEqual(
        nomatch,
        emqx_authz_rule:match(
            client_info(#{username => undefined, peerhost => undefined}),
            #{action_type => subscribe, qos => 2},
            <<"topic/test">>,
            emqx_authz_rule:compile({allow, {username, "user"}, all, ["#"]})
        )
    ),

    ?assertEqual(
        nomatch,
        emqx_authz_rule:match(
            client_info(#{username => undefined, peerhost => undefined}),
            #{action_type => subscribe, qos => 2},
            <<"topic/test">>,
            emqx_authz_rule:compile({allow, {ipaddr, "127.0.0.1"}, all, ["#"]})
        )
    ),

    ?assertEqual(
        nomatch,
        emqx_authz_rule:match(
            client_info(#{username => undefined, peerhost => undefined}),
            #{action_type => subscribe, qos => 2},
            <<"topic/test">>,
            emqx_authz_rule:compile({allow, {ipaddrs, []}, all, ["#"]})
        )
    ),

    ?assertEqual(
        nomatch,
        emqx_authz_rule:match(
            client_info(#{clientid => <<"fake">>}),
            #{action_type => subscribe, qos => 2},
            <<"topic/test">>,
            emqx_authz_rule:compile({allow, {clientid, {re, "^test"}}, all, ["#"]})
        )
    ),

    ?assertEqual(
        {matched, deny},
        emqx_authz_rule:match(
            client_info(),
            #{action_type => subscribe, qos => 0},
            <<"$topic/test">>,
            emqx_authz_rule:compile({deny, all})
        )
    ),
    ok.

t_security_profile_condition(_) ->
    Rule = emqx_authz_rule:compile({allow, {security_profile, legacy}, all, all}),
    emqx_common_test_helpers:with_security_profile("legacy", fun() ->
        ?assertEqual(
            {matched, allow},
            emqx_authz_rule:match(
                client_info(),
                #{action_type => publish, qos => 0, retain => false},
                <<"topic/test">>,
                Rule
            )
        )
    end),
    emqx_common_test_helpers:with_security_profile("hardened", fun() ->
        ?assertEqual(
            nomatch,
            emqx_authz_rule:match(
                client_info(),
                #{action_type => publish, qos => 0, retain => false},
                <<"topic/test">>,
                Rule
            )
        )
    end).

t_topic_template_allow_security_profile(_) ->
    Default = emqx_config:get([authorization, topic_template_allow]),
    AllowAll = #{plus => true, hash => true, slash => true},
    try
        emqx_common_test_helpers:with_security_profile("legacy", fun() ->
            assert_topic_template_injection_result(nomatch)
        end),
        emqx_common_test_helpers:with_security_profile("hardened", fun() ->
            assert_topic_template_injection_result({matched, deny})
        end),
        emqx_config:put([authorization, topic_template_allow], AllowAll),
        emqx_common_test_helpers:with_security_profile("hardened", fun() ->
            assert_topic_template_injection_result({matched, allow})
        end)
    after
        emqx_config:put([authorization, topic_template_allow], Default)
    end.

-doc """
Checks that `ignore_rule_render_failures` decides the result of a topic template
render failure in both security profiles, and that `ignore_backend_failures`
does not affect it.
""".
t_rule_render_failure_setting(_) ->
    Defaults = emqx_config:get([authorization]),
    try
        lists:foreach(
            fun({Profile, Value, BackendValue, Policy}) ->
                emqx_config:put([authorization, ignore_rule_render_failures], Value),
                emqx_config:put([authorization, ignore_backend_failures], BackendValue),
                emqx_common_test_helpers:with_security_profile(Profile, fun() ->
                    ?assertEqual(
                        {Profile, Value, Policy},
                        {Profile, Value, emqx_authz_utils:authz_rule_render_failure_policy()}
                    ),
                    assert_rule_render_failure_result(Policy)
                end)
            end,
            [
                {"legacy", per_security_profile, false, ignore},
                {"hardened", per_security_profile, true, deny},
                {"legacy", true, false, ignore},
                {"hardened", true, false, ignore},
                {"legacy", false, true, deny},
                {"hardened", false, true, deny}
            ]
        )
    after
        emqx_config:put([authorization], Defaults)
    end.

t_invalid_rule(_) ->
    ?assertThrow(
        #{reason := invalid_authorization_permission},
        emqx_authz_rule:compile({allawww, all, all, ["topic/test"]})
    ),

    ?assertThrow(
        #{reason := invalid_authorization_rule},
        emqx_authz_rule:compile(ooops)
    ),

    ?assertThrow(
        #{reason := invalid_authorization_qos},
        emqx_authz_rule:compile({allow, {username, "test"}, {publish, [{qos, 3}]}, ["topic/test"]})
    ),

    ?assertThrow(
        #{reason := invalid_authorization_retain},
        emqx_authz_rule:compile(
            {allow, {username, "test"}, {publish, [{retain, 'FALSE'}]}, ["topic/test"]}
        )
    ),

    ?assertThrow(
        #{reason := invalid_authorization_action},
        emqx_authz_rule:compile({allow, all, unsubscribe, ["topic/test"]})
    ),

    ?assertThrow(
        #{reason := invalid_client_match_condition},
        emqx_authz_rule:compile({allow, who, all, ["topic/test"]})
    ),

    ?assertThrow(
        #{reason := invalid_client_match_condition},
        emqx_authz_rule:compile({allow, {security_profile, unsupported}, all, ["topic/test"]})
    ),

    ?assertThrow(
        #{reason := invalid_re_pattern, type := clientid},
        emqx_authz_rule:compile({allow, {clientid, {re, "["}}, all, ["topic/test"]})
    ),

    ?assertThrow(
        #{reason := invalid_re_pattern, type := username},
        emqx_authz_rule:compile({allow, {username, {re, "["}}, all, ["topic/test"]})
    ),

    ?assertThrow(
        #{reason := invalid_re_pattern, type := zone},
        emqx_authz_rule:compile({allow, {zone, {re, "["}}, all, ["topic/test"]})
    ),

    ?assertThrow(
        #{reason := invalid_re_pattern, type := listener},
        emqx_authz_rule:compile({allow, {listener, {re, "["}}, all, ["topic/test"]})
    ),

    ?assertThrow(
        #{reason := invalid_re_pattern, type := {client_attr, "a"}},
        emqx_authz_rule:compile({allow, {client_attr, "a", {re, "["}}, all, ["topic/test"]})
    ),

    ok.

t_match_client_attr(_) ->
    Topic = <<"test/topic">>,
    RuleFn = fun(AttrName, AttrValue) ->
        emqx_authz_rule:compile(
            {allow, {'and', [{client, "c1"}, {client_attr, AttrName, AttrValue}]}, publish, [Topic]}
        )
    end,
    ClientInfoFn = fun(AttrName, AttrValue) ->
        client_info(#{clientid => <<"c1">>, client_attrs => #{bin(AttrName) => bin(AttrValue)}})
    end,
    Action = #{action_type => publish, qos => 0, retain => false},
    MatchFn = fun(RuleAttrName, RuleAttrValue, AttrName, AttrValue) ->
        ClientInfo = ClientInfoFn(AttrName, AttrValue),
        Rule = RuleFn(RuleAttrName, RuleAttrValue),
        emqx_authz_rule:match(ClientInfo, Action, Topic, Rule)
    end,

    ?assertEqual({matched, allow}, MatchFn("a1", "v1", "a1", "v1")),
    ?assertEqual(nomatch, MatchFn("a1", "v1", "a1", "v2")),
    ?assertEqual(nomatch, MatchFn("a1", "v1", "a2", "v1")),
    ?assertEqual({matched, allow}, MatchFn("a1", {re, "v1"}, "a1", "v1")),
    ?assertEqual({matched, allow}, MatchFn("a1", {re, "^abc.+"}, "a1", "abcd")),
    ?assertEqual(nomatch, MatchFn("a1", {re, "^abc.+"}, "a1", "abc")),
    ?assertEqual(nomatch, MatchFn("a1", {re, "^abc.+"}, "a2", "abcd")),
    ok.

t_matches(_) ->
    ?assertEqual(
        {matched, allow},
        emqx_authz_rule:matches(
            client_info(#{clientid => <<"fake">>}),
            #{action_type => publish, qos => 2, retain => true},
            <<"topic/test">>,
            [
                emqx_authz_rule:compile(
                    {allow, {username, "test"}, {subscribe, [{qos, 1}]}, ["topic/test"]}
                ),
                emqx_authz_rule:compile(
                    {allow, {username, "test"}, {all, [{qos, 2}, {retain, true}]}, ["topic/test"]}
                )
            ]
        )
    ),

    Rule = emqx_authz_rule:compile(
        {allow, {username, "test"}, {all, [{qos, 2}, {retain, true}]}, ["topic/test"]}
    ),

    ?assertEqual(
        nomatch,
        emqx_authz_rule:matches(
            client_info(#{clientid => <<"fake">>}),
            #{action_type => publish, qos => 1, retain => true},
            <<"topic/test">>,
            [Rule, Rule, Rule]
        )
    ).

-doc "Check the word matcher against the same deny rule for literal and wildcard subscriptions.".
t_word_match_subscription(_) ->
    Filter = <<"#/#">>,
    Rule = emqx_authz_rule:compile({deny, all, subscribe, [Filter]}),
    lists:foreach(
        fun(Topic) ->
            Matched = emqx_authz_rule:match(client_info(), ?SUB, Topic, Rule) =:= {matched, deny},
            ?assertEqual(Matched, word_match(deny, ?SUB, Topic, Filter, <<"test">>))
        end,
        [<<"a">>, <<"+">>]
    ).

%% Rules split only the filters with a wildcard, split the topic at most once, and match
%% rendered filters as binaries. For a valid topic, the result must be the same as the word
%% matching that split every filter and the topic.
t_topic_match_same_as_words(_) ->
    %% A rendered filter that ends with #.
    ClientInfoA = client_info(#{username => <<"a">>}),
    Sub = #{action_type => subscribe, qos => 0},
    HashRule = emqx_authz_rule:compile({allow, all, all, ["${username}/#"]}),
    ?assertEqual({matched, allow}, emqx_authz_rule:match(ClientInfoA, Sub, <<"a/#">>, HashRule)),
    ?assertEqual({matched, allow}, emqx_authz_rule:match(ClientInfoA, Sub, <<"a/b/c">>, HashRule)),
    ?assert(
        proper:quickcheck(
            ?FORALL(
                {Topic, Filter, Username, Permission, Action},
                {
                    topic_gen(),
                    topic_filter_gen(),
                    oneof([<<"a">>, <<"$SYS">>, <<"u">>]),
                    oneof([allow, deny]),
                    action_gen()
                },
                begin
                    ClientInfo = client_info(#{username => Username}),
                    Rule = emqx_authz_rule:compile({Permission, all, all, [Filter]}),
                    New = emqx_authz_rule:match(ClientInfo, Action, Topic, Rule),
                    Old =
                        case word_match(Permission, Action, Topic, Filter, Username) of
                            true -> {matched, Permission};
                            false -> nomatch
                        end,
                    ?WHENFAIL(
                        ct:pal("topic: ~0p~nfilter: ~0p~nrule: ~0p ~0p~nnew: ~0p~nold: ~0p", [
                            Topic, Filter, Permission, Action, New, Old
                        ]),
                        New =:= Old
                    )
                end
            ),
            [{numtests, 20000}, {to_file, user}]
        )
    ).

%% The next rule uses the words of the topic that a rule before it has split.
t_topic_matches_same_as_words(_) ->
    ?assert(
        proper:quickcheck(
            ?FORALL(
                {Topic, Filter1, Filter2, Username, Action},
                {
                    topic_gen(),
                    topic_filter_gen(),
                    topic_filter_gen(),
                    oneof([<<"a">>, <<"$SYS">>, <<"u">>]),
                    action_gen()
                },
                begin
                    ClientInfo = client_info(#{username => Username}),
                    Rules = [
                        emqx_authz_rule:compile({deny, all, all, [Filter1]}),
                        emqx_authz_rule:compile({allow, all, all, [Filter2]})
                    ],
                    New = emqx_authz_rule:matches(ClientInfo, Action, Topic, Rules),
                    Old =
                        case
                            {
                                word_match(deny, Action, Topic, Filter1, Username),
                                word_match(allow, Action, Topic, Filter2, Username)
                            }
                        of
                            {true, _} -> {matched, deny};
                            {false, true} -> {matched, allow};
                            {false, false} -> nomatch
                        end,
                    ?WHENFAIL(
                        ct:pal("topic: ~0p~nfilters: ~0p~nnew: ~0p~nold: ~0p", [
                            Topic, [Filter1, Filter2], New, Old
                        ]),
                        New =:= Old
                    )
                end
            ),
            [{numtests, 20000}, {to_file, user}]
        )
    ).

-doc """
An allow rule grants a subscription only to a topic filter that is a subset of the rule filter.
""".
t_allow_subscribe_subset(_) ->
    Cases = [
        %% {Topic filter, Rule filter, Expected}
        {<<"t/#">>, "t/+", nomatch},
        {<<"t/#">>, "t/+/#", nomatch},
        {<<"#">>, "+", nomatch},
        {<<"+">>, "+", {matched, allow}},
        {<<"#">>, "+/#", {matched, allow}},
        {<<"#">>, "+/+/#", nomatch},
        {<<"/#">>, "/+/#", {matched, allow}},
        {<<"/#">>, "+/+/#", {matched, allow}},
        {<<"/a/#">>, "/a/+/#", nomatch},
        {<<"t/+/a">>, "t/a/+", nomatch},
        {<<"t/+">>, "t/+", {matched, allow}},
        {<<"t/+">>, "t/#", {matched, allow}},
        {<<"t/a">>, "t/+", {matched, allow}},
        {<<"t">>, "t/#", {matched, allow}},
        {<<"t/a/#">>, "t/#", {matched, allow}},
        {<<"t/+/a">>, "t/+/+", {matched, allow}},
        {<<"$SYS/#">>, "#", nomatch},
        {<<"$SYS/+">>, "$SYS/#", {matched, allow}},
        %% A shared subscription is checked by its topic filter.
        {#share{group = <<"g">>, topic = <<"t/#">>}, "t/+", nomatch},
        {#share{group = <<"g">>, topic = <<"t/a">>}, "t/+", {matched, allow}}
    ],
    lists:foreach(
        fun({Topic, Filter, Expected}) ->
            lists:foreach(
                fun(ActionCond) ->
                    Rule = emqx_authz_rule:compile({allow, all, ActionCond, [Filter]}),
                    ?assertEqual(
                        Expected,
                        emqx_authz_rule:match(client_info(), ?SUB, Topic, Rule),
                        #{topic => Topic, filter => Filter, action => ActionCond}
                    ),
                    %% The same result when a rule before it has split the topic.
                    Rules = [emqx_authz_rule:compile({allow, all, all, ["+/+/+/+/+/+/x"]}), Rule],
                    ?assertEqual(
                        Expected,
                        emqx_authz_rule:matches(client_info(), ?SUB, Topic, Rules),
                        #{topic => Topic, filter => Filter, action => ActionCond}
                    )
                end,
                [subscribe, all, {subscribe, [{qos, 0}]}, {all, [{qos, 0}]}]
            )
        end,
        Cases
    ).

-doc """
A deny rule refuses a subscription to a topic filter that has a topic in common with the rule
filter: a wider filter, a narrower filter, or a filter with a wildcard where the rule filter has
a text level.
""".
t_deny_subscribe_intersection(_) ->
    Cases = [
        %% {Topic filter, Rule filter, Expected}
        {<<"t/#">>, "t/+", {matched, deny}},
        {<<"t/#">>, "t/+/#", {matched, deny}},
        {<<"#">>, "+", {matched, deny}},
        {<<"#">>, "+/#", {matched, deny}},
        {<<"t/a">>, "t/+", {matched, deny}},
        {<<"t/+">>, "t/a", {matched, deny}},
        {<<"+/a">>, "t/a", {matched, deny}},
        {<<"+">>, "t/#", {matched, deny}},
        {<<"+/+/#">>, "secret/#", {matched, deny}},
        {<<"+/#">>, "secret/#", {matched, deny}},
        {<<"#">>, "secret/#", {matched, deny}},
        {<<"secret/+/a">>, "secret/b/#", {matched, deny}},
        {<<"t/b">>, "t/a", nomatch},
        {<<"u/+">>, "t/a", nomatch},
        {<<"t/+/b">>, "t/a/c", nomatch},
        {<<"+/+">>, "secret/#/a", nomatch},
        {<<"t/+">>, "t/#/a", nomatch},
        {<<"#">>, "$SYS/#", nomatch},
        {<<"+/a">>, "$SYS/a", nomatch},
        %% The only topic in common is the empty topic, which is not valid.
        {<<"+">>, "/#", nomatch},
        {<<"/#">>, "+", nomatch},
        {<<"/+">>, "/#", {matched, deny}},
        {<<"$SYS/+">>, "$SYS/a", {matched, deny}},
        %% A shared subscription is checked by its topic filter.
        {#share{group = <<"g">>, topic = <<"t/#">>}, "t/+", {matched, deny}},
        {#share{group = <<"g">>, topic = <<"+/+/#">>}, "secret/#", {matched, deny}},
        {#share{group = <<"g">>, topic = <<"u/+">>}, "t/a", nomatch}
    ],
    lists:foreach(
        fun({Topic, Filter, Expected}) ->
            lists:foreach(
                fun(ActionCond) ->
                    Rule = emqx_authz_rule:compile({deny, all, ActionCond, [Filter]}),
                    Info = #{topic => Topic, filter => Filter, action => ActionCond},
                    ?assertEqual(
                        Expected, emqx_authz_rule:match(client_info(), ?SUB, Topic, Rule), Info
                    ),
                    %% The same result when a rule before it has split the topic.
                    Rules = [emqx_authz_rule:compile({allow, all, all, ["+/+/+/+/+/+/x"]}), Rule],
                    ?assertEqual(
                        Expected, emqx_authz_rule:matches(client_info(), ?SUB, Topic, Rules), Info
                    )
                end,
                [subscribe, all, {subscribe, [{qos, 0}]}, {all, [{qos, 0}]}]
            )
        end,
        Cases
    ).

-doc """
A deny rule for a subtree, before an allow rule for a wider filter, refuses each topic filter
that covers a topic of the subtree. It does not refuse a topic filter outside the subtree.
""".
t_deny_subtree_before_wider_allow(_) ->
    Rules = [
        emqx_authz_rule:compile({deny, all, subscribe, ["devices/secret/#"]}),
        emqx_authz_rule:compile({allow, all, subscribe, ["devices/#"]})
    ],
    Check = fun(Topic) -> emqx_authz_rule:matches(client_info(), ?SUB, Topic, Rules) end,
    lists:foreach(
        fun(Topic) -> ?assertEqual({matched, deny}, Check(Topic), #{topic => Topic}) end,
        [
            <<"devices/secret/a">>,
            <<"devices/secret/#">>,
            <<"devices/+/#">>,
            <<"devices/+/a">>,
            <<"devices/#">>,
            #share{group = <<"g">>, topic = <<"devices/+/#">>}
        ]
    ),
    lists:foreach(
        fun(Topic) -> ?assertEqual({matched, allow}, Check(Topic), #{topic => Topic}) end,
        [
            <<"devices/public/a">>,
            <<"devices/public/#">>,
            <<"devices/public/+">>
        ]
    ).

-doc """
A rule filter with a placeholder is rendered, then checked as a subset for an allow rule and
for a topic in common for a deny rule.
""".
t_subscribe_subset_pattern(_) ->
    ClientInfo = client_info(#{clientid => <<"c1">>}),
    Allow = emqx_authz_rule:compile({allow, all, subscribe, ["clients/${clientid}/+"]}),
    ?assertEqual(nomatch, emqx_authz_rule:match(ClientInfo, ?SUB, <<"clients/c1/#">>, Allow)),
    ?assertEqual(
        {matched, allow}, emqx_authz_rule:match(ClientInfo, ?SUB, <<"clients/c1/+">>, Allow)
    ),
    ?assertEqual(
        {matched, allow}, emqx_authz_rule:match(ClientInfo, ?SUB, <<"clients/c1/a">>, Allow)
    ),
    ?assertEqual(nomatch, emqx_authz_rule:match(ClientInfo, ?SUB, <<"clients/c2/a">>, Allow)),
    Deny = emqx_authz_rule:compile({deny, all, subscribe, ["clients/${clientid}/+"]}),
    ?assertEqual(
        {matched, deny}, emqx_authz_rule:match(ClientInfo, ?SUB, <<"clients/c1/#">>, Deny)
    ),
    ?assertEqual(
        {matched, deny}, emqx_authz_rule:match(ClientInfo, ?SUB, <<"clients/+/a">>, Deny)
    ),
    ?assertEqual({matched, deny}, emqx_authz_rule:match(ClientInfo, ?SUB, <<"+/+/#">>, Deny)),
    ?assertEqual(nomatch, emqx_authz_rule:match(ClientInfo, ?SUB, <<"clients/c2/+">>, Deny)).

-doc "An `eq` filter matches only the same topic filter, for allow and deny rules.".
t_subscribe_eq_unchanged(_) ->
    lists:foreach(
        fun(Permission) ->
            Rule = emqx_authz_rule:compile({Permission, all, subscribe, [{eq, "t/#"}]}),
            ?assertEqual(
                {matched, Permission}, emqx_authz_rule:match(client_info(), ?SUB, <<"t/#">>, Rule)
            ),
            ?assertEqual(nomatch, emqx_authz_rule:match(client_info(), ?SUB, <<"t/+">>, Rule)),
            ?assertEqual(nomatch, emqx_authz_rule:match(client_info(), ?SUB, <<"t/a">>, Rule)),
            %% An eq filter without a wildcard also matches only the same topic filter.
            NameRule = emqx_authz_rule:compile({Permission, all, subscribe, [{eq, "t/a"}]}),
            ?assertEqual(
                {matched, Permission},
                emqx_authz_rule:match(client_info(), ?SUB, <<"t/a">>, NameRule)
            ),
            ?assertEqual(nomatch, emqx_authz_rule:match(client_info(), ?SUB, <<"t/+">>, NameRule))
        end,
        [allow, deny]
    ).

-doc "A publish is matched against the rule filter as before.".
t_publish_match_unchanged(_) ->
    Pub = #{action_type => publish, qos => 0, retain => false},
    lists:foreach(
        fun({Permission, ActionCond}) ->
            Rule = emqx_authz_rule:compile({Permission, all, ActionCond, ["t/+", "u/#"]}),
            Match = fun(Topic) -> emqx_authz_rule:match(client_info(), Pub, Topic, Rule) end,
            ?assertEqual({matched, Permission}, Match(<<"t/a">>)),
            ?assertEqual({matched, Permission}, Match(<<"u">>)),
            ?assertEqual({matched, Permission}, Match(<<"u/a/b">>)),
            ?assertEqual(nomatch, Match(<<"t/a/b">>)),
            ?assertEqual(nomatch, Match(<<"v">>))
        end,
        [{P, A} || P <- [allow, deny], A <- [publish, all]]
    ).

-doc """
An allow rule with a filter that is not valid, with `#` before the last level, matches no
subscription and does not stop the next rules.
""".
t_allow_subscribe_invalid_rule_filter(_) ->
    ClientInfo = client_info(#{clientid => <<"y">>}),
    lists:foreach(
        fun({Filter, Topic}) ->
            Invalid = emqx_authz_rule:compile({allow, all, subscribe, [Filter]}),
            Next = emqx_authz_rule:compile({allow, all, subscribe, ["#"]}),
            Info = #{filter => Filter, topic => Topic},
            ?assertEqual(nomatch, emqx_authz_rule:match(ClientInfo, ?SUB, Topic, Invalid), Info),
            ?assertEqual(
                {matched, allow},
                emqx_authz_rule:matches(ClientInfo, ?SUB, Topic, [Invalid, Next]),
                Info
            )
        end,
        [
            {Filter, Topic}
         || {Filters, Topics} <- [
                {["x/#/y", "x/#/${clientid}"], [<<"x/#">>, <<"x/a/y">>, <<"x/+/y">>, <<"x/y">>]},
                {["#/y", "#/${clientid}"], [<<"#">>, <<"a/y">>, <<"+/y">>, <<"y">>]}
            ],
            Filter <- Filters,
            Topic <- Topics
        ]
    ).

-doc """
The cost to check a subscription to a very long topic does not grow with its length for each
rule. Whether the topic has a wildcard is found once, the topic is split at most once, and the
check of a rule stops at the first level that differs. This holds for topic names and filters,
for allow and deny rules, and for rule filters with `#`, without a wildcard, and with a
placeholder.
""".
t_subscribe_long_topic_filter_cost(_) ->
    Long = <<"devices/", (binary:copy(<<"/">>, 60_000))/binary>>,
    Rules = fun(Permission, Prefix, Suffix, N) ->
        [
            emqx_authz_rule:compile(
                {Permission, all, subscribe, [Prefix ++ integer_to_list(I) ++ Suffix]}
            )
         || I <- lists:seq(1, N)
        ]
    end,
    lists:foreach(
        fun({Topic, Permission, Prefix, Suffix}) ->
            One = subscribe_reductions(Topic, Rules(Permission, Prefix, Suffix, 1)),
            Many = subscribe_reductions(Topic, Rules(Permission, Prefix, Suffix, 100)),
            Info = #{
                topic_end => binary:last(Topic),
                permission => Permission,
                rule => Prefix ++ "N" ++ Suffix,
                one => One,
                many => Many
            },
            ct:pal("reductions: ~0p", [Info]),
            ?assert(Many < 5 * One, Info)
        end,
        [
            {Topic, P, Prefix, Suffix}
         || Topic <- [Long, <<Long/binary, "+">>],
            P <- [allow, deny],
            Prefix <- ["devices/", "devices/${clientid}/"],
            Suffix <- ["/#", ""]
        ]
    ).

%% Runs in a new process, so that the heap of the test process does not change the result.
subscribe_reductions(Topic, Rules) ->
    ClientInfo = client_info(#{clientid => <<"c1">>}),
    {Pid, MRef} = spawn_monitor(fun() ->
        {reductions, R0} = process_info(self(), reductions),
        nomatch = emqx_authz_rule:matches(ClientInfo, ?SUB, Topic, Rules),
        {reductions, R1} = process_info(self(), reductions),
        exit({reductions, R1 - R0})
    end),
    receive
        {'DOWN', MRef, process, Pid, {reductions, Reductions}} -> Reductions;
        {'DOWN', MRef, process, Pid, Reason} -> error(Reason)
    end.

%% The reference matcher splits both the topic and the rule filter into words.
word_match(Permission, #{action_type := Type}, Topic, Filter, Username) ->
    TopicWords = emqx_topic:words(Topic),
    case Filter of
        {eq, F} ->
            TopicWords =:= emqx_topic:words(bin(F));
        "eq " ++ F ->
            TopicWords =:= emqx_topic:words(bin(F));
        <<"eq ", F/binary>> ->
            TopicWords =:= emqx_topic:words(F);
        F ->
            FilterWords = emqx_topic:words(render_username(bin(F), Username)),
            case Type =:= subscribe andalso emqx_topic:wildcard(TopicWords) of
                true -> match_wildcard_subscription(Permission, TopicWords, FilterWords);
                false -> emqx_topic:match(TopicWords, FilterWords)
            end
    end.

match_wildcard_subscription(allow, TopicWords, FilterWords) ->
    %% A rule filter with `#` before its last level is not valid and matches nothing.
    not lists:member('#', lists:droplast(FilterWords)) andalso
        case emqx_topic:intersection(TopicWords, FilterWords) of
            false -> false;
            Intersection -> same_filter(emqx_topic:words(Intersection), TopicWords)
        end;
match_wildcard_subscription(deny, TopicWords, FilterWords) ->
    %% A rule filter with `#` before its last level is not valid. It refuses each topic filter
    %% that has a topic in common with it when the `#` is read as a `+`.
    Words = [hash_as_plus(W) || W <- lists:droplast(FilterWords)] ++ [lists:last(FilterWords)],
    emqx_topic:intersection(TopicWords, Words) =/= false.

%% The empty topic is not valid, so `#` and `+/#` match the same topics, as do `/#` and `/+/#`.
same_filter(Words1, Words2) ->
    normalize_filter(Words1) =:= normalize_filter(Words2).

normalize_filter(['+', '#']) -> ['#'];
normalize_filter(['', '+', '#']) -> ['', '#'];
normalize_filter(Words) -> Words.

hash_as_plus('#') -> '+';
hash_as_plus(W) -> W.

action_gen() ->
    oneof([
        #{action_type => subscribe, qos => 0},
        #{action_type => publish, qos => 0, retain => false}
    ]).

render_username(Filter, Username) ->
    binary:replace(Filter, <<"${username}">>, Username, [global]).

level_gen() ->
    oneof([
        <<"a">>,
        <<"b">>,
        <<"$SYS">>,
        <<"$share">>,
        <<"+">>,
        <<"#">>,
        <<>>,
        <<"abcde">>,
        <<"abcdefgh">>,
        <<"a+">>,
        <<"+a">>,
        <<"#a">>
    ]).

levels_gen() ->
    ?LET(Levels, non_empty(list(level_gen())), lists:join(<<"/">>, Levels)).

%% Valid topic names and filters, and shared subscriptions. emqx_topic:match/2 on two binaries
%% expects a valid topic.
topic_gen() ->
    oneof([
        valid_topic_gen(),
        ?LET(Topic, valid_topic_gen(), <<"$share/g/", Topic/binary>>),
        ?LET(Topic, valid_topic_gen(), #share{group = <<"g">>, topic = Topic})
    ]).

%% The empty topic is not valid.
valid_topic_gen() ->
    ?SUCHTHAT(
        Topic,
        ?LET(
            {Levels, Last},
            {
                non_empty(
                    list(
                        oneof([
                            <<"a">>, <<"b">>, <<"$SYS">>, <<"+">>, <<>>, <<"abcde">>, <<"abcdefgh">>
                        ])
                    )
                ),
                oneof([[], [<<"#">>]])
            },
            iolist_to_binary(lists:join(<<"/">>, Levels ++ Last))
        ),
        Topic =/= <<>>
    ).

topic_filter_gen() ->
    ?LET(
        {Levels, Template},
        {levels_gen(), oneof([none, prefix, suffix])},
        begin
            %% A prefix template can render a filter that ends with #.
            F =
                case Template of
                    prefix -> iolist_to_binary([<<"${username}/">>, Levels]);
                    suffix -> iolist_to_binary([Levels, <<"/${username}">>]);
                    none -> iolist_to_binary(Levels)
                end,
            oneof([F, binary_to_list(F), {eq, F}, "eq " ++ binary_to_list(F), <<"eq ", F/binary>>])
        end
    ).

%%--------------------------------------------------------------------
%% Internal functions
%%--------------------------------------------------------------------

client_info() ->
    ?CLIENT_INFO_BASE.

client_info(Overrides) ->
    maps:merge(?CLIENT_INFO_BASE, Overrides).

with_security_profile(Profile, Fun) ->
    os:putenv(?PROFILE_ENV_VAR, Profile),
    emqx_security_profile:clear_profile(),
    try
        Fun()
    after
        os:unsetenv(?PROFILE_ENV_VAR),
        emqx_security_profile:clear_profile()
    end.

assert_rule_render_failure_result(ignore) ->
    do_assert_rule_render_failure_result(nomatch, {matched, allow});
assert_rule_render_failure_result(deny) ->
    do_assert_rule_render_failure_result({matched, deny}, {matched, deny}).

do_assert_rule_render_failure_result(Expected, ExpectedWithFallbackFilter) ->
    Action = #{action_type => publish, qos => 0, retain => false},
    Match = fun(ClientInfoOverride, Topic, Filters) ->
        emqx_authz_rule:match(
            client_info(ClientInfoOverride),
            Action,
            Topic,
            emqx_authz_rule:compile({allow, all, publish, Filters})
        )
    end,
    ?assertEqual(
        Expected,
        Match(#{}, <<"cert/x/data">>, ["cert/${cert_common_name}/data"])
    ),
    assert_topic_template_injection_result(Expected),
    ?assertEqual(
        ExpectedWithFallbackFilter,
        Match(#{username => <<"+">>}, <<"public/x">>, ["tenant/${username}/data", "public/#"])
    ).

assert_topic_template_injection_result(Expected) ->
    Action = #{action_type => publish, qos => 0, retain => false},
    Cases = [
        {#{username => <<"+">>}, <<"tenant/other/data">>, "tenant/${username}/data"},
        {#{username => <<"#">>}, <<"tenant/other/data">>, "tenant/${username}"},
        {
            #{username => <<"other/level">>},
            <<"tenant/other/level/data">>,
            "tenant/${username}/data"
        },
        {#{username => "+"}, <<"tenant/other/data">>, "tenant/${username}/data"},
        {#{username => "#"}, <<"tenant/other/data">>, "tenant/${username}"},
        {#{username => "other/level"}, <<"tenant/other/level/data">>, "tenant/${username}/data"}
    ],
    lists:foreach(
        fun({ClientInfoOverride, Topic, TopicTemplate}) ->
            ?assertEqual(
                Expected,
                emqx_authz_rule:match(
                    client_info(ClientInfoOverride),
                    Action,
                    Topic,
                    emqx_authz_rule:compile({allow, all, publish, [TopicTemplate]})
                )
            )
        end,
        Cases
    ).

bin(X) -> iolist_to_binary(X).
