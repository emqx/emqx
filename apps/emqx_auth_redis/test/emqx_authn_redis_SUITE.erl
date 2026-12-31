%%--------------------------------------------------------------------
%% Copyright (c) 2020-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_authn_redis_SUITE).

-compile(nowarn_export_all).
-compile(export_all).

-include("../../emqx_connector/include/emqx_connector.hrl").
-include_lib("emqx_auth/include/emqx_authn.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").

-define(REDIS_HOST, "redis").
-define(REDIS_RESOURCE, <<"emqx_authn_redis_SUITE">>).
-define(PROXY_HOST, "toxiproxy").
-define(PROXY_PORT, 8474).
-define(PROXY_NAME, "redis_single_tcp").

-define(PATH, [authentication]).
-define(ResourceID, <<"password_based:redis">>).

all() -> emqx_common_test_helpers:all(?MODULE).

init_per_testcase(_, Config) ->
    emqx_authn_test_lib:delete_authenticators(
        [authentication],
        ?GLOBAL
    ),
    ok = init_seeds(),
    Config.

end_per_testcase(_TestCase, _Config) ->
    ok = drop_seeds(),
    _ = emqx_auth_cache:reset(?AUTHN_CACHE),
    ok = emqx_authn_test_lib:enable_node_cache(false),
    ok.

init_per_suite(Config) ->
    Apps = emqx_cth_suite:start(
        [
            {emqx_conf, emqx_authn_test_lib:emqx_appspec()},
            emqx_auth,
            emqx_auth_mnesia,
            emqx_auth_redis
        ],
        #{work_dir => ?config(priv_dir, Config)}
    ),
    {ok, _} = emqx_resource:create_local(
        ?REDIS_RESOURCE,
        ?AUTHN_RESOURCE_GROUP,
        emqx_redis,
        redis_config(),
        #{}
    ),
    [{apps, Apps} | Config].

end_per_suite(Config) ->
    emqx_authn_test_lib:delete_authenticators(
        [authentication],
        ?GLOBAL
    ),
    ok = emqx_resource:remove_local(?REDIS_RESOURCE),
    ok = emqx_cth_suite:stop(?config(apps, Config)),
    ok.

%%------------------------------------------------------------------------------
%% Tests
%%------------------------------------------------------------------------------

t_create(_Config) ->
    ?assertEqual(
        {error, {not_found, {chain, ?GLOBAL}}},
        emqx_authn_chains:list_authenticators(?GLOBAL)
    ),
    AuthConfig = raw_redis_auth_config(),
    {ok, _} = emqx:update_config(
        ?PATH,
        {create_authenticator, ?GLOBAL, AuthConfig}
    ),

    {ok, [#{provider := emqx_authn_redis}]} = emqx_authn_chains:list_authenticators(?GLOBAL).

t_create_with_config_values_wont_work(_Config) ->
    AuthConfig = raw_redis_auth_config(),
    InvalidConfigs =
        [
            AuthConfig#{
                <<"cmd">> => <<"MGET password_hash:${username} salt:${username}">>
            },
            AuthConfig#{
                <<"cmd">> => <<"HMGET mqtt_user:${username} password_hash invalid_field">>
            },
            AuthConfig#{
                <<"cmd">> => <<"HMGET mqtt_user:${username} salt is_superuser">>
            },
            AuthConfig#{
                <<"cmd">> => <<"HGETALL mqtt_user:${username} salt is_superuser">>
            }
        ],
    lists:foreach(
        fun(Config) ->
            {error, _} = emqx:update_config(
                ?PATH,
                {create_authenticator, ?GLOBAL, Config}
            ),

            ?assertEqual(
                {error, {not_found, {chain, ?GLOBAL}}},
                emqx_authn_chains:list_authenticators(?GLOBAL)
            )
        end,
        InvalidConfigs
    ),

    InvalidConfigs1 =
        [
            AuthConfig#{<<"server">> => <<"unknownhost:3333">>},
            AuthConfig#{<<"password">> => <<"wrongpass">>},
            AuthConfig#{<<"database">> => <<"5678">>}
        ],

    lists:foreach(
        fun(Config) ->
            {ok, _} = emqx:update_config(
                ?PATH,
                {create_authenticator, ?GLOBAL, Config}
            ),
            emqx_authn_test_lib:delete_config(?ResourceID),
            ?assertEqual(
                {error, {not_found, {chain, ?GLOBAL}}},
                emqx_authn_chains:list_authenticators(?GLOBAL)
            )
        end,
        InvalidConfigs1
    ).

t_create_invalid_config(_Config) ->
    BaseAuthConfig = raw_redis_auth_config(),

    test_create_invalid_config(
        maps:without([<<"server">>], BaseAuthConfig),
        "authentication.1.server"
    ),
    test_create_invalid_config(
        BaseAuthConfig#{<<"database">> => <<"-1">>},
        "authentication.1.database"
    ).

test_create_invalid_config(InvalidAuthConfig, Path) ->
    ?assertMatch(
        {error, #{
            kind := validation_error,
            matched_type := "authn:redis_single",
            path := Path
        }},
        emqx:update_config(?PATH, {create_authenticator, ?GLOBAL, InvalidAuthConfig})
    ),
    ?assertMatch([], emqx_config:get_raw([authentication])),
    ?assertEqual(
        {error, {not_found, {chain, ?GLOBAL}}},
        emqx_authn_chains:list_authenticators(?GLOBAL)
    ),
    ok.

t_authenticate(_Config) ->
    ok = lists:foreach(
        fun(Sample) ->
            emqx_authn_test_lib:with_security_profiles(Sample, fun(ProfileSample) ->
                ct:pal("test_user_auth sample: ~p", [ProfileSample]),
                test_user_auth(ProfileSample)
            end)
        end,
        cases()
    ).

test_user_auth(
    #{
        credentials := Credentials0,
        config_params := SpecificConfigParams,
        result := Result
    } = Config
) ->
    AuthConfig = maps:merge(raw_redis_auth_config(), SpecificConfigParams),

    {ok, _} = emqx:update_config(
        ?PATH,
        {create_authenticator, ?GLOBAL, AuthConfig}
    ),

    {ok, [#{provider := emqx_authn_redis, state := State}]} =
        emqx_authn_chains:list_authenticators(?GLOBAL),

    Credentials = Credentials0#{
        listener => 'tcp:default',
        protocol => mqtt
    },

    Auth = fun() -> ?assertEqual(Result, emqx_access_control:authenticate(Credentials)) end,
    run(Config, Credentials, Auth),

    case maps:get(redis_result, Config, undefined) of
        undefined ->
            ok;
        RedisResult ->
            ?assertEqual(RedisResult, emqx_authn_redis:authenticate(Credentials, State))
    end,

    emqx_authn_test_lib:delete_authenticators(
        [authentication],
        ?GLOBAL
    ).

t_destroy(_Config) ->
    emqx_authn_test_lib:with_security_profiles(#{}, fun(Sample) ->
        run(Sample, #{}, fun() -> test_destroy(Sample) end)
    end).

test_destroy(#{security_profile := Profile}) ->
    AuthConfig = raw_redis_auth_config(),

    {ok, _} = emqx:update_config(
        ?PATH,
        {create_authenticator, ?GLOBAL, AuthConfig}
    ),

    {ok, [#{provider := emqx_authn_redis, state := State}]} =
        emqx_authn_chains:list_authenticators(?GLOBAL),

    {ok, _} = emqx_authn_redis:authenticate(
        #{
            username => <<"plain">>,
            password => <<"plain">>
        },
        State
    ),

    emqx_authn_test_lib:delete_authenticators(
        [authentication],
        ?GLOBAL
    ),

    % Authenticator should not be usable anymore
    Expected =
        case Profile of
            legacy -> ignore;
            hardened -> {error, not_authorized}
        end,
    ?assertEqual(
        Expected,
        emqx_authn_redis:authenticate(
            #{
                username => <<"plain">>,
                password => <<"plain">>
            },
            State
        )
    ).

t_update(_Config) ->
    %% Create with incorrect config
    CorrectConfig = raw_redis_auth_config(),
    IncorrectConfig0 =
        CorrectConfig#{
            <<"cmd">> => <<"HMGET invalid_key:${username} password_hash salt is_superuser">>
        },
    {ok, _} = emqx:update_config(
        ?PATH,
        {create_authenticator, ?GLOBAL, IncorrectConfig0}
    ),

    %% Authenticate with incorrect config, should deny since
    %% the authenticator cannot find the data in redis
    ?assertMatch(
        {error, not_authorized},
        emqx_access_control:authenticate(
            #{
                username => <<"plain">>,
                password => <<"plain">>,
                listener => 'tcp:default',
                protocol => mqtt
            }
        )
    ),

    % Update with config with correct query, provider should update and work properly
    {ok, _} = emqx:update_config(
        ?PATH,
        {update_authenticator, ?GLOBAL, <<"password_based:redis">>, CorrectConfig}
    ),
    ?assertMatch(
        {ok, #{is_superuser := true}},
        emqx_access_control:authenticate(
            #{
                username => <<"plain">>,
                password => <<"plain">>,
                listener => 'tcp:default',
                protocol => mqtt
            }
        )
    ),

    %% Try to change to incorrect (unparsable) config,
    %% should deny to make the update
    IncorrectConfig1 =
        CorrectConfig#{
            <<"cmd">> =>
                <<"HMGET mqtt_user:${username} password_hash salt is_superuser unknown_field">>
        },
    ?assertMatch(
        {error, {post_config_update, emqx_authn_config, {unknown_fields, [<<"unknown_field">>]}}},
        emqx:update_config(
            ?PATH,
            {update_authenticator, ?GLOBAL, <<"password_based:redis">>, IncorrectConfig1}
        )
    ),

    %% Authentication should still work since the config is not updated
    ?assertMatch(
        {ok, #{is_superuser := true}},
        emqx_access_control:authenticate(
            #{
                username => <<"plain">>,
                password => <<"plain">>,
                listener => 'tcp:default',
                protocol => mqtt
            }
        )
    ).

t_node_cache(_Config) ->
    ok = create_user(
        <<"mqtt_user:node_cache_user">>, #{password_hash => <<"password">>, salt => <<"">>}
    ),
    Config = maps:merge(
        raw_redis_auth_config(),
        #{
            <<"cmd">> =>
                <<"HMGET mqtt_user:${username} password_hash salt">>
        }
    ),
    {ok, _} = emqx:update_config(
        ?PATH,
        {create_authenticator, ?GLOBAL, Config}
    ),
    ok = emqx_authn_test_lib:enable_node_cache(true),
    Credentials = #{
        listener => 'tcp:default',
        protocol => mqtt,
        username => <<"node_cache_user">>,
        password => <<"password">>
    },

    %% First time should be a miss, second time should be a hit
    ?assertMatch(
        {ok, #{is_superuser := false}},
        emqx_access_control:authenticate(Credentials)
    ),
    ?assertMatch(
        {ok, #{is_superuser := false}},
        emqx_access_control:authenticate(Credentials)
    ),
    ?assertMatch(
        #{hits := #{value := 1}, misses := #{value := 1}},
        emqx_auth_cache:metrics(?AUTHN_CACHE)
    ),

    %% Change a variable in the query, should be a miss
    _ = emqx_access_control:authenticate(Credentials#{username => <<"user2">>}),
    ?assertMatch(
        #{hits := #{value := 1}, misses := #{value := 2}},
        emqx_auth_cache:metrics(?AUTHN_CACHE)
    ).

-doc """
Checks that, if an authentication backend returns the `clientid_override` attribute, it's
used to override.
""".
t_clientid_override(TCConfig) when is_list(TCConfig) ->
    OverriddenClientId = <<"overridden_clientid">>,
    Username = <<"overriden_clientid">>,
    Password = <<"password">>,
    MkConfigFn = fun() ->
        ok = create_user(
            <<"mqtt_user:", Username/binary>>, #{
                clientid_override => OverriddenClientId,
                password_hash => Password,
                salt => <<"">>
            }
        ),
        maps:merge(
            raw_redis_auth_config(),
            #{
                <<"cmd">> =>
                    <<"HMGET mqtt_user:${username} password_hash salt clientid_override">>
            }
        )
    end,
    Opts = #{
        client_opts => #{
            username => Username,
            password => Password
        },
        mk_config_fn => MkConfigFn,
        overridden_clientid => OverriddenClientId
    },
    emqx_authn_test_lib:t_clientid_override(TCConfig, Opts),
    ok.

-doc """
Checks that a hash field named `client_attrs.<name>' becomes a client attribute.
""".
t_client_attrs(TCConfig) when is_list(TCConfig) ->
    Username = <<"client_attrs_user">>,
    Password = <<"password">>,
    MkConfigFn = fun() ->
        ok = create_user(
            <<"mqtt_user:", Username/binary>>, #{
                password_hash => Password,
                salt => <<"">>,
                'client_attrs.tier' => <<"gold">>
            }
        ),
        maps:merge(
            raw_redis_auth_config(),
            #{
                <<"cmd">> =>
                    <<"HMGET mqtt_user:${username} password_hash salt client_attrs.tier">>
            }
        )
    end,
    Opts = #{
        client_opts => #{
            username => Username,
            password => Password
        },
        mk_config_fn => MkConfigFn,
        expected_attrs => #{<<"tier">> => <<"gold">>}
    },
    emqx_authn_test_lib:t_client_attrs(TCConfig, Opts),
    ok.

%%------------------------------------------------------------------------------
%% Helpers
%%------------------------------------------------------------------------------

raw_redis_auth_config() ->
    #{
        <<"mechanism">> => <<"password_based">>,
        <<"password_hash_algorithm">> => #{
            <<"name">> => <<"plain">>,
            <<"salt_position">> => <<"suffix">>
        },
        <<"enable">> => <<"true">>,

        <<"backend">> => <<"redis">>,
        <<"cmd">> => <<"HMGET mqtt_user:${username} password_hash salt is_superuser">>,
        <<"database">> => <<"1">>,
        <<"password">> => <<"public">>,
        <<"redis_type">> => <<"single">>,
        <<"server">> => redis_server()
    }.

cases() ->
    [
        #{
            data => #{
                password_hash => <<"plainsalt">>,
                salt => <<"salt">>,
                is_superuser => <<"1">>
            },
            credentials => #{
                username => <<"plain">>,
                password => <<"plain">>
            },
            key => <<"mqtt_user:plain">>,
            config_params => #{},
            result => {ok, #{is_superuser => true}}
        },
        #{
            data => #{
                password_hash => <<"backend_failure_legacy">>,
                salt => <<"">>,
                is_superuser => <<"1">>
            },
            credentials => #{
                username => <<"backend_failure_legacy">>,
                password => <<"backend_failure_legacy">>
            },
            key => <<"mqtt_user:backend_failure_legacy">>,
            config_params => #{<<"server">> => <<"toxiproxy:6379">>},
            add_permissive => true,
            backend_failure => true,
            security_profile => legacy,
            result => {ok, #{is_superuser => false}}
        },
        #{
            data => #{
                password_hash => <<"backend_failure_hardened">>,
                salt => <<"">>,
                is_superuser => <<"1">>
            },
            credentials => #{
                username => <<"backend_failure_hardened">>,
                password => <<"backend_failure_hardened">>
            },
            key => <<"mqtt_user:backend_failure_hardened">>,
            config_params => #{<<"server">> => <<"toxiproxy:6379">>},
            add_permissive => true,
            backend_failure => true,
            security_profile => hardened,
            result => {error, not_authorized}
        },
        #{
            data => #{
                password_hash => <<"plainsalt">>,
                salt => <<"salt">>,
                is_superuser => <<"1">>
            },
            credentials => #{
                username => <<"plain">>,
                password => <<"plain">>
            },
            key => <<"mqtt_user:plain">>,
            config_params => #{
                <<"cmd">> => <<"HmGeT mqtt_user:${username} password_hash salt is_superuser">>
            },
            result => {ok, #{is_superuser => true}}
        },
        #{
            data => #{
                password_hash => <<"9b4d0c43d206d48279e69b9ad7132e22">>,
                salt => <<"salt">>,
                is_superuser => <<"0">>
            },
            credentials => #{
                username => <<"md5">>,
                password => <<"md5">>
            },
            key => <<"mqtt_user:md5">>,
            config_params => #{
                <<"password_hash_algorithm">> => #{
                    <<"name">> => <<"md5">>,
                    <<"salt_position">> => <<"suffix">>
                }
            },
            result => {ok, #{is_superuser => false}}
        },

        #{
            data => #{
                password_hash =>
                    <<"ac63a624e7074776d677dd61a003b8c803eb11db004d0ec6ae032a5d7c9c5caf">>,
                salt => <<"salt">>,
                is_superuser => <<"1">>
            },
            credentials => #{
                clientid => <<"sha256">>,
                password => <<"sha256">>
            },
            key => <<"mqtt_user:sha256">>,
            config_params => #{
                <<"cmd">> => <<"HMGET mqtt_user:${clientid} password_hash salt is_superuser">>,
                <<"password_hash_algorithm">> => #{
                    <<"name">> => <<"sha256">>,
                    <<"salt_position">> => <<"prefix">>
                }
            },
            result => {ok, #{is_superuser => true}}
        },

        #{
            data => #{
                password_hash =>
                    <<"a3c7f6b085c3e5897ffb9b86f18a9d905063f8550a74444b5892e193c1b50428">>,
                is_superuser => <<"1">>
            },
            credentials => #{
                clientid => <<"sha256_no_salt">>,
                password => <<"sha256_no_salt">>
            },
            key => <<"mqtt_user:sha256_no_salt">>,
            config_params => #{
                <<"cmd">> => <<"HMGET mqtt_user:${clientid} password_hash is_superuser">>,
                <<"password_hash_algorithm">> => #{
                    <<"name">> => <<"sha256">>,
                    <<"salt_position">> => <<"disable">>
                }
            },
            result => {ok, #{is_superuser => true}}
        },

        #{
            data => #{
                password_hash =>
                    <<
                        "$argon2id$v=19$m=256,t=1,p=1$MDEyMzQ1Njc4OWFiY2RlZg$"
                        "mrtrnY8TKMWRex38aBZfeWwFlTzf/2+DfME1FX2gNEg"
                    >>,
                is_superuser => <<"0">>
            },
            credentials => #{
                username => <<"argon2id">>,
                password => <<"argon2id">>
            },
            key => <<"mqtt_user:argon2id">>,
            config_params => #{
                <<"password_hash_algorithm">> => #{<<"name">> => <<"argon2id">>}
            },
            result => {ok, #{is_superuser => false}}
        },

        #{
            data => #{
                password_hash =>
                    <<"$2b$12$wtY3h20mUjjmeaClpqZVveDWGlHzCGsvuThMlneGHA7wVeFYyns2u">>,
                salt => <<"$2b$12$wtY3h20mUjjmeaClpqZVve">>,
                is_superuser => <<"0">>
            },
            credentials => #{
                username => <<"bcrypt">>,
                password => <<"bcrypt">>
            },
            key => <<"mqtt_user:bcrypt">>,
            config_params => #{
                <<"password_hash_algorithm">> => #{<<"name">> => <<"bcrypt">>}
            },
            result => {ok, #{is_superuser => false}}
        },
        #{
            data => #{
                password_hash => <<"01dbee7f4a9e243e988b62c73cda935da05378b9">>,
                salt => <<"ATHENA.MIT.EDUraeburn">>,
                is_superuser => <<"0">>
            },
            credentials => #{
                username => <<"pbkdf2">>,
                password => <<"password">>
            },
            key => <<"mqtt_user:pbkdf2">>,
            config_params => #{
                <<"password_hash_algorithm">> => #{
                    <<"name">> => <<"pbkdf2">>,
                    <<"iterations">> => <<"2">>,
                    <<"mac_fun">> => <<"sha">>
                }
            },
            result => {ok, #{is_superuser => false}}
        },
        #{
            data => #{
                password_hash =>
                    <<"$2b$12$wtY3h20mUjjmeaClpqZVveDWGlHzCGsvuThMlneGHA7wVeFYyns2u">>,
                salt => <<"$2b$12$wtY3h20mUjjmeaClpqZVve">>,
                is_superuser => <<"0">>
            },
            credentials => #{
                username => <<"bcrypt0">>,
                password => <<"bcrypt">>
            },
            key => <<"mqtt_user:bcrypt0">>,
            config_params => #{
                % clientid variable & username credentials
                <<"cmd">> => <<"HMGET mqtt_client:${clientid} password_hash salt is_superuser">>,
                <<"password_hash_algorithm">> => #{<<"name">> => <<"bcrypt">>}
            },
            result => {error, not_authorized}
        },

        #{
            data => #{
                password_hash =>
                    <<"$2b$12$wtY3h20mUjjmeaClpqZVveDWGlHzCGsvuThMlneGHA7wVeFYyns2u">>,
                salt => <<"$2b$12$wtY3h20mUjjmeaClpqZVve">>,
                is_superuser => <<"0">>
            },
            credentials => #{
                username => <<"bcrypt1">>,
                password => <<"bcrypt">>
            },
            key => <<"mqtt_user:bcrypt1">>,
            config_params => #{
                % Bad key in cmd
                <<"cmd">> => <<"HMGET badkey:${username} password_hash salt is_superuser">>,
                <<"password_hash_algorithm">> => #{<<"name">> => <<"bcrypt">>}
            },
            result => {error, not_authorized}
        },

        #{
            data => #{
                password_hash =>
                    <<"$2b$12$wtY3h20mUjjmeaClpqZVveDWGlHzCGsvuThMlneGHA7wVeFYyns2u">>,
                salt => <<"$2b$12$wtY3h20mUjjmeaClpqZVve">>,
                is_superuser => <<"0">>
            },
            credentials => #{
                username => <<"bcrypt2">>,
                % Wrong password
                password => <<"wrongpass">>
            },
            key => <<"mqtt_user:bcrypt2">>,
            config_params => #{
                <<"cmd">> => <<"HMGET mqtt_user:${username} password_hash salt is_superuser">>,
                <<"password_hash_algorithm">> => #{<<"name">> => <<"bcrypt">>}
            },
            result => {error, bad_username_or_password}
        },

        #{
            data => #{
                password =>
                    <<"a3c7f6b085c3e5897ffb9b86f18a9d905063f8550a74444b5892e193c1b50428">>,
                is_superuser => <<"1">>
            },
            credentials => #{
                clientid => <<"sha256_no_salt">>,
                password => <<"sha256_no_salt">>
            },
            key => <<"mqtt_user:sha256_no_salt">>,
            config_params => #{
                %% Needs to be compatible with emqx 4.x auth data
                <<"cmd">> => <<"HMGET mqtt_user:${clientid} password is_superuser">>,
                <<"password_hash_algorithm">> => #{
                    <<"name">> => <<"sha256">>,
                    <<"salt_position">> => <<"disable">>
                }
            },
            result => {ok, #{is_superuser => true}}
        },

        #{
            data => #{
                password_hash =>
                    <<"a3c7f6b085c3e5897ffb9b86f18a9d905063f8550a74444b5892e193c1b50428">>,
                is_superuser => <<"1">>
            },
            credentials => #{
                clientid => <<"sha256_no_salt">>,
                cn => <<"cert_common_name">>,
                dn => <<"cert_subject_name">>,
                password => <<"sha256_no_salt">>
            },
            key => <<"mqtt_user:cert_common_name">>,
            config_params => #{
                <<"cmd">> => <<"HMGET mqtt_user:${cert_common_name} password_hash is_superuser">>,
                <<"password_hash_algorithm">> => #{
                    <<"name">> => <<"sha256">>,
                    <<"salt_position">> => <<"disable">>
                }
            },
            result => {ok, #{is_superuser => true}}
        },

        #{
            data => #{
                password_hash =>
                    <<"a3c7f6b085c3e5897ffb9b86f18a9d905063f8550a74444b5892e193c1b50428">>,
                is_superuser => <<"1">>
            },
            credentials => #{
                clientid => <<"sha256_no_salt">>,
                cn => <<"cert_common_name">>,
                dn => <<"cert_subject_name">>,
                password => <<"sha256_no_salt">>
            },
            key => <<"mqtt_user:cert_subject_name">>,
            config_params => #{
                <<"cmd">> => <<"HMGET mqtt_user:${cert_subject} password_hash is_superuser">>,
                <<"password_hash_algorithm">> => #{
                    <<"name">> => <<"sha256">>,
                    <<"salt_position">> => <<"disable">>
                }
            },
            result => {ok, #{is_superuser => true}}
        },

        %% user not exists
        #{
            data => #{
                password_hash => <<"plainsalt">>,
                salt => <<"salt">>,
                is_superuser => <<"1">>
            },
            credentials => #{
                username => <<"not_exists">>,
                password => <<"plain">>
            },
            key => <<"mqtt_user:plain">>,
            config_params => #{},
            result => {error, not_authorized},
            redis_result => ignore
        }
    ].

init_seeds() ->
    ok = drop_seeds(),
    lists:foreach(
        fun(#{key := UserKey, data := Values}) ->
            create_user(UserKey, Values)
        end,
        cases()
    ).

create_user(UserKey, Values) ->
    lists:foreach(
        fun({Key, Value}) ->
            q(["HSET", UserKey, atom_to_list(Key), Value])
        end,
        maps:to_list(Values)
    ).

q(Command) ->
    emqx_resource:simple_sync_query(
        ?REDIS_RESOURCE,
        {cmd, Command}
    ).

drop_seeds() ->
    lists:foreach(
        fun(#{key := UserKey}) ->
            q(["DEL", UserKey])
        end,
        cases()
    ).

run(Sample, Credentials, Auth) ->
    run([failure, profile, permissive_auth], Sample, Credentials, Auth).

run([failure | Rest], #{backend_failure := true} = Sample, Credentials, Auth) ->
    emqx_common_test_helpers:with_failure(
        down,
        ?PROXY_NAME,
        ?PROXY_HOST,
        ?PROXY_PORT,
        fun() -> run(Rest, Sample, Credentials, Auth) end
    );
run([failure | Rest], Sample, Credentials, Auth) ->
    run(Rest, Sample, Credentials, Auth);
run([profile | Rest], #{security_profile := Profile} = Sample, Credentials, Auth) ->
    emqx_common_test_helpers:with_security_profile(Profile, fun() ->
        run(Rest, Sample, Credentials, Auth)
    end);
run([profile | Rest], Sample, Credentials, Auth) ->
    run(Rest, Sample, Credentials, Auth);
run([permissive_auth | Rest], #{add_permissive := true} = Sample, Credentials, Auth) ->
    #{username := Username, password := Password} = Credentials,
    ok = emqx_authn_test_lib:add_permissive_builtin_authenticator(
        ?PATH, ?GLOBAL, Username, Password
    ),
    run(Rest, Sample, Credentials, Auth);
run([permissive_auth | Rest], Sample, Credentials, Auth) ->
    run(Rest, Sample, Credentials, Auth);
run([], _Sample, _Credentials, Auth) ->
    Auth().

redis_server() ->
    iolist_to_binary(io_lib:format("~s", [?REDIS_HOST])).

redis_config() ->
    #{
        auto_reconnect => true,
        database => 1,
        pool_size => 8,
        redis_type => single,
        password => "public",
        server => <<?REDIS_HOST>>,
        ssl => #{enable => false}
    }.
