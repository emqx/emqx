%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_authn_mnesia_schema_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").

all() ->
    emqx_common_test_helpers:all(?MODULE).

init_per_suite(Config) ->
    emqx_common_test_helpers:clear_security_profile(),
    Apps = emqx_cth_suite:start(
        [
            {emqx_conf, emqx_authn_test_lib:emqx_appspec()},
            emqx_auth,
            emqx_auth_mnesia
        ],
        #{work_dir => emqx_cth_suite:work_dir(Config)}
    ),
    [{apps, Apps} | Config].

end_per_suite(Config) ->
    emqx_cth_suite:stop(?config(apps, Config)),
    emqx_common_test_helpers:clear_security_profile().

end_per_testcase(_TestCase, _Config) ->
    emqx_common_test_helpers:call_janitor().

%% Checks parsed hash defaults for legacy password modes.
t_legacy(_Config) ->
    ok = emqx_common_test_helpers:set_security_profile(legacy),
    emqx_common_test_helpers:on_exit(fun() ->
        emqx_common_test_helpers:clear_security_profile()
    end),
    {ok, _} = emqx:update_config([authentication], [
        #{
            <<"mechanism">> => <<"password_based">>,
            <<"backend">> => <<"built_in_database">>
        }
    ]),
    ?assertMatch(
        [
            #{
                autogenerate_password := false,
                password_hash_algorithm := #{name := sha256, salt_position := prefix}
            }
        ],
        emqx:get_config([authentication])
    ),

    {ok, _} = emqx:update_config([authentication], [
        #{
            <<"mechanism">> => <<"password_based">>,
            <<"backend">> => <<"built_in_database">>,
            <<"autogenerate_password">> => true
        }
    ]),
    ?assertMatch(
        [
            #{
                autogenerate_password := true,
                password_hash_algorithm := #{name := sha256, salt_position := disable}
            }
        ],
        emqx:get_config([authentication])
    ),

    {ok, _} = emqx:update_config([authentication], [
        #{
            <<"mechanism">> => <<"password_based">>,
            <<"backend">> => <<"built_in_database">>,
            <<"autogenerate_password">> => false
        }
    ]),
    ?assertMatch(
        [
            #{
                autogenerate_password := false,
                password_hash_algorithm := #{name := sha256, salt_position := prefix}
            }
        ],
        emqx:get_config([authentication])
    ).

%% Checks parsed hash defaults for hardened password modes.
t_hardened(_Config) ->
    ok = emqx_common_test_helpers:set_security_profile(hardened),
    emqx_common_test_helpers:on_exit(fun() ->
        emqx_common_test_helpers:clear_security_profile()
    end),
    {ok, _} = emqx:update_config([authentication], [
        #{
            <<"mechanism">> => <<"password_based">>,
            <<"backend">> => <<"built_in_database">>
        }
    ]),
    ?assertMatch(
        [
            #{
                autogenerate_password := true,
                password_hash_algorithm := #{name := sha256, salt_position := disable}
            }
        ],
        emqx:get_config([authentication])
    ),
    {ok, _} = emqx:update_config([authentication], [
        #{
            <<"mechanism">> => <<"password_based">>,
            <<"backend">> => <<"built_in_database">>,
            <<"autogenerate_password">> => true
        }
    ]),
    ?assertMatch(
        [
            #{
                autogenerate_password := true,
                password_hash_algorithm := #{name := sha256, salt_position := disable}
            }
        ],
        emqx:get_config([authentication])
    ),

    {ok, _} = emqx:update_config([authentication], [
        #{
            <<"mechanism">> => <<"password_based">>,
            <<"backend">> => <<"built_in_database">>,
            <<"autogenerate_password">> => false
        }
    ]),
    ?assertMatch(
        [
            #{
                autogenerate_password := false,
                password_hash_algorithm := #{
                    name := pbkdf2,
                    mac_fun := sha256,
                    iterations := 600000
                }
            }
        ],
        emqx:get_config([authentication])
    ),

    %% Pre-7.0 shape: hash algorithm set, no autogenerate_password field.
    {ok, _} = emqx:update_config([authentication], [
        #{
            <<"mechanism">> => <<"password_based">>,
            <<"backend">> => <<"built_in_database">>,
            <<"password_hash_algorithm">> => #{
                <<"name">> => <<"sha256">>,
                <<"salt_position">> => <<"suffix">>
            }
        }
    ]),
    ?assertMatch(
        [
            #{
                autogenerate_password := false,
                password_hash_algorithm := #{name := sha256, salt_position := suffix}
            }
        ],
        emqx:get_config([authentication])
    ).

-doc """
Checks that a pre-7.0 config with bcrypt and no `autogenerate_password` field is valid in the
hardened profile.
""".
t_hardened_accepts_bcrypt(_Config) ->
    emqx_common_test_helpers:with_security_profile(hardened, fun() ->
        {ok, _} = update_password_hash_algorithm(#{<<"name">> => <<"bcrypt">>}),
        ?assertMatch(
            [
                #{
                    autogenerate_password := false,
                    password_hash_algorithm := #{name := bcrypt, salt_rounds := 10}
                }
            ],
            emqx:get_config([authentication])
        )
    end).

-doc """
Checks that the hardened profile rejects each weak algorithm, and that the error names the
security profile as the reason.
""".
t_hardened_rejects_weak_algorithms(_Config) ->
    emqx_common_test_helpers:with_security_profile(hardened, fun() ->
        lists:foreach(
            fun(Algorithm) ->
                ?assertMatch(
                    {error, #{
                        reason := "password_hash_algorithm_rejected_by_security_profile",
                        security_profile := hardened,
                        path := "authentication.1.password_hash_algorithm"
                    }},
                    update_password_hash_algorithm(Algorithm),
                    Algorithm
                )
            end,
            [
                #{<<"name">> => <<"plain">>},
                #{<<"name">> => <<"md5">>},
                #{<<"name">> => <<"sha">>},
                #{
                    <<"name">> => <<"pbkdf2">>,
                    <<"mac_fun">> => <<"sha">>,
                    <<"iterations">> => 10000
                }
            ]
        )
    end).

-doc "Checks that generated passwords do not accept bcrypt in the hardened profile.".
t_hardened_generated_rejects_bcrypt(_Config) ->
    emqx_common_test_helpers:with_security_profile(hardened, fun() ->
        ?assertMatch(
            {error, #{
                kind := validation_error,
                path := "authentication.1.password_hash_algorithm" ++ _
            }},
            update_authenticator(#{
                <<"autogenerate_password">> => true,
                <<"password_hash_algorithm">> => #{<<"name">> => <<"bcrypt">>}
            })
        )
    end).

update_password_hash_algorithm(Algorithm) ->
    update_authenticator(#{<<"password_hash_algorithm">> => Algorithm}).

update_authenticator(Overrides) ->
    Authenticator = #{
        <<"mechanism">> => <<"password_based">>,
        <<"backend">> => <<"built_in_database">>
    },
    emqx:update_config([authentication], [maps:merge(Authenticator, Overrides)]).
