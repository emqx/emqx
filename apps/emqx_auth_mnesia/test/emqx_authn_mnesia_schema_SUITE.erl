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

-doc "Both security profiles accept `argon2id`, with the same default parameters.".
t_argon2id_defaults(_Config) ->
    with_profiles(fun() ->
        {ok, _} = update_algorithm(#{<<"name">> => <<"argon2id">>}),
        ?assertMatch(
            [
                #{
                    autogenerate_password := false,
                    password_hash_algorithm := #{
                        name := argon2id, memory_cost := 19456, time_cost := 2, parallelism := 1
                    }
                }
            ],
            emqx:get_config([authentication])
        )
    end).

-doc "The settings accept the parameters inside the limits only, in both security profiles.".
t_argon2id_limits(_Config) ->
    with_profiles(fun() ->
        lists:foreach(
            fun({M, T, P, Expected}) ->
                Result = update_algorithm(#{
                    <<"name">> => <<"argon2id">>,
                    <<"memory_cost">> => M,
                    <<"time_cost">> => T,
                    <<"parallelism">> => P
                }),
                ?assertEqual({M, T, P, Expected}, {M, T, P, element(1, Result)})
            end,
            [
                {8, 1, 1, ok},
                {131072, 10, 16, ok},
                {7, 1, 1, error},
                {131073, 1, 1, error},
                {19456, 0, 1, error},
                {19456, 11, 1, error},
                {19456, 1, 0, error},
                {19456, 1, 17, error},
                %% At least 8 KiB for each lane.
                {32, 1, 4, ok},
                {31, 1, 4, error}
            ]
        )
    end).

with_profiles(Fun) ->
    emqx_common_test_helpers:on_exit(fun emqx_common_test_helpers:clear_security_profile/0),
    lists:foreach(
        fun(Profile) ->
            ok = emqx_common_test_helpers:set_security_profile(Profile),
            Fun()
        end,
        [legacy, hardened]
    ).

update_algorithm(Algorithm) ->
    emqx:update_config([authentication], [
        #{
            <<"mechanism">> => <<"password_based">>,
            <<"backend">> => <<"built_in_database">>,
            <<"password_hash_algorithm">> => Algorithm
        }
    ]).
