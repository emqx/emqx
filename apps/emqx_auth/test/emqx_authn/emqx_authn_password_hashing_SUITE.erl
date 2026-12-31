%%--------------------------------------------------------------------
%% Copyright (c) 2020-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_authn_password_hashing_SUITE).

-compile(nowarn_export_all).
-compile(export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("emqx_auth/include/emqx_authn.hrl").

-define(SIMPLE_HASHES, [plain, md5, sha, sha256, sha512]).

all() ->
    emqx_common_test_helpers:all(?MODULE).

groups() ->
    [].

init_per_suite(Config) ->
    Apps = emqx_cth_suite:start(
        [bcrypt, {emqx_conf, emqx_authn_test_lib:emqx_appspec()}, emqx_auth],
        #{work_dir => emqx_cth_suite:work_dir(Config)}
    ),
    [{apps, Apps} | Config].

end_per_suite(Config) ->
    ok = emqx_cth_suite:stop(?config(apps, Config)).

t_gen_salt(_Config) ->
    Algorithms =
        [#{name => Type, salt_position => suffix} || Type <- ?SIMPLE_HASHES] ++
            [#{name => bcrypt, salt_rounds => 10}],

    lists:foreach(
        fun(Algorithm) ->
            Salt = emqx_authn_password_hashing:gen_salt(Algorithm),
            ct:pal("gen_salt(~p): ~p", [Algorithm, Salt]),
            ?assert(is_binary(Salt))
        end,
        Algorithms
    ).

t_init(_Config) ->
    Algorithms =
        [#{name => Type, salt_position => suffix} || Type <- ?SIMPLE_HASHES] ++
            [#{name => bcrypt, salt_rounds => 10}],

    lists:foreach(
        fun(Algorithm) ->
            ok = emqx_authn_password_hashing:init(Algorithm)
        end,
        Algorithms
    ).

t_check_password(_Config) ->
    lists:foreach(
        fun test_check_password/1,
        hash_examples()
    ).

test_check_password(
    #{
        password_hash := Hash,
        salt := Salt,
        password := Password,
        password_hash_algorithm := Algorithm
    } = Sample
) ->
    ct:pal("t_check_password sample: ~p", [Sample]),
    true = emqx_authn_password_hashing:check_password(Algorithm, Salt, Hash, Password),
    false = emqx_authn_password_hashing:check_password(Algorithm, Salt, Hash, <<"wrongpass">>).

t_hash(_Config) ->
    lists:foreach(
        fun test_hash/1,
        hash_examples()
    ).

%% Checks that every algorithm map round-trips through its stored record form.
t_algorithm_storage_encoding(_Config) ->
    Algorithms = [
        #{name => sha256, salt_position => disable},
        #{name => bcrypt, salt_rounds => 10},
        #{name => pbkdf2, mac_fun => sha256, iterations => 600000},
        #{name => pbkdf2, mac_fun => sha512, iterations => 220000, dk_length => 64},
        #{name => argon2id, memory_cost => 19456, time_cost => 2, parallelism => 1}
    ],
    Encoded = [
        #simple{name = sha256, salt_position = disable},
        #bcrypt{salt_rounds = 10},
        #pbkdf2{mac_fun = sha256, iterations = 600000},
        #pbkdf2{mac_fun = sha512, iterations = 220000, dk_length = 64},
        #argon2id{memory_cost = 19456, time_cost = 2, parallelism = 1}
    ],
    ?assertEqual(Encoded, lists:map(fun emqx_authn_password_hashing:encode/1, Algorithms)),
    ?assertEqual(Algorithms, lists:map(fun emqx_authn_password_hashing:decode/1, Encoded)).

test_hash(
    #{
        password := Password,
        password_hash_algorithm := Algorithm
    } = Sample
) ->
    ct:pal("t_hash sample: ~p", [Sample]),
    {Hash, Salt} = emqx_authn_password_hashing:hash(Algorithm, Password),
    true = emqx_authn_password_hashing:check_password(Algorithm, Salt, Hash, Password).

hash_examples() ->
    [
        #{
            password_hash => <<"plainsalt">>,
            salt => <<"salt">>,
            password => <<"plain">>,
            password_hash_algorithm => #{
                name => plain,
                salt_position => suffix
            }
        },
        #{
            password_hash => <<"1bc29b36f623ba82aaf6724fd3b16718">>,
            salt => <<"salt">>,
            password => <<"md5">>,
            password_hash_algorithm => #{
                name => md5,
                salt_position => disable
            }
        },
        #{
            password_hash => <<"c665d4c0a9e5498806b7d9fd0b417d272853660e">>,
            salt => <<"salt">>,
            password => <<"sha">>,
            password_hash_algorithm => #{
                name => sha,
                salt_position => prefix
            }
        },
        #{
            password_hash => <<"ac63a624e7074776d677dd61a003b8c803eb11db004d0ec6ae032a5d7c9c5caf">>,
            salt => <<"salt">>,
            password => <<"sha256">>,
            password_hash_algorithm => #{
                name => sha256,
                salt_position => prefix
            }
        },
        #{
            password_hash => <<
                "a1509ab67bfacbad020927b5ac9d91e9100a82e33a0ebb01459367ce921c0aa8"
                "157aa5652f94bc84fa3babc08283e44887d61c48bcf8ad7bcb3259ee7d0eafcd"
            >>,
            salt => <<"salt">>,
            password => <<"sha512">>,
            password_hash_algorithm => #{
                name => sha512,
                salt_position => prefix
            }
        },
        #{
            password_hash => <<"$2b$12$wtY3h20mUjjmeaClpqZVveDWGlHzCGsvuThMlneGHA7wVeFYyns2u">>,
            salt => <<"$2b$12$wtY3h20mUjjmeaClpqZVve">>,
            password => <<"bcrypt">>,

            password_hash_algorithm => #{
                name => bcrypt,
                salt_rounds => 10
            }
        },

        #{
            password_hash => <<
                "01dbee7f4a9e243e988b62c73cda935d"
                "a05378b93244ec8f48a99e61ad799d86"
            >>,
            salt => <<"ATHENA.MIT.EDUraeburn">>,
            password => <<"password">>,

            password_hash_algorithm => #{
                name => pbkdf2,
                iterations => 2,
                dk_length => 32,
                mac_fun => sha
            }
        },
        #{
            password_hash => <<"01dbee7f4a9e243e988b62c73cda935da05378b9">>,
            salt => <<"ATHENA.MIT.EDUraeburn">>,
            password => <<"password">>,

            password_hash_algorithm => #{
                name => pbkdf2,
                iterations => 2,
                mac_fun => sha
            }
        },
        #{
            password_hash =>
                <<"$argon2id$v=19$m=256,t=1,p=1$MDEyMzQ1Njc4OWFiY2RlZg$mrtrnY8TKMWRex38aBZfeWwFlTzf/2+DfME1FX2gNEg">>,
            salt => <<>>,
            password => <<"argon2id">>,
            password_hash_algorithm => #{
                name => argon2id,
                memory_cost => 256,
                time_cost => 1,
                parallelism => 1
            }
        }
    ].

t_plain_password_case_sensitive(_Config) ->
    Algorithm = #{name => plain, salt_position => disable},
    Password = <<"password">>,
    {Hash, Salt} = emqx_authn_password_hashing:hash(Algorithm, Password),
    true = emqx_authn_password_hashing:check_password(Algorithm, Salt, Hash, Password),
    false = emqx_authn_password_hashing:check_password(Algorithm, Salt, Hash, <<"PASSWORD">>),
    false = emqx_authn_password_hashing:check_password(Algorithm, Salt, Hash, <<"Password">>).

t_pbkdf2_schema(_Config) ->
    Config = fun(Iterations) ->
        #{
            <<"pbkdf2">> => #{
                <<"name">> => <<"pbkdf2">>,
                <<"mac_fun">> => <<"sha">>,
                <<"iterations">> => Iterations
            }
        }
    end,

    ?assertException(
        throw,
        {emqx_authn_password_hashing, _},
        hocon_tconf:check_plain(emqx_authn_password_hashing, Config(0), #{}, [pbkdf2])
    ),
    ?assertException(
        throw,
        {emqx_authn_password_hashing, _},
        hocon_tconf:check_plain(emqx_authn_password_hashing, Config(-1), #{}, [pbkdf2])
    ),
    ?assertMatch(
        #{<<"pbkdf2">> := _},
        hocon_tconf:check_plain(emqx_authn_password_hashing, Config(1), #{}, [pbkdf2])
    ).

-doc """
Checks Argon2id strings with different parameters, salt lengths and hash lengths. OpenSSL created
them, so this compares two implementations. The settings only have the name, as for the external
databases.
""".
t_argon2id_vectors(_Config) ->
    lists:foreach(
        fun(Hash) ->
            ?assert(check_argon2id(Hash, <<"pw-Secret1">>)),
            ?assertNot(check_argon2id(Hash, <<"pw-Secret2">>)),
            ?assertNot(check_argon2id(Hash, <<>>)),
            ?assertNot(check_argon2id(Hash, undefined))
        end,
        [
            <<"$argon2id$v=19$m=19456,t=2,p=1$c29tZXNhbHQxNmJ5dGVzIQ$49d+Q46PBOrtbEFOGNwN4UnaifQMJXGT32d8Ra/esUw">>,
            <<"$argon2id$v=19$m=65536,t=4,p=1$MDEyMzQ1Njc4OWFiY2RlZg$anA0INFFBzS4m00xNXKFgRZGUBwKKggYcdd2BoFF6UI">>,
            <<"$argon2id$v=19$m=102400,t=2,p=8$MDEyMzQ1Njc4OWFiY2RlZg$MbBCJrPhYQA32rDID+Bw6siDnltUOQpZjU+YGeF6k78">>,
            <<"$argon2id$v=19$m=64,t=3,p=4$c2FsdHNhbHQ$pjr2GKGjDtQ22DpqwJcPPA">>,
            <<"$argon2id$v=19$m=128,t=1,p=16$AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gISIjJCUmJygpKissLS4vMDEyMzQ1Njc4OTo7PD0+Pw$iZIyI1EHNwBD+rEZNzWRt0cjtl4ZxZSSVWPAbI8mfpqIlcl5a4SxGq7hx5z8ouzPZalDaNj9QIB0D3Lwjhp84A">>
        ]
    ).

-doc "A new Argon2id hash has the parameters of the settings, a random salt, and no `salt` value.".
t_argon2id_hash(_Config) ->
    Algorithm = #{name => argon2id, memory_cost => 32, time_cost => 3, parallelism => 4},
    {Hash1, Salt1} = emqx_authn_password_hashing:hash(Algorithm, <<"p">>),
    {Hash2, _} = emqx_authn_password_hashing:hash(Algorithm, <<"p">>),
    ?assertEqual(<<>>, Salt1),
    ?assertNotEqual(Hash1, Hash2),
    {ok, Parsed} = emqx_authn_argon2id:parse(Hash1),
    ?assertMatch(#{memory_cost := 32, time_cost := 3, parallelism := 4}, Parsed),
    ?assertEqual(16, byte_size(maps:get(salt, Parsed))),
    ?assertEqual(32, byte_size(maps:get(hash, Parsed))).

-doc "The parser accepts each limit and refuses the next value.".
t_argon2id_limits(_Config) ->
    lists:foreach(
        fun({Expected, Overrides}) ->
            ?assertEqual({Expected, Overrides}, {parse_argon2id(Overrides), Overrides})
        end,
        [
            {ok, #{m => 131072}},
            {memory_cost_out_of_range, #{m => 131073}},
            {memory_cost_out_of_range, #{m => 1048576}},
            {ok, #{m => 8}},
            {memory_cost_out_of_range, #{m => 7}},
            {memory_cost_out_of_range, #{m => 0}},
            {ok, #{m => 32, p => 4}},
            {memory_cost_out_of_range, #{m => 31, p => 4}},
            {ok, #{t => 1}},
            {ok, #{t => 10}},
            {time_cost_out_of_range, #{t => 0}},
            {time_cost_out_of_range, #{t => 11}},
            {ok, #{p => 16}},
            {parallelism_out_of_range, #{p => 0}},
            {parallelism_out_of_range, #{p => 17}},
            {ok, #{salt => 8}},
            {ok, #{salt => 64}},
            {salt_length_out_of_range, #{salt => 7}},
            {salt_length_out_of_range, #{salt => 65}},
            {ok, #{hash => 16}},
            {ok, #{hash => 64}},
            {hash_length_out_of_range, #{hash => 15}},
            {hash_length_out_of_range, #{hash => 65}}
        ]
    ).

-doc "The parser refuses other Argon2 types, other versions and each deviation from the format.".
t_argon2id_malformed(_Config) ->
    S = <<"MDEyMzQ1Njc4OWFiY2RlZg">>,
    H = <<"mrtrnY8TKMWRex38aBZfeWwFlTzf/2+DfME1FX2gNEg">>,
    Good = <<"$argon2id$v=19$m=256,t=1,p=1$", S/binary, "$", H/binary>>,
    ?assertMatch({ok, _}, emqx_authn_argon2id:parse(Good)),
    lists:foreach(
        fun({Reason, String}) ->
            ?assertEqual({{error, Reason}, String}, {emqx_authn_argon2id:parse(String), String}),
            ?assertNot(check_argon2id(String, <<"argon2id">>))
        end,
        [
            {not_argon2id, <<>>},
            {not_argon2id, null},
            {not_argon2id, <<"5f4dcc3b5aa765d61d8327deb882cf99">>},
            {not_argon2id, <<"$argon2i$v=19$m=256,t=1,p=1$", S/binary, "$", H/binary>>},
            {not_argon2id, <<"$argon2d$v=19$m=256,t=1,p=1$", S/binary, "$", H/binary>>},
            {not_argon2id, <<" ", Good/binary>>},
            {unsupported_version, <<"$argon2id$v=16$m=256,t=1,p=1$", S/binary, "$", H/binary>>},
            {unsupported_version, <<"$argon2id$v=13$m=256,t=1,p=1$", S/binary, "$", H/binary>>},
            {invalid_format, <<"$argon2id$m=256,t=1,p=1$", S/binary, "$", H/binary>>},
            {invalid_format, <<"$argon2id$v=19$m=256,t=1,p=1$", S/binary>>},
            {invalid_format, <<Good/binary, "$">>},
            {invalid_parameters, <<"$argon2id$v=19$t=1,m=256,p=1$", S/binary, "$", H/binary>>},
            {invalid_parameters, <<"$argon2id$v=19$m=256,t=1$", S/binary, "$", H/binary>>},
            {invalid_parameters,
                <<"$argon2id$v=19$m=256,t=1,p=1,data=AAAA$", S/binary, "$", H/binary>>},
            {invalid_parameters, <<"$argon2id$v=19$m=0256,t=1,p=1$", S/binary, "$", H/binary>>},
            {invalid_parameters, <<"$argon2id$v=19$m=+256,t=1,p=1$", S/binary, "$", H/binary>>},
            {invalid_parameters, <<"$argon2id$v=19$m=-256,t=1,p=1$", S/binary, "$", H/binary>>},
            {invalid_parameters, <<"$argon2id$v=19$m=,t=1,p=1$", S/binary, "$", H/binary>>},
            {invalid_parameters,
                <<"$argon2id$v=19$m=", (binary:copy(<<"9">>, 100000))/binary, ",t=1,p=1$", S/binary,
                    "$", H/binary>>},
            {invalid_salt, <<"$argon2id$v=19$m=256,t=1,p=1$", S/binary, "==$", H/binary>>},
            {invalid_salt, <<"$argon2id$v=19$m=256,t=1,p=1$*", S/binary, "$", H/binary>>},
            {invalid_hash, <<Good/binary, "=">>},
            {invalid_hash, <<Good/binary, "\n">>},
            %% The last character has unused bits that are not zero.
            {invalid_hash,
                <<"$argon2id$v=19$m=256,t=1,p=1$", S/binary,
                    "$mrtrnY8TKMWRex38aBZfeWwFlTzf/2+DfME1FX2gNEh">>}
        ]
    ).

-doc """
EMQX refuses a string outside the limits before it calls the Argon2 library, so the memory is not
allocated. The log has the reason and not the hash.
""".
t_argon2id_refused_before_allocation(_Config) ->
    Hash = <<"$argon2id$v=19$m=1048576,t=1,p=1$MDEyMzQ1Njc4OWFiY2RlZg$mrtrnY8TKMWRex38aBZfeQ">>,
    ok = meck:new(emqx_authn_argon2id_limiter, [passthrough, no_link]),
    %% Start a new throttling period, other cases log the same message.
    emqx_log_throttler ! refresh,
    _ = sys:get_state(emqx_log_throttler),
    try
        Logs = emqx_cth_log_capture:capture(fun() ->
            ?assertNot(check_argon2id(Hash, <<"p">>))
        end),
        ?assertEqual(0, meck:num_calls(emqx_authn_argon2id_limiter, run, '_')),
        ?assertMatch(
            [#{cause := invalid_password_hash, reason := memory_cost_out_of_range}],
            [M || #{msg := argon2id_password_check_failed} = M <- Logs]
        ),
        ?assertEqual(nomatch, string:find(io_lib:format("~0p", [Logs]), "mrtrnY8TKMWRex38aBZfeQ"))
    after
        meck:unload(emqx_authn_argon2id_limiter)
    end.

-doc "A check that cannot run is not a wrong password.".
t_argon2id_check_failure(_Config) ->
    Hash = <<"$argon2id$v=19$m=256,t=1,p=1$MDEyMzQ1Njc4OWFiY2RlZg$mrtrnY8TKMWRex38aBZfeQ">>,
    ok = meck:new(emqx_authn_argon2id_limiter, [passthrough, no_link]),
    try
        lists:foreach(
            fun(Result) ->
                ok = meck:expect(emqx_authn_argon2id_limiter, run, fun(_, 5000) -> Result end),
                ?assertEqual({error, server_busy}, check_argon2id(Hash, <<"p">>))
            end,
            [
                {error, server_busy},
                {error, argon2id_limiter_down},
                {ok, {error, memory_allocation_error}}
            ]
        )
    after
        meck:unload(emqx_authn_argon2id_limiter)
    end.

check_argon2id(Hash, Password) ->
    emqx_authn_password_hashing:check_password(#{name => argon2id}, <<>>, Hash, Password).

%% Builds a string from the parameters and the lengths of the salt and the hash.
parse_argon2id(Overrides) ->
    #{m := M, t := T, p := P, salt := SaltLen, hash := HashLen} =
        maps:merge(#{m => 256, t => 1, p => 1, salt => 16, hash => 32}, Overrides),
    Encode = fun(Len) -> base64:encode(crypto:strong_rand_bytes(Len), #{padding => false}) end,
    String = iolist_to_binary(
        io_lib:format(
            "$argon2id$v=19$m=~b,t=~b,p=~b$~s$~s", [M, T, P, Encode(SaltLen), Encode(HashLen)]
        )
    ),
    case emqx_authn_argon2id:parse(String) of
        {ok, #{memory_cost := M, time_cost := T, parallelism := P}} -> ok;
        {error, Reason} -> Reason
    end.
