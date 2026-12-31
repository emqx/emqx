%%--------------------------------------------------------------------
%% Copyright (c) 2023-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_conf_cli_SUITE).

-compile(nowarn_export_all).
-compile(export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("snabbkaffe/include/snabbkaffe.hrl").

-import(emqx_config_SUITE, [prepare_conf_file/3]).

-define(READONLY_ROOT_KEYS, [rpc, node]).

all() ->
    emqx_common_test_helpers:all(?MODULE).

init_per_suite(Config) ->
    Apps = emqx_cth_suite:start(
        [
            {emqx, #{
                before_start => fun(App, AppOpts) ->
                    ok = emqx_config:add_allowed_namespaced_config_root(<<"mqtt">>),
                    emqx_cth_suite:inhibit_config_loader(App, AppOpts)
                end
            }},
            emqx_conf,
            emqx_auth_redis,
            emqx_schema_registry,
            emqx_auth,
            emqx_management
        ],
        #{
            work_dir => emqx_cth_suite:work_dir(Config)
        }
    ),
    [{apps, Apps} | Config].

end_per_suite(Config) ->
    Apps = ?config(apps, Config),
    emqx_cth_suite:stop(Apps),
    ok.

t_load_config(Config) ->
    Authz = authorization,
    Conf = emqx_conf:get_raw([Authz]),
    ?assertEqual(
        [emqx_authz_schema:default_authz()],
        maps:get(<<"sources">>, Conf)
    ),
    %% set sources to []
    ConfBin = hocon_pp:do(#{<<"authorization">> => #{<<"sources">> => []}}, #{}),
    ConfFile = prepare_conf_file(?FUNCTION_NAME, ConfBin, Config),
    ok = emqx_conf_cli:conf(["load", "--replace", ConfFile]),
    ?assertMatch(#{<<"sources">> := []}, emqx_conf:get_raw([Authz])),

    ConfBin0 = hocon_pp:do(#{<<"authorization">> => Conf#{<<"sources">> => []}}, #{}),
    ConfFile0 = prepare_conf_file(?FUNCTION_NAME, ConfBin0, Config),
    ok = emqx_conf_cli:conf(["load", "--replace", ConfFile0]),
    ?assertEqual(Conf#{<<"sources">> => []}, emqx_conf:get_raw([Authz])),

    %% remove sources, it will reset to default file source.
    ConfBin1 = hocon_pp:do(#{<<"authorization">> => maps:remove(<<"sources">>, Conf)}, #{}),
    ConfFile1 = prepare_conf_file(?FUNCTION_NAME, ConfBin1, Config),
    ok = emqx_conf_cli:conf(["load", "--replace", ConfFile1]),
    Default = [emqx_authz_schema:default_authz()],
    ?assertEqual(Conf#{<<"sources">> => Default}, emqx_conf:get_raw([Authz])),
    %% reset
    ConfBin2 = hocon_pp:do(#{<<"authorization">> => Conf}, #{}),
    ConfFile2 = prepare_conf_file(?FUNCTION_NAME, ConfBin2, Config),
    ok = emqx_conf_cli:conf(["load", "--replace", ConfFile2]),
    ?assertEqual(
        Conf#{<<"sources">> => [emqx_authz_schema:default_authz()]},
        emqx_conf:get_raw([Authz])
    ),
    ?assertMatch({error, #{cause := not_a_file}}, emqx_conf_cli:conf(["load", "non-exist-file"])),
    EmptyFile = "empty_file.conf",
    ok = file:write_file(EmptyFile, <<>>),
    ?assertMatch({error, #{cause := empty_hocon_file}}, emqx_conf_cli:conf(["load", EmptyFile])),
    ok = file:delete(EmptyFile),
    ok.

t_remove_config(Config) ->
    Conf0 = #{
        <<"zones">> => #{<<"my-zone">> => #{<<"mqtt">> => #{<<"keepalive_multiplier">> => 10}}}
    },
    ConfBin0 = hocon_pp:do(Conf0, #{}),
    ConfFile0 = prepare_conf_file(?FUNCTION_NAME, ConfBin0, Config),
    ok = emqx_conf_cli:conf(["load", "--replace", ConfFile0]),
    %% Sanity check
    ?assertMatch(
        #{<<"mqtt">> := #{<<"keepalive_multiplier">> := 10}},
        emqx_conf:get_raw([<<"zones">>, <<"my-zone">>])
    ),
    ?assertMatch(ok, emqx_conf_cli:conf(["remove", "zones.my-zone"])),
    ?assertMatch(not_found, emqx_conf:get_raw([<<"zones">>, <<"my-zone">>], not_found)),
    ok.

t_conflict_mix_conf(Config) ->
    AuthNInit = emqx_conf:get_raw([authentication]),
    Redis = #{
        <<"backend">> => <<"redis">>,
        <<"database">> => 0,
        <<"password_hash_algorithm">> =>
            #{<<"name">> => <<"sha256">>, <<"salt_position">> => <<"prefix">>},
        <<"pool_size">> => 8,
        <<"cmd">> => <<"HMGET mqtt_user:${username} password_hash salt">>,
        <<"enable">> => false,
        <<"mechanism">> => <<"password_based">>,
        %% password_hash_algorithm {name = sha256, salt_position = suffix}
        <<"redis_type">> => <<"single">>,
        <<"server">> => <<"127.0.0.1:6379">>,
        <<"precondition">> => <<>>
    },
    AuthN = #{<<"authentication">> => [Redis]},
    ConfBin = hocon_pp:do(AuthN, #{}),
    ConfFile = prepare_conf_file(?FUNCTION_NAME, ConfBin, Config),
    %% init with redis sources
    ok = emqx_conf_cli:conf(["load", "--replace", ConfFile]),
    [RedisRaw] = emqx_conf:get_raw([authentication]),
    ?assertEqual(
        lists:sort(maps:to_list(Redis)),
        lists:sort(maps:to_list(maps:remove(<<"ssl">>, RedisRaw))),
        {Redis, RedisRaw}
    ),
    %% change redis type from single to cluster
    %% the server field will become servers field
    RedisCluster = maps:without([<<"server">>, <<"database">>], Redis#{
        <<"redis_type">> => cluster,
        <<"servers">> => [<<"127.0.0.1:6379">>]
    }),
    AuthN1 = AuthN#{<<"authentication">> => [RedisCluster]},
    ConfBin1 = hocon_pp:do(AuthN1, #{}),
    ConfFile1 = prepare_conf_file(?FUNCTION_NAME, ConfBin1, Config),
    {error, Reason} = emqx_conf_cli:conf(["load", "--merge", ConfFile1]),
    ?assertNotEqual(
        nomatch,
        binary:match(
            Reason,
            [<<"Tips: There may be some conflicts in the new configuration under">>]
        ),
        Reason
    ),
    %% use replace to change redis type from single to cluster
    ?assertMatch(ok, emqx_conf_cli:conf(["load", "--replace", ConfFile1])),
    %% clean up
    ConfBinInit = hocon_pp:do(#{<<"authentication">> => AuthNInit}, #{}),
    ConfFileInit = prepare_conf_file(?FUNCTION_NAME, ConfBinInit, Config),
    ok = emqx_conf_cli:conf(["load", "--replace", ConfFileInit]),
    ok.

t_config_handler_hook_failed(Config) ->
    Listeners =
        #{
            <<"listeners">> => #{
                <<"ssl">> => #{
                    <<"default">> => #{
                        <<"ssl_options">> => #{
                            <<"keyfile">> => <<"">>
                        }
                    }
                }
            }
        },
    ConfBin = hocon_pp:do(Listeners, #{}),
    ConfFile = prepare_conf_file(?FUNCTION_NAME, ConfBin, Config),
    {error, Reason} = emqx_conf_cli:conf(["load", "--merge", ConfFile]),
    %% the hook failed with empty keyfile
    ?assertEqual(
        nomatch,
        binary:match(Reason, [
            <<"Tips: There may be some conflicts in the new configuration under">>
        ]),
        Reason
    ),
    ?assertNotEqual(
        nomatch,
        binary:match(Reason, [
            <<"{bad_ssl_config,#{reason => pem_file_path_or_string_is_required">>
        ]),
        Reason
    ),
    ok.

t_load_readonly(Config) ->
    Base0 = base_conf(),
    Mqtt = #{<<"mqtt">> => emqx_conf:get_raw([mqtt])},
    lists:foreach(
        fun(Key) ->
            KeyBin = atom_to_binary(Key),
            Conf = emqx_conf:get_raw([Key]),
            ConfBin0 = hocon_pp:do(maps:merge(Mqtt, #{KeyBin => Conf}), #{}),
            ConfFile0 = prepare_conf_file(?FUNCTION_NAME, ConfBin0, Config),
            Msg = iolist_to_binary(
                io_lib:format(
                    "Cannot update read-only key '~s'.", [KeyBin]
                )
            ),
            ?assertEqual(
                {error, Msg},
                emqx_conf_cli:conf(["load", ConfFile0]),
                ConfFile0
            ),
            %% reload etc/emqx.conf changed readonly keys
            Base1 = maps:merge(Base0, Mqtt),
            ConfBin1 = hocon_pp:do(Base1#{KeyBin => changed(Key)}, #{}),
            ConfFile1 = prepare_conf_file(?FUNCTION_NAME, ConfBin1, Config),
            application:set_env(emqx, config_files, [ConfFile1]),
            ?assertMatch(ok, emqx_conf_cli:conf(["reload"])),
            %% Don't update readonly key
            ?assertEqual(Conf, emqx_conf:get_raw([Key]))
        end,
        ?READONLY_ROOT_KEYS
    ),
    ok.

t_error_schema_check(Config) ->
    Base = #{
        %% bad multiplier
        <<"mqtt">> => #{<<"keepalive_multiplier">> => -1},
        <<"zones">> => #{<<"my-zone">> => #{<<"mqtt">> => #{<<"keepalive_multiplier">> => 10}}}
    },
    ConfBin0 = hocon_pp:do(Base, #{}),
    ConfFile0 = prepare_conf_file(?FUNCTION_NAME, ConfBin0, Config),
    ?assertMatch({error, _}, emqx_conf_cli:conf(["load", ConfFile0])),
    %% zones is not updated because of error
    ?assertEqual(#{}, emqx_config:get_raw([zones])),
    ok.

t_reload_etc_emqx_conf_not_persistent(Config) ->
    Mqtt = emqx_conf:get_raw([mqtt]),
    Base = base_conf(),
    Conf = Base#{<<"mqtt">> => Mqtt#{<<"keepalive_multiplier">> => 3}},
    ConfBin = hocon_pp:do(Conf, #{}),
    ConfFile = prepare_conf_file(?FUNCTION_NAME, ConfBin, Config),
    application:set_env(emqx, config_files, [ConfFile]),
    ok = emqx_conf_cli:conf(["reload"]),
    ?assertEqual(3, emqx:get_config([mqtt, keepalive_multiplier])),
    ?assertNotEqual(
        3,
        emqx_utils_maps:deep_get(
            [<<"mqtt">>, <<"keepalive_multiplier">>],
            emqx_config:read_override_conf(#{}),
            undefined
        )
    ),
    ok.

-doc """
`conf reload` that fails to update a root on the local node prints the
effective config, the attempted config and the reason, and returns an error.
""".
t_reload_local_update_error(Config) ->
    Listeners = #{
        <<"listeners">> => #{
            <<"ssl">> => #{<<"default">> => #{<<"ssl_options">> => #{<<"keyfile">> => <<"">>}}}
        }
    },
    ConfBin = hocon_pp:do(maps:merge(base_conf(), Listeners), #{}),
    ConfFile = prepare_conf_file(?FUNCTION_NAME, ConfBin, Config),
    application:set_env(emqx, config_files, [ConfFile]),
    {Res, Prints} = capture(fun() -> emqx_conf_cli:conf(["reload"]) end),
    ?assertMatch({error, [{<<"listeners">>, {error, _}}]}, Res),
    Output = iolist_to_binary(Prints),
    ?assertNotEqual(nomatch, binary:match(Output, <<"The effective configurations:">>), Output),
    ?assertNotEqual(nomatch, binary:match(Output, <<"Try to merge with:">>), Output),
    ?assertNotEqual(
        nomatch, binary:match(Output, <<"Can't merge the new configurations!">>), Output
    ),
    ?assertNotEqual(
        nomatch, binary:match(Output, <<"pem_file_path_or_string_is_required">>), Output
    ),
    ok.

-doc """
`conf reload` that updates a root on the local node reports the node name,
not `cluster`.
""".
t_reload_local_update_ok_prints_node(Config) ->
    Mqtt = emqx_conf:get_raw([mqtt]),
    Conf = (base_conf())#{<<"mqtt">> => Mqtt},
    ConfFile = prepare_conf_file(?FUNCTION_NAME, hocon_pp:do(Conf, #{}), Config),
    application:set_env(emqx, config_files, [ConfFile]),
    {Res, Prints} = capture(fun() -> emqx_conf_cli:conf(["reload"]) end),
    ?assertEqual(ok, Res),
    Output = iolist_to_binary(Prints),
    Expected = iolist_to_binary(io_lib:format("load mqtt on ~p ok", [node()])),
    ?assertNotEqual(nomatch, binary:match(Output, Expected), Output),
    ?assertEqual(nomatch, binary:match(Output, <<"on cluster ok">>), Output),
    ok.

-doc """
`conf reload` that fails to update `cluster.links` on the local node prints
the formatted error and returns it.
""".
t_reload_local_cluster_links_error(Config) ->
    ok = emqx_config_handler:add_handler([cluster, links], ?MODULE),
    try
        Base = base_conf(),
        Cluster = maps:get(<<"cluster">>, Base),
        Conf = Base#{<<"cluster">> => Cluster#{<<"links">> => []}},
        ConfFile = prepare_conf_file(?FUNCTION_NAME, hocon_pp:do(Conf, #{}), Config),
        application:set_env(emqx, config_files, [ConfFile]),
        {Res, Prints} = capture(fun() -> emqx_conf_cli:conf(["reload"]) end),
        ?assertMatch({error, <<_/binary>>}, Res),
        Output = iolist_to_binary(Prints),
        ?assertNotEqual(nomatch, binary:match(Output, <<"Root key: cluster.links">>), Output),
        ?assertNotEqual(nomatch, binary:match(Output, <<"rejected_by_test">>), Output)
    after
        emqx_config_handler:remove_handler([cluster, links])
    end.

t_update_cluster_readonly(Config) ->
    ConfBin = hocon_pp:do(
        #{
            %% NOTE: Initially from `emqx_cluster_link_config_SUITE`, thus `links`.
            <<"cluster">> => #{
                <<"links">> => [],
                <<"autoclean">> => <<"12h">>
            }
        },
        #{}
    ),
    ConfFile = prepare_conf_file(?FUNCTION_NAME, ConfBin, Config),
    ?assertMatch(
        {error, <<"Cannot update read-only key 'cluster.autoclean'.">>},
        emqx_conf_cli:conf(["load", ConfFile])
    ).

-doc """
Loading one listener field with `--merge` keeps the other stored fields of
that listener, and applies the loaded field.
""".
t_merge_keeps_omitted_listener_fields(Config) ->
    Path = [listeners, tcp, merge_test],
    Listener = #{
        <<"enable">> => false,
        <<"bind">> => <<"127.0.0.1:31883">>,
        <<"parse_unit">> => <<"chunk">>,
        <<"acceptors">> => 4,
        <<"max_connections">> => 100
    },
    ok = load_conf(merge, listener_conf(Listener), Config),
    ok = load_conf(
        merge,
        listener_conf(#{<<"tcp_options">> => #{<<"active_n">> => 50}}),
        Config
    ),
    ?assertMatch(
        #{
            bind := {{127, 0, 0, 1}, 31883},
            parse_unit := chunk,
            acceptors := 4,
            max_connections := 100,
            tcp_options := #{active_n := 50}
        },
        emqx_conf:get(Path)
    ),
    {ok, _} = emqx_conf:remove(Path, #{override_to => cluster}),
    ok.

-doc """
Loading one `mqtt` field with `--merge` keeps the other stored `mqtt` fields.
Loading the same file with `--replace` resets the omitted fields to defaults.
""".
t_merge_keeps_omitted_mqtt_fields(Config) ->
    MqttInit = emqx_conf:get_raw([mqtt]),
    ok = load_conf(
        merge,
        #{<<"mqtt">> => #{<<"idle_timeout">> => <<"30s">>, <<"max_inflight">> => 64}},
        Config
    ),
    OneField = #{<<"mqtt">> => #{<<"max_packet_size">> => <<"2MB">>}},
    ok = load_conf(merge, OneField, Config),
    ?assertMatch(
        #{idle_timeout := 30_000, max_inflight := 64, max_packet_size := 2_097_152},
        emqx_conf:get([mqtt])
    ),
    ok = load_conf(replace, OneField, Config),
    ?assertMatch(
        #{idle_timeout := 15_000, max_inflight := 32, max_packet_size := 2_097_152},
        emqx_conf:get([mqtt])
    ),
    ok = load_conf(replace, #{<<"mqtt">> => MqttInit}, Config),
    ok.

-doc """
Loading one `authorization` field with `--merge` keeps the other stored
`authorization` fields and the stored sources.
""".
t_merge_keeps_omitted_authz_fields(Config) ->
    AuthzInit = emqx_conf:get_raw([authorization]),
    [FileSource] = maps:get(<<"sources">>, AuthzInit),
    Authz = AuthzInit#{
        <<"deny_action">> => <<"disconnect">>,
        <<"cache">> => #{<<"max_size">> => 64},
        <<"sources">> => [FileSource#{<<"enable">> => false}]
    },
    ok = load_conf(replace, #{<<"authorization">> => Authz}, Config),
    ok = load_conf(merge, #{<<"authorization">> => #{<<"no_match">> => <<"deny">>}}, Config),
    ?assertMatch(
        #{
            no_match := deny,
            deny_action := disconnect,
            cache := #{max_size := 64},
            sources := [#{type := file, enable := false}]
        },
        emqx_conf:get([authorization])
    ),
    ok = load_conf(replace, #{<<"authorization">> => AuthzInit}, Config),
    ok.

-doc """
Loading an authenticator with `--merge` keeps the stored fields that the
loaded authenticator omits, and applies the loaded fields.
""".
t_merge_keeps_omitted_authn_fields(Config) ->
    AuthNInit = emqx_conf:get_raw([authentication]),
    Redis = #{
        <<"backend">> => <<"redis">>,
        <<"mechanism">> => <<"password_based">>,
        <<"enable">> => false,
        <<"redis_type">> => <<"single">>,
        <<"server">> => <<"127.0.0.1:6379">>,
        <<"cmd">> => <<"HMGET mqtt_user:${username} password_hash salt">>
    },
    ok = load_conf(replace, #{<<"authentication">> => [Redis#{<<"pool_size">> => 4}]}, Config),
    NewCmd = <<"HMGET mqtt_user:${clientid} password_hash salt">>,
    ok = load_conf(merge, #{<<"authentication">> => [Redis#{<<"cmd">> => NewCmd}]}, Config),
    ?assertMatch(
        [#{<<"pool_size">> := 4, <<"cmd">> := NewCmd}],
        emqx_conf:get_raw([authentication])
    ),
    ok = load_conf(replace, #{<<"authentication">> => AuthNInit}, Config),
    ok.

-doc """
Loading a field under its alias name with `--merge` overrides the stored
value under the canonical name.
""".
t_merge_alias_over_stored_field(Config) ->
    Path = [listeners, tcp, merge_test],
    Listener = #{<<"enable">> => true, <<"bind">> => <<"127.0.0.1:31884">>},
    ok = load_conf(merge, listener_conf(Listener), Config),
    ?assertMatch(#{enable := true}, emqx_conf:get(Path)),
    ok = load_conf(merge, listener_conf(#{<<"enabled">> => false}), Config),
    ?assertMatch(#{enable := false}, emqx_conf:get(Path)),
    ?assertNot(maps:is_key(<<"enabled">>, emqx_conf:get_raw(Path))),
    {ok, _} = emqx_conf:remove(Path, #{override_to => cluster}),
    ok.

-doc """
Loading `authentication` as a single object with `--merge` merges it
into the stored authenticator list.
""".
t_merge_authn_object_form(Config) ->
    AuthNInit = emqx_conf:get_raw([authentication]),
    Redis = #{
        <<"backend">> => <<"redis">>,
        <<"mechanism">> => <<"password_based">>,
        <<"enable">> => false,
        <<"redis_type">> => <<"single">>,
        <<"server">> => <<"127.0.0.1:6379">>,
        <<"cmd">> => <<"HMGET mqtt_user:${username} password_hash salt">>
    },
    ok = load_conf(replace, #{<<"authentication">> => [Redis#{<<"pool_size">> => 4}]}, Config),
    NewCmd = <<"HMGET mqtt_user:${clientid} password_hash salt">>,
    ok = load_conf(merge, #{<<"authentication">> => Redis#{<<"cmd">> => NewCmd}}, Config),
    ?assertMatch(
        [#{<<"pool_size">> := 4, <<"cmd">> := NewCmd}],
        emqx_conf:get_raw([authentication])
    ),
    ok = load_conf(replace, #{<<"authentication">> => AuthNInit}, Config),
    ok.

-doc """
Loading one field of a union member with `--merge` keeps the stored
fields that select the member (issue #17552, `schema_registry` schemas).
""".
t_merge_union_member_without_selector(Config) ->
    Path = [schema_registry, schemas, <<"merge_test">>],
    Schema = #{<<"type">> => <<"json">>, <<"source">> => <<"{}">>},
    ok = load_conf(merge, schema_conf(Schema), Config),
    ok = load_conf(merge, schema_conf(#{<<"description">> => <<"updated">>}), Config),
    ?assertMatch(
        #{type := json, source := <<"{}">>, description := <<"updated">>},
        emqx_conf:get(Path)
    ),
    {ok, _} = emqx_conf:remove(Path, #{override_to => cluster}),
    ok.

schema_conf(Schema) ->
    #{<<"schema_registry">> => #{<<"schemas">> => #{<<"merge_test">> => Schema}}}.

-doc """
Loading with `--merge` into a namespace merges over that namespace's
stored config, not over the global config, and leaves the global config
unchanged.
""".
t_merge_namespaced_over_namespaced_config(Config) ->
    Ns = <<"merge_ns">>,
    MqttInit = emqx_conf:get_raw([mqtt]),
    ok = emqx_common_test_helpers:seed_defaults_for_all_roots_namespaced_cluster(emqx_schema, Ns),
    ok = load_conf(merge, #{<<"mqtt">> => #{<<"max_inflight">> => 64}}, Config),
    ok = load_ns_conf(Ns, merge, #{<<"mqtt">> => #{<<"idle_timeout">> => <<"30s">>}}),
    ok = load_ns_conf(Ns, merge, #{<<"mqtt">> => #{<<"max_packet_size">> => <<"2MB">>}}),
    ?assertMatch(
        #{
            <<"idle_timeout">> := <<"30s">>,
            <<"max_packet_size">> := <<"2MB">>,
            <<"max_inflight">> := 32
        },
        emqx_config:get_raw_namespaced([mqtt], Ns)
    ),
    ?assertMatch(
        #{idle_timeout := 15_000, max_packet_size := 1_048_576, max_inflight := 64},
        emqx_conf:get([mqtt])
    ),
    ok = load_conf(replace, #{<<"mqtt">> => MqttInit}, Config),
    ok.

-doc """
A namespaced `conf load --replace` that fails shows the namespace's stored
config as the effective config, not the global one.
""".
t_load_namespaced_replace_error_shows_ns_config(_Config) ->
    Ns = <<"replace_err_ns">>,
    ok = emqx_common_test_helpers:seed_defaults_for_all_roots_namespaced_cluster(emqx_schema, Ns),
    ok = load_ns_conf(Ns, merge, #{<<"mqtt">> => #{<<"max_inflight">> => 77}}),
    ?assertNotEqual(77, emqx_conf:get([mqtt, max_inflight])),
    ok = emqx_config_handler:add_handler([mqtt], ?MODULE),
    try
        {Res, Prints} = capture(fun() ->
            load_ns_conf(Ns, replace, #{<<"mqtt">> => #{<<"max_inflight">> => 50}})
        end),
        ?assertMatch({error, _}, Res),
        Output = iolist_to_binary(Prints),
        ?assertNotEqual(nomatch, binary:match(Output, <<"Root key: mqtt">>), Output),
        ?assertNotEqual(nomatch, binary:match(Output, <<"max_inflight = 77">>), Output)
    after
        emqx_config_handler:remove_handler([mqtt])
    end.

-doc """
`conf load --replace` reports a missing required field with the same compacted
diagnostic as `--merge` and leaves the stored configuration unchanged.
""".
t_replace_missing_required_field_reports_error(Config) ->
    ExistingPath = [schema_registry, schemas, <<"existing">>],
    ExistingConf = #{
        <<"schema_registry">> => #{
            <<"schemas">> => #{
                <<"existing">> => #{<<"type">> => <<"json">>, <<"source">> => <<"{}">>}
            }
        }
    },
    BadConf = #{
        <<"schema_registry">> => #{
            <<"schemas">> => #{<<"bad">> => #{<<"type">> => <<"json">>}}
        }
    },
    ok = load_conf(merge, ExistingConf, Config),
    try
        _ = [
            check_cli_missing_required_field(Mode, BadConf, ExistingPath, Config)
         || Mode <- [merge, replace]
        ],
        ok
    after
        {ok, _} = emqx_conf:remove(ExistingPath, #{override_to => cluster})
    end.

check_cli_missing_required_field(Mode, BadConf, ExistingPath, Config) ->
    {Res, Prints} = capture(fun() -> load_conf(Mode, BadConf, Config) end),
    ?assertEqual(
        {error, [
            {<<"schema_registry">>, #{
                kind => validation_error,
                matched_type => "schema_registry:json",
                path => "schema_registry.schemas.bad.source",
                reason => required_field
            }}
        ]},
        Res,
        Mode
    ),
    Output = iolist_to_binary(Prints),
    ?assertNotEqual(nomatch, binary:match(Output, <<"load schema check failed">>), Output),
    ?assertNotEqual(
        nomatch, binary:match(Output, <<"schema_registry.schemas.bad.source">>), Output
    ),
    ?assertNotEqual(nomatch, binary:match(Output, <<"required_field">>), Output),
    ?assertMatch(#{type := json, source := <<"{}">>}, emqx_conf:get(ExistingPath)),
    ?assertEqual(undefined, emqx_conf:get([schema_registry, schemas, <<"bad">>], undefined)).

pre_config_update([cluster, links], _NewConf, _OldConf) ->
    {error, rejected_by_test};
pre_config_update([mqtt], _NewConf, _OldConf) ->
    {error, rejected_by_test}.

%% Return a crash as a value, so that a failed assertion shows its reason.
capture(Fun) ->
    emqx_common_test_helpers:capture_io_format(fun() ->
        try
            Fun()
        catch
            Class:Reason:Stacktrace -> {Class, Reason, Stacktrace}
        end
    end).

load_ns_conf(Ns, Mode, Conf) ->
    Bin = iolist_to_binary(hocon_pp:do(Conf, #{})),
    emqx_conf_cli:load_config(Ns, Bin, #{mode => Mode}).

load_conf(Mode, Conf, Config) ->
    ConfFile = prepare_conf_file(?FUNCTION_NAME, hocon_pp:do(Conf, #{}), Config),
    emqx_conf_cli:conf(["load", "--" ++ atom_to_list(Mode), ConfFile]).

listener_conf(Listener) ->
    #{<<"listeners">> => #{<<"tcp">> => #{<<"merge_test">> => Listener}}}.

base_conf() ->
    #{
        <<"cluster">> => emqx_conf:get_raw([cluster]),
        <<"node">> => emqx_conf:get_raw([node])
    }.

changed(cluster) ->
    #{<<"name">> => <<"emqx-test">>};
changed(node) ->
    #{
        <<"name">> => <<"emqx-test@127.0.0.1">>,
        <<"cookie">> => <<"gokdfkdkf1122">>,
        <<"data_dir">> => <<"data">>
    };
changed(rpc) ->
    #{<<"mode">> => <<"sync">>}.
