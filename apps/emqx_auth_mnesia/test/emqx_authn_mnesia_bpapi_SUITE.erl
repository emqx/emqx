%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_authn_mnesia_bpapi_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("emqx/include/emqx_config.hrl").
-include_lib("snabbkaffe/include/snabbkaffe.hrl").
-include("emqx_auth_mnesia_internal.hrl").

-define(AUTHN_ID, <<"mechanism:backend">>).
-define(USER_GROUP, 'global:mqtt').
-define(USER_ID, <<"legacy">>).
-define(ON(NODE, BODY), erpc:call(NODE, fun() -> BODY end)).

all() ->
    emqx_common_test_helpers:all(?MODULE).

init_per_suite(Config) ->
    Config.

end_per_suite(_Config) ->
    ok.

init_per_testcase(TestCase, Config) ->
    Apps = [
        emqx,
        {emqx_conf, emqx_authn_test_lib:emqx_appspec()},
        emqx_auth,
        emqx_auth_mnesia
    ],
    NodeSpecs = emqx_cth_cluster:mk_nodespecs(
        [
            {authn_bpapi_old, #{apps => Apps}},
            {authn_bpapi_new, #{apps => Apps}}
        ],
        #{
            work_dir => emqx_cth_suite:work_dir(TestCase, Config),
            shutdown => 15_000
        }
    ),
    Nodes = emqx_cth_cluster:start(NodeSpecs),
    [{nodes, Nodes} | Config].

end_per_testcase(_TestCase, Config) ->
    ok = emqx_cth_cluster:stop(?config(nodes, Config)).

t_global_storage_during_rolling_upgrade(Config) ->
    [OldNode, NewNode] = Nodes = ?config(nodes, Config),
    ok = announce_authn_version(OldNode, 2),
    wait_authn_version(Nodes, 2),

    %% Create authenticator
    State = ?ON(NewNode, begin
        {ok, S} = emqx_authn_mnesia:create(?AUTHN_ID, authn_config()),
        S
    end),

    %% Assert old records are used on user create/update
    ?assertMatch(
        {ok, _},
        ?ON(
            NewNode,
            emqx_authn_mnesia:add_user(
                #{user_id => ?USER_ID, password => <<"old">>}, State
            )
        )
    ),
    assert_legacy_record(Nodes),
    ?assertMatch(
        {ok, _},
        ?ON(
            NewNode,
            emqx_authn_mnesia:update_user(
                ?global_ns,
                ?USER_ID,
                #{password => <<"new">>, is_superuser => true},
                State
            )
        )
    ),
    assert_legacy_record(Nodes),
    ?assertMatch(
        {ok, #{is_superuser := true}},
        ?ON(
            OldNode,
            emqx_authn_mnesia:authenticate(
                #{username => ?USER_ID, password => <<"new">>}, State
            )
        )
    ),

    %% Update announced versions
    ok = announce_authn_version(OldNode, 3),
    wait_authn_version(Nodes, 3),

    %% Update user
    ?assertMatch(
        {ok, _},
        ?ON(
            NewNode,
            emqx_authn_mnesia:update_user(
                ?global_ns, ?USER_ID, #{is_superuser => false}, State
            )
        )
    ),

    %% Verify that now the user moved to the namespaced table
    assert_namespaced_record(Nodes).

-doc """
A replicant clears its local copy of the `bpapi' table when it bootstraps the
shard again, and the cluster version of `emqx_authn' is missing until the copy
is filled again. A user added on the node in that window goes to the
namespaced table, and adding the same user again is rejected.
""".
t_add_user_while_cluster_version_missing(Config) ->
    [_OldNode, NewNode] = Nodes = ?config(nodes, Config),
    wait_authn_version(Nodes, 3),
    State = ?ON(NewNode, begin
        {ok, S} = emqx_authn_mnesia:create(?AUTHN_ID, authn_config()),
        S
    end),
    Key = {multicall, emqx_authn},
    [Record] = ?ON(NewNode, ets:lookup(bpapi, Key)),
    true = ?ON(NewNode, ets:delete(bpapi, Key)),
    try
        ?assertError(
            {exception, badarg, _}, ?ON(NewNode, emqx_bpapi:supported_version(emqx_authn))
        ),
        UserInfo = #{user_id => ?USER_ID, password => <<"p">>},
        ?assertMatch({ok, _}, ?ON(NewNode, emqx_authn_mnesia:add_user(UserInfo, State))),
        ?assertMatch(
            {error, already_exist},
            ?ON(NewNode, emqx_authn_mnesia:add_user(UserInfo, State))
        )
    after
        true = ?ON(NewNode, ets:insert(bpapi, Record))
    end,
    assert_namespaced_record(Nodes).

-doc """
While a node in the cluster does not know `argon2id`, EMQX refuses to create or update an
authenticator that uses it, and refuses to store users with such a hash. An authenticator from the
configuration file still starts, and other changes of the configuration still work.
""".
t_argon2id_during_rolling_upgrade(Config) ->
    [OldNode, NewNode] = Nodes = ?config(nodes, Config),
    ok = announce_authn_version(OldNode, 2),
    wait_authn_version(Nodes, 2),
    Refused = {error, argon2id_not_supported_by_cluster},
    Argon2id = argon2id_raw_config(),
    Sha256 = Argon2id#{<<"password_hash_algorithm">> => #{<<"name">> => <<"sha256">>}},
    Create = fun(Conf) -> {create_authenticator, 'mqtt:global', Conf} end,
    Update = fun(Conf) ->
        {update_authenticator, 'mqtt:global', <<"password_based:built_in_database">>, Conf}
    end,

    %% Configuration updates
    assert_update_refused(NewNode, [authentication], Create(Argon2id)),
    assert_update_refused(NewNode, [authentication], [Argon2id]),
    assert_update_refused(
        NewNode,
        [listeners, tcp, default],
        {update, #{<<"bind">> => <<"127.0.0.1:0">>, <<"authentication">> => [Argon2id]}}
    ),
    ?assertMatch({ok, _}, update_config(NewNode, [authentication], Create(Sha256))),
    assert_update_refused(NewNode, [authentication], Update(Argon2id)),
    %% A replicated update is already in the cluster log and must apply.
    ?assertMatch(
        {ok, [#{<<"password_hash_algorithm">> := #{<<"name">> := <<"argon2id">>}}]},
        ?ON(
            NewNode,
            emqx_authn_config:pre_config_update(
                [authentication], Create(Argon2id), [], #{kind => replicate}
            )
        )
    ),

    %% The authenticator starts as at boot, but it does not store new hashes.
    State = ?ON(NewNode, begin
        {ok, S} = emqx_authn_mnesia:create(?AUTHN_ID, argon2id_authn_config()),
        S
    end),
    User = #{user_id => ?USER_ID, password => <<"p">>},
    ImportUser = #{<<"user_id">> => ?USER_ID, <<"password">> => <<"p">>},
    ?assertEqual(Refused, ?ON(NewNode, emqx_authn_mnesia:add_user(User, State))),
    ?assertEqual(
        Refused,
        ?ON(
            NewNode,
            emqx_authn_mnesia:import_users({plain, prepared_user_list, [ImportUser]}, State)
        )
    ),
    ?assertEqual(
        Refused,
        ?ON(
            NewNode,
            emqx_authn_mnesia:update_user(?global_ns, ?USER_ID, #{password => <<"p">>}, State)
        )
    ),

    %% The upgrade is complete.
    ok = announce_authn_version(OldNode, 3),
    wait_authn_version(Nodes, 3),
    ?assertMatch({ok, _}, update_config(NewNode, [authentication], Update(Argon2id))),
    ?assertMatch({ok, _}, ?ON(NewNode, emqx_authn_mnesia:add_user(User, State))),
    lists:foreach(
        fun(Node) ->
            ?assertMatch(
                {ok, _},
                ?ON(
                    Node,
                    emqx_authn_mnesia:authenticate(
                        #{username => ?USER_ID, password => <<"p">>}, State
                    )
                )
            )
        end,
        Nodes
    ),

    %% Unchanged authenticators do not block other updates when an older node joins again.
    ok = announce_authn_version(OldNode, 2),
    wait_authn_version(Nodes, 2),
    ?assertMatch(
        {ok, _},
        update_config(
            NewNode,
            [authentication],
            {move_authenticator, 'mqtt:global', <<"password_based:built_in_database">>, front}
        )
    ).

update_config(Node, Path, Request) ->
    ?ON(Node, emqx:update_config(Path, Request)).

assert_update_refused(Node, Path, Request) ->
    ?assertMatch(
        {error, {pre_config_update, emqx_authn_config, argon2id_not_supported_by_cluster}},
        update_config(Node, Path, Request)
    ).

argon2id_raw_config() ->
    #{
        <<"mechanism">> => <<"password_based">>,
        <<"backend">> => <<"built_in_database">>,
        <<"autogenerate_password">> => false,
        <<"password_hash_algorithm">> => #{<<"name">> => <<"argon2id">>, <<"memory_cost">> => 64}
    }.

argon2id_authn_config() ->
    Config = authn_config(),
    Config#{
        password_hash_algorithm => #{
            name => argon2id, memory_cost => 64, time_cost => 1, parallelism => 1
        }
    }.

announce_authn_version(Node, Version) ->
    APIs0 = ?ON(Node, emqx_bpapi:supported_apis(Node)),
    APIs = [{emqx_authn, Version} | lists:keydelete(emqx_authn, 1, APIs0)],
    {atomic, ok} = ?ON(
        Node,
        mria:transaction(emqx_common_shard, fun emqx_bpapi:announce_fun/2, [Node, APIs])
    ),
    ok.

wait_authn_version(Nodes, Version) ->
    lists:foreach(
        fun(Node) ->
            ?retry(
                100,
                20,
                ?assertEqual(Version, ?ON(Node, emqx_bpapi:supported_version(emqx_authn)))
            )
        end,
        Nodes
    ).

assert_legacy_record(Nodes) ->
    lists:foreach(
        fun(Node) ->
            ?assertMatch(
                [_],
                ?ON(Node, ets:lookup(emqx_authn_mnesia, {?USER_GROUP, ?USER_ID}))
            ),
            ?assertEqual(
                [],
                ?ON(
                    Node,
                    ets:lookup(
                        emqx_authn_mnesia_ns,
                        ?AUTHN_NS_KEY(?global_ns, ?USER_GROUP, ?USER_ID)
                    )
                )
            )
        end,
        Nodes
    ).

assert_namespaced_record(Nodes) ->
    lists:foreach(
        fun(Node) ->
            ?assertEqual(
                [], ?ON(Node, ets:lookup(emqx_authn_mnesia, {?USER_GROUP, ?USER_ID}))
            ),
            ?assertMatch(
                [_],
                ?ON(
                    Node,
                    ets:lookup(
                        emqx_authn_mnesia_ns,
                        ?AUTHN_NS_KEY(?global_ns, ?USER_GROUP, ?USER_ID)
                    )
                )
            )
        end,
        Nodes
    ).

authn_config() ->
    #{
        user_id_type => username,
        password_hash_algorithm => #{name => sha256, salt_position => suffix},
        user_group => ?USER_GROUP,
        autogenerate_password => false
    }.
