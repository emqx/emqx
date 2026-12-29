%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.

-module(emqx_client_activity_log_ds_SUITE).

-moduledoc "Tests with durable sessions.".

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("emqx/include/asserts.hrl").

-define(APP, emqx_client_activity_log).
-define(TCP_PORT, 18887).

all() ->
    emqx_common_test_helpers:all(?MODULE).

init_per_suite(Config) ->
    %% The plugin starts with the default path.
    true = os:putenv("EMQX_LOG_DIR", ?config(priv_dir, Config)),
    Conf = #{
        durable_sessions => #{enable => true},
        listeners => #{
            tcp => #{default => #{bind => ?TCP_PORT}},
            ws => #{default => #{bind => 0}},
            ssl => #{default => #{bind => 0}},
            wss => #{default => #{bind => 0}}
        }
    },
    Apps = emqx_cth_suite:start(
        [emqx_durable_timer, {emqx, #{config => Conf}}, emqx_ctl, emqx_rule_engine],
        #{work_dir => emqx_cth_suite:work_dir(Config)}
    ),
    [{apps, Apps} | Config].

end_per_suite(Config) ->
    true = os:unsetenv("EMQX_LOG_DIR"),
    emqx_cth_suite:stop(?config(apps, Config)).

init_per_testcase(Case, Config) ->
    {ok, _} = application:ensure_all_started(?APP),
    Path = filename:join([?config(priv_dir, Config), Case, "activity.log"]),
    ok = emqx_client_activity_log_app:on_config_changed(#{}, #{
        <<"file">> => #{<<"path">> => list_to_binary(Path)}
    }),
    [{path, Path} | Config].

end_per_testcase(_Case, _Config) ->
    emqx_common_test_helpers:call_janitor(),
    ok = application:stop(?APP).

-doc """
A durable timer worker publishes the will message of a durable session. The line
has the client ID and the username, and a null peer.
""".
t_durable_will(Config) ->
    ok = die(<<"dw">>, #{username => <<"u">>}),
    ?assertMatch(
        [
            #{
                <<"clientid">> := <<"dw">>,
                <<"username">> := <<"u">>,
                <<"peerhost">> := null,
                <<"peerport">> := null,
                <<"topic">> := <<"will/durable">>
            }
        ],
        wait_published(Config, 1)
    ).

-doc "The will message of a durable session without a username is logged.".
t_durable_will_no_username(Config) ->
    ok = die(<<"nouser">>, #{}),
    ?assertMatch(
        [#{<<"clientid">> := <<"nouser">>, <<"username">> := null}],
        wait_published(Config, 1)
    ).

-doc """
One timer worker publishes the will messages of all connections with the same client ID.
Each of them is logged.
""".
t_durable_will_each_connection(Config) ->
    ok = die(<<"again">>, #{}),
    _ = wait_published(Config, 1),
    ok = die(<<"again">>, #{}),
    ?assertMatch(
        [#{<<"topic">> := <<"will/durable">>}, #{<<"topic">> := <<"will/durable">>}],
        wait_published(Config, 2)
    ).

-doc "A message that a rule publishes for the will message of a durable session is not logged.".
t_durable_will_republish(Config) ->
    {ok, _} = emqx_rule_engine:create_rule(#{
        id => <<"rule1">>,
        namespace => global,
        name => <<"rule1">>,
        description => <<>>,
        enable => true,
        sql => <<"select * from \"will/durable\"">>,
        actions => [
            #{
                function => republish,
                args => #{
                    topic => <<"out/t">>,
                    qos => 1,
                    payload => <<"x">>,
                    retain => false,
                    mqtt_properties => #{},
                    user_properties => <<"${user_properties}">>,
                    direct_dispatch => false
                }
            }
        ]
    }),
    emqx_common_test_helpers:on_exit(fun() ->
        emqx_rule_engine:delete_rule(global, <<"rule1">>)
    end),
    Sub = connect(<<"sub">>, #{}),
    {ok, _, _} = emqtt:subscribe(Sub, <<"out/t">>, 1),
    ok = die(<<"rule">>, #{}),
    ?assertReceive({publish, #{topic := <<"out/t">>}}, 20_000),
    ok = emqtt:disconnect(Sub),
    _ = sys:get_state(emqx_client_activity_log_writer),
    ?assertMatch([#{<<"topic">> := <<"will/durable">>}], published(Config)).

%%--------------------------------------------------------------------
%% Helpers
%%--------------------------------------------------------------------

connect(ClientId, Opts) ->
    {ok, C} = emqtt:start_link(
        maps:merge(#{clientid => ClientId, port => ?TCP_PORT, proto_ver => v5}, Opts)
    ),
    {ok, _} = emqtt:connect(C),
    true = unlink(C),
    C.

%% Connect with a durable session, then disconnect so that the will message is published.
die(ClientId, Opts) ->
    C = connect(ClientId, Opts#{
        properties => #{'Session-Expiry-Interval' => 60},
        will_topic => <<"will/durable">>,
        will_payload => <<"x">>,
        will_props => #{'Will-Delay-Interval' => 1}
    }),
    emqtt:disconnect(C, 4).

wait_published(Config, N) ->
    ?retry(200, 100, begin
        Lines = published(Config),
        ?assertEqual(N, length(Lines), Lines),
        Lines
    end).

published(Config) ->
    {ok, Content} = file:read_file(?config(path, Config)),
    Lines = [json:decode(L) || L <- binary:split(Content, <<"\n">>, [global, trim_all])],
    [L || #{<<"event">> := <<"published">>} = L <- Lines].
