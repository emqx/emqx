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
        [emqx_durable_timer, {emqx, #{config => Conf}}, emqx_ctl],
        #{work_dir => emqx_cth_suite:work_dir(Config)}
    ),
    [{apps, Apps} | Config].

end_per_suite(Config) ->
    emqx_cth_suite:stop(?config(apps, Config)).

-doc """
A durable timer worker publishes the will message of a durable session. The line
has the client ID and the username, and a null peer.
""".
t_durable_will(Config) ->
    {ok, _} = application:ensure_all_started(?APP),
    Path = filename:join(?config(priv_dir, Config), "activity.log"),
    ok = emqx_client_activity_log_app:on_config_changed(#{}, #{
        <<"output">> => <<"file">>, <<"file">> => #{<<"path">> => list_to_binary(Path)}
    }),
    {ok, C} = emqtt:start_link(#{
        clientid => <<"dw">>,
        username => <<"u">>,
        port => ?TCP_PORT,
        proto_ver => v5,
        properties => #{'Session-Expiry-Interval' => 60},
        will_topic => <<"will/durable">>,
        will_payload => <<"x">>,
        will_props => #{'Will-Delay-Interval' => 1}
    }),
    {ok, _} = emqtt:connect(C),
    true = unlink(C),
    ok = emqtt:disconnect(C, 4),
    ?retry(200, 100, begin
        {ok, Content} = file:read_file(Path),
        Lines = [json:decode(L) || L <- binary:split(Content, <<"\n">>, [global, trim_all])],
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
            [L || #{<<"event">> := <<"published">>} = L <- Lines]
        )
    end),
    ok = application:stop(?APP).
