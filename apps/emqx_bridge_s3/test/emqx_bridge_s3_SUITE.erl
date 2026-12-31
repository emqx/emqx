%%--------------------------------------------------------------------
%% Copyright (c) 2024-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_bridge_s3_SUITE).

-compile(nowarn_export_all).
-compile(export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("snabbkaffe/include/test_macros.hrl").
-include_lib("emqx/include/emqx_config.hrl").

-import(emqx_common_test_helpers, [on_exit/1]).

%% See `emqx_bridge_s3.hrl`.
-define(ACTION_TYPE, <<"s3">>).
-define(CONNECTOR_TYPE, <<"s3">>).

-define(PROXY_NAME, "seaweedfs_tcp").
-define(CONTENT_TYPE, "application/x-emqx-payload").

%% CT Setup

all() ->
    emqx_common_test_helpers:all(?MODULE).

init_per_suite(Config) ->
    % Setup toxiproxy
    ProxyHost = os:getenv("PROXY_HOST", "toxiproxy"),
    ProxyPort = list_to_integer(os:getenv("PROXY_PORT", "8474")),
    _ = emqx_common_test_helpers:reset_proxy(ProxyHost, ProxyPort),
    Apps = emqx_cth_suite:start(
        [
            emqx,
            emqx_conf,
            emqx_connector,
            emqx_bridge_s3,
            emqx_bridge,
            emqx_rule_engine,
            emqx_management,
            {emqx_dashboard, "dashboard.listeners.http { enable = true, bind = 18083 }"}
        ],
        #{work_dir => emqx_cth_suite:work_dir(Config)}
    ),
    {ok, _} = emqx_common_test_http:create_default_app(),
    [
        {apps, Apps},
        {proxy_host, ProxyHost},
        {proxy_port, ProxyPort},
        {proxy_name, ?PROXY_NAME}
        | Config
    ].

end_per_suite(Config) ->
    ok = emqx_cth_suite:stop(?config(apps, Config)).

%% Testcases

init_per_testcase(TestCase, Config) ->
    ct:timetrap(timer:seconds(30)),
    ok = snabbkaffe:start_trace(),
    Name = iolist_to_binary(io_lib:format("~s~p", [TestCase, erlang:unique_integer()])),
    ConnectorConfig = connector_config(Name, Config),
    ActionConfig = action_config(Name, Name),
    [
        {bridge_kind, action},
        {connector_type, ?CONNECTOR_TYPE},
        {connector_name, Name},
        {connector_config, ConnectorConfig},
        {action_type, ?ACTION_TYPE},
        {action_name, Name},
        {action_config, ActionConfig}
        | Config
    ].

end_per_testcase(_TestCase, _Config) ->
    ok = snabbkaffe:stop(),
    emqx_bridge_v2_testlib:delete_all_rules(),
    emqx_bridge_v2_testlib:delete_all_bridges_and_connectors(),
    emqx_common_test_helpers:call_janitor(),
    ok.

connector_config(Name, _Config) ->
    BaseConf = emqx_s3_test_helpers:base_raw_config(tcp),
    emqx_bridge_s3_test_helpers:parse_and_check_config(
        <<"connectors">>, ?CONNECTOR_TYPE, Name, #{
            <<"enable">> => true,
            <<"description">> => <<"S3 Connector">>,
            <<"host">> => emqx_utils_conv:bin(maps:get(<<"host">>, BaseConf)),
            <<"port">> => maps:get(<<"port">>, BaseConf),
            <<"access_key_id">> => maps:get(<<"access_key_id">>, BaseConf),
            <<"secret_access_key">> => maps:get(<<"secret_access_key">>, BaseConf),
            <<"transport_options">> => #{
                <<"ssl">> => #{<<"enable">> => false},
                <<"headers">> => #{
                    <<"content-type">> => <<?CONTENT_TYPE>>
                },
                <<"connect_timeout">> => <<"500ms">>,
                <<"request_timeout">> => <<"1s">>,
                <<"pool_size">> => 4,
                <<"max_retries">> => 0
            },
            <<"resource_opts">> => #{
                <<"health_check_interval">> => <<"5s">>,
                <<"start_timeout">> => <<"5s">>
            }
        }
    ).

action_config(Name, ConnectorId) ->
    emqx_bridge_s3_test_helpers:parse_and_check_config(
        <<"actions">>, ?ACTION_TYPE, Name, #{
            <<"enable">> => true,
            <<"connector">> => ConnectorId,
            <<"parameters">> => #{
                <<"mode">> => <<"direct">>,
                <<"bucket">> => <<"${clientid}">>,
                <<"key">> => <<"${topic}">>,
                <<"content">> => <<"${payload}">>,
                <<"acl">> => <<"public_read">>
            },
            <<"resource_opts">> => #{
                <<"buffer_mode">> => <<"memory_only">>,
                <<"buffer_seg_bytes">> => <<"10MB">>,
                <<"health_check_interval">> => <<"3s">>,
                <<"inflight_window">> => 40,
                <<"max_buffer_bytes">> => <<"256MB">>,
                <<"metrics_flush_interval">> => <<"1s">>,
                <<"query_mode">> => <<"sync">>,
                <<"request_ttl">> => <<"60s">>,
                <<"batch_size">> => 42,
                <<"batch_time">> => <<"100ms">>,
                <<"resume_interval">> => <<"3s">>,
                <<"worker_pool_size">> => <<"4">>
            }
        }
    ).

create_connector_api(TCConfig, Overrides) ->
    emqx_bridge_v2_testlib:simplify_result(
        emqx_bridge_v2_testlib:create_connector_api(TCConfig, Overrides)
    ).

delete_connector_api(TCConfig) ->
    emqx_bridge_v2_testlib:delete_connector_api(TCConfig).

create_action_api(TCConfig, Overrides) ->
    emqx_bridge_v2_testlib:simplify_result(
        emqx_bridge_v2_testlib:create_action_api(TCConfig, Overrides)
    ).

simple_create_rule_api(TCConfig) ->
    emqx_bridge_v2_testlib:simple_create_rule_api(TCConfig).

start_client() ->
    start_client(_Opts = #{}).

start_client(Opts) ->
    {ok, C} = emqtt:start_link(Opts),
    on_exit(fun() -> emqtt:stop(C) end),
    {ok, _} = emqtt:connect(C),
    C.

t_start_stop(Config) ->
    emqx_bridge_v2_testlib:t_start_stop(Config, s3_bridge_stopped).

t_create_unavailable_credentials(Config) ->
    ConnectorName = ?config(connector_name, Config),
    ConnectorType = ?config(connector_type, Config),
    ConnectorConfig = maps:without(
        [<<"access_key_id">>, <<"secret_access_key">>],
        ?config(connector_config, Config)
    ),
    ?assertMatch(
        {ok,
            {{_HTTP, 201, _}, _, #{
                <<"status_reason">> :=
                    <<"Unable to obtain AWS credentials:", _/bytes>>
            }}},
        emqx_bridge_v2_testlib:create_connector_api(ConnectorName, ConnectorType, ConnectorConfig)
    ).

t_ignore_batch_opts(Config) ->
    {ok, {_Status, _, Bridge}} = emqx_bridge_v2_testlib:create_bridge_api(Config),
    ?assertMatch(
        #{<<"resource_opts">> := #{<<"batch_size">> := 1, <<"batch_time">> := 0}},
        Bridge
    ).

t_start_broken_update_restart(Config) ->
    Name = ?config(connector_name, Config),
    Type = ?config(connector_type, Config),
    ConnectorConf = ?config(connector_config, Config),
    ConnectorConfBroken = maps:merge(
        ConnectorConf,
        #{<<"secret_access_key">> => <<"imnotanadmin">>}
    ),
    ?assertMatch(
        {ok, {{_HTTP, 201, _}, _, _}},
        emqx_bridge_v2_testlib:create_connector_api(Name, Type, ConnectorConfBroken)
    ),
    ConnectorId = emqx_bridge_v2_testlib:connector_resource_id(Config),
    ?retry(
        _Sleep = 1_000,
        _Attempts = 20,
        ?assertEqual({ok, disconnected}, emqx_resource_manager:health_check(ConnectorId))
    ),
    ?assertMatch(
        {ok,
            {{_HTTP, 200, _}, _, #{
                <<"status_reason">> := <<"AWS error: SignatureDoesNotMatch:", _/bytes>>
            }}},
        emqx_bridge_v2_testlib:get_connector_api(Type, Name)
    ),
    ?assertMatch(
        {ok, {{_HTTP, 200, _}, _, _}},
        emqx_bridge_v2_testlib:update_connector_api(Name, Type, ConnectorConf)
    ),
    ?assertMatch(
        {ok, {{_HTTP, 204, _}, _, _}},
        emqx_bridge_v2_testlib:start_connector_api(Name, Type)
    ),
    ?retry(
        1_000,
        20,
        ?assertEqual({ok, connected}, emqx_resource_manager:health_check(ConnectorId))
    ).

t_create_via_http(Config) ->
    emqx_bridge_v2_testlib:t_create_via_http(Config).

t_on_get_status(Config) ->
    emqx_bridge_v2_testlib:t_on_get_status(Config, #{}).

t_sync_query(Config) ->
    Bucket = emqx_s3_test_helpers:unique_bucket(),
    Topic = "a/b/c",
    Payload = rand:bytes(1024),
    AwsConfig = emqx_s3_test_helpers:aws_config(tcp),
    ok = erlcloud_s3:create_bucket(Bucket, AwsConfig),
    ok = emqx_bridge_v2_testlib:t_sync_query(
        Config,
        fun() -> emqx_bridge_s3_test_helpers:mk_message_event(Bucket, Topic, Payload) end,
        fun(Res) -> ?assertMatch(ok, Res) end,
        s3_bridge_connector_upload_ok
    ),
    ?assertMatch(
        #{
            content := Payload,
            content_type := ?CONTENT_TYPE
        },
        maps:from_list(erlcloud_s3:get_object(Bucket, Topic, AwsConfig))
    ).

t_query_retry_recoverable(Config) ->
    ProxyHost = ?config(proxy_host, Config),
    ProxyPort = ?config(proxy_port, Config),
    BridgeName = ?config(action_name, Config),
    Bucket = emqx_s3_test_helpers:unique_bucket(),
    Topic = "d/e/f",
    Payload = rand:bytes(1024),
    AwsConfig = emqx_s3_test_helpers:aws_config(tcp),
    ok = erlcloud_s3:create_bucket(Bucket, AwsConfig),
    %% Create a bridge with the sample configuration.
    ?assertMatch(
        {ok, _Bridge},
        emqx_bridge_v2_testlib:create_bridge(Config)
    ),
    %% Simulate recoverable failure.
    _ = emqx_common_test_helpers:enable_failure(timeout, ?PROXY_NAME, ProxyHost, ProxyPort),
    _ = timer:apply_after(
        _Timeout = 5000,
        emqx_common_test_helpers,
        heal_failure,
        [timeout, ?PROXY_NAME, ProxyHost, ProxyPort]
    ),
    Message = emqx_bridge_s3_test_helpers:mk_message_event(Bucket, Topic, Payload),
    %% Verify that the message is sent eventually.
    %% todo: messages should be sent via rules in tests...
    ok = emqx_bridge_v2:send_message(?global_ns, ?ACTION_TYPE, BridgeName, Message, #{}),
    ?assertMatch(
        #{content := Payload},
        maps:from_list(erlcloud_s3:get_object(Bucket, Topic, AwsConfig))
    ).

t_custom_headers(TCConfig) ->
    Bucket = emqx_s3_test_helpers:unique_bucket(),
    AwsConfig = emqx_s3_test_helpers:aws_config(tcp),
    ok = erlcloud_s3:create_bucket(Bucket, AwsConfig),

    {201, _} = create_connector_api(TCConfig, #{}),
    {201, _} = create_action_api(TCConfig, #{
        ~"parameters" => #{
            ~"bucket" => Bucket,
            ~"key" => ~"${.clientid}",
            ~"headers" => #{
                ~"x-amz-meta-custom-header" => ~"custom-header-value",
                ~"content-type" => ~"foo/bar"
            }
        }
    }),
    #{topic := RuleTopic} = simple_create_rule_api(TCConfig),
    ClientId = ~"custom_headers",
    C = start_client(#{clientid => ClientId}),
    {ok, _} = emqtt:publish(C, RuleTopic, ~"hello", [{qos, 1}]),
    emqtt:stop(C),
    Key = binary_to_list(ClientId),
    ?assertMatch(
        #{
            "x-amz-meta-custom-header" := "custom-header-value",
            content_type := "foo/bar"
        },
        emqx_bridge_s3_test_helpers:get_object_metadata(Bucket, Key)
    ),
    ok.

-doc """
Checks that we don't crash the `emqx_bridge_s3_upload:convert_action` converter when the
raw config does not include `resource_opts`.

For yet unknown reasons, despite having a default `#{}` value, this apparently does not
reach the converter (maybe some recent change in hocon?).
""".
t_missing_resource_opts(TCConfig0) ->
    TCConfig = emqx_bridge_v2_testlib:proplist_update(TCConfig0, action_config, fun(Cfg) ->
        maps:remove(~"resource_opts", Cfg)
    end),
    {201, _} = create_connector_api(TCConfig, #{}),
    ?assertMatch(
        {201, #{~"status" := ~"connected"}},
        create_action_api(TCConfig, #{})
    ),
    ok.

-doc """
Smoke test for handling non-successful HTTP responses without any bodies.

Before the fix, `emqx_s3_utils:map_error_details` would crash on the `undefined` body.
""".
t_http_error_no_body(TCConfig) ->
    on_exit(fun() -> ok = emqx_utils_http_test_server:stop() end),
    {ok, {Port, _}} = emqx_utils_http_test_server:start_link(random, "/", false),
    emqx_utils_http_test_server:set_handler(
        fun(Req, State) ->
            Rep =
                cowboy_req:reply(
                    307,
                    #{
                        <<"content-type">> => <<"application/xml">>,
                        <<"location">> => <<"https://xxx.s3-sa-east-1.amazonaws.com/xxx">>
                    },
                    <<"">>,
                    Req
                ),
            {ok, Rep, State}
        end
    ),
    ?assertMatch(
        {201, #{
            ~"status" := ~"disconnected",
            ~"status_reason" := ~"AWS error: response status 307 and no body"
        }},
        create_connector_api(TCConfig, #{
            ~"host" => ~"127.0.0.1",
            ~"port" => Port
        })
    ),
    {204, _} = delete_connector_api(TCConfig),
    emqx_utils_http_test_server:set_handler(
        fun(Req, State) ->
            Rep =
                cowboy_req:reply(
                    503,
                    #{
                        <<"content-type">> => <<"application/xml">>,
                        <<"location">> => <<"https://xxx.s3-sa-east-1.amazonaws.com/xxx">>
                    },
                    <<"">>,
                    Req
                ),
            {ok, Rep, State}
        end
    ),
    ?assertMatch(
        {201, #{
            ~"status" := ~"disconnected",
            ~"status_reason" := ~"AWS error: response status 503 and no body"
        }},
        create_connector_api(TCConfig, #{
            ~"host" => ~"127.0.0.1",
            ~"port" => Port
        })
    ),
    ok.

-doc """
The connector becomes connected against an S3-compatible service that rejects the `max-buckets`
parameter of ListBuckets with `501 NotImplemented`, as Cloudflare R2 does. Once the service has
rejected it, later health checks of the same endpoint do not send it again.
""".
t_list_buckets_max_buckets_not_implemented(TCConfig) ->
    on_exit(fun() -> ok = emqx_utils_http_test_server:stop() end),
    on_exit(fun() ->
        [
            persistent_term:erase(K)
         || {K = {emqx_s3_client, list_buckets, _, _, _}, _} <- persistent_term:get()
        ]
    end),
    {ok, {Port, _}} = emqx_utils_http_test_server:start_link(random, "/", false),
    TestPid = self(),
    emqx_utils_http_test_server:set_handler(
        fun(Req, State) ->
            QS = cowboy_req:parse_qs(Req),
            TestPid ! {list_buckets, QS},
            Rep =
                case lists:keymember(~"max-buckets", 1, QS) of
                    true ->
                        cowboy_req:reply(
                            501,
                            #{~"content-type" => ~"application/xml"},
                            ~"""
                            <?xml version="1.0" encoding="UTF-8"?>
                            <Error><Code>NotImplemented</Code>
                            <Message>ListBuckets search parameter max-buckets not implemented</Message>
                            </Error>
                            """,
                            Req
                        );
                    false ->
                        cowboy_req:reply(
                            200,
                            #{~"content-type" => ~"application/xml"},
                            ~"""
                            <?xml version="1.0" encoding="UTF-8"?>
                            <ListAllMyBucketsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
                            <Owner><ID>owner</ID><DisplayName>owner</DisplayName></Owner>
                            <Buckets><Bucket><Name>b1</Name>
                            <CreationDate>2026-01-01T00:00:00.000Z</CreationDate></Bucket></Buckets>
                            </ListAllMyBucketsResult>
                            """,
                            Req
                        )
                end,
            {ok, Rep, State}
        end
    ),
    Overrides = #{~"host" => ~"127.0.0.1", ~"port" => Port},
    ?assertMatch(
        {201, #{~"status" := ~"connected"}},
        create_connector_api(TCConfig, Overrides)
    ),
    [FirstQS | LaterQSs] = received_list_buckets_requests(),
    ?assertEqual([{~"max-buckets", ~"1"}], FirstQS),
    ?assertMatch([[]], lists:uniq(LaterQSs)),
    ?assertMatch(
        {204, _},
        emqx_bridge_v2_testlib:probe_connector_api2(TCConfig, Overrides)
    ),
    ?assertMatch([[]], lists:uniq(received_list_buckets_requests())),
    ok.

received_list_buckets_requests() ->
    receive
        {list_buckets, QS} -> [QS | received_list_buckets_requests()]
    after 0 -> []
    end.
