%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_bcast_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").
-include("emqx_bcast.hrl").

all() ->
    emqx_common_test_helpers:all(?MODULE).

%%--------------------------------------------------------------------
%% Setup / Teardown
%%--------------------------------------------------------------------

init_per_suite(Config) ->
    Apps = emqx_cth_suite:start(
        [emqx, mria],
        #{work_dir => emqx_cth_suite:work_dir(Config)}
    ),
    ok = emqx_bcast:init_tables(),
    init_test_config(),
    application:load(prometheus),
    {ok, _} = application:ensure_all_started(prometheus),
    emqx_bcast_metrics:init(),
    ok = emqx_bcast_log_throttle:init(),
    %% Delivery goes through the async pool; start the plugin supervisor so
    %% pool workers exist, without starting the full application (no hooks).
    %% NOTE: start_link makes the caller the supervisor's parent, and a
    %% supervisor dies when its parent exits. The init_per_suite process
    %% exits right after setup, so a dedicated keeper process owns the
    %% supervisor for the whole suite lifetime.
    SupKeeper = spawn(fun() -> sup_keeper() end),
    [{apps, Apps}, {sup_keeper, SupKeeper} | Config].

end_per_suite(Config) ->
    ?config(sup_keeper, Config) ! stop,
    emqx_cth_suite:stop(?config(apps, Config)).

sup_keeper() ->
    {ok, _Pid} = emqx_bcast_sup:start_link(),
    receive
        stop -> ok
    end.

init_per_testcase(_Case, Config) ->
    %% Settle the async promoter before clearing anything: wait for the
    %% intake queue to drain and give an in-flight promotion batch time to
    %% finish, so the per-test clears cannot race it.
    wait_intake_idle(),
    [
        mnesia:clear_table(T)
     || T <- [
            bcast_msg,
            bcast_msg_meta,
            bcast_msg_meta_counter,
            bcast_msg_acked,
            bcast_msg_part_accounted,
            bcast_message,
            bcast_message_order,
            bcast_message_hash,
            bcast_message_api_id,
            bcast_msg_index,
            bcast_quota
        ]
    ],
    catch emqx_bcast:init_tables(),
    [catch ets:delete_all_objects(T) || T <- [bcast_device_registry]],
    %% Per-shard pull state tables (one per-client state row per shard).
    [
        catch ets:delete_all_objects(emqx_bcast_pull_shard:tab(S, bcast_client_state))
     || S <- lists:seq(0, emqx_bcast_pull_shard:shard_count() - 1)
    ],
    %% Per-shard flush counters (claim). Re-seed after clearing:
    %% ets:update_counter is a no-op on a missing key, so an emptied table
    %% would silently freeze the flush bookkeeping.
    [
        catch begin
            T = emqx_bcast_pull_shard:tab(S, bcast_pull_counters),
            ets:delete_all_objects(T),
            ets:insert(T, [{claim, 0}])
        end
     || S <- lists:seq(0, emqx_bcast_pull_shard:shard_count() - 1)
    ],
    %% The owner ETS index/quota and the intake queue are not mnesia
    %% tables; reset them explicitly so no state leaks between tests.
    catch emqx_bcast_intake:reset(),
    catch emqx_bcast_index_owner:reset(),
    %% The activation leader's record of the peers whose probe timed out is
    %% about the outside world, not about this node's index, so the index reset
    %% above leaves it alone. A case that hangs shards would therefore hold them
    %% back in every following case's drive; start each case with no peer held
    %% back.
    catch forget_probe_backoff(),
    %% Full metric registry reset: per-test isolation so ledger/gauge
    %% assertions can compare absolute values, not just deltas.
    catch emqx_bcast_metrics:reset(),
    catch emqx_bcast_log_throttle:init(),
    Config.

wait_intake_idle() ->
    _ = wait_until(
        fun() ->
            emqx_bcast_intake:depth() =:= 0 andalso emqx_bcast_intake:deferred_depth() =:= 0
        end,
        50
    ),
    timer:sleep(50).

end_per_testcase(_Case, _Config) ->
    ok.

init_test_config() ->
    Cfg = #{
        msg_ttl => 15 * 86400,
        cleanup_interval => 60,
        max_device_count => 10000,
        max_message_size_batch => 10240,
        max_message_size_broadcast => 65536,
        max_pending_deliveries => 10000000,
        max_pending_deliveries_per_device => 100,
        msg_warn_threshold => 100000,
        broadcast_topic => <<"/sys/broadcast/${productKey}">>,
        batch_topic => <<"/${productKey}/${deviceName}/user/get">>,
        delivery_pool_size => 2
    },
    persistent_term:put({?APP, config}, Cfg),
    ok.

%%--------------------------------------------------------------------
%% Config tests
%%--------------------------------------------------------------------

-doc "Plugin config defaults are populated with the documented values.".
t_config_defaults(_Config) ->
    Cfg = persistent_term:get({?APP, config}),
    ?assertEqual(10000, maps:get(max_device_count, Cfg)),
    ?assertEqual(15 * 86400, maps:get(msg_ttl, Cfg)),
    ?assertEqual(10240, maps:get(max_message_size_batch, Cfg)),
    ?assertEqual(65536, maps:get(max_message_size_broadcast, Cfg)),
    ?assert(is_binary(maps:get(broadcast_topic, Cfg))),
    ?assert(is_binary(maps:get(batch_topic, Cfg))).

-doc "Durations accept EMQX forms and round up to whole seconds; bad values use the default.".
t_config_duration_formats(_Config) ->
    try
        ok = emqx_bcast_config:update(#{<<"msg_ttl">> => <<"1h30m">>}),
        ?assertEqual(5400, emqx_bcast_config:get(msg_ttl)),
        ok = emqx_bcast_config:update(#{<<"cleanup_interval">> => <<"2m30s">>}),
        ?assertEqual(150, emqx_bcast_config:get(cleanup_interval)),
        %% Sub-second rounds up: 500ms must not become a TTL of 0.
        ok = emqx_bcast_config:update(#{<<"msg_ttl">> => <<"500ms">>}),
        ?assertEqual(1, emqx_bcast_config:get(msg_ttl)),
        %% A bare number keeps meaning seconds.
        ok = emqx_bcast_config:update(#{<<"msg_ttl">> => <<"60">>}),
        ?assertEqual(60, emqx_bcast_config:get(msg_ttl)),
        Reports = emqx_cth_log_capture:capture(fun() ->
            ok = emqx_bcast_config:update(#{<<"msg_ttl">> => <<"1h30">>})
        end),
        ?assertEqual(15 * 86400, emqx_bcast_config:get(msg_ttl)),
        ?assert(
            lists:any(
                fun(R) ->
                    maps:get(field, R, undefined) =:= msg_ttl andalso
                        maps:get(default, R, undefined) =:= 15 * 86400
                end,
                Reports
            )
        )
    after
        init_test_config()
    end.

-doc "The runtime config surface matches the avro schema and does not leak undeclared keys.".
t_config_surface_matches_schema(_Config) ->
    try
        ok = emqx_bcast_config:update(#{<<"intake_queue_depth">> => 5}),
        ?assertEqual(undefined, emqx_bcast_config:get(intake_queue_depth, undefined)),
        RuntimeKeys = lists:sort(maps:keys(persistent_term:get({?APP, config}))),
        SchemaPath = filename:join(code:priv_dir(emqx_bcast), "config_schema.avsc"),
        {ok, SchemaBin} = file:read_file(SchemaPath),
        Schema = emqx_utils_json:decode(SchemaBin),
        SchemaFields = lists:sort([
            binary_to_atom(maps:get(<<"name">>, F))
         || F <- maps:get(<<"fields">>, Schema)
        ]),
        ?assert(lists:all(fun(K) -> lists:member(K, SchemaFields) end, RuntimeKeys))
    after
        init_test_config()
    end.

-doc "Every schema field is present in default config.hocon; the dashboard requires it.".
t_default_config_covers_schema(_Config) ->
    Priv = code:priv_dir(emqx_bcast),
    {ok, SchemaBin} = file:read_file(filename:join(Priv, "config_schema.avsc")),
    Schema = emqx_utils_json:decode(SchemaBin),
    SchemaFields = [maps:get(<<"name">>, F) || F <- maps:get(<<"fields">>, Schema)],
    {ok, HoconBin} = file:read_file(filename:join(Priv, "config.hocon")),
    {ok, DefaultConfig} = hocon:binary(HoconBin),
    Missing = [Field || Field <- SchemaFields, not maps:is_key(Field, DefaultConfig)],
    ?assertEqual([], Missing),
    %% Retired settings that must stay declared. A config stored by an older
    %% plugin version still carries these names (delivery_queue_max is the one
    %% an 0.1.1 config sets), and decoding it against a schema that dropped the
    %% declaration is rejected, which would leave the plugin unable to load
    %% after an upgrade. They are declared without $ui, so the dashboard hides
    %% them, and they have no runtime effect.
    lists:foreach(
        fun(Field) -> ?assert(lists:member(Field, SchemaFields)) end,
        [<<"msg_warn_threshold">>, <<"force_upgrade_qos">>, <<"delivery_queue_max">>]
    ).

-doc "The schema declares the bounds the runtime applies; retired fields stay unbounded for old configs.".
t_config_schema_declares_int_bounds(_Config) ->
    Priv = code:priv_dir(emqx_bcast),
    {ok, SchemaBin} = file:read_file(filename:join(Priv, "config_schema.avsc")),
    Schema = emqx_utils_json:decode(SchemaBin),
    Fields = maps:from_list([
        {maps:get(<<"name">>, F), F}
     || F <- maps:get(<<"fields">>, Schema)
    ]),
    %% Zero is a documented "allow nothing" bound for these limits, so zero is
    %% the declared floor; a negative value is a typo the runtime ignores.
    lists:foreach(
        fun(Name) ->
            ?assertEqual(0, maps:get(<<"minimum">>, maps:get(Name, Fields), undefined))
        end,
        [
            <<"max_device_count">>,
            <<"max_message_size_broadcast">>,
            <<"max_message_size_batch">>,
            <<"max_pending_deliveries">>,
            <<"delivery_pool_size">>
        ]
    ),
    %% The per-device cap is clamped to this window at runtime.
    PerDevice = maps:get(<<"max_pending_deliveries_per_device">>, Fields),
    ?assertEqual(10, maps:get(<<"minimum">>, PerDevice, undefined)),
    ?assertEqual(200, maps:get(<<"maximum">>, PerDevice, undefined)),
    lists:foreach(
        fun(Name) ->
            Retired = maps:get(Name, Fields),
            ?assertEqual(undefined, maps:get(<<"minimum">>, Retired, undefined)),
            ?assertEqual(undefined, maps:get(<<"maximum">>, Retired, undefined))
        end,
        [<<"msg_warn_threshold">>, <<"delivery_queue_max">>]
    ),
    %% The declared window is the one the plugin applies: a value below the
    %% floor is raised to it, a value above the ceiling is brought down to it.
    try
        ok = emqx_bcast_config:update(#{<<"max_pending_deliveries_per_device">> => 0}),
        ?assertEqual(10, emqx_bcast_config:get(max_pending_deliveries_per_device)),
        ok = emqx_bcast_config:update(#{<<"max_pending_deliveries_per_device">> => 1000000}),
        ?assertEqual(200, emqx_bcast_config:get(max_pending_deliveries_per_device))
    after
        init_test_config()
    end.

-doc "Out-of-range per-device quota values are clamped to [10, 200]; a "
"warning tells the operator the configured value was overridden "
"instead of silently rewriting it.".
t_config_per_device_quota_clamped_with_warning(_Config) ->
    try
        Reports = emqx_cth_log_capture:capture(fun() ->
            ok = emqx_bcast_config:update(#{<<"max_pending_deliveries_per_device">> => 500})
        end),
        ?assertEqual(200, emqx_bcast_config:get(max_pending_deliveries_per_device)),
        ?assert(
            lists:any(
                fun(R) -> maps:get(msg, R, undefined) =:= per_device_quota_clamped end, Reports
            )
        ),
        ok = emqx_bcast_config:update(#{<<"max_pending_deliveries_per_device">> => 1}),
        ?assertEqual(10, emqx_bcast_config:get(max_pending_deliveries_per_device)),
        ok = emqx_bcast_config:update(#{<<"max_pending_deliveries_per_device">> => 50}),
        ?assertEqual(50, emqx_bcast_config:get(max_pending_deliveries_per_device))
    after
        init_test_config()
    end.

-doc "Negative integer limits fall back to the default; zero is a valid allow-nothing bound.".
t_config_negative_limits_fall_back_to_default(_Config) ->
    Fields = [
        max_device_count,
        max_message_size_broadcast,
        max_message_size_batch,
        max_pending_deliveries
    ],
    Defaults = [{Field, emqx_bcast_config:get(Field)} || Field <- Fields],
    try
        Reports = emqx_cth_log_capture:capture(fun() ->
            ok = emqx_bcast_config:update(#{
                <<"max_device_count">> => -1,
                <<"max_message_size_broadcast">> => -1,
                <<"max_message_size_batch">> => -1,
                <<"max_pending_deliveries">> => -5
            })
        end),
        lists:foreach(
            fun({Field, Expected}) ->
                ?assertEqual(Expected, emqx_bcast_config:get(Field))
            end,
            Defaults
        ),
        ?assert(
            lists:any(
                fun(R) ->
                    maps:get(field, R, undefined) =:= max_message_size_batch andalso
                        maps:get(configured, R, undefined) =:= -1
                end,
                Reports
            )
        ),
        %% Zero stays live: it is a cap of zero deliveries, not a typo.
        ok = emqx_bcast_config:update(#{<<"max_pending_deliveries">> => 0}),
        ?assertEqual(0, emqx_bcast_config:get(max_pending_deliveries))
    after
        init_test_config()
    end.

-doc "Plugin configuration updates reject values outside the declared schema\n"
"range before persistence. Runtime load keeps accepting legacy stored values\n"
"and still applies its defensive fallback, so upgrades remain compatible.".
t_config_update_rejects_out_of_range_values(_Config) ->
    Fields = [
        <<"max_device_count">>,
        <<"max_message_size_broadcast">>,
        <<"max_message_size_batch">>,
        <<"max_pending_deliveries">>,
        <<"delivery_pool_size">>
    ],
    try
        lists:foreach(
            fun(Field) ->
                Before = emqx_bcast_config:get(binary_to_atom(Field, utf8)),
                ?assertMatch(
                    {error, {invalid_plugin_config_value, _, -1, _}},
                    emqx_bcast_app:on_config_changed(#{}, #{Field => -1})
                ),
                ?assertEqual(Before, emqx_bcast_config:get(binary_to_atom(Field, utf8)))
            end,
            Fields
        ),
        lists:foreach(
            fun(Value) ->
                Result = emqx_bcast_app:on_config_changed(
                    #{}, #{<<"max_pending_deliveries_per_device">> => Value}
                ),
                ?assertMatch(
                    {error, {invalid_plugin_config_value, _, Value, _}},
                    Result
                )
            end,
            [9, 201]
        ),
        ?assertEqual(
            ok,
            emqx_bcast_app:on_config_changed(
                #{}, #{<<"max_pending_deliveries_per_device">> => 50}
            )
        )
    after
        init_test_config()
    end.

-doc "429 diagnostics are node-throttled by the plugin itself, so a\n"
"plugin-only upgrade remains bounded on cores that do not know the new\n"
"message IDs.".
t_rate_limit_log_throttle(_Config) ->
    ok = emqx_bcast_log_throttle:init(),
    Msg = bcast_batch_pub_intake_busy,
    ?assertEqual({true, 0}, emqx_bcast_log_throttle:allow(Msg)),
    ?assertEqual(false, emqx_bcast_log_throttle:allow(Msg)),
    ?assertEqual(false, emqx_bcast_log_throttle:allow(Msg)).

-doc "Configured topic templates are validated like per-request templates: "
"wildcards and unknown placeholders fall back to the default with a "
"warning instead of failing at publish time; valid templates are kept.".
t_config_topic_template_validated(_Config) ->
    DefaultBroadcast = <<"/sys/broadcast/${productKey}">>,
    DefaultBatch = <<"/${productKey}/${deviceName}/user/get">>,
    try
        Reports = emqx_cth_log_capture:capture(fun() ->
            ok = emqx_bcast_config:update(#{<<"broadcast_topic">> => <<"/sys/broadcast/+">>}),
            ok = emqx_bcast_config:update(#{<<"batch_topic">> => <<>>})
        end),
        ?assertEqual(DefaultBroadcast, emqx_bcast_config:get(broadcast_topic)),
        ?assertEqual(DefaultBatch, emqx_bcast_config:get(batch_topic)),
        ?assertEqual(
            2,
            length([
                R
             || R <- Reports,
                maps:get(msg, R, undefined) =:= invalid_plugin_config_topic_template
            ])
        ),
        ok = emqx_bcast_config:update(#{
            <<"broadcast_topic">> => <<"/sys/b/${productKey}/${deviceName}">>,
            <<"batch_topic">> => <<"/${productKey}/${deviceName}/custom">>
        }),
        ?assertEqual(
            <<"/sys/b/${productKey}/${deviceName}">>, emqx_bcast_config:get(broadcast_topic)
        ),
        ?assertEqual(
            <<"/${productKey}/${deviceName}/custom">>, emqx_bcast_config:get(batch_topic)
        )
    after
        init_test_config()
    end.

%%--------------------------------------------------------------------
%% ID Mapping tests
%%--------------------------------------------------------------------

-doc "generate_message_id returns distinct API UUID and internal GUID.".
t_generate_message_id(_Config) ->
    {ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    ?assert(is_binary(ApiMsgId)),
    ?assert(is_binary(MsgGuid)),
    ?assertEqual(16, byte_size(MsgGuid)),
    ?assert(ApiMsgId =/= MsgGuid).

-doc "resolve_message_id returns not_found for an unknown API id.".
t_resolve_message_id_not_found(_Config) ->
    ?assertEqual({error, not_found}, emqx_bcast_id:resolve_message_id(<<"nonexistent">>)).

-doc "resolve_message_id maps a stored API id back to the GUID.".
t_resolve_message_id_found(_Config) ->
    {ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    Hash = crypto:hash(sha256, <<"test payload">>),
    emqx_bcast_storage:create_message(ApiMsgId, MsgGuid, Hash, <<"test payload">>),
    ?assertEqual({ok, MsgGuid}, emqx_bcast_id:resolve_message_id(ApiMsgId)).

%%--------------------------------------------------------------------
%% Storage / Mnesia tests
%%--------------------------------------------------------------------

-doc "create_message stores payload, hash and api id; lookup returns them.".
t_create_and_lookup_message(_Config) ->
    {ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    Payload = <<"hello world">>,
    Hash = crypto:hash(sha256, Payload),
    emqx_bcast_storage:create_message(ApiMsgId, MsgGuid, Hash, Payload),
    {ok, Msg} = emqx_bcast_storage:lookup_message(MsgGuid),
    ?assertEqual(Payload, Msg#bcast_message.payload),
    ?assertEqual(Hash, Msg#bcast_message.content_hash),
    ?assertEqual(ApiMsgId, Msg#bcast_message.api_msg_id).

-doc "lookup_message_by_hash finds a message by its content hash.".
t_lookup_by_hash(_Config) ->
    {ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    Payload = <<"dedup test">>,
    Hash = crypto:hash(sha256, Payload),
    emqx_bcast_storage:create_message(ApiMsgId, MsgGuid, Hash, Payload),
    {ok, Msg} = emqx_bcast_storage:lookup_message_by_hash(Hash),
    ?assertEqual(MsgGuid, Msg#bcast_message.msg_id).

-doc "refresh_message_ttl extends expires_at past the backdated expiry.".
t_refresh_message_ttl(_Config) ->
    {ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    Payload = <<"ttl test">>,
    Hash = crypto:hash(sha256, Payload),
    emqx_bcast_storage:create_message(ApiMsgId, MsgGuid, Hash, Payload),
    Now = emqx_bcast_utils:now_sec(),
    %% backdate expiry so a refresh is observable
    {atomic, ok} = mnesia:transaction(fun() ->
        [M] = mnesia:wread({bcast_message, MsgGuid}),
        mnesia:write(M#bcast_message{expires_at = Now - 100})
    end),
    {ok, Msg1} = emqx_bcast_storage:lookup_message(MsgGuid),
    emqx_bcast_storage:refresh_message_ttl(MsgGuid),
    {ok, Msg2} = emqx_bcast_storage:lookup_message(MsgGuid),
    ?assert(Msg2#bcast_message.expires_at > Msg1#bcast_message.expires_at).

-doc "create_delivery indexes the delivery for every target device.".
t_create_delivery(_Config) ->
    {ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    Payload = <<"delivery test">>,
    Hash = crypto:hash(sha256, Payload),
    emqx_bcast_storage:create_message(ApiMsgId, MsgGuid, Hash, Payload),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    DNs = [<<"D1">>, <<"D2">>, <<"D3">>],
    PK = <<"P1">>,
    {ok, D} = emqx_bcast_storage:create_delivery(DeliveryId, MsgGuid, PK, <<"tpl">>, DNs, 3),
    ?assertEqual(0, D#bcast_msg.counter),
    ?assertEqual(3, D#bcast_msg.target_ack_count),
    {ok, Ids} = emqx_bcast_storage:get_device_deliveries({PK, <<"D1">>}),
    ?assertEqual([DeliveryId], Ids).

-doc "claim no_more on a fresh missing-row entry skips it (mria lag guard);\n"
"the orphan scan then removes the genuinely stale entry.".
t_claim_no_more_cleans_stale_index(_Config) ->
    {_ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    Payload = <<"stale claim">>,
    Hash = crypto:hash(sha256, Payload),
    emqx_bcast_storage:create_message(<<"stale-claim-api-id">>, MsgGuid, Hash, Payload),
    PK = <<"PSTALE">>,
    DN = <<"DSTALE">>,
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [DN]),
    ?assertEqual(1, emqx_bcast_storage:pending_delivery_count()),
    %% Simulate the two-phase delete crash window: the canonical delivery
    %% record disappeared while its index entry and quota count survived.
    ok = mnesia:dirty_delete(bcast_msg, DeliveryId),
    ?assertMatch(
        [{DN, {no_more, _}}],
        emqx_bcast_storage:claim_want_next_batch([
            #{residual => true, clientid => DN, product_key => PK, topics => []}
        ])
    ),
    %% The entry is fresh (appended moments ago): a concurrent promotion on
    %% the peer core might still be replicating its rows, so the claim
    %% skips instead of dropping - the index entry and quota survive.
    ?assertEqual(1, emqx_bcast_storage:pending_delivery_count()),
    %% The bounded orphan scan is the designated repair path for genuinely
    %% stale entries. It applies the same replication-lag rule as the claim
    %% path, so the repair happens once the entry is past that window: age the
    %% entry instead of sleeping through it.
    backdate_index_entry(PK, DN, DeliveryId),
    emqx_bcast_storage:cleanup_expired(),
    ?assertEqual(0, emqx_bcast_storage:pending_delivery_count()),
    ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, DN})).

-doc "A claim whose head entry is dropped (residual) must not deadlock\n"
"when the remaining entries only retry (topic mismatch) - the anchor\n"
"re-anchors to the new head (regression).".
t_claim_no_deadlock_on_dropped_head(_Config) ->
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"deadlock guard">>),
    PK = <<"PDEADLOCK">>,
    DN = <<"DDEADLOCK">>,
    DeliveryA = emqx_bcast_utils:gen_guid(),
    DeliveryB = emqx_bcast_utils:gen_guid(),
    {ok, _} = emqx_bcast_storage:create_delivery(DeliveryA, MsgGuid, PK, <<"tpl">>, [DN], 1),
    {ok, _} = emqx_bcast_storage:create_delivery(DeliveryB, MsgGuid, PK, <<"tpl">>, [DN], 1),
    %% Drop the FIFO head entry from the index: the entries entry goes away but
    %% the queue residual stays (lazy removal), so the claim walk sees a
    %% dropped head followed by a topic-mismatch entry that would retry
    %% forever if the wrap anchor pointed at the vanished head.
    ok = emqx_bcast_storage:remove_index_entries(PK, [DN], DeliveryA),
    Parent = self(),
    {Pid, Ref} = spawn_monitor(fun() ->
        Parent !
            {
                claim_result,
                self(),
                emqx_bcast_storage:claim_want_next_batch([
                    #{
                        residual => true,
                        clientid => DN,
                        product_key => PK,
                        topics => [{<<"nomatch">>, 1}]
                    }
                ])
            }
    end),
    receive
        {claim_result, Pid, [{DN, {no_more, _}}]} ->
            ok;
        {claim_result, Pid, Other} ->
            ct:fail("unexpected claim result: ~p", [Other]);
        {'DOWN', Ref, process, Pid, Reason} ->
            ct:fail("claim process died: ~p", [Reason])
    after 5000 ->
        exit(Pid, kill),
        ct:fail("claim did not terminate (anchor deadlock)")
    end,
    %% DeliveryB must still be claimable with the matching topic.
    [{DN, {ok, [_]}}] = emqx_bcast_storage:claim_want_next_batch([
        #{residual => true, clientid => DN, product_key => PK, topics => [{<<"tpl">>, 1}]}
    ]).

-doc "register_device / unregister_device use the keyed path and respect\n"
"the current channel pid.".
t_unregister_device_keyed(_Config) ->
    PK = <<"PREGKEY">>,
    DN = <<"DREGKEY">>,
    Pid1 = spawn(fun() ->
        receive
            stop -> ok
        end
    end),
    Pid2 = spawn(fun() ->
        receive
            stop -> ok
        end
    end),
    try
        emqx_bcast:register_device(PK, DN, Pid1),
        ?assertEqual({ok, Pid1}, emqx_bcast:lookup_device({PK, DN})),
        %% A stale pid (takeover) must not delete the current holder.
        emqx_bcast:unregister_device(PK, DN, Pid2),
        ?assertEqual({ok, Pid1}, emqx_bcast:lookup_device({PK, DN})),
        %% The current holder's disconnect does delete the entry.
        emqx_bcast:unregister_device(PK, DN, Pid1),
        ?assertEqual({error, not_found}, emqx_bcast:lookup_device({PK, DN}))
    after
        exit(Pid1, kill),
        exit(Pid2, kill)
    end.

-doc "process_ack_batch returns a per-ack list; the pull_server_pool ack_batch\n"
"worker must complete without crashing (regression).".
t_ack_batch_worker_no_crash(_Config) ->
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"ack batch no crash">>),
    PK = <<"PACKB">>,
    DN = <<"DACKB">>,
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = emqx_bcast_storage:create_delivery(DeliveryId, MsgGuid, PK, <<"tpl">>, [DN], 1),
    %% process_ack_batch returns a per-ack result LIST, never ok; the
    %% old ok = pattern in the spawned ack worker badmatched every batch.
    Results = emqx_bcast_storage:process_ack_batch([{PK, DN, DeliveryId}]),
    ?assertEqual([counted], Results),
    ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, DN})),
    %% Full pull_server_pool ack_batch path (cast + spawned worker) must
    %% complete the ack without crashing: fresh delivery, ack through the
    %% pool, index clears.
    DeliveryId2 = emqx_bcast_utils:gen_guid(),
    {ok, _} = emqx_bcast_storage:create_delivery(DeliveryId2, MsgGuid, PK, <<"tpl">>, [DN], 1),
    emqx_bcast_pull_server_pool:ack_batch([{PK, DN, DeliveryId2}]),
    ?assert(
        wait_until(
            fun() -> emqx_bcast_storage:get_device_deliveries({PK, DN}) =:= {ok, []} end,
            100
        )
    ).

-doc "begin_pools_restart snapshots only the called shard's inflight marks\n"
"(regression).".
t_begin_pools_restart_snapshot_own_shard(_Config) ->
    Shard0 = 0,
    Shard1 = 1,
    Now = erlang:system_time(millisecond),
    seed_claim_row(<<"R5P">>, <<"R5C0">>, 11, Now, Shard0),
    seed_claim_row(<<"R5P">>, <<"R5C1">>, 22, Now, Shard1),
    try
        {ok, Marks0} =
            gen_server:call(
                emqx_bcast_pull_shard:shard_name(Shard0), begin_pools_restart, infinity
            ),
        {ok, Marks1} =
            gen_server:call(
                emqx_bcast_pull_shard:shard_name(Shard1), begin_pools_restart, infinity
            ),
        %% Each shard returns ONLY its own marks (not the 4x aggregate).
        ?assertEqual([{<<"R5C0">>, 11, <<"R5P">>}], Marks0),
        ?assertEqual([{<<"R5C1">>, 22, <<"R5P">>}], Marks1)
    after
        gen_server:cast(emqx_bcast_pull_shard:shard_name(Shard0), {abort_pools_restart}),
        gen_server:cast(emqx_bcast_pull_shard:shard_name(Shard1), {abort_pools_restart}),
        cleanup_row(<<"R5P">>, <<"R5C0">>),
        cleanup_row(<<"R5P">>, <<"R5C1">>)
    end.

-doc "abort_pools_restart replays deferred deliver_results (regression): a\n"
"shard armed during a restart that is then aborted must not keep held\n"
"inflight marks forever (window=1 stall).".
t_abort_pools_restart_replays_deferred(_Config) ->
    DN = <<"N1DN">>,
    PK = <<"N1PK">>,
    %% The mark lives on shard_of(PK, DN): mark_current/clear_inflight_mark
    %% resolve the table by the client's shard, so the test must insert
    %% into that same shard's inflight table.
    Shard = emqx_bcast_pull_shard:shard_of(PK, DN),
    Pool = emqx_bcast_pull_shard:shard_name(Shard),
    Tag = 424242,
    seed_claim_row(PK, DN, Tag, erlang:system_time(millisecond), Shard),
    try
        {ok, _Marks} = gen_server:call(Pool, begin_pools_restart, infinity),
        %% A deliver_results batch arrives while pools_restarting: deferred
        %% (kept, marks held).
        gen_server:cast(Pool, {deliver_results, [{DN, no_more}], [{DN, Tag, PK}]}),
        %% The restart is aborted (a sibling reported restart_in_progress):
        %% the deferred batch must be replayed so the held claim is cleared.
        gen_server:cast(Pool, {abort_pools_restart}),
        ?assert(
            wait_until(fun() -> row_claim_of(PK, DN) =:= undefined end, 100)
        )
    after
        gen_server:cast(Pool, {abort_pools_restart}),
        cleanup_row(PK, DN)
    end.

-doc "A delivery whose claim lease expires is redelivered; the client's ack\n"
"must decrement the pending quota exactly once, whatever the ack count\n"
"(delivery redelivery accounting - bug report).".
t_lease_expiry_redelivery_ack_accounting(_Config) ->
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"lease accounting">>),
    PK = <<"PLEASEA">>,
    DN = <<"DLEASEA">>,
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = emqx_bcast_storage:create_delivery(DeliveryId, MsgGuid, PK, <<"tpl">>, [DN], 1),
    ?assertEqual(1, emqx_bcast_storage:pending_delivery_count()),
    ?assertEqual(1, emqx_bcast_storage:pending_delivery_count_for({PK, DN})),
    %% First claim = first delivery.
    [{DN, {ok, [M1]}}] = emqx_bcast_storage:claim_want_next_batch([
        #{residual => true, clientid => DN, product_key => PK, topics => [{<<"tpl">>, 1}]}
    ]),
    ?assertEqual(1, emqx_bcast_storage:pending_delivery_count()),
    %% Force the claim lease to expire: the inflight ts is rewritten so the
    %% next claim releases the entry back to the queue (redelivery).
    expire_inflight(PK, DN, DeliveryId),
    %% Second claim: lease expired -> the SAME delivery is claimed again.
    [{DN, {ok, [M2]}}] = emqx_bcast_storage:claim_want_next_batch([
        #{residual => true, clientid => DN, product_key => PK, topics => [{<<"tpl">>, 1}]}
    ]),
    ?assertEqual(maps:get(delivery_id, M1), maps:get(delivery_id, M2)),
    ?assertEqual(1, emqx_bcast_storage:pending_delivery_count()),
    %% Client acks once: pending quota must go 1 -> 0 (never negative).
    ?assertEqual([counted], emqx_bcast_storage:process_ack_batch([{PK, DN, DeliveryId}])),
    ?assertEqual(0, emqx_bcast_storage:pending_delivery_count()),
    ?assertEqual(0, emqx_bcast_storage:pending_delivery_count_for({PK, DN})),
    ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, DN})),
    %% A duplicate PUBACK must be a no-op on the counters.
    ?assertEqual([not_found], emqx_bcast_storage:process_ack_batch([{PK, DN, DeliveryId}])),
    ?assertEqual(0, emqx_bcast_storage:pending_delivery_count()),
    ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, DN})).

%% Rewrite the shard's inflight timestamp for a delivery so the claim
%% lease appears expired (PENDING_TTL_MS backdated). The shard is the same
%% phash2 partition emqx_bcast_index_owner uses internally (shard_of is not
%% exported).
expire_inflight(PK, DN, Did) ->
    Shard = erlang:phash2({PK, DN}, emqx_bcast_index_owner:shard_count()),
    Name = list_to_atom("emqx_bcast_index_owner_" ++ integer_to_list(Shard)),
    Old = sys:get_state(Name),
    Infl = maps:get(inflights, Old),
    Key = {PK, DN},
    Key3 = {PK, DN, Did},
    DeviceInfl = maps:get(Key, Infl, #{}),
    case maps:get(Key3, DeviceInfl, undefined) of
        undefined ->
            ok;
        {_Ts, Tag} ->
            DeviceInfl1 = maps:put(Key3, {0, Tag}, DeviceInfl),
            New = Old#{inflights => maps:put(Key, DeviceInfl1, Infl)},
            sys:replace_state(Name, fun(_) -> New end),
            ok
    end.
-doc "cleanup_expired repairs orphaned index entries and quota counts.".
t_cleanup_expired_repairs_orphan_index(_Config) ->
    {_ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    Payload = <<"orphan cleanup">>,
    Hash = crypto:hash(sha256, Payload),
    emqx_bcast_storage:create_message(<<"orphan-api-id">>, MsgGuid, Hash, Payload),
    PK = <<"PORPHAN">>,
    DN = <<"DORPHAN">>,
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [DN]),
    ok = mnesia:dirty_delete(bcast_msg, DeliveryId),
    ?assertEqual(1, emqx_bcast_storage:pending_delivery_count()),
    %% The scan shares the claim path's replication-lag rule, so age the entry
    %% past that window instead of sleeping through it.
    backdate_index_entry(PK, DN, DeliveryId),
    emqx_bcast_storage:cleanup_expired(),
    ?assertEqual(0, emqx_bcast_storage:pending_delivery_count()),
    ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, DN})).

-doc "A duplicate ack (redelivery after a claim-lease expiry) must not\n"
"complete the delivery early: only acks that actually removed a live device\n"
"entry enter the delivery's ACK set (bug report).".
t_redelivery_duplicate_ack_no_early_complete(_Config) ->
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"dup ack accounting">>),
    PK = <<"PDUPACK">>,
    DN1 = <<"DDUPACK1">>,
    DN2 = <<"DDUPACK2">>,
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = emqx_bcast_storage:create_delivery(DeliveryId, MsgGuid, PK, <<"tpl">>, [DN1, DN2], 2),
    ?assertEqual(2, emqx_bcast_storage:pending_delivery_count()),
    %% DN1 is claimed (delivered) once, then redelivered after a lease
    %% expiry (the client was too slow to ack).
    [{DN1, {ok, [_]}}] = emqx_bcast_storage:claim_want_next_batch([
        #{residual => true, clientid => DN1, product_key => PK, topics => [{<<"tpl">>, 1}]}
    ]),
    expire_inflight(PK, DN1, DeliveryId),
    [{DN1, {ok, [_]}}] = emqx_bcast_storage:claim_want_next_batch([
        #{residual => true, clientid => DN1, product_key => PK, topics => [{<<"tpl">>, 1}]}
    ]),
    %% The client acks the delivery TWICE (first + redelivered PUBLISH).
    ?assertEqual([counted], emqx_bcast_storage:process_ack_batch([{PK, DN1, DeliveryId}])),
    ?assertEqual([not_found], emqx_bcast_storage:process_ack_batch([{PK, DN1, DeliveryId}])),
    %% The delivery must NOT be complete: DN2's entry is still pending and
    %% claimable (the target set still requires DN2's ack).
    ?assertEqual({ok, [DeliveryId]}, emqx_bcast_storage:get_device_deliveries({PK, DN2})),
    ?assertEqual(1, emqx_bcast_storage:pending_delivery_count()),
    [{DN2, {ok, [_]}}] = emqx_bcast_storage:claim_want_next_batch([
        #{residual => true, clientid => DN2, product_key => PK, topics => [{<<"tpl">>, 1}]}
    ]),
    %% DN2's ack completes the delivery.
    ?assertEqual([counted], emqx_bcast_storage:process_ack_batch([{PK, DN2, DeliveryId}])),
    ?assertEqual(0, emqx_bcast_storage:pending_delivery_count()),
    ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, DN1})),
    ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, DN2})),
    ok = wait_delivery_rows_gone(DeliveryId).

-doc "qos0_fanout_nodes targets only the nodes hosting the listed devices\n"
"and falls back to all nodes when the global session registry is\n"
"disabled (enable_session_registry=false).".
t_qos0_fanout_nodes(_Config) ->
    Self = node(),
    %% undefined = every running node (PubBroadcast).
    Nodes = emqx_bcast_pull_server_pool:qos0_fanout_nodes(undefined),
    ?assert(lists:member(Self, Nodes)),
    %% An explicit DeviceNames list with no online channels falls back to
    %% the local node.
    ?assertEqual([Self], emqx_bcast_pull_server_pool:qos0_fanout_nodes([<<"Q0FN1">>])),
    %% With the global registry disabled, an explicit list must STILL
    %% fan out to every node (lookup_channels degrades to node-local and a
    %% targeted fanout would silently miss remote devices).
    Prev = emqx:get_config([broker, enable_session_registry]),
    try
        _ = emqx:update_config([broker, enable_session_registry], false),
        ?assertEqual(
            Nodes,
            emqx_bcast_pull_server_pool:qos0_fanout_nodes([<<"Q0FN1">>])
        )
    after
        _ = emqx:update_config([broker, enable_session_registry], Prev)
    end.

-doc "A claim over a mixed queue (a lazy-residual non-head entry among\n"
"topic-mismatch retries) must terminate and keep the claimable entry\n"
"claimable - a dropped non-head entry must not reset the wrap anchor\n"
"(keep_anchor).".
t_claim_mixed_queue_residual_nonhead_terminates(_Config) ->
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"mixed queue">>),
    PK = <<"PMIXED">>,
    DN = <<"DMIXED">>,
    DA = emqx_bcast_utils:gen_guid(),
    DB = emqx_bcast_utils:gen_guid(),
    {ok, _} = emqx_bcast_storage:create_delivery(DA, MsgGuid, PK, <<"tpl">>, [DN], 1),
    {ok, _} = emqx_bcast_storage:create_delivery(DB, MsgGuid, PK, <<"tpl">>, [DN], 1),
    %% Remove B: its queue residual stays (index entry gone) as a lazy residual.
    ok = emqx_bcast_storage:remove_index_entries(PK, [DN], DB),
    %% Claim with a mismatched topic: both entries are skipped; the claim
    %% must terminate (not wedge) with A left in the queue. A carries the
    %% residual, which is what lets the pull side tell "not claimable yet"
    %% from "drained" and re-arm the client instead of stranding it.
    [{DN, {no_more, 1}}] = emqx_bcast_storage:claim_want_next_batch([
        #{residual => true, clientid => DN, product_key => PK, topics => [{<<"nomatch">>, 1}]}
    ]),
    %% A is still claimable with the matching topic.
    [{DN, {ok, [Map]}}] = emqx_bcast_storage:claim_want_next_batch([
        #{residual => true, clientid => DN, product_key => PK, topics => [{<<"tpl">>, 1}]}
    ]),
    ?assertEqual(DA, maps:get(delivery_id, Map)).

-doc "The global pending quota must never go negative under redelivery +\n"
"duplicate ack (bug report): create -> claim -> lease expiry -> claim again\n"
"-> ack -> duplicate ack, repeatedly; quota returns to 0 after each cycle.".
t_quota_never_negative_under_redelivery(_Config) ->
    PK = <<"PNEGQ">>,
    DN = <<"DNEGQ">>,
    lists:foreach(
        fun(I) ->
            {_ApiMsgId, MsgGuid} = create_test_msg(<<"neg q ", (integer_to_binary(I))/binary>>),
            DeliveryId = emqx_bcast_utils:gen_guid(),
            {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [DN]),
            ?assertEqual(1, emqx_bcast_storage:pending_delivery_count()),
            %% Claim (deliver) -> lease expiry -> claim again (redelivery).
            [{DN, {ok, [_]}}] = emqx_bcast_storage:claim_want_next_batch([
                #{residual => true, clientid => DN, product_key => PK, topics => [{<<"tpl">>, 1}]}
            ]),
            expire_inflight(PK, DN, DeliveryId),
            [{DN, {ok, [_]}}] = emqx_bcast_storage:claim_want_next_batch([
                #{residual => true, clientid => DN, product_key => PK, topics => [{<<"tpl">>, 1}]}
            ]),
            %% The client acks both deliveries (duplicate PUBACKs).
            ?assertEqual([counted], emqx_bcast_storage:process_ack_batch([{PK, DN, DeliveryId}])),
            ?assertEqual([not_found], emqx_bcast_storage:process_ack_batch([{PK, DN, DeliveryId}])),
            Quota = emqx_bcast_storage:pending_delivery_count(),
            ?assert(Quota >= 0),
            ?assertEqual(0, Quota)
        end,
        lists:seq(1, 100)
    ).

-doc "An unmatched global reservation release is clamped at zero instead of\n"
"leaving the admission counter negative until the periodic recount.".
t_global_quota_clamps_unmatched_release(_Config) ->
    Previous = emqx_bcast_storage:pending_delivery_count(),
    true = ets:update_element(bcast_quota_ets, global, {2, 0}),
    try
        ok = emqx_bcast_index_owner:release_global_local(1),
        ?assertEqual(0, emqx_bcast_storage:pending_delivery_count())
    after
        true = ets:update_element(bcast_quota_ets, global, {2, Previous})
    end.

-doc "A rebuild must treat legacy meta rows as read-only evidence. It must not\n"
"rewrite them, including rows beyond the cleanup scan budget; a bounded scan\n"
"that stopped early and rewrote the rest would corrupt old backlog state.".
t_backfill_preserves_live_meta_over_budget(_Config) ->
    PK = <<"PN2">>,
    DN = <<"DN2">>,
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"n2 backfill">>),
    %% Write more than ?CLEANUP_BUDGET (10000) deliveries WITH existing meta
    %% rows. A bounded read-side scan (the bug) would drop the
    %% continuation and re-write the rows beyond the budget, resetting
    %% their counters from the legacy bcast_msg.counter (0) to Target.
    N = 10005,
    Now = emqx_bcast_utils:now_sec(),
    lists:foreach(
        fun(_I) ->
            Did = emqx_bcast_utils:gen_guid(),
            ok = mnesia:dirty_write(#bcast_msg{
                delivery_id = Did,
                msg_id = MsgGuid,
                product_key = PK,
                topic_template = <<"tpl">>,
                target_ack_count = 5,
                counter = 0,
                device_names = [DN],
                created_at = Now,
                expires_at = Now + 86400
            }),
            ok = mnesia:dirty_write(#bcast_msg_meta{
                delivery_id = Did,
                msg_id = MsgGuid,
                topic_template = <<"tpl">>,
                counter = 3
            })
        end,
        lists:seq(1, N)
    ),
    %% Trigger the takeover rebuild.
    ok = emqx_bcast_index_owner:rebuild_index(),
    %% Legacy rows are not rewritten by recovery.
    Counters = mnesia:dirty_select(
        bcast_msg_meta,
        [{#bcast_msg_meta{counter = '$1', _ = '_'}, [], ['$1']}]
    ),
    ?assertEqual(N, length(Counters)),
    ?assertEqual(N, length([C || C <- Counters, C =:= 3])),
    %% Every legacy delivery is still claimable from the rebuilt index.
    {ok, Indexed} = emqx_bcast_storage:get_device_deliveries({PK, DN}),
    ?assertEqual(N, length(Indexed)).

-doc "A legacy meta remaining counter never acknowledges an unnamed device.\n"
"Recovery indexes every target; only device ACKs can complete the delivery,\n"
"and the old rows are cleaned when the complete aggregate snapshot is durable.".
t_backfill_normalizes_legacy_remaining_meta(_Config) ->
    PK = <<"PLEGACYREMAIN">>,
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"legacy remaining meta">>),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    Now = emqx_bcast_utils:now_sec(),
    ok = mnesia:dirty_write(#bcast_msg{
        delivery_id = DeliveryId,
        msg_id = MsgGuid,
        product_key = PK,
        topic_template = <<"tpl">>,
        target_ack_count = 3,
        counter = 1,
        device_names = [<<"D1">>, <<"D2">>, <<"D3">>],
        created_at = Now,
        expires_at = Now + 86400
    }),
    ok = mnesia:dirty_write(#bcast_msg_meta{
        delivery_id = DeliveryId,
        msg_id = MsgGuid,
        topic_template = <<"tpl">>,
        counter = 1
    }),
    ok = mnesia:dirty_write(#bcast_msg_meta_counter{
        delivery_id = DeliveryId,
        counter = 1
    }),
    ok = emqx_bcast_index_owner:rebuild_index(),
    %% The meta counters are legacy evidence only; no device is acknowledged.
    ?assertMatch([#bcast_msg_meta{counter = 1}], mnesia:dirty_read(bcast_msg_meta, DeliveryId)),
    ?assertMatch(
        [#bcast_msg_meta_counter{counter = 1}],
        mnesia:dirty_read(bcast_msg_meta_counter, DeliveryId)
    ),
    ?assertEqual(3, delivery_pending(DeliveryId)),
    [D1, D2, D3] = [<<"D1">>, <<"D2">>, <<"D3">>],
    lists:foreach(
        fun(DN) ->
            ?assertEqual({ok, [DeliveryId]}, emqx_bcast_storage:get_device_deliveries({PK, DN}))
        end,
        [D1, D2, D3]
    ),
    counted = emqx_bcast_storage:process_ack(PK, D1, DeliveryId),
    ok = flush_and_wait_acked(DeliveryId, [D1]),
    ?assertMatch([#bcast_msg{}], mnesia:dirty_read(bcast_msg, DeliveryId)),
    ?assertEqual(2, delivery_pending(DeliveryId)),
    counted = emqx_bcast_storage:process_ack(PK, D2, DeliveryId),
    counted = emqx_bcast_storage:process_ack(PK, D3, DeliveryId),
    ok = wait_delivery_rows_gone(DeliveryId).

-doc "process_ack removes the delivery index entry for the acking device.".
t_process_ack(_Config) ->
    {ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    Payload = <<"ack test">>,
    Hash = crypto:hash(sha256, Payload),
    emqx_bcast_storage:create_message(ApiMsgId, MsgGuid, Hash, Payload),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    DNs = [<<"DA">>, <<"DB">>],
    PK = <<"PA">>,
    {ok, _} = emqx_bcast_storage:create_delivery(DeliveryId, MsgGuid, PK, <<"tpl">>, DNs, 2),
    emqx_bcast_storage:process_ack(PK, <<"DA">>, DeliveryId),
    {ok, IdsA} = emqx_bcast_storage:get_device_deliveries({PK, <<"DA">>}),
    ?assertEqual([], IdsA),
    {ok, IdsB} = emqx_bcast_storage:get_device_deliveries({PK, <<"DB">>}),
    ?assertEqual([DeliveryId], IdsB).

-doc "PendingCount follows the durable aggregate ACK set, including a partial\n"
"flush from devices that share one index shard.".
t_mgmt_pending_count_tracks_partial_ack_in_same_shard(_Config) ->
    PK = <<"PMGMTPART">>,
    [A, B] = same_shard_dns(PK, 0, 2),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"mgmt partial ack">>),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [A, B]),
    counted = emqx_bcast_storage:process_ack(PK, A, DeliveryId),
    ok = flush_and_wait_acked(DeliveryId, [A]),
    Id = emqx_bcast_utils:guid_to_uuid(DeliveryId),
    {ok, 200, _, Resp} = emqx_bcast_api:handle(get, [<<"deliveries">>, Id], #{}),
    ?assertEqual(1, maps:get(<<"PendingCount">>, Resp)),
    counted = emqx_bcast_storage:process_ack(PK, B, DeliveryId),
    {error, 404, _, Gone} = wait_delivery_not_found(Id),
    ?assertEqual(<<"DeliveryNotFound">>, maps:get(<<"Code">>, Gone)).

-doc "PendingCount is the exact number of target devices without durable ACK\n"
"evidence, across devices on different index shards.".
t_mgmt_pending_count_completed_part_plus_partial_ack(_Config) ->
    PK = <<"PMGMTMIXED">>,
    [A] = same_shard_dns(PK, 0, 1),
    [B1, B2] = same_shard_dns(PK, 1, 2),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"mgmt completed plus partial">>),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [A, B1, B2]),
    counted = emqx_bcast_storage:process_ack(PK, A, DeliveryId),
    ok = flush_and_wait_acked(DeliveryId, [A]),
    ok = wait_delivery_pending(DeliveryId, 2),
    counted = emqx_bcast_storage:process_ack(PK, B1, DeliveryId),
    ok = flush_and_wait_acked(DeliveryId, [A, B1]),
    ok = wait_delivery_pending(DeliveryId, 1),
    Id = emqx_bcast_utils:guid_to_uuid(DeliveryId),
    {ok, 200, _, Resp} = emqx_bcast_api:handle(get, [<<"deliveries">>, Id], #{}),
    ?assertEqual(1, maps:get(<<"PendingCount">>, Resp)),
    counted = emqx_bcast_storage:process_ack(PK, B2, DeliveryId),
    {error, 404, _, Gone} = wait_delivery_not_found(Id),
    ?assertEqual(<<"DeliveryNotFound">>, maps:get(<<"Code">>, Gone)).

-doc "the delivery record is deleted once all devices have acked.".
t_process_ack_all_devices(_Config) ->
    {ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    Payload = <<"ack all">>,
    Hash = crypto:hash(sha256, Payload),
    emqx_bcast_storage:create_message(ApiMsgId, MsgGuid, Hash, Payload),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    DNs = [<<"DX">>],
    PK = <<"PX">>,
    {ok, _} = emqx_bcast_storage:create_delivery(DeliveryId, MsgGuid, PK, <<"tpl">>, DNs, 1),
    emqx_bcast_storage:process_ack(PK, <<"DX">>, DeliveryId),
    ?assert(wait_until(fun() -> mnesia:dirty_read(bcast_msg, DeliveryId) =:= [] end, 100)).

-doc "Completion removes the canonical and ACK rows together; new deliveries write no legacy rows.".
t_ack_completion_clears_msg_tables(_Config) ->
    PK = <<"PACTC">>,
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"ack clears tables">>),
    %% Several devices ack the SAME delivery; the counter is decremented
    %% once per device (possibly from different shards) and the delivery
    %% rows must vanish after the last ack.
    DNs = [iolist_to_binary([<<"DACTC">>, integer_to_binary(I)]) || I <- lists:seq(1, 8)],
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, DNs),
    ?assertEqual(length(DNs), emqx_bcast_storage:pending_delivery_count()),
    Results = emqx_bcast_storage:process_ack_batch([{PK, DN, DeliveryId} || DN <- DNs]),
    ?assertEqual([counted || _ <- DNs], Results),
    ?assertEqual(0, emqx_bcast_storage:pending_delivery_count()),
    ok = wait_delivery_rows_gone(DeliveryId).

-doc "duplicate acks are idempotent and do not corrupt the index.".
t_process_ack_duplicate(_Config) ->
    {ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    Payload = <<"dup ack">>,
    Hash = crypto:hash(sha256, Payload),
    emqx_bcast_storage:create_message(ApiMsgId, MsgGuid, Hash, Payload),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    DNs = [<<"DD">>, <<"DE">>],
    PK = <<"PD">>,
    {ok, _} = emqx_bcast_storage:create_delivery(DeliveryId, MsgGuid, PK, <<"tpl">>, DNs, 2),
    emqx_bcast_storage:process_ack(PK, <<"DD">>, DeliveryId),
    emqx_bcast_storage:process_ack(PK, <<"DD">>, DeliveryId),
    {ok, Ids} = emqx_bcast_storage:get_device_deliveries({PK, <<"DE">>}),
    ?assertEqual([DeliveryId], Ids).

-doc "An ACK flush writes one aggregate snapshot; rebuild, duplicate ACK and final completion stay consistent.".
t_counted_ack_counter_and_marker_atomic(_Config) ->
    PK = <<"PATOM">>,
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"atomic ack">>),
    [A] = same_shard_dns(PK, 7, 1),
    [B] = same_shard_dns(PK, 8, 1),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = emqx_bcast_storage:create_delivery(DeliveryId, MsgGuid, PK, <<"tpl">>, [A, B], 2),
    counted = emqx_bcast_storage:process_ack(PK, A, DeliveryId),
    ok = flush_and_wait_acked(DeliveryId, [A]),
    ?assertEqual(1, delivery_pending(DeliveryId)),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_part_accounted, DeliveryId)),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_meta_counter, DeliveryId)),
    %% a rebuild keeps A acked and the counter untouched; B keeps its entry
    ok = emqx_bcast_index_owner:rebuild_index(),
    {ok, []} = emqx_bcast_storage:get_device_deliveries({PK, A}),
    {ok, [DeliveryId]} = emqx_bcast_storage:get_device_deliveries({PK, B}),
    ?assertEqual(1, delivery_pending(DeliveryId)),
    %% a duplicate ack of A is not counted again
    not_found = emqx_bcast_storage:process_ack(PK, A, DeliveryId),
    ?assertEqual(1, delivery_pending(DeliveryId)),
    ?assertEqual([A], acked_devices(DeliveryId)),
    %% B's ack completes the delivery exactly once; all rows go away
    counted = emqx_bcast_storage:process_ack(PK, B, DeliveryId),
    ok = wait_delivery_rows_gone(DeliveryId).

-doc "Partial ACKs across batches coalesce into one durable row, not one replicated write per ACK.".
t_ack_batch_coalesces_partial_markers(_Config) ->
    PK = <<"PACKCOALESCE">>,
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"coalesce partial acks">>),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    DeliveryShard = emqx_bcast_index_owner:shard_of_delivery(DeliveryId),
    DeviceShard = (DeliveryShard + 1) rem emqx_bcast_index_owner:shard_count(),
    DNs = same_shard_dns(PK, DeviceShard, 200),
    AckedDNs = lists:sublist(DNs, 100),
    {Acked1, Acked2} = lists:split(50, AckedDNs),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, DNs),
    {_, DeliveryName, _} = delivery_owner(DeliveryId),
    ok = sys:suspend(DeliveryName),
    try
        ?assertEqual(
            [counted || _ <- Acked1],
            emqx_bcast_storage:process_ack_batch([
                {PK, DN, DeliveryId}
             || DN <- Acked1
            ])
        ),
        ?assertEqual(
            [counted || _ <- Acked2],
            emqx_bcast_storage:process_ack_batch([
                {PK, DN, DeliveryId}
             || DN <- Acked2
            ])
        )
    after
        ok = sys:resume(DeliveryName)
    end,
    ok = flush_and_wait_acked(DeliveryId, AckedDNs),
    [#bcast_msg_acked{device_names = MarkerDNs}] =
        mnesia:dirty_read(bcast_msg_acked, DeliveryId),
    ?assertEqual(lists:sort(AckedDNs), MarkerDNs).

-doc "Each partial flush appends only new names; the last ACK removes every marker and retry name.".
t_ack_flush_appends_only_new_names(_Config) ->
    PK = <<"PACKAPPEND">>,
    Round1 = same_shard_dns(PK, 7, 2),
    Round2 = same_shard_dns(PK, 8, 2),
    Round3 = same_shard_dns(PK, 9, 2),
    [Last] = same_shard_dns(PK, 10, 1),
    DNs = Round1 ++ Round2 ++ Round3 ++ [Last],
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"append only new ack names">>),
    DeliveryId = delivery_id_off_device_shards(PK, DNs),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, DNs),
    SourceShards = lists:usort([emqx_bcast_index_owner:shard_of({PK, DN}) || DN <- DNs]),
    Rounds = [Round1, Round2, Round3],
    lists:foldl(
        fun(Round, Persisted) ->
            ?assertEqual(
                lists:duplicate(length(Round), counted),
                emqx_bcast_storage:process_ack_batch([
                    {PK, DN, DeliveryId}
                 || DN <- Round
                ])
            ),
            ok = force_delivery_ack_flush(DeliveryId),
            Expected = Persisted ++ [lists:sort(Round)],
            AckedDNs = lists:append(Expected),
            ok = wait_delivery_acked(DeliveryId, AckedDNs),
            ?assertEqual(lists:sort(Expected), marker_device_lists(DeliveryId)),
            ok = wait_delivery_pending(DeliveryId, length(DNs) - length(AckedDNs)),
            lists:foreach(fun wait_pending_acks_empty/1, SourceShards),
            %% Every name in this round committed, so the pending work for the
            %% delivery is gone; a later ACK starts from its own name only.
            ok = wait_delivery_cache_gone(DeliveryId),
            MarkerRows = marker_device_lists(DeliveryId),
            Pending = delivery_pending(DeliveryId),
            ok = force_delivery_ack_flush(DeliveryId),
            ?assertEqual(MarkerRows, marker_device_lists(DeliveryId)),
            ?assertEqual(Pending, delivery_pending(DeliveryId)),
            Expected
        end,
        [],
        Rounds
    ),
    counted = emqx_bcast_storage:process_ack(PK, Last, DeliveryId),
    ok = force_delivery_ack_flush(DeliveryId),
    ok = wait_delivery_rows_gone(DeliveryId),
    lists:foreach(fun wait_pending_acks_empty/1, SourceShards),
    ?assertNot(owner_has_ack_progress(DeliveryId)),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_acked, DeliveryId)).

-doc "Cleanup frees stale progress slots after lost forget casts and retains live progress.".
t_ack_cleanup_reclaims_progress_without_forget(_Config) ->
    PK = <<"PACKPROGRESS">>,
    [A, B] = same_shard_dns(PK, 4, 2),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"stale ack progress">>),
    [Live, Next] = reverse_order_dids(PK, A, 7, 2),
    {ok, _} = create_tpl_delivery(Live, MsgGuid, PK, [A, B]),
    {ok, _} = create_tpl_delivery(Next, MsgGuid, PK, [A, B]),
    counted = emqx_bcast_storage:process_ack(PK, A, Live),
    ok = wait_pending_acks_empty(4),
    Name = index_shard_name(7),
    _ = sys:replace_state(Name, fun(State = #{delivery_ack_progress := Progress}) ->
        Hint = maps:get(Live, Progress),
        Stale = maps:from_keys(lists:seq(1, 4095), Hint),
        State#{delivery_ack_progress => Stale#{Live => Hint}}
    end),
    ok = gen_server:call(Name, {cleanup_local}, 5000),
    ?assertEqual([Live], maps:keys(maps:get(delivery_ack_progress, owner_state(7)))),
    counted = emqx_bcast_storage:process_ack(PK, A, Next),
    ok = wait_pending_acks_empty(4),
    ?assert(owner_has_ack_progress(Next)).

-doc "External marker progress after two owner rows forces the next flush to verify completion.".
t_ack_external_progress_after_two_rows(_Config) ->
    PK = <<"PACKEXTLATER">>,
    [Early, Next, Other, Last] = DNs = same_shard_dns(PK, 4, 4),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"external progress after two rows">>),
    Did = delivery_id_off_shards(PK, DNs, [0]),
    {ok, _} = create_tpl_delivery(Did, MsgGuid, PK, DNs),
    lists:foreach(
        fun(DN) ->
            counted = emqx_bcast_storage:process_ack(PK, DN, Did),
            ok = wait_pending_acks_empty(4)
        end,
        [Early, Next]
    ),
    ?assertEqual(lists:sort([[Early], [Next]]), marker_device_lists(Did)),
    pending = emqx_bcast_storage:flush_delivery_acks(Did, sets:from_list([Other])),
    ?assertEqual(lists:sort([[Early], [Next], [Other]]), marker_device_lists(Did)),
    counted = emqx_bcast_storage:process_ack(PK, Last, Did),
    ok = wait_pending_acks_empty(4),
    ok = wait_delivery_rows_gone(Did).

-doc "Legacy consolidation plus an append keeps the row count but forces full verification.".
t_ack_legacy_consolidation_same_row_count(_Config) ->
    PK = <<"PACKLEGACYSAME">>,
    [Early, Next, Other, Last] = same_shard_dns(PK, 4, 4),
    [Legacy] = same_shard_dns(PK, 5, 1),
    DNs = [Early, Next, Other, Last, Legacy],
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"legacy consolidation same row count">>),
    Did = delivery_id_off_shards(PK, DNs, [0]),
    {ok, _} = create_tpl_delivery(Did, MsgGuid, PK, DNs),
    lists:foreach(
        fun(DN) ->
            counted = emqx_bcast_storage:process_ack(PK, DN, Did),
            ok = wait_pending_acks_empty(4)
        end,
        [Early, Next]
    ),
    ?assertEqual(lists:sort([[Early], [Next]]), marker_device_lists(Did)),
    ok = mnesia:dirty_write(#bcast_msg_part_accounted{
        delivery_id = Did,
        shard = emqx_bcast_index_owner:shard_of({PK, Legacy}),
        acked = 1
    }),
    %% The legacy consolidation rewrites both rows into one; a separate append
    %% restores the expected row count with different durable history.
    pending = emqx_bcast_storage:flush_delivery_acks(Did, sets:new()),
    ?assertEqual(1, length(marker_device_lists(Did))),
    pending = emqx_bcast_storage:flush_delivery_acks(Did, sets:from_list([Other])),
    ?assertEqual(2, length(marker_device_lists(Did))),
    counted = emqx_bcast_storage:process_ack(PK, Last, Did),
    ok = wait_pending_acks_empty(4),
    ok = wait_delivery_rows_gone(Did).

-doc "Fresh ACKs overlapping an external flush and replayed ACKs each append only new names.".
t_ack_reappend_after_two_markers(_Config) ->
    PK = <<"PACKREAPPEND">>,
    [First, Repeated, Second, Third | Rest] = DNs = lists:sort(same_shard_dns(PK, 4, 7)),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"reappend after two markers">>),
    Ack = fun(Did, Names) ->
        Results = emqx_bcast_storage:process_ack_batch([{PK, DN, Did} || DN <- Names]),
        ?assertEqual(lists:duplicate(length(Names), counted), Results),
        ok = wait_pending_acks_empty(4)
    end,
    Progress = fun(Did) ->
        Owner = owner_state(emqx_bcast_index_owner:shard_of_delivery(Did)),
        maps:get(Did, maps:get(delivery_ack_progress, Owner))
    end,
    Check = fun(Did) ->
        Ack(Did, [Repeated, Third]),
        ?assertEqual([[First, Repeated], [Second], [Third]], marker_device_lists(Did)),
        ?assertEqual(3, delivery_pending(Did)),
        ?assertNot(owner_has_ack_progress(Did))
    end,
    Local = delivery_id_off_shards(PK, DNs, [0]),
    {ok, _} = create_tpl_delivery(Local, MsgGuid, PK, DNs),
    Ack(Local, [First, Repeated]),
    ?assertEqual({5, 1, {first, 2}}, Progress(Local)),
    Ack(Local, [Second]),
    ?assertEqual({4, 2, {trusted, Second}}, Progress(Local)),
    ok = emqx_bcast_index_owner:append_batch([{PK, Repeated, Local}]),
    Check(Local),
    Ack(Local, Rest),
    ok = wait_delivery_rows_gone(Local),
    External = delivery_id_off_shards(PK, DNs, [0]),
    {ok, _} = create_tpl_delivery(External, MsgGuid, PK, DNs),
    pending = emqx_bcast_storage:flush_delivery_acks(External, [First, Repeated]),
    Ack(External, [Second]),
    ?assertEqual([[First, Repeated], [Second]], marker_device_lists(External)),
    ?assertEqual(4, delivery_pending(External)),
    ?assertNot(owner_has_ack_progress(External)),
    Check(External),
    Ack(External, [First | Rest]),
    ok = wait_delivery_rows_gone(External).

-doc "Mixed retries after two rows append only new names for sourced and legacy casts.".
t_ack_mixed_retry_appends_only_new_names(_Config) ->
    PK = <<"PACKMIXEDRETRY">>,
    [Early, Other, FreshSrc, FreshOld, LastA, LastB] = DNs = same_shard_dns(PK, 4, 6),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"mixed retry append only new names">>),
    Did = delivery_id_off_shards(PK, DNs, [0]),
    {ok, _} = create_tpl_delivery(Did, MsgGuid, PK, DNs),
    {_, _, Owner} = delivery_owner(Did),
    lists:foreach(
        fun(DN) ->
            counted = emqx_bcast_storage:process_ack(PK, DN, Did),
            ok = wait_pending_acks_empty(4)
        end,
        [Early, Other]
    ),
    ?assertEqual(lists:sort([[Early], [Other]]), marker_device_lists(Did)),
    ok = gen_server:cast(Owner, {delivery_acks, 4, [{Did, Early}, {Did, FreshSrc}]}),
    ok = force_delivery_ack_flush(Did),
    ?assertEqual(
        lists:sort([[Early], [Other], [FreshSrc]]),
        marker_device_lists(Did)
    ),
    ok = gen_server:cast(Owner, {delivery_acks, [{Did, Other}, {Did, FreshOld}]}),
    ok = force_delivery_ack_flush(Did),
    ?assertEqual(
        lists:sort([[Early], [Other], [FreshSrc], [FreshOld]]),
        marker_device_lists(Did)
    ),
    ?assertEqual(
        [counted, counted],
        emqx_bcast_storage:process_ack_batch([{PK, DN, Did} || DN <- [LastA, LastB]])
    ),
    ok = wait_pending_acks_empty(4),
    ok = wait_delivery_rows_gone(Did).

-doc "Legacy account evidence added after owner load joins the next flush instead of being deleted.".
t_ack_flush_preserves_legacy_account_added_after_owner_load(_Config) ->
    PK = <<"PACKLEGACYRACE">>,
    [A] = same_shard_dns(PK, 4, 1),
    [B] = same_shard_dns(PK, 5, 1),
    [C] = same_shard_dns(PK, 6, 1),
    [D] = same_shard_dns(PK, 7, 1),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"legacy account race">>),
    DeliveryId = delivery_id_off_device_shards(PK, [A, B, C, D]),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [A, B, C, D]),
    counted = emqx_bcast_storage:process_ack(PK, A, DeliveryId),
    ok = flush_and_wait_acked(DeliveryId, [A]),
    ?assertEqual([[A]], marker_device_lists(DeliveryId)),
    %% B's account row is valid for its one-device canonical shard.
    ok = mnesia:dirty_write(#bcast_msg_part_accounted{
        delivery_id = DeliveryId,
        shard = emqx_bcast_index_owner:shard_of({PK, B}),
        acked = 1
    }),
    counted = emqx_bcast_storage:process_ack(PK, C, DeliveryId),
    ok = force_delivery_ack_flush(DeliveryId),
    ?assertEqual(lists:usort([A, B, C]), acked_devices(DeliveryId)),
    ?assertEqual([lists:usort([A, B, C])], marker_device_lists(DeliveryId)),
    ?assertEqual(1, delivery_pending(DeliveryId)),
    counted = emqx_bcast_storage:process_ack(PK, D, DeliveryId),
    ok = wait_delivery_rows_gone(DeliveryId).

-doc "A recovered duplicate source ACK confirms without a duplicate delta row.".
t_ack_recovery_duplicate_does_not_append_bag_row(_Config) ->
    PK = <<"PACKRECOVDUP">>,
    [A] = same_shard_dns(PK, 4, 1),
    [B] = same_shard_dns(PK, 5, 1),
    ShardA = emqx_bcast_index_owner:shard_of({PK, A}),
    ShardB = emqx_bcast_index_owner:shard_of({PK, B}),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"recovered duplicate ack">>),
    DeliveryId = delivery_id_off_device_shards(PK, [A, B]),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [A, B]),
    ok = emqx_bcast_index_owner:rebuild_index(),
    {_, DeliveryName, DeliveryPid} = delivery_owner(DeliveryId),
    ok = mnesia:dirty_write(#bcast_msg_acked{
        delivery_id = DeliveryId,
        device_names = [A]
    }),
    %% Reset the owner's volatile view: only the durable row is visible.
    ok = gen_server:cast(DeliveryName, {forget_delivery_acks, DeliveryId}),
    _ = sys:get_state(DeliveryName),
    ?assertEqual(undefined, delivery_acks(DeliveryId)),
    ok = hold_owner_ack_flush(DeliveryId),
    counted = emqx_bcast_storage:process_ack(PK, A, DeliveryId),
    ok = wait_pending_acks_present(ShardA),
    ok = wait_delivery_cache(DeliveryId),
    ok = gen_server:cast(DeliveryPid, {delivery_acks, [{DeliveryId, A}]}),
    ok = force_delivery_ack_flush(DeliveryId),
    ?assertEqual([[A]], marker_device_lists(DeliveryId)),
    ?assertEqual([A], acked_devices(DeliveryId)),
    ok = wait_pending_acks_empty(ShardA),
    ?assertEqual(1, delivery_pending(DeliveryId)),
    %% Reset the volatile set again and ACK the new name. The durable A must
    %% union with the new B so the flush completes the two-device delivery.
    ok = gen_server:cast(DeliveryName, {forget_delivery_acks, DeliveryId}),
    _ = sys:get_state(DeliveryName),
    ?assertEqual(undefined, delivery_acks(DeliveryId)),
    counted = emqx_bcast_storage:process_ack(PK, B, DeliveryId),
    ok = force_delivery_ack_flush(DeliveryId),
    ok = wait_delivery_rows_gone(DeliveryId),
    ok = wait_pending_acks_empty(ShardB).

-doc "A storage recovery failure keeps the new ACK cached and the source\n"
"pending; the next flush merges durable A and B without recounting A.".
t_ack_recovery_read_failure_keeps_state_and_retries(_Config) ->
    PK = <<"PACKRECOVFAIL">>,
    [A] = same_shard_dns(PK, 4, 1),
    [B] = same_shard_dns(PK, 5, 1),
    [C] = same_shard_dns(PK, 6, 1),
    ShardB = emqx_bcast_index_owner:shard_of({PK, B}),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"ack recovery read failure">>),
    DeliveryId = delivery_id_off_device_shards(PK, [A, B, C]),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [A, B, C]),
    ok = emqx_bcast_index_owner:rebuild_index(),
    {_, _, DeliveryPid} = delivery_owner(DeliveryId),
    %% A was persisted by an earlier owner view; the volatile cache is empty.
    ok = mnesia:dirty_write(#bcast_msg_acked{delivery_id = DeliveryId, device_names = [A]}),
    ?assertEqual(undefined, delivery_acks(DeliveryId)),
    ?assertEqual(2, delivery_pending(DeliveryId)),
    Attempts = atomics:new(1, []),
    meck:new(emqx_bcast_storage, [passthrough, no_link]),
    try
        meck:expect(emqx_bcast_storage, flush_delivery_acks, fun(Did0, Names, Mode) ->
            case Did0 =:= DeliveryId andalso atomics:add_get(Attempts, 1, 1) =:= 1 of
                true ->
                    {error, injected_ack_recovery_failure};
                false ->
                    meck:passthrough([Did0, Names, Mode])
            end
        end),
        counted = emqx_bcast_storage:process_ack(PK, B, DeliveryId),
        ?assert(wait_until(fun() -> atomics:get(Attempts, 1) >= 1 end, 100)),
        %% The failed transaction confirms nothing and keeps B as pending work.
        ?assert(ack_pending(DeliveryId, B)),
        ?assert(owner_has_ack_state(DeliveryId)),
        ?assert(lists:member(DeliveryId, pending_ack_keys(ShardB))),
        ?assertEqual([[A]], marker_device_lists(DeliveryId)),
        ?assertEqual(2, delivery_pending(DeliveryId)),
        ok = force_delivery_ack_flush(DeliveryId)
    after
        meck:unload(emqx_bcast_storage)
    end,
    %% The successful flush merges durable A with B and leaves C pending.
    ok = wait_delivery_pending(DeliveryId, 1),
    ?assertEqual([A, B], acked_devices(DeliveryId)),
    ?assertEqual({ok, [DeliveryId]}, emqx_bcast_storage:get_device_deliveries({PK, C})),
    ?assertMatch([#bcast_msg{}], mnesia:dirty_read(bcast_msg, DeliveryId)),
    ok = wait_pending_acks_empty(ShardB),
    counted = emqx_bcast_storage:process_ack(PK, C, DeliveryId),
    ok = wait_delivery_rows_gone(DeliveryId),
    ?assert(erlang:is_process_alive(DeliveryPid)).

-doc "The bounded ACK-worker backlog uses a constant-time queue.".
t_pending_ack_backlog_uses_queue(_Config) ->
    State = sys:get_state(emqx_bcast_pull_server_pool),
    ?assert(queue:is_queue(maps:get(pending_acks, State))).

-doc "A failed ACK snapshot keeps the pending names and retries until it lands.".
t_part_report_retries_when_reporter_unavailable(_Config) ->
    PK = <<"PWIN2">>,
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"reporter unavailable">>),
    {A, B} = two_different_shards(PK),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [A, B]),
    ok = emqx_bcast_index_owner:rebuild_index(),
    Attempts = atomics:new(1, []),
    meck:new(emqx_bcast_storage, [passthrough, no_link]),
    try
        meck:expect(emqx_bcast_storage, flush_delivery_acks, fun(Did, Names, Mode) ->
            case Did =:= DeliveryId of
                true ->
                    _ = atomics:add_get(Attempts, 1, 1),
                    {error, injected_ack_flush_failure};
                false ->
                    meck:passthrough([Did, Names, Mode])
            end
        end),
        counted = emqx_bcast_storage:process_ack(PK, A, DeliveryId),
        ok = wait_delivery_cache(DeliveryId),
        ?assert(
            wait_until(
                fun() ->
                    atomics:get(Attempts, 1) >= 1 andalso
                        sets:is_element(A, delivery_acks(DeliveryId))
                end,
                100
            )
        ),
        ?assertEqual(2, delivery_pending(DeliveryId)),
        ?assertEqual([], mnesia:dirty_read(bcast_msg_acked, DeliveryId)),
        ?assertEqual([], mnesia:dirty_read(bcast_msg_part_accounted, DeliveryId))
    after
        meck:unload(emqx_bcast_storage)
    end,
    ?assert(atomics:get(Attempts, 1) >= 1),
    ok = flush_and_wait_acked(DeliveryId, [A]),
    ok = wait_delivery_pending(DeliveryId, 1),
    ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, A})),
    not_found = emqx_bcast_storage:process_ack(PK, A, DeliveryId),
    ?assertEqual({ok, [DeliveryId]}, emqx_bcast_storage:get_device_deliveries({PK, B})),
    counted = emqx_bcast_storage:process_ack(PK, B, DeliveryId),
    ok = wait_delivery_rows_gone(DeliveryId).

-doc "An owner restart loses only the volatile cache; durable ACK evidence survives.".
t_part_report_resumes_after_reporter_restart(_Config) ->
    PK = <<"PREPORTERRESTART">>,
    {A, B} = two_different_shards(PK),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"reporter restart">>),
    DeliveryId = delivery_id_off_device_shards(PK, [A, B]),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [A, B]),
    {DeliveryShard, DeliveryName, OldOwner} = delivery_owner(DeliveryId),
    ?assert(is_pid(OldOwner)),
    %% A's ACK snapshot is durable before the owner dies.
    counted = emqx_bcast_storage:process_ack(PK, A, DeliveryId),
    ok = flush_and_wait_acked(DeliveryId, [A]),
    ok = wait_delivery_pending(DeliveryId, 1),
    %% Restart the owner: the cache is lost, the persisted set is not.
    exit(OldOwner, kill),
    ?assert(
        wait_until(
            fun() ->
                case whereis(DeliveryName) of
                    undefined -> false;
                    OldOwner -> false;
                    Pid -> erlang:is_process_alive(Pid)
                end
            end,
            200
        )
    ),
    NewOwner = whereis(DeliveryName),
    ?assert(is_pid(NewOwner)),
    ?assert(NewOwner =/= OldOwner),
    ?assert(wait_until(fun() -> shard_active(DeliveryShard) end, 400)),
    ?assertEqual([A], acked_devices(DeliveryId)),
    ?assertMatch([#bcast_msg{}], mnesia:dirty_read(bcast_msg, DeliveryId)),
    ?assertEqual(1, delivery_pending(DeliveryId)),
    ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, A})),
    ?assertEqual({ok, [DeliveryId]}, emqx_bcast_storage:get_device_deliveries({PK, B})),
    %% B's ACK unions the recovered durable A and completes the delivery.
    counted = emqx_bcast_storage:process_ack(PK, B, DeliveryId),
    ok = wait_delivery_rows_gone(DeliveryId),
    ?assert(erlang:is_process_alive(NewOwner)).

-doc "A slow delivery owner does not block the device shard: the ACK is forwarded asynchronously.".
t_part_report_does_not_block_ack_on_reporter(_Config) ->
    PK = <<"PREPORTERASYNC">>,
    [A] = same_shard_dns(PK, 0, 1),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"reporter async">>),
    DeliveryId = delivery_id_off_device_shards(PK, [A]),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [A]),
    {_, DeliveryName, DeliveryPid} = delivery_owner(DeliveryId),
    ok = sys:suspend(DeliveryPid),
    Parent = self(),
    Ack = spawn(fun() ->
        Result = emqx_bcast_storage:process_ack(PK, A, DeliveryId),
        Parent ! {ack_result, self(), Result}
    end),
    AckResult =
        receive
            {ack_result, Ack, counted} -> counted
        after 500 ->
            timeout
        end,
    ok = sys:resume(DeliveryPid),
    case AckResult of
        counted ->
            ok;
        timeout ->
            receive
                {ack_result, Ack, counted} -> ok
            after 5000 ->
                ?assert(false)
            end
    end,
    ?assertEqual(counted, AckResult),
    ok = wait_delivery_rows_gone(DeliveryId),
    ?assertEqual(DeliveryPid, whereis(DeliveryName)).

-doc "A local read miss is replication lag, not deletion. The first flush only\n"
"records the miss; a row restored inside the grace window is persisted by the\n"
"next flush with the original ACK still pending.".
t_reporter_retries_when_delivery_rows_replicate_late(_Config) ->
    PK = <<"PREPLICALAG">>,
    [A] = same_shard_dns(PK, 0, 1),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"reporter replication lag">>),
    DeliveryId = delivery_id_off_device_shards(PK, [A]),
    {ok, Delivery} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [A]),
    {_, DeliveryName, DeliveryPid} = delivery_owner(DeliveryId),
    ok = hold_owner_ack_flush(DeliveryId),
    %% Hide the canonical row while the ACK is routed, as replication lag would.
    ok = sys:suspend(DeliveryPid),
    try
        ok = mnesia:dirty_delete(bcast_msg, DeliveryId),
        counted = emqx_bcast_storage:process_ack(PK, A, DeliveryId)
    after
        ok = sys:resume(DeliveryPid)
    end,
    ok = wait_delivery_cache(DeliveryId),
    ?assert(ack_pending(DeliveryId, A)),
    ?assert(owner_has_ack_state(DeliveryId)),
    ok = wait_pending_acks_present(emqx_bcast_index_owner:shard_of({PK, A})),
    ?assertEqual([], mnesia:dirty_read(bcast_msg, DeliveryId)),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_acked, DeliveryId)),
    %% Keep the grace deadline in the future so the assertions below can
    %% inspect the miss state without racing the 100 ms retry timer.
    MissDeadline = mono_ms() + 60_000,
    _ = sys:replace_state(DeliveryName, fun(State0) ->
        Missing = maps:get(delivery_ack_missing, State0, #{}),
        State0#{delivery_ack_missing => maps:put(DeliveryId, MissDeadline, Missing)}
    end),
    %% The first flush sees only the local miss and must not confirm the ACK.
    ok = force_delivery_ack_flush(DeliveryId),
    ?assert(ack_pending(DeliveryId, A)),
    ?assert(owner_has_ack_state(DeliveryId)),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_acked, DeliveryId)),
    %% Restore the row inside the grace window, then run the next flush. It
    %% still carries A and must persist it and complete the delivery.
    ok = mnesia:dirty_write(Delivery),
    ok = force_delivery_ack_flush(DeliveryId),
    ok = wait_delivery_rows_gone(DeliveryId),
    ok = wait_pending_acks_empty(emqx_bcast_index_owner:shard_of({PK, A})),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_acked, DeliveryId)).

-doc "Deleting a delivery releases its cached ACK set even with one ACK pending flush.".
t_reporter_pending_pruned_when_delivery_is_deleted(_Config) ->
    PK = <<"PREPORTERPRUNE">>,
    {A, B} = two_different_shards(PK),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"reporter pending prune">>),
    DeliveryId = delivery_id_off_device_shards(PK, [A, B]),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [A, B]),
    {_, DeliveryName, DeliveryPid} = delivery_owner(DeliveryId),
    ok = hold_owner_ack_flush(DeliveryId),
    counted = emqx_bcast_storage:process_ack(PK, A, DeliveryId),
    ok = wait_delivery_cache(DeliveryId),
    ok = emqx_bcast_storage:delete_delivery(DeliveryId),
    %% The delete path forgets the pending-name cache and its sources
    %% immediately; it does not wait for the next flush.
    ok = wait_delivery_cache_gone(DeliveryId),
    ok = wait_pending_acks_empty(emqx_bcast_index_owner:shard_of({PK, A})),
    ok = wait_pending_acks_empty(emqx_bcast_index_owner:shard_of({PK, B})),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_acked, DeliveryId)),
    %% A stale flush must not recreate a marker after the delete won.
    ok = force_delivery_ack_flush(DeliveryId),
    ok = wait_delivery_cache_gone(DeliveryId),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_acked, DeliveryId)),
    ok = wait_delivery_rows_gone(DeliveryId),
    ?assertEqual(DeliveryPid, whereis(DeliveryName)).

-doc "A flush racing with delivery deletion does not recreate rows after the delete wins.".
t_reporter_counter_write_does_not_survive_delete_race(_Config) ->
    PK = <<"PREPORTERDELRACE">>,
    {A, B} = two_different_shards(PK),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"reporter delete race">>),
    DeliveryId = delivery_id_off_device_shards(PK, [A, B]),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [A, B]),
    Parent = self(),
    meck:new(mnesia, [passthrough, no_link]),
    try
        meck:expect(mnesia, write, fun(Record) ->
            case Record of
                #bcast_msg_acked{delivery_id = Did} when Did =:= DeliveryId ->
                    case self() =/= Parent of
                        true ->
                            Parent ! {ack_snapshot_blocked, self()},
                            receive
                                continue_ack_snapshot -> meck:passthrough([Record])
                            after 10_000 ->
                                error(ack_snapshot_timeout)
                            end;
                        false ->
                            meck:passthrough([Record])
                    end;
                _ ->
                    meck:passthrough([Record])
            end
        end),
        counted = emqx_bcast_storage:process_ack(PK, A, DeliveryId),
        Flusher = spawn(fun() ->
            Parent ! {flush_result, self(), force_delivery_ack_flush(DeliveryId)}
        end),
        Blocker =
            receive
                {ack_snapshot_blocked, Pid} -> Pid
            after 5000 ->
                ?assert(false)
            end,
        try
            Deleter = spawn(fun() ->
                Parent ! {delete_result, self(), emqx_bcast_storage:delete_delivery(DeliveryId)}
            end),
            timer:sleep(50),
            Blocker ! continue_ack_snapshot,
            receive
                {flush_result, Flusher, ok} -> ok
            after 5000 ->
                ?assert(false)
            end,
            receive
                {delete_result, Deleter, DeleteResult} -> ?assertMatch(ok, DeleteResult)
            after 5000 ->
                ?assert(false)
            end
        after
            Blocker ! continue_ack_snapshot
        end
    after
        meck:unload(mnesia)
    end,
    ok = wait_delivery_rows_gone(DeliveryId),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_acked, DeliveryId)),
    ok = wait_pending_acks_empty(emqx_bcast_index_owner:shard_of({PK, A})),
    ok = wait_pending_acks_empty(emqx_bcast_index_owner:shard_of({PK, B})),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_meta_counter, DeliveryId)).

-doc "A cached ACK tolerates a local canonical miss for the replication window.\n"
"When the row is genuinely gone, the canonical transaction reclaims the cache\n"
"and confirms the source without a forget notification.".
t_reporter_pending_sweep_prunes_lost_forget(_Config) ->
    PK = <<"PREPORTERSWEEP">>,
    {A, B} = two_different_shards(PK),
    ShardA = emqx_bcast_index_owner:shard_of({PK, A}),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"reporter pending sweep">>),
    DeliveryId = delivery_id_off_device_shards(PK, [A, B]),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [A, B]),
    {_, DeliveryName, DeliveryPid} = delivery_owner(DeliveryId),
    ok = hold_owner_ack_flush(DeliveryId),
    counted = emqx_bcast_storage:process_ack(PK, A, DeliveryId),
    ok = wait_delivery_cache(DeliveryId),
    ok = wait_pending_acks_present(ShardA),
    %% The canonical and legacy rows disappear without a delete notification.
    ok = lists:foreach(
        fun(Tab) -> mnesia:dirty_delete(Tab, DeliveryId) end,
        [
            bcast_msg,
            bcast_msg_meta,
            bcast_msg_meta_counter,
            bcast_msg_acked,
            bcast_msg_part_accounted
        ]
    ),
    %% A local ETS miss alone is unknown: the owner tolerates the replication
    %% window, then confirms deletion through the canonical row transaction.
    %% No forget notification is sent in this case.
    ok = force_delivery_ack_flush(DeliveryId),
    ?assert(wait_until(fun() -> delivery_acks(DeliveryId) =:= undefined end, 300)),
    ?assert(wait_until(fun() -> pending_ack_count(ShardA) =:= 0 end, 300)),
    ?assertNot(owner_has_ack_state(DeliveryId)),
    ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, A})),
    ?assertEqual({ok, [DeliveryId]}, emqx_bcast_storage:get_device_deliveries({PK, B})),
    ?assertEqual([], mnesia:dirty_read(bcast_msg, DeliveryId)),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_acked, DeliveryId)),
    ?assertEqual([], pending_ack_keys(ShardA)),
    %% A later flush must not bring the cache or any row back.
    ok = force_delivery_ack_flush(DeliveryId),
    ?assertEqual(undefined, delivery_acks(DeliveryId)),
    ?assertNot(owner_has_ack_state(DeliveryId)),
    ?assertEqual(0, pending_ack_count(ShardA)),
    ?assertEqual([], mnesia:dirty_read(bcast_msg, DeliveryId)),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_acked, DeliveryId)),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_meta_counter, DeliveryId)),
    %% Remove the untouched B index entry; A was removed by its ACK.
    ?assertEqual(
        1,
        emqx_bcast_index_owner:remove_batch([
            {PK, A, DeliveryId},
            {PK, B, DeliveryId}
        ])
    ),
    ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, A})),
    ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, B})),
    ?assertEqual(DeliveryPid, whereis(DeliveryName)).

-doc "An unconfirmed ACK restores the index entry for at-least-once redelivery.".
t_unconfirmed_delivery_ack_requeues_source_entry(_Config) ->
    PK = <<"PACKRETRYEXHAUST">>,
    {A, B} = two_different_shards(PK),
    ShardA = emqx_bcast_index_owner:shard_of({PK, A}),
    ShardB = emqx_bcast_index_owner:shard_of({PK, B}),
    ?assertNotEqual(ShardA, ShardB),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"ack retry exhaustion">>),
    Did = delivery_id_off_device_shards(PK, [A, B]),
    DeliveryShard = emqx_bcast_index_owner:shard_of_delivery(Did),
    ?assertNotEqual(DeliveryShard, ShardA),
    ?assertNotEqual(DeliveryShard, ShardB),
    {ok, _} = create_tpl_delivery(Did, MsgGuid, PK, [A, B]),
    ?assertEqual({ok, [Did]}, emqx_bcast_storage:get_device_deliveries({PK, A})),
    ?assertEqual({ok, [Did]}, emqx_bcast_storage:get_device_deliveries({PK, B})),
    PendingBefore = emqx_bcast_storage:pending_delivery_count_for({PK, A}),
    ?assert(PendingBefore >= 1),
    %% A stays online with a cached subscription and receives no later
    %% publish: the retry-exhaustion restore itself must wake its pull path.
    ok = emqx_cm:register_channel(A, self(), #{conn_mod => emqx_connection}),
    _ = emqx_bcast:register_device(PK, A, self()),
    ets:insert(state_tab(PK, A), #bcast_client_state{
        key = {PK, A},
        product_key = PK,
        clientid = A,
        pid = self(),
        topics = [{<<"tpl">>, 1}]
    }),
    {_, _, DeliveryPid} = delivery_owner(Did),
    %% No ACK state exists yet: anything the owner receives while suspended
    %% comes from the source's own retry casts.
    ok = wait_delivery_cache_gone(Did),
    ?assertNot(owner_has_ack_state(Did)),
    ok = sys:suspend(DeliveryPid),
    try
        counted = emqx_bcast_storage:process_ack(PK, A, Did),
        ok = wait_pending_acks_present(ShardA),
        ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, A})),
        ?assertEqual({ok, [Did]}, emqx_bcast_storage:get_device_deliveries({PK, B})),
        ?assert(wait_until(fun() -> device_order(PK, A) =:= [Did] end, 100)),
        ?assertEqual(3, pending_ack_casts(DeliveryPid, Did, A)),
        ?assertEqual({ok, [Did]}, emqx_bcast_storage:get_device_deliveries({PK, A})),
        ?assert(emqx_bcast_storage:pending_delivery_count_for({PK, A}) >= PendingBefore),
        receive
            #deliver{message = #message{topic = <<"tpl">>, id = Did, qos = 1}} -> ok
        after 5000 ->
            ct:fail(no_redelivery_after_ack_retry)
        end,
        %% The unacked device keeps its entry, and recovery builds the
        %% requeue from the canonical row rather than dropping it.
        ?assertEqual({ok, [Did]}, emqx_bcast_storage:get_device_deliveries({PK, B})),
        ?assertMatch([#bcast_msg{}], mnesia:dirty_read(bcast_msg, Did)),
        ok = sys:resume(DeliveryPid),
        ok = wait_delivery_acked(Did, [A]),
        ok = wait_pending_acks_empty(ShardA),
        ok = assert_late_ack(PK, A, B, Did),
        Next = emqx_bcast_utils:gen_guid(),
        {ok, _} = create_tpl_delivery(Next, MsgGuid, PK, [A]),
        Before = metric(<<"batch_pub_qos1_acked">>),
        ok = emqx_bcast_pull_shard:cast_client(PK, A, {ack, A, Did, PK}),
        receive
            #deliver{message = #message{id = Next, qos = 1}} -> ok
        after 3000 ->
            ct:fail(late_puback_blocked_next_delivery)
        end,
        ?assertEqual(Before, metric(<<"batch_pub_qos1_acked">>)),
        ok = emqx_bcast_storage:delete_delivery(Next)
    after
        catch sys:resume(DeliveryPid),
        cleanup_row(PK, A),
        _ = emqx_bcast:unregister_device(PK, A, self()),
        ok = emqx_cm:unregister_channel(A)
    end,
    ok = emqx_bcast_storage:delete_delivery(Did),
    ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, A})),
    ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, B})).

-doc "A restored offline entry releases its quota even when the original durable confirmation is lost.".
t_restored_ack_offline_lost_confirmation(_Config) ->
    PK = <<"PACKLOSTCONFIRM">>,
    [Offline, Other] = DNs = same_shard_dns(PK, 4, 2),
    {_, MsgGuid} = create_test_msg(<<"offline lost confirmation">>),
    Did = delivery_id_off_shards(PK, DNs, [0]),
    {ok, _} = create_tpl_delivery(Did, MsgGuid, PK, DNs),
    {_, Owner, _} = delivery_owner(Did),
    ok = buffer_one_ack(PK, Offline, Did),
    ?assert(wait_until(fun() -> device_order(PK, Offline) =:= [Did] end, 100)),
    ?assertEqual(2, emqx_bcast_storage:pending_delivery_count()),
    pending = emqx_bcast_storage:flush_delivery_acks(Did, [Offline]),
    _ = sys:replace_state(Owner, fun(State = #{delivery_acks := Cache}) ->
        State#{delivery_acks => maps:remove(Did, Cache)}
    end),
    ok = force_delivery_ack_flush(Did),
    ?assert(wait_until(fun() -> device_order(PK, Offline) =:= [] end, 200)),
    ok = wait_pending_acks_empty(4),
    ?assertEqual([[Offline]], marker_device_lists(Did)),
    ok = assert_late_ack(PK, Offline, Other, Did).

-doc "Rebuild retains a restored entry and suppresses it again after a second PUBACK without double counting.".
t_restored_ack_rebuild_and_reack(_Config) ->
    PK = <<"PACKREACK">>,
    [DN] = same_shard_dns(PK, 4, 1),
    {_, MsgGuid} = create_test_msg(<<"restored reack">>),
    Did = delivery_id_off_shards(PK, [DN], [0]),
    {ok, _} = create_tpl_delivery(Did, MsgGuid, PK, [DN]),
    {_, _, Owner} = delivery_owner(Did),
    Before = metric(<<"batch_pub_qos1_acked">>),
    Ack = fun() ->
        ok = seed_window(PK, DN, Did, false),
        ok = emqx_bcast_pull_shard:cast_client(PK, DN, {ack, DN, Did, PK}),
        ?assert(wait_until(fun() -> row_window_empty(PK, DN) end, 100))
    end,
    ok = sys:suspend(Owner),
    try
        Ack(),
        ?assert(wait_metric(<<"batch_pub_qos1_acked">>, Before + 1)),
        ?assert(wait_until(fun() -> device_order(PK, DN) =:= [Did] end, 100)),
        ?assertEqual(1, gen_server:call(index_shard_name(4), {activate})),
        ?assertEqual([Did], device_order(PK, DN)),
        ReackedAt = mono_ms(),
        Ack(),
        ?assertEqual(Before + 1, metric(<<"batch_pub_qos1_acked">>)),
        ?assertEqual(0, gen_server:call(index_shard_name(4), {activate})),
        ?assertEqual([], device_order(PK, DN)),
        ?assert(wait_until(fun() -> device_order(PK, DN) =:= [Did] end, 180)),
        ?assert(mono_ms() - ReackedAt >= 5000),
        ?assertEqual(6, pending_ack_casts(Owner, Did, DN)),
        ?assertEqual(duplicate, emqx_bcast_storage:process_ack(PK, DN, Did))
    after
        ok = sys:resume(Owner),
        cleanup_row(PK, DN)
    end,
    ok = wait_delivery_rows_gone(Did),
    ok = wait_pending_acks_empty(4),
    ?assertEqual([], device_order(PK, DN)).

-doc "A restored QoS0 auto-ACK pulls the next queued delivery without another trigger or PUBACK count.".
t_restored_qos0_ack_refills_queue(_Config) ->
    check_restored_qos0_refill(replay_first).

-doc "The next QoS0 delivery still runs when the original ACK commits before the replay auto-ACK.".
t_restored_qos0_commit_before_auto_ack(_Config) ->
    check_restored_qos0_refill(commit_first).

check_restored_qos0_refill(Order) ->
    PK = <<"PACKQOS0">>,
    [DN] = same_shard_dns(PK, 4, 1),
    {_, FirstMsg} = create_test_msg(<<"restored">>),
    {_, NextMsg} = create_test_msg(<<"next">>),
    Did = delivery_id_off_shards(PK, [DN], [0]),
    {ok, _} = create_tpl_delivery(Did, FirstMsg, PK, [DN]),
    ok = buffer_one_ack(PK, DN, Did),
    ?assert(wait_until(fun() -> device_order(PK, DN) =:= [Did] end, 100)),
    Next = emqx_bcast_utils:gen_guid(),
    {ok, _} = create_tpl_delivery(Next, NextMsg, PK, [DN]),
    Before = metric(<<"batch_pub_qos1_acked">>),
    Auto = metric(<<"batch_pub_qos1_auto_acked">>),
    AckShard = emqx_bcast_ack_shard:shard_name(emqx_bcast_ack_shard:shard_of(PK, DN)),
    ok = emqx_cm:register_channel(DN, self(), #{conn_mod => emqx_connection}),
    _ = emqx_bcast:register_device(PK, DN, self()),
    try
        ok = sys:suspend(AckShard),
        Client = #{clientid => DN, client_attrs => #{<<"tns">> => PK}},
        ok = emqx_bcast:on_session_subscribed(Client, <<"tpl">>, #{qos => 0}),
        Receive = fun() ->
            receive
                #deliver{message = #message{qos = 0, payload = Payload}} -> Payload
            after 1000 -> ct:fail(qos0_refill_timeout)
            end
        end,
        ?assertEqual(<<"restored">>, Receive()),
        case Order of
            commit_first ->
                ok = force_delivery_ack_flush(Did),
                ok = wait_pending_acks_empty(4);
            replay_first ->
                ok
        end,
        ok = sys:resume(AckShard),
        ?assertEqual(<<"next">>, Receive()),
        ?assert(wait_until(fun() -> device_order(PK, DN) =:= [] end, 100)),
        ?assertEqual(Auto + 2, metric(<<"batch_pub_qos1_auto_acked">>)),
        ?assertEqual(Before, metric(<<"batch_pub_qos1_acked">>))
    after
        ok = sys:resume(AckShard),
        cleanup_row(PK, DN),
        _ = emqx_bcast:unregister_device(PK, DN, self()),
        ok = emqx_cm:unregister_channel(DN),
        ok = force_delivery_ack_flush(Did)
    end.

-doc "A local owner holding a fresh ACK skips only the first resend.".
t_ack_retry_while_owner_is_flushing(_Config) ->
    PK = <<"PACKPROBE">>,
    [DN] = DNs = same_shard_dns(PK, 4, 1),
    {_, MsgGuid} = create_test_msg(<<"slow ACK write">>),
    Did = delivery_id_off_shards(PK, DNs, [0]),
    {ok, _} = create_tpl_delivery(Did, MsgGuid, PK, DNs),
    Owner = emqx_bcast_index_owner:shard_of_delivery(Did),
    Sender = fun() ->
        #{delivery_acks := #{Did := #{DN := Source}}} = owner_state(Owner),
        Source
    end,
    ok = buffer_one_ack(PK, DN, Did),
    try
        ?assert(wait_until(fun() -> pending_ack_attempt(4, Did, DN) =:= 1 end, 40)),
        timer:sleep(250),
        ?assertEqual({fresh, 4}, Sender()),
        ?assert(wait_until(fun() -> Sender() =:= 4 end, 40))
    after
        ok = force_delivery_ack_flush(Did)
    end,
    ok = wait_pending_acks_empty(4).

-doc """
A late ACK on the same source shard keeps its own 500 ms retry deadline.
An earlier ACK retrying must not resend a name that has not waited yet.
""".
t_staggered_ack_retries_follow_arrival_time(_Config) ->
    PK = <<"PACKSTAGGER">>,
    SourceShard = 4,
    [Early, Late] = DNs = same_shard_dns(PK, SourceShard, 2),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"staggered ack retries">>),
    Did = delivery_id_off_shards(PK, DNs, [0]),
    {ok, _} = create_tpl_delivery(Did, MsgGuid, PK, DNs),
    ?assert(wait_until(fun() -> shard_active(SourceShard) end, 200)),
    {_, OwnerName, Owner} = delivery_owner(Did),
    ok = sys:suspend(Owner),
    try
        counted = emqx_bcast_storage:process_ack(PK, Early, Did),
        timer:sleep(330),
        Started = mono_ms(),
        counted = emqx_bcast_storage:process_ack(PK, Late, Did),
        ?assert(wait_until_soon(fun() -> pending_ack_casts(Owner, Did, Early) >= 2 end, 500)),
        ?assertEqual(1, pending_ack_casts(Owner, Did, Late)),
        ?assert(wait_until_soon(fun() -> pending_ack_casts(Owner, Did, Late) >= 2 end, 500)),
        ?assert(mono_ms() - Started >= 490)
    after
        ok = sys:resume(Owner)
    end,
    ok = wait_delivery_rows_gone(Did),
    ok = wait_pending_acks_empty(SourceShard),
    ?assertEqual(Owner, whereis(OwnerName)).

-doc "ACK retries preserve the global admission and restore entries in {created_at, Did} order.".
t_ack_retry_restore_keeps_reservation_and_fifo(_Config) ->
    ?assert(emqx_bcast_index_owner:is_owner()),
    PK = <<"PACKRESTORE">>,
    [DNA, DNB] = same_shard_dns(PK, 7, 2),
    DeviceShard = emqx_bcast_index_owner:shard_of({PK, DNA}),
    ?assertEqual(DeviceShard, emqx_bcast_index_owner:shard_of({PK, DNB})),
    [OwnerShard | _] = [
        S
     || S <- lists:seq(1, emqx_bcast_index_owner:shard_count() - 1),
        S =/= DeviceShard
    ],
    Base = emqx_bcast_index_owner:pending_count(),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"ack restore quota fifo">>),
    %% Canonical order is the reverse of Did order, so a Did sort is wrong.
    [A1, A2] = reverse_order_dids(PK, DNA, OwnerShard, 2),
    [B1, B2, B3] = reverse_order_dids(PK, DNB, OwnerShard, 3),
    Delivered = [{A1, DNA}, {A2, DNA}, {B1, DNB}, {B2, DNB}, {B3, DNB}],
    lists:foreach(
        fun({Did, DN}) -> {ok, _} = create_tpl_delivery(Did, MsgGuid, PK, [DN]) end,
        Delivered
    ),
    ok = set_created_at([{A1, 10}, {A2, 20}, {B1, 30}, {B2, 40}, {B3, 50}]),
    ?assertEqual(Base + 5, emqx_bcast_index_owner:pending_count()),
    ReserveDid = emqx_bcast_utils:gen_guid(),
    ok = emqx_bcast_index_owner:admit(PK, [DNB], ReserveDid),
    ?assertEqual(Base + 6, emqx_bcast_index_owner:pending_count()),
    {_, OwnerName, OwnerPid} = delivery_owner(A1),
    try
        ok = sys:suspend(OwnerPid),
        %% Same retry round: both ACKs are cached before the first 500 ms tick.
        ok = claim_and_ack(PK, DNA, A1),
        ok = claim_and_ack(PK, DNA, A2),
        ?assert(wait_until(fun() -> device_order(PK, DNA) =:= [A1, A2] end, 100)),
        ?assertEqual([A1, A2], device_order(PK, DNA)),
        ok = claim_and_ack(PK, DNB, B1),
        ?assert(
            wait_until(fun() -> pending_ack_attempt(DeviceShard, B1, DNB) >= 2 end, 100)
        ),
        ok = claim_and_ack(PK, DNB, B2),
        Claim = #{residual => true, clientid => DNB, product_key => PK, topics => [{<<"tpl">>, 1}]},
        [{DNB, {ok, [#{delivery_id := B3}]}}] = emqx_bcast_storage:claim_want_next_batch([Claim]),
        ?assert(wait_until(fun() -> lists:member(B1, device_order(PK, DNB)) end, 100)),
        ?assertEqual([B1, B3], device_order(PK, DNB)),
        ?assert(wait_until(fun() -> device_order(PK, DNB) =:= [B1, B2, B3] end, 100)),
        ok = emqx_bcast_storage:release_claim(PK, DNB, B3),
        ?assertEqual([B1, B2, B3], device_order(PK, DNB)),
        [{DNB, {ok, [#{delivery_id := B1, attempt := 2}]}}] =
            emqx_bcast_storage:claim_want_next_batch([Claim]),
        ok = emqx_bcast_storage:release_claim(PK, DNB, B1),
        ?assertEqual([B1, B2, B3], device_order(PK, DNB)),
        %% Restore added one unit per entry and kept the reservation.
        ?assertEqual(Base + 6, emqx_bcast_index_owner:pending_count()),
        ok = set_pending_limit(Base + 6),
        ?assertEqual(
            {error, {quota_exceeded, []}},
            emqx_bcast_index_owner:admit(PK, [DNA], emqx_bcast_utils:gen_guid())
        ),
        ?assertEqual(Base + 6, emqx_bcast_index_owner:pending_count()),
        ok = emqx_bcast_index_owner:append_batch([{PK, DNB, ReserveDid}]),
        ?assertEqual(Base + 6, emqx_bcast_index_owner:pending_count()),
        ok = set_pending_limit(Base + 7),
        Other = emqx_bcast_utils:gen_guid(),
        ok = emqx_bcast_index_owner:admit(PK, [DNB], Other),
        ?assertEqual(Base + 7, emqx_bcast_index_owner:pending_count()),
        ok = emqx_bcast_index_owner:release_admit(PK, [DNB], Other),
        ?assertEqual(Base + 6, emqx_bcast_index_owner:pending_count())
    after
        catch sys:resume(OwnerPid),
        init_test_config()
    end,
    ok = gen_server:call(OwnerName, {flush_delivery_acks}, 30000),
    lists:foreach(fun wait_delivery_rows_gone/1, [A1, A2, B1, B2]),
    ?assert(wait_until(fun() -> device_order(PK, DNB) =:= [B3, ReserveDid] end, 100)),
    ?assertEqual([], device_order(PK, DNA)),
    ?assertEqual(Base + 2, emqx_bcast_index_owner:pending_count()),
    ?assertEqual(1, emqx_bcast_index_owner:remove_batch([{PK, DNB, ReserveDid}])),
    ok = emqx_bcast_storage:delete_delivery(B3),
    ?assertEqual(Base, emqx_bcast_index_owner:pending_count()).

-doc "Restoring an ACK keeps the arrival order of deliveries already queued.".
t_ack_restore_preserves_queued_order(_Config) ->
    check_restore_order(queued).

-doc "A released claim stays ahead of the queued tail after an ACK is restored.".
t_ack_restore_preserves_released_order(_Config) ->
    check_restore_order(inflight).

-doc "A restored ACK precedes a later claim even when its delivery ID sorts last.".
t_ack_restore_precedes_later_claim(_Config) ->
    check_restore_order(older_claim_id).

check_restore_order(Mode) ->
    PK = <<"PFIFORESTORE">>,
    [DN] = same_shard_dns(PK, 7, 1),
    {_, Msg} = create_test_msg(<<"restore order">>),
    [Last, Middle, First] = reverse_order_dids(PK, DN, 2, 3),
    %% Concurrent promoters can append same-second deliveries out of ID order.
    [A, C, _] =
        Order =
        case Mode of
            older_claim_id -> [Last, First, Middle];
            _ -> [First, Last, Middle]
        end,
    [{ok, _} = create_tpl_delivery(Did, Msg, PK, [DN]) || Did <- Order],
    Now = emqx_bcast_utils:now_sec(),
    ok = set_created_at([{Did, Now} || Did <- Order]),
    ?assertEqual(Order, device_order(PK, DN)),
    {_, _, Owner} = delivery_owner(A),
    Claim = #{residual => true, clientid => DN, product_key => PK, topics => [{<<"tpl">>, 1}]},
    ok = sys:suspend(Owner),
    try
        ok = claim_and_ack(PK, DN, A),
        case Mode of
            queued ->
                ok;
            _ ->
                [{DN, {ok, [#{delivery_id := C}]}}] =
                    emqx_bcast_storage:claim_want_next_batch([Claim])
        end,
        ?assert(wait_until(fun() -> lists:member(A, device_order(PK, DN)) end, 100)),
        case Mode of
            queued -> ok;
            _ -> ok = emqx_bcast_storage:release_claim(PK, DN, C)
        end,
        ?assertEqual(Order, device_order(PK, DN))
    after
        ok = sys:resume(Owner)
    end,
    ok = wait_delivery_rows_gone(A),
    [{DN, {ok, [#{delivery_id := C}]}}] = emqx_bcast_storage:claim_want_next_batch([Claim]).

claim_and_ack(PK, DN, Did) ->
    [{DN, {ok, [_]}}] = emqx_bcast_storage:claim_want_next_batch([
        #{residual => true, clientid => DN, product_key => PK, topics => [{<<"tpl">>, 1}]}
    ]),
    counted = emqx_bcast_storage:process_ack(PK, DN, Did),
    ok.

reverse_order_dids(PK, DN, OwnerShard, N) ->
    lists:reverse(
        lists:sort([reverse_order_did(PK, DN, OwnerShard) || _ <- lists:seq(1, N)])
    ).

reverse_order_did(PK, DN, OwnerShard) ->
    Did = delivery_id_off_shards(PK, [DN], [0]),
    case emqx_bcast_index_owner:shard_of_delivery(Did) of
        OwnerShard -> Did;
        _ -> reverse_order_did(PK, DN, OwnerShard)
    end.

set_pending_limit(Max) ->
    emqx_bcast_config:update(#{
        <<"max_pending_deliveries">> => Max,
        <<"max_pending_deliveries_per_device">> => 100
    }).

set_created_at(Pairs) ->
    lists:foreach(
        fun({Did, CreatedAt}) ->
            [Msg] = mnesia:dirty_read(bcast_msg, Did),
            mnesia:dirty_write(Msg#bcast_msg{created_at = CreatedAt})
        end,
        Pairs
    ).

-doc "Completion uses target_ack_count; a legacy meta counter cannot complete early.".
t_reporter_uses_full_target_not_meta_remaining(_Config) ->
    PK = <<"PREPORTERTARGET">>,
    {A, B} = two_different_shards(PK),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"reporter full target">>),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [A, B]),
    %% Legacy-only setup: a delivery persisted by an older build whose meta
    %% counter held the remaining count.
    ok = mnesia:dirty_write(#bcast_msg_meta{
        delivery_id = DeliveryId,
        msg_id = MsgGuid,
        topic_template = <<"tpl">>,
        counter = 1
    }),
    counted = emqx_bcast_storage:process_ack(PK, A, DeliveryId),
    ok = flush_and_wait_acked(DeliveryId, [A]),
    ?assertEqual(1, delivery_pending(DeliveryId)),
    ?assertMatch([#bcast_msg{}], mnesia:dirty_read(bcast_msg, DeliveryId)),
    ?assertEqual({ok, [DeliveryId]}, emqx_bcast_storage:get_device_deliveries({PK, B})),
    counted = emqx_bcast_storage:process_ack(PK, B, DeliveryId),
    ok = wait_delivery_rows_gone(DeliveryId).

-doc "Legacy recovery is shard-scoped and fail closed; only a matching part count proves those devices.".
t_legacy_part_report_uses_full_target_before_normalize(_Config) ->
    PK = <<"PLEGACYREPORTTARGET">>,
    {A, B} = two_different_shards(PK),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"legacy report full target">>),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [A, B]),
    PartShardA = emqx_bcast_index_owner:shard_of({PK, A}),
    PartShardB = emqx_bcast_index_owner:shard_of({PK, B}),
    ?assertNotEqual(PartShardA, PartShardB),
    %% Legacy-only setup: A's row is valid for its one-device shard; B's row
    %% claims two acks for a shard that holds only B, so it is fail-closed.
    ok = mnesia:dirty_write(#bcast_msg_part_accounted{
        delivery_id = DeliveryId,
        shard = PartShardA,
        acked = 1
    }),
    ok = mnesia:dirty_write(#bcast_msg_part_accounted{
        delivery_id = DeliveryId,
        shard = PartShardB,
        acked = 2
    }),
    ok = mnesia:dirty_write(#bcast_msg_part_accounted{
        delivery_id = DeliveryId,
        shard = delivery,
        acked = 2
    }),
    ok = mnesia:dirty_write(#bcast_msg_meta_counter{
        delivery_id = DeliveryId,
        counter = 1
    }),
    ?assertEqual(1, delivery_pending(DeliveryId)),
    ?assertEqual(3, length(mnesia:dirty_read(bcast_msg_part_accounted, DeliveryId))),
    ?assertMatch(
        [#bcast_msg_meta_counter{}],
        mnesia:dirty_read(bcast_msg_meta_counter, DeliveryId)
    ),
    ok = emqx_bcast_index_owner:rebuild_index(),
    ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, A})),
    ?assertEqual({ok, [DeliveryId]}, emqx_bcast_storage:get_device_deliveries({PK, B})),
    ?assertEqual(1, delivery_pending(DeliveryId)),
    counted = emqx_bcast_storage:process_ack(PK, B, DeliveryId),
    ok = wait_delivery_rows_gone(DeliveryId).

-doc "A failed ACK snapshot arms the owner retry instead of waiting for cleanup.".
t_part_account_write_failure_retries_automatically(_Config) ->
    PK = <<"PREPORTWRITEFAIL">>,
    [A] = same_shard_dns(PK, 0, 1),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"reporter account write failure">>),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [A]),
    Attempts = atomics:new(1, []),
    meck:new(emqx_bcast_storage, [passthrough, no_link]),
    try
        meck:expect(emqx_bcast_storage, flush_delivery_acks, fun(Did, Names, Mode) ->
            case Did =:= DeliveryId of
                true ->
                    case atomics:add_get(Attempts, 1, 1) of
                        1 -> {error, injected_ack_flush_failure};
                        _ -> meck:passthrough([Did, Names, Mode])
                    end;
                false ->
                    meck:passthrough([Did, Names, Mode])
            end
        end),
        counted = emqx_bcast_storage:process_ack(PK, A, DeliveryId),
        ok = wait_delivery_rows_gone(DeliveryId)
    after
        meck:unload(emqx_bcast_storage)
    end,
    ?assert(atomics:get(Attempts, 1) >= 2).

-doc "A persistent ACK snapshot failure keeps the pending names and retries on a bounded timer.".
t_missing_source_account_retries_with_backoff(_Config) ->
    PK = <<"PREPORTBACKOFF">>,
    {A, B} = two_different_shards(PK),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"reporter missing source backoff">>),
    DeliveryId = delivery_id_off_device_shards(PK, [A, B]),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [A, B]),
    Attempts = atomics:new(1, []),
    AttemptTimes = atomics:new(3, []),
    meck:new(emqx_bcast_storage, [passthrough, no_link]),
    try
        meck:expect(emqx_bcast_storage, flush_delivery_acks, fun(Did, Names, Mode) ->
            case Did =:= DeliveryId of
                true ->
                    N = atomics:add_get(Attempts, 1, 1),
                    case N =< 3 of
                        true -> atomics:put(AttemptTimes, N, erlang:monotonic_time(millisecond));
                        false -> ok
                    end,
                    {error, injected_ack_flush_failure};
                false ->
                    meck:passthrough([Did, Names, Mode])
            end
        end),
        counted = emqx_bcast_storage:process_ack(PK, A, DeliveryId),
        ?assert(
            wait_until(
                fun() -> atomics:get(Attempts, 1) >= 3 end,
                100
            )
        ),
        [First, Second, Third] = [atomics:get(AttemptTimes, N) || N <- [1, 2, 3]],
        %% A failed delivery stays on the retry backoff even though normal
        %% ACK flushes use the short coalescing window.
        ?assert(Second - First >= 400),
        ?assert(Third - Second >= 400),
        %% The coalescing window is short but bounded; a spin would produce
        %% orders of magnitude more attempts before this point.
        ?assert(atomics:get(Attempts, 1) =< 500),
        ?assert(sets:is_element(A, delivery_acks(DeliveryId))),
        ?assertMatch([#bcast_msg{}], mnesia:dirty_read(bcast_msg, DeliveryId)),
        ?assertEqual([], mnesia:dirty_read(bcast_msg_acked, DeliveryId))
    after
        meck:unload(emqx_bcast_storage)
    end,
    counted = emqx_bcast_storage:process_ack(PK, B, DeliveryId),
    ok = wait_delivery_rows_gone(DeliveryId).

-doc "A failed delivery's 500 ms retry backoff must not hold a normal ACK on\n"
"the same owner. The successful delivery is removed from the pending set, and\n"
"its next ACK carries only the new name, not the already flushed one.".
t_ack_flush_normal_window_independent_of_backoff(_Config) ->
    PK = <<"PACKBACKOFFISO">>,
    [A, B, C] = same_shard_dns(PK, 4, 3),
    SourceShard = emqx_bcast_index_owner:shard_of({PK, A}),
    [GoodDid, BadDid] = reverse_order_dids(PK, A, 7, 2),
    ?assertNotEqual(GoodDid, BadDid),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"ack backoff isolation">>),
    {ok, _} = create_tpl_delivery(GoodDid, MsgGuid, PK, [A, B]),
    {ok, _} = create_tpl_delivery(BadDid, MsgGuid, PK, [C]),
    ok = emqx_bcast_index_owner:rebuild_index(),
    {_, DeliveryName, _} = delivery_owner(GoodDid),
    ?assertEqual(
        DeliveryName,
        index_shard_name(emqx_bcast_index_owner:shard_of_delivery(BadDid))
    ),
    ok = hold_owner_ack_flush(GoodDid),
    meck:new(mnesia, [passthrough, no_link]),
    try
        ok = fail_delivery_flush(BadDid),
        counted = emqx_bcast_storage:process_ack(PK, A, GoodDid),
        counted = emqx_bcast_storage:process_ack(PK, C, BadDid),
        ?assert(
            wait_until(
                fun() ->
                    ack_pending(GoodDid, A) andalso ack_pending(BadDid, C)
                end,
                100
            )
        ),
        ok = force_delivery_ack_flush(GoodDid),
        _ = receive_ack_flush(GoodDid),
        BadTime1 = receive_ack_flush(BadDid),
        ?assertEqual([[A]], marker_device_lists(GoodDid)),
        %% The successful delivery left the pending set; only the failed one
        %% stays behind for the backoff retry.
        ?assertNot(owner_has_ack_state(GoodDid)),
        ?assert(ack_pending(BadDid, C)),
        T1 = mono_ms(),
        counted = emqx_bcast_storage:process_ack(PK, B, GoodDid),
        GoodTime2 = receive_ack_flush(GoodDid),
        ?assert(GoodTime2 - T1 < 400),
        BadTime2 = receive_ack_flush(BadDid),
        ?assert(BadTime2 - BadTime1 >= 400),
        ?assert(GoodTime2 < BadTime2),
        ok = wait_delivery_rows_gone(GoodDid)
    after
        meck:unload(mnesia)
    end,
    ok = wait_delivery_rows_gone(BadDid),
    ok = wait_pending_acks_empty(SourceShard).

-doc "A slow retry check leaves admission available and cannot restore a concurrently confirmed ACK.".
t_ack_retry_check_does_not_block_admission(_Config) ->
    PK = <<"PACKCHECKADMIT">>,
    [DN, Other] = DNs = same_shard_dns(PK, 4, 2),
    {_, MsgGuid} = create_test_msg(<<"retry check admission">>),
    Did = delivery_id_off_shards(PK, DNs, [0]),
    Next = delivery_id_off_shards(PK, DNs, [0]),
    {ok, _} = create_tpl_delivery(Did, MsgGuid, PK, DNs),
    {ok, _} = create_tpl_delivery(Next, MsgGuid, PK, [DN]),
    Parent = self(),
    meck:new(emqx_bcast_storage, [passthrough, no_link]),
    try
        meck:expect(emqx_bcast_storage, recovered_acked_devices, fun
            (#bcast_msg{delivery_id = Id} = Delivery) when Id =:= Did ->
                Acked = meck:passthrough([Delivery]),
                hold_ack_worker(Parent),
                Acked;
            (Delivery) ->
                meck:passthrough([Delivery])
        end),
        ok = buffer_one_ack(PK, DN, Did),
        assert_ack_admission(PK, Other, 4, fun() ->
            ?assertEqual(undefined, maps:get(pending_ack_retry_ref, owner_state(4))),
            ok = flush_and_wait_acked(Did, [DN]),
            ok = wait_pending_acks_empty(4),
            ok = buffer_one_ack(PK, DN, Next),
            ?assert(wait_until(fun() -> pending_ack_attempt(4, Next, DN) =:= 2 end, 60)),
            {2, Due, _} = Entry = pending_ack_entry(4, Next, DN),
            timer:sleep(max(0, Due - mono_ms() + 1)),
            index_shard_name(4) ! retry_pending_delivery_acks,
            ?assertEqual(Entry, pending_ack_entry(4, Next, DN))
        end),
        ?assert(wait_until(fun() -> device_order(PK, DN) =:= [Next] end, 100)),
        ok = force_delivery_ack_flush(Next),
        ok = wait_pending_acks_empty(4)
    after
        meck:unload(emqx_bcast_storage)
    end,
    ok = assert_late_ack(PK, DN, Other, Did).

hold_ack_worker(Parent) ->
    Parent ! {ack_worker, self()},
    receive
        resume_ack_worker -> ok
    after 5000 ->
        error(ack_worker_timeout)
    end.

assert_ack_admission(PK, DN, Shard, WhileBlocked) ->
    Worker =
        receive
            {ack_worker, Pid} -> Pid
        after 5000 -> ct:fail(no_ack_worker)
        end,
    try
        ?assertNotEqual(whereis(index_shard_name(Shard)), Worker),
        WhileBlocked(),
        Did = emqx_bcast_utils:gen_guid(),
        Before = emqx_bcast_index_owner:pending_count_local(),
        Start = mono_ms(),
        ok = emqx_bcast_index_owner:admit(PK, [DN], Did),
        ?assert(mono_ms() - Start < 1000),
        ?assertEqual(Before + 1, emqx_bcast_index_owner:pending_count_local()),
        ok = emqx_bcast_index_owner:release_admit(PK, [DN], Did),
        ?assertEqual(Before, emqx_bcast_index_owner:pending_count_local())
    after
        Worker ! resume_ack_worker
    end.

-doc "A blocked durable ACK flush runs off the owner process and does not block admission.".
t_ack_flush_worker_does_not_block_admission(_Config) ->
    PK = <<"PACKASYNCADMIT">>,
    DeliveryId = emqx_bcast_utils:gen_guid(),
    DeliveryShard = emqx_bcast_index_owner:shard_of_delivery(DeliveryId),
    [DN, AdmitDN] = same_shard_dns(PK, DeliveryShard, 2),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"async ack admission">>),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [DN]),
    {_, DeliveryName, DeliveryPid} = delivery_owner(DeliveryId),
    Parent = self(),
    meck:new(emqx_bcast_storage, [passthrough, no_link]),
    try
        meck:expect(emqx_bcast_storage, flush_delivery_acks, fun(Did0, Names, Mode) ->
            Did0 =:= DeliveryId andalso self() =/= Parent andalso hold_ack_worker(Parent),
            meck:passthrough([Did0, Names, Mode])
        end),
        counted = emqx_bcast_storage:process_ack(PK, DN, DeliveryId),
        assert_ack_admission(PK, AdmitDN, DeliveryShard, fun() ->
            ok = gen_server:call(DeliveryName, {cleanup_local}, 1000)
        end),
        ok = wait_delivery_rows_gone(DeliveryId),
        ok = wait_pending_acks_empty(DeliveryShard)
    after
        meck:unload(emqx_bcast_storage)
    end,
    ?assertEqual(DeliveryPid, whereis(DeliveryName)).

-doc "A new ACK for a delivery during an async flush survives the older snapshot.".
t_ack_flush_worker_keeps_concurrent_ack(_Config) ->
    PK = <<"PACKASYNCACK">>,
    [A] = same_shard_dns(PK, 4, 1),
    [B] = same_shard_dns(PK, 5, 1),
    ShardA = emqx_bcast_index_owner:shard_of({PK, A}),
    ShardB = emqx_bcast_index_owner:shard_of({PK, B}),
    DeliveryId = delivery_id_off_device_shards(PK, [A, B]),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"async concurrent ack">>),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [A, B]),
    DeliveryShard = emqx_bcast_index_owner:shard_of_delivery(DeliveryId),
    ?assert(wait_until(fun() -> shard_active(DeliveryShard) end, 200)),
    DeliveryPid = whereis(index_shard_name(DeliveryShard)),
    Parent = self(),
    Attempts = atomics:new(1, []),
    meck:new(emqx_bcast_storage, [passthrough, no_link]),
    try
        meck:expect(emqx_bcast_storage, flush_delivery_acks, fun(Did0, Names, Mode) ->
            case Did0 =:= DeliveryId andalso atomics:add_get(Attempts, 1, 1) =< 2 of
                true ->
                    Round = atomics:get(Attempts, 1),
                    Parent ! {ack_flush_blocked, self(), Round, Names},
                    receive
                        continue_ack_flush -> meck:passthrough([Did0, Names, Mode])
                    after 5000 ->
                        {error, flush_block_timeout}
                    end;
                false ->
                    meck:passthrough([Did0, Names, Mode])
            end
        end),
        counted = emqx_bcast_storage:process_ack(PK, A, DeliveryId),
        {Blocker1, Names1} =
            receive
                {ack_flush_blocked, Pid1, 1, N1} -> {Pid1, N1}
            after 5000 ->
                ct:fail(ack_flush_not_started)
            end,
        try
            ?assertNotEqual(DeliveryPid, Blocker1),
            ?assertEqual([A], lists:sort(Names1)),
            counted = emqx_bcast_storage:process_ack(PK, B, DeliveryId),
            ?assert(
                wait_until(
                    fun() ->
                        case delivery_acks(DeliveryId) of
                            undefined ->
                                false;
                            Cached ->
                                sets:is_element(A, Cached) andalso sets:is_element(B, Cached)
                        end
                    end,
                    100
                )
            ),
            Blocker1 ! continue_ack_flush,
            {Blocker2, Names2} =
                receive
                    {ack_flush_blocked, Pid2, 2, N2} -> {Pid2, N2}
                after 5000 ->
                    ct:fail(ack_flush_retry_not_started)
                end,
            try
                ?assertNotEqual(DeliveryPid, Blocker2),
                ?assertEqual([B], lists:sort(Names2)),
                ?assertEqual([A], acked_devices(DeliveryId)),
                ?assertEqual([B], lists:sort(sets:to_list(delivery_acks(DeliveryId)))),
                ok = wait_pending_acks_empty(ShardA),
                ?assert(ack_pending(DeliveryId, B))
            after
                Blocker2 ! continue_ack_flush
            end,
            ok = wait_delivery_rows_gone(DeliveryId),
            ok = wait_pending_acks_empty(ShardB)
        after
            Blocker1 ! continue_ack_flush
        end
    after
        meck:unload(emqx_bcast_storage)
    end.

-doc "A failed ACK snapshot retries every pending name, including ACKs that arrived after it.".
t_part_report_retries_until_reporter_ack(_Config) ->
    PK = <<"PREPACKRETRY">>,
    {A, B} = two_different_shards(PK),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"reporter ack retry">>),
    DeliveryId = delivery_id_off_device_shards(PK, [A, B]),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [A, B]),
    Attempts = atomics:new(1, []),
    meck:new(emqx_bcast_storage, [passthrough, no_link]),
    try
        meck:expect(emqx_bcast_storage, flush_delivery_acks, fun(Did, Names, Mode) ->
            case Did =:= DeliveryId of
                true ->
                    case atomics:add_get(Attempts, 1, 1) of
                        1 -> {error, injected_ack_flush_failure};
                        _ -> meck:passthrough([Did, Names, Mode])
                    end;
                false ->
                    meck:passthrough([Did, Names, Mode])
            end
        end),
        counted = emqx_bcast_storage:process_ack(PK, A, DeliveryId),
        ok = wait_delivery_cache(DeliveryId),
        ?assert(
            wait_until(
                fun() -> atomics:get(Attempts, 1) >= 1 end,
                100
            )
        ),
        counted = emqx_bcast_storage:process_ack(PK, B, DeliveryId),
        ok = wait_delivery_rows_gone(DeliveryId)
    after
        meck:unload(emqx_bcast_storage)
    end,
    ?assert(atomics:get(Attempts, 1) >= 2).

-doc "The device shard ACK path starts no transaction; only the delivery owner aggregates.".
t_normal_part_report_does_not_scan_legacy_rows(_Config) ->
    PK = <<"PNORMALFAST">>,
    [A, B] = same_shard_dns(PK, 7, 2),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"normal fast report">>),
    DeliveryId = delivery_id_off_device_shards(PK, [A, B]),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [A, B]),
    DeviceShard = emqx_bcast_index_owner:shard_of({PK, A}),
    DevicePid = whereis(index_shard_name(DeviceShard)),
    ?assert(wait_until(fun() -> shard_active(DeviceShard) end, 200)),
    DeviceReads = atomics:new(1, []),
    DeviceTransactions = atomics:new(1, []),
    DeliveryTransactions = atomics:new(1, []),
    meck:new(mnesia, [passthrough, no_link]),
    try
        meck:expect(mnesia, read, fun(Tab, Key, Lock) ->
            case self() =:= DevicePid andalso Key =:= DeliveryId of
                true when Tab =:= ?TAB_MSG_REC; Tab =:= ?TAB_MSG_ACKED ->
                    _ = atomics:add_get(DeviceReads, 1, 1);
                _ ->
                    ok
            end,
            meck:passthrough([Tab, Key, Lock])
        end),
        meck:expect(mnesia, dirty_read, fun(Tab, Key) ->
            case self() =:= DevicePid andalso Key =:= DeliveryId of
                true when Tab =:= ?TAB_MSG_REC; Tab =:= ?TAB_MSG_ACKED ->
                    _ = atomics:add_get(DeviceReads, 1, 1);
                _ ->
                    ok
            end,
            meck:passthrough([Tab, Key])
        end),
        meck:expect(mnesia, transaction, fun(Fun, Retries) ->
            case self() of
                DevicePid -> atomics:add(DeviceTransactions, 1, 1);
                _ -> atomics:add(DeliveryTransactions, 1, 1)
            end,
            meck:passthrough([Fun, Retries])
        end),
        meck:expect(mnesia, transaction, fun(Fun) ->
            case self() of
                DevicePid -> atomics:add(DeviceTransactions, 1, 1);
                _ -> atomics:add(DeliveryTransactions, 1, 1)
            end,
            meck:passthrough([Fun])
        end),
        counted = emqx_bcast_storage:process_ack(PK, A, DeliveryId),
        counted = emqx_bcast_storage:process_ack(PK, B, DeliveryId),
        ok = wait_delivery_rows_gone(DeliveryId)
    after
        meck:unload(mnesia)
    end,
    ?assertEqual(0, atomics:get(DeviceReads, 1)),
    ?assertEqual(0, atomics:get(DeviceTransactions, 1)),
    ?assert(atomics:get(DeliveryTransactions, 1) >= 1).

-doc "A legacy remaining-ack counter acknowledges nobody; rebuild re-indexes every target.".
t_legacy_delivery_counter_restored_on_rebuild(_Config) ->
    PK = <<"PLEGACY">>,
    A = <<"DLEGACY_A">>,
    B = <<"DLEGACY_B">>,
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"legacy delivery">>),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    Now = emqx_bcast_utils:now_sec(),
    %% Exactly what a pre-marker build leaves behind: the legacy remaining
    %% counters exist but no named ACK evidence does.
    ok = mnesia:dirty_write(#bcast_msg{
        delivery_id = DeliveryId,
        msg_id = MsgGuid,
        product_key = PK,
        topic_template = <<"tpl">>,
        target_ack_count = 2,
        counter = 1,
        device_names = [A, B],
        created_at = Now,
        expires_at = Now + 86400
    }),
    ok = mnesia:dirty_write(#bcast_msg_meta{
        delivery_id = DeliveryId,
        msg_id = MsgGuid,
        topic_template = <<"tpl">>,
        counter = 2
    }),
    ok = mnesia:dirty_write(#bcast_msg_meta_counter{delivery_id = DeliveryId, counter = 1}),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_acked, DeliveryId)),
    ok = emqx_bcast_index_owner:rebuild_index(),
    %% Both devices are back in the index and the old rows are left untouched.
    ?assertEqual({ok, [DeliveryId]}, emqx_bcast_storage:get_device_deliveries({PK, A})),
    ?assertEqual({ok, [DeliveryId]}, emqx_bcast_storage:get_device_deliveries({PK, B})),
    ?assertMatch(
        [#bcast_msg_meta_counter{counter = 1}],
        mnesia:dirty_read(bcast_msg_meta_counter, DeliveryId)
    ),
    ?assertEqual(2, delivery_pending(DeliveryId)),
    %% A's ACK must not complete the delivery: B has not acked yet.
    counted = emqx_bcast_storage:process_ack(PK, A, DeliveryId),
    ok = flush_and_wait_acked(DeliveryId, [A]),
    ?assertEqual(1, delivery_pending(DeliveryId)),
    ?assertMatch([#bcast_msg{}], mnesia:dirty_read(bcast_msg, DeliveryId)),
    ?assertEqual({ok, [DeliveryId]}, emqx_bcast_storage:get_device_deliveries({PK, B})),
    %% B's ack is the one that completes it.
    counted = emqx_bcast_storage:process_ack(PK, B, DeliveryId),
    ok = wait_delivery_rows_gone(DeliveryId).

-doc "Concurrent BatchPub reuse of one MessageId does not exhaust transaction retries.".
t_concurrent_same_message_reuse_does_not_return_nomore(_Config) ->
    PK = <<"PREUSEHOT">>,
    Payload = <<"reuse-hot-message">>,
    {ApiMsgId, MsgId} = create_test_msg(Payload),
    Hash = crypto:hash(sha256, Payload),
    Workers = 32,
    DevicesPerRequest = 241,
    Entries = [
        reuse_promotion_entry(
            ApiMsgId,
            MsgId,
            Hash,
            Payload,
            PK,
            I,
            DevicesPerRequest
        )
     || I <- lists:seq(1, Workers)
    ],
    Results = run_concurrent_promotions(Entries),
    ct:pal("same-MessageId concurrent promotion results: ~p", [Results]),
    ?assertEqual(
        [],
        [
            {Result, Entry}
         || {Result, Entry} <- lists:zip(Results, Entries),
            Result =/= {ok, [ok]}
        ]
    ).

-doc "At 100 requests/second with a shared MessageId, transaction retries stay bounded.".
t_same_message_reuse_at_100_rps_does_not_return_nomore(_Config) ->
    PK = <<"PREUSENATURAL">>,
    Payload = <<"reuse-natural-nomore">>,
    {ApiMsgId, MsgId} = create_test_msg(Payload),
    Hash = crypto:hash(sha256, Payload),
    Workers = 100,
    DevicesPerRequest = 200,
    Entries = [
        reuse_promotion_entry(
            ApiMsgId,
            MsgId,
            Hash,
            Payload,
            PK,
            I,
            DevicesPerRequest
        )
     || I <- lists:seq(1, Workers)
    ],
    RestartsBefore = mnesia:system_info(transaction_restarts),
    Results = run_concurrent_promotions(Entries),
    RestartsAfter = mnesia:system_info(transaction_restarts),
    Nomore = [Result || Result <- Results, Result =:= {error, nomore}],
    ct:pal(
        "natural same-MessageId promotion: workers=~p devices=~p "
        "nomore=~p transaction_restarts=~p",
        [
            Workers,
            DevicesPerRequest,
            length(Nomore),
            RestartsAfter - RestartsBefore
        ]
    ),
    ?assertEqual([], Nomore).

-doc "A 100-request/second API burst reusing one MessageId promotes without a natural nomore.".
t_batch_pub_100_rps_reuse_does_not_naturally_return_nomore(_Config) ->
    PK = <<"PREUSEAPI100">>,
    {ApiMsgId, _MsgId} = create_test_msg(<<"reuse api 100 rps">>),
    Requests = 100,
    DevicesPerRequest = 200,
    WantedBefore = metric(<<"batch_pub_qos1_wanted">>),
    Reports = emqx_cth_log_capture:capture(debug, fun() ->
        Results = run_paced_reuse_batch_pub(
            ApiMsgId, PK, Requests, DevicesPerRequest, 10
        ),
        ?assertEqual(
            [],
            [
                Result
             || Result <- Results,
                element(1, Result) =/= ok orelse element(2, Result) =/= 200
            ]
        ),
        ?assert(
            wait_until(
                fun() ->
                    emqx_bcast_intake:admission_depth() =:= 0 andalso
                        metric(<<"batch_pub_qos1_wanted">>) >=
                            WantedBefore + Requests * DevicesPerRequest
                end,
                400
            )
        )
    end),
    ?assertEqual([], nomore_promotion_reports(Reports)),
    ?assertEqual(Requests, mnesia:table_info(bcast_msg, size)).

-doc "ACKs run no device transaction; the coalesced flush runs one delivery transaction.".
t_ack_flush_uses_no_transaction(_Config) ->
    PK = <<"PNOTX">>,
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"no transaction">>),
    [A, B] = same_shard_dns(PK, 7, 2),
    DeliveryId = delivery_id_off_device_shards(PK, [A, B]),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [A, B]),
    DeviceShard = emqx_bcast_index_owner:shard_of({PK, A}),
    DevicePid = whereis(index_shard_name(DeviceShard)),
    {_, _, DeliveryPid} = delivery_owner(DeliveryId),
    ok = hold_owner_ack_flush(DeliveryId),
    DeviceTx = atomics:new(1, []),
    DeliveryTx = atomics:new(1, []),
    meck:new(mnesia, [passthrough, no_link]),
    try
        meck:expect(mnesia, transaction, fun(Fun, Retries) ->
            case self() of
                DevicePid -> atomics:add(DeviceTx, 1, 1);
                DeliveryPid -> atomics:add(DeliveryTx, 1, 1);
                _ -> ok
            end,
            meck:passthrough([Fun, Retries])
        end),
        meck:expect(mnesia, transaction, fun(Fun) ->
            case self() of
                DevicePid -> atomics:add(DeviceTx, 1, 1);
                DeliveryPid -> atomics:add(DeliveryTx, 1, 1);
                _ -> ok
            end,
            meck:passthrough([Fun])
        end),
        %% Both ACKs land while the delivery owner is stopped, so one flush
        %% carries both and only one transaction is needed for the delivery.
        ok = sys:suspend(DeliveryPid),
        try
            counted = emqx_bcast_storage:process_ack(PK, A, DeliveryId),
            counted = emqx_bcast_storage:process_ack(PK, B, DeliveryId)
        after
            ok = sys:resume(DeliveryPid)
        end,
        ok = force_delivery_ack_flush(DeliveryId),
        ok = wait_delivery_rows_gone(DeliveryId)
    after
        meck:unload(mnesia)
    end,
    ?assertEqual(0, atomics:get(DeviceTx, 1)),
    ?assertEqual(1, atomics:get(DeliveryTx, 1)).

in_index_shard() ->
    case erlang:process_info(self(), registered_name) of
        {registered_name, Name} ->
            lists:prefix("emqx_bcast_index_owner", atom_to_list(Name));
        _ ->
            false
    end.

-doc "cleanup_expired removes deliveries past their expiry.".
t_cleanup_expired_delivery(_Config) ->
    {ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    Payload = <<"expire test">>,
    Hash = crypto:hash(sha256, Payload),
    emqx_bcast_storage:create_message(ApiMsgId, MsgGuid, Hash, Payload),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    DNs = [<<"DE">>],
    PK = <<"PE">>,
    {ok, D} = emqx_bcast_storage:create_delivery(DeliveryId, MsgGuid, PK, <<"tpl">>, DNs, 1),
    mnesia:dirty_write(D#bcast_msg{expires_at = 0}),
    emqx_bcast_storage:cleanup_expired(),
    ?assertEqual([], mnesia:dirty_read(bcast_msg, DeliveryId)).

-doc "Cleanup repairs nonpositive legacy counters so incomplete deliveries leave the bounded sweep.".
t_legacy_zero_requires_named_acks(_Config) ->
    PK = <<"PLEGACYZERO">>,
    [First, Second] = DNs = same_shard_dns(PK, 4, 2),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"legacy zero">>),
    Did = delivery_id_off_shards(PK, DNs, [0]),
    {ok, _} = create_tpl_delivery(Did, MsgGuid, PK, DNs),
    ok = mnesia:dirty_write(#bcast_msg_meta{delivery_id = Did, counter = 2}),
    ok = mnesia:dirty_write(#bcast_msg_meta_counter{delivery_id = Did, counter = 0}),
    ok = emqx_bcast_index_owner:rebuild_index(),
    ok = emqx_bcast_index_owner:cleanup_completed_deliveries(),
    ?assertMatch(
        [#bcast_msg_meta_counter{counter = 2}], mnesia:dirty_read(bcast_msg_meta_counter, Did)
    ),
    ?assertEqual(2, delivery_pending(Did)),
    counted = emqx_bcast_storage:process_ack(PK, First, Did),
    ok = wait_delivery_acked(Did, [First]),
    ok = wait_pending_acks_empty(4),
    ?assertNot(owner_has_ack_progress(Did)),
    ok = mnesia:dirty_write(#bcast_msg_meta_counter{delivery_id = Did, counter = -1}),
    ok = emqx_bcast_index_owner:cleanup_completed_deliveries(),
    ?assertMatch(
        [#bcast_msg_meta_counter{counter = 1}], mnesia:dirty_read(bcast_msg_meta_counter, Did)
    ),
    ?assertEqual(1, delivery_pending(Did)),
    ?assertEqual({ok, [Did]}, emqx_bcast_storage:get_device_deliveries({PK, Second})),
    counted = emqx_bcast_storage:process_ack(PK, Second, Did),
    ok = wait_delivery_rows_gone(Did).

-doc "The cleanup fallback drains legacy deliveries with complete durable ACK evidence.".
t_cleanup_completed_deliveries_fallback(_Config) ->
    PK = <<"PCMP">>,
    DN = <<"DCMP">>,
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"completed fallback">>),
    DeviceShard = emqx_bcast_index_owner:shard_of({PK, DN}),
    DeliveryId = delivery_id_off_device_shards(PK, [DN]),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [DN]),
    ?assertEqual(1, emqx_bcast_storage:pending_delivery_count()),
    {_, DeliveryName, DeliveryPid} = delivery_owner(DeliveryId),
    %% Establish the volatile owner state a new owner can hold for an old
    %% delivery: the pending name map and a source pending name. The helper
    %% seeds it deterministically with the auto flush held off.
    buffer_one_ack(PK, DN, DeliveryId),
    OwnerState = sys:get_state(DeliveryName),
    Names = maps:get(DeliveryId, maps:get(delivery_acks, OwnerState)),
    ?assert(sets:is_element(DN, delivery_acks(DeliveryId))),
    ?assert(maps:is_key(DN, Names)),
    ?assert(lists:member(DeliveryId, pending_ack_keys(DeviceShard))),
    %% Keep the source retry from re-casting the name after the sweep has
    %% already confirmed the delete.
    ok = hold_pending_ack_retry(DeviceShard),
    %% Legacy-only state: an old build's counter reached zero but its
    %% completion transaction never deleted the rows.
    ok = mnesia:dirty_write(#bcast_msg_meta{
        delivery_id = DeliveryId,
        msg_id = MsgGuid,
        topic_template = <<"tpl">>,
        counter = 0
    }),
    ok = mnesia:dirty_write(#bcast_msg_meta_counter{delivery_id = DeliveryId, counter = 0}),
    ok = mnesia:dirty_write(#bcast_msg_acked{delivery_id = DeliveryId, device_names = [DN]}),
    ?assertNotEqual([], mnesia:dirty_read(bcast_msg, DeliveryId)),
    ?assertNotEqual([], mnesia:dirty_read(bcast_msg_meta, DeliveryId)),
    %% The cleanup tick's fallback must reclaim them.
    emqx_bcast_storage:cleanup_expired(),
    ok = wait_delivery_rows_gone(DeliveryId),
    ok = wait_delivery_cache_gone(DeliveryId),
    ok = wait_pending_acks_empty(DeviceShard),
    ?assertNot(owner_has_ack_state(DeliveryId)),
    %% A later forced flush must not recreate the deleted rows.
    ok = force_delivery_ack_flush(DeliveryId),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_acked, DeliveryId)),
    ?assertEqual([], mnesia:dirty_read(bcast_msg, DeliveryId)),
    ?assertEqual(DeliveryPid, whereis(DeliveryName)),
    ?assert(erlang:is_process_alive(DeliveryPid)),
    ok = release_pending_ack_retry(DeviceShard).

-doc "A rebuild queues only devices missing from the durable ACK snapshot.".
t_rebuild_skips_counted_acked_devices(_Config) ->
    PK = <<"PACKED">>,
    [DN1] = same_shard_dns(PK, 7, 1),
    [DN2] = same_shard_dns(PK, 8, 1),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"acked persist">>),
    [DeliveryId] = reverse_order_dids(PK, DN1, 9, 1),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [DN1, DN2]),
    ?assertEqual(2, emqx_bcast_storage:pending_delivery_count()),
    ok = buffer_one_ack(PK, DN1, DeliveryId),
    ok = emqx_bcast_index_owner:rebuild_index(),
    ok = wait_delivery_acked(DeliveryId, [DN1]),
    ok = wait_pending_acks_empty(7),
    ?assertEqual(1, emqx_bcast_storage:pending_delivery_count()),
    ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, DN1})),
    ?assertEqual(1, delivery_pending(DeliveryId)),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_part_accounted, DeliveryId)),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_meta_counter, DeliveryId)),
    %% Rebuild the index (forced, as on an activation drive).
    ok = emqx_bcast_index_owner:rebuild_index(),
    %% DN1's entry is not resurrected; DN2's is still pending.
    {ok, []} = emqx_bcast_storage:get_device_delivery_entries({PK, DN1}),
    {ok, [{DeliveryId, stored}]} = emqx_bcast_storage:get_device_delivery_entries({PK, DN2}),
    ?assertEqual(1, delivery_pending(DeliveryId)),
    %% DN2's ack still completes the delivery, clearing the aggregate snapshot.
    counted = emqx_bcast_storage:process_ack(PK, DN2, DeliveryId),
    ok = wait_delivery_rows_gone(DeliveryId).

-doc "Deliveries committed in the same second rebuild in commit order via the Did tie-break.".
t_rebuild_preserves_same_second_fifo_order(_Config) ->
    PK = <<"PFIFO">>,
    [DN] = same_shard_dns(PK, 9, 1),
    Now = emqx_bcast_utils:now_sec(),
    Dids = lists:map(
        fun(I) ->
            {_ApiMsgId, MsgGuid} = create_test_msg(
                <<"fifo ", (integer_to_binary(I))/binary>>
            ),
            DeliveryId = emqx_bcast_utils:gen_guid(),
            {ok, D} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [DN]),
            %% force the same-second collision deterministically
            mnesia:dirty_write(D#bcast_msg{created_at = Now}),
            DeliveryId
        end,
        lists:seq(1, 8)
    ),
    ok = emqx_bcast_index_owner:rebuild_index(),
    {ok, Entries} = emqx_bcast_storage:get_device_delivery_entries({PK, DN}),
    ?assertEqual([{Did, stored} || Did <- Dids], Entries).

-doc "A management delivery delete also removes the persisted acked-device markers.".
t_delete_delivery_clears_acked_markers(_Config) ->
    PK = <<"PDELACK">>,
    [DN1, DN2] = same_shard_dns(PK, 7, 2),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"acked delete">>),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [DN1, DN2]),
    counted = emqx_bcast_storage:process_ack(PK, DN1, DeliveryId),
    ok = flush_and_wait_acked(DeliveryId, [DN1]),
    ?assertEqual(1, delivery_pending(DeliveryId)),
    ok = emqx_bcast_storage:delete_delivery(DeliveryId),
    ok = wait_delivery_rows_gone(DeliveryId).

-doc "An owner flush after management delete drops its set without recreating rows.".
t_partial_ack_flush_after_delete_does_not_recreate_marker(_Config) ->
    PK = <<"PDELPENDINGACK">>,
    [DN1, DN2] = same_shard_dns(PK, 7, 2),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"delete before partial flush">>),
    DeliveryId = delivery_id_off_device_shards(PK, [DN1, DN2]),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [DN1, DN2]),
    {_, _, DeliveryPid} = delivery_owner(DeliveryId),
    ok = hold_owner_ack_flush(DeliveryId),
    counted = emqx_bcast_storage:process_ack(PK, DN1, DeliveryId),
    ok = wait_delivery_cache(DeliveryId),
    ok = sys:suspend(DeliveryPid),
    Parent = self(),
    Deleter = spawn(fun() ->
        Parent ! {delete_result, self(), emqx_bcast_storage:delete_delivery(DeliveryId)}
    end),
    timer:sleep(50),
    ok = sys:resume(DeliveryPid),
    receive
        {delete_result, Deleter, ok} -> ok
    after 5000 ->
        ?assert(false)
    end,
    ok = wait_delivery_cache_gone(DeliveryId),
    {error, not_found} =
        emqx_bcast_storage:flush_delivery_acks(DeliveryId, sets:from_list([DN1])),
    ?assertEqual([], mnesia:dirty_read(bcast_msg, DeliveryId)),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_acked, DeliveryId)),
    ok = force_delivery_ack_flush(DeliveryId),
    ok = wait_delivery_cache_gone(DeliveryId),
    ok = wait_delivery_rows_gone(DeliveryId),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_acked, DeliveryId)),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_part_accounted, DeliveryId)).

-doc "The periodic orphan scan removes part-accounting rows after delivery and meta are gone.".
t_cleanup_reclaims_orphan_part_accounting(_Config) ->
    PK = <<"PORPHANACCT">>,
    [DN] = same_shard_dns(PK, 7, 1),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"orphan accounting">>),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [DN]),
    %% Legacy-only setup: an older node can leave a part-accounting row after
    %% the canonical delivery and meta rows are gone.
    ok = mnesia:dirty_write(#bcast_msg_part_accounted{
        delivery_id = DeliveryId,
        shard = 0,
        acked = 1
    }),
    ?assertNotEqual([], mnesia:dirty_read(bcast_msg_part_accounted, DeliveryId)),
    ok = mnesia:dirty_delete(bcast_msg, DeliveryId),
    ok = mnesia:dirty_delete(bcast_msg_meta, DeliveryId),
    ok = mnesia:dirty_delete(bcast_msg_meta_counter, DeliveryId),
    {ok, _Continuation} = emqx_bcast_storage:cleanup_expired(undefined),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_part_accounted, DeliveryId)).

-doc "A failed orphan-accounting delete retains its scan slice as the next continuation.".
t_cleanup_retries_failed_orphan_part_accounting(_Config) ->
    Dids = [
        iolist_to_binary(io_lib:format("orphan-accounting-~4..0B", [I]))
     || I <- lists:seq(1, 1100)
    ],
    [
        ok = mnesia:dirty_write(#bcast_msg_part_accounted{
            delivery_id = Did,
            shard = 0,
            acked = 1
        })
     || Did <- Dids
    ],
    MatchSpec = [
        {
            #bcast_msg_part_accounted{delivery_id = '$1', _ = '_'},
            [],
            ['$1']
        }
    ],
    {FirstChunk, _Next} = ets:select(
        ?TAB_MSG_PART_ACCOUNTED, MatchSpec, 1000
    ),
    ?assertEqual(1000, length(FirstChunk)),
    TestPid = self(),
    meck:new(mnesia, [passthrough, no_link]),
    RetryContinuation =
        try
            meck:expect(mnesia, transaction, fun(Fun, Retries) ->
                case self() =:= TestPid of
                    true -> {aborted, injected_orphan_delete_failure};
                    false -> meck:passthrough([Fun, Retries])
                end
            end),
            {ok, Continuation} = emqx_bcast_storage:cleanup_expired(undefined),
            Continuation
        after
            meck:unload(mnesia)
        end,
    ?assertNotEqual([], mnesia:dirty_read(bcast_msg_part_accounted, hd(FirstChunk))),
    {ok, _NextContinuation} = emqx_bcast_storage:cleanup_expired(RetryContinuation),
    ?assertEqual(
        [],
        [
            Did
         || Did <- FirstChunk,
            mnesia:dirty_read(bcast_msg_part_accounted, Did) =/= []
        ]
    ).

-doc "A promoter batch crash is retried instead of losing the dequeued batch.".
t_promoter_retries_after_internal_crash(_Config) ->
    Promoter = whereis(emqx_bcast_promoter),
    true = is_pid(Promoter),
    MRef = monitor(process, Promoter),
    PK = <<"PPCRASH">>,
    DN = <<"DPCRASH">>,
    Now = emqx_bcast_utils:now_sec(),
    Payload = <<"crash-guard payload">>,
    {_ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    Entry = #{
        payload => Payload,
        hash => crypto:hash(sha256, Payload),
        api_msg_id => <<"crash-api">>,
        msg_id => MsgGuid,
        delivery_id => emqx_bcast_utils:gen_guid(),
        product_key => PK,
        topic_template => <<"tpl/crash">>,
        devices => [DN],
        created_at => Now,
        expires_at => Now + 3600
    },
    meck:new(emqx_bcast_index_owner, [passthrough, no_link]),
    %% Crash the first few appends (below the consecutive-failure budget),
    %% then let the real append through.
    Ctr = atomics:new(1, []),
    atomics:put(Ctr, 1, 6),
    meck:expect(emqx_bcast_index_owner, append_batch, fun(Entries, Retry) ->
        case atomics:sub_get(Ctr, 1, 1) > 0 of
            true -> error(injected_append_crash);
            false -> meck:passthrough([Entries, Retry])
        end
    end),
    try
        {ok, _Seq} = emqx_bcast_intake:enqueue(Entry),
        %% the same batch promotes once the fault clears (no silent loss)
        ?assert(
            wait_until(
                fun() ->
                    case catch emqx_bcast_index_owner:device_deliveries({PK, DN}) of
                        {ok, [_ | _]} -> true;
                        _ -> false
                    end
                end,
                5000
            )
        ),
        %% the promoter and its linked workers survived the crashes
        ?assertEqual(Promoter, whereis(emqx_bcast_promoter)),
        receive
            {'DOWN', MRef, process, Promoter, Reason} ->
                ct:fail({promoter_died, Reason})
        after 0 ->
            ok
        end
    after
        meck:unload(emqx_bcast_index_owner),
        demonitor(MRef, [flush])
    end,
    ok.

%% One intake entry for the promoter retry tests, built by hand so the test
%% does not depend on the API path.
retry_entry(PK, DN) ->
    Now = emqx_bcast_utils:now_sec(),
    Payload = <<"promoter-retry payload">>,
    #{
        payload => Payload,
        hash => crypto:hash(sha256, Payload),
        api_msg_id => emqx_bcast_utils:gen_guid(),
        msg_id => emqx_bcast_utils:gen_guid(),
        delivery_id => emqx_bcast_utils:gen_guid(),
        product_key => PK,
        topic_template => <<"tpl/retry">>,
        devices => [DN],
        created_at => Now,
        expires_at => Now + 3600
    }.

reuse_promotion_entry(ApiMsgId, MsgId, Hash, Payload, PK, Worker, DeviceCount) ->
    Now = emqx_bcast_utils:now_sec(),
    #{
        payload => Payload,
        hash => Hash,
        api_msg_id => ApiMsgId,
        msg_id => MsgId,
        delivery_id => emqx_bcast_utils:gen_guid(),
        product_key => PK,
        topic_template => <<"reuse/${productKey}/${deviceName}">>,
        devices => [
            iolist_to_binary(io_lib:format("REUSE-~B-~B", [Worker, I]))
         || I <- lists:seq(1, DeviceCount)
        ],
        created_at => Now,
        expires_at => Now + 3600,
        epoch => emqx_bcast:msg_epoch(Hash),
        can_create => false
    }.

run_concurrent_promotions(Entries) ->
    Parent = self(),
    Indexed = lists:zip(lists:seq(1, length(Entries)), Entries),
    Workers = [
        begin
            Pid = spawn(fun() ->
                Parent ! {promotion_ready, Index, self()},
                receive
                    go ->
                        Result =
                            try emqx_bcast_storage:promote_batch([Entry]) of
                                Promoted -> Promoted
                            catch
                                Class:Reason -> {error, {Class, Reason}}
                            end,
                        Parent ! {promotion_result, Index, Result}
                end
            end),
            {Index, Pid}
        end
     || {Index, Entry} <- Indexed
    ],
    wait_for_promotion_ready(length(Workers)),
    lists:foreach(fun({_Index, Pid}) -> Pid ! go end, Workers),
    Results = collect_promotion_results(length(Workers), #{}),
    [maps:get(Index, Results) || Index <- lists:seq(1, length(Entries))].

wait_for_promotion_ready(0) ->
    ok;
wait_for_promotion_ready(N) ->
    receive
        {promotion_ready, _Index, _Pid} ->
            wait_for_promotion_ready(N - 1)
    after 10000 ->
        ct:fail(promotion_worker_ready_timeout)
    end.

collect_promotion_results(0, Acc) ->
    Acc;
collect_promotion_results(N, Acc) ->
    receive
        {promotion_result, Index, Result} ->
            collect_promotion_results(N - 1, maps:put(Index, Result, Acc))
    after 60000 ->
        ct:fail({promotion_result_timeout, maps:size(Acc)})
    end.

indexed_deliveries(PK, DN) ->
    case catch emqx_bcast_index_owner:device_deliveries({PK, DN}) of
        {ok, Deliveries} -> Deliveries;
        _ -> []
    end.

-doc "A batch whose index append keeps failing must not pin a promoter\n"
"worker: after the in-worker retry budget the batch goes back to the\n"
"intake queue with a backoff (bcast_promoter_append_deferred) and the\n"
"worker returns to the queue. The batch is retried until it succeeds -\n"
"a committed batch is never dropped, and the drain path keeps serving\n"
"other batches while it waits.".
t_append_failure_beyond_budget_defers_the_batch(_Config) ->
    PK = <<"PDEFER">>,
    DNFail = <<"DDEFER-FAIL">>,
    DNOk = <<"DDEFER-OK">>,
    DeferredBefore = metric(<<"batch_pub_qos1_deferred">>),
    Gate = atomics:new(1, []),
    atomics:put(Gate, 1, 1),
    meck:new(emqx_bcast_index_owner, [passthrough, no_link]),
    meck:expect(emqx_bcast_index_owner, append_batch, fun(Entries, Retry) ->
        case lists:keymember(DNFail, 2, Entries) andalso atomics:get(Gate, 1) =:= 1 of
            true -> {error, append_failed};
            false -> meck:passthrough([Entries, Retry])
        end
    end),
    try
        {ok, _Seq} = emqx_bcast_intake:enqueue(retry_entry(PK, DNFail)),
        %% The in-worker budget runs out and the batch is handed to the
        %% deferred queue instead of holding its worker forever.
        ?assert(wait_until(fun() -> emqx_bcast_intake:deferred_depth() >= 1 end, 100)),
        ?assert(metric(<<"batch_pub_qos1_deferred">>) > DeferredBefore),
        %% The drain path is not wedged: another batch is promoted and
        %% indexed while the failing one waits out its backoff.
        {ok, _Seq2} = emqx_bcast_intake:enqueue(retry_entry(PK, DNOk)),
        ?assert(wait_until(fun() -> indexed_deliveries(PK, DNOk) =/= [] end, 100)),
        ?assertEqual([], indexed_deliveries(PK, DNFail)),
        %% The fault clears: the deferred batch is swept back and appended,
        %% so nothing was lost.
        atomics:put(Gate, 1, 0),
        ?assert(wait_until(fun() -> indexed_deliveries(PK, DNFail) =/= [] end, 600)),
        ?assert(
            wait_until(fun() -> emqx_bcast_intake:deferred_depth() =:= 0 end, 100)
        )
    after
        meck:unload(emqx_bcast_index_owner)
    end,
    ok.

-doc "A batch handed back to the intake queue must not be takeable before\n"
"its backoff elapsed, must come back at the tail (fresh Seq), and must\n"
"back off further each time it is deferred.".
t_deferred_batch_waits_out_its_backoff(_Config) ->
    %% The policy itself: doubling from the base, capped (a permanently
    %% unreachable shard must not turn into a hot retry loop).
    ?assertEqual(100, emqx_bcast_intake:backoff_ms(1)),
    ?assertEqual(200, emqx_bcast_intake:backoff_ms(2)),
    ?assertEqual(400, emqx_bcast_intake:backoff_ms(3)),
    ?assertEqual(30000, emqx_bcast_intake:backoff_ms(30)),
    PK = <<"PBACKOFF">>,
    DN = <<"DBACKOFF">>,
    {ok, Seq0} = emqx_bcast_intake:enqueue(retry_entry(PK, DN)),
    [{Seq0, Entry}] = emqx_bcast_intake:take_batch(10, 1000),
    ?assertEqual(1, emqx_bcast_intake:requeue([Entry])),
    ?assertEqual(1, emqx_bcast_intake:deferred_depth()),
    ?assertEqual(0, emqx_bcast_intake:depth()),
    %% Out of the promoter's reach until the backoff elapses: not takeable,
    %% not swept, and the promoter's own tick cannot pull it forward either.
    ?assertEqual([], emqx_bcast_intake:take_batch(10, 1000)),
    ?assertEqual(0, emqx_bcast_intake:sweep_deferred()),
    timer:sleep(60),
    ?assertEqual([], emqx_bcast_intake:take_batch(10, 1000)),
    ?assertEqual(1, emqx_bcast_intake:deferred_depth()),
    %% Once it elapses the entry comes back (swept by the promoter's tick or
    %% by this call) and leaves the deferred table.
    ?assert(
        wait_until(
            fun() ->
                _ = emqx_bcast_intake:sweep_deferred(),
                emqx_bcast_intake:deferred_depth() =:= 0
            end,
            100
        )
    ),
    ok.

-doc "The delivery worker must commit only the fields it owns (claim,\n"
"inflight): committing a full row copy read earlier would clobber a\n"
"topics update that landed between the read and the write (subscription\n"
"cache lost-update, no self-heal until the next hook event). The guarded\n"
"update preserves the concurrently written fields.".
t_commit_preserves_concurrent_topics_update(_Config) ->
    PK = <<"PLU">>,
    DN = <<"DLU">>,
    _ = emqx_bcast:register_device(PK, DN, self()),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"lost update">>),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = emqx_bcast_storage:create_delivery(DeliveryId, MsgGuid, PK, <<"tpl/lu">>, [DN], 1),
    Shard = emqx_bcast_pull_shard:shard_of(PK, DN),
    Tab = emqx_bcast_pull_shard:tab(Shard, bcast_client_state),
    Now = emqx_bcast_utils:now_sec(),
    Tag = emqx_bcast_utils:gen_guid(),
    ets:insert(Tab, #bcast_client_state{
        key = {PK, DN},
        product_key = PK,
        clientid = DN,
        pid = self(),
        claim = {Tag, Now},
        inflight = [],
        topics = [{<<"old/filter">>, 1}]
    }),
    NewTopics = [{<<"new/filter">>, 1}],
    %% Land the topics update between the worker's row read and its write:
    %% the interposer runs inside prepare_sends (after the lookup,
    %% before the commit) exactly where the race window lives.
    meck:new(emqx_bcast, [passthrough, no_link]),
    meck:expect(emqx_bcast, lookup_device, fun(Key) ->
        [R] = ets:lookup(Tab, {PK, DN}),
        ets:insert(Tab, R#bcast_client_state{topics = NewTopics}),
        meck:passthrough([Key])
    end),
    ClaimMap = #{
        delivery_id => DeliveryId,
        msg_id => MsgGuid,
        product_key => PK,
        topic_template => <<"tpl/lu">>,
        claim_tag => Tag,
        sub_qos => 0,
        attempt => 1
    },
    try
        ok = emqx_bcast_pull_shard:do_commit_deliveries(
            Shard, [{DN, {ok, [ClaimMap]}, {DN, Tag, PK}}]
        )
    after
        meck:unload(emqx_bcast)
    end,
    [Row] = ets:lookup(Tab, {PK, DN}),
    ?assertEqual(NewTopics, Row#bcast_client_state.topics),
    ?assertEqual(undefined, Row#bcast_client_state.claim),
    cleanup_row(PK, DN).

-doc "A shard that requests restage acknowledgement gets an explicit marker in\n"
"the no_more result. The marker lets the pull side distinguish a new core\n"
"that processed restage from an older core that ignored it.".
t_claim_restage_capability_is_explicit(_Config) ->
    PK = <<"PRESTAGECAP">>,
    [DN] = same_shard_dns(PK, 7, 1),
    ?assert(
        wait_until(
            fun() ->
                shard_active(emqx_bcast_index_owner:shard_of({PK, DN}))
            end,
            200
        )
    ),
    ?assertMatch(
        [{DN, {no_more, 0, restage_acked}}],
        emqx_bcast_storage:claim_want_next_batch([
            #{
                clientid => DN,
                product_key => PK,
                topics => [{<<"tpl">>, 1}],
                claim_tag => 616161,
                residual => true,
                restage => true,
                restage_ack => true
            }
        ])
    ).

%%--------------------------------------------------------------------
%% Utils tests
%%--------------------------------------------------------------------

-doc "expand_topic substitutes productKey and deviceName placeholders.".
t_topic_expansion(_Config) ->
    Result = emqx_bcast_utils:expand_topic(
        <<"/${productKey}/${deviceName}/user/get">>,
        <<"P1">>,
        <<"D1">>
    ),
    ?assertEqual(<<"/P1/D1/user/get">>, Result).

-doc "sha256 returns a 32-byte digest.".
t_sha256(_Config) ->
    Hash = emqx_bcast_utils:sha256(<<"test">>),
    ?assertEqual(32, byte_size(Hash)).

-doc "decode_base64 handles valid input and rejects invalid encoding.".
t_base64_decode(_Config) ->
    ?assertEqual({ok, <<"hello">>}, emqx_bcast_utils:decode_base64(<<"aGVsbG8=">>)),
    ?assertEqual({error, invalid_base64}, emqx_bcast_utils:decode_base64(<<"!!!">>)).

%%--------------------------------------------------------------------
%% Topic matching tests
%%--------------------------------------------------------------------

-doc "exact topic filters match the concrete topic.".
t_topic_match_exact(_Config) ->
    ?assert(emqx_topic:match(<<"/P1/D1/user/get">>, <<"/P1/D1/user/get">>)).

-doc "plus wildcards match a single topic level.".
t_topic_match_plus(_Config) ->
    ?assert(emqx_topic:match(<<"/P1/D1/user/get">>, <<"/P1/+/user/get">>)).

-doc "hash wildcards match any number of trailing levels.".
t_topic_match_hash(_Config) ->
    ?assert(emqx_topic:match(<<"/P1/D1/user/get">>, <<"/P1/#">>)).

-doc "unrelated filters do not match the topic.".
t_topic_match_no_match(_Config) ->
    ?assertNot(emqx_topic:match(<<"/P1/D1/user/get">>, <<"/P2/+/user/get">>)).

%% Subscription matching is covered by the e2e suite against real EMQX
%% subscription state; the plugin no longer maintains a subscription mirror.

-doc "message.acked removes the delivery; duplicate acks are idempotent.".
t_message_acked_hook(_Config) ->
    PK = <<"PC">>,
    DN = <<"DC1">>,
    {ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    Payload = <<"message acked test">>,
    Hash = crypto:hash(sha256, Payload),
    emqx_bcast_storage:create_message(ApiMsgId, MsgGuid, Hash, Payload),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = emqx_bcast_storage:create_delivery(DeliveryId, MsgGuid, PK, <<"tpl">>, [DN], 1),
    Msg = emqx_message:make(
        DeliveryId,
        DN,
        0,
        <<"/PC/DC1/user/get">>,
        Payload,
        #{},
        #{?BCAST_DELIVERY_ID => DeliveryId, ?BCAST_PRODUCT_KEY => PK}
    ),
    ok = emqx_bcast:on_message_acked(#{clientid => DN}, Msg),
    %% delivery record removed after the target ack count is reached
    ?assert(wait_until(fun() -> mnesia:dirty_read(bcast_msg, DeliveryId) =:= [] end, 100)),
    %% duplicate ack is idempotent and does not crash: the ack path is a cast
    %% into the client's emqx_bcast_ack_shard, so sys:get_state guarantees it was processed
    ok = emqx_bcast:on_message_acked(#{clientid => DN}, Msg),
    _ = sys:get_state(
        emqx_bcast_ack_shard:shard_name(emqx_bcast_ack_shard:shard_of(PK, DN))
    ),
    ?assertEqual([], mnesia:dirty_read(bcast_msg, DeliveryId)),
    %% messages without plugin headers pass through untouched
    Plain = emqx_message:make(DN, 0, <<"/t">>, <<"p">>),
    ok = emqx_bcast:on_message_acked(#{clientid => DN}, Plain).

-doc "concurrent identical RegisterMessage calls yield one MessageId.".
t_register_message_concurrent_dedup(_Config) ->
    Content = base64:encode(crypto:strong_rand_bytes(16)),
    Body = #{
        <<"Action">> => <<"RegisterMessage">>,
        <<"MessageContent">> => Content
    },
    Parent = self(),
    N = 20,
    Pids = [
        spawn(fun() ->
            Res = emqx_bcast_api:handle(post, [<<"pub">>], #{body => Body}),
            Parent ! {reg_result, self(), Res}
        end)
     || _ <- lists:seq(1, N)
    ],
    Results = [
        receive
            {reg_result, P, R} -> R
        end
     || P <- Pids
    ],
    ?assertEqual(N, length(Results)),
    lists:foreach(fun(R) -> ?assertMatch({ok, 200, _, _}, R) end, Results),
    Ids = lists:usort([maps:get(<<"MessageId">>, Resp) || {ok, 200, _, Resp} <- Results]),
    ?assertEqual(1, length(Ids)).

-doc "re-registering content refreshes the message TTL.".
t_register_message_ttl_refresh(_Config) ->
    {ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    Payload = crypto:strong_rand_bytes(16),
    Hash = crypto:hash(sha256, Payload),
    emqx_bcast_storage:create_message(ApiMsgId, MsgGuid, Hash, Payload),
    TTL = emqx_bcast_utils:ttl(),
    Now = emqx_bcast_utils:now_sec(),
    %% backdate expiry so a refresh is observable
    {atomic, ok} = mnesia:transaction(fun() ->
        [M] = mnesia:wread({bcast_message, MsgGuid}),
        mnesia:write(M#bcast_message{expires_at = Now - 100})
    end),
    [#bcast_message{expires_at = OldExpiry}] = mnesia:dirty_read(bcast_message, MsgGuid),
    ?assertEqual(Now - 100, OldExpiry),
    Body = #{
        <<"Action">> => <<"RegisterMessage">>,
        <<"MessageContent">> => base64:encode(Payload)
    },
    {ok, 200, _, _} = emqx_bcast_api:handle(post, [<<"pub">>], #{body => Body}),
    [#bcast_message{expires_at = NewExpiry}] = mnesia:dirty_read(bcast_message, MsgGuid),
    ?assert(NewExpiry >= Now + TTL - 5).

%% Subscription-gated delivery behaviour is covered by the e2e suite with
%% real EMQX subscriptions; the plugin no longer maintains a mirror table
%% that unit tests could seed.

%% Poll until a prometheus counter reaches the expected value (async delivery
%% happens on pool workers, so metrics lag the API response).
wait_metric(Name, Expected) ->
    wait_until(fun() -> metric(Name) =:= Expected end, 100).

wait_until(_F, 0) ->
    false;
wait_until(F, N) ->
    case F() of
        true ->
            true;
        false ->
            timer:sleep(50),
            wait_until(F, N - 1)
    end.

wait_until_soon(F, N) ->
    case F() of
        true ->
            true;
        false when N > 0 ->
            timer:sleep(2),
            wait_until_soon(F, N - 1);
        false ->
            false
    end.

flush_mailbox() ->
    receive
        #deliver{} -> flush_mailbox()
    after 0 -> ok
    end.

%%--------------------------------------------------------------------
%% Async delivery pool tests
%%--------------------------------------------------------------------

-doc "BatchPub by MessageId refreshes the message TTL asynchronously.".
t_async_ttl_refresh(_Config) ->
    {ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    Payload = crypto:strong_rand_bytes(16),
    Hash = crypto:hash(sha256, Payload),
    emqx_bcast_storage:create_message(ApiMsgId, MsgGuid, Hash, Payload),
    TTL = emqx_bcast_utils:ttl(),
    Now = emqx_bcast_utils:now_sec(),
    {atomic, ok} = mnesia:transaction(fun() ->
        [M] = mnesia:wread({bcast_message, MsgGuid}),
        mnesia:write(M#bcast_message{expires_at = Now - 100})
    end),
    Body = #{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"P1">>,
        <<"DeviceName">> => [<<"OFF1">>],
        <<"MessageId">> => ApiMsgId,
        <<"Qos">> => 1
    },
    {ok, 200, _, _} = emqx_bcast_api:handle(post, [<<"pub">>], #{body => Body}),
    %% TTL refresh is a fire-and-forget pool task; wait for it to land
    ?assert(
        wait_until(
            fun() ->
                [#bcast_message{expires_at = E}] = mnesia:dirty_read(bcast_message, MsgGuid),
                E >= Now + TTL - 5
            end,
            100
        )
    ).

%% QoS0 product-wide broadcast delivery is covered by the e2e suite with
%% real subscribed clients.

-doc "index add/remove are idempotent for repeated calls.".
t_index_add_remove_idempotent(_Config) ->
    PK = <<"PI">>,
    DNs = [<<"D1">>, <<"D2">>],
    Did = emqx_bcast_utils:gen_guid(),
    ok = emqx_bcast_storage:add_index_entries(PK, DNs, Did),
    ok = emqx_bcast_storage:add_index_entries(PK, DNs, Did),
    {ok, Ids} = emqx_bcast_storage:get_device_deliveries({PK, <<"D1">>}),
    ?assertEqual([Did], Ids),
    ok = emqx_bcast_storage:remove_index_entries(PK, DNs, Did),
    ok = emqx_bcast_storage:remove_index_entries(PK, DNs, Did),
    {ok, []} = emqx_bcast_storage:get_device_deliveries({PK, <<"D1">>}).

-doc "pull pool buffer tables exist after pool start.".
t_pull_shard_buffers_initialized(_Config) ->
    %% One per-client state table per pull shard partition, created at
    %% shard init (the former unacked/stage/claim-inflight tables are
    %% merged into bcast_client_state).
    ?assertNotEqual(undefined, ets:info(emqx_bcast_pull_shard:tab(0, bcast_client_state))).

-doc "missing Action returns 400 MissingAction.".
t_api_missing_action(_Config) ->
    Body = #{<<"ProductKey">> => <<"P1">>},
    Request = #{body => Body},
    {error, 400, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
    ?assertEqual(false, maps:get(<<"Success">>, Resp)),
    ?assertEqual(<<"MissingAction">>, maps:get(<<"Code">>, Resp)).

-doc "unknown Action returns 400 UnknownAction.".
t_api_unknown_action(_Config) ->
    Body = #{<<"Action">> => <<"BadAction">>},
    Request = #{body => Body},
    {error, 400, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
    ?assertEqual(<<"UnknownAction">>, maps:get(<<"Code">>, Resp)).

-doc "unknown API path returns not_found.".
t_api_not_found(_Config) ->
    {error, not_found} = emqx_bcast_api:handle(get, [<<"pub">>], #{}).

%%--------------------------------------------------------------------
%% RegisterMessage API tests
%%--------------------------------------------------------------------

-doc "RegisterMessage creates a message and returns its MessageId.".
t_register_message_create(_Config) ->
    Body = #{
        <<"Action">> => <<"RegisterMessage">>,
        <<"MessageContent">> => <<"aGVsbG8=">>
    },
    Request = #{body => Body},
    {ok, 200, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
    ?assert(maps:get(<<"Success">>, Resp)),
    ?assert(is_binary(maps:get(<<"MessageId">>, Resp))),
    ?assert(is_binary(maps:get(<<"RequestId">>, Resp))).

-doc "identical content returns the same MessageId.".
t_register_message_dedup(_Config) ->
    Body = #{
        <<"Action">> => <<"RegisterMessage">>,
        <<"MessageContent">> => <<"aGVsbG8=">>
    },
    Request = #{body => Body},
    {ok, _, _, Resp1} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
    {ok, _, _, Resp2} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
    ?assertEqual(maps:get(<<"MessageId">>, Resp1), maps:get(<<"MessageId">>, Resp2)).

-doc "refreshing an unknown MessageId returns 400 MessageNotFound.".
t_register_message_refresh_not_found(_Config) ->
    Body = #{
        <<"Action">> => <<"RegisterMessage">>,
        %% Well-formed but unknown: the shape has to be a UUID for this case,
        %% otherwise it is an input error (see the case below).
        <<"MessageId">> => <<"550e8400-e29b-41d4-a716-446655440000">>
    },
    Request = #{body => Body},
    {ok, 400, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
    ?assertEqual(<<"MessageNotFound">>, maps:get(<<"Code">>, Resp)).

-doc "A MessageId that is not a UUID cannot name a stored message, so it is\n"
"rejected as input (400 InvalidMessageId) instead of being reported as an\n"
"unknown one, which the caller cannot act on.".
t_register_message_invalid_message_id(_Config) ->
    Body = #{
        <<"Action">> => <<"RegisterMessage">>,
        <<"MessageId">> => <<"nonexistent-uuid">>
    },
    {ok, 400, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], #{body => Body}),
    ?assertEqual(<<"InvalidMessageId">>, maps:get(<<"Code">>, Resp)).

-doc "MessageContent and MessageId together return 400.".
t_register_message_mutual_exclusion(_Config) ->
    Body = #{
        <<"Action">> => <<"RegisterMessage">>,
        <<"MessageContent">> => <<"aGVsbG8=">>,
        <<"MessageId">> => <<"some-id">>
    },
    Request = #{body => Body},
    {ok, 400, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
    ?assertEqual(<<"MessageIdContentConflict">>, maps:get(<<"Code">>, Resp)).

-doc "invalid Base64 returns 400 InvalidBase64.".
t_register_message_invalid_base64(_Config) ->
    Body = #{
        <<"Action">> => <<"RegisterMessage">>,
        <<"MessageContent">> => <<"!!!">>
    },
    Request = #{body => Body},
    {ok, 400, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
    ?assertEqual(<<"InvalidBase64">>, maps:get(<<"Code">>, Resp)).

-doc "payloads over max_message_size_batch return 400 MessageTooLarge.".
t_register_message_too_large(_Config) ->
    Cfg = persistent_term:get({?APP, config}),
    MaxSize = maps:get(max_message_size_batch, Cfg, 10240),
    Payload = crypto:strong_rand_bytes(MaxSize + 1),
    Body = #{
        <<"Action">> => <<"RegisterMessage">>,
        <<"MessageContent">> => base64:encode(Payload)
    },
    Request = #{body => Body},
    {ok, 400, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
    ?assertEqual(<<"MessageTooLarge">>, maps:get(<<"Code">>, Resp)).

-doc "RegisterMessage with no content or id returns 400.".
t_register_message_empty(_Config) ->
    Body = #{<<"Action">> => <<"RegisterMessage">>},
    Request = #{body => Body},
    {ok, 400, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
    ?assertEqual(<<"MessageIdContentConflict">>, maps:get(<<"Code">>, Resp)).

%%--------------------------------------------------------------------
%% BatchPub API tests
%%--------------------------------------------------------------------

-doc "QoS=0 inline BatchPub is accepted.".
t_batch_pub_qos0_inline(_Config) ->
    Body = #{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"P1">>,
        <<"DeviceName">> => [<<"D1">>, <<"D2">>],
        <<"MessageContent">> => <<"aGVsbG8=">>,
        <<"Qos">> => 0,
        <<"MessageExpiryInterval">> => 1
    },
    Request = #{body => Body},
    {ok, 200, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
    ?assert(maps:get(<<"Success">>, Resp)),
    ?assertEqual(3, map_size(Resp)),
    ?assertEqual(0, emqx_bcast_index_owner:pending_count()),
    ?assertEqual([], mnesia:dirty_all_keys(bcast_msg)),
    ?assert(is_binary(maps:get(<<"MessageId">>, Resp))).

-doc "QoS=1 inline BatchPub is accepted.".
t_batch_pub_qos1_inline(_Config) ->
    Body = #{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"P1">>,
        <<"DeviceName">> => [<<"D1">>],
        <<"MessageContent">> => <<"aGVsbG8=">>,
        <<"Qos">> => 1
    },
    Request = #{body => Body},
    {ok, 200, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
    ?assert(maps:get(<<"Success">>, Resp)).

-doc "Reject invalid expiry intervals before admitting a QoS 1 batch.".
t_batch_pub_expiry_validation(_Config) ->
    try
        ok = emqx_bcast_config:update(#{<<"msg_ttl">> => <<"60s">>}),
        lists:foreach(
            fun(Interval) ->
                ?assertMatch(
                    {ok, 400, _, #{<<"Code">> := <<"InvalidMessageExpiryInterval">>}},
                    expiry_pub(1, <<"invalid">>, #{<<"MessageExpiryInterval">> => Interval})
                )
            end,
            [0, -1, 61, 60.0, <<"60">>, null, false, 1 bsl 100]
        ),
        ?assertEqual(0, emqx_bcast_index_owner:pending_count())
    after
        init_test_config()
    end.

-doc "QoS 1 accepts an interval equal to the configured message TTL.".
t_batch_pub_expiry_max(_Config) ->
    TTL = emqx_bcast_utils:ttl(),
    {ok, 200, _, Resp} = expiry_pub(1, <<"limit">>, #{<<"MessageExpiryInterval">> => TTL}),
    ?assertMatch(#{<<"MessageExpiryInterval">> := TTL, <<"ExpiresAt">> := _}, Resp).

-doc "QoS 0 rejects an invalid expiry interval.".
t_batch_pub_expiry_qos0_validation(_Config) ->
    ?assertMatch(
        {ok, 400, _, #{<<"Code">> := <<"InvalidMessageExpiryInterval">>}},
        expiry_pub(0, <<"online">>, #{<<"MessageExpiryInterval">> => 0})
    ).

-doc "Time spent waiting for quota admission does not consume the batch lifetime.".
t_batch_pub_expiry_after_admit(_Config) ->
    Caller = self(),
    Now = emqx_bcast_utils:now_sec(),
    %% Advance the request clock at admission without delaying the owner.
    emqx_common_test_helpers:with_mock(
        emqx_bcast_utils,
        now_sec,
        fun
            () when self() =:= Caller ->
                case emqx_bcast_intake:charged_ids() of
                    [] -> Now - 2;
                    _ -> Now
                end;
            () ->
                meck:passthrough([])
        end,
        fun() ->
            {ok, 200, _, Resp} = expiry_pub(1, <<"admit">>, #{<<"MessageExpiryInterval">> => 1}),
            ?assertEqual(Now + 1, maps:get(<<"ExpiresAt">>, Resp))
        end
    ).

-doc "Omitting the interval uses the effective TTL captured before the payload is decoded.".
t_batch_pub_expiry_default(_Config) ->
    ok = meck:new(emqx_bcast_utils, [passthrough, no_link]),
    try
        ok = emqx_bcast_config:update(#{<<"msg_ttl">> => <<"0s">>}),
        ok = meck:expect(emqx_bcast_utils, decode_base64, fun(Content) ->
            ok = emqx_bcast_config:update(#{<<"msg_ttl">> => <<"60s">>}),
            meck:passthrough([Content])
        end),
        {ok, 200, _, Resp} = expiry_pub(1, <<"default">>, #{}),
        ?assertEqual(3, map_size(Resp)),
        #bcast_msg{created_at = Created, expires_at = Expires} = expiry_delivery(<<"default">>),
        ?assertEqual(15 * 86400, Expires - Created)
    after
        meck:unload(emqx_bcast_utils),
        init_test_config()
    end.

-doc "Reusing a MessageId gives each batch its own deadline and retains the shared payload.".
t_batch_pub_expiry_reuse(_Config) ->
    {ok, 200, _, Resp} = expiry_pub(1, <<"first">>, #{<<"MessageExpiryInterval">> => 120}),
    #{<<"MessageId">> := Id, <<"MessageExpiryInterval">> := 120, <<"ExpiresAt">> := End} = Resp,
    First = #bcast_msg{msg_id = Guid, created_at = Start} = expiry_delivery(<<"first">>),
    ?assertEqual(Start + 120, End),
    ?assertEqual(End, First#bcast_msg.expires_at),
    {ok, 200, _, Reused} = expiry_pub(1, <<"second">>, #{
        <<"MessageId">> => Id, <<"MessageExpiryInterval">> => 1
    }),
    #{<<"MessageId">> := Id, <<"MessageExpiryInterval">> := 1, <<"ExpiresAt">> := Short} = Reused,
    #bcast_msg{msg_id = Guid, created_at = Later, expires_at = Short} = expiry_delivery(
        <<"second">>
    ),
    ?assertEqual(Later + 1, Short),
    ?assertEqual(First, expiry_delivery(<<"first">>)),
    ?assertMatch({ok, #bcast_message{expires_at = End}}, emqx_bcast_storage:lookup_message(Guid)).

-doc "A matching subscription at the deadline is too late.".
t_batch_pub_subscription_expiry(_Config) ->
    DN = <<"sub_time">>,
    End = emqx_bcast_utils:now_sec() - 2,
    expiry_fixture(DN, End),
    ?assertEqual({no_more, 0}, expiry_claim(DN, [{<<"tpl">>, 1, End}, {<<"other">>, 1, End - 1}])).

-doc "A late exact match cannot raise the QoS of a timely wildcard subscription.".
t_batch_pub_expiry_wildcard_qos(_Config) ->
    DN = <<"wildcard_qos">>,
    End = emqx_bcast_utils:now_sec() - 2,
    #bcast_msg{delivery_id = Did} = expiry_fixture(DN, End),
    ?assertMatch(
        {ok, [#{delivery_id := Did, sub_qos := 0}]},
        expiry_claim(DN, [{<<"tpl">>, 1, End + 1}, {<<"#">>, 0, End - 1}])
    ).

-doc "The highest timely QoS and its subscription identifier win in either filter order.".
t_batch_pub_highest_timely_qos(_Config) ->
    End = emqx_bcast_utils:now_sec() - 1,
    Low = {<<"tpl">>, 0, End - 1},
    High = {<<"#">>, 1, End - 1, 7},
    Late = {<<"+">>, 2, End, 8},
    lists:foreach(
        fun({DN, Topics}) ->
            #bcast_msg{delivery_id = Did} = expiry_fixture(DN, End),
            ?assertMatch(
                {ok, [#{delivery_id := Did, sub_qos := 1, sub_id := 7}]}, expiry_claim(DN, Topics)
            )
        end,
        [{<<"low_first">>, [Low, High, Late]}, {<<"high_first">>, [Late, High, Low]}]
    ).

-doc "Cleanup retains the batch and payload during grace, then charges expiry once.".
t_batch_pub_cleanup_grace(_Config) ->
    DN = <<"grace">>,
    End = emqx_bcast_utils:now_sec() - 1,
    #bcast_msg{delivery_id = Did, msg_id = Id} = D = expiry_fixture(DN, End),
    expire_payload(Id, End),
    meck:new(emqx_bcast_utils, [passthrough, no_link]),
    try
        cleanup_at(End + 1),
        ?assertEqual([D], mnesia:dirty_read(bcast_msg, Did)),
        cleanup_at(End + 60),
        ?assertEqual([D], mnesia:dirty_read(bcast_msg, Did)),
        ?assertMatch([_], mnesia:dirty_read(bcast_message, Id)),
        ?assertEqual(1, emqx_bcast_index_owner:pending_count()),
        cleanup_at(End + 61)
    after
        meck:unload(emqx_bcast_utils)
    end,
    ?assertEqual([], mnesia:dirty_read(bcast_msg, Did)),
    ?assertEqual([], mnesia:dirty_read(bcast_message, Id)),
    ?assertEqual(0, emqx_bcast_index_owner:pending_count()),
    ?assertEqual(1, metric(<<"batch_pub_qos1_ttl_expired">>)).

cleanup_at(Time) ->
    meck:expect(emqx_bcast_utils, now_sec, fun() -> Time end),
    ok = emqx_bcast_storage:cleanup_expired().

expire_payload(Id, End) ->
    [M] = mnesia:dirty_read(bcast_message, Id),
    ok = mnesia:dirty_write(M#bcast_message{expires_at = End}).

-doc "Cleanup counts every expired delivery when a shared payload spans two sweeps.".
t_batch_pub_expiry_reuse_cleanup_budget(_Config) ->
    PK = <<"P1">>,
    Shard = 7,
    %% One more delivery than the sweep can remove. Each is its device's FIFO head.
    [First | Rest] = Devices = same_shard_dns(PK, Shard, ?CLEANUP_BUDGET + 1),
    with_cleanup_paused(fun() ->
        End = emqx_bcast_utils:now_sec() - 61,
        #bcast_msg{msg_id = Id} = Row = expiry_fixture(First, End),
        expire_payload(Id, End),
        Entries = lists:map(
            fun(DN) ->
                Did = emqx_bcast_utils:gen_guid(),
                ok = mnesia:dirty_write(Row#bcast_msg{delivery_id = Did, device_names = [DN]}),
                {PK, DN, Did}
            end,
            Rest
        ),
        ok = emqx_bcast_index_owner:append_batch(Entries),
        backdate_shard_entries(Shard),
        ok = emqx_bcast_storage:cleanup_expired(),
        ?assertEqual(1, mnesia:table_info(bcast_msg, size)),
        ok = emqx_bcast_storage:cleanup_expired(),
        ?assertEqual(length(Devices), metric(<<"batch_pub_qos1_ttl_expired">>)),
        ?assertEqual(0, emqx_bcast_index_owner:pending_count())
    end).

%% Make the remaining FIFO head old enough for the orphan scan.
backdate_shard_entries(Shard) ->
    Age = fun(_, {_Ts, Attempts}) -> {0, Attempts} end,
    _ = sys:replace_state(index_shard_name(Shard), fun(State = #{entries := Entries}) ->
        State#{entries := maps:map(Age, Entries)}
    end),
    ok.

-doc "One cleanup sweep waits only once for a stalled shard across expiry chunks.".
t_batch_pub_cleanup_shard_timeout(_Config) ->
    DN = <<"slow_index">>,
    with_cleanup_paused(fun() ->
        Row = expiry_fixture(DN, emqx_bcast_utils:now_sec() - 61),
        _ = append_copies(DN, Row, 200),
        assert_single_cleanup_wait(index_shard_pid(<<"P1">>, DN)),
        ok = emqx_bcast_storage:cleanup_expired(),
        ?assertEqual(0, mnesia:table_info(bcast_msg, size)),
        ?assertEqual(0, emqx_bcast_index_owner:pending_count()),
        ?assertEqual(201, metric(<<"batch_pub_qos1_ttl_expired">>))
    end).

assert_single_cleanup_wait(Owner) ->
    ok = sys:suspend(Owner),
    {Pid, Ref} = spawn_monitor(fun() -> ok = emqx_bcast_index_owner:cleanup_expired() end),
    try
        ?assert(
            wait_until(fun() -> not is_process_alive(Pid) orelse cleanup_calls(Owner) > 1 end, 200)
        ),
        ?assertEqual(1, cleanup_calls(Owner))
    after
        ok = sys:resume(Owner),
        receive
            {'DOWN', Ref, process, Pid, normal} -> ok;
            {'DOWN', Ref, process, Pid, Reason} -> ct:fail({cleanup_failed, Reason})
        after 10000 -> ct:fail(cleanup_stuck)
        end
    end.

cleanup_calls(Owner) ->
    {messages, Messages} = process_info(Owner, messages),
    length([
        ok
     || {'$gen_call', _, Request} <- Messages,
        is_tuple(Request),
        lists:member(element(1, Request), [expire_batch, remove_batch, cleanup_local])
    ]).

with_cleanup_paused(Fun) ->
    ok = sys:suspend(emqx_bcast_cleanup),
    try
        Fun()
    after
        ok = sys:resume(emqx_bcast_cleanup)
    end.

-doc "An eligible pull past the grace deadline reports a timeout and stops retrying.".
t_batch_pub_expiry_timeout(_Config) ->
    DN = <<"timeout">>,
    End = emqx_bcast_utils:now_sec() - 61,
    with_cleanup_paused(fun() ->
        #bcast_msg{delivery_id = Did} = expiry_fixture(DN, End),
        assert_pull_timeout(DN, Did, End, fun() ->
            ?assertEqual({no_more, 0}, expiry_claim(DN, [{<<"tpl">>, 1, End - 1}]))
        end)
    end).

assert_pull_timeout(DN, Did, End, Fun) ->
    Events = emqx_cth_log_capture:capture_events(error, Fun),
    Reports = [
        Report
     || #{level := error, msg := {report, #{msg := "bcast_expired_pull_timeout"} = Report}} <-
            Events
    ],
    ?assertMatch([#{clientid := DN, delivery_id := Did, expires_at := End}], Reports).

-doc "A pull started during grace can still send at exactly ExpiresAt + 60.".
t_batch_pub_grace_boundary(_Config) ->
    PK = <<"P1">>,
    DN = <<"grace_boundary">>,
    End = emqx_bcast_utils:now_sec() - 1,
    #bcast_msg{delivery_id = Did} = expiry_fixture(DN, End),
    {ok, [Claim]} = expiry_claim(DN, [{<<"tpl">>, 1, End - 1}]),
    meck:new(emqx_bcast_utils, [passthrough, no_link]),
    try
        meck:expect(emqx_bcast_utils, now_sec, fun() -> End + 60 end),
        with_online_device(PK, DN, fun(Shard) ->
            commit_test_claim(PK, DN, Shard, Claim),
            assert_delivery(Did)
        end)
    after
        meck:unload(emqx_bcast_utils)
    end.

-doc "A delayed claim cannot send a shared payload after the batch grace period.".
t_batch_pub_expiry_delayed_result(_Config) ->
    PK = <<"P1">>,
    DN = <<"delayed_result">>,
    Did = emqx_bcast_utils:gen_guid(),
    End = emqx_bcast_utils:now_sec() - 61,
    Claim = #{
        delivery_id => Did,
        msg_id => make_msg(<<"shared payload">>),
        topic_template => <<"tpl">>,
        expires_at => End
    },
    with_online_device(PK, DN, fun(Shard) ->
        assert_pull_timeout(DN, Did, End, fun() -> commit_test_claim(PK, DN, Shard, Claim) end),
        ?assertMatch(#bcast_client_state{inflight = []}, row_lookup(PK, DN))
    end).

commit_test_claim(PK, DN, Shard, Claim) ->
    Tag = 123,
    seed_claim_row(PK, DN, Tag, erlang:system_time(millisecond), Shard),
    ok = emqx_bcast_pull_shard:do_commit_deliveries(Shard, [{DN, {ok, [Claim]}, {DN, Tag, PK}}]).

assert_delivery(Did) ->
    receive
        #deliver{message = #message{id = Id}} -> ?assertEqual(Did, Id)
    after 2000 -> ct:fail({missing_delivery, Did})
    end.

-doc "An empty scan saves progress past lazily removed entries even with an expired head.".
t_batch_pub_expiry_scan_budget(_Config) ->
    DN = <<"budget">>,
    End = emqx_bcast_utils:now_sec() - 1,
    expiry_fixture(DN, End),
    append_removed(DN, ?CLAIM_SCAN_BUDGET),
    #bcast_msg{delivery_id = Live} = expiry_fixture(DN, End + 100),
    Topics = [{<<"tpl">>, 1}],
    ?assertMatch({no_more, N} when N > 0, expiry_claim(DN, Topics)),
    ?assertMatch({ok, [#{delivery_id := Live}]}, expiry_claim(DN, Topics)).

-doc "Hitting the scan budget before a subscription arrives keeps the original FIFO head.".
t_batch_pub_expiry_scan_fifo(_Config) ->
    DN = <<"budget_fifo">>,
    Now = emqx_bcast_utils:now_sec(),
    #bcast_msg{delivery_id = First} = expiry_fixture(DN, Now + 120),
    append_removed(DN, ?CLAIM_SCAN_BUDGET - 1),
    #bcast_msg{delivery_id = Last} = expiry_fixture(DN, Now + 120),
    ?assertEqual({no_more, 2}, expiry_claim(DN, [])),
    ?assertEqual([First, Last], indexed_deliveries(<<"P1">>, DN)),
    ?assertMatch({ok, [#{delivery_id := First}]}, expiry_claim(DN, [{<<"tpl">>, 1, Now}])).

-doc "An over-quota backlog can progress past a full scan of unmatched live entries.".
t_batch_pub_expiry_scan_overflow(_Config) ->
    DN = <<"scan_overflow">>,
    Now = emqx_bcast_utils:now_sec(),
    First = expiry_fixture(DN, Now + 120),
    _ = append_copies(DN, First, ?CLAIM_SCAN_BUDGET - 1),
    Last = expiry_fixture(DN, Now + 120),
    ok = mnesia:dirty_write(Last#bcast_msg{topic_template = <<"other">>}),
    Topics = [{<<"other">>, 1, Now}],
    Before = indexed_deliveries(<<"P1">>, DN),
    ?assertMatch({no_more, N} when N > 0, expiry_claim(DN, Topics)),
    ?assertEqual(Before, indexed_deliveries(<<"P1">>, DN)),
    {ok, [#{delivery_id := Got}]} = expiry_claim(DN, Topics),
    ?assertEqual(Last#bcast_msg.delivery_id, Got).

-doc "A row that becomes visible between scans retains its FIFO position.".
t_batch_pub_scan_replication_lag(_Config) ->
    check_missing_head(<<"scan_lag">>, ?CLAIM_SCAN_BUDGET).

-doc "A second matching delivery must wait for the first delivery to replicate.".
t_batch_pub_fifo_missing_head(_Config) ->
    check_missing_head(<<"lag_pair">>, 0).

check_missing_head(DN, Unmatched) ->
    End = emqx_bcast_utils:now_sec() + 120,
    #bcast_msg{delivery_id = Did} = First = expiry_fixture(DN, End),
    _ = append_copies(DN, First#bcast_msg{topic_template = <<"other">>}, Unmatched),
    _ = append_copies(DN, First, 1),
    Topics = [{<<"tpl">>, 1}],
    ok = mnesia:dirty_delete(bcast_msg, Did),
    try
        ?assertMatch({no_more, N} when N > 0, expiry_claim(DN, Topics))
    after
        ok = mnesia:dirty_write(First)
    end,
    ?assertMatch({ok, [#{delivery_id := Did}]}, expiry_claim(DN, Topics)).

-doc "Draining a matching tail reads the unmatched FIFO prefix only once.".
t_batch_pub_scan_cost(_Config) ->
    DN = <<"scan_cost">>,
    PK = <<"P1">>,
    First = expiry_fixture(DN, emqx_bcast_utils:now_sec() + 120),
    Other = First#bcast_msg{topic_template = <<"other">>},
    ok = mnesia:dirty_write(Other),
    _ = append_copies(DN, Other, 49),
    Matches = append_copies(DN, First, 50),
    Pid = index_shard_pid(PK, DN),
    Parent = self(),
    Tracer = spawn(fun() -> claim_projection_tracer(Parent) end),
    try
        1 = erlang:trace(Pid, true, [call, {tracer, Tracer}]),
        1 = erlang:trace_pattern({ets, select, 2}, true, [local]),
        lists:foreach(
            fun(Did) ->
                {ok, [#{delivery_id := Did}]} = expiry_claim(DN, [{<<"tpl">>, 1}]),
                _ = emqx_bcast_index_owner:ack_batch([{PK, DN, Did}])
            end,
            Matches
        ),
        Ref = erlang:trace_delivered(Pid),
        receive
            {trace_delivered, Pid, Ref} -> ok
        after 3000 -> ct:fail(no_trace)
        end,
        Tracer ! {collect, self()},
        receive
            {projection_calls, Calls} ->
                ?assertEqual(100, length([ok || {select, [bcast_msg, _]} <- Calls]))
        after 3000 -> ct:fail(no_projections)
        end
    after
        erlang:trace(Pid, false, [call]),
        erlang:trace_pattern({ets, select, 2}, false, [local]),
        Tracer ! stop
    end.

append_copies(DN, Row, Count) ->
    Ids = [emqx_bcast_utils:gen_guid() || _ <- lists:seq(1, Count)],
    lists:foreach(fun(Id) -> mnesia:dirty_write(Row#bcast_msg{delivery_id = Id}) end, Ids),
    ok = emqx_bcast_index_owner:append_batch([{<<"P1">>, DN, Id} || Id <- Ids]),
    Ids.

append_removed(DN, Count) ->
    Removed = [{<<"P1">>, DN, emqx_bcast_utils:gen_guid()} || _ <- lists:seq(1, Count)],
    ok = emqx_bcast_index_owner:append_batch(Removed),
    Count = emqx_bcast_index_owner:remove_batch(Removed).

expiry_fixture(DN, End) ->
    Guid = make_msg(emqx_bcast_utils:gen_guid()),
    {ok, D} = create_tpl_delivery(emqx_bcast_utils:gen_guid(), Guid, <<"P1">>, [DN]),
    Row = D#bcast_msg{created_at = End - 120, expires_at = End},
    ok = mnesia:dirty_write(Row),
    Row.

expiry_claim(DN, Topics) ->
    expiry_claim(DN, Topics, undefined).

expiry_claim(DN, Topics, Tag) ->
    [{DN, Result}] = emqx_bcast_storage:claim_want_next_batch([
        #{
            residual => true,
            clientid => DN,
            product_key => <<"P1">>,
            topics => Topics,
            claim_tag => Tag
        }
    ]),
    Result.

-doc "A device can claim a later live batch while an expired batch still awaits cleanup.".
t_batch_pub_expiry_before_cleanup(_Config) ->
    PK = <<"P1">>,
    DN = <<"backlog">>,
    {ok, 200, _, #{<<"MessageId">> := Id}} = expiry_pub(1, DN, #{<<"MessageExpiryInterval">> => 1}),
    First = expiry_delivery(DN),
    ok = mnesia:dirty_write(First#bcast_msg{expires_at = emqx_bcast_utils:now_sec()}),
    {ok, 200, _, _} = expiry_pub(1, DN, #{<<"MessageId">> => Id}),
    ?assert(wait_until(fun() -> length(indexed_deliveries(PK, DN)) =:= 2 end, 100)),
    [_, Live] = indexed_deliveries(PK, DN),
    ?assertMatch({ok, [#{delivery_id := Live}]}, expiry_claim(DN, [{<<"tpl">>, 1}])),
    ok = mnesia:dirty_write(First#bcast_msg{expires_at = emqx_bcast_utils:now_sec() - 61}),
    ok = emqx_bcast_storage:cleanup_expired(),
    ?assertEqual(1, metric(<<"batch_pub_qos1_ttl_expired">>)),
    ?assertEqual(1, emqx_bcast_index_owner:pending_count()).

expiry_pub(Qos, DN, Fields) ->
    Content =
        case is_map_key(<<"MessageId">>, Fields) of
            true -> Fields;
            false -> Fields#{<<"MessageContent">> => <<"aGVsbG8=">>}
        end,
    Body = Content#{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"P1">>,
        <<"DeviceName">> => [DN],
        <<"Qos">> => Qos,
        <<"TopicTemplateName">> => <<"tpl">>
    },
    emqx_bcast_api:handle(post, [<<"pub">>], #{body => Body}).

expiry_delivery(DN) ->
    ?assert(wait_until(fun() -> indexed_deliveries(<<"P1">>, DN) =/= [] end, 100)),
    [Did] = indexed_deliveries(<<"P1">>, DN),
    [Delivery] = mnesia:dirty_read(bcast_msg, Did),
    Delivery.

-doc "BatchPub by MessageId reuses the stored payload and returns the id.".
t_batch_pub_messageid_reuse(_Config) ->
    {ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    Hash = crypto:hash(sha256, <<"reuse">>),
    emqx_bcast_storage:create_message(ApiMsgId, MsgGuid, Hash, <<"reuse">>),
    Body = #{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"P1">>,
        <<"DeviceName">> => [<<"D1">>],
        <<"MessageId">> => ApiMsgId,
        <<"Qos">> => 1
    },
    Request = #{body => Body},
    {ok, 200, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
    ?assert(maps:get(<<"Success">>, Resp)),
    ?assertEqual(ApiMsgId, maps:get(<<"MessageId">>, Resp)).

-doc "The MessageId BatchPub answers with for inline content must be the id the\n"
"message really gets. Both creation paths derive the API id from the content\n"
"hash, so a RegisterMessage that commits the same content first can no longer\n"
"leave the caller holding an id that resolves to nothing (404 on GET, 400\n"
"MessageNotFound when it is reused).".
t_inline_batch_pub_id_is_the_id_of_the_stored_message(_Config) ->
    Payload = <<"inline content keeps one identity">>,
    {ExpectedId, _} = emqx_bcast_id:generate_message_id_from_hash(
        emqx_bcast_utils:sha256(Payload)
    ),
    %% RegisterMessage landing first is the ordering that used to store the
    %% message under a second, random API id.
    {ok, 200, _, Registered} = emqx_bcast_api:handle(post, [<<"pub">>], #{
        body => #{
            <<"Action">> => <<"RegisterMessage">>,
            <<"MessageContent">> => base64:encode(Payload)
        }
    }),
    ?assertEqual(ExpectedId, maps:get(<<"MessageId">>, Registered)),
    {ok, 200, _, Published} = emqx_bcast_api:handle(post, [<<"pub">>], #{
        body => #{
            <<"Action">> => <<"BatchPub">>,
            <<"ProductKey">> => <<"PIDIDENT">>,
            <<"DeviceName">> => [<<"DPIDIDENT">>],
            <<"MessageContent">> => base64:encode(Payload),
            <<"Qos">> => 1
        }
    }),
    Id = maps:get(<<"MessageId">>, Published),
    ?assertEqual(ExpectedId, Id),
    %% The id the caller holds addresses the stored message, so GET and reuse
    %% both work after promotion commits.
    ?assertMatch({ok, _}, emqx_bcast_id:resolve_message_id(Id)).

-doc "BatchPub with an unknown MessageId returns 400 MessageNotFound.".
t_batch_pub_messageid_not_found(_Config) ->
    Body = #{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"P1">>,
        <<"DeviceName">> => [<<"D1">>],
        <<"MessageId">> => <<"no-such-id">>,
        <<"Qos">> => 0
    },
    Request = #{body => Body},
    {ok, 400, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
    ?assertEqual(<<"MessageNotFound">>, maps:get(<<"Code">>, Resp)).

-doc "TopicTemplateName overrides the delivery topic.".
t_batch_pub_topic_template_name(_Config) ->
    Body = #{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"PX">>,
        <<"DeviceName">> => [<<"D1">>],
        <<"MessageContent">> => <<"aGVsbG8=">>,
        <<"Qos">> => 0,
        <<"TopicTemplateName">> => <<"/custom/${deviceName}/topic">>
    },
    Request = #{body => Body},
    {ok, 200, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
    ?assert(maps:get(<<"Success">>, Resp)).

-doc "TopicShortName builds the delivery topic suffix.".
t_batch_pub_topic_short_name(_Config) ->
    Body = #{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"PX">>,
        <<"DeviceName">> => [<<"D1">>],
        <<"MessageContent">> => <<"aGVsbG8=">>,
        <<"Qos">> => 0,
        <<"TopicShortName">> => <<"custom">>
    },
    Request = #{body => Body},
    {ok, 200, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
    ?assert(maps:get(<<"Success">>, Resp)).

-doc "BatchPub without topic params uses the configured default topic.".
t_batch_pub_default_topic(_Config) ->
    Body = #{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"P1">>,
        <<"DeviceName">> => [<<"D1">>],
        <<"MessageContent">> => <<"aGVsbG8=">>,
        <<"Qos">> => 0
    },
    Request = #{body => Body},
    {ok, 200, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
    ?assert(maps:get(<<"Success">>, Resp)).

-doc "duplicate DeviceName entries return 400 DuplicateDeviceName.".
t_batch_pub_duplicate_devices(_Config) ->
    Body = #{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"P1">>,
        <<"DeviceName">> => [<<"D1">>, <<"D1">>],
        <<"MessageContent">> => <<"aGVsbG8=">>,
        <<"Qos">> => 0
    },
    Request = #{body => Body},
    {ok, 400, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
    ?assertEqual(<<"DuplicateDeviceName">>, maps:get(<<"Code">>, Resp)).

-doc "missing DeviceName returns 400 InvalidDeviceName.".
t_batch_pub_missing_devices(_Config) ->
    Body = #{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"P1">>,
        <<"MessageContent">> => <<"aGVsbG8=">>,
        <<"Qos">> => 0
    },
    Request = #{body => Body},
    {ok, 400, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
    ?assertEqual(<<"InvalidDeviceName">>, maps:get(<<"Code">>, Resp)).

-doc "MessageContent and MessageId together return 400.".
t_batch_pub_content_id_conflict(_Config) ->
    Body = #{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"P1">>,
        <<"DeviceName">> => [<<"D1">>],
        <<"MessageContent">> => <<"aGVsbG8=">>,
        <<"MessageId">> => <<"some-id">>,
        <<"Qos">> => 0
    },
    Request = #{body => Body},
    {ok, 400, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
    ?assertEqual(<<"MessageIdContentConflict">>, maps:get(<<"Code">>, Resp)).

-doc "BatchPub with neither content nor id returns 400.".
t_batch_pub_neither_content_nor_id(_Config) ->
    Body = #{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"P1">>,
        <<"DeviceName">> => [<<"D1">>],
        <<"Qos">> => 0
    },
    Request = #{body => Body},
    {ok, 400, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
    ?assertEqual(<<"MessageIdContentConflict">>, maps:get(<<"Code">>, Resp)).

-doc "BatchPub with an empty DeviceName list returns 400.".
t_batch_pub_empty_device_names(_Config) ->
    Body = #{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"P1">>,
        <<"DeviceName">> => [],
        <<"MessageContent">> => <<"aGVsbG8=">>,
        <<"Qos">> => 1
    },
    Request = #{body => Body},
    {ok, 400, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
    ?assertEqual(<<"InvalidDeviceName">>, maps:get(<<"Code">>, Resp)).

-doc "BatchPub rejects DeviceName entries with wildcard or separator characters.".
t_batch_pub_device_name_special_chars(_Config) ->
    lists:foreach(
        fun(DN) ->
            Body = #{
                <<"Action">> => <<"BatchPub">>,
                <<"ProductKey">> => <<"P1">>,
                <<"DeviceName">> => [DN],
                <<"MessageContent">> => <<"aGVsbG8=">>,
                <<"Qos">> => 0
            },
            Request = #{body => Body},
            {ok, 400, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
            ?assertEqual(<<"InvalidDeviceName">>, maps:get(<<"Code">>, Resp))
        end,
        [<<"D+1">>, <<"D#1">>, <<"D/1">>, <<"D$1">>]
    ).

-doc "BatchPub rejects a ProductKey with wildcard or separator characters.".
t_batch_pub_product_key_special_chars(_Config) ->
    Body = #{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"P+1">>,
        <<"DeviceName">> => [<<"D1">>],
        <<"MessageContent">> => <<"aGVsbG8=">>,
        <<"Qos">> => 0
    },
    Request = #{body => Body},
    {ok, 400, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
    ?assertEqual(<<"InvalidProductKey">>, maps:get(<<"Code">>, Resp)).

-doc "BatchPub rejects an invalid TopicShortName with 400 InvalidTopicTemplate.".
t_batch_pub_invalid_short_name(_Config) ->
    lists:foreach(
        fun(ShortName) ->
            Body = #{
                <<"Action">> => <<"BatchPub">>,
                <<"ProductKey">> => <<"P1">>,
                <<"DeviceName">> => [<<"D1">>],
                <<"MessageContent">> => <<"aGVsbG8=">>,
                <<"Qos">> => 0,
                <<"TopicShortName">> => ShortName
            },
            Request = #{body => Body},
            {ok, 400, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
            ?assertEqual(<<"InvalidTopicTemplate">>, maps:get(<<"Code">>, Resp))
        end,
        [<<"a/b">>, <<"a+b">>, <<"a#b">>, <<"a$b">>, <<"a${b}">>, 123]
    ).

-doc "BatchPub rejects a TopicTemplateName that is empty, carries wildcards or\n"
"carries unknown placeholders: an empty template is not 'use the configured\n"
"default' (that is an absent field) but an explicit empty MQTT topic, which\n"
"would be accepted and never deliverable.".
t_batch_pub_invalid_template_name(_Config) ->
    lists:foreach(
        fun(TemplateName) ->
            Body = #{
                <<"Action">> => <<"BatchPub">>,
                <<"ProductKey">> => <<"P1">>,
                <<"DeviceName">> => [<<"D1">>],
                <<"MessageContent">> => <<"aGVsbG8=">>,
                <<"Qos">> => 0,
                <<"TopicTemplateName">> => TemplateName
            },
            Request = #{body => Body},
            {ok, 400, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
            ?assertEqual(<<"InvalidTopicTemplate">>, maps:get(<<"Code">>, Resp))
        end,
        [<<>>, <<"/a/+/b">>, <<"/a/#/b">>, <<"/a/${unknown}/b">>, 123]
    ).

-doc "BatchPub accepts a TopicTemplateName with the supported ${productKey} and ${deviceName} placeholders.".
t_batch_pub_template_supported_placeholders(_Config) ->
    lists:foreach(
        fun(TemplateName) ->
            Body = #{
                <<"Action">> => <<"BatchPub">>,
                <<"ProductKey">> => <<"P1">>,
                <<"DeviceName">> => [<<"D1">>],
                <<"MessageContent">> => <<"aGVsbG8=">>,
                <<"Qos">> => 0,
                <<"TopicTemplateName">> => TemplateName
            },
            Request = #{body => Body},
            {ok, 200, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
            ?assert(maps:get(<<"Success">>, Resp))
        end,
        [
            <<"/${productKey}/${deviceName}/user/get">>,
            <<"/sys/${productKey}/thing/service">>,
            <<"/${deviceName}/user/update">>
        ]
    ).

-doc "BatchPub with a non-binary MessageId returns 400 MessageNotFound.".
t_batch_pub_message_id_wrong_type(_Config) ->
    Body = #{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"P1">>,
        <<"DeviceName">> => [<<"D1">>],
        <<"MessageId">> => 123,
        <<"Qos">> => 0
    },
    Request = #{body => Body},
    {ok, 400, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
    ?assertEqual(<<"MessageNotFound">>, maps:get(<<"Code">>, Resp)).

-doc "RegisterMessage with a non-binary MessageId is an input error (400\n"
"InvalidMessageId): no value of the wrong type can name a stored message.".
t_register_message_id_wrong_type(_Config) ->
    Body = #{
        <<"Action">> => <<"RegisterMessage">>,
        <<"MessageId">> => 123
    },
    Request = #{body => Body},
    {ok, 400, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
    ?assertEqual(<<"InvalidMessageId">>, maps:get(<<"Code">>, Resp)).

%%--------------------------------------------------------------------
%% Pending delivery quota tests
%%--------------------------------------------------------------------

-doc "One full device rejects the whole batch across shards. The response lists only full devices.".
t_quota_per_device_exceeded(_Config) ->
    PK = <<"PQ">>,
    {Full, Free} = two_different_shards(PK),
    {ApiMsgId, MsgGuid} = create_test_msg(<<"device quota">>),
    ok = set_device_limit(10),
    try
        seed_device_quota(MsgGuid, PK, Full, 10),
        ?assertEqual(
            {error, {quota_exceeded, [Full]}}, emqx_bcast_index_owner:check_quota(PK, [Free, Full])
        ),
        {Resp, Report} = quota_rejection(
            ApiMsgId, PK, [Free, Full], bcast_batch_pub_device_quota_exceeded
        ),
        ?assertEqual([Full], maps:get(<<"Devices">>, Resp)),
        ?assert(maps:is_key(request_id, Report)),
        ?assertEqual(PK, maps:get(product_key, Report)),
        ?assertEqual(2, maps:get(devices, Report)),
        ?assertEqual(1, maps:get(over_limit_devices, Report)),
        ?assertEqual(0, maps:get(suppressed_since_last_log, Report)),
        ?assertEqual(10, emqx_bcast_index_owner:pending_count()),
        ?assertEqual(ok, emqx_bcast_index_owner:check_quota(PK, [Free]))
    after
        init_test_config()
    end.

-doc "BatchPub fills the last slot. ACK and deletion each reopen the device.".
t_quota_per_device_within(_Config) ->
    PK = <<"PQ">>,
    DN = <<"D1">>,
    {ApiMsgId, MsgGuid} = create_test_msg(<<"device quota release">>),
    Check = fun() -> emqx_bcast_index_owner:check_quota(PK, [DN]) end,
    Full = {error, {quota_exceeded, [DN]}},
    ok = set_device_limit(10),
    try
        [Ack, Delete | _] = seed_device_quota(MsgGuid, PK, DN, 10),
        ?assertEqual(Full, Check()),
        counted = emqx_bcast_storage:process_ack(PK, DN, Ack),
        ?assertEqual(ok, Check()),
        {ok, 200, _, Resp} = reuse_batch_pub_api(ApiMsgId, PK, [DN]),
        ?assert(maps:get(<<"Success">>, Resp)),
        ?assert(wait_until(fun() -> length(device_order(PK, DN)) =:= 10 end, 100)),
        ?assertEqual(Full, Check()),
        ok = emqx_bcast_storage:delete_delivery(Delete),
        ?assertEqual(ok, Check())
    after
        init_test_config()
    end.

-doc "Changing the limit and rebuilding the index refresh the quota for existing devices.".
t_quota_device_config_and_rebuild(_Config) ->
    PK = <<"PQUOTACFG">>,
    [DN] = same_shard_dns(PK, 4, 1),
    {_, MsgGuid} = create_test_msg(<<"device quota rebuild">>),
    Check = fun() -> emqx_bcast_index_owner:check_quota(PK, [DN]) end,
    Full = {error, {quota_exceeded, [DN]}},
    [Delete | _] = seed_device_quota(MsgGuid, PK, DN, 11),
    try
        ?assertEqual(ok, Check()),
        ok = set_device_limit(10),
        ?assert(wait_until(fun() -> Check() =:= Full end, 100)),
        ok = emqx_bcast_storage:delete_delivery(Delete),
        ?assertEqual(Full, Check()),
        ok = emqx_bcast_index_owner:reset(),
        ?assertEqual(ok, Check()),
        ok = emqx_bcast_index_owner:rebuild_index(),
        ?assertEqual(Full, Check()),
        restart_index_shard(0),
        ?assertEqual(Full, Check()),
        ok = set_device_limit(11),
        ?assert(wait_until(fun() -> Check() =:= ok end, 100))
    after
        init_test_config()
    end.

set_device_limit(Max) ->
    emqx_bcast_config:update(#{<<"max_pending_deliveries_per_device">> => Max}).

seed_device_quota(MsgGuid, PK, DN, Count) ->
    Dids = [emqx_bcast_utils:gen_guid() || _ <- lists:seq(1, Count)],
    [{ok, _} = create_tpl_delivery(Did, MsgGuid, PK, [DN]) || Did <- Dids],
    Dids.

-doc "BatchPub admits a batch across the global limit and rejects the next request at the limit.".
t_quota_global_exceeded(_Config) ->
    PK = <<"PQ">>,
    DNs = [<<"D2">>, <<"D3">>],
    {ApiMsgId, MsgGuid} = create_test_msg(<<"global quota">>),
    ok = set_pending_limit(2),
    try
        [Did] = seed_device_quota(MsgGuid, PK, <<"D1">>, 1),
        ?assertEqual(ok, emqx_bcast_index_owner:check_quota(PK, DNs)),
        {ok, 200, _, _} = reuse_batch_pub_api(ApiMsgId, PK, DNs),
        ?assertEqual(3, emqx_bcast_index_owner:pending_count()),
        ok = emqx_bcast_storage:delete_delivery(Did),
        ?assertEqual(2, emqx_bcast_index_owner:pending_count()),
        _ = quota_rejection(ApiMsgId, PK, [<<"D4">>], bcast_batch_pub_global_quota_exceeded),
        ?assertEqual(2, emqx_bcast_index_owner:pending_count())
    after
        init_test_config()
    end.

quota_rejection(ApiMsgId, PK, DNs, Msg) ->
    Reports = emqx_cth_log_capture:capture(debug, fun() ->
        put(rate_limit_result, reuse_batch_pub_api(ApiMsgId, PK, DNs)),
        ok
    end),
    {ok, 429, _, Resp} = erase(rate_limit_result),
    ?assertEqual(<<"QuotaExceeded">>, maps:get(<<"Code">>, Resp)),
    [Report | _] = [Log || Log <- Reports, maps:get(msg, Log, undefined) =:= Msg],
    {Resp, Report}.

%%--------------------------------------------------------------------
%% PubBroadcast API tests
%%--------------------------------------------------------------------

-doc "PubBroadcast accepts a custom TopicFullName.".
t_broadcast_with_topic_full_name(_Config) ->
    Body = #{
        <<"Action">> => <<"PubBroadcast">>,
        <<"ProductKey">> => <<"P1">>,
        <<"MessageContent">> => <<"aGVsbG8=">>,
        <<"TopicFullName">> => <<"/custom/broadcast/topic">>
    },
    Request = #{body => Body},
    {ok, 200, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
    ?assert(maps:get(<<"Success">>, Resp)).

-doc "PubBroadcast rejects an invalid TopicFullName with 400 InvalidTopicTemplate.".
t_broadcast_invalid_topic_full_name(_Config) ->
    lists:foreach(
        fun(TopicFullName) ->
            Body = #{
                <<"Action">> => <<"PubBroadcast">>,
                <<"ProductKey">> => <<"P1">>,
                <<"MessageContent">> => <<"aGVsbG8=">>,
                <<"TopicFullName">> => TopicFullName
            },
            Request = #{body => Body},
            {ok, 400, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
            ?assertEqual(<<"InvalidTopicTemplate">>, maps:get(<<"Code">>, Resp))
        end,
        [<<>>, <<"/a/+/b">>, <<"/a/#/b">>, <<"/a/${b}">>, 123]
    ).

-doc "PubBroadcast rejects a ProductKey with wildcard or separator characters.".
t_broadcast_product_key_special_chars(_Config) ->
    Body = #{
        <<"Action">> => <<"PubBroadcast">>,
        <<"ProductKey">> => <<"P/1">>,
        <<"MessageContent">> => <<"aGVsbG8=">>
    },
    Request = #{body => Body},
    {ok, 400, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
    ?assertEqual(<<"InvalidProductKey">>, maps:get(<<"Code">>, Resp)).

-doc "PubBroadcast without ProductKey returns 400 InvalidProductKey.".
t_broadcast_missing_product_key(_Config) ->
    Body = #{
        <<"Action">> => <<"PubBroadcast">>,
        <<"MessageContent">> => <<"aGVsbG8=">>
    },
    Request = #{body => Body},
    {ok, 400, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
    ?assertEqual(<<"InvalidProductKey">>, maps:get(<<"Code">>, Resp)).

-doc "PubBroadcast without content is an input error with its own code (400\n"
"MessageContentRequired): a broadcast has no MessageId to fall back on, and\n"
"InvalidBase64 is reserved for a payload that failed to decode.".
t_broadcast_missing_content(_Config) ->
    Body = #{
        <<"Action">> => <<"PubBroadcast">>,
        <<"ProductKey">> => <<"P1">>
    },
    Request = #{body => Body},
    {ok, 400, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
    ?assertEqual(<<"MessageContentRequired">>, maps:get(<<"Code">>, Resp)).

-doc "PubBroadcast with invalid Base64 returns 400 InvalidBase64.".
t_broadcast_invalid_base64(_Config) ->
    Body = #{
        <<"Action">> => <<"PubBroadcast">>,
        <<"ProductKey">> => <<"P1">>,
        <<"MessageContent">> => <<"!!!">>
    },
    Request = #{body => Body},
    {ok, 400, _, Resp} = emqx_bcast_api:handle(post, [<<"pub">>], Request),
    ?assertEqual(<<"InvalidBase64">>, maps:get(<<"Code">>, Resp)).

%%--------------------------------------------------------------------
%% Metric verification tests
%%--------------------------------------------------------------------

metric(Name) ->
    try
        prometheus_counter:value(?BCAST_REGISTRY, mname(Name), [])
    catch
        _:_ -> 0
    end.

mname(Suffix) -> <<"bcast_", Suffix/binary>>.

-doc "Duplicate PUBACKs do not increment the acked metric twice.".
t_duplicate_puback_metric_counted_once(_Config) ->
    PK = <<"PMETRIC_ACK">>,
    DN = <<"DMETRIC_ACK">>,
    {_ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    Payload = <<"metric ack payload">>,
    Hash = crypto:hash(sha256, Payload),
    emqx_bcast_storage:create_message(<<"metric-ack-api">>, MsgGuid, Hash, Payload),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [DN]),
    Msg = emqx_message:make(
        DeliveryId,
        DN,
        1,
        <<"tpl">>,
        Payload,
        #{},
        #{?BCAST_DELIVERY_ID => DeliveryId, ?BCAST_PRODUCT_KEY => PK}
    ),
    %% The metric is emitted only when take_pending matches an active buffer
    %% entry, so seed the current buffer exactly like the claim path. The
    %% buffer is a single fixed public table (the AB flip is gone).
    seed_window(PK, DN, DeliveryId, false),
    Before = metric(<<"batch_pub_qos1_acked">>),
    ok = emqx_bcast:on_message_acked(#{clientid => DN}, Msg),
    ?assert(wait_metric(<<"batch_pub_qos1_acked">>, Before + 1)),
    ok = emqx_bcast:on_message_acked(#{clientid => DN}, Msg),
    _ = sys:get_state(
        emqx_bcast_ack_shard:shard_name(emqx_bcast_ack_shard:shard_of(PK, DN))
    ),
    _ = sys:get_state(emqx_bcast_pull_shard:shard_name(emqx_bcast_pull_shard:shard_of(PK, DN))),
    ?assertEqual(Before + 1, metric(<<"batch_pub_qos1_acked">>)).

-doc "Repro: a duplicate PUBACK arriving after a redelivery (reconnect)\n"
"generation re-creates the client buffer for the SAME delivery id, and\n"
"take_pending matches it - so the acked metric counts the logical delivery\n"
"twice. Observed online as acked == wanted + redelivered. take_pending keys\n"
"only on (clientid, delivery_id); it cannot tell the old generation's late\n"
"PUBACK from the new generation's own PUBACK. Until acks are counted\n"
"authoritatively once per logical delivery (e.g. at the core index removal),\n"
"this case locks the CURRENT behavior (2) and must be flipped to 1 after the\n"
"fix.".
t_metrics_acked_redelivery_generation_overcount(_Config) ->
    PK = <<"PMETRIC_GEN">>,
    DN = <<"DMETRIC_GEN">>,
    {_ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    Payload = <<"metric gen payload">>,
    Hash = crypto:hash(sha256, Payload),
    emqx_bcast_storage:create_message(<<"metric-gen-api">>, MsgGuid, Hash, Payload),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [DN]),
    Msg = emqx_message:make(
        DeliveryId,
        DN,
        1,
        <<"tpl">>,
        Payload,
        #{},
        #{?BCAST_DELIVERY_ID => DeliveryId, ?BCAST_PRODUCT_KEY => PK}
    ),
    seed_window(PK, DN, DeliveryId, false),
    Before = metric(<<"batch_pub_qos1_acked">>),
    %% generation 1: first PUBLISH acked (counted once, buffer consumed).
    ok = emqx_bcast:on_message_acked(#{clientid => DN}, Msg),
    ?assert(wait_metric(<<"batch_pub_qos1_acked">>, Before + 1)),
    %% redelivery generation (reconnect re-claim): window re-created for the
    %% same delivery id.
    seed_window(PK, DN, DeliveryId, false),
    %% the old generation's late duplicate PUBACK would once have matched the
    %% new buffer and counted twice; with core-applied confirmation counting
    %% (ack_in_flight marker + ack_applied), the logical delivery is counted
    %% exactly once and the late duplicate is ignored.
    ok = emqx_bcast:on_message_acked(#{clientid => DN}, Msg),
    _ = sys:get_state(
        emqx_bcast_ack_shard:shard_name(emqx_bcast_ack_shard:shard_of(PK, DN))
    ),
    _ = sys:get_state(emqx_bcast_pull_shard:shard_name(emqx_bcast_pull_shard:shard_of(PK, DN))),
    ?assert(wait_metric(<<"batch_pub_qos1_acked">>, Before + 1)),
    timer:sleep(50),
    ?assertEqual(Before + 1, metric(<<"batch_pub_qos1_acked">>)).

%%--- pull state helpers (single per-client state row per shard) ---
acked_devices(Did) ->
    lists:usort(
        lists:append([
            DNs
         || #bcast_msg_acked{device_names = DNs} <- mnesia:dirty_read(bcast_msg_acked, Did)
        ])
    ).

%% The sorted device-name list of every durable ACK bag row.
marker_device_lists(Did) ->
    lists:sort([
        lists:sort(DNs)
     || #bcast_msg_acked{device_names = DNs} <- mnesia:dirty_read(bcast_msg_acked, Did)
    ]).

%% Exact unacknowledged target count for a live delivery, or `gone`.
delivery_pending(Did) ->
    case emqx_bcast_storage:get_delivery(Did) of
        {ok, #bcast_msg{counter = N}, _ApiMsgId} -> N;
        {error, not_found} -> gone
    end.

wait_delivery_pending(Did, Expected) ->
    ?assert(wait_until(fun() -> delivery_pending(Did) =:= Expected end, 100)),
    ok.

%% The device set cached by the delivery owner. It is volatile by design:
%% only persisted ACK snapshots survive an owner restart.
delivery_acks(Did) ->
    Shard = emqx_bcast_index_owner:shard_of_delivery(Did),
    try sys:get_state(index_shard_name(Shard)) of
        State ->
            case maps:get(Did, maps:get(delivery_acks, State, #{}), undefined) of
                undefined -> undefined;
                Names -> sets:from_list(maps:keys(Names))
            end
    catch
        _:_ -> undefined
    end.

ack_pending(Did, DN) ->
    case delivery_acks(Did) of
        undefined -> false;
        Names -> sets:is_element(DN, Names)
    end.

fail_delivery_flush(FailedDid) ->
    Parent = self(),
    meck:expect(mnesia, read, fun
        (bcast_msg, Did, write) ->
            Parent ! {ack_flush_attempt, Did, mono_ms()},
            case Did of
                FailedDid -> mnesia:abort(injected_ack_flush_failure);
                _ -> meck:passthrough([bcast_msg, Did, write])
            end;
        (Tab, Key, Lock) ->
            meck:passthrough([Tab, Key, Lock])
    end).

receive_ack_flush(Did) ->
    receive
        {ack_flush_attempt, Did, Time} -> Time
    after 2000 ->
        ct:fail({missing_ack_flush, Did})
    end.

delivery_owner(Did) ->
    Shard = emqx_bcast_index_owner:shard_of_delivery(Did),
    Name = index_shard_name(Shard),
    ?assert(wait_until(fun() -> shard_active(Shard) end, 200)),
    {Shard, Name, whereis(Name)}.

wait_delivery_cache(Did) ->
    ?assert(
        wait_until(
            fun() -> sets:is_set(delivery_acks(Did)) end,
            100
        )
    ),
    ok.

wait_delivery_cache_gone(Did) ->
    ?assert(wait_until(fun() -> delivery_acks(Did) =:= undefined end, 100)),
    ok.

wait_delivery_acked(Did, Expected) ->
    ExpectedSorted = lists:usort(Expected),
    ?assert(
        wait_until(
            fun() -> acked_devices(Did) =:= ExpectedSorted end,
            100
        )
    ),
    ok.

flush_and_wait_acked(Did, Expected) ->
    ok = force_delivery_ack_flush(Did),
    wait_delivery_acked(Did, Expected).

%% Force the delivery owner to flush its cached union now, rather than
%% waiting for the short coalescing timer.
force_delivery_ack_flush(Did) ->
    Shard = emqx_bcast_index_owner:shard_of_delivery(Did),
    Name = index_shard_name(Shard),
    ?assert(wait_until(fun() -> shard_active(Shard) end, 200)),
    ok = gen_server:call(Name, {flush_delivery_acks}, 30000),
    ok.

%% Replace the normal coalescing timer with a far-future one so a test can
%% commit ACKs without racing the 10 ms auto-flush.
hold_owner_ack_flush(Did) ->
    Shard = emqx_bcast_index_owner:shard_of_delivery(Did),
    Name = index_shard_name(Shard),
    ?assert(wait_until(fun() -> shard_active(Shard) end, 200)),
    HoldRef = erlang:send_after(3_600_000, Name, owner_ack_flush_hold),
    _ = sys:replace_state(Name, fun(State) ->
        ok = emqx_bcast_utils:cancel_timer(
            maps:get(delivery_ack_flush_ref, State, undefined)
        ),
        State#{delivery_ack_flush_ref => HoldRef}
    end),
    ok.

hold_pending_ack_retry(Shard) ->
    Name = index_shard_name(Shard),
    HoldRef = erlang:send_after(3_600_000, Name, pending_ack_retry_hold),
    _ = sys:replace_state(Name, fun(State) ->
        ok = emqx_bcast_utils:cancel_timer(
            maps:get(pending_ack_retry_ref, State, undefined)
        ),
        State#{pending_ack_retry_ref => HoldRef}
    end),
    ok.

release_pending_ack_retry(Shard) ->
    Name = index_shard_name(Shard),
    _ = sys:replace_state(Name, fun(State) ->
        ok = emqx_bcast_utils:cancel_timer(
            maps:get(pending_ack_retry_ref, State, undefined)
        ),
        State#{pending_ack_retry_ref => undefined}
    end),
    ok.

%% Names retained by the source device shard until the delivery owner
%% confirms that the durable snapshot covers them. Only the keys are part of
%% the protocol; the values are internal to the shard.
owner_state(Shard) ->
    sys:get_state(index_shard_name(Shard)).

pending_ack_keys(Shard) ->
    maps:keys(maps:get(pending_delivery_acks, owner_state(Shard), #{})).

pending_ack_attempt(Shard, Did, DN) ->
    case pending_ack_entry(Shard, Did, DN) of
        {Attempt, _Due, _Attempts} -> Attempt;
        {Attempt, _Due} -> Attempt;
        true -> 0;
        Attempt when is_integer(Attempt) -> Attempt;
        undefined -> 0
    end.

pending_ack_entry(Shard, Did, DN) ->
    Pending = maps:get(pending_delivery_acks, owner_state(Shard), #{}),
    {_PK, DNs} = maps:get(Did, Pending, {undefined, #{}}),
    maps:get(DN, DNs, undefined).

pending_ack_casts(Owner, Did, DN) ->
    {messages, Messages} = process_info(Owner, messages),
    length([
        ok
     || {'$gen_cast', {delivery_acks, _, Pairs}} <- Messages,
        lists:member({Did, DN}, Pairs)
    ]).

pending_ack_count(Shard) ->
    length(pending_ack_keys(Shard)).

owner_has_ack_state(Did) ->
    Shard = emqx_bcast_index_owner:shard_of_delivery(Did),
    State = owner_state(Shard),
    maps:is_key(Did, maps:get(delivery_acks, State, #{})).

owner_has_ack_progress(Did) ->
    Shard = emqx_bcast_index_owner:shard_of_delivery(Did),
    State = owner_state(Shard),
    maps:is_key(Did, maps:get(delivery_ack_progress, State, #{})).

device_order(PK, DN) ->
    {ok, Entries} = emqx_bcast_storage:get_device_delivery_entries({PK, DN}),
    [Did || {Did, _State} <- Entries].

wait_pending_acks_present(Shard) ->
    ?assert(wait_until(fun() -> pending_ack_count(Shard) >= 1 end, 200)),
    ok.

wait_pending_acks_empty(Shard) ->
    ?assert(wait_until(fun() -> pending_ack_count(Shard) =:= 0 end, 200)),
    ok.

%% Every row owned by a delivery, including the legacy tables that new
%% traffic must not write.
delivery_rows_gone(Did) ->
    lists:all(
        fun(Tab) -> mnesia:dirty_read(Tab, Did) =:= [] end,
        [
            bcast_msg,
            bcast_msg_meta,
            bcast_msg_meta_counter,
            bcast_msg_acked,
            bcast_msg_part_accounted
        ]
    ).

wait_delivery_rows_gone(Did) ->
    ?assert(wait_until(fun() -> delivery_rows_gone(Did) end, 200)),
    ok.

wait_delivery_not_found(Id) ->
    wait_delivery_not_found(Id, 100).

wait_delivery_not_found(Id, Attempts) ->
    Reply = emqx_bcast_api:handle(get, [<<"deliveries">>, Id], #{}),
    case Reply of
        {error, 404, _, _} ->
            Reply;
        _ when Attempts > 0 ->
            timer:sleep(100),
            wait_delivery_not_found(Id, Attempts - 1);
        _ ->
            Reply
    end.

state_tab(PK, DN) ->
    emqx_bcast_pull_shard:tab(emqx_bcast_pull_shard:shard_of(PK, DN), bcast_client_state).

%% The filters cached on a client row (empty when there is no row).
row_topics_of(PK, DN) ->
    case catch ets:lookup(state_tab(PK, DN), {PK, DN}) of
        [Row] -> element(8, Row);
        _ -> []
    end.

seed_window(PK, DN, DeliveryId, true) ->
    seed_window(PK, DN, DeliveryId, {true, erlang:system_time(millisecond)});
seed_window(PK, DN, DeliveryId, AckInFlight) ->
    Row = #bcast_client_state{
        key = {PK, DN},
        product_key = PK,
        clientid = DN,
        pid = self(),
        inflight = [{DeliveryId, AckInFlight}]
    },
    ets:insert(state_tab(PK, DN), Row),
    ok.

sweep_once(Name) ->
    _ = sys:replace_state(Name, fun emqx_bcast_pull_shard:sweep_stale_marks/1),
    ok.

seed_claim_row(PK, DN, Tag, Ts, Shard) ->
    Row = #bcast_client_state{
        key = {PK, DN},
        product_key = PK,
        clientid = DN,
        pid = self(),
        claim = {Tag, Ts}
    },
    ets:insert(emqx_bcast_pull_shard:tab(Shard, bcast_client_state), Row),
    ok.

seed_restage_claim_row(PK, DN, Tag, Ts, Shard) ->
    Row = #bcast_client_state{
        key = {PK, DN},
        product_key = PK,
        clientid = DN,
        pid = self(),
        claim = {Tag, Ts},
        rearm_at = {Ts, restage}
    },
    ets:insert(emqx_bcast_pull_shard:tab(Shard, bcast_client_state), Row),
    ok.

row_lookup(PK, DN) ->
    case ets:lookup(state_tab(PK, DN), {PK, DN}) of
        [Row] -> Row;
        [] -> undefined
    end.

row_claim_of(PK, DN) ->
    case row_lookup(PK, DN) of
        #bcast_client_state{claim = C} -> C;
        undefined -> undefined
    end.

%% Deferred-claim mark of a client row: an integer while the sweep still owes
%% the client a retry, undefined once it retried (or was never marked).
rearm_at_of(PK, DN) ->
    case row_lookup(PK, DN) of
        #bcast_client_state{rearm_at = {T, _Origin}} -> T;
        #bcast_client_state{rearm_at = T} -> T;
        undefined -> undefined
    end.

row_window_empty(PK, DN) ->
    case row_lookup(PK, DN) of
        #bcast_client_state{inflight = []} -> true;
        _ -> false
    end.

cleanup_row(PK, DN) ->
    catch ets:delete(state_tab(PK, DN), {PK, DN}),
    ok.

-doc "Ack micro-storm: measure real-entry ack batch cost and the pull_server\n"
"pool dispatch queueing under a burst. Records: real ack batch(500) cost,\n"
"schedulers, theoretical per-worker caps (current ACK_WORKER_MAX vs\n"
"schedulers), and max in_flight/pending observed during a parallel burst.\n"
"Loose sanity only (no crash, drains); the numbers are compared before/\n"
"after the ack-path fixes.".
t_ack_micro_storm_throughput(_Config) ->
    PK = <<"PMICRO">>,
    Count = 2000,
    DNs = [<<"DM_", (integer_to_binary(N))/binary>> || N <- lists:seq(1, Count)],
    {_ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    Payload = <<"micro storm">>,
    Hash = crypto:hash(sha256, Payload),
    emqx_bcast_storage:create_message(<<"micro-storm-api">>, MsgGuid, Hash, Payload),
    Did = emqx_bcast_utils:gen_guid(),
    {ok, _} = emqx_bcast_storage:create_delivery(Did, MsgGuid, PK, <<"tpl">>, DNs, Count),
    Batch = fun(S, L) -> [{PK, DN, Did} || DN <- lists:sublist(DNs, S, L)] end,
    %% (a) real ack batch cost (first pass removes entries -> one-time cost)
    Costs = [
        element(1, timer:tc(fun() -> emqx_bcast_storage:process_ack_batch(Batch(S, 500)) end))
     || S <- [1, 501, 1001, 1501]
    ],
    Avg = lists:sum(Costs) div max(1, length(Costs)),
    Sched = erlang:system_info(schedulers_online),
    ct:pal(
        "ack real batch(500) avg=~p us | schedulers=~p | cap16~p/s | sched-cap~p/s",
        [Avg, Sched, 16 * 1000000 div max(1, Avg), Sched * 1000000 div max(1, Avg)]
    ),
    %% (b) dispatch queueing under a parallel burst (duplicate acks after the
    %% first real pass are cheap, but exercise the ack_batch dispatch + worker
    %% cap path and the pending_acks queueing)
    Stats = ets:new(ack_storm_stats, [public, set]),
    ets:insert(Stats, {max_i, 0}),
    ets:insert(Stats, {max_p, 0}),
    Sampler = spawn(fun() -> storm_sample(Stats, 10000) end),
    [
        spawn_link(fun() ->
            lists:foreach(
                fun(_) -> emqx_bcast_pull_server_pool:ack_batch(Batch(1, 100)) end,
                lists:seq(1, 300)
            )
        end)
     || _ <- lists:seq(1, 8)
    ],
    ?assert(
        wait_until(
            fun() ->
                S = sys:get_state(emqx_bcast_pull_server_pool),
                maps:get(in_flight, S) =:= 0 andalso
                    queue:is_empty(maps:get(pending_acks, S))
            end,
            400
        )
    ),
    exit(Sampler, kill),
    timer:sleep(10),
    [{_, MaxInflight}] = ets:lookup(Stats, max_i),
    [{_, MaxPending}] = ets:lookup(Stats, max_p),
    ets:delete(Stats),
    ct:pal("ack storm done: max_in_flight=~p max_pending_batches=~p", [MaxInflight, MaxPending]),
    ?assert(MaxInflight >= 0),
    ok.

storm_sample(_Stats, 0) ->
    ok;
storm_sample(Stats, N) ->
    S = catch sys:get_state(emqx_bcast_pull_server_pool),
    case S of
        #{} ->
            In = maps:get(in_flight, S),
            Pending = queue:len(maps:get(pending_acks, S)),
            [{_, MaxI}] = ets:lookup(Stats, max_i),
            [{_, MaxP}] = ets:lookup(Stats, max_p),
            ets:insert(Stats, {max_i, max(MaxI, In)}),
            ets:insert(Stats, {max_p, max(MaxP, Pending)});
        _ ->
            ok
    end,
    timer:sleep(2),
    storm_sample(Stats, N - 1).

-doc "A real PUBACK sets the ack-in-flight marker until the core-applied\n"
"confirmation arrives, which also counts acked exactly once and clears it.".
t_metrics_ack_in_flight_marker_lifecycle(_Config) ->
    PK = <<"PMARK">>,
    DN = <<"DMARK">>,
    {_ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    Payload = <<"marker payload">>,
    Hash = crypto:hash(sha256, Payload),
    emqx_bcast_storage:create_message(<<"marker-api">>, MsgGuid, Hash, Payload),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = emqx_bcast_storage:create_delivery(DeliveryId, MsgGuid, PK, <<"tpl">>, [DN], 1),
    Msg = emqx_message:make(
        DeliveryId,
        DN,
        1,
        <<"tpl">>,
        Payload,
        #{},
        #{?BCAST_DELIVERY_ID => DeliveryId, ?BCAST_PRODUCT_KEY => PK}
    ),
    seed_window(PK, DN, DeliveryId, false),
    Before = metric(<<"batch_pub_qos1_acked">>),
    ok = emqx_bcast:on_message_acked(#{clientid => DN}, Msg),
    %% core-applied confirmation arrives asynchronously and counts acked
    %% exactly once (the window entry lives in the pull shard only for the
    %% brief ack-in-flight window; on a single node it is set and cleared
    %% faster than a poll can observe, so we assert the observable
    %% contract)
    ?assert(wait_metric(<<"batch_pub_qos1_acked">>, Before + 1)),
    %% a duplicate PUBACK (window entry already consumed) must not count again
    ok = emqx_bcast:on_message_acked(#{clientid => DN}, Msg),
    timer:sleep(100),
    ?assertEqual(Before + 1, metric(<<"batch_pub_qos1_acked">>)),
    %% no residual window entry after the confirmation
    ?assert(wait_until(fun() -> row_window_empty(PK, DN) end, 100)).

-doc "When the claim holder node is down, the shard requeues its in-flight\n"
"claims so other nodes can deliver (cleanup_local reclaim).".
t_metrics_claim_holder_node_down_reclaim(_Config) ->
    PK = <<"PHOLDER">>,
    DN = <<"DHOLDER">>,
    {_ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    Payload = <<"holder payload">>,
    Hash = crypto:hash(sha256, Payload),
    emqx_bcast_storage:create_message(<<"holder-api">>, MsgGuid, Hash, Payload),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = emqx_bcast_storage:create_delivery(DeliveryId, MsgGuid, PK, <<"tpl">>, [DN], 1),
    [{DN, {ok, [_]}}] = emqx_bcast_storage:claim_want_next_batch([
        #{residual => true, clientid => DN, product_key => PK, topics => [{<<"tpl">>, 1}]}
    ]),
    %% fake a dead holder on the owning index shard, then run the reclaim pass
    Key = {PK, DN},
    Shard = erlang:phash2(Key, emqx_bcast_index_owner:shard_count()),
    Name = list_to_atom("emqx_bcast_index_owner_" ++ integer_to_list(Shard)),
    Old = sys:get_state(Name),
    Holders = maps:put(Key, 'down_fake@node', maps:get(holders, Old, #{})),
    sys:replace_state(Name, fun(_) -> Old#{holders => Holders} end),
    emqx_bcast_storage:cleanup_expired(),
    %% the claim is reclaimed: inflight is 0 and the delivery is claimable again
    ?assert(
        wait_until(
            fun() ->
                S = sys:get_state(Name),
                case maps:get(Key, maps:get(inflights, S), #{}) of
                    I when map_size(I) =:= 0 -> true;
                    _ -> false
                end
            end,
            100
        )
    ),
    [{DN, {ok, [M]}}] = emqx_bcast_storage:claim_want_next_batch([
        #{residual => true, clientid => DN, product_key => PK, topics => [{<<"tpl">>, 1}]}
    ]),
    ?assertEqual(DeliveryId, maps:get(delivery_id, M)).

-doc "A subscription whose options the caller did not provide is not a QoS 0\n"
"subscription. EMQX records a subscription in two steps (the subscriber's topic\n"
"list first, the options second), so a read can see a topic with empty options;\n"
"recording that as QoS 0 sends the device's QoS=1 deliveries out as QoS 0, with\n"
"no PUBACK and no retransmission. The cached filter must keep what it knew.".
t_session_subscribed_without_qos_is_not_qos0(_Config) ->
    PK = <<"PUNKQOS">>,
    DN = <<"DUNKQOS">>,
    Filter = <<"/PUNKQOS/DUNKQOS/user/get">>,
    ClientInfo = #{clientid => DN, client_attrs => #{<<"tns">> => PK}},
    _ = emqx_bcast:register_device(PK, DN, self()),
    %% The row as a QoS=1 subscription leaves it.
    ets:insert(state_tab(PK, DN), #bcast_client_state{
        key = {PK, DN},
        product_key = PK,
        clientid = DN,
        pid = self(),
        topics = [{Filter, 1}]
    }),
    ok = emqx_bcast:on_session_subscribed(ClientInfo, Filter, #{}),
    ok = emqx_bcast:on_session_subscribed(ClientInfo, Filter, #{nl => 0}),
    _ = sys:get_state(emqx_bcast_pull_shard:shard_name(emqx_bcast_pull_shard:shard_of(PK, DN))),
    ?assertEqual([{Filter, 1}], row_topics_of(PK, DN)),
    %% A well-formed subscribe still updates the cache.
    ok = emqx_bcast:on_session_subscribed(ClientInfo, Filter, #{qos => 0}),
    _ = sys:get_state(emqx_bcast_pull_shard:shard_name(emqx_bcast_pull_shard:shard_of(PK, DN))),
    ?assertMatch([{Filter, 0, _}], row_topics_of(PK, DN)),
    cleanup_row(PK, DN),
    emqx_bcast:unregister_device(PK, DN, self()).

-doc "Client connection applies the resume timestamp only to filters in the session snapshot.".
t_resume_subscription_snapshot(_Config) ->
    PK = <<"default">>,
    DN = <<"resume_snapshot">>,
    Name = emqx_bcast_pull_shard:shard_name(emqx_bcast_pull_shard:shard_of(PK, DN)),
    Client = #{clientid => DN},
    Later = emqx_bcast_utils:now_sec() + 60,
    Subs = #{<<"mem">> => #{qos => 1}, <<"ds">> => #{subopts => #{qos => 0}}},
    meck:new(emqx_broker, [passthrough, no_link]),
    try
        meck:expect(emqx_broker, subscriptions, fun(_) -> [{<<"tpl">>, #{qos => 1}}] end),
        ok = emqx_bcast:on_session_resumed(Client, #{subscriptions => Subs}),
        _ = sys:get_state(Name),
        ?assertEqual({error, not_found}, emqx_bcast:lookup_device({PK, DN})),
        {ok, Client} = emqx_bcast:on_client_connected(Client, #{}),
        gen_server:cast(Name, {topic_added, DN, self(), PK, <<"tpl">>, 1, Later}),
        _ = sys:get_state(Name),
        ?assertMatch(
            [{<<"ds">>, 0, At}, {<<"mem">>, 1, At}, {<<"tpl">>, 1, Later}] when At < Later,
            lists:sort(row_topics_of(PK, DN))
        ),
        ok = emqx_bcast:on_session_resumed(Client, #{subscriptions => #{}}),
        {ok, Client} = emqx_bcast:on_client_connected(Client, #{}),
        _ = sys:get_state(Name),
        ?assertEqual([], row_topics_of(PK, DN))
    after
        meck:unload(emqx_broker),
        cleanup_row(PK, DN),
        emqx_bcast:unregister_device(PK, DN, self())
    end.

-doc "A tracked client cannot claim with a filter still awaiting session.subscribed.".
t_pull_ignores_uncommitted_subscription(_Config) ->
    PK = <<"P1">>,
    DN = <<"pending_sub">>,
    Shard = emqx_bcast_pull_shard:shard_of(PK, DN),
    Name = emqx_bcast_pull_shard:shard_name(Shard),
    Entry = #{clientid => DN, product_key => PK, pid => self(), claim_tag => 1},
    meck:new(emqx_broker, [passthrough, no_link]),
    meck:new(emqx_bcast_pull_server_pool, [passthrough, no_link]),
    try
        gen_server:cast(Name, {client_connected, DN, self(), PK}),
        _ = sys:get_state(Name),
        meck:expect(emqx_broker, subscriptions, fun(_) -> [{<<"tpl">>, #{qos => 1}}] end),
        meck:expect(emqx_bcast_pull_server_pool, want_next_async, fun(_, _, [E], _) ->
            self() ! {claim_topics, maps:get(topics, E)}
        end),
        ok = emqx_bcast_pull_shard:do_want_next(Shard, node(), [Entry]),
        receive
            {claim_topics, Topics} -> ?assertEqual([], Topics)
        after 1000 -> ct:fail(no_claim)
        end
    after
        meck:unload(emqx_bcast_pull_server_pool),
        meck:unload(emqx_broker),
        gen_server:cast(Name, {client_disconnected, DN, self(), PK})
    end.

-doc "A resumed session re-syncs its cached filters from EMQX's tables. A read\n"
"that catches the broker between its two writes (the topic is listed, the\n"
"options are not) must not drop the client's known-good filters: the last QoS\n"
"the plugin knew is the best answer, and an empty cache would stall the device's\n"
"backlog until its next subscribe.".
t_resume_resync_keeps_filters_when_qos_is_unknown(_Config) ->
    PK = <<"PRESYNC">>,
    DN = <<"DRESYNC">>,
    Filter = <<"/PRESYNC/DRESYNC/user/get">>,
    Name = emqx_bcast_pull_shard:shard_name(emqx_bcast_pull_shard:shard_of(PK, DN)),
    _ = emqx_bcast:register_device(PK, DN, self()),
    ets:insert(state_tab(PK, DN), #bcast_client_state{
        key = {PK, DN},
        product_key = PK,
        clientid = DN,
        pid = self(),
        topics = [{Filter, 1}]
    }),
    meck:new(emqx_broker, [passthrough, no_link]),
    try
        %% The tearing shape: the topic is there, its options are not.
        meck:expect(emqx_broker, subscriptions, fun(_Pid) -> [{Filter, #{}}] end),
        gen_server:cast(Name, {resume, DN, self(), PK}),
        _ = sys:get_state(Name),
        ?assertMatch([{Filter, 1, _}], row_topics_of(PK, DN)),
        %% When the options are visible again the resync takes over.
        meck:expect(emqx_broker, subscriptions, fun(_Pid) -> [{Filter, #{qos => 0}}] end),
        gen_server:cast(Name, {resume, DN, self(), PK}),
        _ = sys:get_state(Name),
        ?assertMatch([{Filter, 0, _}], row_topics_of(PK, DN))
    after
        meck:unload(emqx_broker)
    end,
    cleanup_row(PK, DN),
    emqx_bcast:unregister_device(PK, DN, self()).

-doc "A session takeover resumes with a new channel pid. Retiring the old\n"
"generation must not erase the filters before the resumed session can use\n"
"them as a fallback while the broker's subscription record is between writes.".
t_resume_new_pid_resync_keeps_filters_when_qos_is_unknown(_Config) ->
    PK = <<"PRESYNCNEWPID">>,
    DN = <<"DRESYNCNEWPID">>,
    Filter = <<"/PRESYNCNEWPID/DRESYNCNEWPID/user/get">>,
    Name = emqx_bcast_pull_shard:shard_name(emqx_bcast_pull_shard:shard_of(PK, DN)),
    NewPid = spawn(fun() ->
        receive
            stop -> ok
        end
    end),
    _ = emqx_bcast:register_device(PK, DN, self()),
    ets:insert(state_tab(PK, DN), #bcast_client_state{
        key = {PK, DN},
        product_key = PK,
        clientid = DN,
        pid = self(),
        topics = [{Filter, 1}]
    }),
    meck:new(emqx_broker, [passthrough, no_link]),
    try
        meck:expect(emqx_broker, subscriptions, fun(_Pid) -> [{Filter, #{}}] end),
        gen_server:cast(Name, {resume, DN, NewPid, PK}),
        _ = sys:get_state(Name),
        ?assertMatch(#bcast_client_state{pid = NewPid}, row_lookup(PK, DN)),
        ?assertMatch([{Filter, 1, _}], row_topics_of(PK, DN))
    after
        meck:unload(emqx_broker),
        cleanup_row(PK, DN),
        catch emqx_bcast:unregister_device(PK, DN, NewPid),
        NewPid ! stop
    end.

-doc "While an ack is in flight (ack-in-flight marker set), a subscribe\n"
"trigger for that client must not stage a want_next (pull returns no_more).".
t_pull_ack_in_flight_gates_subscribe_trigger(_Config) ->
    PK = <<"PGATE_S">>,
    DN = <<"DGATE_S">>,
    seed_window(PK, DN, emqx_bcast_utils:gen_guid(), true),
    %% A matching filter now exists (production path: session.subscribed), so
    %% only the ack-in-flight gate can keep the round from being opened.
    emqx_bcast_pull_shard:cast_client(PK, DN, {topic_added, DN, self(), PK, <<"#">>, 1}),
    timer:sleep(100),
    %% nothing claimed while the window is full (window=1) and the
    %% delivery is ack-in-flight
    ?assertEqual(undefined, row_claim_of(PK, DN)),
    cleanup_row(PK, DN).

-doc "A stale client_disconnected cast (old channel pid) must not clear the\n"
"state row of a client that already reconnected with a new pid (takeover\n"
"race): the row's claim round and window belong to the new session, and\n"
"clearing them under the old pid's event would lose exactly-once ack\n"
"accounting and claim bookkeeping.".
t_cleanup_client_ignores_stale_pid(_Config) ->
    PK = <<"PSTALEPID">>,
    DN = <<"DSTALEPID">>,
    Shard = emqx_bcast_pull_shard:shard_of(PK, DN),
    Name = emqx_bcast_pull_shard:shard_name(Shard),
    OldPid = spawn(fun() ->
        receive
            stop -> ok
        end
    end),
    NewPid = spawn(fun() ->
        receive
            stop -> ok
        end
    end),
    Tag = 424242,
    seed_claim_row(PK, DN, Tag, erlang:system_time(millisecond), Shard),
    %% The row now belongs to the new channel pid (reconnect/takeover).
    Tab = emqx_bcast_pull_shard:tab(Shard, bcast_client_state),
    [Row0] = ets:lookup(Tab, {PK, DN}),
    ets:insert(Tab, Row0#bcast_client_state{pid = NewPid}),
    %% A stale disconnect event for the OLD pid arrives late: the row must
    %% survive with its claim round and pid untouched.
    gen_server:cast(Name, {client_disconnected, DN, OldPid, PK}),
    _ = sys:get_state(Name),
    ?assertMatch(#bcast_client_state{claim = {Tag, _}, pid = NewPid}, row_lookup(PK, DN)),
    %% A disconnect for the CURRENT pid still cleans the row up.
    gen_server:cast(Name, {client_disconnected, DN, NewPid, PK}),
    _ = sys:get_state(Name),
    ?assertEqual(undefined, row_lookup(PK, DN)),
    exit(OldPid, kill),
    exit(NewPid, kill).

-doc "An ack-in-flight marker whose core-applied confirmation never\n"
"arrives (dropped cast, core crash between the ack application and the\n"
"confirmation) must not hold the window closed forever: the periodic\n"
"sweep expires markers older than the TTL, releases the core claim and\n"
"re-claims the client so the delivery is redriven (at-least-once).\n"
"A fresh marker is not expired.".
t_pull_ack_in_flight_ttl_reclaims_window(_Config) ->
    PK = <<"PACKTTL">>,
    DN = <<"DACKTTL">>,
    Shard = emqx_bcast_pull_shard:shard_of(PK, DN),
    Tab = emqx_bcast_pull_shard:tab(Shard, bcast_client_state),
    Name = emqx_bcast_pull_shard:shard_name(Shard),
    Did = emqx_bcast_utils:gen_guid(),
    Old = erlang:system_time(millisecond) - 60_000,
    Row = #bcast_client_state{
        key = {PK, DN},
        product_key = PK,
        clientid = DN,
        pid = self(),
        inflight = [{Did, {true, Old}}]
    },
    ets:insert(Tab, Row),
    %% trigger the sweep directly instead of waiting for the periodic tick
    sweep_once(Name),
    _ = sys:get_state(Name),
    ?assertEqual([], (row_lookup(PK, DN))#bcast_client_state.inflight),
    %% a fresh ack-in-flight marker survives the sweep
    Fresh = {emqx_bcast_utils:gen_guid(), {true, erlang:system_time(millisecond)}},
    ets:insert(Tab, Row#bcast_client_state{inflight = [Fresh]}),
    sweep_once(Name),
    _ = sys:get_state(Name),
    ?assertEqual([Fresh], (row_lookup(PK, DN))#bcast_client_state.inflight),
    cleanup_row(PK, DN).

-doc "Many expired ACK-in-flight marks handled by one sweep must produce one\n"
"aggregated warning with the count and a bounded sample. Per-mark warnings made\n"
"the log volume follow the ACK backlog when the same delivery path was delayed.".
t_pull_ack_in_flight_expiry_logs_are_aggregated(_Config) ->
    PK = <<"PACKTTLLOG">>,
    Shard = 0,
    DNs = lists:sublist(
        [
            DN
         || I <- lists:seq(1, 2000),
            DN <- [<<"DACKTTLLOG_", (integer_to_binary(I))/binary>>],
            emqx_bcast_pull_shard:shard_of(PK, DN) =:= Shard
        ],
        5
    ),
    ?assertEqual(5, length(DNs)),
    Name = emqx_bcast_pull_shard:shard_name(Shard),
    Tab = emqx_bcast_pull_shard:tab(Shard, bcast_client_state),
    Old = erlang:system_time(millisecond) - 60_000,
    lists:foreach(
        fun(DN) ->
            ets:insert(Tab, #bcast_client_state{
                key = {PK, DN},
                product_key = PK,
                clientid = DN,
                pid = self(),
                inflight = [{emqx_bcast_utils:gen_guid(), {true, Old}}]
            })
        end,
        DNs
    ),
    Reports = emqx_cth_log_capture:capture(fun() ->
        sweep_once(Name),
        _ = sys:get_state(Name)
    end),
    ExpiredReports = [
        R
     || R <- Reports,
        maps:get(msg, R, undefined) =:= "bcast_ack_in_flight_expired"
    ],
    ?assertEqual(1, length(ExpiredReports)),
    [Report] = ExpiredReports,
    ?assertEqual(5, maps:get(count, Report)),
    ?assertEqual(Shard, maps:get(shard, Report)),
    ?assertEqual(node(), maps:get(node, Report)),
    ?assertEqual(5, length(maps:get(sample, Report))),
    lists:foreach(fun(DN) -> cleanup_row(PK, DN) end, DNs).

-doc "While an ack is in flight, a ping keepalive trigger must also be\n"
"suppressed (no want_next claimed).".
t_pull_ack_in_flight_gates_ping_trigger(_Config) ->
    PK = <<"PGATE_P">>,
    DN = <<"DGATE_P">>,
    seed_window(PK, DN, emqx_bcast_utils:gen_guid(), true),
    emqx_bcast_pull_shard:cast_client(PK, DN, {ping, DN, self(), PK}),
    timer:sleep(100),
    ?assertEqual(undefined, row_claim_of(PK, DN)),
    cleanup_row(PK, DN).

-doc "A keepalive ping only refreshes the device registry: it must not\n"
"claim a want_next for an idle client (regression: at 800k online devices\n"
"every PINGREQ used to drive an empty-queue claim probe cycle that grew\n"
"the pull shard mailboxes with zero deliveries in flight).".
t_ping_does_not_claim_idle_client(_Config) ->
    PK = <<"PPING_N">>,
    DN = <<"DPING_N">>,
    Shard = emqx_bcast_pull_shard:shard_of(PK, DN),
    Cnt = emqx_bcast_pull_shard:tab(Shard, bcast_pull_counters),
    Claim0 = ets:lookup_element(Cnt, claim, 2),
    emqx_bcast_pull_shard:cast_client(PK, DN, {ping, DN, self(), PK}),
    timer:sleep(100),
    ?assertEqual(Claim0, ets:lookup_element(Cnt, claim, 2)),
    %% no state row is created by a bare keepalive ping
    ?assertEqual([], ets:lookup(state_tab(PK, DN), {PK, DN})),
    emqx_bcast:unregister_device(PK, DN, self()).

-doc "A capped first ping saves the subscriptions observed after plugin startup.".
t_ping_keeps_first_observation(_Config) ->
    PK = <<"P1">>,
    DN = <<"first_ping">>,
    Shard = emqx_bcast_pull_shard:shard_of(PK, DN),
    Name = emqx_bcast_pull_shard:shard_name(Shard),
    Cnt = emqx_bcast_pull_shard:tab(Shard, bcast_pull_counters),
    Claim0 = ets:lookup_element(Cnt, claim, 2),
    meck:new(emqx_broker, [passthrough, no_link]),
    try
        meck:expect(emqx_broker, subscriptions, fun(_) -> [{<<"tpl">>, #{qos => 1}}] end),
        true = ets:insert(Cnt, {claim, ?CLAIM_ROUND_CAP}),
        gen_server:cast(Name, {ping, DN, self(), PK}),
        _ = sys:get_state(Name),
        ?assertEqual(undefined, row_claim_of(PK, DN)),
        ?assertMatch([{<<"tpl">>, 1, At}] when is_integer(At), row_topics_of(PK, DN))
    after
        cleanup_row(PK, DN),
        emqx_bcast:unregister_device(PK, DN, self()),
        true = ets:insert(Cnt, {claim, Claim0}),
        meck:unload(emqx_broker)
    end.

-doc "A capped claim resumes when capacity returns, before the five-second sweep.".
t_pull_claim_resumes_below_cap(_Config) ->
    PK = <<"PCAPRETRY">>,
    DN = <<"DCAPRETRY">>,
    Shard = emqx_bcast_pull_shard:shard_of(PK, DN),
    Cnt = emqx_bcast_pull_shard:tab(Shard, bcast_pull_counters),
    %% The pid the retry has to survive: a sweep that dies on the mark drops
    %% the shard's whole row table, which clears the mark as well, so the
    %% assertion below would pass for the wrong reason without this.
    PrePid = whereis(emqx_bcast_pull_shard:shard_name(Shard)),
    _ = emqx_bcast:register_device(PK, DN, self()),
    %% Saturate the cap so the subscribe claim has to be refused.
    true = ets:insert(Cnt, {claim, ?CLAIM_ROUND_CAP}),
    emqx_bcast_pull_shard:cast_client(PK, DN, {topic_added, DN, self(), PK, <<"#">>, 1}),
    _ = sys:get_state(emqx_bcast_pull_shard:shard_name(Shard)),
    %% Refused, but remembered on the row itself: no round was opened, and the
    %% client carries the deferred-claim mark the sweep will revisit. The row
    %% is created here on purpose - a refused round writes none, so a mark in a
    %% separate table would be the only trace of the client, and that table
    %% could fill up and drop it.
    ?assert(is_integer(rearm_at_of(PK, DN))),
    ?assertEqual(undefined, row_claim_of(PK, DN)),
    ?assert(row_window_empty(PK, DN)),
    true = ets:update_element(
        state_tab(PK, DN),
        {PK, DN},
        {
            #bcast_client_state.rearm_at, {erlang:system_time(millisecond), residual}
        }
    ),
    emqx_bcast_pull_shard:cast_client(PK, DN, {topic_added, DN, self(), PK, <<"#">>, 1}),
    _ = sys:get_state(emqx_bcast_pull_shard:shard_name(Shard)),
    true = ets:insert(Cnt, {claim, 0}),
    ?assert(wait_until_soon(fun() -> rearm_at_of(PK, DN) =:= undefined end, 200)),
    _ = sys:get_state(emqx_bcast_pull_shard:shard_name(Shard)),
    ?assertEqual(PrePid, whereis(emqx_bcast_pull_shard:shard_name(Shard))),
    cleanup_row(PK, DN),
    emqx_bcast:unregister_device(PK, DN, self()).

-doc "The pre-commit subscribe hook arms the client before its filter is\n"
"committed, so a claim round that reaches the core inside that window sees no\n"
"matching subscription and comes back no_more, clearing the round. The\n"
"post-commit topic_added hook is the first point where the filter is visible,\n"
"so it must re-arm an idle client - otherwise that client's queued backlog\n"
"waits for TTL.".
t_pull_topic_added_rearms_idle_client(_Config) ->
    PK = <<"PTOPICARM">>,
    DN = <<"DTOPICARM">>,
    Shard = emqx_bcast_pull_shard:shard_of(PK, DN),
    _ = emqx_bcast:register_device(PK, DN, self()),
    %% The stranded state a no_more round leaves behind: a row with an empty
    %% window, no claim round and no cached filter.
    ets:insert(state_tab(PK, DN), #bcast_client_state{
        key = {PK, DN},
        product_key = PK,
        clientid = DN,
        pid = self(),
        topics = []
    }),
    emqx_bcast_pull_shard:cast_client(PK, DN, {topic_added, DN, self(), PK, <<"tpl">>, 1}),
    _ = sys:get_state(emqx_bcast_pull_shard:shard_name(Shard)),
    %% The round is opened again now that the filter is cached.
    ?assertNotEqual(undefined, row_claim_of(PK, DN)),
    cleanup_row(PK, DN),
    emqx_bcast:unregister_device(PK, DN, self()).

-doc "A late subscription event from the previous connection must not adopt\n"
"its PID back over the current generation. The registry is the ownership\n"
"authority for these non-lifecycle events.".
t_pull_stale_topic_added_does_not_roll_back_generation(_Config) ->
    PK = <<"PSTALETOPIC">>,
    DN = <<"DSTALETOPIC">>,
    Self = self(),
    Shard = emqx_bcast_pull_shard:shard_of(PK, DN),
    OldPid = spawn(fun() ->
        receive
            stop -> ok
        end
    end),
    try
        _ = emqx_bcast:register_device(PK, DN, Self),
        ets:insert(emqx_bcast_pull_shard:tab(Shard, bcast_client_state), #bcast_client_state{
            key = {PK, DN},
            product_key = PK,
            clientid = DN,
            pid = Self,
            topics = [{<<"keep">>, 1}]
        }),
        emqx_bcast_pull_shard:cast_client(
            PK, DN, {topic_added, DN, OldPid, PK, <<"stale">>, 1}
        ),
        _ = sys:get_state(emqx_bcast_pull_shard:shard_name(Shard)),
        #bcast_client_state{
            pid = CurrentPid,
            topics = StaleTopics,
            claim = StaleClaim
        } = row_lookup(PK, DN),
        ?assertEqual(Self, CurrentPid),
        ?assertEqual([{<<"keep">>, 1}], StaleTopics),
        ?assertEqual(undefined, StaleClaim),
        emqx_bcast_pull_shard:cast_client(
            PK, DN, {topic_added, DN, Self, PK, <<"fresh">>, 1}
        ),
        _ = sys:get_state(emqx_bcast_pull_shard:shard_name(Shard)),
        #bcast_client_state{pid = Self, topics = FreshTopics} = row_lookup(PK, DN),
        ?assert(lists:keymember(<<"fresh">>, 1, FreshTopics))
    after
        cleanup_row(PK, DN),
        emqx_bcast:unregister_device(PK, DN, Self),
        exit(OldPid, kill)
    end.

-doc "A client that connected before the plugin started has no registry entry.\n"
"A later session.subscribed event must be validated against the local channel\n"
"and must create the row and claim immediately instead of waiting for ping.".
t_pull_topic_added_arms_client_missing_from_registry(_Config) ->
    PK = <<"PTOPICNOREG">>,
    DN = <<"DTOPICNOREG">>,
    Self = self(),
    Shard = emqx_bcast_pull_shard:shard_of(PK, DN),
    ok = emqx_bcast:unregister_device(PK, DN, Self),
    meck:new(emqx_cm, [passthrough, no_link]),
    try
        mock_local_channel(PK, DN, Self),
        ?assertEqual({error, not_found}, emqx_bcast:lookup_device({PK, DN})),
        ?assertEqual([], ets:lookup(state_tab(PK, DN), {PK, DN})),
        emqx_bcast_pull_shard:cast_client(
            PK, DN, {topic_added, DN, Self, PK, <<"topic/no-registry">>, 1}
        ),
        _ = sys:get_state(emqx_bcast_pull_shard:shard_name(Shard)),
        ?assertEqual({ok, Self}, emqx_bcast:lookup_device({PK, DN})),
        #bcast_client_state{pid = Self, topics = Topics, claim = Claim} = row_lookup(PK, DN),
        ?assert(lists:keymember(<<"topic/no-registry">>, 1, Topics)),
        ?assertNotEqual(undefined, Claim)
    after
        meck:unload(emqx_cm),
        cleanup_row(PK, DN),
        emqx_bcast:unregister_device(PK, DN, Self)
    end.

-doc "When a row still names an old PID but the registry is empty, a current\n"
"subscription event may safely advance the generation after local-channel and\n"
"product validation.".
t_pull_topic_added_adopts_verified_generation_without_registry(_Config) ->
    PK = <<"PTOPICOLDNOREG">>,
    DN = <<"DTOPICOLDNOREG">>,
    Self = self(),
    Shard = emqx_bcast_pull_shard:shard_of(PK, DN),
    OldPid = spawn(fun() ->
        receive
            stop -> ok
        end
    end),
    ok = emqx_bcast:unregister_device(PK, DN, Self),
    ets:insert(state_tab(PK, DN), #bcast_client_state{
        key = {PK, DN},
        product_key = PK,
        clientid = DN,
        pid = OldPid,
        topics = [{<<"old">>, 1}]
    }),
    meck:new(emqx_cm, [passthrough, no_link]),
    try
        mock_local_channel(PK, DN, Self),
        emqx_bcast_pull_shard:cast_client(
            PK, DN, {topic_added, DN, Self, PK, <<"topic/new">>, 1}
        ),
        _ = sys:get_state(emqx_bcast_pull_shard:shard_name(Shard)),
        ?assertEqual({ok, Self}, emqx_bcast:lookup_device({PK, DN})),
        #bcast_client_state{pid = Self, topics = Topics} = row_lookup(PK, DN),
        ?assert(lists:keymember(<<"topic/new">>, 1, Topics))
    after
        meck:unload(emqx_cm),
        cleanup_row(PK, DN),
        emqx_bcast:unregister_device(PK, DN, Self),
        exit(OldPid, kill)
    end.

with_online_device(PK, DN, Fun) ->
    Self = self(),
    meck:new(emqx_cm, [passthrough, no_link]),
    try
        mock_local_channel(PK, DN, Self),
        meck:expect(emqx_cm, lookup_channels, fun
            (ClientId) when ClientId =:= DN -> [Self];
            (ClientId) -> meck:passthrough([ClientId])
        end),
        _ = emqx_bcast:register_device(PK, DN, Self),
        Fun(emqx_bcast_pull_shard:shard_of(PK, DN))
    after
        meck:unload(emqx_cm),
        cleanup_row(PK, DN),
        emqx_bcast:unregister_device(PK, DN, Self)
    end.

mock_local_channel(PK, DN, Pid) ->
    meck:expect(emqx_cm, is_channel_connected, fun(P) -> P =:= Pid end),
    meck:expect(emqx_cm, lookup_channels, fun
        (local, ChannelClientId) when ChannelClientId =:= DN -> [Pid];
        (Scope, ClientId) -> meck:passthrough([Scope, ClientId])
    end),
    meck:expect(emqx_cm, get_chan_info, fun
        (ChannelClientId, ChannelPid) when ChannelClientId =:= DN, ChannelPid =:= Pid ->
            #{clientinfo => #{client_attrs => #{<<"tns">> => PK}}};
        (ClientId, ChannelPid) ->
            meck:passthrough([ClientId, ChannelPid])
    end).

-doc "A claim round answered no_more must re-arm the client when the core\n"
"reports that entries are still waiting: no_more is not only the drained\n"
"answer, it is also what the core says while the entries are there and\n"
"merely not claimable yet (subscription not visible to the core when the\n"
"round ran, replication lag, a blocked head cycling). A drained answer\n"
"(residual 0) must not queue anything, or every device that finishes its\n"
"backlog would add a pointless retry.".
t_pull_no_more_residual_rearms_only_when_entries_remain(_Config) ->
    PK = <<"PNOMORER">>,
    DN1 = <<"DNOMORER1">>,
    DN2 = <<"DNOMORER2">>,
    Shard = emqx_bcast_pull_shard:shard_of(PK, DN1),
    Name = emqx_bcast_pull_shard:shard_name(Shard),
    %% Residual > 0: the round is cleared and the client row marked for the
    %% bounded sweep retry.
    Tag1 = 424242,
    seed_claim_row(PK, DN1, Tag1, erlang:system_time(millisecond), Shard),
    gen_server:cast(Name, {deliver_results, [{DN1, {no_more, 1}}], [{DN1, Tag1, PK}]}),
    _ = sys:get_state(Name),
    ?assertEqual(undefined, row_claim_of(PK, DN1)),
    ?assert(is_integer(rearm_at_of(PK, DN1))),
    %% Residual 0: the drained answer, which must not mark the client.
    Tag2 = 424243,
    seed_claim_row(PK, DN2, Tag2, erlang:system_time(millisecond), Shard),
    gen_server:cast(Name, {deliver_results, [{DN2, {no_more, 0}}], [{DN2, Tag2, PK}]}),
    _ = sys:get_state(Name),
    ?assertEqual(undefined, row_claim_of(PK, DN2)),
    ?assertEqual(undefined, rearm_at_of(PK, DN2)),
    cleanup_row(PK, DN1),
    cleanup_row(PK, DN2).

-doc "Replacing a subscription releases the old claim and waits for ping to pull the next batch.".
t_pull_replaced_subscription(_Config) ->
    PK = <<"P1">>,
    DN = <<"replace_filter">>,
    End = emqx_bcast_utils:now_sec() - 1,
    Tag = 424245,
    #bcast_msg{delivery_id = OldDid} = expiry_fixture(DN, End),
    {ok, [Old]} = expiry_claim(DN, [{<<"tpl">>, 1, End - 1}], Tag),
    #bcast_msg{delivery_id = Next} = expiry_fixture(DN, End + 60),
    with_online_device(PK, DN, fun(Shard) ->
        Name = emqx_bcast_pull_shard:shard_name(Shard),
        seed_claim_row(PK, DN, Tag, erlang:system_time(millisecond), Shard),
        gen_server:cast(Name, {topic_added, DN, self(), PK, <<"tpl">>, 1, End - 1}),
        gen_server:cast(Name, {topic_removed, DN, self(), PK, <<"tpl">>}),
        gen_server:cast(Name, {topic_added, DN, self(), PK, <<"tpl">>, 1, End}),
        gen_server:cast(Name, {deliver_results, [{DN, {ok, [Old]}}], [{DN, Tag, PK}]}),
        ?assert(
            wait_until(
                fun() ->
                    {ok, Entries} = emqx_bcast_storage:get_device_delivery_entries({PK, DN}),
                    lists:member({OldDid, stored}, Entries)
                end,
                40
            )
        ),
        assert_delivery_after_ping(PK, DN, Name, Next)
    end).

-doc "A subscription that overlaps an empty claim waits for ping before pulling during grace.".
t_pull_subscribe_during_claim(_Config) ->
    PK = <<"P1">>,
    DN = <<"subscribe">>,
    End = emqx_bcast_utils:now_sec() - 1,
    #bcast_msg{delivery_id = Did} = expiry_fixture(DN, End),
    with_online_device(PK, DN, fun(Shard) ->
        Name = emqx_bcast_pull_shard:shard_name(Shard),
        Tag = 424244,
        seed_claim_row(PK, DN, Tag, erlang:system_time(millisecond), Shard),
        gen_server:cast(Name, {topic_added, DN, self(), PK, <<"tpl">>, 1, End - 1}),
        gen_server:cast(Name, {deliver_results, [{DN, {no_more, 0}}], [{DN, Tag, PK}]}),
        assert_delivery_after_ping(PK, DN, Name, Did)
    end).

assert_delivery_after_ping(PK, DN, Name, Did) ->
    ?assert(wait_until(fun() -> row_claim_of(PK, DN) =:= undefined end, 40)),
    receive
        #deliver{message = #message{id = Id}} -> ct:fail({delivered_before_ping, Id})
    after 100 -> ok
    end,
    ?assertMatch(#bcast_client_state{claim = undefined, inflight = []}, row_lookup(PK, DN)),
    gen_server:cast(Name, {ping, DN, self(), PK}),
    assert_delivery(Did).

-doc "A subscription received during ACK processing waits for confirmation to refill the window.".
t_pull_subscribe_during_ack(_Config) ->
    PK = <<"P1">>,
    DN = <<"subscribe_ack">>,
    Old = emqx_bcast_utils:gen_guid(),
    #bcast_msg{delivery_id = Did} = expiry_fixture(DN, emqx_bcast_utils:now_sec() + 60),
    with_online_device(PK, DN, fun(Shard) ->
        Name = emqx_bcast_pull_shard:shard_name(Shard),
        seed_window(PK, DN, Old, true),
        gen_server:cast(Name, {topic_added, DN, self(), PK, <<"tpl">>, 1}),
        _ = sys:get_state(Name),
        ?assertEqual(undefined, row_claim_of(PK, DN)),
        gen_server:cast(Name, {ack_applied_batch, [{DN, PK, Old, false}]}),
        assert_delivery(Did)
    end).

-doc "Releasing a stale subscription snapshot before sending does not count as a delivery attempt.".
t_pull_unsent_tag_release(_Config) ->
    DN = <<"release_sub">>,
    Topics = [{<<"tpl">>, 1}],
    #bcast_msg{delivery_id = Did} = expiry_fixture(DN, emqx_bcast_utils:now_sec() + 60),
    {ok, [#{attempt := 1}]} = expiry_claim(DN, Topics, 41),
    ok = emqx_bcast_index_owner:release_client_claims_sync([{<<"P1">>, DN, 41}]),
    ?assertMatch({ok, [#{delivery_id := Did, attempt := 1}]}, expiry_claim(DN, Topics, 42)).

-doc "A worker cannot use the previous session's claim for a newly registered channel.".
t_pull_takeover_during_commit(_Config) ->
    PK = <<"P1">>,
    DN = <<"takeover_commit">>,
    #{delivery_id := Did} = Claim = create_tagged_claim(PK, DN, 123),
    with_online_device(PK, DN, fun(Shard) ->
        %% Registration has advanced to self(), while adoption of the new row is pending.
        ok = seed_claim_row(PK, DN, 123, erlang:system_time(millisecond), Shard),
        Old = whereis(emqx_bcast_pull_shard:shard_name(Shard)),
        true = ets:update_element(state_tab(PK, DN), {PK, DN}, {#bcast_client_state.pid, Old}),
        ok = sys:suspend(Old),
        try
            ok = emqx_bcast_pull_shard:do_commit_deliveries(Shard, [
                {DN, {ok, [Claim]}, {DN, 123, PK}}
            ]),
            true = ets:update_element(state_tab(PK, DN), {PK, DN}, [
                {#bcast_client_state.pid, self()}, {#bcast_client_state.rearm_at, await_ping}
            ])
        after
            ok = sys:resume(Old)
        end,
        _ = sys:get_state(Old),
        ?assertMatch(
            #bcast_client_state{rearm_at = await_ping, claim = undefined}, row_lookup(PK, DN)
        ),
        receive
            #deliver{message = #message{id = Did}} -> ct:fail(sent_to_new_channel)
        after 0 -> ok
        end,
        wait_stored(PK, DN, Did)
    end).

-doc "The next sweep retries a stale claim when the release worker is unavailable.".
t_pull_stale_release_pool_unavailable(_Config) ->
    check_release_retry(sweep).

-doc "A failed claim result remains recoverable if its release task is refused.".
t_pull_failed_release_pool_unavailable(_Config) ->
    check_release_retry(result).

-doc "A restart that fails to submit a release leaves a retry for the client.".
t_pull_restart_release_pool_unavailable(_Config) ->
    check_release_retry(restart).

check_release_retry(Source) ->
    PK = <<"P1">>,
    DN = atom_to_binary(Source),
    Tag = 31371,
    #{delivery_id := Did} = create_tagged_claim(PK, DN, Tag),
    with_online_device(PK, DN, fun(Shard) ->
        Name = emqx_bcast_pull_shard:shard_name(Shard),
        Pid = whereis(Name),
        Parent = self(),
        Reject = fun
            (emqx_bcast_pull_worker_pool, _) when self() =:= Pid ->
                Parent ! release_refused,
                {error, pool_unavailable};
            (Pool, Work) ->
                meck:passthrough([Pool, Work])
        end,
        emqx_common_test_helpers:with_mock(emqx_bcast_utils, submit_pool, Reject, fun() ->
            Ts = erlang:system_time(millisecond) - 20000,
            ok = seed_claim_row(PK, DN, Tag, Ts, Shard),
            true = ets:update_element(
                state_tab(PK, DN), {PK, DN}, {#bcast_client_state.topics, [{<<"tpl">>, 1}]}
            ),
            Marks = [{DN, Tag, PK}],
            case Source of
                sweep -> sweep_once(Name);
                result -> gen_server:cast(Name, {deliver_results, [], Marks});
                restart -> gen_server:cast(Name, {worker_pools_restarted, Marks})
            end,
            _ = sys:get_state(Name),
            receive
                release_refused -> ok
            after 0 -> ct:fail(missing_release)
            end
        end),
        Name ! flush_releases,
        _ = sys:get_state(Name),
        sweep_once(Name),
        assert_delivery(Did)
    end).

-doc "A channel lost before the send leaves the first actual attempt at one.".
t_pull_unsent_window_release(_Config) ->
    check_failed_send(stale).

-doc "A send failure still releases the original claim after disconnect removed its window.".
t_pull_send_failure_after_disconnect(_Config) ->
    check_failed_send(disconnected).

-doc "A delayed send failure cannot revoke the next session's window for the same delivery.".
t_pull_send_failure_after_reconnect(_Config) ->
    check_failed_send(reconnected).

check_failed_send(Phase) ->
    PK = <<"P1">>,
    DN = atom_to_binary(Phase),
    Shard = emqx_bcast_pull_shard:shard_of(PK, DN),
    Name = emqx_bcast_pull_shard:shard_name(Shard),
    #{delivery_id := Did} = Claim = create_tagged_claim(PK, DN, 123),
    Client = self(),
    New = spawn(fun() ->
        receive
            stop -> ok
        end
    end),
    _ = emqx_bcast:register_device(PK, DN, Client),
    Check = fun
        (Pid) when Pid =:= Client ->
            ?assertMatch(#bcast_client_state{inflight = [{Did, _}]}, row_lookup(PK, DN)),
            case Phase of
                stale ->
                    ok;
                _ ->
                    gen_server:cast(Name, {client_disconnected, DN, Client, PK}),
                    _ = sys:get_state(Name),
                    ?assertEqual(undefined, row_lookup(PK, DN))
            end,
            case Phase of
                reconnected ->
                    [{DN, {ok, [#{delivery_id := Did}]}}] = emqx_bcast_storage:claim_want_next_batch(
                        [
                            #{
                                clientid => DN,
                                product_key => PK,
                                topics => [{<<"tpl">>, 1}],
                                restage => true,
                                claim_tag => 124
                            }
                        ]
                    ),
                    seed_window(PK, DN, Did, false),
                    ets:update_element(state_tab(PK, DN), {PK, DN}, {#bcast_client_state.pid, New});
                _ ->
                    ok
            end,
            Client ! {failed_send_checked, Phase},
            false;
        (Pid) ->
            meck:passthrough([Pid])
    end,
    try
        emqx_common_test_helpers:with_mock(emqx_cm, is_channel_connected, Check, fun() ->
            commit_test_claim(PK, DN, Shard, Claim),
            ?assert(meck:validate(emqx_cm)),
            receive
                {failed_send_checked, Phase} -> ok
            after 0 -> ct:fail(missing_send_check)
            end
        end),
        Name ! flush_releases,
        _ = sys:get_state(Name),
        case Phase of
            reconnected ->
                ?assertMatch(
                    #bcast_client_state{pid = New, inflight = [{Did, _}]}, row_lookup(PK, DN)
                ),
                ?assertMatch(
                    {ok, [{Did, {pending, _, 124}}]},
                    emqx_bcast_index_owner:device_delivery_entries({PK, DN})
                );
            _ ->
                wait_stored(PK, DN, Did),
                ?assertMatch({ok, [#{attempt := 1}]}, expiry_claim(DN, [{<<"tpl">>, 1}], 125))
        end
    after
        New ! stop,
        cleanup_row(PK, DN),
        emqx_bcast:unregister_device(PK, DN, Client)
    end.

wait_stored(PK, DN, Did) ->
    ?assert(
        wait_until(
            fun() ->
                emqx_bcast_index_owner:device_delivery_entries({PK, DN}) =:=
                    {ok, [{Did, stored}]}
            end,
            40
        )
    ).

-doc "A released claim stays behind earlier messages when a subscription expands.".
t_pull_unsent_fifo(_Config) ->
    DN = <<"unsent_fifo">>,
    #bcast_msg{delivery_id = First} = Row = expiry_fixture(DN, emqx_bcast_utils:now_sec() + 60),
    [Second] = append_copies(DN, Row#bcast_msg{topic_template = <<"other">>}, 1),
    {ok, [#{delivery_id := Second}]} = expiry_claim(DN, [{<<"other">>, 1}], 41),
    ok = emqx_bcast_index_owner:release_client_claims_sync([{<<"P1">>, DN, 41}]),
    ?assertMatch({ok, [#{delivery_id := First}]}, expiry_claim(DN, [{<<"#">>, 1}], 42)).

-doc "A retry blocked by a lost release continues after cleanup without a new publish.".
t_pull_lost_release_during_grace(_Config) ->
    PK = <<"P1">>,
    DN = <<"lost_release">>,
    Now = emqx_bcast_utils:now_sec(),
    with_cleanup_paused(fun() ->
        Old = expiry_fixture(DN, Now + 60),
        {ok, [_]} = expiry_claim(DN, [{<<"tpl">>, 1}], 42),
        #bcast_msg{delivery_id = Next} = expiry_fixture(DN, Now + 60),
        ok = mnesia:dirty_write(Old#bcast_msg{expires_at = Now - 61}),
        with_online_device(PK, DN, fun(Shard) ->
            Name = emqx_bcast_pull_shard:shard_name(Shard),
            %% The pull worker has dropped its mark but the core still owns the old claim.
            true = ets:insert(state_tab(PK, DN), #bcast_client_state{
                key = {PK, DN},
                product_key = PK,
                clientid = DN,
                pid = self(),
                topics = [{<<"tpl">>, 1, Now - 62}]
            }),
            gen_server:cast(Name, {retry_client, DN, PK}),
            ?assert(wait_until(fun() -> is_integer(rearm_at_of(PK, DN)) end, 30)),
            ok = emqx_bcast_storage:cleanup_expired(),
            sweep_once(Name),
            assert_delivery(Next)
        end)
    end).

-doc "A lost claim result cannot block a publish waiting for the same device.".
t_pull_lost_result_wakeup(_Config) ->
    PK = <<"P1">>,
    DN = <<"lost_wake">>,
    Now = emqx_bcast_utils:now_sec(),
    #bcast_msg{delivery_id = Did} = expiry_fixture(DN, Now + 60),
    with_online_device(PK, DN, fun(Shard) ->
        Name = emqx_bcast_pull_shard:shard_name(Shard),
        seed_restage_claim_row(PK, DN, 424244, erlang:system_time(millisecond) - 20000, Shard),
        trigger_publish(PK, DN, Name, Now),
        sweep_once(Name),
        assert_delivery(Did)
    end).

-doc "The sweep releases a claim invalidated by an unsubscribe even if its result never arrives.".
t_pull_lost_result_unsubscribed(_Config) ->
    PK = <<"P1">>,
    DN = <<"lost_unsub">>,
    Tag = 31373,
    #{delivery_id := Did} = create_tagged_claim(PK, DN, Tag),
    with_online_device(PK, DN, fun(Shard) ->
        Name = emqx_bcast_pull_shard:shard_name(Shard),
        Ts = erlang:system_time(millisecond),
        seed_claim_row(PK, DN, Tag, Ts, Shard),
        gen_server:cast(Name, {topic_added, DN, self(), PK, <<"tpl">>, 1}),
        gen_server:cast(Name, {topic_removed, DN, self(), PK, <<"tpl">>}),
        _ = sys:get_state(Name),
        ?assertEqual({Tag, {stale, Ts}}, row_claim_of(PK, DN)),
        true = ets:update_element(
            state_tab(PK, DN),
            {PK, DN},
            {#bcast_client_state.claim, {Tag, {stale, Ts - 20000}}}
        ),
        sweep_once(Name),
        wait_stored(PK, DN, Did),
        ?assertNotMatch({Tag, _}, row_claim_of(PK, DN))
    end).

-doc "A disconnect before the send worker starts releases the unsent claim.".
t_pull_disconnect_before_send(_Config) ->
    check_unsent_cleanup(disconnect).

-doc "The channel monitor releases an unsent claim when no disconnect hook runs.".
t_pull_down_before_send(_Config) ->
    check_unsent_cleanup(down).

check_unsent_cleanup(Event) ->
    PK = <<"P1">>,
    DN = atom_to_binary(Event),
    Tag = 31376,
    #{delivery_id := Did, attempt := 1} = create_tagged_claim(PK, DN, Tag),
    Shard = emqx_bcast_pull_shard:shard_of(PK, DN),
    Name = emqx_bcast_pull_shard:shard_name(Shard),
    Client = spawn(fun() ->
        receive
            stop -> ok
        end
    end),
    try
        gen_server:cast(Name, {client_connected, DN, Client, PK}),
        _ = sys:get_state(Name),
        true = ets:update_element(
            state_tab(PK, DN),
            {PK, DN},
            {#bcast_client_state.claim, {Tag, erlang:system_time(millisecond)}}
        ),
        case Event of
            disconnect -> gen_server:cast(Name, {client_disconnected, DN, Client, PK});
            down -> Client ! stop
        end,
        wait_stored(PK, DN, Did),
        ?assertEqual(undefined, row_lookup(PK, DN)),
        ?assertMatch(
            {ok, [#{delivery_id := Did, attempt := 1}]}, expiry_claim(DN, [{<<"tpl">>, 1}], Tag + 1)
        )
    after
        Client ! stop
    end.

-doc "A new publish wakes the device even if an older claim returns only expired entries.".
t_pull_publish_during_claim(_Config) ->
    pull_wakeup(publish).

-doc "A publish after the core applies PUBACK wakes the device on confirmation.".
t_pull_publish_during_ack(_Config) ->
    pull_wakeup(ack).

-doc "Duplicate ACK confirmation also consumes an overlapping publish trigger.".
t_pull_publish_during_duplicate_ack(_Config) ->
    pull_wakeup(duplicate).

pull_wakeup(Event) ->
    PK = <<"P1">>,
    DN = atom_to_binary(Event),
    Now = emqx_bcast_utils:now_sec(),
    #bcast_msg{delivery_id = Did} = expiry_fixture(DN, Now + 60),
    with_online_device(PK, DN, fun(Shard) ->
        Name = emqx_bcast_pull_shard:shard_name(Shard),
        Result = seed_pending_result(Event, PK, DN, Shard),
        trigger_publish(PK, DN, Name, Now),
        gen_server:cast(Name, Result),
        assert_delivery(Did)
    end).

seed_pending_result(publish, PK, DN, Shard) ->
    Tag = 424244,
    seed_restage_claim_row(PK, DN, Tag, erlang:system_time(millisecond), Shard),
    {deliver_results, [{DN, {no_more, 0, restage_acked}}], [{DN, Tag, PK}]};
seed_pending_result(Event, PK, DN, _Shard) ->
    Old = emqx_bcast_utils:gen_guid(),
    seed_window(PK, DN, Old, true),
    Ack =
        case Event of
            ack -> Old;
            duplicate -> {duplicate, Old}
        end,
    {ack_applied_batch, [{DN, PK, Ack, false}]}.

trigger_publish(PK, DN, Name, Now) ->
    true = ets:update_element(
        state_tab(PK, DN),
        {PK, DN},
        {#bcast_client_state.topics, [{<<"tpl">>, 1, Now}]}
    ),
    gen_server:cast(Name, {qos1_core_trigger, PK, [DN], <<"tpl">>}).

-doc "A restage marker can only be cleared when the core acknowledges the\n"
"capability. An older core ignores the restage request and may still hold the\n"
"previous generation's in-flight claim; its ordinary no_more must keep the\n"
"marker for the sweep until the claim lease is reclaimed.".
t_pull_legacy_no_more_preserves_restage(_Config) ->
    PK = <<"PRESTAGEACK">>,
    [DN1, DN2] = same_shard_dns(PK, 7, 2),
    Shard = emqx_bcast_pull_shard:shard_of(PK, DN1),
    Name = emqx_bcast_pull_shard:shard_name(Shard),
    Tag1 = 515151,
    seed_restage_claim_row(
        PK, DN1, Tag1, erlang:system_time(millisecond), Shard
    ),
    gen_server:cast(
        Name,
        {
            deliver_results, [{DN1, {no_more, 0}}], [{DN1, Tag1, PK}]
        }
    ),
    _ = sys:get_state(Name),
    ?assertEqual(undefined, row_claim_of(PK, DN1)),
    ?assertMatch(
        #bcast_client_state{rearm_at = {_, restage}},
        row_lookup(PK, DN1)
    ),
    Tag2 = 515152,
    seed_restage_claim_row(
        PK, DN2, Tag2, erlang:system_time(millisecond), Shard
    ),
    gen_server:cast(
        Name,
        {
            deliver_results, [{DN2, {no_more, 0, restage_acked}}], [{DN2, Tag2, PK}]
        }
    ),
    _ = sys:get_state(Name),
    ?assertEqual(undefined, row_claim_of(PK, DN2)),
    ?assertEqual(undefined, rearm_at_of(PK, DN2)),
    cleanup_row(PK, DN1),
    cleanup_row(PK, DN2).

-doc "The periodic sweep must survive the deferred-claim mark it is draining:\n"
"the deferred round is refused or refused-empty on the ordinary paths, so this\n"
"mark is what a backlog relies on after a lost wakeup, and the sweep is the\n"
"only thing that revisits it. A sweep that raises on the mark kills the shard\n"
"and drops every row it holds - the client state, its window and the mark - so\n"
"the retry must leave the same shard process running.".
t_deferred_claim_sweep_survives_the_mark_it_drains(_Config) ->
    PK = <<"PSWEEPR">>,
    DN = <<"DSWEEPR">>,
    Shard = emqx_bcast_pull_shard:shard_of(PK, DN),
    Name = emqx_bcast_pull_shard:shard_name(Shard),
    PrePid = whereis(Name),
    %% A round answered no_more with a residual: entries are still queued at the
    %% core but were not claimable when the round ran.
    Tag = 424244,
    seed_claim_row(PK, DN, Tag, erlang:system_time(millisecond), Shard),
    gen_server:cast(Name, {deliver_results, [{DN, {no_more, 1}}], [{DN, Tag, PK}]}),
    _ = sys:get_state(Name),
    ?assertEqual(undefined, row_claim_of(PK, DN)),
    ?assert(is_integer(rearm_at_of(PK, DN))),
    %% The sweep retries the marked client and clears the mark. The device is
    %% not registered here, so reclaim_online/4 drops it without core traffic;
    %% the mark is cleared either way, and only a shard that stayed up can
    %% still hold the row afterwards.
    ?assert(wait_until(fun() -> rearm_at_of(PK, DN) =:= undefined end, 240)),
    _ = sys:get_state(Name),
    ?assertEqual(PrePid, whereis(Name)),
    cleanup_row(PK, DN).

-doc "The periodic sweep guards only error:badarg, so anything else it can run\n"
"into - a term in the row table that is not a client state, a bug in the\n"
"deferred-claim retry it ends with - takes the shard down together with the\n"
"client state of its whole partition, and every mark in it. The sweep has to\n"
"report the failure and leave its shard serving: the state it already applied\n"
"stays, and the next pass (with the bad row gone) drains what this one could\n"
"not.".
t_sweep_survives_an_unexpected_error(_Config) ->
    PK = <<"PSWEEPGUARD">>,
    DN = <<"DSWEEPGUARD">>,
    Shard = emqx_bcast_pull_shard:shard_of(PK, DN),
    Name = emqx_bcast_pull_shard:shard_name(Shard),
    Tab = emqx_bcast_pull_shard:tab(Shard, bcast_client_state),
    PrePid = whereis(Name),
    %% The fold matches client states, so any other term in this table reaches
    %% the sweep as a function_clause. Keyed apart from the client below, so it
    %% is only the fold that trips over it.
    BogusKey = {<<"PSWEEPGUARDBOGUS">>, <<"DSWEEPGUARDBOGUS">>},
    true = ets:insert(Tab, {bcast_client_state, BogusKey}),
    %% A deferred-claim mark for the sweep to drain once the bad row is gone.
    Tag = 424245,
    seed_claim_row(PK, DN, Tag, erlang:system_time(millisecond), Shard),
    gen_server:cast(Name, {deliver_results, [{DN, {no_more, 1}}], [{DN, Tag, PK}]}),
    _ = sys:get_state(Name),
    ?assertEqual(undefined, row_claim_of(PK, DN)),
    ?assert(is_integer(rearm_at_of(PK, DN))),
    Reports = emqx_cth_log_capture:capture(fun() ->
        sweep_once(Name),
        %% Barrier: the sweep has finished when the shard answers this.
        _ = catch sys:get_state(Name)
    end),
    ?assertEqual(PrePid, whereis(Name)),
    ?assert(
        lists:any(
            fun(R) -> maps:get(msg, R, undefined) =:= "bcast_sweep_stale_marks_failed" end,
            Reports
        )
    ),
    %% Alive is not enough: with the bad row gone the mark this pass could not
    %% drain must still be drained by a later one, which only a working sweep
    %% and an intact row table can do.
    true = ets:delete(Tab, BogusKey),
    ?assert(wait_until(fun() -> rearm_at_of(PK, DN) =:= undefined end, 240)),
    _ = sys:get_state(Name),
    ?assertEqual(PrePid, whereis(Name)),
    cleanup_row(PK, DN).

-doc "The QoS0 auto-ack path counts delivered/auto_acked locally and never\n"
"touches acked (no client PUBACK); the pull ack entry point forwards it and\n"
"the core-applied confirmation (or its absence) decides advancement.".
t_metrics_auto_ack_path_counts_local(_Config) ->
    PK = <<"PAUTO_LOCAL">>,
    DN = <<"DAUTO_LOCAL">>,
    Did = emqx_bcast_utils:gen_guid(),
    D0 = metric(<<"batch_pub_qos1_delivered">>),
    A0 = metric(<<"batch_pub_qos1_auto_acked">>),
    ACK0 = metric(<<"batch_pub_qos1_acked">>),
    R0 = metric(<<"batch_pub_qos1_redelivered">>),
    %% The send path only fires for the channel that currently holds the client
    %% (see t_qos0_auto_ack_skips_a_stale_channel); this case is about the
    %% counters, so make this process the holder.
    ok = meck:new(emqx_cm, [passthrough, no_link]),
    try
        meck:expect(emqx_cm, is_channel_connected, fun(_) -> true end),
        ok = meck:expect(emqx_cm, lookup_channels, fun(_ClientId) -> [self()] end),
        ok = emqx_bcast_pull_shard:do_deliver_qos0_and_ack(
            DN, self(), <<"tpl">>, <<"auto payload">>, Did, PK, 1
        )
    after
        meck:unload(emqx_cm)
    end,
    ?assert(wait_metric(<<"batch_pub_qos1_delivered">>, D0 + 1)),
    ?assert(wait_metric(<<"batch_pub_qos1_auto_acked">>, A0 + 1)),
    ?assertEqual(ACK0, metric(<<"batch_pub_qos1_acked">>)),
    ?assertEqual(R0, metric(<<"batch_pub_qos1_redelivered">>)).

-doc "A second PUBLISH copy of an already-confirmed delivery must not\n"
"re-count acked (the core no longer holds the entry).".
t_metrics_acked_second_copy_after_confirm_not_counted(_Config) ->
    PK = <<"P2ND">>,
    DN = <<"D2ND">>,
    {_ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    Payload = <<"second copy payload">>,
    Hash = crypto:hash(sha256, Payload),
    emqx_bcast_storage:create_message(<<"2nd-api">>, MsgGuid, Hash, Payload),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = emqx_bcast_storage:create_delivery(DeliveryId, MsgGuid, PK, <<"tpl">>, [DN], 1),
    Msg = emqx_message:make(
        DeliveryId,
        DN,
        1,
        <<"tpl">>,
        Payload,
        #{},
        #{?BCAST_DELIVERY_ID => DeliveryId, ?BCAST_PRODUCT_KEY => PK}
    ),
    seed_window(PK, DN, DeliveryId, false),
    Before = metric(<<"batch_pub_qos1_acked">>),
    ok = emqx_bcast:on_message_acked(#{clientid => DN}, Msg),
    ?assert(wait_metric(<<"batch_pub_qos1_acked">>, Before + 1)),
    seed_window(PK, DN, DeliveryId, false),
    ok = emqx_bcast:on_message_acked(#{clientid => DN}, Msg),
    ?assert(wait_until(fun() -> row_window_empty(PK, DN) end, 100)),
    ?assertEqual(Before + 1, metric(<<"batch_pub_qos1_acked">>)).

-doc "Exactly one concurrent batch can cross the global limit.".
t_quota_concurrent_atomic(_Config) ->
    PK = <<"PCONCURRENT">>,
    {ApiMsgId, _} = create_test_msg(<<"concurrent quota">>),
    ok = set_pending_limit(5),
    try
        Results = run_concurrent_reuse_batch_pub(ApiMsgId, PK, 12, 2),
        ?assertEqual(3, length([ok || {ok, 200, _, _} <- Results])),
        ?assertEqual(
            9, length([ok || {ok, 429, _, #{<<"Code">> := <<"QuotaExceeded">>}} <- Results])
        ),
        ?assertEqual(6, emqx_bcast_storage:pending_delivery_count()),
        ?assertEqual(
            {error, {quota_exceeded, []}}, emqx_bcast_index_owner:check_quota(PK, [<<"D">>])
        )
    after
        init_test_config()
    end.

-doc "QoS=0 BatchPub increments the targeted counter by device count.".
t_metrics_qos0_targeted(_Config) ->
    Before = metric(<<"batch_pub_qos0_targeted">>),
    Body = #{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"P1">>,
        <<"DeviceName">> => [<<"D1">>, <<"D2">>, <<"D3">>],
        <<"MessageContent">> => <<"aGVsbG8=">>,
        <<"Qos">> => 0
    },
    {ok, 200, _, _} = emqx_bcast_api:handle(post, [<<"pub">>], #{body => Body}),
    After = metric(<<"batch_pub_qos0_targeted">>),
    ?assertEqual(3, After - Before).

-doc "PubBroadcast increments the broadcast_pub_in counter.".
t_metrics_broadcast_in(_Config) ->
    Before = metric(<<"broadcast_pub_in">>),
    Body = #{
        <<"Action">> => <<"PubBroadcast">>,
        <<"ProductKey">> => <<"P1">>,
        <<"MessageContent">> => <<"aGVsbG8=">>
    },
    {ok, 200, _, _} = emqx_bcast_api:handle(post, [<<"pub">>], #{body => Body}),
    After = metric(<<"broadcast_pub_in">>),
    ?assertEqual(1, After - Before).

-doc "failed PubBroadcast increments the broadcast error counter.".
t_metrics_broadcast_error(_Config) ->
    Before = metric(<<"broadcast_pub_error">>),
    Body = #{<<"Action">> => <<"PubBroadcast">>, <<"MessageContent">> => <<"!!!">>},
    {ok, 400, _, _} = emqx_bcast_api:handle(post, [<<"pub">>], #{body => Body}),
    After = metric(<<"broadcast_pub_error">>),
    ?assertEqual(1, After - Before).

-doc "QoS=1 BatchPub increments the wanted counter by device count, counted\n"
"at the durable mria commit (promoter), not at API acceptance.".
t_metrics_qos1_wanted(_Config) ->
    Before = metric(<<"batch_pub_qos1_wanted">>),
    Body = #{
        <<"Action">> => <<"BatchPub">>,
        <<"ProductKey">> => <<"P1">>,
        <<"DeviceName">> => [<<"DA">>, <<"DB">>],
        <<"MessageContent">> => <<"aGVsbG8=">>,
        <<"Qos">> => 1
    },
    {ok, 200, _, _} = emqx_bcast_api:handle(post, [<<"pub">>], #{body => Body}),
    %% wanted is counted asynchronously once the promoter commits both
    %% devices, so wait instead of asserting immediately.
    ?assert(wait_metric(<<"batch_pub_qos1_wanted">>, Before + 2)).

-doc "A promoted intake entry whose durable rows have already completed still\n"
"closes the wanted ledger. Its missing rows mean committed-and-gone, not\n"
"never-committed; counting it again as deleted leaves acked greater than\n"
"wanted after a rebuild wins the race with promoter retry.".
t_committed_gone_entry_counts_wanted(_Config) ->
    Before = metric(<<"batch_pub_qos1_wanted">>),
    Payload = <<"committed-gone-payload">>,
    Hash = crypto:hash(sha256, Payload),
    {ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    Now = emqx_bcast_utils:now_sec(),
    Entry = #{
        payload => Payload,
        hash => Hash,
        api_msg_id => ApiMsgId,
        msg_id => MsgGuid,
        epoch => emqx_bcast:msg_epoch(Hash),
        can_create => true,
        delivery_id => emqx_bcast_utils:gen_guid(),
        product_key => <<"P_COMMITTED_GONE">>,
        topic_template => <<"tpl">>,
        devices => [<<"D_COMMITTED_GONE">>],
        created_at => Now,
        expires_at => Now + 60,
        promoted => true
    },
    {ok, _} = emqx_bcast_intake:enqueue(Entry),
    ?assert(wait_metric(<<"batch_pub_qos1_wanted">>, Before + 1)).

-doc "RegisterMessage increments the register_message_in counter.".
t_metrics_register_message_in(_Config) ->
    Before = metric(<<"register_message_in">>),
    Body = #{<<"Action">> => <<"RegisterMessage">>, <<"MessageContent">> => <<"dGVzdA==">>},
    {ok, 200, _, _} = emqx_bcast_api:handle(post, [<<"pub">>], #{body => Body}),
    After = metric(<<"register_message_in">>),
    ?assertEqual(1, After - Before).

%%--------------------------------------------------------------------
%% Delivery-ledger metric tests
%%--------------------------------------------------------------------

gauge(Name) ->
    try
        prometheus_gauge:value(?BCAST_REGISTRY, mname(Name), [])
    catch
        _:_ -> 0
    end.

refresh_gauges() ->
    %% gauges are sampled at scrape time; emulate a scrape before reading.
    _ = emqx_bcast_metrics:collect(),
    ok.

make_msg(PayloadBin) ->
    {ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    Hash = crypto:hash(sha256, PayloadBin),
    emqx_bcast_storage:create_message(ApiMsgId, MsgGuid, Hash, PayloadBin),
    MsgGuid.

-doc "A claim carries the attempt number; a lease-expiry redelivery claim\n"
"carries attempt 2, and the redelivered bookkeeping matches the claim.".
t_metrics_claim_attempt_number(_Config) ->
    MsgGuid = make_msg(<<"attempt">>),
    PK = <<"PATT">>,
    DN = <<"DATT">>,
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = emqx_bcast_storage:create_delivery(DeliveryId, MsgGuid, PK, <<"tpl">>, [DN], 1),
    [{DN, {ok, [M1]}}] = emqx_bcast_storage:claim_want_next_batch([
        #{residual => true, clientid => DN, product_key => PK, topics => [{<<"tpl">>, 1}]}
    ]),
    ?assertEqual(1, maps:get(attempt, M1)),
    expire_inflight(PK, DN, DeliveryId),
    [{DN, {ok, [M2]}}] = emqx_bcast_storage:claim_want_next_batch([
        #{residual => true, clientid => DN, product_key => PK, topics => [{<<"tpl">>, 1}]}
    ]),
    ?assertEqual(2, maps:get(attempt, M2)),
    %% Ack removes the entry entirely (attempt state cleaned with it).
    emqx_bcast_storage:process_ack(PK, DN, DeliveryId),
    ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, DN})).

-doc "queued/inflight gauges track the per-shard live state (queued, then\n"
"in-flight while claimed, then empty after the ack).".
t_metrics_gauge_sample(_Config) ->
    MsgGuid = make_msg(<<"gauges">>),
    PK = <<"PGAU">>,
    DN = <<"DGAU">>,
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = emqx_bcast_storage:create_delivery(DeliveryId, MsgGuid, PK, <<"tpl">>, [DN], 1),
    refresh_gauges(),
    ?assertEqual(1, gauge(<<"batch_pub_qos1_queued">>)),
    ?assertEqual(0, gauge(<<"batch_pub_qos1_inflight">>)),
    [{DN, {ok, [_]}}] = emqx_bcast_storage:claim_want_next_batch([
        #{residual => true, clientid => DN, product_key => PK, topics => [{<<"tpl">>, 1}]}
    ]),
    refresh_gauges(),
    ?assertEqual(0, gauge(<<"batch_pub_qos1_queued">>)),
    ?assertEqual(1, gauge(<<"batch_pub_qos1_inflight">>)),
    emqx_bcast_storage:process_ack(PK, DN, DeliveryId),
    refresh_gauges(),
    ?assertEqual(0, gauge(<<"batch_pub_qos1_queued">>)),
    ?assertEqual(0, gauge(<<"batch_pub_qos1_inflight">>)).

-doc "TTL expiry of a partially-acked delivery counts the remaining unacked\n"
"logical deliveries into ttl_expired (acked ones are not recounted).".
t_metrics_ttl_expired(_Config) ->
    MsgGuid = make_msg(<<"ttl metric">>),
    PK = <<"PTTL">>,
    DeliveryId = emqx_bcast_utils:gen_guid(),
    DNs = [<<"D1">>, <<"D2">>],
    {ok, D} = emqx_bcast_storage:create_delivery(DeliveryId, MsgGuid, PK, <<"tpl">>, DNs, 2),
    %% one device acks, the other stays unacked until TTL
    emqx_bcast_storage:process_ack(PK, <<"D1">>, DeliveryId),
    mnesia:dirty_write(D#bcast_msg{expires_at = 0}),
    emqx_bcast_storage:cleanup_expired(),
    ?assertEqual(1, metric(<<"batch_pub_qos1_ttl_expired">>)),
    ?assertEqual([], mnesia:dirty_read(bcast_msg, DeliveryId)).

-doc "Management delete of a partially-acked delivery counts the removed\n"
"unacked logical deliveries into canceled.".
t_metrics_canceled_mgmt_delete(_Config) ->
    MsgGuid = make_msg(<<"cancel metric">>),
    PK = <<"PCAN">>,
    DeliveryId = emqx_bcast_utils:gen_guid(),
    DNs = [<<"D1">>, <<"D2">>],
    {ok, _} = emqx_bcast_storage:create_delivery(DeliveryId, MsgGuid, PK, <<"tpl">>, DNs, 2),
    emqx_bcast_storage:process_ack(PK, <<"D1">>, DeliveryId),
    ok = emqx_bcast_storage:delete_delivery(DeliveryId),
    ?assertEqual(1, metric(<<"batch_pub_qos1_canceled">>)),
    ?assertEqual([], mnesia:dirty_read(bcast_msg, DeliveryId)).

-doc "The guarded metric reset refuses while queued/in-flight deliveries\n"
"exist, and after they drain it resets every counter to zero.".
t_metrics_reset_guarded(_Config) ->
    MsgGuid = make_msg(<<"reset metric">>),
    PK = <<"PRST">>,
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [<<"DRST">>]),
    ?assertMatch({error, {pending_deliveries, 1, 0}}, emqx_bcast_metrics:reset_guarded()),
    %% drain: delete the pending entry (counted into canceled), then reset ok
    ok = emqx_bcast_storage:delete_delivery(DeliveryId),
    ?assertEqual(ok, emqx_bcast_metrics:reset_guarded()),
    ?assertEqual(0, metric(<<"batch_pub_qos1_canceled">>)),
    ?assertEqual(0, metric(<<"batch_pub_qos1_wanted">>)).

%%--------------------------------------------------------------------
%% Management API tests
%%--------------------------------------------------------------------

-doc "Management reads must not scan a whole table per request: the message\n"
"detail GET counts one message's deliveries, and the message list orders all\n"
"messages. Both grow with usage and, left as scans, eventually outlive the API\n"
"budget and answer 503. The count reads through a secondary index on the\n"
"delivery table's msg_id, and the list pages through an ordered index of\n"
"{created_at, msg_id} that follows the message rows.".
t_management_reads_use_indexes(_Config) ->
    {ApiMsgId, MsgGuid} = create_test_msg(<<"indexed management read">>),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, <<"PIDX">>, [<<"DIDX">>]),
    %% One message's deliveries are counted through the index, not by walking
    %% the whole delivery table.
    ?assert(lists:member(3, mnesia:table_info(bcast_msg, index))),
    ?assertEqual(
        [DeliveryId],
        [
            D#bcast_msg.delivery_id
         || D <- mnesia:dirty_index_read(bcast_msg, MsgGuid, #bcast_msg.msg_id)
        ]
    ),
    {ok, _Msg, 1} = emqx_bcast_storage:get_message_by_api_id(ApiMsgId),
    %% The list is ordered by an index kept in step with the message rows: it
    %% is written in the same transaction that creates a message ...
    {ok, Stored} = emqx_bcast_storage:lookup_message(MsgGuid),
    CreatedAt = Stored#bcast_message.created_at,
    ?assertEqual(
        [#bcast_message_order{key = {CreatedAt, MsgGuid}}],
        mnesia:dirty_read(bcast_message_order, {CreatedAt, MsgGuid})
    ),
    %% ... and removed with it.
    ok = emqx_bcast_index_owner:delete_message(ApiMsgId),
    ?assertEqual([], mnesia:dirty_read(bcast_message_order, {CreatedAt, MsgGuid})).

-doc "list messages paginates with a cursor and no payload leak.".
t_mgmt_list_messages_pagination(_Config) ->
    [create_test_msg(<<"mgmt-list-", (integer_to_binary(N))/binary>>) || N <- [1, 2, 3]],
    {ok, 200, _, Page1} = emqx_bcast_api:handle(get, [<<"messages">>], #{
        query_string => #{<<"limit">> => <<"2">>}
    }),
    Items1 = maps:get(<<"Messages">>, Page1),
    ?assertEqual(2, length(Items1)),
    [
        begin
            ?assert(maps:is_key(<<"MessageId">>, Item)),
            ?assert(maps:is_key(<<"CreatedAt">>, Item)),
            ?assert(maps:is_key(<<"ExpiresAt">>, Item)),
            ?assert(maps:is_key(<<"PayloadSize">>, Item)),
            ?assertNot(maps:is_key(<<"Payload">>, Item))
        end
     || Item <- Items1
    ],
    %% A cursor is returned when there are more pages.
    Cursor = maps:get(<<"Cursor">>, Page1),
    ?assert(is_binary(Cursor)),
    {ok, 200, _, Page2} = emqx_bcast_api:handle(get, [<<"messages">>], #{
        query_string => #{<<"limit">> => <<"2">>, <<"cursor">> => Cursor}
    }),
    Items2 = maps:get(<<"Messages">>, Page2),
    ?assert(length(Items2) >= 1),
    Ids1 = [maps:get(<<"MessageId">>, I) || I <- Items1],
    Ids2 = [maps:get(<<"MessageId">>, I) || I <- Items2],
    ?assertEqual([], [I || I <- Ids1, lists:member(I, Ids2)]).

-doc "the last page carries no cursor; a malformed cursor is a 400.".
t_mgmt_list_messages_cursor_end(_Config) ->
    [create_test_msg(<<"mgmt-off-", (integer_to_binary(N))/binary>>) || N <- [1, 2, 3]],
    {ok, 200, _, Page1} = emqx_bcast_api:handle(get, [<<"messages">>], #{
        query_string => #{<<"limit">> => <<"10">>}
    }),
    %% All messages fit on one page: no cursor.
    ?assertNot(maps:is_key(<<"Cursor">>, Page1)),
    %% An invalid cursor is a client error rather than a silent restart from
    %% the first page.
    lists:foreach(
        fun(Cursor) ->
            {error, 400, _, Resp} = emqx_bcast_api:handle(get, [<<"messages">>], #{
                query_string => #{<<"limit">> => <<"10">>, <<"cursor">> => Cursor}
            }),
            ?assertEqual(<<"InvalidParams">>, maps:get(<<"Code">>, Resp))
        end,
        [
            <<"garbage">>,
            <<"1_AA">>,
            <<"-1_00000000000000000000000000000000">>,
            <<"+1_00000000000000000000000000000000">>
        ]
    ).

-doc "a limit above the maximum returns 400 InvalidParams.".
t_mgmt_list_messages_limit_too_high(_Config) ->
    {error, 400, _, Resp} = emqx_bcast_api:handle(get, [<<"messages">>], #{
        query_string => #{<<"limit">> => <<"1001">>}
    }),
    ?assertEqual(<<"InvalidParams">>, maps:get(<<"Code">>, Resp)).

-doc "get message returns metadata and delivery count; unknown id 404s.".
t_mgmt_get_message(_Config) ->
    {ApiMsgId, MsgGuid} = create_test_msg(<<"mgmt-get">>),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, <<"PMGMT">>, [<<"DM1">>]),
    {ok, 200, _, Resp} = emqx_bcast_api:handle(get, [<<"messages">>, ApiMsgId], #{}),
    ?assertEqual(ApiMsgId, maps:get(<<"MessageId">>, Resp)),
    ?assertEqual(1, maps:get(<<"DeliveryCount">>, Resp)),
    ?assertEqual(8, maps:get(<<"PayloadSize">>, Resp)),
    ?assertNot(maps:is_key(<<"Payload">>, Resp)),
    {error, 404, _, NotFound} = emqx_bcast_api:handle(
        get, [<<"messages">>, <<"no-such-id">>], #{}
    ),
    ?assertEqual(<<"MessageNotFound">>, maps:get(<<"Code">>, NotFound)).

-doc "deleting a message cascades to its deliveries and index entries.".
t_mgmt_delete_message_cascade(_Config) ->
    {ApiMsgId, MsgGuid} = create_test_msg(<<"mgmt-del">>),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    DNs = [<<"DD1">>, <<"DD2">>],
    {ok, _} = emqx_bcast_storage:create_delivery(
        DeliveryId, MsgGuid, <<"PMGMT">>, <<"tpl">>, DNs, 2
    ),
    {ok, [_]} = emqx_bcast_storage:get_device_deliveries({<<"PMGMT">>, <<"DD1">>}),
    {ok, 200, _, Resp} = emqx_bcast_api:handle(delete, [<<"messages">>, ApiMsgId], #{}),
    ?assert(maps:get(<<"Success">>, Resp)),
    {error, 404, _, _} = emqx_bcast_api:handle(get, [<<"messages">>, ApiMsgId], #{}),
    ?assertEqual({error, not_found}, emqx_bcast_storage:lookup_message(MsgGuid)),
    {error, 404, _, _} = emqx_bcast_api:handle(
        get, [<<"deliveries">>, emqx_bcast_utils:guid_to_uuid(DeliveryId)], #{}
    ),
    {ok, []} = emqx_bcast_storage:get_device_deliveries({<<"PMGMT">>, <<"DD1">>}),
    {ok, []} = emqx_bcast_storage:get_device_deliveries({<<"PMGMT">>, <<"DD2">>}),
    {error, 404, _, Again} = emqx_bcast_api:handle(delete, [<<"messages">>, ApiMsgId], #{}),
    ?assertEqual(<<"MessageNotFound">>, maps:get(<<"Code">>, Again)).

-doc "deliveries for a device list UUIDs and metadata; missing params 400.".
t_mgmt_deliveries_for_device(_Config) ->
    {ApiMsgId, MsgGuid} = create_test_msg(<<"mgmt-dev">>),
    D1 = emqx_bcast_utils:gen_guid(),
    D2 = emqx_bcast_utils:gen_guid(),
    {ok, _} = create_tpl_delivery(D1, MsgGuid, <<"PMGMT">>, [<<"DEV1">>]),
    {ok, _} = create_tpl_delivery(D2, MsgGuid, <<"PMGMT">>, [<<"DEV1">>]),
    {ok, 200, _, Resp} = emqx_bcast_api:handle(get, [<<"deliveries">>], #{
        query_string => #{<<"product_key">> => <<"PMGMT">>, <<"device_name">> => <<"DEV1">>}
    }),
    Deliveries = maps:get(<<"Deliveries">>, Resp),
    ?assertEqual(2, length(Deliveries)),
    Ids = lists:sort([maps:get(<<"DeliveryId">>, D) || D <- Deliveries]),
    ?assertEqual(
        lists:sort([emqx_bcast_utils:guid_to_uuid(D1), emqx_bcast_utils:guid_to_uuid(D2)]),
        Ids
    ),
    [
        ?assertMatch(
            <<_:8/binary, $-, _:4/binary, $-, _:4/binary, $-, _:4/binary, $-, _:12/binary>>, Id
        )
     || Id <- Ids
    ],
    [
        begin
            ?assertEqual(ApiMsgId, maps:get(<<"MessageId">>, D)),
            ?assertEqual(1, maps:get(<<"TargetCount">>, D)),
            ?assertEqual(1, maps:get(<<"PendingCount">>, D)),
            ?assertEqual(<<"PMGMT">>, maps:get(<<"ProductKey">>, D))
        end
     || D <- Deliveries
    ],
    {error, 400, _, BadReq} = emqx_bcast_api:handle(get, [<<"deliveries">>], #{
        query_string => #{<<"product_key">> => <<"PMGMT">>}
    }),
    ?assertEqual(<<"InvalidParams">>, maps:get(<<"Code">>, BadReq)).

-doc "deleting a delivery removes it; unknown or malformed ids 404.".
t_mgmt_delete_delivery(_Config) ->
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"mgmt-ddel">>),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, <<"PMGMT">>, [<<"DE1">>]),
    {ok, [_]} = emqx_bcast_storage:get_device_deliveries({<<"PMGMT">>, <<"DE1">>}),
    IdStr = emqx_bcast_utils:guid_to_uuid(DeliveryId),
    {ok, 200, _, _} = emqx_bcast_api:handle(delete, [<<"deliveries">>, IdStr], #{}),
    {error, 404, _, NotFound} = emqx_bcast_api:handle(
        get, [<<"deliveries">>, IdStr], #{}
    ),
    ?assertEqual(<<"DeliveryNotFound">>, maps:get(<<"Code">>, NotFound)),
    {ok, []} = emqx_bcast_storage:get_device_deliveries({<<"PMGMT">>, <<"DE1">>}),
    {error, 404, _, _} = emqx_bcast_api:handle(delete, [<<"deliveries">>, IdStr], #{}),
    {error, 404, _, BadId} = emqx_bcast_api:handle(
        get, [<<"deliveries">>, <<"not-a-uuid">>], #{}
    ),
    ?assertEqual(<<"DeliveryNotFound">>, maps:get(<<"Code">>, BadId)).

%%--------------------------------------------------------------------
%% Regression tests for review bugs and user-reported upgrade/duplicate issues
%%--------------------------------------------------------------------

-doc "QoS=1 200 is returned on intake acceptance; the delivery row and index\n"
"are promoted into mria shortly after (async persistence by design).".
t_qos1_response_means_stored(_Config) ->
    PK = <<"PSTORED">>,
    DN = <<"DSTORED">>,
    {ok, 200, _, _} = emqx_bcast_api:handle(post, [<<"pub">>], #{
        body => #{
            <<"Action">> => <<"BatchPub">>,
            <<"ProductKey">> => PK,
            <<"DeviceName">> => [DN],
            <<"MessageContent">> => base64:encode(<<"stored before 200">>),
            <<"Qos">> => 1
        }
    }),
    %% The promoter commits the delivery and appends the index asynchronously.
    ?assert(
        wait_until(
            fun() ->
                length(mnesia:dirty_match_object(#bcast_msg{_ = '_'})) =:= 1 andalso
                    emqx_bcast_storage:pending_delivery_count() =:= 1
            end,
            100
        )
    ).

-doc "Legacy 0.1.x table layouts are migrated in place on startup.".
t_migrate_legacy_mnesia_layout(_Config) ->
    [catch mnesia:delete_table(T) || T <- [bcast_message, bcast_msg, bcast_msg_index]],
    MsgId = emqx_bcast_utils:gen_guid(),
    ApiMsgId = emqx_bcast_utils:gen_api_uuid(),
    Hash = crypto:hash(sha256, <<"legacy payload">>),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    PK = <<"PLEGACY">>,
    DN = <<"DLEGACY">>,
    {atomic, ok} = mnesia:create_table(bcast_message, [
        {disc_copies, [node()]},
        {type, set},
        {record_name, bcast_message},
        {attributes, [msg_id, api_msg_id, content_hash, payload, created_at, expires_at]}
    ]),
    {atomic, ok} = mnesia:create_table(bcast_msg, [
        {disc_copies, [node()]},
        {type, set},
        {record_name, bcast_msg},
        {attributes, [
            delivery_id,
            msg_id,
            product_key,
            topic_template,
            target_ack_count,
            counter,
            device_names,
            created_at,
            expires_at,
            response_topic_template
        ]}
    ]),
    {atomic, ok} = mnesia:create_table(bcast_msg_index, [
        {disc_copies, [node()]},
        {type, set},
        {record_name, bcast_msg_index},
        {attributes, [key, deliveries]}
    ]),
    ok = mnesia:dirty_write({bcast_message, MsgId, ApiMsgId, Hash, <<"legacy payload">>, 111, 222}),
    ok = mnesia:dirty_write(
        {bcast_msg, DeliveryId, MsgId, PK, <<"tpl">>, 1, 0, [DN], 111, 222,
            <<"legacy response topic">>}
    ),
    ok = mnesia:dirty_write({bcast_msg_index, {PK, DN}, [DeliveryId]}),
    ok = emqx_bcast:init_tables(),
    %% The per-device index is a derived ETS cache on the owner core; after
    %% an in-place legacy migration the owner rebuilds it from the migrated
    %% bcast_msg rows (the same path used at owner takeover).
    ok = emqx_bcast_index_owner:rebuild_index(),
    ?assertEqual(
        [msg_id, api_msg_id, content_hash, payload, delivery_count, created_at, expires_at],
        mnesia:table_info(bcast_message, attributes)
    ),
    {ok, Msg} = emqx_bcast_storage:lookup_message(MsgId),
    ?assertEqual(0, Msg#bcast_message.delivery_count),
    ?assertEqual({ok, [DeliveryId]}, emqx_bcast_storage:get_device_deliveries({PK, DN})),
    ?assertEqual(
        {ok, [{DeliveryId, stored}]},
        emqx_bcast_storage:get_device_delivery_entries({PK, DN})
    ),
    ?assertEqual(1, emqx_bcast_storage:pending_delivery_count()).

-doc "An index shard that crashes and is restarted by the supervisor must\n"
"not stay dormant: it asks the activation leader for a targeted rebuild of\n"
"its own partition and resumes serving claims, while sibling partitions and\n"
"the global pending quota are untouched (the quota row never stopped\n"
"counting the crashed shard's entries, so the rebuild must not re-count).".
t_shard_crash_reactivates_partition(_Config) ->
    PK = <<"PSELFIX">>,
    Target = 1,
    [DN1] = same_shard_dns(PK, Target, 1),
    %% A sibling partition whose live heap state must survive the restart.
    Sibling = 2,
    [DN2] = same_shard_dns(PK, Sibling, 1),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"shard self heal">>),
    Did = emqx_bcast_utils:gen_guid(),
    {ok, _} = emqx_bcast_storage:create_delivery(Did, MsgGuid, PK, <<"tpl">>, [DN1, DN2], 2),
    true = wait_until(fun() -> shard_active(Target) end, 100),
    ?assertEqual(2, emqx_bcast_storage:pending_delivery_count()),
    %% Crash the shard; the supervisor restarts it with an empty heap.
    Name = list_to_atom("emqx_bcast_index_owner_" ++ integer_to_list(Target)),
    Pid0 = whereis(Name),
    exit(Pid0, kill),
    ?assert(
        wait_until(fun() -> whereis(Name) =/= undefined andalso whereis(Name) =/= Pid0 end, 100)
    ),
    %% The restarted shard re-activates its partition from the durable log
    %% and serves claims again.
    ?assert(
        wait_until(
            fun() ->
                case
                    emqx_bcast_storage:claim_want_next_batch([
                        #{
                            residual => true,
                            clientid => DN1,
                            product_key => PK,
                            topics => [{<<"tpl">>, 1}]
                        }
                    ])
                of
                    [{DN1, {ok, [_]}}] -> true;
                    _ -> false
                end
            end,
            200
        )
    ),
    %% The sibling partition was not reset: its entry is still claimable.
    [{DN2, {ok, [M2]}}] = emqx_bcast_storage:claim_want_next_batch([
        #{residual => true, clientid => DN2, product_key => PK, topics => [{<<"tpl">>, 1}]}
    ]),
    ?assertEqual(Did, maps:get(delivery_id, M2)),
    %% Targeted re-activation did not re-count the rebuilt entry into the
    %% global pending quota.
    ?assertEqual(2, emqx_bcast_storage:pending_delivery_count()).

-doc "A drive that cannot reach a sibling must still serve the partition it\n"
"rebuilt. Shard ownership and the activation leader both follow the live core\n"
"set, so the leader is the first partition the drive rebuilds - and a peer that\n"
"still runs a build without the shard-status call answers nothing at all.\n"
"Waiting for that peer before activating anything withholds the leader's own\n"
"partition for as long as the peer stays un-upgraded, so the drive keeps what\n"
"it did rebuild and leaves the siblings to ask for a targeted activation.\n"
"This is the rolling-upgrade window: what answers the probe here is a shard\n"
"that has stopped answering, like a peer whose plugin is uninstalled.".
t_index_activation_keeps_its_partition_when_a_sibling_is_unreachable(_Config) ->
    Leader = list_to_atom("emqx_bcast_index_owner_0"),
    Unreachable = list_to_atom("emqx_bcast_index_owner_7"),
    ?assert(is_pid(whereis(Leader))),
    ?assert(is_pid(whereis(Unreachable))),
    ?assert(shard_active(0)),
    %% Boot state of the leader: dormant, so the next poll runs a drive.
    _ = sys:replace_state(Leader, fun(St) -> St#{active => false} end),
    ?assertNot(shard_active(0)),
    ok = sys:suspend(Unreachable),
    try
        Leader ! maybe_activate,
        %% The drive rebuilds shard 0's own partition and then stops on the
        %% sibling that cannot answer. Shard 0 must end up active anyway; the
        %% probe of the silent sibling costs one ?SYNC_TIMEOUT_MS, so the wait
        %% is longer than a drive over reachable shards only.
        ?assert(wait_until(fun() -> shard_active(0) end, 400))
    after
        ok = sys:resume(Unreachable)
    end.

-doc "Restarting the activation leader (shard 0) must not reset sibling\n"
"shards: their heaps (in-flight claims included) survive the leader's\n"
"re-drive, and the global pending quota is recounted from live shard state\n"
"(the quota ETS table dies with shard 0) instead of double-counting\n"
"rebuilt entries.".
t_leader_restart_preserves_sibling_shards(_Config) ->
    PK = <<"PLEADRST">>,
    Sibling = 3,
    [DN] = same_shard_dns(PK, Sibling, 1),
    [LeaderDN] = same_shard_dns(PK, 0, 1),
    LeaderShard = 0,
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"leader restart">>),
    Did = emqx_bcast_utils:gen_guid(),
    {ok, _} = emqx_bcast_storage:create_delivery(Did, MsgGuid, PK, <<"tpl">>, [DN, LeaderDN], 2),
    [{DN, {ok, [_]}}] = emqx_bcast_storage:claim_want_next_batch([
        #{residual => true, clientid => DN, product_key => PK, topics => [{<<"tpl">>, 1}]}
    ]),
    ?assertEqual(2, emqx_bcast_storage:pending_delivery_count()),
    counted = emqx_bcast_storage:process_ack(PK, LeaderDN, Did),
    ok = flush_and_wait_acked(Did, [LeaderDN]),
    ok = wait_pending_acks_empty(LeaderShard),
    ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, LeaderDN})),
    Name = list_to_atom("emqx_bcast_index_owner_0"),
    Pid0 = whereis(Name),
    exit(Pid0, kill),
    ?assert(
        wait_until(
            fun() -> whereis(Name) =/= undefined andalso whereis(Name) =/= Pid0 end, 100
        )
    ),
    ?assert(wait_until(fun() -> shard_active(0) end, 200)),
    %% The sibling heap was preserved: the entry is still in-flight, not
    %% rebuilt back to stored (a reset would also lose the inflight mark).
    {ok, Entries} = emqx_bcast_storage:get_device_delivery_entries({PK, DN}),
    ?assertMatch([{Did, {pending, _}}], Entries),
    ?assertEqual(1, emqx_bcast_storage:pending_delivery_count()),
    ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, LeaderDN})),
    not_found = emqx_bcast_storage:process_ack(PK, LeaderDN, Did),
    ?assertEqual(1, emqx_bcast_storage:pending_delivery_count()),
    counted = emqx_bcast_storage:process_ack(PK, DN, Did),
    ok = wait_pending_acks_empty(Sibling),
    ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, DN})),
    ok = wait_delivery_rows_gone(Did).

-doc "The activation leader is the core that owns partition 0, and only its own\n"
"shard 0 drives activation. A dormant shard 0 that is not the owner has to keep\n"
"polling: nothing else can wake it (a dormant shard 0 ignores the\n"
"{activate_shard, ...} casts the other partitions send it), so without the poll\n"
"the node that becomes the new owner never activates its own partition, and no\n"
"partition whose ownership moved can be rebuilt anywhere.".
t_leader_poll_survives_not_being_the_owner(_Config) ->
    Leader = list_to_atom("emqx_bcast_index_owner_0"),
    LeaderPid = whereis(Leader),
    ?assert(shard_active(0)),
    Polls = atomics:new(1, []),
    meck:new(emqx_bcast, [passthrough, no_link]),
    try
        %% Another core owns partition 0 for the length of this block, and every
        %% ownership question the leader itself asks is counted: that is how its
        %% poll is observed.
        meck:expect(
            emqx_bcast,
            core_nodes,
            fun() ->
                case self() =:= LeaderPid of
                    true ->
                        _ = atomics:add(Polls, 1, 1),
                        ['aaa@nohost' | meck:passthrough([])];
                    false ->
                        meck:passthrough([])
                end
            end
        ),
        %% Wake the leader while it is not the owner: it cannot drive this time,
        %% and it has to leave that attempt with a poll still armed.
        _ = sys:replace_state(Leader, fun(St) -> St#{active => false} end),
        Leader ! maybe_activate,
        _ = sys:get_state(Leader, 120000),
        ?assertNot(shard_active(0)),
        %% Let every poll that was armed while this node still was the owner
        %% fire (they are ?ACTIVATE_POLL_MS apart), then measure the polls that
        %% come after: only a poll armed during this not-owner period keeps
        %% arriving, and without it the leader falls silent for good.
        timer:sleep(800),
        Before = atomics:get(Polls, 1),
        ?assert(wait_until(fun() -> atomics:get(Polls, 1) - Before >= 5 end, 40))
    after
        meck:unload(emqx_bcast)
    end,
    %% Ownership is back (that core left). The poll armed while this node was
    %% not the owner is the only thing that can bring partition 0 back, so this
    %% is the assertion a missing re-arm fails.
    ?assert(wait_until(fun() -> shard_active(0) end, 400)),
    ?assert(shard_active(0)),
    %% And the partition serves again.
    PK = <<"PLEADERPOLL">>,
    [DN] = same_shard_dns(PK, 0, 1),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"leader poll">>),
    Did = emqx_bcast_utils:gen_guid(),
    {ok, _} = emqx_bcast_storage:create_delivery(Did, MsgGuid, PK, <<"tpl">>, [DN], 1),
    ?assertEqual({ok, [Did]}, emqx_bcast_storage:get_device_deliveries({PK, DN})),
    cleanup_row(PK, DN).

-doc "A forced rebuild persists its volatile ACK before replacing the index.\n"
"When one delivery commits and another fails in the same owner, the committed\n"
"ACK state must survive the failed activation.".
t_rebuild_flushes_buffered_acks(_Config) ->
    PK = <<"PACKBUF">>,
    [DN1] = same_shard_dns(PK, 4, 1),
    [DN2] = same_shard_dns(PK, 5, 1),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"ack buf flush">>),
    [DidOk, DidFail] = reverse_order_dids(PK, DN1, 7, 2),
    ?assertNotEqual(DidOk, DidFail),
    {ok, _} = create_tpl_delivery(DidOk, MsgGuid, PK, [DN1]),
    {ok, _} = create_tpl_delivery(DidFail, MsgGuid, PK, [DN2]),
    Owner = emqx_bcast_index_owner:shard_of_delivery(DidOk),
    ?assertEqual(Owner, emqx_bcast_index_owner:shard_of_delivery(DidFail)),
    {Owner, DeliveryName, _} = delivery_owner(DidOk),
    %% Hold the normal 10 ms timer so both ACKs are still volatile when the
    %% explicit activation runs.
    ok = hold_owner_ack_flush(DidOk),
    counted = emqx_bcast_storage:process_ack(PK, DN1, DidOk),
    ok = wait_delivery_cache(DidOk),
    counted = emqx_bcast_storage:process_ack(PK, DN2, DidFail),
    ok = wait_delivery_cache(DidFail),
    meck:new(mnesia, [passthrough, no_link]),
    try
        ok = fail_delivery_flush(DidFail),
        ?assertEqual(
            {error, ack_flush_pending},
            gen_server:call(DeliveryName, {activate, [], normal}, 30000)
        ),
        _ = receive_ack_flush(DidFail),
        %% DidOk's transaction committed and its row is gone. It must not be
        %% put back into the cache from the pre-flush state.
        ok = wait_delivery_rows_gone(DidOk),
        ?assertMatch([#bcast_msg{}], mnesia:dirty_read(bcast_msg, DidFail)),
        ?assertNot(owner_has_ack_state(DidOk)),
        ?assert(owner_has_ack_state(DidFail))
    after
        meck:unload(mnesia)
    end,
    ?assert(is_integer(gen_server:call(DeliveryName, {activate, [], normal}, 30000))),
    ok = wait_delivery_rows_gone(DidFail).

-doc "A failed activation keeps the buffered ACK for the next activation to persist.".
t_activate_retries_without_losing_cached_ack(_Config) ->
    PK = <<"PACTFLUSH">>,
    [DN1] = same_shard_dns(PK, 4, 1),
    [DN2] = same_shard_dns(PK, 5, 1),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"activation flush">>),
    Did = delivery_id_off_device_shards(PK, [DN1, DN2]),
    {ok, _} = emqx_bcast_storage:create_delivery(Did, MsgGuid, PK, <<"tpl">>, [DN1, DN2], 2),
    {_, DeliveryName, _} = delivery_owner(Did),
    buffer_one_ack(PK, DN1, Did),
    Attempts = atomics:new(1, []),
    meck:new(emqx_bcast_storage, [passthrough, no_link]),
    try
        meck:expect(emqx_bcast_storage, flush_delivery_acks, fun(Did0, Names, Mode) ->
            case Did0 =:= Did andalso atomics:add_get(Attempts, 1, 1) =:= 1 of
                true -> {error, injected};
                false -> meck:passthrough([Did0, Names, Mode])
            end
        end),
        ?assertEqual(
            {error, ack_flush_pending},
            gen_server:call(DeliveryName, {activate, []}, 30000)
        ),
        ?assert(sets:is_element(DN1, delivery_acks(Did))),
        ?assertEqual({ok, [Did]}, emqx_bcast_storage:get_device_deliveries({PK, DN2}))
    after
        meck:unload(emqx_bcast_storage)
    end,
    _ = gen_server:call(DeliveryName, {activate, []}, 30000),
    ok = wait_delivery_acked(Did, [DN1]),
    ?assertEqual(1, delivery_pending(Did)),
    counted = emqx_bcast_storage:process_ack(PK, DN2, Did),
    ok = wait_delivery_rows_gone(Did).

buffer_one_ack(PK, DN, Did) ->
    ok = hold_owner_ack_flush(Did),
    counted = emqx_bcast_storage:process_ack(PK, DN, Did),
    ok = wait_delivery_cache(Did),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_acked, Did)).

-doc "Retry exhaustion restores only devices with no durable ACK in the same delivery.".
t_ack_confirmation_clears_pending_without_redelivery(_Config) ->
    PK = <<"PACKCONFIRM">>,
    [A, B, C] = DNs = same_shard_dns(PK, 4, 3),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"ack confirmation">>),
    Did = delivery_id_off_shards(PK, DNs, [0]),
    {ok, _} = create_tpl_delivery(Did, MsgGuid, PK, DNs),
    {_, _, DeliveryPid} = delivery_owner(Did),
    ok = sys:suspend(DeliveryPid),
    try
        [counted, counted, not_found] = emqx_bcast_storage:process_ack_batch([
            {PK, A, Did}, {PK, B, Did}, {PK, A, Did}
        ]),
        ok = wait_pending_acks_present(4),
        pending = emqx_bcast_storage:flush_delivery_acks(Did, [A]),
        ?assert(wait_until(fun() -> device_order(PK, B) =:= [Did] end, 100)),
        ?assertEqual(undefined, pending_ack_entry(4, Did, A)),
        ?assertEqual([], device_order(PK, A)),
        ?assertEqual([Did], device_order(PK, B)),
        ?assertEqual(2, emqx_bcast_storage:pending_delivery_count())
    after
        ok = sys:resume(DeliveryPid)
    end,
    ok = wait_delivery_acked(Did, [A, B]),
    ok = assert_late_ack(PK, B, C, Did),
    not_found = emqx_bcast_storage:process_ack(PK, A, Did),
    ok = claim_and_ack(PK, C, Did),
    ok = wait_delivery_rows_gone(Did),
    ok = wait_pending_acks_empty(4).

assert_late_ack(PK, A, B, Did) ->
    ?assert(wait_until(fun() -> device_order(PK, A) =:= [] end, 100)),
    ?assertEqual([Did], device_order(PK, B)),
    ?assertEqual(0, emqx_bcast_storage:pending_delivery_count_for({PK, A})),
    ?assertEqual(1, emqx_bcast_storage:pending_delivery_count_for({PK, B})),
    ?assertEqual(1, emqx_bcast_storage:pending_delivery_count()),
    not_found = emqx_bcast_storage:process_ack(PK, A, Did),
    ?assertEqual(1, delivery_pending(Did)),
    ?assertEqual(1, emqx_bcast_storage:pending_delivery_count()),
    ok.

-doc "A failed owner flush confirms nothing: the source keeps the pending name\n"
"and the canonical row stays. The next successful retry persists the snapshot\n"
"without requeueing the acked device, and the last device completes.".
t_ack_flush_failure_keeps_pending_until_retry(_Config) ->
    PK = <<"PACKFAIL">>,
    [A] = same_shard_dns(PK, 4, 1),
    [B] = same_shard_dns(PK, 5, 1),
    ShardA = emqx_bcast_index_owner:shard_of({PK, A}),
    ShardB = emqx_bcast_index_owner:shard_of({PK, B}),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"ack flush failure">>),
    Did = delivery_id_off_device_shards(PK, [A, B]),
    {ok, _} = emqx_bcast_storage:create_delivery(Did, MsgGuid, PK, <<"tpl">>, [A, B], 2),
    ok = emqx_bcast_index_owner:rebuild_index(),
    Attempts = atomics:new(1, []),
    Fail = atomics:new(1, []),
    atomics:put(Fail, 1, 1),
    meck:new(emqx_bcast_storage, [passthrough, no_link]),
    try
        meck:expect(emqx_bcast_storage, flush_delivery_acks, fun(Did0, Names, Mode) ->
            case Did0 =:= Did of
                true ->
                    _ = atomics:add_get(Attempts, 1, 1),
                    case atomics:get(Fail, 1) of
                        1 -> {error, injected_ack_flush_failure};
                        0 -> meck:passthrough([Did0, Names, Mode])
                    end;
                false ->
                    meck:passthrough([Did0, Names, Mode])
            end
        end),
        counted = emqx_bcast_storage:process_ack(PK, A, Did),
        ok = wait_delivery_cache(Did),
        ?assert(wait_until(fun() -> atomics:get(Attempts, 1) >= 1 end, 200)),
        ?assertEqual([], mnesia:dirty_read(bcast_msg_acked, Did)),
        ?assertMatch([#bcast_msg{}], mnesia:dirty_read(bcast_msg, Did)),
        ?assertEqual(2, delivery_pending(Did)),
        ok = wait_pending_acks_present(ShardA),
        %% Let the owner's next retry succeed.
        atomics:put(Fail, 1, 0)
    after
        atomics:put(Fail, 1, 0),
        meck:unload(emqx_bcast_storage)
    end,
    ok = wait_delivery_acked(Did, [A]),
    ok = wait_pending_acks_empty(ShardA),
    ?assertMatch([#bcast_msg{}], mnesia:dirty_read(bcast_msg, Did)),
    ?assertEqual(1, delivery_pending(Did)),
    ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, A})),
    [{B, {ok, [_]}}] = emqx_bcast_storage:claim_want_next_batch([
        #{residual => true, clientid => B, product_key => PK, topics => [{<<"tpl">>, 1}]}
    ]),
    counted = emqx_bcast_storage:process_ack(PK, B, Did),
    ok = wait_delivery_rows_gone(Did),
    ok = wait_pending_acks_empty(ShardB).

-doc "A delivery owner killed after receiving an ACK but before its flush loses\n"
"only the volatile union. The source retries the unconfirmed name, and the\n"
"restarted owner persists it through a targeted activation (no full rebuild).\n"
"If the source exhausts its retries first, the device is redelivered and its\n"
"duplicate ACK must be idempotent. Only the exact target union completes the\n"
"delivery.".
t_owner_crash_before_flush_retries_to_completion(_Config) ->
    PK = <<"PACKOWNERCRASH">>,
    [A] = same_shard_dns(PK, 4, 1),
    [B] = same_shard_dns(PK, 5, 1),
    ShardA = emqx_bcast_index_owner:shard_of({PK, A}),
    ShardB = emqx_bcast_index_owner:shard_of({PK, B}),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"owner crash before flush">>),
    Did = delivery_id_off_device_shards(PK, [A, B]),
    {ok, _} = emqx_bcast_storage:create_delivery(Did, MsgGuid, PK, <<"tpl">>, [A, B], 2),
    ok = emqx_bcast_index_owner:rebuild_index(),
    {DeliveryShard, DeliveryName, _} = delivery_owner(Did),
    %% Hold the normal flush timer before the ACK is committed. Waiting for
    %% the cache after the fact is racy: the 10 ms timer can persist the ACK
    %% between the wait and the crash.
    ok = hold_owner_ack_flush(Did),
    counted = emqx_bcast_storage:process_ack(PK, A, Did),
    ok = wait_delivery_cache(Did),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_acked, Did)),
    %% Keep the ACK volatile, then crash the owner: the cast has been received,
    %% the durable snapshot has not been written.
    OldOwner = whereis(DeliveryName),
    exit(OldOwner, kill),
    ?assert(
        wait_until(
            fun() ->
                case whereis(DeliveryName) of
                    undefined -> false;
                    OldOwner -> false;
                    Pid -> erlang:is_process_alive(Pid)
                end
            end,
            200
        )
    ),
    NewOwner = whereis(DeliveryName),
    ?assert(wait_until(fun() -> shard_active(DeliveryShard) end, 400)),
    %% No rebuild_index/1 call: only the source retry and the shard's targeted
    %% activation can make the ACK durable.
    ok = wait_delivery_acked(Did, [A]),
    ok = wait_pending_acks_empty(ShardA),
    ?assertMatch([#bcast_msg{}], mnesia:dirty_read(bcast_msg, Did)),
    ?assertEqual(1, delivery_pending(Did)),
    ok = assert_late_ack(PK, A, B, Did),
    [{B, {ok, [_]}}] = emqx_bcast_storage:claim_want_next_batch([
        #{residual => true, clientid => B, product_key => PK, topics => [{<<"tpl">>, 1}]}
    ]),
    counted = emqx_bcast_storage:process_ack(PK, B, Did),
    ok = wait_delivery_rows_gone(Did),
    ok = wait_pending_acks_empty(ShardB),
    ?assert(erlang:is_process_alive(NewOwner)),
    OwnerState = sys:get_state(DeliveryName),
    ?assertNot(maps:is_key(Did, maps:get(delivery_acks, OwnerState))).

-doc "A source restart before or after the ACK commits leaves one pending device once confirmed.".
t_source_crash_targeted_activation_skips_acked_device(_Config) ->
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"source crash ack">>),
    source_crash(before_commit, MsgGuid),
    source_crash(after_commit, MsgGuid).

source_crash(When, MsgGuid) ->
    PK = <<"PACKSRCCRASH">>,
    [A] = same_shard_dns(PK, 4, 1),
    [B] = same_shard_dns(PK, 5, 1),
    ShardA = emqx_bcast_index_owner:shard_of({PK, A}),
    ShardB = emqx_bcast_index_owner:shard_of({PK, B}),
    Did = delivery_id_off_shards(PK, [A, B], [0]),
    {ok, _} = emqx_bcast_storage:create_delivery(Did, MsgGuid, PK, <<"tpl">>, [A, B], 2),
    ok = emqx_bcast_index_owner:rebuild_index(),
    ok = buffer_one_ack(PK, A, Did),
    case When of
        before_commit ->
            ok = wait_pending_acks_present(ShardA);
        after_commit ->
            ok = flush_and_wait_acked(Did, [A]),
            ok = wait_pending_acks_empty(ShardA)
    end,
    ?assertEqual(1, emqx_bcast_storage:pending_delivery_count()),
    NameA = index_shard_name(ShardA),
    OldPid = whereis(NameA),
    exit(OldPid, kill),
    ?assert(
        wait_until(
            fun() ->
                case whereis(NameA) of
                    undefined -> false;
                    OldPid -> false;
                    Pid -> erlang:is_process_alive(Pid)
                end
            end,
            200
        )
    ),
    ?assert(wait_until(fun() -> shard_active(ShardA) end, 400)),
    case When of
        before_commit ->
            ?assertEqual([Did], device_order(PK, A)),
            ?assertEqual(2, emqx_bcast_storage:pending_delivery_count()),
            ok = flush_and_wait_acked(Did, [A]);
        after_commit ->
            ?assertEqual([], device_order(PK, A))
    end,
    ok = assert_late_ack(PK, A, B, Did),
    ok = wait_pending_acks_empty(ShardA),
    ?assertEqual(1, delivery_pending(Did)),
    ?assertMatch([#bcast_msg{}], mnesia:dirty_read(bcast_msg, Did)),
    [{B, {ok, [_]}}] = emqx_bcast_storage:claim_want_next_batch([
        #{residual => true, clientid => B, product_key => PK, topics => [{<<"tpl">>, 1}]}
    ]),
    counted = emqx_bcast_storage:process_ack(PK, B, Did),
    ok = wait_delivery_rows_gone(Did),
    ?assertEqual(0, emqx_bcast_storage:pending_delivery_count()),
    ok = wait_pending_acks_empty(ShardB).

-doc "A shard keeps its index on an uncertain read and skips a delivery completed after the scan.".
t_rebuild_skips_completed_projection(_Config) ->
    PK = <<"PSTALEPROJ">>,
    [DN] = same_shard_dns(PK, 4, 1),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"completed projection">>),
    Did = delivery_id_off_shards(PK, [DN], [0]),
    {ok, Delivery} = create_tpl_delivery(Did, MsgGuid, PK, [DN]),
    Proj = [{Did, MsgGuid, PK, <<"tpl">>, 1, 1, [DN], Delivery#bcast_msg.created_at}],
    Activate = fun() -> gen_server:call(index_shard_name(4), {activate, Proj, normal}) end,
    complete = emqx_bcast_storage:flush_delivery_acks(Did, [DN]),
    meck:new(mnesia, [passthrough, no_link]),
    try
        meck:expect(mnesia, read, fun
            (bcast_msg, Key, read) when Key =:= Did -> mnesia:abort(injected);
            (Tab, Key, Lock) -> meck:passthrough([Tab, Key, Lock])
        end),
        ?assertMatch({error, _}, Activate()),
        ?assertEqual(1, emqx_bcast_storage:pending_delivery_count_for({PK, DN}))
    after
        meck:unload(mnesia)
    end,
    ?assertEqual(0, Activate()),
    ?assertEqual(0, emqx_bcast_storage:pending_delivery_count_for({PK, DN})).

-doc "Management and activation keep legacy ACKs when a flush converts accounting into a marker during recovery.".
t_legacy_conversion_preserves_acks(_Config) ->
    lists:foreach(fun check_legacy_conversion/1, [management, activation]).

check_legacy_conversion(Mode) ->
    PK = atom_to_binary(Mode),
    [First] = same_shard_dns(PK, 4, 1),
    [Second] = same_shard_dns(PK, 5, 1),
    [Third] = same_shard_dns(PK, 6, 1),
    DNs = [First, Second, Third],
    {_ApiMsgId, MsgGuid} = create_test_msg(PK),
    Did = delivery_id_off_shards(PK, DNs, [0]),
    {ok, _} = create_tpl_delivery(Did, MsgGuid, PK, DNs),
    ok = mnesia:dirty_write(#bcast_msg_part_accounted{delivery_id = Did, shard = 4, acked = 1}),
    Reader =
        case Mode of
            management -> self();
            activation -> whereis(index_shard_name(4))
        end,
    meck:new(mnesia, [passthrough, no_link]),
    try
        meck:expect(mnesia, dirty_read, fun
            (bcast_msg_acked, Key) when Key =:= Did, self() =:= Reader ->
                Rows = meck:passthrough([bcast_msg_acked, Key]),
                pending = emqx_bcast_storage:flush_delivery_acks(Did, [Second]),
                Rows;
            (Tab, Key) ->
                meck:passthrough([Tab, Key])
        end),
        case Mode of
            management ->
                ?assert(lists:member(delivery_pending(Did), [1, 2]));
            activation ->
                ?assert(is_integer(emqx_bcast_index_owner:local_handle(4, {activate}, 8000))),
                ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, First}))
        end
    after
        meck:unload(mnesia)
    end,
    ?assertEqual([], mnesia:dirty_read(bcast_msg_part_accounted, Did)),
    ?assertEqual(1, delivery_pending(Did)).

-doc "An activation slice that reaches a shard with no local target devices and\n"
"no delivery ownership must not recover ACK evidence: recovery would partition\n"
"another shard's device list for a set this shard can never index.".
t_activation_skips_ack_recovery_without_local_targets(_Config) ->
    PK = <<"PACKSKIP">>,
    [A, B] = same_shard_dns(PK, 7, 2),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"activation ack skip">>),
    Did = delivery_id_off_device_shards(PK, [A, B]),
    {ok, Delivery} = create_tpl_delivery(Did, MsgGuid, PK, [A, B]),
    %% Durable evidence exists, so an unconditional recovery call would have
    %% real work to do.
    ok = mnesia:dirty_write(#bcast_msg_acked{delivery_id = Did, device_names = [A]}),
    ok = emqx_bcast_index_owner:rebuild_index(),
    OwnerShard = emqx_bcast_index_owner:shard_of_delivery(Did),
    TargetShard = hd([
        S
     || S <- lists:seq(0, emqx_bcast_index_owner:shard_count() - 1),
        S =/= emqx_bcast_index_owner:shard_of({PK, A}),
        S =/= OwnerShard
    ]),
    TargetName = index_shard_name(TargetShard),
    TargetPid = whereis(TargetName),
    Calls = atomics:new(1, []),
    meck:new(emqx_bcast_storage, [passthrough, no_link]),
    try
        meck:expect(emqx_bcast_storage, recovered_acked_devices, fun(Delivery0) ->
            case self() =:= TargetPid of
                true -> atomics:add(Calls, 1, 1);
                false -> ok
            end,
            meck:passthrough([Delivery0])
        end),
        Proj = [
            {
                Did,
                MsgGuid,
                PK,
                <<"tpl">>,
                2,
                2,
                [A, B],
                Delivery#bcast_msg.created_at
            }
        ],
        ?assertEqual(
            0, gen_server:call(TargetName, {activate, Proj, normal}, 30000)
        )
    after
        meck:unload(emqx_bcast_storage)
    end,
    ?assertEqual(0, atomics:get(Calls, 1)),
    ?assertEqual(#{}, maps:get(entries, sys:get_state(TargetName))),
    %% The row's real device shard is unchanged: A is durable-acked, B pending.
    ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, A})),
    ?assertEqual({ok, [Did]}, emqx_bcast_storage:get_device_deliveries({PK, B})).

-doc "A delivery without legacy accounting rows must not partition its target\n"
"device list. With no ACK evidence the result is empty, and marker-only evidence\n"
"is already the answer; hashing every device would only add a full list walk to\n"
"the first ACK of every delivery.".
t_empty_acked_evidence_skips_device_partitioning(_Config) ->
    PK = <<"PEMPTYACK">>,
    DNs = [
        <<"DEMPTYACK_", (integer_to_binary(I))/binary>>
     || I <- lists:seq(1, 500)
    ],
    [A | _] = DNs,
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"empty ack evidence">>),
    Did = emqx_bcast_utils:gen_guid(),
    {ok, Delivery} = create_tpl_delivery(Did, MsgGuid, PK, DNs),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_acked, Did)),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_part_accounted, Did)),
    Parent = self(),
    Calls = atomics:new(1, []),
    meck:new(emqx_bcast_index_owner, [passthrough, no_link]),
    try
        meck:expect(emqx_bcast_index_owner, shard_of, fun(Key) ->
            case self() =:= Parent of
                true -> atomics:add(Calls, 1, 1);
                false -> ok
            end,
            meck:passthrough([Key])
        end),
        ?assertEqual(0, sets:size(emqx_bcast_storage:recovered_acked_devices(Delivery))),
        ok = mnesia:dirty_write(#bcast_msg_acked{delivery_id = Did, device_names = [A]}),
        MarkerOnly = emqx_bcast_storage:recovered_acked_devices(Delivery),
        ?assertEqual(1, sets:size(MarkerOnly)),
        ?assert(sets:is_element(A, MarkerOnly))
    after
        meck:unload(emqx_bcast_index_owner)
    end,
    ?assertEqual(0, atomics:get(Calls, 1)).

-doc "A claim reads only the message ID, topic template and expiry from the delivery row.".
t_claim_projection_avoids_full_canonical_lookup(_Config) ->
    PK = <<"PCLAIMPROJ">>,
    [DN] = same_shard_dns(PK, 7, 1),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"claim projection">>),
    Did = emqx_bcast_utils:gen_guid(),
    DeviceNames = [DN | [<<"unused-", (integer_to_binary(I))/binary>> || I <- lists:seq(1, 10000)]],
    {ok, #bcast_msg{expires_at = ExpiresAt}} = create_tpl_delivery(Did, MsgGuid, PK, DeviceNames),
    ClaimPid = whereis(index_shard_name(emqx_bcast_index_owner:shard_of({PK, DN}))),
    Parent = self(),
    Tracer = spawn(fun() -> claim_projection_tracer(Parent) end),
    Pattern = [{'_', [], [{return_trace}]}],
    try
        1 = erlang:trace(ClaimPid, true, [call, {tracer, Tracer}]),
        1 = erlang:trace_pattern({ets, lookup, 2}, Pattern, [local]),
        1 = erlang:trace_pattern({ets, select, 2}, Pattern, [local]),
        [{DN, {ok, [_]}}] = emqx_bcast_storage:claim_want_next_batch([
            #{residual => true, clientid => DN, product_key => PK, topics => [{<<"tpl">>, 1}]}
        ]),
        _ = sys:get_state(ClaimPid),
        Tracer ! {collect, self()},
        receive
            {projection_calls, Calls} ->
                ?assertEqual([], [Args || {lookup, [bcast_msg, _] = Args} <- Calls]),
                ?assertMatch(
                    [[[MsgGuid, <<"tpl">>, ExpiresAt]]],
                    [Result || {return_from, {ets, select, 2}, Result} <- Calls]
                )
        after 5000 -> ct:fail(missing_claim_projection_trace)
        end
    after
        _ = erlang:trace(ClaimPid, false, [call]),
        _ = erlang:trace_pattern({ets, lookup, 2}, false, [local]),
        _ = erlang:trace_pattern({ets, select, 2}, false, [local]),
        Tracer ! stop
    end.

claim_projection_tracer(Parent) ->
    claim_projection_tracer(Parent, []).

claim_projection_tracer(Parent, Calls) ->
    receive
        {trace, _, call, {ets, Fun, Args}} ->
            claim_projection_tracer(Parent, [{Fun, Args} | Calls]);
        {trace, _, return_from, MFA, Result} ->
            claim_projection_tracer(Parent, [{return_from, MFA, Result} | Calls]);
        {collect, From} ->
            From ! {projection_calls, lists:reverse(Calls)},
            claim_projection_tracer(Parent, Calls);
        stop ->
            ok
    end.

-doc "When ACK reads fail, PendingCount uses the first positive legacy count or the full target count.".
t_delivery_read_failure_uses_conservative_legacy_count(_Config) ->
    PK = <<"PMGMTFALLBACK">>,
    [DN1, DN2, DN3] = same_shard_dns(PK, 7, 3),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"management fallback">>),
    Did = emqx_bcast_utils:gen_guid(),
    {ok, Delivery} = emqx_bcast_storage:create_delivery(
        Did, MsgGuid, PK, <<"tpl">>, [DN1, DN2, DN3], 3
    ),
    ok = mnesia:dirty_write(#bcast_msg_meta_counter{delivery_id = Did, counter = 1}),
    ok = mnesia:dirty_write(#bcast_msg_meta{
        delivery_id = Did,
        msg_id = MsgGuid,
        topic_template = <<"tpl">>,
        counter = 2
    }),
    meck:new(mnesia, [passthrough, no_link]),
    try
        meck:expect(mnesia, dirty_read, fun
            (bcast_msg_acked, Key) when Key =:= Did -> error(injected);
            (Tab, Key) -> meck:passthrough([Tab, Key])
        end),
        ?assertMatch({ok, #bcast_msg{counter = 1}, _}, emqx_bcast_storage:get_delivery(Did)),
        ok = mnesia:dirty_delete(bcast_msg_meta_counter, Did),
        ?assertMatch({ok, #bcast_msg{counter = 2}, _}, emqx_bcast_storage:get_delivery(Did)),
        ok = mnesia:dirty_delete(bcast_msg_meta, Did),
        ok = mnesia:dirty_write(Delivery#bcast_msg{counter = 1}),
        ?assertMatch({ok, #bcast_msg{counter = 1}, _}, emqx_bcast_storage:get_delivery(Did)),
        ok = mnesia:dirty_write(Delivery#bcast_msg{counter = 0}),
        ?assertMatch({ok, #bcast_msg{counter = 3}, _}, emqx_bcast_storage:get_delivery(Did))
    after
        meck:unload(mnesia)
    end.

-doc "PendingCount counts each unacknowledged device once even if the legacy target list has duplicates.".
t_legacy_duplicate_device_names_project_unique_pending(_Config) ->
    PK = <<"PDUPDELIVERY">>,
    [A, B] = same_shard_dns(PK, 7, 2),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"duplicate legacy devices">>),
    Did = emqx_bcast_utils:gen_guid(),
    {ok, Delivery} = emqx_bcast_storage:create_delivery(Did, MsgGuid, PK, <<"tpl">>, [A, A, B], 3),
    {atomic, ok} = mnesia:transaction(fun() ->
        mnesia:write(Delivery#bcast_msg{counter = 3})
    end),
    ok = mnesia:dirty_write(#bcast_msg_acked{delivery_id = Did, device_names = [A]}),
    ?assertEqual(1, delivery_pending(Did)).

-doc "All delivery delete paths acquire the same five write locks in order and delete the delivery row last.".
t_delete_paths_share_ack_lock_order(_Config) ->
    lists:foreach(fun run_delete_lock_order_case/1, [single, bulk, expiry, legacy_completed, flush]).

run_delete_lock_order_case(Mode) ->
    PK = <<"PDELLOCK">>,
    [DN] = same_shard_dns(PK, 7, 1),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"delete lock order">>),
    Did = emqx_bcast_utils:gen_guid(),
    {ok, Delivery} = emqx_bcast_storage:create_delivery(Did, MsgGuid, PK, <<"tpl">>, [DN], 1),
    case Mode of
        expiry ->
            {atomic, ok} = mnesia:transaction(fun() ->
                mnesia:write(Delivery#bcast_msg{expires_at = emqx_bcast_utils:now_sec() - 61})
            end);
        legacy_completed ->
            ok = mnesia:dirty_write(#bcast_msg_acked{delivery_id = Did, device_names = [DN]}),
            ok = mnesia:dirty_write(#bcast_msg_meta{delivery_id = Did, counter = 0}),
            ok = mnesia:dirty_write(#bcast_msg_meta_counter{delivery_id = Did, counter = 0});
        single ->
            ok;
        bulk ->
            ok;
        flush ->
            ok
    end,
    Order = trace_delete_lock_order(Did, fun() ->
        case Mode of
            single ->
                ok = emqx_bcast_storage:delete_delivery(Did);
            bulk ->
                gen_server:call(index_shard_name(0), {delete_delivery_rows, [Did]}, 30000);
            expiry ->
                emqx_bcast_storage:cleanup_expired();
            legacy_completed ->
                emqx_bcast_index_owner:cleanup_completed_deliveries();
            flush ->
                complete =
                    emqx_bcast_storage:flush_delivery_acks(Did, sets:from_list([DN]))
        end
    end),
    ok = wait_delivery_rows_gone(Did),
    assert_delete_lock_order(Mode, Did, Order).

trace_delete_lock_order(Did, Fun) ->
    Tab = ets:new(bcast_delete_lock_order, [public, ordered_set]),
    Record = fun(Op, Table, Key) ->
        case Key =:= Did andalso lists:member(Table, lock_order_tables()) of
            true ->
                ets:insert(Tab, {erlang:unique_integer([monotonic]), Op, Table});
            false ->
                ok
        end
    end,
    meck:new(mnesia, [passthrough, no_link]),
    try
        meck:expect(mnesia, lock, fun
            ({record, Table, Key}, write) ->
                Record(lock, Table, Key),
                meck:passthrough([{record, Table, Key}, write]);
            (Lock, Kind) ->
                meck:passthrough([Lock, Kind])
        end),
        meck:expect(mnesia, read, fun
            (Table, Key, write) ->
                Record(read, Table, Key),
                meck:passthrough([Table, Key, write]);
            (Table, Key, Lock) ->
                meck:passthrough([Table, Key, Lock])
        end),
        meck:expect(mnesia, wread, fun({Table, Key}) ->
            Record(wread, Table, Key),
            meck:passthrough([{Table, Key}])
        end),
        meck:expect(mnesia, delete, fun({Table, Key}) ->
            Record(delete, Table, Key),
            meck:passthrough([{Table, Key}])
        end),
        meck:expect(mnesia, delete_object, fun(Record0) ->
            {Table, Key} = lock_order_record_key(Record0),
            Record(delete_object, Table, Key),
            meck:passthrough([Record0])
        end),
        _ = Fun()
    after
        meck:unload(mnesia)
    end,
    Events = lists:sort(ets:tab2list(Tab)),
    ets:delete(Tab),
    #{
        events => Events,
        first => lock_order_first(Events)
    }.

lock_order_tables() ->
    [
        bcast_msg_acked,
        bcast_msg_part_accounted,
        bcast_msg_meta,
        bcast_msg_meta_counter,
        bcast_msg
    ].

lock_order_record_key(#bcast_msg_acked{delivery_id = Did}) ->
    {bcast_msg_acked, Did};
lock_order_record_key(#bcast_msg_part_accounted{delivery_id = Did}) ->
    {bcast_msg_part_accounted, Did};
lock_order_record_key(#bcast_msg_meta{delivery_id = Did}) ->
    {bcast_msg_meta, Did};
lock_order_record_key(#bcast_msg_meta_counter{delivery_id = Did}) ->
    {bcast_msg_meta_counter, Did};
lock_order_record_key(#bcast_msg{delivery_id = Did}) ->
    {bcast_msg, Did};
lock_order_record_key(_) ->
    {unknown, undefined}.

lock_order_first(Events) ->
    lists:foldl(
        fun
            ({Seq, Op, Table}, Acc) when Op =:= lock; Op =:= read; Op =:= wread ->
                maps:update_with(Table, fun(Old) -> min(Old, Seq) end, Seq, Acc);
            (_, Acc) ->
                Acc
        end,
        #{},
        Events
    ).

assert_delete_lock_order(Mode, Did, #{events := Events, first := First}) ->
    ?assertNotEqual([], Events),
    ?assertMatch({_, delete, bcast_msg}, lists:last(Events)),
    assert_strict_adjacent_order(lock_order_tables(), First),
    ct:pal("BCAST_DELETE_LOCK_ORDER ~p did=~s events=~p", [Mode, Did, Events]).

assert_strict_before(Left, Right, First) ->
    ?assert(maps:is_key(Left, First)),
    ?assert(maps:is_key(Right, First)),
    ?assert(maps:get(Left, First) < maps:get(Right, First)).

assert_strict_adjacent_order([Left, Right | Rest], First) ->
    assert_strict_before(Left, Right, First),
    assert_strict_adjacent_order([Right | Rest], First);
assert_strict_adjacent_order(_, _) ->
    ok.

-doc "A lone legacy counter cannot delete a new delivery without legacy meta.\n"
"The orphan counter must be retired so it cannot occupy the bounded sweep\n"
"budget forever, but the live delivery's unflushed ACK must survive.".
t_legacy_completed_requires_meta(_Config) ->
    PK = <<"PLEGACYCNT">>,
    [A] = same_shard_dns(PK, 7, 1),
    [B] = same_shard_dns(PK, 8, 1),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"legacy counter only">>),
    Did = delivery_id_off_device_shards(PK, [A, B]),
    {ok, _} = emqx_bcast_storage:create_delivery(Did, MsgGuid, PK, <<"tpl">>, [A, B], 2),
    _ = delivery_owner(Did),
    ok = hold_owner_ack_flush(Did),
    counted = emqx_bcast_storage:process_ack(PK, A, Did),
    ok = wait_delivery_cache(Did),
    ?assert(owner_has_ack_state(Did)),
    ok = mnesia:dirty_write(#bcast_msg_meta_counter{delivery_id = Did, counter = 0}),
    ok = emqx_bcast_index_owner:cleanup_completed_deliveries(),
    ?assertMatch([#bcast_msg{}], mnesia:dirty_read(bcast_msg, Did)),
    ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, A})),
    ?assertEqual({ok, [Did]}, emqx_bcast_storage:get_device_deliveries({PK, B})),
    %% The delivery is still live, so cleanup must not confirm A's volatile
    %% ACK or clear the owner cache.
    ?assert(owner_has_ack_state(Did)),
    %% The orphan marker is gone, which lets the next bounded sweep reach rows
    %% behind it.
    ?assertEqual([], mnesia:dirty_read(bcast_msg_meta_counter, Did)),
    ok = force_delivery_ack_flush(Did),
    ok = wait_delivery_acked(Did, [A]).

-doc "Concurrent create and ack transactions complete without lock-order failures.".
t_concurrent_create_ack_lock_order(_Config) ->
    PK = <<"PLOCK">>,
    DN = <<"DLOCK">>,
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"lock payload">>),
    DeliveryIds = [emqx_bcast_utils:gen_guid() || _ <- lists:seq(1, 16)],
    lists:foreach(
        fun(Did) ->
            {ok, _} = emqx_bcast_storage:create_delivery(Did, MsgGuid, PK, <<"tpl">>, [DN], 1)
        end,
        DeliveryIds
    ),
    Parent = self(),
    AckPids = [
        spawn(fun() ->
            Result = emqx_bcast_storage:process_ack(PK, DN, Did),
            Parent ! {ack_result, self(), Result}
        end)
     || Did <- DeliveryIds
    ],
    CreatePids = [
        spawn(fun() ->
            Payload = crypto:strong_rand_bytes(8),
            Hash = crypto:hash(sha256, Payload),
            {NewApiId, NewMsgId} = emqx_bcast_id:generate_message_id(),
            NewDid = emqx_bcast_utils:gen_guid(),
            Result = emqx_bcast_storage:create_message_and_delivery(
                Payload, Hash, NewApiId, NewMsgId, NewDid, PK, <<"tpl">>, [DN]
            ),
            Parent ! {create_result, self(), Result}
        end)
     || _ <- lists:seq(1, 16)
    ],
    AckResults = [
        receive
            {ack_result, P, R} -> R
        end
     || P <- AckPids
    ],
    CreateResults = [
        receive
            {create_result, P, R} -> R
        end
     || P <- CreatePids
    ],
    lists:foreach(fun(R) -> ?assertEqual(counted, R) end, AckResults),
    lists:foreach(fun(R) -> ?assertMatch({ok, _, _}, R) end, CreateResults),
    ?assertEqual(16, emqx_bcast_storage:pending_delivery_count()).

-doc "Concurrent create + ack must not deadlock and must still clean up every\n"
"acked delivery's canonical and aggregate ACK rows.".
t_concurrent_create_ack_no_deadlock_clears(_Config) ->
    PK = <<"PCNCL">>,
    DN = <<"DCNCL">>,
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"concurrent lock">>),
    N = 20,
    DeliveryIds = [emqx_bcast_utils:gen_guid() || _ <- lists:seq(1, N)],
    lists:foreach(
        fun(Did) ->
            {ok, _} = emqx_bcast_storage:create_delivery(Did, MsgGuid, PK, <<"tpl">>, [DN], 1)
        end,
        DeliveryIds
    ),
    Parent = self(),
    AckPids = [
        spawn(fun() ->
            Parent ! {ack_result, self(), emqx_bcast_storage:process_ack(PK, DN, Did)}
        end)
     || Did <- DeliveryIds
    ],
    %% Interleave fresh creates to exercise the create vs complete lock order.
    CreatePids = [
        spawn(fun() ->
            Payload = crypto:strong_rand_bytes(8),
            Hash = crypto:hash(sha256, Payload),
            {NewApiId, NewMsgId} = emqx_bcast_id:generate_message_id(),
            NewDid = emqx_bcast_utils:gen_guid(),
            Parent !
                {create_result, self(),
                    emqx_bcast_storage:create_message_and_delivery(
                        Payload, Hash, NewApiId, NewMsgId, NewDid, PK, <<"tpl">>, [DN]
                    )}
        end)
     || _ <- lists:seq(1, N)
    ],
    AckResults = [
        receive
            {ack_result, P, R} -> R
        end
     || P <- AckPids
    ],
    CreateResults = [
        receive
            {create_result, P, R} -> R
        end
     || P <- CreatePids
    ],
    lists:foreach(fun(R) -> ?assertEqual(counted, R) end, AckResults),
    lists:foreach(fun(R) -> ?assertMatch({ok, _, _}, R) end, CreateResults),
    %% Every acked delivery (the original N) must be fully cleaned up.
    lists:foreach(fun(Did) -> ok = wait_delivery_rows_gone(Did) end, DeliveryIds).

-doc "Restarting worker pools releases tagged inflight claims.".
t_worker_pool_restart_recovers_inflight(_Config) ->
    PK = <<"PRESTART">>,
    DN = <<"DRESTART">>,
    Tag = 888888,
    Shard = emqx_bcast_pull_shard:shard_of(PK, DN),
    _ = create_tagged_claim(PK, DN, Tag),
    seed_claim_row(PK, DN, Tag, erlang:system_time(millisecond), Shard),
    ok = emqx_bcast_sup:restart_pools(2),
    ?assert(
        wait_until(
            fun() -> row_claim_of(PK, DN) =:= undefined end,
            100
        )
    ),
    ?assert(
        wait_until(
            fun() ->
                case emqx_bcast_storage:get_device_delivery_entries({PK, DN}) of
                    {ok, [{_, stored}]} -> true;
                    _ -> false
                end
            end,
            100
        )
    ).

-doc "A pools restart with no claim rounds in flight must still release\n"
"the per-shard restart guard: the completion cast must reach every shard,\n"
"otherwise pools_restarting stays true until the watchdog, stalling\n"
"flush_buffer3 submissions and rejecting any subsequent restart.".
t_pools_restart_without_inflight_marks(_Config) ->
    Baseline = bcast_pool_worker_count(bcast_pull_worker_pool_sup),
    ok = emqx_bcast_sup:restart_pools(Baseline),
    ?assert(
        wait_until(
            fun() -> bcast_pool_worker_count(bcast_pull_worker_pool_sup) =:= Baseline end,
            100
        )
    ),
    %% A second restart immediately after must not be rejected by the
    %% reentry guard even though the first restart had no marks to replay.
    ok = emqx_bcast_sup:restart_pools(Baseline + 1),
    ?assert(
        wait_until(
            fun() -> bcast_pool_worker_count(bcast_pull_worker_pool_sup) =:= Baseline + 1 end,
            100
        )
    ),
    ok = emqx_bcast_sup:restart_pools(Baseline),
    ?assert(
        wait_until(
            fun() -> bcast_pool_worker_count(bcast_pull_worker_pool_sup) =:= Baseline end,
            100
        )
    ).

bcast_pool_worker_count(PoolSupId) ->
    {_, Pid, _, _} = lists:keyfind(PoolSupId, 1, supervisor:which_children(emqx_bcast_sup)),
    length(supervisor:which_children(Pid)).

-doc "Disconnecting a client whose window holds a timestamped\n"
"ack-in-flight entry must not crash the pull shard: the keep/release\n"
"partition of the window matches the two inflight states explicitly\n"
"(a {true, Ts} entry fed to lists:partition/2 as a predicate result\n"
"raises case_clause and kills the shard mid-cleanup).".
t_cleanup_client_with_timestamped_ack_in_flight(_Config) ->
    PK = <<"PTCIF">>,
    DN = <<"DTCIF">>,
    Shard = emqx_bcast_pull_shard:shard_of(PK, DN),
    Name = emqx_bcast_pull_shard:shard_name(Shard),
    ShardPid = whereis(Name),
    MRef = monitor(process, ShardPid),
    Client = spawn(fun() -> timer:sleep(60_000) end),
    gen_server:cast(Name, {client_connected, DN, Client, PK}),
    %% sync barrier: the cast created the state row
    _ = sys:get_state(Name),
    Tab = emqx_bcast_pull_shard:tab(Shard, bcast_client_state),
    [Row] = ets:lookup(Tab, {PK, DN}),
    Did = emqx_bcast_utils:gen_guid(),
    Ts = erlang:system_time(millisecond),
    ets:insert(Tab, Row#bcast_client_state{inflight = [{Did, {true, Ts}}]}),
    %% the client disconnects while its ack is still awaiting core
    %% confirmation; the hook casts client_disconnected to the shard
    gen_server:cast(Name, {client_disconnected, DN, Client, PK}),
    %% sync barrier: the cast is ordered before this call (same sender),
    %% so a reply guarantees the cleanup ran (or crashed the shard)
    _ = sys:get_state(Name),
    %% the ack-in-flight entry kept its row; nothing was released
    [#bcast_client_state{inflight = [{Did, {true, Ts}}]}] = ets:lookup(Tab, {PK, DN}),
    %% the shard survived the cleanup
    ?assertEqual(ShardPid, whereis(Name)),
    receive
        {'DOWN', MRef, process, ShardPid, Reason} -> ct:fail({shard_died, Reason})
    after 0 ->
        ok
    end,
    demonitor(MRef, [flush]).

-doc "A stale deliver_results generation cannot clear the current inflight mark.".
t_stale_deliver_results_keep_current_generation(_Config) ->
    PK = <<"PSTALE">>,
    DN = <<"DSTALE">>,
    OldTag = 777777,
    NewTag = 777778,
    Shard = emqx_bcast_pull_shard:shard_of(PK, DN),
    _Map = create_tagged_claim(PK, DN, OldTag),
    %% The current row claim round is NewTag; a deliver_results batch for
    %% the stale OldTag round must not clear it (only release OldTag).
    seed_claim_row(PK, DN, NewTag, erlang:system_time(millisecond), Shard),
    gen_server:cast(
        emqx_bcast_pull_shard:shard_name(Shard),
        {deliver_results, [{DN, no_more}], [{DN, OldTag, PK}]}
    ),
    _ = sys:get_state(emqx_bcast_pull_shard:shard_name(Shard)),
    ?assertMatch({NewTag, _}, row_claim_of(PK, DN)),
    ?assert(
        wait_until(
            fun() ->
                case emqx_bcast_storage:get_device_delivery_entries({PK, DN}) of
                    {ok, [{_, stored}]} -> true;
                    _ -> false
                end
            end,
            100
        )
    ),
    cleanup_row(PK, DN).

-doc "An empty claim result after an RPC timeout releases the tagged pending entry.".
t_failed_claim_result_releases_pending_generation(_Config) ->
    PK = <<"PTIMEOUT">>,
    DN = <<"DTIMEOUT">>,
    Tag = 999999,
    Shard = emqx_bcast_pull_shard:shard_of(PK, DN),
    _ = create_tagged_claim(PK, DN, Tag),
    seed_claim_row(PK, DN, Tag, erlang:system_time(millisecond), Shard),
    gen_server:cast(
        emqx_bcast_pull_shard:shard_name(Shard),
        {deliver_results, [], [{DN, Tag, PK}]}
    ),
    _ = sys:get_state(emqx_bcast_pull_shard:shard_name(Shard)),
    ?assert(wait_until(fun() -> row_claim_of(PK, DN) =:= undefined end, 100)),
    ?assert(
        wait_until(
            fun() ->
                case emqx_bcast_storage:get_device_delivery_entries({PK, DN}) of
                    {ok, [{_, stored}]} -> true;
                    _ -> false
                end
            end,
            100
        )
    ),
    cleanup_row(PK, DN).

-doc "A malformed deliver_results batch must not crash the pull shard\n"
"(regression: a timed-out claim leg used to leak an {'EXIT', _} tuple as\n"
"the improper tail of the result list, maps:from_list raised badarg, and\n"
"the shard died up to max_restart_intensity at 800k devices).".
t_malformed_deliver_results_do_not_crash_shard(_Config) ->
    PK = <<"PMALFORM">>,
    DN = <<"DMALFORM">>,
    Shard = emqx_bcast_pull_shard:shard_of(PK, DN),
    Name = emqx_bcast_pull_shard:shard_name(Shard),
    Pid = whereis(Name),
    ?assert(is_pid(Pid)),
    %% Improper tail exactly as the crash logs showed: proper prefix then
    %% {'EXIT', {timeout, {gen_server, call, ...}}} consed as the tail.
    Bad = [
        {DN, no_more}
        | {'EXIT',
            {timeout, {gen_server, call, [emqx_bcast_index_owner_0, {claim, [], node()}, 5000]}}}
    ],
    gen_server:cast(Name, {deliver_results, Bad, [{DN, 424242, PK}]}),
    %% A fully non-list batch (worker crashed before assembling pairs).
    gen_server:cast(
        Name,
        {deliver_results, {'EXIT', noproc}, [{DN, 424243, PK}]}
    ),
    %% Barrier on the shard: it must be alive and unchanged after both.
    _ = sys:get_state(Name),
    ?assertEqual(Pid, whereis(Name)),
    cleanup_row(PK, DN).

create_tagged_claim(PK, DN, Tag) ->
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"tagged claim">>),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [DN]),
    [{DN, {ok, [Map]}}] = emqx_bcast_storage:claim_want_next_batch([
        #{
            clientid => DN,
            product_key => PK,
            topics => [{<<"tpl">>, 1}],
            claim_tag => Tag
        }
    ]),
    Map.

create_test_msg(Payload) ->
    {ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    Hash = crypto:hash(sha256, Payload),
    emqx_bcast_storage:create_message(ApiMsgId, MsgGuid, Hash, Payload),
    {ApiMsgId, MsgGuid}.

create_tpl_delivery(Did, MsgGuid, PK, DNs) ->
    emqx_bcast_storage:create_delivery(Did, MsgGuid, PK, <<"tpl">>, DNs, length(DNs)).

%% Single-shard op-capacity probe: all devices are forced onto ONE shard
%% (phash2 {PK, DN} -> target), so the numbers measure that single shard
%% gen_server's real serial capacity for append (create_delivery), claim
%% (2x mnesia dirty reads + topic match) and ack (index remove + meta dec),
%% without EMQX channel/bench interference.
-doc "Single-shard append/claim/ack op capacity probe.".
t_shard_op_capacity_probe(_Config) ->
    PK = <<"P1SHARD">>,
    Target = 0,
    Schedulers = erlang:system_info(schedulers_online),
    true = wait_until(fun() -> shard_active(Target) end, 200),
    NDev = 2000,
    Depth = 20,
    DNs = same_shard_dns(PK, Target, NDev),
    ct:pal(
        "probe: schedulers=~p target_shard=~p devices=~p depth=~p entries=~p",
        [Schedulers, Target, NDev, Depth, NDev * Depth]
    ),
    {_ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    Payload = binary:copy(<<"0123456789abcdef">>, 16),
    Hash = crypto:hash(sha256, Payload),
    emqx_bcast_storage:create_message(<<"probe-api">>, MsgGuid, Hash, Payload),
    %% ---- create + append (promoter-side cost incl. mnesia tx) ----
    {CreateUs, _Dids} = timer:tc(fun() ->
        [
            begin
                Did = emqx_bcast_utils:gen_guid(),
                {ok, _} = emqx_bcast_storage:create_delivery(
                    Did, MsgGuid, PK, <<"tpl">>, DNs, NDev
                ),
                Did
            end
         || _ <- lists:seq(1, Depth)
        ]
    end),
    ct:pal(
        "create+append: ~p entries in ~p us -> ~.1f entries/s (~.1f us/entry)",
        [
            NDev * Depth,
            CreateUs,
            NDev * Depth * 1.0e6 / max(1, CreateUs),
            CreateUs / max(1, NDev * Depth)
        ]
    ),
    Entries = [
        #{residual => true, clientid => DN, product_key => PK, topics => [{<<"tpl">>, 1}]}
     || DN <- DNs
    ],
    %% ---- drain: Depth rounds of (claim NDev) -> (ack NDev), window=1 ----
    {ClaimUs, AckUs, TotalOk} =
        lists:foldl(
            fun(_, {CAcc, AAcc, OkAcc}) ->
                {CUs, Claimed} = timer:tc(fun() ->
                    emqx_bcast_storage:claim_want_next_batch(Entries)
                end),
                Acks = [
                    {PK, DN, maps:get(delivery_id, M)}
                 || {DN, {ok, [M]}} <- Claimed
                ],
                {AUs, AckRes} = timer:tc(fun() -> emqx_bcast_storage:process_ack_batch(Acks) end),
                Counted = length([1 || counted <- AckRes]),
                {CAcc + CUs, AAcc + AUs, OkAcc + Counted}
            end,
            {0, 0, 0},
            lists:seq(1, Depth)
        ),
    ct:pal(
        "claim: ~p entries in ~p us -> ~.1f entries/s (~.1f us/entry)",
        [TotalOk, ClaimUs, TotalOk * 1.0e6 / max(1, ClaimUs), ClaimUs / max(1, TotalOk)]
    ),
    ct:pal(
        "ack  : ~p entries in ~p us -> ~.1f entries/s (~.1f us/entry)",
        [TotalOk, AckUs, TotalOk * 1.0e6 / max(1, AckUs), AckUs / max(1, TotalOk)]
    ),
    Total = NDev * Depth,
    ct:pal(
        "drain(claim+ack): ~p entries in ~p us -> ~.1f entries/s combined",
        [TotalOk, ClaimUs + AckUs, TotalOk * 1.0e6 / max(1, ClaimUs + AckUs)]
    ),
    ct:pal(
        "full cycle (create+claim+ack): ~p us -> ~.1f entries/s",
        [CreateUs + ClaimUs + AckUs, Total * 1.0e6 / max(1, CreateUs + ClaimUs + AckUs)]
    ),
    %% ---- residual / ledger check ----
    {Queued, Inflight} = emqx_bcast_index_owner:gauge_sample(),
    Pending = emqx_bcast_storage:pending_delivery_count(),
    HeapBefore = shard_heap(Target),
    _ = wait_until(fun() -> emqx_bcast_intake:depth() =:= 0 end, 50),
    HeapAfter = shard_heap(Target),
    ct:pal(
        "residual: queued=~p inflight=~p pending=~p shard_heap_before=~p after=~p words",
        [Queued, Inflight, Pending, HeapBefore, HeapAfter]
    ),
    ?assertEqual(Total, TotalOk),
    ?assertEqual(0, Queued + Inflight),
    ?assertEqual(0, Pending),
    ok.

%% All device names that phash2 into the target shard.
same_shard_dns(PK, Target, N) ->
    same_shard_dns(PK, Target, N, 1, []).

%% Two device names whose index shards differ, so each device forms a delivery
%% shard of its own (the device FIFO is partitioned by device key).
two_different_shards(PK) ->
    {hd(same_shard_dns(PK, 0, 1)), hd(same_shard_dns(PK, 1, 1))}.

%% A delivery id whose ACK owner shard is distinct from every device shard in
%% DNs, so an owner restart cannot take a device index entry down with it.
delivery_id_off_device_shards(PK, DNs) ->
    delivery_id_off_shards(PK, DNs, []).

%% A delivery id whose ACK owner shard is distinct from every device shard in
%% DNs and from Excluded (for example shard 0, which serves pending_count while
%% a test has the owner suspended).
delivery_id_off_shards(PK, DNs, Excluded) ->
    DeviceShards = [emqx_bcast_index_owner:shard_of({PK, DN}) || DN <- DNs],
    delivery_id_off_shards(Excluded ++ DeviceShards, 1000).

delivery_id_off_shards(_Excluded, 0) ->
    error(no_off_shard_delivery_id);
delivery_id_off_shards(Excluded, Attempts) ->
    Did = emqx_bcast_utils:gen_guid(),
    case lists:member(emqx_bcast_index_owner:shard_of_delivery(Did), Excluded) of
        true -> delivery_id_off_shards(Excluded, Attempts - 1);
        false -> Did
    end.

same_shard_dns(_PK, _Target, 0, _I, Acc) ->
    lists:reverse(Acc);
same_shard_dns(PK, Target, Need, I, Acc) ->
    DN = <<"DN_", (integer_to_binary(I))/binary>>,
    case erlang:phash2({PK, DN}, emqx_bcast_index_owner:shard_count()) of
        Target ->
            same_shard_dns(PK, Target, Need - 1, I + 1, [DN | Acc]);
        _ ->
            same_shard_dns(PK, Target, Need, I + 1, Acc)
    end.

-doc "An active index shard must deactivate once it stops being the owner:\n"
"ownership follows the live core set, so a core joining or leaving remaps most\n"
"shards; a former owner left active would serve a stale index - entries\n"
"appended while it was not the owner are missing, and acknowledgements it\n"
"already applied are counted twice - as soon as ownership returns.".
t_index_shard_deactivates_when_ownership_moves(_Config) ->
    PK = <<"POWNERMOVE">>,
    DN = <<"DOWNERMOVE">>,
    Shard = emqx_bcast_index_owner:shard_of({PK, DN}),
    Name = list_to_atom("emqx_bcast_index_owner_" ++ integer_to_list(Shard)),
    ok = emqx_bcast_index_owner:rebuild_index(),
    ?assert(wait_until(fun() -> shard_active(Shard) end, 200)),
    %% Another node becomes the owner of this shard.
    meck:new(emqx_bcast, [passthrough, no_link]),
    try
        meck:expect(emqx_bcast, core_nodes, fun() -> ['other@nohost'] end),
        Name ! maybe_activate,
        ?assert(wait_until(fun() -> shard_active(Shard) =:= false end, 100)),
        %% The stale heap index is dropped, not kept for a later takeover.
        State = sys:get_state(Name),
        ?assertEqual(#{}, maps:get(counts, State)),
        ?assertEqual(#{}, maps:get(entries, State)),
        ?assertEqual(#{}, maps:get(queues, State))
    after
        meck:unload(emqx_bcast)
    end,
    %% Ownership comes back: the dormant shard rebuilds itself.
    ?assert(wait_until(fun() -> shard_active(Shard) end, 200)).

-doc "A durable aggregate ACK marker survives a lost legacy counter decrement.\n"
"The next device ACK unions that named evidence and completes the delivery;\n"
"the old meta rows are removed only with the complete snapshot.".
t_ack_marker_survives_lost_counter_decrement(_Config) ->
    PK = <<"PMARKERWIN">>,
    {A, B} = two_different_shards(PK),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"marker window">>),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [A, B]),
    %% Legacy-only setup: an older build persisted A's marker but lost the
    %% counter decrement. Old rows are recovery evidence, never completion
    %% counters.
    ?assertEqual({ok, [DeliveryId]}, emqx_bcast_storage:get_device_deliveries({PK, A})),
    ok = mnesia:dirty_write(#bcast_msg_acked{delivery_id = DeliveryId, device_names = [A]}),
    ok = mnesia:dirty_write(#bcast_msg_meta_counter{
        delivery_id = DeliveryId,
        counter = 2
    }),
    ?assertMatch(
        [#bcast_msg_meta_counter{counter = 2}],
        mnesia:dirty_read(bcast_msg_meta_counter, DeliveryId)
    ),
    %% The old ack had already removed A's index entry before its counter
    %% write was lost. Remove it directly so the delivery row and the durable
    %% marker remain, but no rebuild corrects the counter first.
    ?assertEqual(1, emqx_bcast_index_owner:remove_batch([{PK, A, DeliveryId}])),
    ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, A})),
    not_found = emqx_bcast_storage:process_ack(PK, A, DeliveryId),
    ?assertEqual({ok, [DeliveryId]}, emqx_bcast_storage:get_device_deliveries({PK, B})),
    ?assertEqual(1, delivery_pending(DeliveryId)),
    counted = emqx_bcast_storage:process_ack(PK, B, DeliveryId),
    ok = wait_delivery_rows_gone(DeliveryId).

-doc "A peer that has not been upgraded yet releases claims as\n"
"{claim, {PK, DN, Did}} - the nested shape that crashed the sender's own index\n"
"shards. The receiver must release it instead of crashing, and must not crash\n"
"on any shape it does not know.".
t_release_batch_accepts_legacy_entry_shape(_Config) ->
    PK = <<"PLEGACYREL">>,
    DN = <<"DLEGACYREL">>,
    Did = emqx_bcast_utils:gen_guid(),
    Shard = emqx_bcast_index_owner:shard_of({PK, DN}),
    Name = list_to_atom("emqx_bcast_index_owner_" ++ integer_to_list(Shard)),
    ?assert(wait_until(fun() -> shard_active(Shard) end, 200)),
    Pid0 = whereis(Name),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"legacy release">>),
    {ok, _} = emqx_bcast_storage:create_delivery(Did, MsgGuid, PK, <<"tpl">>, [DN], 1),
    ok = emqx_bcast_index_owner:rebuild_index(),
    Claim = fun(Tag) ->
        [
            #{
                residual => true,
                clientid => DN,
                product_key => PK,
                topics => [{<<"tpl">>, 1}],
                claim_tag => Tag
            }
        ]
    end,
    Claimable = fun(Tag) ->
        ?assertMatch([{DN, {ok, [_]}}], emqx_bcast_storage:claim_want_next_batch(Claim(Tag)))
    end,
    %% Only the nested claim shape: it must release the entry it names. Each
    %% shape gets its own phase, because sending both at once would let the
    %% claim release free the entry and leave the tag clause unguarded.
    Claimable(4242),
    gen_server:cast(Name, {release_batch, [{claim, {PK, DN, Did}}]}),
    _ = sys:get_state(Name),
    ?assertEqual(Pid0, whereis(Name)),
    Claimable(4243),
    %% Only the nested tag shape: it must release the claim currently held
    %% under that tag.
    gen_server:cast(Name, {release_batch, [{tag, {PK, DN, 4243}}]}),
    _ = sys:get_state(Name),
    ?assertEqual(Pid0, whereis(Name)),
    Claimable(4244),
    %% A shape this build does not know is logged, never fatal.
    gen_server:cast(Name, {release_batch, [{unknown_shape, PK, DN}]}),
    _ = sys:get_state(Name),
    ?assertEqual(Pid0, whereis(Name)).

shard_active(S) ->
    try
        maps:get(
            active, sys:get_state(list_to_atom("emqx_bcast_index_owner_" ++ integer_to_list(S)))
        )
    of
        A -> A =:= true
    catch
        _:_ -> false
    end.

shard_heap(S) ->
    Name = list_to_atom("emqx_bcast_index_owner_" ++ integer_to_list(S)),
    case erlang:process_info(whereis(Name), total_heap_size) of
        {total_heap_size, H} -> H;
        _ -> -1
    end.

-doc "A rebuild that seeds a fully acked delivery into its delivery owner must\n"
"not re-index those devices when the completion flush fails. The owner keeps\n"
"the retry item, retries, and leaves no ghost index entry behind.".
t_rebuild_completion_abort_leaves_no_ghost(_Config) ->
    PK = <<"PGHOST">>,
    [DN1] = same_shard_dns(PK, 7, 1),
    [DN2] = same_shard_dns(PK, 8, 1),
    ?assertNotEqual(
        emqx_bcast_index_owner:shard_of({PK, DN1}),
        emqx_bcast_index_owner:shard_of({PK, DN2})
    ),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"ghost completion">>),
    DeliveryId = delivery_id_off_device_shards(PK, [DN1, DN2]),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [DN1, DN2]),
    %% Legacy-only stale counter plus a complete aggregate ACK snapshot.
    ok = mnesia:dirty_write(#bcast_msg_acked{delivery_id = DeliveryId, device_names = [DN1, DN2]}),
    ok = mnesia:dirty_write(#bcast_msg_meta_counter{delivery_id = DeliveryId, counter = 2}),
    {_, _, DeliveryPid} = delivery_owner(DeliveryId),
    Attempts = atomics:new(1, []),
    meck:new(emqx_bcast_storage, [passthrough, no_link]),
    try
        meck:expect(emqx_bcast_storage, flush_delivery_acks, fun
            (Did, _Names, _Mode) when
                Did =:= DeliveryId
            ->
                _ = atomics:add(Attempts, 1, 1),
                {error, injected_completion_abort};
            (Did, Names, Mode) ->
                meck:passthrough([Did, Names, Mode])
        end),
        ok = emqx_bcast_index_owner:rebuild_index(),
        ?assert(wait_until(fun() -> atomics:get(Attempts, 1) >= 1 end, 100)),
        ok = sys:suspend(DeliveryPid),
        ok = meck:unload(emqx_bcast_storage),
        ?assert(owner_has_ack_state(DeliveryId)),
        ?assertEqual(0, sets:size(delivery_acks(DeliveryId))),
        ?assertMatch([#bcast_msg{}], mnesia:dirty_read(bcast_msg, DeliveryId)),
        ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, DN1})),
        ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, DN2}))
    after
        catch meck:unload(emqx_bcast_storage),
        catch sys:resume(DeliveryPid)
    end,
    ok = force_delivery_ack_flush(DeliveryId),
    ok = wait_delivery_rows_gone(DeliveryId).

-doc "The last-resort orphan scan must not drop an index entry whose delivery\n"
"row is merely not replicated to this node yet: a fresh entry with an invisible\n"
"row is the mria-lag case (the claim path keeps it for the same reason), and\n"
"dropping it removes a committed delivery from the index, so the device never\n"
"hears about that message again and nothing logs the loss. The same scan still\n"
"drops a genuine orphan once the entry is older than the replication window.".
t_orphan_scan_keeps_fresh_entry_with_invisible_row(_Config) ->
    PK = <<"PORPHANLAG">>,
    DN = <<"DORPHANLAG">>,
    Shard = emqx_bcast_index_owner:shard_of({PK, DN}),
    Name = list_to_atom("emqx_bcast_index_owner_" ++ integer_to_list(Shard)),
    %% An entry with no delivery/message row behind it, which is what a claim
    %% sees while a peer core's promotion is still replicating.
    Did = emqx_bcast_utils:gen_guid(),
    ok = emqx_bcast_index_owner:append_batch([{PK, DN, Did}]),
    ?assertEqual(1, orphan_queue_len(Name, PK, DN)),
    ok = gen_server:call(Name, {cleanup_local}, 5000),
    ?assertEqual(1, orphan_queue_len(Name, PK, DN)),
    %% Older than ?REPLICATION_LAG_MS: the same scan drops it as a real orphan.
    backdate_index_entry(PK, DN, Did),
    ok = gen_server:call(Name, {cleanup_local}, 5000),
    ?assertEqual(0, orphan_queue_len(Name, PK, DN)).

%% Age one index entry past the replication window (and the claim path's and the
%% orphan scan's tolerance for it), so a test can exercise the "genuinely stale"
%% branch without sleeping for seconds.
backdate_index_entry(PK, DN, Did) ->
    Shard = emqx_bcast_index_owner:shard_of({PK, DN}),
    Name = list_to_atom("emqx_bcast_index_owner_" ++ integer_to_list(Shard)),
    Old = erlang:system_time(millisecond) - 60000,
    Key3 = {PK, DN, Did},
    _ = sys:replace_state(Name, fun(St) ->
        Entries = maps:get(entries, St),
        {_Ts, Attempts} = maps:get(Key3, Entries),
        St#{entries => maps:put(Key3, {Old, Attempts}, Entries)}
    end),
    ok.

orphan_queue_len(Name, PK, DN) ->
    St = sys:get_state(Name),
    case maps:get({PK, DN}, maps:get(queues, St), undefined) of
        undefined -> 0;
        Q -> queue:len(Q)
    end.

-doc "MEASUREMENT, not a correctness test: how much a full index rebuild (the\n"
"activation leader's 'drive') blocks the index shard it runs in, and what that\n"
"costs a claim aimed at the same shard.\n"
"\n"
"Background: rebuild_index/0 is a synchronous gen_server call to index shard 0,\n"
"which then - inside its own process - scans the delivery table once and walks\n"
"all 48 shards to have them load their slice. While that runs, shard 0 cannot\n"
"answer anything else, so a claim for a device whose index lives in shard 0\n"
"waits for it. This case measures that wait and the rebuild's own duration for\n"
"a configurable backlog size.\n"
"\n"
"Numbers are printed with ct:pal as one BCAST_REBUILD_MEASUREMENT term. Backlog\n"
"size comes from BCAST_REBUILD_MEASURE_DELIVERIES (default 1000, 0 = no rows).".
t_rebuild_blocking_measurement(_Config) ->
    K = list_to_integer(os:getenv("BCAST_REBUILD_MEASURE_DELIVERIES", "1000")),
    TargetPK = <<"PMEASURET">>,
    ProbePK = <<"PMEASUREP">>,
    %% The probe device must hash to shard 0 (the shard the drive runs in) and
    %% must have no queued entries, so a probe measures queueing only.
    [ProbeDN] = same_shard_dns(ProbePK, 0, 1),
    Targets = same_shard_dns(TargetPK, 0, 20),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"rebuild measurement">>),
    Setup0 = mono_us(),
    lists:foreach(
        fun(I) ->
            DN = lists:nth((I rem length(Targets)) + 1, Targets),
            Did = emqx_bcast_utils:gen_guid(),
            {ok, _} = emqx_bcast_storage:create_delivery(
                Did, MsgGuid, TargetPK, <<"tpl">>, [DN], 1
            )
        end,
        lists:seq(1, K)
    ),
    SetupUs = mono_us() - Setup0,
    %% Warm up, then measure the idle baseline.
    _ = probe_status(0),
    _ = probe_claim(ProbePK, ProbeDN),
    Baseline = [probe_claim(ProbePK, ProbeDN) || _ <- lists:seq(1, 50)],
    %% One rebuild while probing from this process.
    {During, DriveUs} = measure_drive(fun() -> rebuild_once() end),
    %% Same, with one sibling shard unable to answer: every unreachable shard
    %% costs the drive one ?SYNC_TIMEOUT_MS wait.
    Unreachable = index_shard_name(7),
    ok = sys:suspend(Unreachable),
    {_During2, DriveUnreachableUs} =
        try
            measure_drive(fun() -> rebuild_once() end)
        after
            ok = sys:resume(Unreachable)
        end,
    ct:pal(
        "BCAST_REBUILD_MEASUREMENT ~p",
        [
            #{
                deliveries => K,
                setup_ms => SetupUs div 1000,
                baseline_us_sorted => lists:sort(Baseline),
                during_us_sorted => lists:sort(During),
                during_probe_count => length(During),
                drive_ms => DriveUs div 1000,
                drive_with_one_unreachable_peer_ms => DriveUnreachableUs div 1000
            }
        ]
    ),
    %% A drive this short can finish before a throttled probe lands; only a
    %% drive long enough to be measured has to have been probed.
    ?assert(length(During) > 0 orelse DriveUs < 5000),
    ?assert(DriveUs > 0).

-doc "A rebuild must not hold the index shard that coordinates it. The whole drive\n"
"runs inside shard 0's process today: it probes, scans the message table and\n"
"drives all 48 partitions there, so a claim aimed at shard 0 waits for the whole\n"
"drive. The orchestration belongs in a process of its own; shard 0 should only\n"
"wait for its own 1/48 of the load and the closing bookkeeping. (Relative\n"
"assertion: the probe samples the very shard the drive owns, in the same run, so\n"
"a loaded host cannot make it flaky.)".
t_rebuild_does_not_block_the_coordinating_shard(_Config) ->
    K = 3000,
    %% Spread the backlog over every partition, so the coordinator's own slice is
    %% the same 1/48 as any other partition loads.
    Pairs = lists:append([
        begin
            PK = <<"PCOORD", (integer_to_binary(S))/binary>>,
            [{PK, DN} || DN <- same_shard_dns(PK, S, 2)]
        end
     || S <- lists:seq(0, 47)
    ]),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"coordinated rebuild">>),
    lists:foreach(
        fun(I) ->
            {PK, DN} = lists:nth((I rem length(Pairs)) + 1, Pairs),
            Did = emqx_bcast_utils:gen_guid(),
            {ok, _} = emqx_bcast_storage:create_delivery(
                Did, MsgGuid, PK, <<"tpl">>, [DN], 1
            )
        end,
        lists:seq(1, K)
    ),
    %% Warm up: the first call into the shard pays for its own table lookups.
    _ = probe_status(0),
    {Latencies, DriveUs} = measure_drive(fun() -> rebuild_once() end),
    MaxProbeUs = lists:max(Latencies),
    ct:pal(
        "BCAST_COORDINATOR_BLOCKING ~p",
        [#{deliveries => K, drive_ms => DriveUs div 1000, max_probe_us => MaxProbeUs}]
    ),
    ?assert(length(Latencies) > 0),
    ?assert(DriveUs > 0),
    %% Before: the probe waits for the whole drive. After: only for the
    %% coordinator's own slice, so half the drive is a generous bound.
    ?assert(MaxProbeUs < DriveUs div 2).

-doc "Only one drive may run at a time. Two drives would scan the table twice,\n"
"load the same partitions twice and re-base the authoritative quota row twice,\n"
"and the second one would race the first one's bookkeeping. A rebuild that\n"
"arrives while a drive is in flight joins that drive instead: it answers when\n"
"the drive reports, and the leader logs that it coalesced.".
t_rebuild_is_single_flight(_Config) ->
    Unreachable = index_shard_name(7),
    ok = sys:suspend(Unreachable),
    try
        Parent = self(),
        _ = spawn(fun() ->
            ok = emqx_bcast_index_owner:rebuild_index(),
            Parent ! first_rebuild_done
        end),
        %% Barrier: the leader has recorded the drive it started.
        ?assert(wait_until(fun() -> drive_in_flight() =/= undefined end, 200)),
        Flight = drive_in_flight(),
        ?assert(is_map(Flight)),
        %% A rebuild that arrives while that drive runs joins it instead of
        %% starting a drive of its own: the leader waits for the same drive, and
        %% both callers are answered when it reports.
        _ = spawn(fun() ->
            ok = emqx_bcast_index_owner:rebuild_index(),
            Parent ! second_rebuild_done
        end),
        ?assert(wait_until(fun() -> drive_waiters() >= 2 end, 100)),
        ?assertEqual(Flight, drive_in_flight()),
        receive
            first_rebuild_done -> ok
        after 10000 -> ?assert(false)
        end,
        receive
            second_rebuild_done -> ok
        after 10000 -> ?assert(false)
        end,
        %% The drive those three calls shared is over, and the leader is idle.
        ?assertEqual(undefined, drive_in_flight())
    after
        ok = sys:resume(Unreachable)
    end.

-doc "The drive coordinator is a process of its own, so it can die: the leader\n"
"has to survive that (it holds the partition's clients, and the index of every\n"
"device on it), stop waiting for that drive, and come back on the next poll\n"
"instead of leaving the cluster without its partition for good.".
t_rebuild_survives_its_coordinator_dying(_Config) ->
    PK = <<"PCOORDKILL">>,
    DN = <<"DCOORDKILL">>,
    Unreachable = index_shard_name(7),
    Leader = index_shard_name(0),
    PrePid = whereis(Leader),
    ok = sys:suspend(Unreachable),
    try
        _ = sys:replace_state(Leader, fun(St) -> St#{active => false} end),
        Leader ! maybe_activate,
        ?assert(wait_until(fun() -> drive_in_flight() =/= undefined end, 200)),
        #{pid := Coordinator} = drive_in_flight(),
        exit(Coordinator, kill),
        %% The leader survives (it holds the partition's clients and their
        %% index) and stops waiting for the dead coordinator.
        ?assertEqual(PrePid, whereis(Leader)),
        ?assert(wait_until(fun() -> drive_in_flight() =:= undefined end, 200)),
        %% With the peer reachable again the next drive finishes: the partition
        %% is serving and its devices are indexed.
        ok = sys:resume(Unreachable),
        ?assert(wait_until(fun() -> shard_active(0) end, 400)),
        ?assertEqual(PrePid, whereis(Leader)),
        ?assert(shard_active(7)),
        {_ApiMsgId, MsgGuid} = create_test_msg(<<"coordinator died">>),
        DeliveryId = emqx_bcast_utils:gen_guid(),
        {ok, _} = emqx_bcast_storage:create_delivery(DeliveryId, MsgGuid, PK, <<"tpl">>, [DN], 1),
        ?assertEqual({ok, [DeliveryId]}, emqx_bcast_storage:get_device_deliveries({PK, DN})),
        cleanup_row(PK, DN)
    after
        ok = sys:resume(Unreachable)
    end.

-doc "A manual rebuild is one shot: when a peer cannot be reached it reports the\n"
"failure, but it must not leave the automatic retry armed - shard 0 would then\n"
"keep re-driving and re-probing the unreachable peer with its call timeout for\n"
"as long as that peer stays unreachable, which is exactly the cost the retry\n"
"bound exists to avoid. Found by the measurement case above.".
t_manual_rebuild_does_not_arm_the_retry(_Config) ->
    Unreachable = index_shard_name(7),
    ok = sys:suspend(Unreachable),
    try
        %% The rebuild call itself times out while the drive waits on the
        %% unreachable peer; the point is the state it leaves behind.
        _ =
            try
                emqx_bcast_index_owner:rebuild_index()
            catch
                _:_ -> timeout
            end,
        %% sys:get_state/1 is the barrier: shard 0 answers it only once the
        %% drive has finished.
        State = sys:get_state(index_shard_name(0)),
        ?assertNot(is_map_key(activation_missing, State))
    after
        ok = sys:resume(Unreachable)
    end.

-doc "A drive must not spend one call timeout per unreachable peer. The probes\n"
"belong together and with a probe-sized timeout, so N unreachable partitions\n"
"cost about one wait instead of N, and index shard 0 stays free to answer the\n"
"claims of its own partition. (Regression: the probes ran one at a time with the\n"
"5s activation timeout, so 8 hung peers held shard 0 for ~40s.)".
t_rebuild_with_unreachable_peers_is_bounded(_Config) ->
    Peers = [index_shard_name(S) || S <- [1, 2, 3, 4, 5, 6, 7, 8]],
    [ok = sys:suspend(P) || P <- Peers],
    try
        T0 = mono_us(),
        _ =
            try
                emqx_bcast_index_owner:rebuild_index()
            catch
                _:_ -> timeout
            end,
        %% Barrier: shard 0 answers this only once the drive has finished.
        _ = sys:get_state(index_shard_name(0), 120000),
        ElapsedMs = (mono_us() - T0) div 1000,
        ct:pal("BCAST_DRIVE_UNREACHABLE_MS ~p", [ElapsedMs]),
        %% 8 x 5s before the fix, about one probe timeout after it; the bound is
        %% generous so a loaded CI host cannot make it flaky.
        ?assert(ElapsedMs < 5000)
    after
        [ok = sys:resume(P) || P <- Peers]
    end.

-doc "An unreachable peer must not be waited on again in the round after the one\n"
"that discovered it: the timeouts are what make a drive expensive, and a "
"recovered peer asks for its own activation anyway. (Relative assertion: both\n"
"rounds rebuild the same reachable partitions, only the first pays the peer.)".
t_rebuild_does_not_wait_for_a_known_peer_again(_Config) ->
    Unreachable = index_shard_name(7),
    %% The assertion below is a difference between two rounds, so the peer must
    %% not already be held back when the first one starts.
    ok = forget_probe_backoff(),
    ok = sys:suspend(Unreachable),
    try
        FirstMs = rebuild_round_ms(),
        SecondMs = rebuild_round_ms(),
        ct:pal("BCAST_DRIVE_ROUNDS_MS ~p", [{FirstMs, SecondMs}]),
        ?assert(FirstMs - SecondMs > 500)
    after
        ok = sys:resume(Unreachable)
    end.

forget_probe_backoff() ->
    %% sys:replace_state/2 answers the new state, not ok.
    _ = sys:replace_state(index_shard_name(0), fun(St) -> maps:remove(bad_peers, St) end),
    ok.

rebuild_round_ms() ->
    T0 = mono_us(),
    _ =
        try
            emqx_bcast_index_owner:rebuild_index()
        catch
            _:_ -> timeout
        end,
    _ = sys:get_state(index_shard_name(0), 120000),
    (mono_us() - T0) div 1000.

-doc "A drive that could not reach a peer must not keep re-driving until that\n"
"peer answers. Recovered partitions are driven by their own activation request,\n"
"and the authoritative quota row is re-based by the periodic recount - not by a\n"
"drive that happens to close at some arbitrary later moment. (Mechanism behind\n"
"t_migrate_legacy_mnesia_layout failing: the leader kept retrying a suspended\n"
"peer and completed a whole drive the moment it came back.).".
t_drive_does_not_rebase_quota_when_a_peer_recovers(_Config) ->
    Unreachable = index_shard_name(7),
    ok = sys:suspend(Unreachable),
    %% The periodic recount is allowed to replace the sentinel with the real
    %% pending total. This case is specifically about a *drive* doing that
    %% rebase, so pause the independent periodic path for the assertion window.
    ok = pause_quota_recount(),
    try
        %% Automatic drive (as after a restart) with a peer that cannot answer.
        _ = sys:replace_state(index_shard_name(0), fun(St) -> St#{active => false} end),
        index_shard_name(0) ! maybe_activate,
        %% The leader runs the drive in a coordinator process of its own now, so
        %% the barrier is "no drive in flight" rather than "the shard answered
        %% the message": the peer has to stay unreachable until the drive that
        %% found it is over.
        _ = sys:get_state(index_shard_name(0), 120000),
        ?assert(wait_until(fun() -> drive_in_flight() =:= undefined end, 400)),
        %% The drive could not close, so put a sentinel in the authoritative row
        %% and let the peer come back.
        true = ets:update_element(bcast_quota_ets, global, {2, 4242}),
        ok = sys:resume(Unreachable),
        timer:sleep(2000),
        ?assertEqual(4242, emqx_bcast_storage:pending_delivery_count())
    after
        ok = sys:resume(Unreachable),
        ok = resume_quota_recount()
    end.

pause_quota_recount() ->
    Name = index_shard_name(0),
    ok = sys:suspend(Name),
    State = sys:get_state(Name),
    case maps:get(quota_recount_running, State) of
        false ->
            _ = sys:replace_state(Name, fun(St) -> St#{quota_recount_running => true} end),
            ok = sys:resume(Name),
            ok;
        true ->
            ok = sys:resume(Name),
            true = wait_until(
                fun() ->
                    not maps:get(quota_recount_running, sys:get_state(Name))
                end,
                400
            ),
            pause_quota_recount()
    end.

resume_quota_recount() ->
    _ = sys:replace_state(
        index_shard_name(0), fun(St) -> St#{quota_recount_running => false} end
    ),
    ok.

wait_quota_recount_idle() ->
    wait_until_soon(
        fun() ->
            not maps:get(quota_recount_running, sys:get_state(index_shard_name(0)))
        end,
        500
    ).

shard_status_pending(Pid) ->
    case process_info(Pid, messages) of
        {messages, Messages} ->
            lists:any(
                fun
                    ({'$gen_call', _From, {quota_probe}}) -> true;
                    (_) -> false
                end,
                Messages
            );
        _ ->
            false
    end.

rebuild_once() ->
    _ = emqx_bcast_index_owner:rebuild_index(),
    ok.

%% The drive the activation leader is running, if any: the leader starts it in a
%% coordinator process and records it in its state, and it answers its mailbox
%% long before the drive finishes. A case that has to know the drive is over
%% (rather than "the shard answered") waits on this.
drive_in_flight() ->
    maps:get(drive_in_flight, sys:get_state(index_shard_name(0)), undefined).

%% How many callers are waiting for the drive in flight.
drive_waiters() ->
    length(maps:get(drive_waiters, sys:get_state(index_shard_name(0)), [])).

%% Rebuild in another process; probe from this one at a fixed rate until it
%% finishes. The drive call itself may time out (it is a 5s gen_server call and
%% a drive can take longer), so the outcome is caught: a failed call must still
%% end the probing, or the harness spins forever.
measure_drive(DriveFun) ->
    Parent = self(),
    Start = mono_us(),
    _ = spawn(fun() ->
        _ =
            try
                DriveFun()
            catch
                _:_ -> timeout
            end,
        Parent ! {drive_done, mono_us()}
    end),
    {Latencies, Done} = probe_until_done([]),
    {lists:reverse(Latencies), Done - Start}.

%% ~1000 probes/second: fast enough to see the queueing, slow enough that the
%% probe itself is not the load being measured. The first probe is sent
%% immediately so a short drive still gets sampled.
probe_until_done(Acc) ->
    probe_until_done(Acc, true).

probe_until_done(Acc, true) ->
    %% First probe goes out immediately, then the loop throttles.
    case drive_done() of
        {done, T} -> {Acc, T};
        no -> probe_until_done([probe_status(0) | Acc], false)
    end;
probe_until_done(Acc, false) ->
    receive
        {drive_done, T} -> {Acc, T}
    after 1 -> probe_until_done([probe_status(0) | Acc], false)
    end.

drive_done() ->
    receive
        {drive_done, T} -> {done, T}
    after 0 -> no
    end.

%% A real claim through the storage API for a device with no backlog: it answers
%% {no_more, 0} and touches no state, so it measures the shard's availability.
probe_claim(PK, DN) ->
    T0 = mono_us(),
    [{_DN, _Result}] = emqx_bcast_storage:claim_want_next_batch([
        #{residual => true, clientid => DN, product_key => PK, topics => []}
    ]),
    mono_us() - T0.

%% The cheapest call into a shard: a state read with no side effects.
probe_status(Shard) ->
    T0 = mono_us(),
    _ = gen_server:call(index_shard_name(Shard), {shard_status}, 30000),
    mono_us() - T0.

mono_us() -> erlang:monotonic_time(microsecond).

mono_ms() -> erlang:monotonic_time(millisecond).

-doc "An ACK snapshot failure must not take the delivery owner down. The pending\n"
"names survive, the failure is logged with the delivery id, and the next\n"
"cleanup tick retries the same set to completion.".
t_ack_part_report_failure_retries_instead_of_killing_shard(_Config) ->
    PK = <<"PACKPART">>,
    DN = <<"DACKPART">>,
    PoisonDid = delivery_id_off_device_shards(PK, [DN]),
    Shard = emqx_bcast_index_owner:shard_of_delivery(PoisonDid),
    Name = index_shard_name(Shard),
    ?assert(wait_until(fun() -> shard_active(Shard) end, 200)),
    PrePid = whereis(Name),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"part report failure">>),
    {ok, _} = create_tpl_delivery(PoisonDid, MsgGuid, PK, [DN]),
    Gate = atomics:new(1, []),
    atomics:put(Gate, 1, 1),
    meck:new(emqx_bcast_storage, [passthrough, no_link]),
    try
        meck:expect(emqx_bcast_storage, flush_delivery_acks, fun(Did0, Names, Mode) ->
            case Did0 =:= PoisonDid andalso atomics:get(Gate, 1) =:= 1 of
                true ->
                    {error, injected_ack_flush_failure};
                false ->
                    meck:passthrough([Did0, Names, Mode])
            end
        end),
        counted = emqx_bcast_storage:process_ack(PK, DN, PoisonDid),
        ok = wait_delivery_cache(PoisonDid),
        Reports = emqx_cth_log_capture:capture(fun() ->
            ok = gen_server:call(Name, {flush_delivery_acks}, 30000)
        end),
        ?assertEqual(PrePid, whereis(Name)),
        ?assert(
            lists:any(
                fun(R) ->
                    maps:get(failed, R, 0) > 0 andalso
                        lists:keymember(PoisonDid, 1, maps:get(sample, R, []))
                end,
                Reports
            )
        ),
        ?assert(sets:is_element(DN, delivery_acks(PoisonDid))),
        ?assertMatch([#bcast_msg{}], mnesia:dirty_read(bcast_msg, PoisonDid)),
        atomics:put(Gate, 1, 0),
        ok = gen_server:call(Name, {cleanup_local}, 30000),
        ok = wait_delivery_rows_gone(PoisonDid)
    after
        meck:unload(emqx_bcast_storage)
    end,
    ?assertEqual(PrePid, whereis(Name)).

-doc "Deferred batches count towards the intake bound: a node whose promoter\n"
"keeps handing batches back (an index shard that cannot be appended to) must\n"
"answer 429 to new work instead of growing the deferred queue without limit,\n"
"since every deferred batch holds its payload and was already accepted.".
t_intake_admission_counts_deferred(_Config) ->
    Cfg = persistent_term:get({?APP, config}),
    %% Stop the promoter so the queue under test is the one this process fills
    %% (its workers would otherwise drain it).
    ok = supervisor:terminate_child(emqx_bcast_sup, emqx_bcast_promoter),
    try
        Depth = emqx_bcast_intake:queue_limit(),
        Enqueued = [
            emqx_bcast_intake:enqueue(retry_entry(<<"PCAP">>, <<"DCAP">>))
         || _ <- lists:seq(1, Depth)
        ],
        ?assert(
            lists:all(
                fun
                    ({ok, _}) -> true;
                    (_) -> false
                end,
                Enqueued
            )
        ),
        %% The queue is at its bound: new work is rejected (429).
        ?assertEqual(full, emqx_bcast_intake:enqueue(retry_entry(<<"PCAP">>, <<"DCAP">>))),
        %% A worker takes a batch and hands it back for a later retry.
        Taken = emqx_bcast_intake:take_batch(10, 1000),
        ?assertNotEqual([], Taken),
        ?assertEqual(length(Taken), emqx_bcast_intake:requeue([E || {_Seq, E} <- Taken])),
        ?assert(emqx_bcast_intake:deferred_depth() > 0),
        ?assertEqual(Depth, emqx_bcast_intake:admission_depth()),
        %% ... and the bound still holds: deferred entries are accepted work
        %% that no device has been offered yet, so accepting more of it would
        %% let an unavailable index shard grow the node without limit.
        ?assertEqual(full, emqx_bcast_intake:enqueue(retry_entry(<<"PCAP">>, <<"DCAP">>))),
        ?assert(emqx_bcast_intake:depth() < Depth),
        persistent_term:put({?APP, config}, Cfg#{max_pending_deliveries => 0}),
        ok = emqx_bcast_log_throttle:init(),
        Reports = emqx_cth_log_capture:capture(debug, fun() ->
            put(
                rate_limit_result,
                emqx_bcast_api:handle(post, [<<"pub">>], #{
                    body => #{
                        <<"Action">> => <<"BatchPub">>,
                        <<"ProductKey">> => <<"PCAP">>,
                        <<"DeviceName">> => [<<"DCAP-API">>],
                        <<"MessageContent">> => <<"aGVsbG8=">>,
                        <<"Qos">> => 1
                    }
                })
            ),
            ok
        end),
        {ok, 429, _, Resp} = erase(rate_limit_result),
        ?assertEqual(<<"Busy">>, maps:get(<<"Code">>, Resp)),
        ?assert(
            lists:any(
                fun(R) ->
                    maps:get(msg, R, undefined) =:= bcast_batch_pub_intake_busy
                end,
                Reports
            )
        )
    after
        persistent_term:put({?APP, config}, Cfg),
        catch emqx_bcast_intake:reset(),
        {ok, _} = supervisor:restart_child(emqx_bcast_sup, emqx_bcast_promoter)
    end.

-doc "Repeated promotion failures must retain accepted reuse requests in the\n"
"deferred queue and apply bounded intake backpressure. This injects the\n"
"promotion failure at its storage boundary to exercise the downstream\n"
"API -> intake -> promoter -> deferred -> Busy chain with 200 distinct\n"
"devices in every request.".
t_nomore_promotion_backlog_returns_busy_429(_Config) ->
    Cfg = persistent_term:get({?APP, config}),
    PK = <<"PNOMOREBUSY">>,
    {ApiMsgId, _MsgId} = create_test_msg(<<"nomore backlog">>),
    Requests = 16,
    DevicesPerRequest = 200,
    ok = application:set_env(?APP, intake_queue_depth, Requests),
    ok = supervisor:terminate_child(emqx_bcast_sup, emqx_bcast_promoter),
    try
        %% All requests use the same MessageId but distinct deliveries/devices.
        Accepted = run_concurrent_reuse_batch_pub(
            ApiMsgId, PK, Requests, DevicesPerRequest
        ),
        ?assertEqual(
            [],
            [
                Result
             || Result <- Accepted,
                element(1, Result) =/= ok orelse element(2, Result) =/= 200
            ]
        ),
        ?assert(emqx_bcast_intake:admission_depth() >= Requests),
        Test = self(),
        ok = meck:new(emqx_bcast_storage, [passthrough, no_link]),
        ok = meck:expect(emqx_bcast_storage, promote_batch, fun(Entries) ->
            Test ! {promote_attempt, length(Entries)},
            {error, nomore}
        end),
        Reports = emqx_cth_log_capture:capture(debug, fun() ->
            {ok, _} = supervisor:restart_child(emqx_bcast_sup, emqx_bcast_promoter),
            receive
                {promote_attempt, BatchSize} when BatchSize > 0 -> ok
            after 5000 ->
                ct:fail(promotion_attempt_not_observed)
            end,
            ?assert(wait_for_deferred_depth(Requests, 1000)),
            put(
                red_busy_result,
                reuse_batch_pub_api(
                    ApiMsgId,
                    PK,
                    reuse_device_names(Requests + 1, DevicesPerRequest)
                )
            )
        end),
        BusyResult = erase(red_busy_result),
        ct:pal(
            "reuse nomore backlog: accepted=~p deferred=~p result=~p reports=~p",
            [
                length(Accepted),
                emqx_bcast_intake:deferred_depth(),
                BusyResult,
                Reports
            ]
        ),
        ?assert(
            lists:any(
                fun(R) ->
                    maps:get(msg, R, undefined) =:= "bcast_promote_batch_failed" andalso
                        maps:get(reason, R, undefined) =:= nomore
                end,
                Reports
            )
        ),
        ?assert(
            lists:any(
                fun(R) ->
                    maps:get(msg, R, undefined) =:= "bcast_promoter_promote_deferred" andalso
                        maps:get(result, R, undefined) =:= nomore
                end,
                Reports
            )
        ),
        {ok, 429, _, BusyResp} = BusyResult,
        ?assertEqual(<<"Busy">>, maps:get(<<"Code">>, BusyResp)),
        ?assert(
            lists:any(
                fun(R) ->
                    maps:get(msg, R, undefined) =:= bcast_batch_pub_intake_busy
                end,
                Reports
            )
        )
    after
        catch meck:unload(emqx_bcast_storage),
        application:unset_env(?APP, intake_queue_depth),
        persistent_term:put({?APP, config}, Cfg),
        catch supervisor:terminate_child(emqx_bcast_sup, emqx_bcast_promoter),
        catch emqx_bcast_intake:reset(),
        catch supervisor:restart_child(emqx_bcast_sup, emqx_bcast_promoter)
    end.

-doc "A reuse request can be accepted while an already-expired message row is\n"
"still waiting for cleanup. The admission lookup does not refresh TTL. If\n"
"cleanup removes the row before promotion, promotion reports deleted and the\n"
"request is dropped; it does not enter a Mnesia retry loop or return nomore.".
t_reuse_accepted_at_ttl_edge_is_dropped_not_nomore(_Config) ->
    Cfg = persistent_term:get({?APP, config}),
    PK = <<"PTTLEDGE">>,
    {ApiMsgId, MsgId} = create_test_msg(<<"ttl edge reuse">>),
    ExpiredAt = emqx_bcast_utils:now_sec() - 1,
    {atomic, ok} = mnesia:transaction(fun() ->
        [#bcast_message{} = Msg] = mnesia:wread({bcast_message, MsgId}),
        mnesia:write(Msg#bcast_message{expires_at = ExpiredAt})
    end),
    DevicesPerRequest = 200,
    ok = supervisor:terminate_child(emqx_bcast_sup, emqx_bcast_promoter),
    try
        {ok, 200, _, _} = reuse_batch_pub_api(
            ApiMsgId,
            PK,
            reuse_device_names(1, DevicesPerRequest)
        ),
        ?assertEqual(1, emqx_bcast_intake:depth()),
        ?assertMatch(
            {ok, #bcast_message{expires_at = ExpiredAt}},
            emqx_bcast_storage:lookup_message(MsgId)
        ),
        Reports = emqx_cth_log_capture:capture(debug, fun() ->
            [Row] = mnesia:dirty_read(bcast_message, MsgId),
            ok = mnesia:dirty_write(Row#bcast_message{expires_at = ExpiredAt - 60}),
            ok = emqx_bcast_storage:cleanup_expired(),
            ?assertEqual(
                {error, not_found},
                emqx_bcast_storage:lookup_message(MsgId)
            ),
            {ok, _} = supervisor:restart_child(
                emqx_bcast_sup, emqx_bcast_promoter
            ),
            ?assert(
                wait_until(
                    fun() ->
                        emqx_bcast_intake:depth() =:= 0 andalso
                            emqx_bcast_intake:deferred_depth() =:= 0
                    end,
                    200
                )
            )
        end),
        ?assertEqual([], nomore_promotion_reports(Reports)),
        ?assert(
            lists:any(
                fun(R) ->
                    maps:get(msg, R, undefined) =:=
                        "bcast_promoter_dropped_deleted_message"
                end,
                Reports
            )
        ),
        ?assertEqual(0, mnesia:table_info(bcast_msg, size)),
        ?assertEqual(0, emqx_bcast_storage:pending_delivery_count())
    after
        persistent_term:put({?APP, config}, Cfg),
        catch supervisor:terminate_child(emqx_bcast_sup, emqx_bcast_promoter),
        catch emqx_bcast_intake:reset(),
        catch supervisor:restart_child(emqx_bcast_sup, emqx_bcast_promoter)
    end.

-doc "Reuse refreshes TTL from the request's admission timestamp, not from\n"
"promotion completion. If concurrent promotions commit out of admission\n"
"order, an older request must not shorten an expiry already extended by a\n"
"newer one.".
t_reuse_ttl_refresh_is_monotonic(_Config) ->
    Payload = <<"monotonic reuse ttl">>,
    Hash = crypto:hash(sha256, Payload),
    {ApiMsgId, MsgId} = create_test_msg(Payload),
    PK = <<"PTTLMONOTONIC">>,
    Now = emqx_bcast_utils:now_sec(),
    TTL = 3600,
    {atomic, ok} = mnesia:transaction(fun() ->
        [Msg] = mnesia:wread({bcast_message, MsgId}),
        mnesia:write(Msg#bcast_message{expires_at = Now - 100})
    end),
    Newer = #{
        created_at => Now + 10,
        expires_at => Now + 10 + TTL
    },
    Older = #{
        created_at => Now,
        expires_at => Now + TTL
    },
    NewerEntry = maps:merge(
        reuse_promotion_entry(ApiMsgId, MsgId, Hash, Payload, PK, 1, 1),
        Newer
    ),
    OlderEntry = maps:merge(
        reuse_promotion_entry(ApiMsgId, MsgId, Hash, Payload, PK, 2, 1),
        Older
    ),
    ?assertEqual({ok, [ok]}, emqx_bcast_storage:promote_batch([NewerEntry])),
    {ok, AfterNewer} = emqx_bcast_storage:lookup_message(MsgId),
    ?assertEqual(Now + 10 + TTL, AfterNewer#bcast_message.expires_at),
    ?assertEqual({ok, [ok]}, emqx_bcast_storage:promote_batch([OlderEntry])),
    {ok, AfterOlder} = emqx_bcast_storage:lookup_message(MsgId),
    ?assertEqual(Now + 10 + TTL, AfterOlder#bcast_message.expires_at).

-doc "A same-hash promotion batch uses the maximum expiry across every entry.\n"
"A deferred older request can be grouped with a newer request, and whichever\n"
"entry represents the group must not shorten the shared payload.".
t_reuse_ttl_refresh_uses_latest_expiry_in_same_batch(_Config) ->
    Now = emqx_bcast_utils:now_sec(),
    TTL = 3600,
    %% Existing message refresh path.
    Payload = <<"same-batch refresh ttl">>,
    Hash = crypto:hash(sha256, Payload),
    {ApiMsgId, MsgId} = create_test_msg(Payload),
    PK = <<"PTTLBATCHREFRESH">>,
    {atomic, ok} = mnesia:transaction(fun() ->
        [Msg] = mnesia:wread({bcast_message, MsgId}),
        mnesia:write(Msg#bcast_message{expires_at = Now - 100})
    end),
    Newer = maps:merge(
        reuse_promotion_entry(ApiMsgId, MsgId, Hash, Payload, PK, 1, 1),
        #{created_at => Now + 10, expires_at => Now + 10 + TTL}
    ),
    Older = maps:merge(
        reuse_promotion_entry(ApiMsgId, MsgId, Hash, Payload, PK, 2, 1),
        #{created_at => Now, expires_at => Now + TTL}
    ),
    %% Grouping reverses this list, making the older entry the representative.
    ?assertEqual({ok, [ok, ok]}, emqx_bcast_storage:promote_batch([Newer, Older])),
    {ok, Refreshed} = emqx_bcast_storage:lookup_message(MsgId),
    ?assertEqual(Now + 10 + TTL, Refreshed#bcast_message.expires_at),
    %% First-create path for the same grouping.
    NewPayload = <<"same-batch create ttl">>,
    NewHash = crypto:hash(sha256, NewPayload),
    NewEntry = fun(Worker, CreatedAt) ->
        maps:merge(
            reuse_promotion_entry(
                emqx_bcast_utils:gen_api_uuid(),
                emqx_bcast_utils:gen_guid(),
                NewHash,
                NewPayload,
                <<"PTTLBATCHCREATE">>,
                Worker,
                1
            ),
            #{created_at => CreatedAt, expires_at => CreatedAt + TTL, can_create => true}
        )
    end,
    NewNewer = NewEntry(3, Now + 10),
    NewOlder = NewEntry(4, Now),
    ?assertEqual({ok, [ok, ok]}, emqx_bcast_storage:promote_batch([NewNewer, NewOlder])),
    {ok, Created} = emqx_bcast_storage:lookup_message_by_hash(NewHash),
    ?assertEqual(Now + 10 + TTL, Created#bcast_message.expires_at).

-doc "The synchronous legacy promotion path applies the same monotonic TTL\n"
"refresh as the async promoter.".
t_legacy_reuse_ttl_refresh_is_monotonic(_Config) ->
    Payload = <<"monotonic legacy reuse ttl">>,
    Hash = crypto:hash(sha256, Payload),
    {ApiMsgId, MsgId} = create_test_msg(Payload),
    PK = <<"PTTLLEGACY">>,
    Now = emqx_bcast_utils:now_sec(),
    TTL = 3600,
    {atomic, ok} = mnesia:transaction(fun() ->
        [Msg] = mnesia:wread({bcast_message, MsgId}),
        mnesia:write(Msg#bcast_message{expires_at = Now - 100})
    end),
    NewerEntry = maps:merge(
        reuse_promotion_entry(ApiMsgId, MsgId, Hash, Payload, PK, 1, 1),
        #{created_at => Now + 10, expires_at => Now + 10 + TTL}
    ),
    OlderEntry = maps:merge(
        reuse_promotion_entry(ApiMsgId, MsgId, Hash, Payload, PK, 2, 1),
        #{created_at => Now, expires_at => Now + TTL}
    ),
    {atomic, {ok, _, _}} = mnesia:transaction(fun() ->
        emqx_bcast_storage:promote_entry_tx(NewerEntry)
    end),
    {ok, AfterNewer} = emqx_bcast_storage:lookup_message(MsgId),
    ?assertEqual(Now + 10 + TTL, AfterNewer#bcast_message.expires_at),
    {atomic, {ok, _, _}} = mnesia:transaction(fun() ->
        emqx_bcast_storage:promote_entry_tx(OlderEntry)
    end),
    {ok, AfterOlder} = emqx_bcast_storage:lookup_message(MsgId),
    ?assertEqual(Now + 10 + TTL, AfterOlder#bcast_message.expires_at).

nomore_promotion_reports(Reports) ->
    [
        R
     || R <- Reports,
        maps:get(msg, R, undefined) =:= "bcast_promote_batch_failed",
        maps:get(reason, R, undefined) =:= nomore
    ].

reuse_batch_pub_api(ApiMsgId, PK, DeviceNames) ->
    emqx_bcast_api:handle(post, [<<"pub">>], #{
        body => #{
            <<"Action">> => <<"BatchPub">>,
            <<"ProductKey">> => PK,
            <<"DeviceName">> => DeviceNames,
            <<"MessageId">> => ApiMsgId,
            <<"Qos">> => 1
        }
    }).

run_concurrent_reuse_batch_pub(ApiMsgId, PK, Count, DevicesPerRequest) ->
    Parent = self(),
    Workers = [
        begin
            DeviceNames = reuse_device_names(Index, DevicesPerRequest),
            Pid = spawn(fun() ->
                Parent ! {batch_pub_ready, Index, self()},
                receive
                    go ->
                        Parent !
                            {
                                batch_pub_result,
                                Index,
                                reuse_batch_pub_api(ApiMsgId, PK, DeviceNames)
                            }
                end
            end),
            {Index, Pid}
        end
     || Index <- lists:seq(1, Count)
    ],
    wait_for_batch_pub_ready(Count),
    lists:foreach(fun({_Index, Pid}) -> Pid ! go end, Workers),
    Results = collect_batch_pub_results(Count, #{}),
    [maps:get(Index, Results) || Index <- lists:seq(1, Count)].

run_paced_reuse_batch_pub(ApiMsgId, PK, Count, DevicesPerRequest, IntervalMs) ->
    Parent = self(),
    Workers = [
        begin
            DeviceNames = reuse_device_names(Index, DevicesPerRequest),
            Pid = spawn(fun() ->
                Parent ! {batch_pub_ready, Index, self()},
                receive
                    go ->
                        timer:sleep((Index - 1) * IntervalMs),
                        Parent !
                            {
                                batch_pub_result,
                                Index,
                                reuse_batch_pub_api(ApiMsgId, PK, DeviceNames)
                            }
                end
            end),
            {Index, Pid}
        end
     || Index <- lists:seq(1, Count)
    ],
    wait_for_batch_pub_ready(Count),
    lists:foreach(fun({_Index, Pid}) -> Pid ! go end, Workers),
    Results = collect_batch_pub_results(Count, #{}),
    [maps:get(Index, Results) || Index <- lists:seq(1, Count)].

reuse_device_names(RequestIndex, Count) ->
    [
        iolist_to_binary(
            io_lib:format("DN-REUSE-~B-~B", [RequestIndex, DeviceIndex])
        )
     || DeviceIndex <- lists:seq(1, Count)
    ].

wait_for_batch_pub_ready(0) ->
    ok;
wait_for_batch_pub_ready(N) ->
    receive
        {batch_pub_ready, _Index, _Pid} ->
            wait_for_batch_pub_ready(N - 1)
    after 10000 ->
        ct:fail(batch_pub_worker_ready_timeout)
    end.

collect_batch_pub_results(0, Acc) ->
    Acc;
collect_batch_pub_results(N, Acc) ->
    receive
        {batch_pub_result, Index, Result} ->
            collect_batch_pub_results(N - 1, maps:put(Index, Result, Acc))
    after 30000 ->
        ct:fail({batch_pub_result_timeout, maps:size(Acc)})
    end.

wait_for_deferred_depth(_Depth, 0) ->
    false;
wait_for_deferred_depth(Depth, Attempts) ->
    case emqx_bcast_intake:deferred_depth() >= Depth of
        true ->
            true;
        false ->
            timer:sleep(2),
            wait_for_deferred_depth(Depth, Attempts - 1)
    end.

-doc "The TTL reap must not strip a message whose expiry a concurrent refresh\n"
"extended. The reap reads the expired row, removes the hash / API-id / order /\n"
"reg rows, then deletes the body with the record it read - so a refresh landing\n"
"in between keeps the body (its delete no longer matches) while reusing the very\n"
"same MessageId, and removing the index rows makes the next registration of the\n"
"same content hand out a DIFFERENT MessageId.".
t_expiry_reap_keeps_index_of_refreshed_message(_Config) ->
    Payload = <<"refresh during reap">>,
    Hash = crypto:hash(sha256, Payload),
    ApiMsgId = emqx_bcast_utils:gen_api_uuid(),
    MsgId = emqx_bcast_utils:gen_guid(),
    ok = emqx_bcast_storage:create_message(ApiMsgId, MsgId, Hash, Payload),
    Now = emqx_bcast_utils:now_sec(),
    {atomic, ok} = mnesia:transaction(fun() ->
        [M] = mnesia:wread({bcast_message, MsgId}),
        mnesia:write(M#bcast_message{expires_at = Now - 100})
    end),
    meck:new(mnesia, [passthrough, no_link]),
    try
        meck:expect(mnesia, dirty_delete, fun
            ({bcast_message_hash, H}) when H =:= Hash ->
                %% A RegisterMessage commits right here: it extends this very
                %% row in place (same MessageId, same hash and API-id rows) and
                %% rewrites the index rows, which the reap then overtakes.
                [Msg] = mnesia:dirty_read(bcast_message, MsgId),
                ok = mnesia:dirty_write(Msg#bcast_message{expires_at = Now + 3600}),
                meck:passthrough([{bcast_message_hash, H}]);
            (Key) ->
                meck:passthrough([Key])
        end),
        emqx_bcast_storage:cleanup_expired()
    after
        meck:unload(mnesia)
    end,
    %% The body survived the reap (that part already worked) ...
    {ok, #bcast_message{msg_id = MsgId, api_msg_id = ApiMsgId} = Live} =
        emqx_bcast_storage:lookup_message(MsgId),
    %% ... and so must everything that makes it findable.
    ?assertMatch(
        [#bcast_message_hash{msg_id = MsgId}], mnesia:dirty_read(bcast_message_hash, Hash)
    ),
    ?assertMatch(
        [#bcast_message_api_id{msg_id = MsgId}], mnesia:dirty_read(bcast_message_api_id, ApiMsgId)
    ),
    ?assertMatch(
        [#bcast_message_order{}],
        mnesia:dirty_read(bcast_message_order, {Live#bcast_message.created_at, MsgId})
    ),
    ?assertMatch([#bcast_message_reg{msg_id = MsgId}], mnesia:dirty_read(bcast_message_reg, MsgId)),
    %% Which is what keeps the de-duplication promise: the same content resolves
    %% to the same MessageId.
    {existing, ReusedApiMsgId, ReusedMsgId} = emqx_bcast_storage:lookup_or_create_message(
        Payload, Hash, emqx_bcast_utils:gen_api_uuid(), emqx_bcast_utils:gen_guid()
    ),
    ?assertEqual(ApiMsgId, ReusedApiMsgId),
    ?assertEqual(MsgId, ReusedMsgId).

-doc "Two devices that ACK on one device shard must both reach the delivery\n"
"owner's aggregate set. Removing the last index entry must not drop either\n"
"ACK or leave the delivery pending until TTL.".
t_ack_part_decrements_after_its_index_entry_is_gone(_Config) ->
    PK = <<"PPARTDEC">>,
    %% Two devices of the same delivery on the same shard: the second ack is
    %% the one that empties the shard's index and finishes the part.
    [A1, A2] = same_shard_dns(PK, 0, 2),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"part decrement">>),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = emqx_bcast_storage:create_delivery(DeliveryId, MsgGuid, PK, <<"tpl">>, [A1, A2], 2),
    Shard = emqx_bcast_index_owner:shard_of({PK, A1}),
    ?assert(wait_until(fun() -> shard_active(Shard) end, 200)),
    counted = emqx_bcast_storage:process_ack(PK, A1, DeliveryId),
    counted = emqx_bcast_storage:process_ack(PK, A2, DeliveryId),
    ok = force_delivery_ack_flush(DeliveryId),
    ok = wait_delivery_rows_gone(DeliveryId),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_acked, DeliveryId)),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_meta_counter, DeliveryId)),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_meta, DeliveryId)).

-doc "A durable partial ACK snapshot must not be counted twice when later ACKs\n"
"arrive. The union stays exact, so a different device that never ACKed keeps\n"
"the delivery alive.".
t_completed_part_does_not_recount_flushed_partial_ack(_Config) ->
    PK = <<"PPARTFLUSH">>,
    [A1, A2] = same_shard_dns(PK, 0, 2),
    [B] = same_shard_dns(PK, 1, 1),
    [C] = same_shard_dns(PK, 2, 1),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"flushed partial account">>),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [A1, A2, B, C]),
    ShardA = emqx_bcast_index_owner:shard_of({PK, A1}),
    ShardB = emqx_bcast_index_owner:shard_of({PK, B}),
    ?assert(wait_until(fun() -> shard_active(ShardA) andalso shard_active(ShardB) end, 200)),
    counted = emqx_bcast_storage:process_ack(PK, A1, DeliveryId),
    ok = flush_and_wait_acked(DeliveryId, [A1]),
    counted = emqx_bcast_storage:process_ack(PK, A2, DeliveryId),
    ok = flush_and_wait_acked(DeliveryId, [A1, A2]),
    ?assertEqual(2, delivery_pending(DeliveryId)),
    counted = emqx_bcast_storage:process_ack(PK, C, DeliveryId),
    ok = flush_and_wait_acked(DeliveryId, [A1, A2, C]),
    ?assertEqual(1, delivery_pending(DeliveryId)),
    ?assertMatch([#bcast_msg{}], mnesia:dirty_read(bcast_msg, DeliveryId)),
    ?assertEqual({ok, [DeliveryId]}, emqx_bcast_storage:get_device_deliveries({PK, B})),
    counted = emqx_bcast_storage:process_ack(PK, B, DeliveryId),
    ok = wait_delivery_rows_gone(DeliveryId),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_part_accounted, DeliveryId)).

-doc "A rebuild and later ACK flushes must preserve the durable aggregate ACK\n"
"set. Deltas append, the union stays exact, and an unacked device keeps the\n"
"delivery alive.".
t_rebuild_preserves_partial_ack_marker_state(_Config) ->
    PK = <<"PPARTREBUILD">>,
    [A, B, C] = same_shard_dns(PK, 0, 3),
    [D] = same_shard_dns(PK, 1, 1),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"partial marker rebuild">>),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [A, B, C, D]),
    counted = emqx_bcast_storage:process_ack(PK, A, DeliveryId),
    ok = flush_and_wait_acked(DeliveryId, [A]),
    ok = emqx_bcast_index_owner:rebuild_index(),
    counted = emqx_bcast_storage:process_ack(PK, B, DeliveryId),
    ok = flush_and_wait_acked(DeliveryId, [A, B]),
    ?assertEqual(lists:sort([A, B]), acked_devices(DeliveryId)),
    ?assert(
        lists:sort([A, B]) =:=
            lists:usort(lists:append(marker_device_lists(DeliveryId)))
    ),
    ok = emqx_bcast_index_owner:rebuild_index(),
    counted = emqx_bcast_storage:process_ack(PK, C, DeliveryId),
    ok = flush_and_wait_acked(DeliveryId, [A, B, C]),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_part_accounted, DeliveryId)),
    ?assertEqual(1, delivery_pending(DeliveryId)),
    ?assertEqual({ok, [DeliveryId]}, emqx_bcast_storage:get_device_deliveries({PK, D})),
    counted = emqx_bcast_storage:process_ack(PK, D, DeliveryId),
    ok = wait_delivery_rows_gone(DeliveryId).

-doc "A promoter retry can re-append a device after its ACK removed the index\n"
"entry. The redelivery may require another PUBLISH, but its ACK must not count\n"
"the same logical device twice in the delivery's aggregate ACK set.".
t_promoter_reappend_does_not_double_count_part_ack(_Config) ->
    PK = <<"PPARTREAPPEND">>,
    [A1, A2] = same_shard_dns(PK, 0, 2),
    [B] = same_shard_dns(PK, 1, 1),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"part reappend">>),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [A1, A2, B]),
    counted = emqx_bcast_storage:process_ack(PK, A1, DeliveryId),
    %% Simulate the promoter retrying a batch after another shard failed.
    ok = emqx_bcast_index_owner:append_batch([{PK, A1, DeliveryId}]),
    counted = emqx_bcast_storage:process_ack(PK, A1, DeliveryId),
    counted = emqx_bcast_storage:process_ack(PK, A2, DeliveryId),
    ok = flush_and_wait_acked(DeliveryId, [A1, A2]),
    ?assertEqual(1, delivery_pending(DeliveryId)),
    ?assertMatch([#bcast_msg{}], mnesia:dirty_read(bcast_msg, DeliveryId)),
    ?assertEqual({ok, [DeliveryId]}, emqx_bcast_storage:get_device_deliveries({PK, B})),
    counted = emqx_bcast_storage:process_ack(PK, B, DeliveryId),
    ok = wait_delivery_rows_gone(DeliveryId).

-doc "Index-shard ownership and claim targets must follow the cores whose\n"
"plugin is actually running. A core that joined the cluster before the plugin\n"
"was synced/loaded still appears in the mria core list; assigning it shards\n"
"made its appends fail (deferred forever) and claims to it died with `undef`\n"
"in the peer's log while the sender never learned - intake kept accepting and\n"
"committing while delivered/acked froze and `queued` grew without bound.".
t_core_nodes_follow_the_plugin_readiness(_Config) ->
    %% This node runs the plugin, so it published itself as ready and owns
    %% every shard on its own.
    ?assert(lists:member(node(), emqx_bcast:ready_cores())),
    ?assertEqual([node()], emqx_bcast:core_nodes()),
    ?assertEqual([], emqx_bcast:unready_core_nodes()),
    ?assert(emqx_bcast:is_ready_core(node())),
    %% A peer that is not ready is dropped from ownership ...
    Ready = [node()],
    ?assertEqual(
        [node()],
        emqx_bcast:select_ready_cores([node(), 'peer@nohost'], Ready, node())
    ),
    %% ... while the local node is always kept (its plugin is running this
    %% code) and an empty ready set falls back to the full list (startup).
    ?assertEqual(
        [node()],
        emqx_bcast:select_ready_cores([node()], [], node())
    ),
    ?assertEqual(
        ['a@nohost', 'b@nohost'],
        emqx_bcast:select_ready_cores(['a@nohost', 'b@nohost'], [], 'a@nohost')
    ),
    ?assertEqual(
        ['a@nohost', 'b@nohost'],
        emqx_bcast:select_ready_cores(['a@nohost', 'b@nohost'], [], 'c@nohost')
    ).

-doc "The field symptom must not happen: with a core that has no running\n"
"plugin in the cluster, messages are still delivered. Routing never picks\n"
"that core (so no claim is cast into the void and no shard waits for it),\n"
"and the delivery on the ready cores is indexed, acknowledged and completed\n"
"instead of sitting in queued forever.".
t_messages_still_flow_with_a_core_without_plugin(_Config) ->
    %% Routing decisions: the core without the plugin is not an owner, the
    %% ready cores keep every shard.
    ?assertEqual(
        [node()],
        emqx_bcast:select_ready_cores([node(), 'new-node@nohost'], [node()], node())
    ),
    ?assertNot(emqx_bcast:is_ready_core('new-node@nohost')),
    ?assertEqual([], emqx_bcast:unready_core_nodes()),
    %% End to end: the delivery still reaches the device and completes.
    PK = <<"PUNREADY">>,
    DN = <<"DUNREADY">>,
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"delivery with an unready core">>),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = emqx_bcast_storage:create_delivery(DeliveryId, MsgGuid, PK, <<"tpl">>, [DN], 1),
    ?assert(wait_until(fun() -> indexed_deliveries(PK, DN) =/= [] end, 100)),
    counted = emqx_bcast_storage:process_ack(PK, DN, DeliveryId),
    ?assert(wait_until(fun() -> mnesia:dirty_read(bcast_msg, DeliveryId) =:= [] end, 100)),
    ?assertEqual([], indexed_deliveries(PK, DN)),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_acked, DeliveryId)).

-doc "The readiness gauge must be exported and report the number of cores\n"
"without the plugin, so the state is visible to an operator (the test cluster\n"
"has one node, so it is zero).".
t_cores_without_plugin_gauge(_Config) ->
    _ = emqx_bcast_metrics:collect(),
    Text = iolist_to_binary(emqx_bcast_metrics:collect()),
    ?assertMatch({_, _}, binary:match(Text, <<"bcast_cores_without_plugin 0">>)),
    ?assertEqual(0, gauge(<<"cores_without_plugin">>)).

-doc "A promotion that keeps aborting must hand the batch back for a later\n"
"retry instead of dropping it: the request was already acknowledged to the\n"
"caller, and a crash path can reach the same state after the mria commit, so\n"
"dropping leaves committed deliveries with no index entry and nothing to\n"
"retry them.".
t_promote_failure_defers_instead_of_dropping(_Config) ->
    PK = <<"PPROMDEFER">>,
    DN = <<"DPROMDEFER">>,
    Gate = atomics:new(1, []),
    atomics:put(Gate, 1, 1),
    DeferredBefore = metric(<<"batch_pub_qos1_deferred">>),
    meck:new(emqx_bcast_storage, [passthrough, no_link]),
    meck:expect(emqx_bcast_storage, promote_batch, fun(Entries) ->
        case atomics:get(Gate, 1) of
            0 -> meck:passthrough([Entries]);
            _ -> {error, injected_promote_failure}
        end
    end),
    try
        {ok, _Seq} = emqx_bcast_intake:enqueue(retry_entry(PK, DN)),
        %% Out of the in-worker budget the batch goes back to the intake queue
        %% (deferred) - it is not dropped.
        ?assert(wait_until(fun() -> emqx_bcast_intake:deferred_depth() >= 1 end, 200)),
        ?assert(metric(<<"batch_pub_qos1_deferred">>) > DeferredBefore),
        ?assertEqual([], indexed_deliveries(PK, DN)),
        %% Nothing is lost: once promotion works again the delivery is indexed.
        atomics:put(Gate, 1, 0),
        ?assert(wait_until(fun() -> indexed_deliveries(PK, DN) =/= [] end, 600))
    after
        meck:unload(emqx_bcast_storage)
    end,
    ok.

-doc "A per-entry promotion error must retry the accepted delivery instead of silently discarding it.".
t_promote_entry_error_retries(_Config) ->
    PK = <<"PPROMENTRY">>,
    DN = <<"DPROMENTRY">>,
    Gate = atomics:new(1, []),
    meck:new(emqx_bcast_storage, [passthrough, no_link]),
    meck:expect(emqx_bcast_storage, promote_batch, fun(Entries) ->
        case atomics:get(Gate, 1) of
            0 ->
                atomics:put(Gate, 1, 1),
                {ok, [{error, injected_entry_error} || _ <- Entries]};
            _ ->
                meck:passthrough([Entries])
        end
    end),
    try
        {ok, _Seq} = emqx_bcast_intake:enqueue(retry_entry(PK, DN)),
        ?assert(wait_until(fun() -> indexed_deliveries(PK, DN) =/= [] end, 600)),
        ?assertEqual(1, atomics:get(Gate, 1))
    after
        meck:unload(emqx_bcast_storage)
    end.

-doc "The promotion count is taken exactly once per committed batch, even when\n"
"the trigger broadcast raises after the append succeeded: the crash guard then\n"
"retries the same batch, so counting before the trigger counted it twice.".
t_wanted_counted_once_when_the_trigger_raises(_Config) ->
    PK = <<"PTRIGCNT">>,
    DN = <<"DTRIGCNT">>,
    WantedBefore = metric(<<"batch_pub_qos1_wanted">>),
    meck:new(emqx_bcast_pull_server_pool, [passthrough, no_link]),
    meck:expect(emqx_bcast_pull_server_pool, qos1_trigger, fun
        (PK0, [DN0 | _] = DNs, Tpl) when PK0 =:= PK, DN0 =:= DN ->
            %% The first trigger raises - the batch is already committed and
            %% indexed at that point, so the crash guard retries it; the real
            %% trigger goes through afterwards.
            case get(trigger_raised) of
                undefined ->
                    put(trigger_raised, true),
                    error(injected_trigger_failure);
                _ ->
                    meck:passthrough([PK0, DNs, Tpl])
            end;
        (PK0, DNs, Tpl) ->
            meck:passthrough([PK0, DNs, Tpl])
    end),
    try
        {ok, _Seq} = emqx_bcast_intake:enqueue(retry_entry(PK, DN)),
        ?assert(wait_until(fun() -> indexed_deliveries(PK, DN) =/= [] end, 500)),
        %% One device, one committed batch: exactly one wanted, never two.
        ?assert(
            wait_until(
                fun() -> metric(<<"batch_pub_qos1_wanted">>) - WantedBefore =:= 1 end, 100
            )
        ),
        timer:sleep(200),
        ?assertEqual(1, metric(<<"batch_pub_qos1_wanted">>) - WantedBefore)
    after
        meck:unload(emqx_bcast_pull_server_pool)
    end,
    ok.

-doc "The TTL reap must really remove the registration row. Deleting it with a\n"
"record built from the default `registered_at` (undefined) matches nothing -\n"
"dirty_delete_object/1 compares the whole record - so every message that\n"
"expired kept its bcast_message_reg row on every core, for good.".
t_expiry_reap_removes_registration_row(_Config) ->
    Payload = <<"registration row reap">>,
    Hash = crypto:hash(sha256, Payload),
    ApiMsgId = emqx_bcast_utils:gen_api_uuid(),
    MsgId = emqx_bcast_utils:gen_guid(),
    ok = emqx_bcast_storage:create_message(ApiMsgId, MsgId, Hash, Payload),
    ok = emqx_bcast_storage:mark_message_registered(MsgId),
    ?assertMatch([#bcast_message_reg{msg_id = MsgId}], mnesia:dirty_read(bcast_message_reg, MsgId)),
    Now = emqx_bcast_utils:now_sec(),
    {atomic, ok} = mnesia:transaction(fun() ->
        [M] = mnesia:wread({bcast_message, MsgId}),
        mnesia:write(M#bcast_message{expires_at = Now - 100})
    end),
    emqx_bcast_storage:cleanup_expired(),
    ?assertEqual([], mnesia:dirty_read(bcast_message, MsgId)),
    ?assertEqual([], mnesia:dirty_read(bcast_message_reg, MsgId)).

-doc "A delivery's cached ACK union must go away when the delivery is deleted,\n"
"and its per-device index entries must not remain on any device shard.".
t_part_accounting_pruned_when_delivery_leaves(_Config) ->
    PK = <<"PPARTPRUNE">>,
    %% Two devices on one shard and one on a second shard that never ACKs.
    [A1, A2] = same_shard_dns(PK, 0, 2),
    [B1] = same_shard_dns(PK, 1, 1),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"part accounting prune">>),
    DeliveryId = delivery_id_off_device_shards(PK, [A1, A2, B1]),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [A1, A2, B1]),
    ShardA = emqx_bcast_index_owner:shard_of({PK, A1}),
    ShardB = emqx_bcast_index_owner:shard_of({PK, B1}),
    DeliveryShard = emqx_bcast_index_owner:shard_of_delivery(DeliveryId),
    ?assert(
        wait_until(
            fun() ->
                shard_active(ShardA) andalso
                    shard_active(ShardB) andalso
                    shard_active(DeliveryShard)
            end,
            200
        )
    ),
    buffer_one_ack(PK, A1, DeliveryId),
    ?assert(part_held(DeliveryShard, DeliveryId)),
    ?assertEqual(3, delivery_pending(DeliveryId)),
    %% The delivery leaves the device shards (management delete path).
    ok = emqx_bcast_storage:delete_delivery(DeliveryId),
    ok = gen_server:call(index_shard_name(ShardA), {cleanup_local}, 30000),
    ok = gen_server:call(index_shard_name(ShardB), {cleanup_local}, 30000),
    ok = gen_server:call(index_shard_name(DeliveryShard), {cleanup_local}, 30000),
    ?assert(
        wait_until(
            fun() ->
                part_held(ShardA, DeliveryId) =:= false andalso
                    part_held(ShardB, DeliveryId) =:= false andalso
                    part_held(DeliveryShard, DeliveryId) =:= false
            end,
            100
        )
    ).

%% Does this shard still hold anything for the delivery: index entries, a
%% cached delivery ACK union, or a source-side pending name waiting for the
%% owner's confirmation?
part_held(Shard, Did) ->
    State = sys:get_state(index_shard_name(Shard)),
    HasEntry = lists:any(
        fun({{_PK, _DN, D}, {_Ts, _Attempts}}) -> D =:= Did end,
        maps:to_list(maps:get(entries, State))
    ),
    HasAckSet = maps:is_key(Did, maps:get(delivery_acks, State, #{})),
    HasProgress = maps:is_key(Did, maps:get(delivery_ack_progress, State, #{})),
    HasPendingAck = maps:is_key(Did, maps:get(pending_delivery_acks, State, #{})),
    HasEntry orelse HasAckSet orelse HasProgress orelse HasPendingAck.

-doc "A durable aggregate ACK marker is completion evidence even when a legacy\n"
"remaining-ack counter was never decremented. The next device ACK completes\n"
"the delivery from the named set and removes the stale legacy rows.".
t_ack_counter_repaired_when_decrement_is_lost(_Config) ->
    PK = <<"PCNTREC">>,
    {A, B} = two_different_shards(PK),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"counter reconcile">>),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = emqx_bcast_storage:create_delivery(DeliveryId, MsgGuid, PK, <<"tpl">>, [A, B], 2),
    counted = emqx_bcast_storage:process_ack(PK, A, DeliveryId),
    ok = flush_and_wait_acked(DeliveryId, [A]),
    %% Legacy-only stale counter: it must not pull the projected pending count
    %% in either direction.
    ok = mnesia:dirty_write(#bcast_msg_meta_counter{
        delivery_id = DeliveryId,
        counter = 2
    }),
    ?assertEqual(1, delivery_pending(DeliveryId)),
    ?assertNotEqual([], mnesia:dirty_read(bcast_msg, DeliveryId)),
    ok = flush_and_wait_acked(DeliveryId, [A]),
    counted = emqx_bcast_storage:process_ack(PK, B, DeliveryId),
    ok = wait_delivery_rows_gone(DeliveryId).

-doc "An aggregate ACK snapshot that an older recovery pass already persisted\n"
"must not be counted again when more destinations ACK. The union stays exact,\n"
"so the last unacknowledged device still keeps the delivery pending.".
t_part_report_does_not_recount_reconciled_partial_ack(_Config) ->
    PK = <<"PRECOUNT">>,
    [A1, A2] = same_shard_dns(PK, 0, 2),
    [B1, B2, B3] = same_shard_dns(PK, 1, 3),
    [C] = same_shard_dns(PK, 2, 1),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"partial reconcile watermark">>),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = create_tpl_delivery(DeliveryId, MsgGuid, PK, [A1, A2, B1, B2, B3, C]),
    ok = emqx_bcast_index_owner:rebuild_index(),
    %% Legacy-only setup: older recovery passes persisted arbitrary named
    %% subsets, plus a stale remaining-ack counter.
    ok = mnesia:dirty_write(#bcast_msg_acked{
        delivery_id = DeliveryId,
        device_names = [A1]
    }),
    ok = mnesia:dirty_write(#bcast_msg_acked{
        delivery_id = DeliveryId,
        device_names = [A2, B1]
    }),
    ok = mnesia:dirty_write(#bcast_msg_meta_counter{
        delivery_id = DeliveryId,
        counter = 3
    }),
    ?assertEqual(
        3,
        emqx_bcast_index_owner:remove_batch([
            {PK, A1, DeliveryId},
            {PK, A2, DeliveryId},
            {PK, B1, DeliveryId}
        ])
    ),
    ?assertEqual(3, delivery_pending(DeliveryId)),
    counted = emqx_bcast_storage:process_ack(PK, B2, DeliveryId),
    counted = emqx_bcast_storage:process_ack(PK, B3, DeliveryId),
    ok = flush_and_wait_acked(DeliveryId, [A1, A2, B1, B2, B3]),
    ?assertEqual(
        lists:sort([A1, A2, B1, B2, B3]),
        lists:usort(lists:append(marker_device_lists(DeliveryId)))
    ),
    ?assertEqual(1, delivery_pending(DeliveryId)),
    ?assertMatch([#bcast_msg{}], mnesia:dirty_read(bcast_msg, DeliveryId)),
    ?assertEqual({ok, [DeliveryId]}, emqx_bcast_storage:get_device_deliveries({PK, C})),
    counted = emqx_bcast_storage:process_ack(PK, C, DeliveryId),
    ok = wait_delivery_rows_gone(DeliveryId),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_part_accounted, DeliveryId)).

-doc "Deleting one delivery must fail - and keep the durable rows - when a\n"
"device shard cannot remove its index entry: deleting the rows first would\n"
"strand an index entry no sweep can attribute (the sweep matches on the\n"
"delivery row) and count it as canceled while the device is still claimed.".
t_delete_delivery_fails_when_index_removal_fails(_Config) ->
    PK = <<"PDELFAIL">>,
    DN = <<"DDELFAIL">>,
    Shard = emqx_bcast_index_owner:shard_of({PK, DN}),
    Name = index_shard_name(Shard),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"delete with a dead shard">>),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = emqx_bcast_storage:create_delivery(DeliveryId, MsgGuid, PK, <<"tpl">>, [DN], 1),
    ?assert(wait_until(fun() -> shard_active(Shard) end, 200)),
    ok = sys:suspend(Name),
    Result =
        try
            emqx_bcast_storage:delete_delivery(DeliveryId)
        after
            ok = sys:resume(Name)
        end,
    ?assertMatch({error, {index_remove_failed, [Shard]}}, Result),
    ?assertNotEqual([], mnesia:dirty_read(bcast_msg, DeliveryId)),
    %% (The index entry itself may already be gone: resuming the shard lets it
    %% run the request that timed out - a removal is idempotent - but the
    %% durable rows are what the delete must not commit to while a leg is
    %% unconfirmed.)
    %% Once the shard answers again the delete completes and the index is gone.
    ok = emqx_bcast_storage:delete_delivery(DeliveryId),
    ?assertEqual([], mnesia:dirty_read(bcast_msg, DeliveryId)),
    ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, DN})).

-doc "Every epoch-bump leg must fit the API request budget: this fan-out runs\n"
"on the synchronous management-delete path, and the framework kills a callback\n"
"that outlives its budget (answering 503) - after some cores may already have\n"
"advanced their epoch for the hash.".
t_epoch_bump_timeout_stays_inside_api_budget(_Config) ->
    meck:new(emqx_bcast_utils, [passthrough, no_link]),
    try
        meck:expect(emqx_bcast_utils, api_rpc_timeout_ms, fun() -> 5000 end),
        ?assertEqual(5000, emqx_bcast:epoch_bump_timeout_ms()),
        %% Clamped by the generic RPC timeout as well.
        meck:expect(emqx_bcast_utils, api_rpc_timeout_ms, fun() -> 60000 end),
        ?assertEqual(?BCAST_RPC_CALL_TIMEOUT_MS, emqx_bcast:epoch_bump_timeout_ms()),
        %% The real budget is tighter than the generic timeout, which is the
        %% point: 5s - 1.5s margin.
        meck:expect(emqx_bcast_utils, api_rpc_timeout_ms, fun() -> 3500 end),
        ?assertEqual(3500, emqx_bcast:epoch_bump_timeout_ms()),
        %% And the local leg still bumps (no regression in the happy path).
        Hash = crypto:hash(sha256, <<"epoch-bump budget">>),
        Before = emqx_bcast:msg_epoch(Hash),
        ?assertEqual(ok, emqx_bcast:bump_msg_epoch_everywhere(Hash)),
        ?assertEqual(Before + 1, emqx_bcast:msg_epoch(Hash))
    after
        meck:unload(emqx_bcast_utils)
    end.

-doc "Legacy completed-delivery cleanup must keep the <=0 counter row when its\n"
"delete transaction aborts, so the next cleanup tick re-discovers the old rows\n"
"instead of leaking them to TTL.".
t_cleanup_completed_abort_keeps_retry_marker(_Config) ->
    PK = <<"PCABT">>,
    [DN] = same_shard_dns(PK, 7, 1),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"cleanup abort">>),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = emqx_bcast_storage:create_delivery(DeliveryId, MsgGuid, PK, <<"tpl">>, [DN], 1),
    %% Model an old completed delivery: the legacy meta and counter rows are
    %% both at zero while the canonical row is still present.
    ok = mnesia:dirty_write(#bcast_msg_meta{delivery_id = DeliveryId, counter = 0}),
    ok = mnesia:dirty_write(#bcast_msg_meta_counter{delivery_id = DeliveryId, counter = 0}),
    ok = mnesia:dirty_write(#bcast_msg_part_accounted{
        delivery_id = DeliveryId, shard = 7, acked = 1
    }),
    Cnt = atomics:new(1, []),
    meck:new(mnesia, [passthrough, no_link]),
    try
        meck:expect(mnesia, transaction, fun(Fun, Retries) ->
            case atomics:add_get(Cnt, 1, 1) of
                1 -> {aborted, injected};
                _ -> meck:passthrough([Fun, Retries])
            end
        end),
        ok = emqx_bcast_index_owner:cleanup_completed_deliveries()
    after
        meck:unload(mnesia)
    end,
    %% The marker survived the abort, so the rows are still discoverable.
    ?assertMatch(
        [#bcast_msg_meta_counter{}], mnesia:dirty_read(bcast_msg_meta_counter, DeliveryId)
    ),
    ?assertNotEqual([], mnesia:dirty_read(bcast_msg, DeliveryId)),
    %% The next tick (no injection) reclaims everything.
    ok = emqx_bcast_index_owner:cleanup_completed_deliveries(),
    ?assertEqual([], mnesia:dirty_read(bcast_msg, DeliveryId)),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_meta, DeliveryId)),
    ?assertEqual([], mnesia:dirty_read(bcast_msg_meta_counter, DeliveryId)).

-doc "The periodic self-healing recount corrects a drifted authoritative\n"
"pending row from the live shard pendings, so quota can never stay\n"
"permanently high or low.".
t_quota_recount_self_heals(_Config) ->
    ?assert(emqx_bcast_index_owner:is_owner()),
    PK = <<"PQH">>,
    [DN] = same_shard_dns(PK, 7, 1),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"quota heal">>),
    seed_device_quota(MsgGuid, PK, DN, 1),
    assert_quota_recount(1).

-doc "Delete Message closes the enumerate/delete window: a delivery committed\n"
"after the enumeration but before the delete transaction is caught by the\n"
"post-delete re-enumeration instead of being orphaned.".
t_delete_message_catches_straggler(_Config) ->
    PK = <<"PSTRAG">>,
    [DN] = same_shard_dns(PK, 7, 1),
    {ApiMsgId, MsgGuid} = create_test_msg(<<"straggler">>),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = emqx_bcast_storage:create_delivery(DeliveryId, MsgGuid, PK, <<"tpl">>, [DN], 1),
    Cnt = atomics:new(1, []),
    meck:new(mnesia, [passthrough, no_link]),
    try
        meck:expect(mnesia, dirty_match_object, fun
            (bcast_msg, Pat) ->
                case atomics:add_get(Cnt, 1, 1) of
                    1 -> [];
                    _ -> meck:passthrough([bcast_msg, Pat])
                end;
            (Tab, Pat) ->
                meck:passthrough([Tab, Pat])
        end),
        ok = emqx_bcast_storage:delete_message(ApiMsgId)
    after
        meck:unload(mnesia)
    end,
    ?assertEqual([], mnesia:dirty_read(bcast_msg, DeliveryId)),
    ?assertEqual([], mnesia:dirty_read(bcast_message, MsgGuid)),
    ?assertEqual([], mnesia:dirty_read(bcast_message_api_id, ApiMsgId)),
    ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, DN})).

-doc "Rebuilding between commit and append consumes only the committed request's reservation.".
t_rebuild_committed_before_append(_Config) ->
    PK = <<"PREBUILDRES">>,
    [DN] = same_shard_dns(PK, 7, 1),
    {ApiMsgId, _} = create_test_msg(<<"rebuild before append">>),
    ok = supervisor:terminate_child(emqx_bcast_sup, emqx_bcast_promoter),
    try
        {ok, 200, _, _} = reuse_batch_pub_api(ApiMsgId, PK, [DN]),
        [{_, Entry = #{delivery_id := Did}}] = emqx_bcast_intake:take_batch(1, 1),
        {ok, 200, _, _} = reuse_batch_pub_api(ApiMsgId, PK, [DN]),
        ?assertEqual(2, emqx_bcast_index_owner:pending_count()),
        {ok, [ok]} = emqx_bcast_storage:promote_batch([Entry]),
        ok = emqx_bcast_index_owner:rebuild_index(),
        ?assertEqual([Did], device_order(PK, DN)),
        ?assertEqual(2, emqx_bcast_index_owner:pending_count()),
        ok = emqx_bcast_index_owner:append_batch([{PK, DN, Did}]),
        ok = emqx_bcast_index_owner:append_batch([{PK, DN, Did}]),
        counted = emqx_bcast_storage:process_ack(PK, DN, Did),
        ok = wait_delivery_rows_gone(Did),
        ?assertEqual(1, emqx_bcast_index_owner:pending_count()),
        [{_, #{delivery_id := Other}}] = emqx_bcast_intake:take_batch(1, 1),
        ok = emqx_bcast_index_owner:release_admit(PK, [DN], Other),
        ?assertEqual(0, emqx_bcast_index_owner:pending_count())
    after
        {ok, _} = supervisor:restart_child(emqx_bcast_sup, emqx_bcast_promoter)
    end.

-doc "A recount keeps a committed batch charged until the index takes over.".
t_quota_recount_committed_before_append(_Config) ->
    PK = <<"PQCOMMIT">>,
    Payload = <<"committed before recount">>,
    {ApiMsgId, MsgGuid} = create_test_msg(Payload),
    Hash = crypto:hash(sha256, Payload),
    Entry = reuse_promotion_entry(ApiMsgId, MsgGuid, Hash, Payload, PK, 1, 2),
    #{delivery_id := Did, devices := DNs} = Entry,
    ok = emqx_bcast_index_owner:admit(PK, DNs, Did),
    {ok, [ok]} = emqx_bcast_storage:promote_batch([Entry]),
    assert_quota_recount(2),
    ok = emqx_bcast_index_owner:append_batch([{PK, DN, Did} || DN <- DNs]),
    assert_quota_recount(2),
    ok = emqx_bcast_storage:delete_delivery(Did),
    ?assertEqual(0, emqx_bcast_index_owner:pending_count()).

-doc "Recount cannot charge the same batch in both intake and the device index.".
t_quota_recount_during_append(_Config) ->
    check_quota_handoff(append).

-doc "Requests during a quota leader restart cannot take ownership of the shared counters.".
t_quota_request_during_restart(_Config) ->
    Child = {emqx_bcast_index_owner, 0},
    ok = supervisor:terminate_child(emqx_bcast_sup, Child),
    try
        {Request, Ref} = spawn_monitor(fun() ->
            {Api, _} = create_test_msg(<<"leader gap">>),
            {ok, 200, _, _} = reuse_batch_pub_api(Api, <<"gap">>, [<<"device">>]),
            exit({owner, ets:info(bcast_quota_local, owner)})
        end),
        receive
            {'DOWN', Ref, process, Request, Result} ->
                ?assertEqual({owner, whereis(emqx_bcast_sup)}, Result)
        after 5000 -> ct:fail(no_response)
        end
    after
        {ok, _} = supervisor:restart_child(emqx_bcast_sup, Child),
        ?assert(wait_until(fun() -> shard_active(0) end, 150))
    end.

-doc "A busy leader restart retains the charges for already indexed deliveries.".
t_quota_busy_leader_restart(_Config) ->
    PK = <<"leader-busy">>,
    DNs = same_shard_dns(PK, 4, 2),
    {_, MsgGuid} = create_test_msg(<<"leader restart">>),
    {ok, _} = create_tpl_delivery(emqx_bcast_utils:gen_guid(), MsgGuid, PK, DNs),
    Last = index_shard_name(emqx_bcast_index_owner:shard_count() - 1),
    Child = {emqx_bcast_index_owner, 0},
    ok = sys:suspend(Last),
    try
        ok = supervisor:terminate_child(emqx_bcast_sup, Child),
        {ok, _} = supervisor:restart_child(emqx_bcast_sup, Child),
        true = ets:insert(bcast_quota_local, {{inflight, self()}, true}),
        ok = sys:resume(Last),
        ?assert(
            wait_until(fun() -> shard_active(0) andalso drive_in_flight() =:= undefined end, 150)
        ),
        ?assertEqual(2, emqx_bcast_index_owner:pending_count_local())
    after
        ok = sys:resume(Last),
        true = ets:delete(bcast_quota_local, {inflight, self()})
    end.

-doc "A recount during intake rejection must not release the same batch twice.".
t_quota_recount_during_release(_Config) ->
    check_quota_handoff(release).

check_quota_handoff(Operation) ->
    PK = <<"PHANDOFF">>,
    DN = <<"device">>,
    Did = emqx_bcast_utils:gen_guid(),
    ok = emqx_bcast_index_owner:admit(PK, [DN], emqx_bcast_utils:gen_guid()),
    Parent = self(),
    meck:new(emqx_bcast_intake, [passthrough, no_link]),
    try
        meck:expect(emqx_bcast_intake, uncharge, fun(Id) ->
            Count = Operation =:= release andalso meck:passthrough([Id]),
            Parent ! {paused, self()},
            receive
                release -> ok
            after 5000 -> error(release_timeout)
            end,
            case Operation of
                append -> meck:passthrough([Id]);
                release -> Count
            end
        end),
        ok = emqx_bcast_index_owner:admit(PK, [DN], Did),
        Worker = spawn(fun() ->
            ok =
                case Operation of
                    append -> emqx_bcast_index_owner:append_batch([{PK, DN, Did}]);
                    release -> emqx_bcast_index_owner:release_admit(PK, [DN], Did)
                end,
            Parent ! released
        end),
        receive
            {paused, Worker} -> ok
        after 5000 -> ct:fail(no_pause)
        end,
        try
            index_shard_name(0) ! quota_recount,
            ?assert(wait_quota_recount_idle()),
            ?assertEqual(2, emqx_bcast_index_owner:pending_count())
        after
            Worker ! release,
            receive
                released -> ok
            after 5000 -> ct:fail(no_release)
            end
        end,
        assert_quota_recount(
            case Operation of
                append -> 2;
                release -> 1
            end
        )
    after
        meck:unload(emqx_bcast_intake)
    end.

-doc "A late append cannot restore an ACK still waiting for its owner to flush.".
t_append_timeout_pending_ack(_Config) ->
    check_late_append(pending).

-doc "An append retry skips a durable ACK while another target is still pending.".
t_append_timeout_durable_ack(_Config) ->
    check_late_append(durable).

-doc "A successful append retry corrects a recount that included the late append and its intake charge.".
t_append_timeout_quota_recount(_Config) ->
    check_late_append(recount).

-doc "A completed append cannot release another delivery's quota on retry.".
t_append_timeout_completed(_Config) ->
    check_late_append(completed).

check_late_append(Stage) ->
    PK = <<"PLATEAPPEND">>,
    [A] = same_shard_dns(PK, 4, 1),
    [B] = same_shard_dns(PK, 5, 1),
    Did = reverse_order_did(PK, A, 2),
    DNs =
        case Stage of
            completed ->
                {_, Msg} = create_test_msg(<<"other delivery">>),
                {ok, _} = create_tpl_delivery(emqx_bcast_utils:gen_guid(), Msg, PK, [B]),
                [A];
            _ ->
                [A, B]
        end,
    Entry = (retry_entry(PK, A))#{delivery_id => Did, devices => DNs, topic_template => <<"tpl">>},
    ok = emqx_bcast_index_owner:admit(PK, DNs, Did),
    Shard = index_shard_name(4),
    ok = sys:suspend(Shard),
    %% Drive both attempts explicitly so a claim can run after the timed-out call.
    {noreply, Retry = #{failures := 1}} =
        try
            emqx_bcast_promoter:handle_info(drain, #{pending => [{1, Entry}], failures => 0})
        after
            ok = sys:resume(Shard)
        end,
    ?assertEqual(#{4 => 1}, emqx_bcast_intake:charge_scope(Did)),
    ok = hold_owner_ack_flush(Did),
    ok = claim_and_ack(PK, A, Did),
    ok = wait_delivery_cache(Did),
    case Stage of
        pending ->
            ok;
        durable ->
            ok = flush_and_wait_acked(Did, [A]),
            ok = wait_pending_acks_empty(4);
        recount ->
            ok = flush_and_wait_acked(Did, [A]),
            ok = wait_pending_acks_empty(4),
            index_shard_name(0) ! quota_recount,
            ?assert(wait_quota_recount_idle());
        completed ->
            ok = force_delivery_ack_flush(Did),
            ok = wait_delivery_rows_gone(Did),
            ok = wait_pending_acks_empty(4)
    end,
    ?assertEqual([], device_order(PK, A)),
    {noreply, #{pending := undefined}} = emqx_bcast_promoter:handle_info(drain, Retry),
    ?assertEqual([], device_order(PK, A)),
    ?assertEqual(1, emqx_bcast_index_owner:pending_count_for({PK, B})),
    ?assertEqual(undefined, emqx_bcast_intake:charge_scope(Did)),
    case Stage of
        recount ->
            ?assert(wait_until(fun() -> emqx_bcast_index_owner:pending_count() =:= 1 end, 60));
        _ ->
            ?assertEqual(1, emqx_bcast_index_owner:pending_count())
    end,
    ?assert(wait_quota_recount_idle()),
    assert_quota_recount(1).

-doc "Only the devices missing from the index count as intake after a partial append or recovery.".
t_quota_partial_handoff(_Config) ->
    {PK, First, Second, Did, Entries} = partial_handoff(),
    assert_quota_recount(2),
    counted = emqx_bcast_storage:process_ack(PK, First, Did),
    ok = flush_and_wait_acked(Did, [First]),
    assert_quota_recount(1),
    restart_index_shard(5),
    ?assertEqual([Did], device_order(PK, Second)),
    ?assertEqual(1, emqx_bcast_index_owner:pending_count()),
    ok = emqx_bcast_index_owner:append_batch(Entries),
    ?assertEqual([], device_order(PK, First)),
    assert_quota_recount(1),
    counted = emqx_bcast_storage:process_ack(PK, Second, Did),
    ?assertEqual(0, emqx_bcast_index_owner:pending_count()).

-doc "An ACK on a restored shard stays effective when the promoter retries its batch.".
t_quota_ack_on_restored_shard(_Config) ->
    {PK, First, Second, Did, Entries} = partial_handoff(),
    restart_index_shard(5),
    counted = emqx_bcast_storage:process_ack(PK, Second, Did),
    ok = flush_and_wait_acked(Did, [Second]),
    assert_quota_recount(1),
    ok = emqx_bcast_index_owner:append_batch(Entries),
    ?assertEqual([], device_order(PK, Second)),
    counted = emqx_bcast_storage:process_ack(PK, First, Did),
    ?assertEqual(0, emqx_bcast_index_owner:pending_count()).

restart_index_shard(Shard) ->
    Child = {emqx_bcast_index_owner, Shard},
    ok = supervisor:terminate_child(emqx_bcast_sup, Child),
    {ok, _} = supervisor:restart_child(emqx_bcast_sup, Child),
    ?assert(wait_until(fun() -> shard_active(Shard) end, 150)).

-doc "Deleting a partially indexed batch releases only its unindexed targets at intake.".
t_quota_partial_delete(_Config) ->
    check_partial_delete(false),
    check_partial_delete(true).

check_partial_delete(Restart) ->
    {PK, First, Second, Did, _} = partial_handoff(),
    Restart andalso restart_index_shard(5),
    Other = emqx_bcast_utils:gen_guid(),
    ok = emqx_bcast_index_owner:admit(PK, [First], Other),
    ok = emqx_bcast_storage:delete_delivery(Did),
    ok = emqx_bcast_index_owner:release_admit(PK, [First, Second], Did),
    ?assertEqual(1, emqx_bcast_index_owner:pending_count()),
    ok = emqx_bcast_index_owner:release_admit(PK, [First], Other).

partial_handoff() ->
    PK = <<"PPARTIAL">>,
    [First] = same_shard_dns(PK, 4, 1),
    [Second] = same_shard_dns(PK, 5, 1),
    DNs = [First, Second],
    Did = emqx_bcast_utils:gen_guid(),
    ok = emqx_bcast_index_owner:admit(PK, DNs, Did),
    ok = commit_admitted(PK, DNs, Did),
    Entries = [{PK, DN, Did} || DN <- DNs],
    Name = index_shard_name(5),
    sys:replace_state(Name, fun(State) -> State#{active => false} end),
    try
        ?assertEqual({error, append_failed}, emqx_bcast_index_owner:append_batch(Entries))
    after
        sys:replace_state(Name, fun(State) -> State#{active => true} end)
    end,
    ?assertEqual([Did], device_order(PK, First)),
    ?assertEqual([], device_order(PK, Second)),
    {PK, First, Second, Did, Entries}.

commit_admitted(PK, DNs, Did) ->
    Payload = <<"handoff">>,
    {ApiId, MsgId} = create_test_msg(Payload),
    Entry = reuse_promotion_entry(ApiId, MsgId, crypto:hash(sha256, Payload), Payload, PK, 1, 0),
    {ok, [ok]} = emqx_bcast_storage:promote_batch([Entry#{delivery_id => Did, devices => DNs}]),
    ok.

-doc "A lost queue row cannot keep charging quota after the producer or promoter exits.".
t_quota_lost_queue_row(_Config) ->
    ok = supervisor:terminate_child(emqx_bcast_sup, emqx_bcast_promoter),
    try
        PK = <<"PLOST">>,
        DNs = [<<"D1">>],
        [Lost, Live] = [emqx_bcast_utils:gen_guid() || _ <- [1, 2]],
        [ok = emqx_bcast_index_owner:admit(PK, DNs, Did) || Did <- [Lost, Live]],
        {ok, Seq} = emqx_bcast_intake:enqueue(#{delivery_id => Lost, devices => DNs}),
        1 = emqx_bcast_intake:requeue([#{delivery_id => Live, devices => DNs}]),
        [Row] = ets:take(?TAB_INT_Q, Seq),
        assert_quota_recount(2),
        true = ets:insert(?TAB_INT_Q, Row),
        assert_quota_recount(2),
        [_] = ets:take(?TAB_INT_Q, Seq),
        index_shard_name(0) ! quota_recount,
        ?assert(wait_quota_recount_idle()),
        index_shard_name(0) ! quota_recount,
        ?assert(wait_quota_recount_idle()),
        ?assertEqual(1, emqx_bcast_index_owner:pending_count()),
        ?assertEqual(undefined, emqx_bcast_intake:charge_scope(Lost)),
        ?assertEqual(all, emqx_bcast_intake:charge_scope(Live))
    after
        emqx_bcast_intake:reset(),
        {ok, _} = supervisor:restart_child(emqx_bcast_sup, emqx_bcast_promoter)
    end.

-doc "The new owner drops historical release deltas from its time as a peer.".
t_quota_owner_after_release(_Config) ->
    true = ets:insert(bcast_quota_local, {released, -100, 0}),
    assert_quota_recount(0).

-doc "Recount and append retries count each indexed or unpromoted batch once.".
t_quota_recount_keeps_unpromoted_reservations(_Config) ->
    ?assert(emqx_bcast_index_owner:is_owner()),
    PK = <<"PQRES">>,
    {First, Second} = two_different_shards(PK),
    DNs = [First, Second],
    Did = emqx_bcast_utils:gen_guid(),
    Other = emqx_bcast_utils:gen_guid(),
    Entries = [{PK, DN, Did} || DN <- DNs],
    ok = emqx_bcast_index_owner:admit(PK, DNs, Did),
    ok = emqx_bcast_index_owner:admit(PK, DNs, Other),
    ?assertEqual(4, emqx_bcast_index_owner:pending_count()),
    ok = emqx_bcast_index_owner:append_batch(Entries),
    ok = emqx_bcast_index_owner:append_batch(Entries),
    assert_quota_recount(4),
    ok = emqx_bcast_index_owner:release_admit(PK, DNs, Other),
    ?assertEqual(2, emqx_bcast_index_owner:pending_count()),
    ?assertEqual(2, emqx_bcast_index_owner:remove_batch(Entries)),
    ?assertEqual(0, emqx_bcast_index_owner:pending_count()).

assert_quota_recount(Expected) ->
    ?assertEqual(Expected, emqx_bcast_index_owner:pending_count()),
    ok = emqx_bcast_index_owner:quota_update_local(999),
    ?assertEqual(Expected + 999, emqx_bcast_index_owner:pending_count()),
    index_shard_name(0) ! quota_recount,
    ?assert(wait_quota_recount_idle()),
    ?assertEqual(Expected, emqx_bcast_index_owner:pending_count()).

-doc "A recount round must be abandoned when any shard cannot be probed: a\n"
"partial sum would understate the global cap until the next good round.".
t_quota_recount_skips_when_shard_unavailable(_Config) ->
    ?assert(emqx_bcast_index_owner:is_owner()),
    PK = <<"PQSKIP">>,
    [DN] = same_shard_dns(PK, 7, 1),
    {_ApiMsgId, MsgGuid} = create_test_msg(<<"quota skip">>),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    {ok, _} = emqx_bcast_storage:create_delivery(DeliveryId, MsgGuid, PK, <<"tpl">>, [DN], 1),
    Before = emqx_bcast_index_owner:pending_count(),
    Bogus = Before + 4242,
    true = ets:update_element(bcast_quota_ets, global, {2, Bogus}),
    Suspended = list_to_atom("emqx_bcast_index_owner_1"),
    ?assert(is_pid(whereis(Suspended))),
    ok = sys:suspend(Suspended),
    try
        list_to_atom("emqx_bcast_index_owner_0") ! quota_recount,
        %% Longer than the shard probe timeout: the round must give up
        %% without touching the authoritative row.
        timer:sleep(6000),
        ?assertEqual(Bogus, emqx_bcast_index_owner:pending_count())
    after
        ok = sys:resume(Suspended)
    end,
    %% With every shard reachable again the next round heals the row.
    list_to_atom("emqx_bcast_index_owner_0") ! quota_recount,
    ?assert(
        wait_until(fun() -> emqx_bcast_index_owner:pending_count() =:= Before end, 200)
    ).

-doc "A full drive keeps ACKs and admissions made while the last partition is loading.".
t_quota_drive_during_ack_and_admit(_Config) ->
    PK = <<"PQUOTADRIVE">>,
    Last = emqx_bcast_index_owner:shard_count() - 1,
    [First, LateA, LateB] = same_shard_dns(PK, 4, 3),
    [Second] = same_shard_dns(PK, Last, 1),
    {_, MsgGuid} = create_test_msg(<<"drive during ack">>),
    Did = delivery_id_off_shards(PK, [First, Second], [0]),
    FirstDid = emqx_bcast_utils:gen_guid(),
    LateDid = emqx_bcast_utils:gen_guid(),
    {ok, _} = create_tpl_delivery(Did, MsgGuid, PK, [First, Second]),
    LastPid = whereis(index_shard_name(Last)),
    Parent = self(),
    meck:new(emqx_bcast_storage, [passthrough, no_link]),
    try
        meck:expect(emqx_bcast_storage, recovered_acked_devices, fun(Delivery) ->
            case self() =:= LastPid andalso Delivery#bcast_msg.delivery_id =:= Did of
                true ->
                    Parent ! loading_last,
                    receive
                        resume_load -> ok
                    after 5000 -> error(load_timeout)
                    end;
                false ->
                    ok
            end,
            meck:passthrough([Delivery])
        end),
        ok = emqx_bcast_index_owner:admit(PK, [First], FirstDid),
        {stale, Epoch} = emqx_bcast_index_owner:quota_update_remote(0, -1),
        ?assert(is_integer(Epoch)),
        _ = ets:update_counter(bcast_quota_ets, global, {2, 10}),
        _ = spawn(fun() -> Parent ! {rebuilt, emqx_bcast_index_owner:rebuild_index()} end),
        receive
            loading_last -> ok
        after 5000 -> error(no_load)
        end,
        counted = emqx_bcast_storage:process_ack(PK, First, Did),
        ok = emqx_bcast_index_owner:admit(PK, [LateA, LateB], LateDid),
        ok = commit_admitted(PK, [LateA, LateB], LateDid),
        ?assertEqual(14, emqx_bcast_index_owner:pending_count()),
        LastPid ! resume_load,
        receive
            {rebuilt, ok} -> ok
        after 5000 -> error(rebuild_timeout)
        end,
        ok = wait_delivery_acked(Did, [First]),
        ?assertEqual(0, emqx_bcast_storage:pending_delivery_count_for({PK, First})),
        ?assertEqual(1, emqx_bcast_storage:pending_delivery_count_for({PK, Second})),
        ?assertEqual(ok, emqx_bcast_index_owner:quota_update_remote(0, Epoch)),
        ?assertEqual(4, emqx_bcast_index_owner:pending_count())
    after
        LastPid ! resume_load,
        meck:unload(emqx_bcast_storage),
        ok = emqx_bcast_index_owner:release_admit(PK, [First], FirstDid),
        ok = emqx_bcast_index_owner:release_admit(PK, [LateA, LateB], LateDid)
    end,
    ?assertEqual(1, emqx_bcast_index_owner:pending_count()).

-doc "A busy drive retries quota reconciliation after admission finishes without another rebuild.".
t_quota_drive_retries_busy_recount(_Config) ->
    PK = <<"PQUOTABUSY">>,
    [DN] = same_shard_dns(PK, 4, 1),
    {_, MsgGuid} = create_test_msg(<<"busy drive">>),
    Did = delivery_id_off_shards(PK, [DN], [0]),
    {ok, _} = create_tpl_delivery(Did, MsgGuid, PK, [DN]),
    ?assert(wait_quota_recount_idle()),
    true = ets:insert(bcast_quota_local, {{inflight, self()}, true}),
    try
        true = ets:update_element(bcast_quota_ets, global, {2, 0}),
        ok = emqx_bcast_index_owner:rebuild_index(),
        ?assertEqual(1, emqx_bcast_storage:pending_delivery_count_for({PK, DN})),
        ?assertEqual(0, emqx_bcast_index_owner:pending_count_local()),
        Timer = fun() ->
            maps:get(quota_recount_ref, sys:get_state(index_shard_name(0)), undefined)
        end,
        First = Timer(),
        ?assert(First =:= undefined orelse wait_until(fun() -> Timer() =/= First end, 60)),
        ?assert(wait_quota_recount_idle()),
        ?assertEqual(0, emqx_bcast_index_owner:pending_count_local())
    after
        true = ets:delete(bcast_quota_local, {inflight, self()})
    end,
    ?assert(wait_until(fun() -> emqx_bcast_index_owner:pending_count_local() =:= 1 end, 60)).

-doc "The leader retries a quota recount if the worker dies before reporting.".
t_quota_recount_worker_exit(_Config) ->
    Leader = whereis(index_shard_name(0)),
    Last = whereis(index_shard_name(emqx_bcast_index_owner:shard_count() - 1)),
    ?assert(wait_quota_recount_idle()),
    true = ets:update_element(bcast_quota_ets, global, {2, 42}),
    ok = sys:suspend(Last),
    try
        Leader ! quota_recount,
        ?assert(wait_until_soon(fun() -> shard_status_pending(Last) end, 500)),
        #{quota_recount_pid := Worker} = sys:get_state(Leader),
        exit(Worker, kill),
        ?assert(wait_quota_recount_idle())
    after
        ok = sys:resume(Last)
    end,
    ?assert(wait_until(fun() -> emqx_bcast_index_owner:pending_count_local() =:= 0 end, 60)).

-doc "A queued correction expires when membership changes even if the leader stays the same.".
t_quota_recount_membership_changed(_Config) ->
    Leader = whereis(index_shard_name(0)),
    Last = whereis(index_shard_name(emqx_bcast_index_owner:shard_count() - 1)),
    ?assert(wait_quota_recount_idle()),
    Nodes = lists:usort(emqx_bcast:core_nodes()),
    meck:new(emqx_bcast, [passthrough, no_link]),
    try
        true = ets:update_element(bcast_quota_ets, global, {2, 42}),
        ok = sys:suspend(Last),
        Leader ! quota_recount,
        ?assert(wait_until_soon(fun() -> shard_status_pending(Last) end, 500)),
        ok = sys:suspend(Leader),
        #{quota_recount_running := true, quota_recount_pid := Worker} = sys:get_state(Leader),
        ?assert(is_pid(Worker)),
        Done = {quota_recount_done, Worker, {correction, -42, Nodes}},
        ok = sys:resume(Last),
        Queued = fun() ->
            {messages, Messages} = process_info(Leader, messages),
            lists:member(Done, Messages)
        end,
        ?assert(wait_until_soon(Queued, 500)),
        meck:expect(emqx_bcast, core_nodes, fun
            () when self() =:= Leader -> ['zzzz@nohost' | Nodes];
            () -> meck:passthrough([])
        end),
        ok = sys:resume(Leader),
        ?assert(wait_quota_recount_idle()),
        ?assertEqual(42, emqx_bcast_index_owner:pending_count_local())
    after
        catch sys:resume(Last),
        catch sys:resume(Leader),
        meck:unload(emqx_bcast)
    end,
    ?assert(wait_until(fun() -> emqx_bcast_index_owner:pending_count_local() =:= 0 end, 60)).

-doc "An ACK after its shard was probed leaves the recount free to correct existing drift.".
t_quota_recount_during_ack(_Config) ->
    PK = <<"PQUOTAACK">>,
    [First, Second] = same_shard_dns(PK, 4, 2),
    {_, MsgGuid} = create_test_msg(<<"recount during ack">>),
    Last = emqx_bcast_index_owner:shard_count() - 1,
    Did = delivery_id_off_shards(PK, [First, Second], [0, Last]),
    {ok, _} = create_tpl_delivery(Did, MsgGuid, PK, [First, Second]),
    ?assert(wait_quota_recount_idle()),
    _ = ets:update_counter(bcast_quota_ets, global, {2, 10}),
    Pid = whereis(index_shard_name(Last)),
    ok = sys:suspend(Pid),
    try
        index_shard_name(0) ! quota_recount,
        ?assert(wait_until_soon(fun() -> shard_status_pending(Pid) end, 500)),
        counted = emqx_bcast_storage:process_ack(PK, First, Did),
        ?assertEqual(11, emqx_bcast_index_owner:pending_count())
    after
        ok = sys:resume(Pid)
    end,
    ?assert(wait_quota_recount_idle()),
    ?assertEqual(1, emqx_bcast_index_owner:pending_count()).

-doc "A targeted rebuild charges a replayed device before a late durable ACK releases it.".
t_quota_targeted_before_ack_commit(_Config) ->
    PK = <<"PQUOTAREPLAY">>,
    [First] = same_shard_dns(PK, 4, 1),
    [Second] = same_shard_dns(PK, 5, 1),
    {_, MsgGuid} = create_test_msg(<<"replay before commit">>),
    Did = delivery_id_off_shards(PK, [First, Second], [0]),
    {ok, _} = create_tpl_delivery(Did, MsgGuid, PK, [First, Second]),
    {_, _, Owner} = delivery_owner(Did),
    Name = index_shard_name(4),
    Old = whereis(Name),
    ok = sys:suspend(Owner),
    try
        counted = emqx_bcast_storage:process_ack(PK, First, Did),
        ?assertEqual(1, emqx_bcast_index_owner:pending_count()),
        exit(Old, kill),
        ?assert(
            wait_until(
                fun() ->
                    is_pid(whereis(Name)) andalso whereis(Name) =/= Old andalso shard_active(4)
                end,
                150
            )
        ),
        ?assertEqual({ok, [Did]}, emqx_bcast_storage:get_device_deliveries({PK, First})),
        ?assertEqual(2, emqx_bcast_index_owner:pending_count())
    after
        ok = sys:resume(Owner)
    end,
    ok = wait_delivery_acked(Did, [First]),
    ?assert(
        wait_until(
            fun() -> emqx_bcast_storage:pending_delivery_count_for({PK, First}) =:= 0 end, 100
        )
    ),
    ?assertEqual(1, emqx_bcast_index_owner:pending_count()).

-doc "A recount corrects drift while preserving admissions made after their shard was probed.".
t_quota_recount_skips_concurrent_admission(_Config) ->
    ?assert(emqx_bcast_index_owner:is_owner()),
    PK = <<"PQRACE">>,
    Did = emqx_bcast_utils:gen_guid(),
    [DN] = same_shard_dns(PK, 0, 1),
    ?assertEqual(0, emqx_bcast_index_owner:shard_of({PK, DN})),
    Before = emqx_bcast_index_owner:pending_count(),
    LastShard = emqx_bcast_index_owner:shard_count() - 1,
    LastName = index_shard_name(LastShard),
    LastPid = whereis(LastName),
    ?assert(is_pid(LastPid)),
    ?assert(wait_quota_recount_idle()),
    _ = ets:update_counter(bcast_quota_ets, global, {2, 10}),
    ok = sys:suspend(LastPid),
    try
        index_shard_name(0) ! quota_recount,
        ?assert(wait_until_soon(fun() -> shard_status_pending(LastPid) end, 500)),
        ?assert(maps:get(quota_recount_running, sys:get_state(index_shard_name(0)))),
        ?assertEqual({error, quota_exceeded}, emqx_bcast_index_owner:reserve_global_local(1, 0)),
        ?assertEqual(ok, emqx_bcast_index_owner:admit(PK, [DN], Did)),
        ?assertEqual(Before + 11, emqx_bcast_index_owner:pending_count()),
        ok = sys:resume(LastPid),
        ?assert(wait_quota_recount_idle()),
        ?assertEqual(Before + 1, emqx_bcast_index_owner:pending_count())
    after
        catch sys:resume(LastPid),
        _ = emqx_bcast_index_owner:release_admit(PK, [DN], Did)
    end,
    ?assert(
        wait_until(
            fun() -> emqx_bcast_index_owner:pending_count() =:= Before end,
            100
        )
    ).

-doc "A Delete Message that already returned success must not be undone by an\n"
"intake entry admitted before it: the entry's delete epoch is older than the\n"
"current one, so promotion drops it instead of re-creating the message.".
t_promote_rejects_entry_from_before_delete(_Config) ->
    PK = <<"PDELREUSE">>,
    [DN] = same_shard_dns(PK, 7, 1),
    Payload = <<"reuse after delete">>,
    Hash = crypto:hash(sha256, Payload),
    {ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    ok = emqx_bcast_storage:create_message(ApiMsgId, MsgGuid, Hash, Payload),
    Now = emqx_bcast_utils:now_sec(),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    %% The entry shape of a request admitted while the message still existed:
    %% it carries the epoch that was current at admission.
    Entry = #{
        payload => Payload,
        hash => Hash,
        api_msg_id => ApiMsgId,
        msg_id => MsgGuid,
        epoch => emqx_bcast:msg_epoch(Hash),
        delivery_id => DeliveryId,
        product_key => PK,
        topic_template => <<"tpl">>,
        devices => [DN],
        created_at => Now,
        expires_at => Now + 3600
    },
    ok = emqx_bcast_storage:delete_message(ApiMsgId),
    ?assertEqual([], mnesia:dirty_read(bcast_message, MsgGuid)),
    ?assertEqual({ok, [deleted]}, emqx_bcast_storage:promote_batch([Entry])),
    %% The delete stands: nothing was re-created.
    ?assertEqual([], mnesia:dirty_read(bcast_message, MsgGuid)),
    ?assertEqual([], mnesia:dirty_read(bcast_message_hash, Hash)),
    ?assertEqual([], mnesia:dirty_read(bcast_message_api_id, ApiMsgId)),
    ?assertEqual([], mnesia:dirty_read(bcast_msg, DeliveryId)),
    ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, DN})).

-doc "A promoter retry must not resurrect a delivery whose rows the TTL reaper\n"
"already reclaimed. `promote_entry_delivery_tx/3` reads a missing meta row as\n"
"'never promoted', but every path that reclaims a delivery removes that row\n"
"too, so a batch that committed once and is then retried (or handed back to the\n"
"intake queue and re-taken after a defer) re-creates the delivery - and the\n"
"message becomes deliverable again after it already expired. Only the\n"
"management delete bumps the content hash's delete epoch, so the epoch guard\n"
"does not cover the reaper.".
t_promoter_retry_does_not_resurrect_reaped_delivery(_Config) ->
    PK = <<"PRETRYREAP">>,
    [DN] = same_shard_dns(PK, 7, 1),
    Now = emqx_bcast_utils:now_sec(),
    Payload = <<"promoted once, then reaped">>,
    Hash = crypto:hash(sha256, Payload),
    {ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    DeliveryId = emqx_bcast_utils:gen_guid(),
    Entry = #{
        payload => Payload,
        hash => Hash,
        api_msg_id => ApiMsgId,
        msg_id => MsgGuid,
        epoch => emqx_bcast:msg_epoch(Hash),
        delivery_id => DeliveryId,
        product_key => PK,
        topic_template => <<"tpl/reaped-retry">>,
        devices => [DN],
        created_at => Now,
        expires_at => Now + 3600
    },
    Gate = atomics:new(1, []),
    atomics:put(Gate, 1, 1),
    meck:new(emqx_bcast_index_owner, [passthrough, no_link]),
    meck:expect(emqx_bcast_index_owner, append_batch, fun(Args, Retry) ->
        case atomics:get(Gate, 1) of
            0 -> meck:passthrough([Args, Retry]);
            _ -> {error, injected_append_failure}
        end
    end),
    try
        ok = emqx_bcast_index_owner:admit(PK, [DN], DeliveryId),
        {ok, _Seq} = emqx_bcast_intake:enqueue(Entry),
        %% The append is what keeps failing, so the promotion commits and the
        %% promoter holds on to this very entry to retry the same batch.
        ?assert(
            wait_until(fun() -> mnesia:dirty_read(bcast_msg, DeliveryId) =/= [] end, 400)
        ),
        %% The delivery passes its expiry and the reaper reclaims its rows. No
        %% Delete Message is involved, so no delete epoch is bumped.
        [Row] = mnesia:dirty_read(bcast_msg, DeliveryId),
        ok = mnesia:dirty_write(Row#bcast_msg{expires_at = 0}),
        ok = emqx_bcast_storage:cleanup_expired(),
        ?assertEqual([], mnesia:dirty_read(bcast_msg, DeliveryId)),
        ?assertEqual([], mnesia:dirty_read(bcast_msg_meta, DeliveryId)),
        %% Let the retry - or the deferred batch once the intake hands it back -
        %% run to completion.
        atomics:put(Gate, 1, 0),
        ?assert(
            wait_until(
                fun() ->
                    emqx_bcast_intake:admission_depth() =:= 0 andalso
                        emqx_bcast_intake:deferred_depth() =:= 0
                end,
                600
            )
        ),
        timer:sleep(300),
        %% The reaped delivery stays reaped: no rows come back and nothing is
        %% indexed, so the expired message cannot be delivered again.
        ?assertEqual([], mnesia:dirty_read(bcast_msg, DeliveryId)),
        ?assertEqual([], mnesia:dirty_read(bcast_msg_meta, DeliveryId)),
        ?assertEqual([], indexed_deliveries(PK, DN)),
        ?assertEqual(0, emqx_bcast_index_owner:pending_count())
    after
        meck:unload(emqx_bcast_index_owner)
    end,
    ok.

-doc "A hash group that mixes an entry admitted before a Delete Message with a\n"
"legitimate new request for the same content must decide per entry: drop the\n"
"stale one and promote the new one, in either grouping order.".
t_promote_mixed_group_decides_per_entry(_Config) ->
    PK = <<"PMIXED">>,
    [DN] = same_shard_dns(PK, 7, 1),
    Now = emqx_bcast_utils:now_sec(),
    Promote = fun(Idx, Reverse) ->
        Payload = <<"mixed group ", (integer_to_binary(Idx))/binary>>,
        Hash = crypto:hash(sha256, Payload),
        {ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
        ok = emqx_bcast_storage:create_message(ApiMsgId, MsgGuid, Hash, Payload),
        MakeEntry = fun() ->
            #{
                payload => Payload,
                hash => Hash,
                api_msg_id => ApiMsgId,
                msg_id => MsgGuid,
                epoch => emqx_bcast:msg_epoch(Hash),
                delivery_id => emqx_bcast_utils:gen_guid(),
                product_key => PK,
                topic_template => <<"tpl">>,
                devices => [DN],
                created_at => Now,
                expires_at => Now + 3600
            }
        end,
        %% Admitted before the delete ...
        Stale = MakeEntry(),
        ok = emqx_bcast_storage:delete_message(ApiMsgId),
        ?assertEqual([], mnesia:dirty_read(bcast_message, MsgGuid)),
        %% ... and a legitimate new request for the same content after it.
        Fresh = MakeEntry(),
        StaleId = maps:get(delivery_id, Stale),
        FreshId = maps:get(delivery_id, Fresh),
        Entries =
            case Reverse of
                true -> [Fresh, Stale];
                false -> [Stale, Fresh]
            end,
        {ok, Results} = emqx_bcast_storage:promote_batch(Entries),
        ByDid = maps:from_list(
            lists:zip([maps:get(delivery_id, E) || E <- Entries], Results)
        ),
        ?assertEqual(deleted, maps:get(StaleId, ByDid)),
        ?assertEqual(ok, maps:get(FreshId, ByDid)),
        %% The new request created the message and its delivery row; the stale
        %% entry did neither, so the delete was not undone.
        ?assertNotEqual([], mnesia:dirty_read(bcast_message, MsgGuid)),
        ?assertEqual([], mnesia:dirty_read(bcast_msg, StaleId)),
        ?assertNotEqual([], mnesia:dirty_read(bcast_msg, FreshId))
    end,
    Promote(1, false),
    Promote(2, true).

-doc "When the message row is gone but no delete epoch was bumped (a TTL\n"
"reclaim), only an entry that may create the message is promoted: an\n"
"explicit MessageId entry is dropped even though a sibling inline entry\n"
"re-creates the message in the same group.".
t_promote_missing_message_only_creates_for_inline(_Config) ->
    PK = <<"PCANCREATE">>,
    [DN] = same_shard_dns(PK, 7, 1),
    Payload = <<"can create">>,
    Hash = crypto:hash(sha256, Payload),
    {ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    ok = emqx_bcast_storage:create_message(ApiMsgId, MsgGuid, Hash, Payload),
    Now = emqx_bcast_utils:now_sec(),
    MakeEntry = fun(CanCreate) ->
        #{
            payload => Payload,
            hash => Hash,
            api_msg_id => ApiMsgId,
            msg_id => MsgGuid,
            epoch => emqx_bcast:msg_epoch(Hash),
            can_create => CanCreate,
            delivery_id => emqx_bcast_utils:gen_guid(),
            product_key => PK,
            topic_template => <<"tpl">>,
            devices => [DN],
            created_at => Now,
            expires_at => Now + 3600
        }
    end,
    Inline = MakeEntry(true),
    Reuse = MakeEntry(false),
    InlineId = maps:get(delivery_id, Inline),
    ReuseId = maps:get(delivery_id, Reuse),
    %% Simulate a TTL reclaim: the message rows are gone and no delete epoch
    %% was bumped, so both entries still carry the current epoch.
    ok = mnesia:dirty_delete({bcast_message, MsgGuid}),
    ok = mnesia:dirty_delete({bcast_message_hash, Hash}),
    ok = mnesia:dirty_delete({bcast_message_api_id, ApiMsgId}),
    {ok, Results} = emqx_bcast_storage:promote_batch([Reuse, Inline]),
    ByDid = maps:from_list(lists:zip([ReuseId, InlineId], Results)),
    ?assertEqual(deleted, maps:get(ReuseId, ByDid)),
    ?assertEqual(ok, maps:get(InlineId, ByDid)),
    %% The inline entry re-created the message; the explicit MessageId entry
    %% was not written back alongside it.
    ?assertNotEqual([], mnesia:dirty_read(bcast_message, MsgGuid)),
    ?assertEqual([], mnesia:dirty_read(bcast_msg, ReuseId)),
    ?assertNotEqual([], mnesia:dirty_read(bcast_msg, InlineId)).

-doc "A reset that fails on a node during the reset phase is reported as a\n"
"partial reset, not as a success: the nodes reset before it are already\n"
"zeroed.".
t_metrics_reset_reports_partial_failure(_Config) ->
    meck:new(emqx_bcast_index_owner, [passthrough, no_link]),
    meck:new(prometheus_registry, [passthrough, no_link]),
    try
        %% Phase one passes on every node; phase two fails on this one.
        meck:expect(emqx_bcast_index_owner, gauge_sample, fun() -> {0, 0} end),
        meck:expect(prometheus_registry, clear, fun(_) -> error(injected_reset_failure) end),
        ?assertMatch(
            {error, {partial_reset, [{_, {error, _}}]}},
            emqx_bcast_metrics:reset_cluster()
        ),
        %% The API reports the partial reset instead of a success that omits
        %% the failed node.
        {ok, Status, _Headers, Body} = emqx_bcast_api:handle_local(
            post, [<<"metrics">>, <<"reset">>], #{}
        ),
        ?assertEqual(500, Status),
        ?assertEqual(false, maps:get(<<"Success">>, Body)),
        ?assertEqual(<<"PartialReset">>, maps:get(<<"Code">>, Body)),
        ?assertEqual([], maps:get(<<"ResetNodes">>, Body)),
        ?assertMatch([#{<<"Node">> := _, <<"Reason">> := _}], maps:get(<<"FailedNodes">>, Body))
    after
        meck:unload(prometheus_registry),
        meck:unload(emqx_bcast_index_owner)
    end.

-doc "A cluster-wide metrics reset has to finish inside the plugin framework's\n"
"own budget too: the endpoint kills the callback after\n"
"plugins.api_endpoint.timeout (5s by default) and answers 503, and a reset that\n"
"went on to touch half the cluster while the caller was told nothing is worse\n"
"than refusing. Two phases over N nodes used to cost N x 15s.".
t_metrics_reset_fits_the_endpoint_budget(_Config) ->
    meck:new(emqx, [passthrough, no_link]),
    meck:new(emqx_rpc, [passthrough, no_link]),
    try
        meck:expect(emqx, running_nodes, fun() -> [node(), 'stalled@nohost'] end),
        %% A node that never answers, but honours the timeout it was given.
        meck:expect(
            emqx_rpc,
            call,
            fun(Mod, Node, M, F, A, Timeout) ->
                case Node of
                    'stalled@nohost' ->
                        timer:sleep(Timeout + 50),
                        {badrpc, timeout};
                    _ ->
                        meck:passthrough([Mod, Node, M, F, A, Timeout])
                end
            end
        ),
        T0 = mono_us(),
        Result = emqx_bcast_metrics:reset_cluster(),
        ElapsedMs = (mono_us() - T0) div 1000,
        ct:pal("BCAST_RESET_MS ~p", [ElapsedMs]),
        %% The stalled node fails the check phase, so nothing is reset - and
        %% that verdict arrives inside the budget.
        ?assertMatch({error, {pending_deliveries, _}}, Result),
        ?assert(ElapsedMs < emqx_bcast_utils:api_budget_ms())
    after
        meck:unload(emqx_rpc),
        meck:unload(emqx)
    end.

-doc "The cascade delete of a message shared by many deliveries runs in\n"
"bounded chunks with the message rows removed last, so no single transaction\n"
"covers an unbounded number of deliveries.".
t_delete_message_cascade_is_chunked(_Config) ->
    PK = <<"PCHUNK">>,
    DNS = same_shard_dns(PK, 7, 3),
    Payload = <<"chunked cascade">>,
    Hash = crypto:hash(sha256, Payload),
    {ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    ok = emqx_bcast_storage:create_message(ApiMsgId, MsgGuid, Hash, Payload),
    DeliveryIds = [
        begin
            Did = emqx_bcast_utils:gen_guid(),
            {ok, _} = emqx_bcast_storage:create_delivery(Did, MsgGuid, PK, <<"tpl">>, [DN], 1),
            Did
        end
     || DN <- DNS
    ],
    %% Force one delivery per chunk so the multi-chunk path is exercised.
    application:set_env(emqx_bcast, mgmt_delete_chunk, 1),
    try
        ok = emqx_bcast_storage:delete_message(ApiMsgId)
    after
        application:unset_env(emqx_bcast, mgmt_delete_chunk)
    end,
    lists:foreach(
        fun(Did) -> ?assertEqual([], mnesia:dirty_read(bcast_msg, Did)) end,
        DeliveryIds
    ),
    ?assertEqual([], mnesia:dirty_read(bcast_message, MsgGuid)),
    ?assertEqual([], mnesia:dirty_read(bcast_message_hash, Hash)),
    ?assertEqual([], mnesia:dirty_read(bcast_message_api_id, ApiMsgId)),
    lists:foreach(
        fun(DN) -> ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, DN})) end,
        DNS
    ).

-doc "A failure in the middle of the chunked cascade delete leaves every\n"
"already-deleted chunk reconciled - rows, index entries and the canceled\n"
"counter - so a retry only has to finish the chunks whose rows are still\n"
"there.".
t_delete_message_chunk_failure_is_resumable(_Config) ->
    PK = <<"PCHUNKFAIL">>,
    DNS = same_shard_dns(PK, 7, 3),
    Payload = <<"chunk failure">>,
    Hash = crypto:hash(sha256, Payload),
    {ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    ok = emqx_bcast_storage:create_message(ApiMsgId, MsgGuid, Hash, Payload),
    DeliveryIds = [
        begin
            Did = emqx_bcast_utils:gen_guid(),
            {ok, _} = emqx_bcast_storage:create_delivery(Did, MsgGuid, PK, <<"tpl">>, [DN], 1),
            Did
        end
     || DN <- DNS
    ],
    CanceledBefore = metric(<<"batch_pub_qos1_canceled">>),
    %% One delivery per chunk, so the second chunk is the one that fails.
    application:set_env(emqx_bcast, mgmt_delete_chunk, 1),
    try
        Cnt = atomics:new(1, []),
        meck:new(mnesia, [passthrough, no_link]),
        try
            %% The chunk deletes run in shard 0, so only transactions issued
            %% from an index shard process are counted.
            %% Fail BOTH attempts of the second chunk, so the chunk stays
            %% unreconciled instead of being absorbed by the retry.
            meck:expect(mnesia, transaction, fun(Fun, Retries) ->
                case
                    in_index_shard() andalso
                        lists:member(atomics:add_get(Cnt, 1, 1), [2, 3])
                of
                    true -> {aborted, injected};
                    false -> meck:passthrough([Fun, Retries])
                end
            end),
            ?assertMatch({error, _}, emqx_bcast_storage:delete_message(ApiMsgId))
        after
            meck:unload(mnesia)
        end,
        %% Exactly one chunk landed: its row is gone and its index entry was
        %% removed and counted, while the other rows and the message rows are
        %% still there so the delete can be retried.
        Applied = [Did || Did <- DeliveryIds, mnesia:dirty_read(bcast_msg, Did) =:= []],
        ?assertEqual(1, length(Applied)),
        ?assertEqual(CanceledBefore + 1, metric(<<"batch_pub_qos1_canceled">>)),
        ?assertEqual(
            2, length([Did || Did <- DeliveryIds, mnesia:dirty_read(bcast_msg, Did) =/= []])
        ),
        ?assertNotEqual([], mnesia:dirty_read(bcast_message, MsgGuid)),
        %% The retry finishes the remaining chunks.
        ok = emqx_bcast_storage:delete_message(ApiMsgId),
        lists:foreach(
            fun(Did) -> ?assertEqual([], mnesia:dirty_read(bcast_msg, Did)) end,
            DeliveryIds
        ),
        ?assertEqual([], mnesia:dirty_read(bcast_message, MsgGuid)),
        ?assertEqual([], mnesia:dirty_read(bcast_message_api_id, ApiMsgId)),
        ?assertEqual(CanceledBefore + 3, metric(<<"batch_pub_qos1_canceled">>)),
        lists:foreach(
            fun(DN) ->
                ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, DN}))
            end,
            DNS
        )
    after
        application:unset_env(emqx_bcast, mgmt_delete_chunk)
    end.

-doc "A transient failure of one chunk's row delete is absorbed by the single\n"
"idempotent retry, so a delete whose reply was lost (or that hit a conflict)\n"
"still completes.".
t_delete_message_chunk_retry_absorbs_transient_abort(_Config) ->
    PK = <<"PCHUNKRETRY">>,
    DNS = same_shard_dns(PK, 7, 3),
    Payload = <<"chunk retry">>,
    Hash = crypto:hash(sha256, Payload),
    {ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    ok = emqx_bcast_storage:create_message(ApiMsgId, MsgGuid, Hash, Payload),
    DeliveryIds = [
        begin
            Did = emqx_bcast_utils:gen_guid(),
            {ok, _} = emqx_bcast_storage:create_delivery(Did, MsgGuid, PK, <<"tpl">>, [DN], 1),
            Did
        end
     || DN <- DNS
    ],
    CanceledBefore = metric(<<"batch_pub_qos1_canceled">>),
    application:set_env(emqx_bcast, mgmt_delete_chunk, 1),
    try
        Cnt = atomics:new(1, []),
        meck:new(mnesia, [passthrough, no_link]),
        try
            %% Fail only the FIRST attempt of the second chunk.
            meck:expect(mnesia, transaction, fun(Fun, Retries) ->
                case in_index_shard() andalso atomics:add_get(Cnt, 1, 1) =:= 2 of
                    true -> {aborted, injected};
                    false -> meck:passthrough([Fun, Retries])
                end
            end),
            ?assertEqual(ok, emqx_bcast_storage:delete_message(ApiMsgId))
        after
            meck:unload(mnesia)
        end,
        lists:foreach(
            fun(Did) -> ?assertEqual([], mnesia:dirty_read(bcast_msg, Did)) end,
            DeliveryIds
        ),
        ?assertEqual([], mnesia:dirty_read(bcast_message, MsgGuid)),
        ?assertEqual(CanceledBefore + 3, metric(<<"batch_pub_qos1_canceled">>)),
        lists:foreach(
            fun(DN) ->
                ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, DN}))
            end,
            DNS
        )
    after
        application:unset_env(emqx_bcast, mgmt_delete_chunk)
    end.

-doc "Unindexed batches count towards the global limit only.".
t_quota_unindexed_batches(_Config) ->
    PK = <<"PADMITSAME">>,
    DNs = same_shard_dns(PK, 7, 2),
    Dids = [emqx_bcast_utils:gen_guid() || _ <- lists:seq(1, 11)],
    ok = set_device_limit(10),
    try
        [ok = emqx_bcast_index_owner:admit(PK, DNs, Did) || Did <- Dids],
        ?assertEqual(ok, emqx_bcast_index_owner:check_quota(PK, DNs)),
        ?assertEqual(22, emqx_bcast_index_owner:pending_count()),
        [ok = emqx_bcast_index_owner:release_admit(PK, DNs, Did) || Did <- Dids],
        ?assertEqual(0, emqx_bcast_index_owner:pending_count())
    after
        init_test_config()
    end.

-doc "BatchPub accepts and rejects requests without waiting for the device shard.".
t_quota_suspended_device_shard(_Config) ->
    PK = <<"PADMITBUDGET">>,
    [Full, Free] = same_shard_dns(PK, 5, 2),
    {ApiMsgId, MsgGuid} = create_test_msg(<<"suspended device shard">>),
    Shard = index_shard_name(5),
    ok = set_device_limit(10),
    try
        seed_device_quota(MsgGuid, PK, Full, 10),
        ok = sys:suspend(Shard),
        Start = mono_ms(),
        {ok, 429, _, #{<<"Devices">> := [Full]}} = reuse_batch_pub_api(ApiMsgId, PK, [Free, Full]),
        ?assertEqual(10, emqx_bcast_index_owner:pending_count_local()),
        {ok, 200, _, _} = reuse_batch_pub_api(ApiMsgId, PK, [Free]),
        ?assertEqual(
            {error, {quota_exceeded, [Full]}}, emqx_bcast_index_owner:check_quota(PK, [Full])
        ),
        ?assert(mono_ms() - Start < 1000),
        ?assertEqual(11, emqx_bcast_index_owner:pending_count_local())
    after
        catch sys:resume(Shard),
        init_test_config()
    end.

-doc "An index shard that cannot be reached in a delete round must not discard\n"
"what the reachable shard removed in the same round: the entries removed before\n"
"the failure are counted, while the unreachable shard is left unresolved.".
t_delete_message_cross_shard_retry_counts_each_round(_Config) ->
    PK = <<"PCHUNKXSHARD">>,
    [DN7] = same_shard_dns(PK, 7, 1),
    [DN8] = same_shard_dns(PK, 8, 1),
    Payload = <<"cross shard retry">>,
    Hash = crypto:hash(sha256, Payload),
    {ApiMsgId, MsgGuid} = emqx_bcast_id:generate_message_id(),
    ok = emqx_bcast_storage:create_message(ApiMsgId, MsgGuid, Hash, Payload),
    %% One delivery, two devices on two different index shards: the chunk's
    %% index removal fans out to both shards in the same round.
    Did = emqx_bcast_utils:gen_guid(),
    {ok, _} = emqx_bcast_storage:create_delivery(Did, MsgGuid, PK, <<"tpl">>, [DN7, DN8], 1),
    ?assertEqual(7, emqx_bcast_index_owner:shard_of({PK, DN7})),
    ?assertEqual(8, emqx_bcast_index_owner:shard_of({PK, DN8})),
    CanceledBefore = metric(<<"batch_pub_qos1_canceled">>),
    application:set_env(emqx_bcast, mgmt_delete_chunk, 10),
    Suspended = list_to_atom("emqx_bcast_index_owner_7"),
    try
        %% Shard 7 never answers, so every round of its leg fails while shard 8
        %% removes its entry in the first round.
        ok = sys:suspend(Suspended),
        ?assertEqual(ok, emqx_bcast_storage:delete_message(ApiMsgId)),
        %% Shard 8's removal is counted even though the same round failed on
        %% shard 7. Shard 7 remains unresolved at assertion time: the suspended
        %% call is still queued and may run on resume, so its entry is not
        %% asserted either way here.
        ?assertEqual(CanceledBefore + 1, metric(<<"batch_pub_qos1_canceled">>)),
        ?assertEqual([], mnesia:dirty_read(bcast_msg, Did)),
        ?assertEqual([], mnesia:dirty_read(bcast_message, MsgGuid)),
        ?assertEqual({ok, []}, emqx_bcast_storage:get_device_deliveries({PK, DN8}))
    after
        ok = sys:resume(Suspended),
        application:unset_env(emqx_bcast, mgmt_delete_chunk)
    end.

-doc "The public async claim release must reach the index shard in the shape its\n"
"handle_cast/2 expects. A nested {claim, {PK, DN, Did}} crashed the shard with\n"
"function_clause, so shard survival and a real release are both asserted.".
t_release_claims_async_releases_and_keeps_shard_alive(_Config) ->
    PK = <<"PRELASYNC">>,
    DN = <<"DRELASYNC">>,
    Tag = 424242,
    _ = create_tagged_claim(PK, DN, Tag),
    {ok, [{Did, _}]} = emqx_bcast_storage:get_device_delivery_entries({PK, DN}),
    %% Capture the shard identity BEFORE the release. Reading it afterwards
    %% would hide a crash-and-restart: the supervisor replaces the pid, and a
    %% rebuild can also put the entry back to `stored` on its own.
    PrePid = index_shard_pid(PK, DN),
    ?assertEqual(ok, emqx_bcast_index_owner:release_claims_async([{PK, DN, Did}])),
    assert_same_index_shard(PK, DN, PrePid),
    ?assertEqual(
        true,
        wait_until(
            fun() ->
                case emqx_bcast_storage:get_device_delivery_entries({PK, DN}) of
                    {ok, [{_, stored}]} -> true;
                    _ -> false
                end
            end,
            100
        )
    ),
    cleanup_row(PK, DN).

-doc "The public async tag release must reach the index shard in the shape its\n"
"handle_cast/2 expects, releasing the tagged claim instead of crashing.".
t_release_client_claims_async_releases_and_keeps_shard_alive(_Config) ->
    PK = <<"PRELASYNCTAG">>,
    DN = <<"DRELASYNCTAG">>,
    Tag = 434343,
    _ = create_tagged_claim(PK, DN, Tag),
    PrePid = index_shard_pid(PK, DN),
    ?assertEqual(ok, emqx_bcast_index_owner:release_client_claims_async([{PK, DN, Tag}])),
    assert_same_index_shard(PK, DN, PrePid),
    ?assertEqual(
        true,
        wait_until(
            fun() ->
                case emqx_bcast_storage:get_device_delivery_entries({PK, DN}) of
                    {ok, [{_, stored}]} -> true;
                    _ -> false
                end
            end,
            100
        )
    ),
    cleanup_row(PK, DN).

index_shard_pid(PK, DN) ->
    Shard = emqx_bcast_index_owner:shard_of({PK, DN}),
    Pid = whereis(index_shard_name(Shard)),
    ?assert(is_pid(Pid)),
    Pid.

%% Both public releases are asynchronous casts, so the shard is polled: the
%% sys:get_state/1 barrier makes it process the cast first, and a different
%% pid afterwards means it crashed and was restarted by the supervisor.
assert_same_index_shard(PK, DN, PrePid) ->
    Shard = emqx_bcast_index_owner:shard_of({PK, DN}),
    Name = index_shard_name(Shard),
    _ = sys:get_state(Name),
    ?assertEqual(PrePid, whereis(Name)).

index_shard_name(Shard) ->
    list_to_atom("emqx_bcast_index_owner_" ++ integer_to_list(Shard)).

%%--------------------------------------------------------------------
%% Review follow-ups: storage-table list, QoS0 self-ack holder check,
%% expiry delete re-check, role probe retry.
%%--------------------------------------------------------------------

-doc "Every storage table must be in the list that repairs a core's local\n"
"copy. A core that starts (or restarts its plugin) after the table already\n"
"exists in the cluster schema gets no copy from `mria:create_table` -\n"
"`already_exists` - and the repair pass is what gives it one; the management\n"
"message list reads the order index from that local copy.".
t_storage_tables_cover_the_copy_repair_list(_Config) ->
    Tables = emqx_bcast:storage_tables(),
    ?assert(lists:member(bcast_message_order, Tables)),
    ?assert(lists:member(bcast_msg, Tables)),
    [
        ?assert(lists:member(node(), mnesia:table_info(Tab, ram_copies)))
     || Tab <- Tables
    ],
    %% The management list pages through the local order table.
    ?assertNotEqual(undefined, ets:info(bcast_message_order)).

-doc "Losing the channel before an auto-ACK leaves the delivery available at attempt one.".
t_qos0_auto_ack_skips_a_stale_channel(_Config) ->
    PK = <<"P1">>,
    DN = <<"stale_auto_ack">>,
    Topics = [{<<"tpl">>, 0}],
    Shard = emqx_bcast_pull_shard:shard_of(PK, DN),
    #bcast_msg{delivery_id = Did} = expiry_fixture(DN, emqx_bcast_utils:now_sec() + 60),
    {ok, [#{sub_qos := 0} = Claim]} = expiry_claim(DN, Topics, 123),
    %% The plugin still knows the pid but EMQX no longer owns a channel for it.
    _ = emqx_bcast:register_device(PK, DN, self()),
    try
        commit_test_claim(PK, DN, Shard, Claim),
        wait_stored(PK, DN, Did),
        ?assertMatch({ok, [#{delivery_id := Did, attempt := 1}]}, expiry_claim(DN, Topics, 124)),
        receive
            #deliver{} -> ct:fail(sent_to_stale_channel)
        after 0 -> ok
        end
    after
        cleanup_row(PK, DN),
        _ = emqx_bcast:unregister_device(PK, DN, self())
    end.

-doc "The expiry scan is a snapshot: a create or re-send that extended the\n"
"same message between the scan and the delete must not be deleted with it,\n"
"or the delivery of the refreshed message is left without a payload. A row\n"
"that is still the scanned expired row is deleted with all of its derived\n"
"rows.".
t_cleanup_expired_message_keeps_a_refreshed_row(_Config) ->
    Payload = <<"expired then refreshed">>,
    Hash = crypto:hash(sha256, Payload),
    {ApiMsgId, MsgId} = emqx_bcast_id:generate_message_id(),
    ok = emqx_bcast_storage:create_message(ApiMsgId, MsgId, Hash, Payload),
    [Row] = mnesia:dirty_read(bcast_message, MsgId),
    CreatedAt = Row#bcast_message.created_at,
    Now = emqx_bcast_utils:now_sec(),
    %% What a scan that ran just before the refresh collected: expiry 0.
    Scanned = {MsgId, Hash, ApiMsgId, 0, CreatedAt},
    %% A concurrent create/re-send refreshed the row (its new TTL) in between.
    ok = mnesia:dirty_write(Row#bcast_message{expires_at = Now + 3600}),
    ?assertEqual({[], 1}, emqx_bcast_index_owner:delete_expired_messages([Scanned], Now)),
    ?assertNotEqual([], mnesia:dirty_read(bcast_message, MsgId)),
    ?assertNotEqual([], mnesia:dirty_read(bcast_message_hash, Hash)),
    ?assertNotEqual([], mnesia:dirty_read(bcast_message_api_id, ApiMsgId)),
    %% A row that is still exactly the scanned expired row is deleted whole.
    ok = mnesia:dirty_write(Row#bcast_message{expires_at = 0}),
    ?assertEqual({[Scanned], 0}, emqx_bcast_index_owner:delete_expired_messages([Scanned], Now)),
    ?assertEqual([], mnesia:dirty_read(bcast_message, MsgId)),
    ?assertEqual([], mnesia:dirty_read(bcast_message_hash, Hash)),
    ?assertEqual([], mnesia:dirty_read(bcast_message_api_id, ApiMsgId)),
    ?assertEqual([], mnesia:dirty_read(bcast_message_order, {CreatedAt, MsgId})).

-doc "The role lookup can miss while mria is still publishing it. The startup\n"
"probe (`init_role/0`) retries before it commits to the non-core layout, and\n"
"a role that never resolves still falls back to replicant - the safe side.\n"
"Per-request `is_core/0` keeps the immediate fallback (it does not sleep).".
t_role_probe_retries_before_giving_up(_Config) ->
    ok = meck:new(mria_config, [passthrough, no_link]),
    try
        Calls = counters:new(1, [atomics]),
        ok = meck:expect(mria_config, whoami, fun() ->
            _ = counters:add(Calls, 1, 1),
            case counters:get(Calls, 1) of
                1 -> error(mria_not_ready);
                _ -> core
            end
        end),
        ?assert(emqx_bcast:init_role()),
        %% A permanent miss still answers replicant, so the node does not
        %% create tables or serve writes it cannot serve.
        ok = meck:expect(mria_config, whoami, fun() -> error(mria_not_ready) end),
        ?assertNot(emqx_bcast:init_role())
    after
        meck:unload(mria_config)
    end.
