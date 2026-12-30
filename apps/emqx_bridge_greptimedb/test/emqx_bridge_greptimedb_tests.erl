%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_bridge_greptimedb_tests).

-include_lib("eunit/include/eunit.hrl").

native_transport_error_is_recoverable_test() ->
    Details = native_transport_error(),
    ?assertEqual(
        {error, {recoverable_error, {greptimedb_error, Details}}},
        emqx_bridge_greptimedb_rs_impl:normalize_insert_result(
            {error, {greptimedb_error, Details}}
        )
    ).

native_transport_error_with_unknown_outcome_is_recoverable_test() ->
    Details = (native_transport_error())#{
        stage => insert,
        write_outcome => unknown
    },
    ?assertEqual(
        {error, {recoverable_error, {greptimedb_error, Details}}},
        emqx_bridge_greptimedb_rs_impl:normalize_insert_result(
            {error, {greptimedb_error, Details}}
        )
    ).

cancelled_not_sent_error_is_recoverable_test() ->
    Details = (native_transport_error())#{
        kind => cancelled,
        code => cancelled,
        stage => metadata,
        write_outcome => not_sent
    },
    ?assertEqual(
        {error, {recoverable_error, {greptimedb_error, Details}}},
        emqx_bridge_greptimedb_rs_impl:normalize_insert_result(
            {error, {greptimedb_error, Details}}
        )
    ).

cancelled_unknown_outcome_is_unrecoverable_test() ->
    Details = (native_transport_error())#{
        kind => cancelled,
        code => cancelled,
        stage => stream_write,
        write_outcome => unknown
    },
    ?assertEqual(
        {error, {unrecoverable_error, {greptimedb_error, Details}}},
        emqx_bridge_greptimedb_rs_impl:normalize_insert_result(
            {error, {greptimedb_error, Details}}
        )
    ).

native_permanent_error_is_unrecoverable_test() ->
    Details = #{
        domain => greptimedb,
        kind => invalid_argument,
        source => schema_mismatch,
        code => none,
        stage => insert,
        write_outcome => not_sent,
        retry_hint => true,
        message => <<"schema mismatch">>
    },
    ?assertEqual(
        {error, {unrecoverable_error, {greptimedb_error, Details}}},
        emqx_bridge_greptimedb_rs_impl:normalize_insert_result(
            {error, {greptimedb_error, Details}}
        )
    ).

pool_and_timeout_errors_are_recoverable_test() ->
    lists:foreach(
        fun(Reason) ->
            ?assertEqual(
                {error, {recoverable_error, Reason}},
                emqx_bridge_greptimedb_rs_impl:normalize_insert_result({error, Reason})
            )
        end,
        [ecpool_empty, not_connected, disconnected, timeout]
    ).

connection_lifecycle_errors_are_recoverable_test() ->
    lists:foreach(
        fun(Reason) ->
            ?assertEqual(
                {error, {recoverable_error, Reason}},
                emqx_bridge_greptimedb_rs_impl:normalize_insert_result({error, Reason})
            )
        end,
        [closed, cancelled]
    ).

already_classified_error_is_not_rewrapped_test() ->
    Recoverable = {error, {recoverable_error, disconnected}},
    Unrecoverable = {error, {unrecoverable_error, bad_schema}},
    ?assertEqual(
        Recoverable,
        emqx_bridge_greptimedb_rs_impl:normalize_insert_result(Recoverable)
    ),
    ?assertEqual(
        Unrecoverable,
        emqx_bridge_greptimedb_rs_impl:normalize_insert_result(Unrecoverable)
    ).

multiline_results_are_aggregated_per_original_message_test() ->
    ?assertEqual(
        [{ok, 2}],
        emqx_bridge_greptimedb_rs_impl:aggregate_message_results(
            1,
            [{1, 1, {ok, 1}}, {1, 1, {ok, 1}}],
            []
        )
    ).

native_insert_transport_error_is_recoverable_test() ->
    Details = native_transport_error(),
    Insert = fun(_Client, <<"mqtt">>, _Points, ms) ->
        {error, {greptimedb_error, Details}}
    end,
    with_rs_insert_mock(Insert, fun() ->
        ?assertEqual(
            {error, {recoverable_error, {greptimedb_error, Details}}},
            emqx_bridge_greptimedb_rs_impl:on_query(
                connector,
                {channel, native_data(1)},
                native_rs_state(native_write_syntax())
            )
        )
    end).

sync_batch_keeps_success_and_recoverable_error_test() ->
    WriteSyntax = native_table_write_syntax(),
    State = native_rs_state(WriteSyntax),
    Batch = [
        {channel, native_table_data(<<"first">>)},
        {channel, native_table_data(<<"second">>)}
    ],
    Insert = fun
        (_Client, <<"first">>, _Points, ms) -> {ok, 1};
        (_Client, <<"second">>, _Points, ms) -> {error, ecpool_empty}
    end,
    with_rs_insert_mock(Insert, fun() ->
        [First, Second] = emqx_bridge_greptimedb_rs_impl:on_batch_query(
            connector,
            Batch,
            State
        ),
        ?assertEqual({ok, 1}, First),
        ?assertEqual({error, {recoverable_error, ecpool_empty}}, Second)
    end).

sync_batch_isolates_connection_exit_test() ->
    State = native_rs_state(native_table_write_syntax()),
    Invalid = (native_table_data(<<"bad">>))#{timestamp => <<"invalid">>},
    Batch = [
        {channel, native_table_data(<<"a">>)},
        {channel, Invalid},
        {channel, native_table_data(<<"b">>)}
    ],
    Calls = counters:new(1, []),
    Self = self(),
    Insert = fun(_Client, Table, _Points, ms) ->
        counters:add(Calls, 1, 1),
        case counters:get(Calls, 1) of
            1 ->
                Self ! {written, Table},
                {ok, 1};
            2 ->
                exit({noproc, {gen_server, call, [self(), sync, infinity]}})
        end
    end,
    with_rs_insert_mock(Insert, fun() ->
        Results = emqx_bridge_greptimedb_rs_impl:on_batch_query(connector, Batch, State),
        Retry = {error, {recoverable_error, {disconnected, noproc}}},
        Failed = {error, {unrecoverable_error, points_trans_failed}},
        receive
            {written, <<"a">>} -> ?assertEqual([{ok, 1}, Failed, Retry], Results);
            {written, <<"b">>} -> ?assertEqual([Retry, Failed, {ok, 1}], Results)
        after 1_000 ->
            error(missing_write)
        end
    end).

sync_batch_stops_after_recoverable_failure_test() ->
    WriteSyntax = native_table_write_syntax(),
    State = native_rs_state(WriteSyntax),
    Batch = [
        {channel, native_table_data(<<"first">>)},
        {channel, native_table_data(<<"second">>)}
    ],
    CallsRef = make_ref(),
    Insert = fun(_Client, _Table, _Points, ms) ->
        Calls = next_call(CallsRef),
        case Calls of
            1 -> {error, disconnected};
            2 -> {ok, 1}
        end
    end,
    with_rs_insert_mock(Insert, fun() ->
        Expected = {error, {recoverable_error, disconnected}},
        ?assertEqual(
            [Expected, Expected],
            emqx_bridge_greptimedb_rs_impl:on_batch_query(
                connector,
                Batch,
                State
            )
        ),
        ?assertEqual(1, get(CallsRef))
    end),
    erase(CallsRef).

async_submission_error_replies_and_returns_ok_test() ->
    Self = self(),
    FinalReply = {
        fun(Result) -> Self ! {async_submission_result, Result} end,
        []
    },
    InsertAsync = fun(_Client, <<"mqtt">>, _Points, ms, _Callback) ->
        {error, ecpool_empty}
    end,
    with_rs_insert_async_mock(InsertAsync, fun() ->
        ?assertEqual(
            ok,
            emqx_bridge_greptimedb_rs_impl:on_query_async(
                connector,
                {channel, native_data(1)},
                FinalReply,
                native_rs_state(native_write_syntax())
            )
        ),
        receive
            {async_submission_result, Result} ->
                ?assertEqual({error, {recoverable_error, ecpool_empty}}, Result)
        after 1_000 ->
            error(async_submission_result_timeout)
        end
    end).

async_batch_isolates_pool_worker_exit_test() ->
    State = native_rs_state(native_table_write_syntax()),
    Invalid = (native_table_data(<<"bad">>))#{timestamp => <<"invalid">>},
    Batch = [{channel, Invalid}, {channel, native_table_data(<<"valid">>)}],
    Self = self(),
    Reply = {fun(Results) -> Self ! {pool_exit, Results} end, []},
    InsertAsync = fun(_Client, _Table, _Points, ms, _Callback) ->
        exit({noproc, {gen_server, call, [self(), client, infinity]}})
    end,
    with_rs_insert_async_mock(InsertAsync, fun() ->
        ok = emqx_bridge_greptimedb_rs_impl:on_batch_query_async(connector, Batch, Reply, State),
        receive
            {pool_exit, Results} ->
                ?assertEqual(
                    [
                        {error, {unrecoverable_error, points_trans_failed}},
                        {error, {recoverable_error, {disconnected, noproc}}}
                    ],
                    Results
                )
        after 1_000 ->
            error(missing_reply)
        end
    end).

async_batch_stops_after_recoverable_callback_error_test() ->
    Self = self(),
    FinalReply = {
        fun(Result) -> Self ! {async_batch_stopped_result, Result} end,
        []
    },
    Batch = [
        {channel, native_table_data(<<"first">>)},
        {channel, native_table_data(<<"second">>)}
    ],
    CallsRef = make_ref(),
    InsertAsync = fun(_Client, _Table, _Points, ms, Callback) ->
        case next_call(CallsRef) of
            1 ->
                ok = invoke_rs_callback(Callback, {error, disconnected}),
                {ok, self()};
            2 ->
                ok = invoke_rs_callback(Callback, {ok, 1}),
                {ok, self()}
        end
    end,
    with_rs_insert_async_mock(InsertAsync, fun() ->
        ?assertMatch(
            {ok, _},
            emqx_bridge_greptimedb_rs_impl:on_batch_query_async(
                connector,
                Batch,
                FinalReply,
                native_rs_state(native_table_write_syntax())
            )
        ),
        Expected = {error, {recoverable_error, disconnected}},
        receive
            {async_batch_stopped_result, Result} ->
                ?assertEqual([Expected, Expected], Result)
        after 1_000 ->
            error(async_batch_stopped_result_timeout)
        end,
        ?assertEqual(1, get(CallsRef))
    end),
    erase(CallsRef).

async_batch_submission_error_replies_for_every_message_test() ->
    Self = self(),
    FinalReply = {
        fun(Result) -> Self ! {async_batch_result, Result} end,
        []
    },
    Batch = [
        {channel, native_table_data(<<"first">>)},
        {channel, native_table_data(<<"second">>)},
        {channel, native_table_data(<<"third">>)}
    ],
    InsertAsync = fun
        (_Client, <<"first">>, _Points, ms, Callback) ->
            ok = invoke_rs_callback(Callback, {ok, 1}),
            {ok, self()};
        (_Client, <<"second">>, _Points, ms, _Callback) ->
            {error, ecpool_empty};
        (_Client, <<"third">>, _Points, ms, _Callback) ->
            error(unexpected_third_submission)
    end,
    with_rs_insert_async_mock(InsertAsync, fun() ->
        ?assertMatch(
            {ok, _},
            emqx_bridge_greptimedb_rs_impl:on_batch_query_async(
                connector,
                Batch,
                FinalReply,
                native_rs_state(native_table_write_syntax())
            )
        ),
        receive
            {async_batch_result, [First, Second, Third]} ->
                ?assertEqual({ok, 1}, First),
                ?assertEqual({error, {recoverable_error, ecpool_empty}}, Second),
                ?assertEqual({error, {recoverable_error, ecpool_empty}}, Third)
        after 1_000 ->
            error(async_batch_result_timeout)
        end
    end).

async_transport_callback_result_is_recoverable_test() ->
    Self = self(),
    Details = native_transport_error(),
    FinalReply = {
        fun(Result) -> Self ! {async_callback_result, Result} end,
        []
    },
    InsertAsync = fun(_Client, <<"mqtt">>, _Points, ms, Callback) ->
        ok = invoke_rs_callback(Callback, {error, {greptimedb_error, Details}}),
        {ok, self()}
    end,
    with_rs_insert_async_mock(InsertAsync, fun() ->
        ?assertMatch(
            {ok, _},
            emqx_bridge_greptimedb_rs_impl:on_query_async(
                connector,
                {channel, native_data(1)},
                FinalReply,
                native_rs_state(native_write_syntax())
            )
        ),
        receive
            {async_callback_result, Result} ->
                ?assertEqual({error, {recoverable_error, {greptimedb_error, Details}}}, Result)
        after 1_000 ->
            error(async_callback_result_timeout)
        end
    end).

async_closed_callback_result_is_recoverable_test() ->
    Self = self(),
    FinalReply = {
        fun(Result) -> Self ! {async_closed_callback_result, Result} end,
        []
    },
    InsertAsync = fun(_Client, <<"mqtt">>, _Points, ms, Callback) ->
        ok = invoke_rs_callback(Callback, {error, closed}),
        {ok, self()}
    end,
    with_rs_insert_async_mock(InsertAsync, fun() ->
        ?assertMatch(
            {ok, _},
            emqx_bridge_greptimedb_rs_impl:on_query_async(
                connector,
                {channel, native_data(1)},
                FinalReply,
                native_rs_state(native_write_syntax())
            )
        ),
        receive
            {async_closed_callback_result, Result} ->
                ?assertEqual({error, {recoverable_error, closed}}, Result)
        after 1_000 ->
            error(async_closed_callback_result_timeout)
        end
    end).

native_transport_error() ->
    #{
        domain => greptimedb,
        kind => transport,
        source => server,
        code => unknown,
        stage => metadata,
        write_outcome => not_sent,
        retry_hint => true,
        message => <<"transport error">>
    }.

native_write_syntax() ->
    [
        #{
            measurement => <<"mqtt">>,
            tags => [],
            fields => [
                {<<"value">>, <<"${payload.value}">>}
            ],
            timestamp => undefined
        }
    ].

native_table_write_syntax() ->
    [
        #{
            measurement => <<"${payload.table}">>,
            tags => [],
            fields => [
                {<<"value">>, <<"${payload.value}">>}
            ],
            timestamp => undefined
        }
    ].

native_data(Value) ->
    #{
        clientid => <<"client">>,
        timestamp => 1700000000000,
        payload => #{value => Value}
    }.

native_table_data(Table) ->
    #{
        clientid => <<"client">>,
        timestamp => 1700000000000,
        payload => #{table => Table, value => 1}
    }.

native_rs_state(WriteSyntax) ->
    #{
        database => <<"public">>,
        client => test_client,
        installed_channels => #{
            channel => #{
                write_syntax => emqx_bridge_greptimedb_utils:parse_write_syntax(WriteSyntax, ms),
                precision => ms
            }
        }
    }.

with_rs_insert_mock(Insert, TestFun) ->
    ok = meck:new(greptimedb_rs, [passthrough, no_link]),
    try
        ok = meck:expect(greptimedb_rs, insert, Insert),
        TestFun()
    after
        ok = meck:unload(greptimedb_rs)
    end.

with_rs_insert_async_mock(InsertAsync, TestFun) ->
    ok = meck:new(greptimedb_rs, [passthrough, no_link]),
    try
        ok = meck:expect(greptimedb_rs, insert_async, InsertAsync),
        TestFun()
    after
        ok = meck:unload(greptimedb_rs)
    end.

invoke_rs_callback({ReplyFun, Args}, Result) ->
    apply(ReplyFun, Args ++ [Result]).

next_call(Ref) ->
    Calls =
        case get(Ref) of
            undefined -> 1;
            Value -> Value + 1
        end,
    put(Ref, Calls),
    Calls.

check_action(InnerConfigMap) ->
    check_action(<<"greptimedb">>, InnerConfigMap).

check_action(ActionType, InnerConfigMap) ->
    Conf = #{
        <<"actions">> => #{
            ActionType => #{
                <<"test_action">> => InnerConfigMap
            }
        }
    },
    hocon_tconf:check_plain(emqx_bridge_v2_schema, Conf, #{
        required => false,
        atom_key => false,
        make_serializable => false
    }).

structured_action_config() ->
    #{
        <<"connector">> => <<"greptimedb_connector">>,
        <<"parameters">> => #{
            <<"write">> => [structured_point()]
        }
    }.

structured_point() ->
    #{
        <<"measurement">> => <<"${topic}">>,
        <<"fields">> => [
            #{
                <<"key">> => <<"temperature">>,
                <<"type">> => <<"float">>,
                <<"value">> => <<"${payload.temperature}">>
            }
        ],
        <<"timestamp">> => #{
            <<"value">> => <<"${payload.ts}">>,
            <<"source_precision">> => <<"ms">>
        }
    }.

structured_action_schema_test() ->
    ?assertMatch(
        #{
            <<"actions">> := #{
                <<"greptimedb">> := #{
                    <<"test_action">> := #{
                        <<"parameters">> := #{
                            <<"write">> := [
                                #{
                                    <<"timestamp">> := #{
                                        <<"source_precision">> := ms
                                    }
                                }
                            ]
                        }
                    }
                }
            }
        },
        check_action(structured_action_config())
    ).

emqx_tables_structured_action_schema_test() ->
    ?assertMatch(
        #{
            <<"actions">> := #{
                <<"emqx_tables">> := #{
                    <<"test_action">> := #{
                        <<"parameters">> := #{
                            <<"write">> := [_]
                        }
                    }
                }
            }
        },
        check_action(<<"emqx_tables">>, structured_action_config())
    ).

emqx_tables_structured_field_types_test() ->
    Conf = structured_action_config(),
    JsonPoint = #{
        <<"measurement">> => <<"logs">>,
        <<"fields">> => [
            #{<<"key">> => <<"body">>, <<"type">> => <<"string">>, <<"value">> => <<"${body}">>}
        ]
    },
    Params = #{
        <<"write">> => [structured_point(), JsonPoint],
        <<"field_types">> => #{<<"body">> => <<"json2">>}
    },
    Checked = check_action(<<"emqx_tables">>, Conf#{<<"parameters">> => Params}),
    #{<<"actions">> := #{<<"emqx_tables">> := #{<<"test_action">> := Action}}} = Checked,
    Parsed = emqx_utils_maps:unsafe_atom_key_map(maps:get(<<"parameters">>, Action)),
    Syntax = emqx_bridge_greptimedb_utils:parse_action_parameters(Parsed, ms),
    Data = #{topic => <<"t">>, payload => #{temperature => 1, ts => 1}, body => <<"{}">>},
    ?assertMatch(
        {ok, [
            {_, [#{fields := #{<<"temperature">> := 1.0}}]},
            {_, [#{fields := #{<<"body">> := {json2, <<"{}">>}}}]}
        ]},
        emqx_bridge_greptimedb_utils:parse_batch_data(
            <<"conn">>, <<"db">>, [{channel, Data}], Syntax, maps:get(field_types, Parsed), native
        )
    ).

mixed_structured_template_is_rejected_test_() ->
    Conf = structured_action_config(),
    [Point0] = maps:get(<<"write">>, maps:get(<<"parameters">>, Conf)),
    Mixed = Conf#{
        <<"parameters">> => #{
            <<"write">> => [Point0#{<<"measurement">> => <<"mqtt-${topic}">>}]
        }
    },
    [
        ?_assertThrow({emqx_bridge_v2_schema, _}, check_action(Mixed)),
        ?_assertThrow({emqx_bridge_v2_schema, _}, check_action(<<"emqx_tables">>, Mixed))
    ].

action_requires_write_config_test() ->
    ?assertThrow(
        {emqx_bridge_v2_schema, _},
        check_action(#{
            <<"connector">> => <<"greptimedb_connector">>,
            <<"parameters">> => #{}
        })
    ).

raw_line_write_syntax_is_not_supported_test() ->
    ?assertThrow(
        {emqx_bridge_v2_schema, _},
        check_action(#{
            <<"connector">> => <<"greptimedb_connector">>,
            <<"parameters">> => #{
                <<"write_syntax">> => <<"${payload.line}">>
            }
        })
    ).

emqx_tables_requires_write_config_test() ->
    ?assertThrow(
        {emqx_bridge_v2_schema, _},
        check_action(<<"emqx_tables">>, #{
            <<"connector">> => <<"greptimedb_connector">>,
            <<"parameters">> => #{}
        })
    ).

legacy_write_syntax_api_compatibility_test() ->
    ?assertMatch(
        #{
            <<"actions">> := #{
                <<"greptimedb">> := #{
                    <<"test_action">> := #{
                        <<"parameters">> := #{
                            <<"write_syntax">> := [_]
                        }
                    }
                }
            }
        },
        check_action(#{
            <<"connector">> => <<"greptimedb_connector">>,
            <<"parameters">> => #{
                <<"write_syntax">> => <<"m field=1">>
            }
        })
    ).

emqx_tables_legacy_write_syntax_api_compatibility_test() ->
    ?assertMatch(
        #{
            <<"actions">> := #{
                <<"emqx_tables">> := #{
                    <<"test_action">> := #{
                        <<"parameters">> := #{
                            <<"write_syntax">> := [_]
                        }
                    }
                }
            }
        },
        check_action(<<"emqx_tables">>, #{
            <<"connector">> => <<"greptimedb_connector">>,
            <<"parameters">> => #{
                <<"write_syntax">> => <<"m field=1">>
            }
        })
    ).

connectors_parse_structured_action_parameters_test() ->
    Write = [
        #{
            measurement => <<"mqtt">>,
            fields => [
                #{key => <<"value">>, type => integer, value => <<"${payload.value}">>}
            ],
            timestamp => false
        }
    ],
    ChannelConfig = #{
        parameters => #{
            precision => ms,
            write => Write
        }
    },
    {ok, #{channels := #{channel := GreptimeChannel}}} =
        emqx_bridge_greptimedb_connector:on_add_channel(
            connector, #{channels => #{}}, channel, ChannelConfig
        ),
    {ok, #{installed_channels := #{channel := NativeChannel}}} =
        emqx_bridge_greptimedb_rs_impl:on_add_channel(
            connector, #{installed_channels => #{}}, channel, ChannelConfig
        ),
    ?assertMatch(
        #{write_syntax := [#{measurement := {structured, _}}]},
        GreptimeChannel
    ),
    ?assertMatch(
        #{write_syntax := [#{measurement := {structured, _}}]},
        NativeChannel
    ).

write_config_forms_are_mutually_exclusive_test() ->
    Conf = structured_action_config(),
    Parameters0 = maps:get(<<"parameters">>, Conf),
    Parameters = Parameters0#{<<"write_syntax">> => <<"m field=1">>},
    ?assertThrow(
        {emqx_bridge_v2_schema, _},
        check_action(Conf#{<<"parameters">> => Parameters})
    ).

uint_field_type_is_not_supported_test() ->
    Conf = structured_action_config(),
    [Point0] = maps:get(<<"write">>, maps:get(<<"parameters">>, Conf)),
    [Field0] = maps:get(<<"fields">>, Point0),
    Field = Field0#{<<"type">> => <<"uint">>},
    Point = Point0#{<<"fields">> => [Field]},
    ?assertThrow(
        {emqx_bridge_v2_schema, _},
        check_action(Conf#{
            <<"parameters">> => #{
                <<"write">> => [Point]
            }
        })
    ).

source_precision_enum_test() ->
    Conf = structured_action_config(),
    [Point0] = maps:get(<<"write">>, maps:get(<<"parameters">>, Conf)),
    Timestamp0 = maps:get(<<"timestamp">>, Point0),
    Timestamp = Timestamp0#{<<"source_precision">> => <<"minutes">>},
    Point = Point0#{<<"timestamp">> => Timestamp},
    ?assertThrow(
        {emqx_bridge_v2_schema, _},
        check_action(Conf#{
            <<"parameters">> => #{
                <<"write">> => [Point]
            }
        })
    ).

source_precision_is_required_test() ->
    Conf = structured_action_config(),
    [Point0] = maps:get(<<"write">>, maps:get(<<"parameters">>, Conf)),
    Timestamp0 = maps:get(<<"timestamp">>, Point0),
    ?assertThrow(
        {emqx_bridge_v2_schema, _},
        check_action(Conf#{
            <<"parameters">> => #{
                <<"write">> => [
                    Point0#{<<"timestamp">> => maps:remove(<<"source_precision">>, Timestamp0)}
                ]
            }
        })
    ).

timestamp_false_schema_test() ->
    Conf = structured_action_config(),
    [Point0] = maps:get(<<"write">>, maps:get(<<"parameters">>, Conf)),
    ?assertMatch(
        #{
            <<"actions">> := #{
                <<"greptimedb">> := #{
                    <<"test_action">> := #{
                        <<"parameters">> := #{
                            <<"write">> := [#{<<"timestamp">> := false}]
                        }
                    }
                }
            }
        },
        check_action(Conf#{
            <<"parameters">> => #{
                <<"write">> => [Point0#{<<"timestamp">> => false}]
            }
        })
    ).

write_points_must_not_be_empty_test() ->
    ?assertThrow(
        {emqx_bridge_v2_schema, _},
        check_action(#{
            <<"connector">> => <<"greptimedb_connector">>,
            <<"parameters">> => #{<<"write">> => []}
        })
    ).

write_fields_must_not_be_empty_test() ->
    Conf = structured_action_config(),
    [Point0] = maps:get(<<"write">>, maps:get(<<"parameters">>, Conf)),
    ?assertThrow(
        {emqx_bridge_v2_schema, _},
        check_action(Conf#{
            <<"parameters">> => #{
                <<"write">> => [Point0#{<<"fields">> => []}]
            }
        })
    ).

duplicate_static_keys_are_rejected_test_() ->
    [
        ?_assertThrow(
            {emqx_bridge_v2_schema, _},
            check_duplicate_static_keys(tags)
        ),
        ?_assertThrow(
            {emqx_bridge_v2_schema, _},
            check_duplicate_static_keys(fields)
        )
    ].

check_duplicate_static_keys(Key) ->
    Conf = structured_action_config(),
    [Point0] = maps:get(<<"write">>, maps:get(<<"parameters">>, Conf)),
    Entry = duplicate_entry(Key),
    Point = Point0#{Key => [Entry, Entry]},
    check_action(Conf#{
        <<"parameters">> => #{
            <<"write">> => [Point]
        }
    }).

duplicate_entry(tags) ->
    #{<<"key">> => <<"clientid">>, <<"value">> => <<"${clientid}">>};
duplicate_entry(fields) ->
    #{
        <<"key">> => <<"value">>,
        <<"type">> => <<"integer">>,
        <<"value">> => <<"1">>
    }.

structured_write_rendering_test_() ->
    [
        {"Erlang driver receives typed GreptimeDB values",
            ?_assertEqual(
                expected_erlang_points(),
                render_structured_write(erlang)
            )},
        {"Native driver receives primitive values",
            ?_assertEqual(
                expected_native_points(),
                render_structured_write(native)
            )}
    ].

native_single_query_aggregates_points_test() ->
    Write = native_test_write(<<"mqtt">>, 2),
    State = structured_rs_state(Write),
    Insert = fun(_Client, <<"mqtt">>, Points, ms) ->
        ?assertEqual(2, length(Points)),
        {ok, 2}
    end,
    with_rs_insert_mock(Insert, fun() ->
        ?assertEqual(
            {ok, 2},
            emqx_bridge_greptimedb_rs_impl:on_query(
                connector, {channel, #{}}, State
            )
        )
    end).

native_single_query_keeps_cross_table_error_test() ->
    Write = [
        native_test_point(<<"ok_table">>, 1),
        native_test_point(<<"retry_table">>, 2)
    ],
    State = structured_rs_state(Write),
    Insert = fun
        (_Client, <<"ok_table">>, _Points, ms) -> {ok, 1};
        (_Client, <<"retry_table">>, _Points, ms) -> {error, ecpool_empty}
    end,
    with_rs_insert_mock(Insert, fun() ->
        ?assertMatch(
            {error,
                {unrecoverable_error, #{
                    reason := multiline_partial_write,
                    successful_rows := 1
                }}},
            emqx_bridge_greptimedb_rs_impl:on_query(
                connector, {channel, #{}}, State
            )
        )
    end).

native_single_query_sums_cross_table_point_counts_test() ->
    Write = [
        native_test_point(<<"first">>, 1),
        native_test_point(<<"second">>, 2)
    ],
    State = structured_rs_state(Write),
    Insert = fun(_Client, _Table, _Points, ms) -> {ok, 1} end,
    with_rs_insert_mock(Insert, fun() ->
        ?assertEqual(
            {ok, 2},
            emqx_bridge_greptimedb_rs_impl:on_query(
                connector, {channel, #{}}, State
            )
        )
    end).

native_insert_passes_action_precision_test_() ->
    [
        ?_test(begin
            State = structured_rs_state(native_test_write(<<"mqtt">>, 1), Unit),
            Insert = fun(_, <<"mqtt">>, [_], Precision) ->
                ?assertEqual(Unit, Precision),
                {ok, 1}
            end,
            with_rs_insert_mock(Insert, fun() ->
                ?assertEqual(
                    {ok, 1},
                    emqx_bridge_greptimedb_rs_impl:on_query(connector, {channel, #{}}, State)
                ),
                ?assertNot(meck:called(greptimedb_rs, query, '_'))
            end)
        end)
     || Unit <- [s, ms, us, ns]
    ].

native_precision_mismatch_reports_partial_write_test() ->
    Write = [native_test_point(<<"first">>, 1), native_test_point(<<"${table}">>, 2)],
    State = structured_rs_state(Write),
    Batch = [{channel, #{table => <<"fine">>}}, {channel, #{table => <<"second">>}}],
    Mismatch =
        {greptimedb_error, #{
            kind => invalid_argument,
            code => none,
            source => timestamp_precision_mismatch,
            requested_precision => ms,
            actual_precision => us,
            stage => insert,
            write_outcome => not_sent,
            retry_hint => false
        }},
    Insert = fun
        (_, <<"fine">>, [_], ms) -> {error, Mismatch};
        (_, _, Points, ms) -> {ok, length(Points)}
    end,
    with_rs_insert_mock(Insert, fun() ->
        ?assertMatch(
            [
                {error,
                    {unrecoverable_error, #{
                        reason := multiline_partial_write,
                        successful_rows := 1,
                        errors := Mismatch
                    }}},
                {ok, 2}
            ],
            emqx_bridge_greptimedb_rs_impl:on_batch_query(connector, Batch, State)
        )
    end).

native_batch_query_returns_one_result_per_message_test() ->
    Write = native_test_write(<<"${payload.table}">>, 2),
    State = structured_rs_state(Write),
    Batch = [
        {channel, #{payload => #{table => <<"first">>}}},
        {channel, #{payload => #{table => <<"second">>}}}
    ],
    Insert = fun(_Client, Table, Points, ms) ->
        ?assertEqual(2, length(Points)),
        {ok, Table}
    end,
    with_rs_insert_mock(Insert, fun() ->
        ?assertEqual(
            [{ok, 2}, {ok, 2}],
            emqx_bridge_greptimedb_rs_impl:on_batch_query(connector, Batch, State)
        )
    end).

native_batch_query_counts_points_per_message_test() ->
    Write = native_test_write(<<"mqtt">>, 1),
    State = structured_rs_state(Write),
    Batch = [
        {channel, #{payload => #{table => <<"first">>}}},
        {channel, #{payload => #{table => <<"second">>}}}
    ],
    Insert = fun(_Client, <<"mqtt">>, Points, ms) ->
        ?assertEqual(2, length(Points)),
        {ok, 2}
    end,
    with_rs_insert_mock(Insert, fun() ->
        ?assertEqual(
            [{ok, 1}, {ok, 1}],
            emqx_bridge_greptimedb_rs_impl:on_batch_query(connector, Batch, State)
        )
    end).

native_batch_marks_only_failed_messages_retryable_test() ->
    Write = native_test_write(<<"${payload.table}">>, 1),
    State = structured_rs_state(Write),
    Batch = [
        {channel, #{payload => #{table => <<"first">>}}},
        {channel, #{payload => #{table => <<"second">>}}},
        {channel, #{payload => #{table => <<"third">>}}}
    ],
    Insert = fun
        (_Client, <<"first">>, _Points, ms) -> {ok, 1};
        (_Client, _Table, _Points, ms) -> {error, ecpool_empty}
    end,
    with_rs_insert_mock(Insert, fun() ->
        Results = emqx_bridge_greptimedb_rs_impl:on_batch_query(
            connector, Batch, State
        ),
        [First, Second, Third] = Results,
        ?assertEqual({ok, 1}, First),
        ?assertEqual({error, {recoverable_error, ecpool_empty}}, Second),
        ?assertEqual({error, {recoverable_error, ecpool_empty}}, Third)
    end).

native_batch_isolates_multiline_partial_write_test() ->
    Write = [
        native_test_point(<<"${payload.first_table}">>, 1),
        native_test_point(<<"${payload.second_table}">>, 2)
    ],
    State = structured_rs_state(Write),
    Batch = [
        {channel, #{
            payload => #{
                first_table => <<"ok">>,
                second_table => <<"partial">>
            }
        }},
        {channel, #{
            payload => #{
                first_table => <<"retry_a">>,
                second_table => <<"retry_b">>
            }
        }}
    ],
    Insert = fun
        (_Client, <<"ok">>, _Points, ms) -> {ok, 1};
        (_Client, _Table, _Points, ms) -> {error, ecpool_empty}
    end,
    with_rs_insert_mock(Insert, fun() ->
        [First, Second] = emqx_bridge_greptimedb_rs_impl:on_batch_query(
            connector, Batch, State
        ),
        ?assertMatch(
            {error,
                {unrecoverable_error, #{reason := multiline_partial_write, successful_rows := 1}}},
            First
        ),
        ?assertEqual({error, {recoverable_error, [ecpool_empty, ecpool_empty]}}, Second)
    end).

native_batch_preserves_conversion_failure_on_write_error_test() ->
    Write = [
        #{
            measurement => <<"${payload.table}">>,
            fields => [
                #{key => <<"value">>, type => integer, value => <<"1">>}
            ],
            timestamp => #{
                value => <<"${payload.ts}">>,
                source_precision => ms
            }
        }
    ],
    State = structured_rs_state(Write),
    Batch = [
        {channel, #{payload => #{table => <<"valid">>, ts => 1}}},
        {channel, #{payload => #{table => <<"invalid">>, ts => <<"bad">>}}}
    ],
    Insert = fun(_Client, <<"valid">>, _Points, ms) -> {error, ecpool_empty} end,
    with_rs_insert_mock(Insert, fun() ->
        Results = emqx_bridge_greptimedb_rs_impl:on_batch_query(
            connector, Batch, State
        ),
        ?assertEqual(
            [
                {error, {recoverable_error, ecpool_empty}},
                {error, {unrecoverable_error, points_trans_failed}}
            ],
            Results
        )
    end).

native_batch_with_success_and_permanent_error_keeps_success_test() ->
    Write = [
        #{
            measurement => <<"${payload.table}">>,
            fields => [
                #{key => <<"value">>, type => integer, value => <<"1">>}
            ],
            timestamp => #{
                value => <<"${payload.ts}">>,
                source_precision => ms
            }
        }
    ],
    State = structured_rs_state(Write),
    Batch = [
        {channel, #{payload => #{table => <<"valid">>, ts => 1}}},
        {channel, #{payload => #{table => <<"invalid">>, ts => <<"bad">>}}}
    ],
    Insert = fun(_Client, <<"valid">>, _Points, ms) -> {ok, 1} end,
    with_rs_insert_mock(Insert, fun() ->
        Results = emqx_bridge_greptimedb_rs_impl:on_batch_query(
            connector, Batch, State
        ),
        [First, Second] = Results,
        ?assertEqual({ok, 1}, First),
        ?assertMatch({error, {unrecoverable_error, _}}, Second)
    end).

native_batch_with_only_transient_errors_is_recoverable_test() ->
    Write = native_test_write(<<"${payload.table}">>, 1),
    State = structured_rs_state(Write),
    Batch = [
        {channel, #{payload => #{table => <<"first">>}}},
        {channel, #{payload => #{table => <<"second">>}}}
    ],
    Insert = fun(_Client, _Table, _Points, ms) -> {error, ecpool_empty} end,
    with_rs_insert_mock(Insert, fun() ->
        Results = emqx_bridge_greptimedb_rs_impl:on_batch_query(
            connector, Batch, State
        ),
        Retry = {error, {recoverable_error, ecpool_empty}},
        ?assertEqual([Retry, Retry], Results)
    end).

native_nif_error_is_unrecoverable_test() ->
    Write = native_test_write(<<"mqtt">>, 1),
    State = structured_rs_state(Write),
    Insert = fun(_Client, <<"mqtt">>, _Points, ms) ->
        {error, {nif_error, bad_schema}}
    end,
    with_rs_insert_mock(Insert, fun() ->
        ?assertEqual(
            {error, {unrecoverable_error, bad_schema}},
            emqx_bridge_greptimedb_rs_impl:on_query(
                connector, {channel, #{}}, State
            )
        )
    end).

native_timeout_is_recoverable_test() ->
    Write = native_test_write(<<"mqtt">>, 1),
    State = structured_rs_state(Write),
    Insert = fun(_Client, <<"mqtt">>, _Points, ms) ->
        {error, timeout}
    end,
    with_rs_insert_mock(Insert, fun() ->
        ?assertEqual(
            {error, {recoverable_error, timeout}},
            emqx_bridge_greptimedb_rs_impl:on_query(
                connector, {channel, #{}}, State
            )
        )
    end).

native_async_single_query_aggregates_points_test() ->
    Write = native_test_write(<<"mqtt">>, 2),
    State = structured_rs_state(Write),
    Self = self(),
    FinalReply = {
        fun(Result) -> Self ! {native_async_result, Result} end,
        []
    },
    InsertAsync = fun(_Client, <<"mqtt">>, Points, ms, Callback) ->
        ?assertEqual(2, length(Points)),
        ok = invoke_rs_callback(Callback, {ok, 2}),
        {ok, self()}
    end,
    with_rs_insert_async_mock(InsertAsync, fun() ->
        ?assertMatch(
            {ok, _},
            emqx_bridge_greptimedb_rs_impl:on_query_async(
                connector, {channel, #{}}, FinalReply, State
            )
        ),
        receive
            {native_async_result, Result} ->
                ?assertEqual({ok, 2}, Result)
        after 1_000 ->
            error(native_async_result_timeout)
        end
    end).

native_async_single_query_sums_cross_table_points_test() ->
    Write = [
        native_test_point(<<"first">>, 1),
        native_test_point(<<"second">>, 2)
    ],
    State = structured_rs_state(Write),
    Self = self(),
    FinalReply = {
        fun(Result) -> Self ! {native_async_cross_table_result, Result} end,
        []
    },
    InsertAsync = fun(_Client, _Table, Points, ms, Callback) ->
        ?assertEqual(1, length(Points)),
        _ = invoke_rs_callback(Callback, {ok, 1}),
        {ok, self()}
    end,
    with_rs_insert_async_mock(InsertAsync, fun() ->
        ?assertMatch(
            {ok, _},
            emqx_bridge_greptimedb_rs_impl:on_query_async(
                connector, {channel, #{}}, FinalReply, State
            )
        ),
        receive
            {native_async_cross_table_result, Result} ->
                ?assertEqual({ok, 2}, Result)
        after 1_000 ->
            error(native_async_cross_table_result_timeout)
        end
    end).

native_async_submission_error_replies_and_returns_ok_test() ->
    Write = native_test_write(<<"mqtt">>, 1),
    State = structured_rs_state(Write),
    Self = self(),
    FinalReply = {
        fun(Result) -> Self ! {native_async_submission_error, Result} end,
        []
    },
    InsertAsync = fun(_Client, <<"mqtt">>, Points, ms, _Callback) ->
        ?assertEqual(1, length(Points)),
        {error, ecpool_empty}
    end,
    with_rs_insert_async_mock(InsertAsync, fun() ->
        ?assertEqual(
            ok,
            emqx_bridge_greptimedb_rs_impl:on_query_async(
                connector, {channel, #{}}, FinalReply, State
            )
        ),
        receive
            {native_async_submission_error, Result} ->
                ?assertEqual({error, {recoverable_error, ecpool_empty}}, Result)
        after 1_000 ->
            error(native_async_submission_error_timeout)
        end
    end).

native_async_batch_query_returns_one_result_per_message_test() ->
    Write = native_test_write(<<"${payload.table}">>, 2),
    State = structured_rs_state(Write),
    Batch = [
        {channel, #{payload => #{table => <<"first">>}}},
        {channel, #{payload => #{table => <<"second">>}}}
    ],
    Self = self(),
    FinalReply = {
        fun(Result) -> Self ! {native_async_batch_result, Result} end,
        []
    },
    InsertAsync = fun(_Client, Table, Points, ms, Callback) ->
        ?assertEqual(2, length(Points)),
        _ = invoke_rs_callback(Callback, {ok, Table}),
        {ok, self()}
    end,
    with_rs_insert_async_mock(InsertAsync, fun() ->
        ?assertMatch(
            {ok, _},
            emqx_bridge_greptimedb_rs_impl:on_batch_query_async(
                connector, Batch, FinalReply, State
            )
        ),
        receive
            {native_async_batch_result, Result} ->
                ?assertEqual(
                    [{ok, 2}, {ok, 2}],
                    Result
                )
        after 1_000 ->
            error(native_async_batch_result_timeout)
        end
    end).

native_async_batch_query_counts_points_per_message_test() ->
    Write = native_test_write(<<"mqtt">>, 1),
    State = structured_rs_state(Write),
    Batch = [
        {channel, #{payload => #{table => <<"first">>}}},
        {channel, #{payload => #{table => <<"second">>}}}
    ],
    Self = self(),
    FinalReply = {
        fun(Result) -> Self ! {native_async_shared_table_result, Result} end,
        []
    },
    InsertAsync = fun(_Client, <<"mqtt">>, Points, ms, Callback) ->
        ?assertEqual(2, length(Points)),
        ok = invoke_rs_callback(Callback, {ok, 2}),
        {ok, self()}
    end,
    with_rs_insert_async_mock(InsertAsync, fun() ->
        ?assertMatch(
            {ok, _},
            emqx_bridge_greptimedb_rs_impl:on_batch_query_async(
                connector, Batch, FinalReply, State
            )
        ),
        receive
            {native_async_shared_table_result, Result} ->
                ?assertEqual([{ok, 1}, {ok, 1}], Result)
        after 1_000 ->
            error(native_async_shared_table_result_timeout)
        end
    end).

native_async_later_table_submission_error_completes_batch_test() ->
    Write = native_test_write(<<"${payload.table}">>, 1),
    State = structured_rs_state(Write),
    Batch = [
        {channel, #{payload => #{table => <<"first">>}}},
        {channel, #{payload => #{table => <<"second">>}}},
        {channel, #{payload => #{table => <<"third">>}}}
    ],
    Self = self(),
    FinalReply = {
        fun(Result) -> Self ! {native_async_submit_error, Result} end,
        []
    },
    InsertAsync = fun
        (_Client, <<"first">>, _Points, ms, Callback) ->
            _ = invoke_rs_callback(Callback, {ok, 1}),
            {ok, self()};
        (_Client, <<"second">>, _Points, ms, _Callback) ->
            {error, ecpool_empty};
        (_Client, <<"third">>, _Points, ms, _Callback) ->
            error(unexpected_third_submission)
    end,
    with_rs_insert_async_mock(InsertAsync, fun() ->
        ?assertMatch(
            {ok, _},
            emqx_bridge_greptimedb_rs_impl:on_batch_query_async(
                connector, Batch, FinalReply, State
            )
        ),
        receive
            {native_async_submit_error, Result} ->
                [First, Second, Third] = Result,
                ?assertEqual({ok, 1}, First),
                ?assertEqual({error, {recoverable_error, ecpool_empty}}, Second),
                ?assertEqual({error, {recoverable_error, ecpool_empty}}, Third)
        after 1_000 ->
            error(native_async_submit_error_timeout)
        end
    end).

native_async_transient_error_is_recoverable_test() ->
    Write = native_test_write(<<"mqtt">>, 1),
    State = structured_rs_state(Write),
    Self = self(),
    FinalReply = {
        fun(Result) -> Self ! {native_async_recoverable_error, Result} end,
        []
    },
    InsertAsync = fun(_Client, <<"mqtt">>, _Points, ms, Callback) ->
        ok = invoke_rs_callback(Callback, {error, disconnected}),
        {ok, self()}
    end,
    with_rs_insert_async_mock(InsertAsync, fun() ->
        ?assertMatch(
            {ok, _},
            emqx_bridge_greptimedb_rs_impl:on_query_async(
                connector, {channel, #{}}, FinalReply, State
            )
        ),
        receive
            {native_async_recoverable_error, Result} ->
                ?assertEqual({error, {recoverable_error, disconnected}}, Result)
        after 1_000 ->
            error(native_async_recoverable_error_timeout)
        end
    end).

legacy_async_reply_context_is_normalized_test() ->
    Self = self(),
    FinalReply = {
        fun(Result) -> Self ! {legacy_async_context_result, Result} end,
        []
    },
    Context = #{
        iter => maps:iterator(#{}),
        last_indices => [1],
        final_cont => FinalReply,
        final_res => [],
        client => test_client,
        is_batch => false
    },
    emqx_bridge_greptimedb_rs_impl:reply_callback(Context, {ok, 1}),
    receive
        {legacy_async_context_result, Result} ->
            ?assertEqual({ok, 1}, Result)
    after 1_000 ->
        error(legacy_async_context_timeout)
    end.

legacy_batch_async_reply_context_is_normalized_test() ->
    Self = self(),
    FinalReply = {
        fun(Result) -> Self ! {legacy_batch_async_context_result, Result} end,
        []
    },
    Context = #{
        iter => maps:iterator(#{}),
        last_indices => [2],
        final_cont => FinalReply,
        final_res => [{1, {ok, 1}}],
        client => test_client,
        is_batch => true
    },
    emqx_bridge_greptimedb_rs_impl:reply_callback(Context, {ok, 1}),
    receive
        {legacy_batch_async_context_result, Result} ->
            ?assertEqual([{ok, 1}, {ok, 1}], Result)
    after 1_000 ->
        error(legacy_batch_async_context_timeout)
    end.

legacy_async_reply_context_with_remaining_table_is_normalized_test() ->
    Self = self(),
    FinalReply = {
        fun(Result) -> Self ! {legacy_remaining_table_result, Result} end,
        []
    },
    Iter = maps:iterator(#{
        <<"next">> => [{2, #{value_data => {i64_value, 1}}}]
    }),
    Context = #{
        iter => Iter,
        last_indices => [1],
        final_cont => FinalReply,
        final_res => [],
        client => test_client,
        is_batch => true
    },
    InsertAsync = fun(_Client, <<"next">>, _Points, Callback) ->
        ok = invoke_rs_callback(Callback, {ok, 1}),
        {ok, self()}
    end,
    with_rs_insert_async_mock(InsertAsync, fun() ->
        ?assertMatch(
            {ok, _},
            emqx_bridge_greptimedb_rs_impl:reply_callback(Context, {ok, 1})
        ),
        receive
            {legacy_remaining_table_result, Result} ->
                ?assertEqual([{ok, 1}, {ok, 1}], Result)
        after 1_000 ->
            error(legacy_remaining_table_timeout)
        end
    end).

legacy_async_reply_counts_repeated_indices_test() ->
    Self = self(),
    FinalReply = {
        fun(Result) -> Self ! {legacy_repeated_indices_result, Result} end,
        []
    },
    Context = #{
        iter => maps:iterator(#{}),
        last_indices => [1, 1],
        final_cont => FinalReply,
        final_res => [{1, {error, {recoverable_error, ecpool_empty}}}],
        client => test_client
    },
    emqx_bridge_greptimedb_rs_impl:reply_callback(Context, {ok, 1}),
    receive
        {legacy_repeated_indices_result, Result} ->
            ?assertMatch(
                {error,
                    {unrecoverable_error, #{
                        reason := multiline_partial_write,
                        successful_rows := 2
                    }}},
                Result
            )
    after 1_000 ->
        error(legacy_repeated_indices_timeout)
    end.

legacy_async_pair_results_count_each_old_table_point_once_test() ->
    Self = self(),
    FinalReply = {
        fun(Result) -> Self ! {legacy_pair_counts_result, Result} end,
        []
    },
    Context = #{
        iter => maps:iterator(#{}),
        last_indices => [1, 1, 2, 2],
        final_cont => FinalReply,
        final_res => [{1, {ok, 1}}, {2, {ok, 1}}],
        client => test_client,
        batch_size => 2
    },
    emqx_bridge_greptimedb_rs_impl:reply_callback(Context, {ok, 1}),
    receive
        {legacy_pair_counts_result, Result} ->
            ?assertEqual([{ok, 3}, {ok, 3}], Result)
    after 1_000 ->
        error(legacy_pair_counts_timeout)
    end.

native_test_write(Measurement, PointCount) ->
    [native_test_point(Measurement, I) || I <- lists:seq(1, PointCount)].

native_test_point(Measurement, Value) ->
    #{
        measurement => Measurement,
        fields => [
            #{key => <<"value">>, type => integer, value => integer_to_binary(Value)}
        ],
        timestamp => false
    }.

structured_rs_state(Write) ->
    structured_rs_state(Write, ms).

structured_rs_state(Write, Precision) ->
    WriteSyntax = emqx_bridge_greptimedb_utils:parse_action_parameters(
        #{write => Write}, Precision
    ),
    #{
        database => <<"mydb">>,
        client => test_client,
        installed_channels => #{
            channel => #{
                write_syntax => WriteSyntax,
                precision => Precision
            }
        }
    }.

render_structured_write(DriverType) ->
    Write = [
        #{
            measurement => <<"${payload.table}">>,
            tags => [
                #{key => <<"clientid">>, value => <<"${clientid}">>}
            ],
            fields => [
                #{key => <<"temperature">>, type => float, value => <<"${payload.temperature}">>},
                #{key => <<"count">>, type => integer, value => <<"${payload.count}">>},
                #{key => <<"active">>, type => boolean, value => <<"${payload.active}">>},
                #{key => <<"label">>, type => string, value => <<"${payload.label}">>},
                #{key => <<"automatic">>, type => auto, value => <<"${payload.count}">>}
            ],
            timestamp => #{
                value => <<"${payload.ts}">>,
                source_precision => ms
            }
        }
    ],
    SyntaxLines = emqx_bridge_greptimedb_utils:parse_action_parameters(
        #{write => Write}, ns
    ),
    Data = #{
        clientid => <<"client-1">>,
        payload => #{
            table => <<"sensors">>,
            temperature => 21.5,
            count => 7,
            active => true,
            label => <<"ok">>,
            ts => 1700000000123
        }
    },
    {ok, Points} = emqx_bridge_greptimedb_utils:data_to_points(
        Data, <<"mydb">>, SyntaxLines, DriverType
    ),
    Points.

expected_erlang_points() ->
    [
        {
            #{dbname => <<"mydb">>, table => <<"sensors">>, timeunit => ns},
            [
                #{
                    tags => #{
                        <<"clientid">> => #{value_data => {string_value, <<"client-1">>}}
                    },
                    fields => #{
                        <<"temperature">> => #{value_data => {f64_value, 21.5}},
                        <<"count">> => #{value_data => {i64_value, 7}},
                        <<"active">> => #{value_data => {bool_value, true}},
                        <<"label">> => #{value_data => {string_value, <<"ok">>}},
                        <<"automatic">> => #{value_data => {f64_value, 7.0}}
                    },
                    timestamp => 1700000000123000000
                }
            ]
        }
    ].

expected_native_points() ->
    [
        {
            #{dbname => <<"mydb">>, table => <<"sensors">>, timeunit => ns},
            [
                #{
                    tags => #{<<"clientid">> => <<"client-1">>},
                    fields => #{
                        <<"temperature">> => 21.5,
                        <<"count">> => 7,
                        <<"active">> => true,
                        <<"label">> => <<"ok">>,
                        <<"automatic">> => 7.0
                    },
                    timestamp => 1700000000123000000
                }
            ]
        }
    ].

structured_tag_values_test_() ->
    Point = (simple_point(<<"m">>, <<"1">>))#{
        tags => [
            #{key => <<"${z}">>, value => <<"first">>},
            #{key => <<"${a}">>, value => <<"last">>},
            #{key => <<"empty">>, value => <<"${empty}">>}
        ]
    },
    Data = #{z => <<"site">>, a => <<"site">>, empty => <<>>},
    [
        ?_test(begin
            [{_, [#{tags := Tags}]}] = render_points(Driver, [Point], Data),
            ?assertEqual(#{<<"site">> => Expected}, Tags)
        end)
     || {Driver, Expected} <- [
            {erlang, greptimedb_values:string_value(<<"last">>)},
            {native, <<"last">>}
        ]
    ].

structured_null_test_() ->
    Point = #{
        measurement => <<"m">>,
        tags => [#{key => <<"tag">>, value => <<"${v}">>}],
        fields => [
            #{key => <<"text">>, type => string, value => <<"${text}">>},
            #{key => <<"count">>, type => integer, value => <<"${v}">>},
            #{key => <<"optional">>, type => string, value => <<"${v}">>},
            #{key => <<"${v}">>, type => string, value => <<"ignored">>}
        ]
    },
    [
        ?_test(begin
            Data = #{timestamp => 1, v => null, text => <<"null">>},
            [{_, [#{fields := Fields, tags := Tags}]}] = render_points(Driver, [Point], Data),
            ?assertEqual(#{<<"text">> => Expected}, Fields),
            ?assertEqual(#{}, Tags)
        end)
     || {Driver, Expected} <- [
            {erlang, greptimedb_values:string_value(<<"null">>)},
            {native, <<"null">>}
        ]
    ].

large_float_as_text_test_() ->
    V = <<"${v}">>,
    Write = [#{measurement => V, fields => [#{key => V, type => string, value => V}]}],
    Lines = emqx_bridge_influxdb:to_influx_lines(<<"${v} ${v}=1">>),
    Text = <<"1.0e300">>,
    [
        ?_test(begin
            Syntax = emqx_bridge_greptimedb_utils:parse_action_parameters(Params, ms),
            Data = #{timestamp => 1, v => 1.0e300},
            ?assertMatch(
                {ok, [{#{table := Text}, [#{fields := #{Text := _}}]}]},
                emqx_bridge_greptimedb_utils:data_to_points(Data, <<"mydb">>, Syntax, Driver)
            )
        end)
     || Driver <- [erlang, native], Params <- [#{write => Write}, #{write_syntax => Lines}]
    ].

structured_unicode_charlist_test_() ->
    Point = #{
        measurement => <<"${name}">>,
        tags => [#{key => <<"city">>, value => <<"${name}">>}],
        fields => [#{key => <<"${name}">>, type => string, value => <<"${name}">>}],
        timestamp => false
    },
    Name = <<"杭州"/utf8>>,
    [
        ?_test(begin
            [{#{table := Table}, [#{fields := Fields, tags := Tags}]}] =
                render_points(Driver, [Point], #{name => "杭州"}),
            ?assertEqual(Name, Table),
            ?assertEqual(#{<<"city">> => Expected}, Tags),
            ?assertEqual(#{Name => Expected}, Fields)
        end)
     || {Driver, Expected} <- [
            {erlang, greptimedb_values:string_value(Name)},
            {native, Name}
        ]
    ].

multiple_structured_points_preserve_order_test_() ->
    Write = [
        simple_point(<<"first">>, <<"${payload.first}">>),
        simple_point(<<"second">>, <<"${payload.second}">>)
    ],
    Data = #{payload => #{first => 1, second => 2}},
    [
        ?_assertMatch(
            [
                {#{table := <<"first">>}, [#{fields := #{}}]},
                {#{table := <<"second">>}, [#{fields := #{}}]}
            ],
            render_points(erlang, Write, Data)
        ),
        ?_assertMatch(
            [
                {#{table := <<"first">>}, [#{fields := #{}}]},
                {#{table := <<"second">>}, [#{fields := #{}}]}
            ],
            render_points(native, Write, Data)
        )
    ].

simple_point(Measurement, Value) ->
    #{
        measurement => Measurement,
        fields => [
            #{key => <<"value">>, type => integer, value => Value}
        ],
        timestamp => false
    }.

render_points(DriverType, Write, Data) ->
    SyntaxLines = emqx_bridge_greptimedb_utils:parse_action_parameters(
        #{write => Write}, ns
    ),
    {ok, Points} = emqx_bridge_greptimedb_utils:data_to_points(
        Data, <<"mydb">>, SyntaxLines, DriverType
    ),
    Points.

timestamp_false_uses_current_time_test_() ->
    [
        ?_test(assert_timestamp_false_uses_current_time(erlang)),
        ?_test(assert_timestamp_false_uses_current_time(native))
    ].

assert_timestamp_false_uses_current_time(DriverType) ->
    MinimumTimestamp = 1_000_000_000_000_000_000,
    [{#{timeunit := ns}, [Point]}] =
        render_structured_write_without_timestamp(DriverType),
    Timestamp = maps:get(timestamp, Point),
    ?assert(is_integer(Timestamp)),
    ?assert(Timestamp > MinimumTimestamp),
    ?assertEqual(
        expected_fields(DriverType),
        maps:get(fields, Point)
    ).

expected_fields(erlang) ->
    #{<<"value">> => #{value_data => {i64_value, 1}}};
expected_fields(native) ->
    #{<<"value">> => 1}.

render_structured_write_without_timestamp(DriverType) ->
    Write = [
        #{
            measurement => <<"mqtt">>,
            fields => [
                #{key => <<"value">>, type => integer, value => <<"1">>}
            ],
            timestamp => false
        }
    ],
    render_points(DriverType, Write, #{timestamp => 1}).

source_precision_conversion_test_() ->
    [
        ?_assertMatch(
            [{#{timeunit := ns}, [#{timestamp := 1700000000123000000}]}],
            render_timestamp(ms, ns)
        ),
        ?_assertMatch(
            [{#{timeunit := ms}, [#{timestamp := 1700000000123}]}],
            render_timestamp(ms, ms)
        ),
        ?_assertMatch(
            [{#{timeunit := us}, [#{timestamp := 1700000000123000}]}],
            render_timestamp(ms, us)
        )
    ].

omitted_timestamp_uses_message_timestamp_test_() ->
    Write = [
        #{
            measurement => <<"mqtt">>,
            fields => [
                #{key => <<"value">>, type => integer, value => <<"1">>}
            ]
        }
    ],
    Data = #{timestamp => 1700000000123},
    [
        ?_assertMatch(
            [{#{timeunit := ns}, [#{timestamp := 1700000000123000000}]}],
            render_points(erlang, Write, Data)
        ),
        ?_assertMatch(
            [{#{timeunit := ns}, [#{timestamp := 1700000000123000000}]}],
            render_points(native, Write, Data)
        )
    ].

native_timestamps_keep_action_precision_until_insert_test_() ->
    [
        ?_assertMatch(
            [{#{timeunit := Precision}, [#{timestamp := ExpectedTimestamp}]}],
            render_timestamp(native, ms, Precision)
        )
     || {Precision, ExpectedTimestamp} <- [
            {s, 1700000000},
            {ms, 1700000000123},
            {us, 1700000000123000},
            {ns, 1700000000123000000}
        ]
    ].

legacy_missing_custom_timestamp_test_() ->
    Lines = emqx_bridge_influxdb:to_influx_lines(<<"mqtt value=1 ${payload.ts}">>),
    Syntax = emqx_bridge_greptimedb_utils:parse_write_syntax(Lines, us),
    [
        ?_assertEqual(
            {error, [{error, {bad_timestamp, missing_timestamp}}]},
            emqx_bridge_greptimedb_utils:data_to_points(
                #{timestamp => 123, payload => #{}}, <<"mydb">>, Syntax, Driver
            )
        )
     || Driver <- [erlang, native]
    ].

render_timestamp(SourcePrecision, TargetPrecision) ->
    render_timestamp(erlang, SourcePrecision, TargetPrecision).

render_timestamp(DriverType, SourcePrecision, TargetPrecision) ->
    Write = [
        #{
            measurement => <<"mqtt">>,
            fields => [
                #{key => <<"value">>, type => integer, value => <<"1">>}
            ],
            timestamp => #{
                value => <<"${payload.ts}">>,
                source_precision => SourcePrecision
            }
        }
    ],
    SyntaxLines = emqx_bridge_greptimedb_utils:parse_action_parameters(
        #{write => Write}, TargetPrecision
    ),
    {ok, Points} = emqx_bridge_greptimedb_utils:data_to_points(
        #{payload => #{ts => 1700000000123}}, <<"mydb">>, SyntaxLines, DriverType
    ),
    Points.

all_missing_fields_error_test_() ->
    [
        ?_assertMatch(
            {error, [{error, no_fields}]},
            render_write_result(erlang, all_missing_fields_write(), #{payload => #{}})
        ),
        ?_assertMatch(
            {error, [{error, no_fields}]},
            render_write_result(native, all_missing_fields_write(), #{payload => #{}})
        )
    ].

all_missing_fields_write() ->
    [
        #{
            measurement => <<"mqtt">>,
            fields => [
                #{key => <<"value">>, type => integer, value => <<"${payload.missing}">>}
            ],
            timestamp => false
        }
    ].

render_write_result(DriverType, Write, Data) ->
    SyntaxLines = emqx_bridge_greptimedb_utils:parse_action_parameters(
        #{write => Write}, ms
    ),
    emqx_bridge_greptimedb_utils:data_to_points(Data, <<"mydb">>, SyntaxLines, DriverType).

structured_null_timestamp_test_() ->
    [Point] = explicit_timestamp_write(),
    Data = #{timestamp => null, payload => #{ts => null}},
    [
        [
            ?_assertMatch(
                {ok, [{_, [#{timestamp := Ts}]}]} when is_integer(Ts),
                render_write_result(Driver, [maps:remove(timestamp, Point)], Data)
            ),
            ?_assertEqual(
                {error, [{error, {bad_timestamp, missing_timestamp}}]},
                render_write_result(Driver, [Point], Data)
            )
        ]
     || Driver <- [erlang, native]
    ].

explicit_missing_timestamp_error_test_() ->
    [
        ?_assertMatch(
            {error, [{error, {bad_timestamp, missing_timestamp}}]},
            render_write_result(erlang, explicit_timestamp_write(), #{payload => #{}})
        ),
        ?_assertMatch(
            {error, [{error, {bad_timestamp, missing_timestamp}}]},
            render_write_result(native, explicit_timestamp_write(), #{payload => #{}})
        )
    ].

explicit_timestamp_write() ->
    [
        #{
            measurement => <<"mqtt">>,
            fields => [
                #{key => <<"value">>, type => integer, value => <<"1">>}
            ],
            timestamp => #{
                value => <<"${payload.ts}">>,
                source_precision => ms
            }
        }
    ].

invalid_typed_values_error_test_() ->
    [
        ?_assertMatch(
            {error, [{error, {invalid_integer_value, <<"1.5">>}}]},
            render_write_result(
                erlang,
                typed_value_write(integer, <<"${payload.value}">>),
                #{payload => #{value => <<"1.5">>}}
            )
        ),
        ?_assertMatch(
            {error, [{error, {invalid_float_value, <<"not-a-float">>}}]},
            render_write_result(
                erlang,
                typed_value_write(float, <<"${payload.value}">>),
                #{payload => #{value => <<"not-a-float">>}}
            )
        ),
        ?_assertMatch(
            {error, [{error, {invalid_boolean_value, <<"maybe">>}}]},
            render_write_result(
                erlang,
                typed_value_write(boolean, <<"${payload.value}">>),
                #{payload => #{value => <<"maybe">>}}
            )
        ),
        ?_assertMatch(
            {error, [{error, {invalid_float_value, <<"1e999">>}}]},
            render_write_result(
                erlang,
                typed_value_write(float, <<"${payload.value}">>),
                #{payload => #{value => <<"1e999">>}}
            )
        ),
        ?_assertMatch(
            {error, [{error, {invalid_integer_value, 9223372036854775808}}]},
            render_write_result(
                erlang,
                typed_value_write(integer, <<"${payload.value}">>),
                #{payload => #{value => 9223372036854775808}}
            )
        )
    ].

invalid_float_text_test_() ->
    Write = typed_value_write(float, <<"${payload.value}">>),
    [
        ?_assertEqual(
            {error, [{error, {invalid_float_value, Value}}]},
            render_write_result(Driver, Write, #{payload => #{value => Value}})
        )
     || Driver <- [erlang, native], Value <- [<<"1.0", 0, 13, 10>>, <<"1,0">>]
    ].

large_integer_float_conversion_error_is_contained_test() ->
    TooLarge = 1 bsl 1024,
    ?assertMatch(
        {error, [{error, {invalid_float_value, TooLarge}}]},
        render_write_result(
            erlang,
            typed_value_write(float, <<"${payload.value}">>),
            #{payload => #{value => TooLarge}}
        )
    ).

invalid_utf8_boolean_conversion_error_is_contained_test() ->
    InvalidUtf8 = <<16#ff>>,
    ?assertMatch(
        {error, [{error, {invalid_boolean_value, InvalidUtf8}}]},
        render_write_result(
            erlang,
            typed_value_write(boolean, <<"${payload.value}">>),
            #{payload => #{value => InvalidUtf8}}
        )
    ).

float_string_forms_are_accepted_test_() ->
    [
        ?_assertEqual(
            #{<<"value">> => #{value_data => {f64_value, 1000.0}}},
            rendered_typed_field(erlang, <<"1e3">>)
        ),
        ?_assertEqual(
            #{<<"value">> => #{value_data => {f64_value, 0.5}}},
            rendered_typed_field(erlang, <<".5">>)
        ),
        ?_assertEqual(
            #{<<"value">> => #{value_data => {f64_value, 1.0}}},
            rendered_typed_field(erlang, <<"1.">>)
        ),
        ?_assertEqual(
            #{<<"value">> => 1.0e-3},
            rendered_typed_field(native, <<"1E-3">>)
        )
    ].

rendered_typed_field(DriverType, Value) ->
    [{_, [#{fields := Fields}]}] = render_points(
        DriverType,
        [
            #{
                measurement => <<"mqtt">>,
                fields => [
                    #{key => <<"value">>, type => float, value => Value}
                ],
                timestamp => false
            }
        ],
        #{}
    ),
    Fields.

typed_value_write(Type, Value) ->
    [
        #{
            measurement => <<"mqtt">>,
            fields => [
                #{key => <<"value">>, type => Type, value => Value}
            ],
            timestamp => false
        }
    ].

tag_field_collision_test_() ->
    [Point] = rendered_key_write(<<"site">>, <<"42">>),
    Write = [Point#{tags => [#{key => <<"${tag}">>, value => <<"A">>}]}],
    [
        ?_assertMatch(
            {error, [{error, {tag_field_conflict, <<"site">>}}]},
            render_write_result(Driver, Write, #{tag => <<"site">>})
        )
     || Driver <- [erlang, native]
    ].

multi_point_column_conflict_test_() ->
    [Field] = rendered_key_write(<<"site">>, <<"42">>),
    [Other] = rendered_key_write(<<"v">>, <<"1">>),
    Tag = Other#{tags => [#{key => <<"site">>, value => <<"A">>}]},
    [
        ?_assertEqual(
            {error, [{error, {tag_field_conflict, <<"site">>}}]},
            render_write_result(Driver, [Tag, Field], #{})
        )
     || Driver <- [erlang, native]
    ].

unsupported_timestamp_batch_test_() ->
    Point = simple_point(<<"m">>, <<"1">>),
    Ts = #{value => <<"${v}">>, source_precision => ms},
    Write = [Point, Point#{timestamp => Ts}],
    Syntax = emqx_bridge_greptimedb_utils:parse_action_parameters(#{write => Write}, ms),
    Failed = {error, {unrecoverable_error, points_trans_failed}},
    [
        ?_test(begin
            Batch = [{ch, #{v => 1}}, {ch, #{v => Invalid}}, {ch, #{v => 3}}],
            ?assertMatch(
                {ok, [_, {_, [#{timestamp := 1}]}, _, {_, [#{timestamp := 3}]}], [
                    valid, Failed, valid
                ]},
                emqx_bridge_greptimedb_utils:parse_batch_data(
                    <<"c">>, <<"db">>, Batch, Syntax, Driver
                )
            )
        end)
     || Driver <- [erlang, native], Invalid <- [<<3:4>>, [<<3:4>>], #{<<3:4>> => 1}]
    ].

batch_column_conflict_test_() ->
    Point = #{
        measurement => <<"${dst}">>,
        tags => [#{key => <<"site">>, value => <<"${tag}">>}],
        fields => [
            #{key => <<"site">>, type => string, value => <<"${field}">>},
            #{key => <<"v">>, type => integer, value => <<"1">>}
        ]
    },
    Syntax = emqx_bridge_greptimedb_utils:parse_action_parameters(#{write => [Point]}, ms),
    Batch = [
        {ch, #{dst => <<"m">>, tag => <<"A">>}},
        {ch, #{dst => <<"other">>, field => <<"B">>}},
        {ch, #{dst => <<"m">>, field => <<"B">>}},
        {ch, #{dst => <<"m">>}}
    ],
    Failed = {error, {unrecoverable_error, points_trans_failed}},
    [
        ?_assertMatch(
            {ok, [{#{table := <<"other">>}, _}, {#{table := <<"m">>}, _}], [
                Failed, valid, Failed, valid
            ]},
            emqx_bridge_greptimedb_utils:parse_batch_data(<<"c">>, <<"db">>, Batch, Syntax, Driver)
        )
     || Driver <- [erlang, native]
    ].

erlang_custom_time_index_test() ->
    State = #{channels => #{}, ts_column => <<"event_time">>},
    Write = rendered_key_write(<<"${key}">>, <<"1">>),
    {ok, #{channels := #{ch := #{write_syntax := Syntax}}}} =
        emqx_bridge_greptimedb_connector:on_add_channel(
            connector, State, ch, #{parameters => #{write => Write}}
        ),
    Render = fun(Key) ->
        emqx_bridge_greptimedb_utils:data_to_points(#{key => Key}, <<"mydb">>, Syntax, erlang)
    end,
    ?assertEqual(
        {error, [{error, {time_index_conflict, <<"event_time">>}}]}, Render(<<"event_time">>)
    ),
    ?assertMatch({ok, [_]}, Render(<<"greptime_timestamp">>)).

erlang_time_index_collision_test_() ->
    Index = <<"greptime_timestamp">>,
    [Point] = rendered_key_write(<<"v">>, <<"1">>),
    [
        ?_assertEqual(
            {error, [{error, {time_index_conflict, Index}}]},
            render_write_result(erlang, Write, #{})
        )
     || Write <- [
            rendered_key_write(Index, <<"1">>),
            [Point#{tags => [#{key => Index, value => <<"A">>}]}]
        ]
    ].

rendered_key_errors_test_() ->
    [
        ?_assertMatch(
            {error, [{error, {empty_rendered_key, field_key}}]},
            render_write_result(
                erlang,
                rendered_key_write(<<"${payload.key}">>, <<"${payload.value}">>),
                #{payload => #{key => <<>>, value => 1}}
            )
        ),
        ?_assertMatch(
            {error, [
                {error,
                    {duplicate_rendered_key, #{
                        type := field_key,
                        key := <<"same">>
                    }}}
            ]},
            render_write_result(
                erlang,
                duplicate_rendered_key_write(),
                #{payload => #{key1 => <<"same">>, key2 => <<"same">>}}
            )
        )
    ].

rendered_key_write(Key, Value) ->
    [
        #{
            measurement => <<"mqtt">>,
            fields => [
                #{key => Key, type => integer, value => Value}
            ],
            timestamp => false
        }
    ].

duplicate_rendered_key_write() ->
    [
        #{
            measurement => <<"mqtt">>,
            fields => [
                #{key => <<"${payload.key1}">>, type => integer, value => <<"1">>},
                #{key => <<"${payload.key2}">>, type => integer, value => <<"2">>}
            ],
            timestamp => false
        }
    ].

measurement_errors_test_() ->
    [
        ?_assertMatch(
            {error, [{error, missing_measurement}]},
            render_write_result(
                erlang,
                measurement_write(<<"${payload.measurement}">>),
                #{payload => #{}}
            )
        ),
        ?_assertMatch(
            {error, [{error, empty_measurement}]},
            render_write_result(
                erlang,
                measurement_write(<<"${payload.measurement}">>),
                #{payload => #{measurement => <<>>}}
            )
        )
    ].

measurement_write(Measurement) ->
    [
        #{
            measurement => Measurement,
            fields => [
                #{key => <<"value">>, type => integer, value => <<"1">>}
            ],
            timestamp => false
        }
    ].

legacy_write_syntax_rendering_test() ->
    Lines = emqx_bridge_influxdb:to_influx_lines(
        <<"mqtt,clientid=${clientid} value=${payload.value}i ${payload.ts}">>
    ),
    SyntaxLines = emqx_bridge_greptimedb_utils:parse_action_parameters(
        #{write_syntax => Lines}, ns
    ),
    {ok, [{#{table := <<"mqtt">>}, [#{fields := Fields}]}]} =
        emqx_bridge_greptimedb_utils:data_to_points(
            #{
                clientid => <<"client-1">>,
                payload => #{value => 7, ts => 1700000000123}
            },
            <<"mydb">>,
            SyntaxLines,
            erlang
        ),
    ?assertEqual(
        #{value_data => {i64_value, 7}},
        maps:get(<<"value">>, Fields)
    ).

point_contains_only_driver_fields_test() ->
    Lines = emqx_bridge_influxdb:to_influx_lines(<<"mqtt value=1 ${timestamp}">>),
    [Item] = emqx_bridge_greptimedb_utils:parse_action_parameters(
        #{write_syntax => Lines}, ms
    ),
    {ok, [{_, [Point]}]} =
        emqx_bridge_greptimedb_utils:data_to_points(
            #{timestamp => 1_700_000_000_123}, <<"mydb">>, [Item#{internal => secret}], erlang
        ),
    ?assertEqual([fields, tags, timestamp], lists:sort(maps:keys(Point))).

legacy_tag_literal_suffix_keeps_type_test_() ->
    [
        ?_assertEqual(
            #{<<"device">> => #{value_data => {i64_value, 65}}},
            render_legacy_tag(erlang, <<"${payload.tag}i">>, #{tag => 65})
        ),
        ?_assertEqual(
            #{<<"device">> => 65},
            render_legacy_tag(native, <<"${payload.tag}i">>, #{tag => 65})
        )
    ].

legacy_tag_placeholder_suffix_is_text_test_() ->
    Data = #{tag => 65, suffix => <<"i">>},
    [
        ?_assertEqual(
            #{<<"device">> => #{value_data => {string_value, <<"65i">>}}},
            render_legacy_tag(erlang, <<"${payload.tag}${payload.suffix}">>, Data)
        ),
        ?_assertEqual(
            #{<<"device">> => <<"65i">>},
            render_legacy_tag(native, <<"${payload.tag}${payload.suffix}">>, Data)
        )
    ].

render_legacy_tag(DriverType, TagTemplate, Payload) ->
    Lines = emqx_bridge_influxdb:to_influx_lines(
        <<"mqtt,device=", TagTemplate/binary, " value=1 ${timestamp}">>
    ),
    SyntaxLines = emqx_bridge_greptimedb_utils:parse_action_parameters(
        #{write_syntax => Lines}, ms
    ),
    {ok, [{_, [#{tags := Tags}]}]} =
        emqx_bridge_greptimedb_utils:data_to_points(
            #{
                payload => Payload,
                timestamp => 1700000000123
            },
            <<"mydb">>,
            SyntaxLines,
            DriverType
        ),
    Tags.

legacy_tag_from_old_channel_state_keeps_literal_type_test_() ->
    [
        ?_assertEqual(
            #{<<"device">> => #{value_data => {i64_value, 65}}},
            render_old_legacy_tag_state(erlang)
        ),
        ?_assertEqual(
            #{<<"device">> => 65},
            render_old_legacy_tag_state(native)
        )
    ].

render_old_legacy_tag_state(DriverType) ->
    OldSyntaxLines = [
        #{
            measurement => emqx_placeholder:preproc_tmpl(<<"mqtt">>),
            tags => #{
                emqx_placeholder:preproc_tmpl(<<"device">>) =>
                    emqx_placeholder:preproc_tmpl(<<"${payload.tag}i">>)
            },
            fields => #{
                emqx_placeholder:preproc_tmpl(<<"value">>) =>
                    emqx_placeholder:preproc_tmpl(<<"1i">>)
            },
            timestamp => emqx_placeholder:preproc_tmpl(<<"${timestamp}">>),
            precision => {ms, ms}
        }
    ],
    {ok, [{_, [#{tags := Tags}]}]} =
        emqx_bridge_greptimedb_utils:data_to_points(
            #{
                payload => #{tag => 65},
                timestamp => 1700000000123
            },
            <<"mydb">>,
            OldSyntaxLines,
            DriverType
        ),
    Tags.
