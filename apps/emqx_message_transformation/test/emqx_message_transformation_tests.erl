%%--------------------------------------------------------------------
%% Copyright (c) 2024-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_message_transformation_tests).

-include_lib("eunit/include/eunit.hrl").

-define(TRANSFORMATIONS_PATH, "message_transformation.transformations").

%%------------------------------------------------------------------------------
%% Helper fns
%%------------------------------------------------------------------------------

bin(X) -> emqx_utils_conv:bin(X).

parse_and_check(InnerConfigs) ->
    RootBin = <<"message_transformation">>,
    InnerBin = <<"transformations">>,
    RawConf = #{RootBin => #{InnerBin => InnerConfigs}},
    #{RootBin := #{InnerBin := Checked}} = hocon_tconf:check_plain(
        emqx_message_transformation_schema,
        RawConf,
        #{
            required => false,
            atom_key => false,
            make_serializable => false
        }
    ),
    Checked.

transformation(Name, Operations) ->
    transformation(Name, Operations, _Overrides = #{}).

transformation(Name, Operations0, Overrides) ->
    Operations = lists:map(fun normalize_operation/1, Operations0),
    Default = #{
        <<"tags">> => [<<"some">>, <<"tags">>],
        <<"description">> => <<"my transformation">>,
        <<"enable">> => true,
        <<"name">> => Name,
        <<"topics">> => [<<"t/+">>],
        <<"failure_action">> => <<"drop">>,
        <<"log_failure">> => #{<<"level">> => <<"warning">>},
        <<"payload_decoder">> => #{<<"type">> => <<"json">>},
        <<"payload_encoder">> => #{<<"type">> => <<"json">>},
        <<"operations">> => Operations
    },
    emqx_utils_maps:deep_merge(Default, Overrides).

normalize_operation({K, V}) ->
    #{<<"key">> => bin(K), <<"value">> => bin(V)};
normalize_operation(#{} = Operation) ->
    Operation.

dummy_operation() ->
    topic_operation(<<"concat([topic, '/', payload.t])">>).

topic_operation(VariformExpr) ->
    operation(topic, VariformExpr).

operation(Key, VariformExpr) ->
    {Key, VariformExpr}.

%%------------------------------------------------------------------------------
%% Test cases
%%------------------------------------------------------------------------------

%% Config import serializes the raw fields before validating them.
topics_after_serialization_test() ->
    Root = <<"message_transformation">>,
    Inner = <<"transformations">>,
    Topics = <<"topics">>,
    Normalize = fun(Input, Opts) ->
        Field = transformation(<<"foo">>, [dummy_operation()], #{Topics => Input}),
        Raw = #{Root => #{Inner => [Field]}},
        #{Root := #{Inner := [Normalized]}} = hocon_tconf:check_plain(
            emqx_message_transformation_schema, Raw, Opts, [Root]
        ),
        Normalized
    end,
    Modes = [
        #{partial => true, make_serializable => true},
        #{required => false, make_serializable => true}
    ],
    lists:foreach(
        fun(Opts) ->
            Empty = Normalize([], Opts),
            ?assertEqual([], maps:get(Topics, Empty)),
            ?assertThrow(
                {_Schema, [
                    #{
                        reason := <<"at least one topic filter must be defined">>,
                        value := [],
                        kind := validation_error
                    }
                ]},
                parse_and_check([Empty])
            ),
            ?assertMatch(
                [#{Topics := [<<"t/+">>]}],
                parse_and_check([Normalize(<<"t/+">>, Opts)])
            ),
            ?assertMatch(
                [#{Topics := [<<"t/+">>, <<"x/#">>]}],
                parse_and_check([Normalize([<<"t/+">>, <<"x/#">>], Opts)])
            )
        end,
        Modes
    ).

operation_key_wrong_type_test_() ->
    CommonInputs = [
        42,
        true,
        #{<<"x">> => 1},
        [],
        [42],
        [<<>>],
        [<<"payload">>, 42],
        [<<"badroot">>],
        [<<"user_property">>],
        [<<"payload">>, <<"a.b">>]
    ],
    AllModes = [
        #{partial => true, make_serializable => true},
        #{required => false, make_serializable => true},
        #{required => false, make_serializable => false}
    ],
    RawOnlyModes = [
        #{partial => true, make_serializable => true},
        #{required => false, make_serializable => false}
    ],
    Cases =
        [{Key, Opts} || Key <- CommonInputs, Opts <- AllModes] ++
            [{[<<"payload">>, <<"x">>], Opts} || Opts <- RawOnlyModes],
    [
        {
            lists:flatten(io_lib:format("invalid key ~p with ~p", [Key, Opts])),
            ?_assertThrow(
                {emqx_message_transformation_schema, [
                    #{
                        kind := validation_error,
                        path := ?TRANSFORMATIONS_PATH ".1.operations.1.key",
                        reason := #{expected := <<"string">>}
                    }
                ]},
                check_operation_key(Key, Opts)
            )
        }
     || {Key, Opts} <- Cases
    ].

operation_key_serialization_test() ->
    PartialOpts = #{partial => true, make_serializable => true},
    SerializeOpts = #{required => false, make_serializable => true},
    Keys = [
        <<"payload">>,
        <<"payload.x">>,
        <<"qos">>,
        <<"retain">>,
        <<"topic">>,
        <<"user_property.k">>
    ],
    lists:foreach(
        fun(Key) ->
            Parts = check_operation_key(Key, #{make_serializable => false}),
            ?assertEqual(Key, check_operation_key(Key, PartialOpts)),
            ?assertEqual(Key, check_operation_key(Key, SerializeOpts)),
            ?assertEqual(Key, check_operation_key(Parts, SerializeOpts)),
            ?assertEqual(Key, check_operation_key(Parts, SerializeOpts#{partial => false})),
            ?assertEqual(Key, serialize_operation_key(Parts))
        end,
        Keys
    ).

check_operation_key(Key, Opts) ->
    Root = <<"message_transformation">>,
    Inner = <<"transformations">>,
    Operation = #{<<"key">> => Key, <<"value">> => <<"1">>},
    Raw = #{Root => #{Inner => [transformation(<<"foo">>, [Operation])]}},
    #{Root := #{Inner := [#{<<"operations">> := [#{<<"key">> := Checked}]}]}} =
        hocon_tconf:check_plain(emqx_message_transformation_schema, Raw, Opts, [Root]),
    Checked.

serialize_operation_key(Parts) ->
    Root = <<"message_transformation">>,
    Inner = <<"transformations">>,
    Operation = #{<<"key">> => Parts, <<"value">> => <<"1">>},
    Parsed = #{Root => #{Inner => [transformation(<<"foo">>, [Operation])]}},
    #{Root := #{Inner := [#{<<"operations">> := [#{<<"key">> := Serialized}]}]}} =
        hocon_tconf:make_serializable(emqx_message_transformation_schema, Parsed, #{}),
    Serialized.

schema_test_() ->
    [
        {"topics is always a list 1",
            ?_assertMatch(
                [#{<<"topics">> := [<<"t/1">>]}],
                parse_and_check([
                    transformation(
                        <<"foo">>,
                        [dummy_operation()],
                        #{<<"topics">> => <<"t/1">>}
                    )
                ])
            )},
        {"topics is always a list 2",
            ?_assertMatch(
                [#{<<"topics">> := [<<"t/1">>]}],
                parse_and_check([
                    transformation(
                        <<"foo">>,
                        [dummy_operation()],
                        #{<<"topics">> => [<<"t/1">>]}
                    )
                ])
            )},
        {"topics must be non-empty",
            ?_assertThrow(
                {_Schema, [
                    #{
                        reason := <<"at least one topic filter must be defined", _/binary>>,
                        value := [],
                        kind := validation_error
                    }
                ]},
                parse_and_check([
                    transformation(<<"foo">>, [dummy_operation()], #{<<"topics">> => []})
                ])
            )},
        {"names are unique",
            ?_assertThrow(
                {_Schema, [
                    #{
                        reason := <<"duplicated name:", _/binary>>,
                        path := ?TRANSFORMATIONS_PATH,
                        kind := validation_error
                    }
                ]},
                parse_and_check([
                    transformation(<<"foo">>, [dummy_operation()]),
                    transformation(<<"foo">>, [dummy_operation()])
                ])
            )},
        {"operations may be empty",
            ?_assertMatch(
                [#{<<"operations">> := []}],
                parse_and_check([
                    transformation(
                        <<"foo">>,
                        []
                    )
                ])
            )},
        {"operation key is required",
            ?_assertThrow(
                {_Schema, [
                    #{
                        reason := required_field,
                        path := ?TRANSFORMATIONS_PATH ".1.operations.1.key",
                        kind := validation_error
                    }
                ]},
                parse_and_check([transformation(<<"foo">>, [#{<<"value">> => <<"1">>}])])
            )},
        {"operation value is required",
            ?_assertThrow(
                {_Schema, [
                    #{
                        reason := required_field,
                        path := ?TRANSFORMATIONS_PATH ".1.operations.1.value",
                        kind := validation_error
                    }
                ]},
                parse_and_check([transformation(<<"foo">>, [#{<<"key">> => <<"payload.x">>}])])
            )},
        {"operation key must be non-empty",
            ?_assertThrow(
                {_Schema, [
                    #{
                        reason := #{reason := <<"key must be non-empty">>},
                        path := ?TRANSFORMATIONS_PATH ".1.operations.1.key",
                        kind := validation_error
                    }
                ]},
                parse_and_check([transformation(<<"foo">>, [operation(<<"">>, <<"1">>)])])
            )},
        {"operation key path is parsed",
            ?_assertMatch(
                [#{<<"operations">> := [#{<<"key">> := [<<"payload">>, <<"x">>]}]}],
                parse_and_check([transformation(<<"foo">>, [operation(<<"payload.x">>, <<"1">>)])])
            )},
        {"bogus check type: decoder",
            ?_assertThrow(
                {_Schema, [
                    #{
                        expected := <<"none", _/binary>>,
                        kind := validation_error,
                        field_name := type
                    }
                ]},
                parse_and_check([
                    transformation(<<"foo">>, [dummy_operation()], #{
                        <<"payload_decoder">> => #{<<"type">> => <<"foo">>}
                    })
                ])
            )},
        {"bogus check type: encoder",
            ?_assertThrow(
                {_Schema, [
                    #{
                        expected := <<"none", _/binary>>,
                        kind := validation_error,
                        field_name := type
                    }
                ]},
                parse_and_check([
                    transformation(<<"foo">>, [dummy_operation()], #{
                        <<"payload_encoder">> => #{<<"type">> => <<"foo">>}
                    })
                ])
            )}
    ].

%% Variform expressions containing non-ASCII unicode characters should not
%% crash prettify_operation/1.  emqx_variform:compile/1 stores the expression
%% as a unicode codepoint list, and emqx_variform:decompile/1 returns it as-is.
%% iolist_to_binary/1 cannot handle codepoints > 255, so prettify_operation
%% must use unicode:characters_to_binary/1 instead.
prettify_unicode_operation_test() ->
    Expr = <<"concat(['你好世界'])"/utf8>>,
    {ok, Compiled} = emqx_variform:compile(Expr),
    Operation = #{key => [<<"payload">>, <<"msg">>], value => Compiled},
    Result = emqx_message_transformation:prettify_operation(Operation),
    ?assertMatch(#{key := <<"payload.msg">>, value := <<"concat(['你好世界'])"/utf8>>}, Result).

invalid_names_test_() ->
    [
        {InvalidName,
            ?_assertThrow(
                {_Schema, [
                    #{
                        kind := validation_error,
                        path := "message_transformation.transformations.1.name"
                    }
                ]},
                parse_and_check([transformation(InvalidName, [dummy_operation()])])
            )}
     || InvalidName <- [
            <<"">>,
            <<"_name">>,
            <<"name$">>,
            <<"name!">>,
            <<"some name">>,
            <<"nãme"/utf8>>,
            <<"test_哈哈"/utf8>>,
            %% long name
            binary:copy(<<"a">>, 256)
        ]
    ].
