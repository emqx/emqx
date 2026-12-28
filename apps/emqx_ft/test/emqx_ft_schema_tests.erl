%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%
%% Licensed under the Apache License, Version 2.0 (the "License");
%% you may not use this file except in compliance with the License.
%% You may obtain a copy of the License at
%%
%%     http://www.apache.org/licenses/LICENSE-2.0
%%
%% Unless required by applicable law or agreed to in writing, software
%% distributed under the License is distributed on an "AS IS" BASIS,
%% WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
%% See the License for the specific language governing permissions and
%% limitations under the License.
%%--------------------------------------------------------------------

-module(emqx_ft_schema_tests).

-include_lib("eunit/include/eunit.hrl").

%% `user_data' is returned as the client sent it, and survives an encode/decode round trip.
user_data_round_trip_test_() ->
    [
        {
            binary_to_list(Json),
            ?_test(begin
                {ok, Meta} = decode(<<"user_data">>, Json),
                ?assertEqual(#{name => "a", user_data => Expected}, Meta),
                Encoded = emqx_utils_json:encode(emqx_ft:encode_filemeta(Meta)),
                ?assertEqual({ok, Meta}, emqx_ft:decode_filemeta(Encoded))
            end)
        }
     || {Json, Expected} <- [
            {<<"\"some text\"">>, <<"some text">>},
            {<<"\"\"">>, <<>>},
            {<<"\"123\"">>, <<"123">>},
            {<<"\"[1, 2]\"">>, <<"[1, 2]">>},
            {<<"\"true\"">>, <<"true">>},
            {<<"123">>, 123},
            {<<"1.5">>, 1.5},
            {<<"false">>, false},
            {<<"[]">>, []},
            {<<"[97, 98]">>, [97, 98]},
            {<<"[\"a\", {\"b\": null}]">>, [<<"a">>, #{<<"b">> => null}]},
            {<<"{\"a\": [1, \"x\"]}">>, #{<<"a">> => [1, <<"x">>]}}
        ]
    ].

user_data_null_test() ->
    ?assertEqual({ok, #{name => "a"}}, decode(<<"user_data">>, <<"null">>)).

integer_fields_test_() ->
    [
        {
            binary_to_list(<<Field/binary, " ", Json/binary>>),
            ?_assertEqual(
                {ok, #{name => "a", binary_to_existing_atom(Field) => Expected}},
                decode(Field, Json)
            )
        }
     || Field <- integer_fields(),
        {Json, Expected} <- [
            {<<"100">>, 100},
            {<<"\"100\"">>, 100},
            {<<"\" 100 \"">>, 100}
        ]
    ].

integer_fields_invalid_test_() ->
    [
        {
            binary_to_list(<<Field/binary, " ", Json/binary>>),
            ?_assertMatch({error, {invalid_filemeta, [_]}}, decode(Field, Json))
        }
     || Field <- integer_fields(),
        Json <- [
            <<"-1">>,
            <<"1.0">>,
            <<"true">>,
            <<"\"\"">>,
            <<"\"text\"">>,
            <<"\"1.0\"">>,
            <<"\"16#ff\"">>,
            <<"\"1 2\"">>,
            <<"[]">>,
            <<"[52, 50]">>,
            <<"{}">>
        ]
    ].

integer_fields() ->
    [<<"size">>, <<"expire_at">>, <<"segments_ttl">>].

decode(Field, Json) ->
    emqx_ft:decode_filemeta(<<"{\"name\": \"a\", \"", Field/binary, "\": ", Json/binary, "}">>).
