%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_bridge_influxdb_write).

-moduledoc """
Structured point templates, rendering and value parsing shared by InfluxDB and GreptimeDB.
""".

-include_lib("emqx/include/logger.hrl").

-export([
    point/3,
    legacy_missing_timestamp/1,
    template/1,
    render_measurement/2,
    render_tags/3,
    render_field/3,
    put_field/3,
    render_text/1,
    bin/1,
    data_filter/1,
    parse_boolean/1,
    is_float_literal/1
]).

-type tags() :: [{emqx_placeholder:tmpl_token(), emqx_placeholder:tmpl_token()}].
-export_type([tags/0]).

point(Point, TargetPrecision, {Timestamp, SourcePrecision, MissingTimestamp}) ->
    #{
        measurement => {structured, template(maps:get(measurement, Point))},
        tags => tags(maps:get(tags, Point, [])),
        fields => fields(maps:get(fields, Point)),
        timestamp => Timestamp,
        missing_timestamp => MissingTimestamp,
        precision => {SourcePrecision, TargetPrecision}
    }.

%% Legacy syntax treats ${timestamp} and an omitted timestamp alike.
legacy_missing_timestamp(undefined) -> default;
legacy_missing_timestamp("${timestamp}") -> default;
legacy_missing_timestamp(<<"${timestamp}">>) -> default;
legacy_missing_timestamp(_) -> error.

template(Value) ->
    Tokens = emqx_placeholder:preproc_tmpl(bin(Value)),
    case Tokens of
        [] -> Tokens;
        [_] -> Tokens;
        _ -> throw({mixed_structured_template, Value})
    end.

%% Preserve configuration order when different templates render to the same key.
-spec tags([map()]) -> tags().
tags(Tags) ->
    [{template(Key), template(Value)} || #{key := Key, value := Value} <:- Tags].

fields(Fields) ->
    maps:from_list([
        {template(Key), {typed, Type, template(Value)}}
     || #{key := Key, type := Type, value := Value} <:- Fields
    ]).

render_measurement(Tmpl, Data) ->
    Parts = render(Tmpl, Data),
    case {lists:member(undefined, Parts), render_text(Parts)} of
        {true, _} -> throw(missing_measurement);
        {false, <<>>} -> throw(empty_measurement);
        {false, Name} -> Name
    end.

render_field(Key, Value, Data) ->
    K = render(Key, Data),
    V = render(Value, Data),
    case lists:member(undefined, K) orelse lists:member(undefined, V) of
        true -> skip;
        false -> {render_text(K), V}
    end.

render(Tmpl, Data) ->
    emqx_placeholder:proc_tmpl(Tmpl, Data, #{return => rawlist, var_trans => fun data_filter/1}).

render_tags(Tags, Data, Encode) ->
    lists:foldl(
        fun({Key, Value}, Acc) ->
            case render_field(Key, Value, Data) of
                skip -> Acc;
                {_, []} -> Acc;
                {_, [<<>>]} -> Acc;
                {<<>>, _} -> throw({empty_rendered_key, tag_key});
                {Name, V} -> put_tag(Name, V, Encode, Acc)
            end
        end,
        #{},
        Tags
    ).

put_tag(Key, Values, Encode, Acc) ->
    Value = Encode(Key, Values),
    case maps:is_key(Key, Acc) of
        true ->
            ?SLOG_THROTTLE(warning, #{
                msg => duplicate_rendered_tag_key,
                tag_key => Key,
                resolution => keep_last_non_empty_value
            });
        false ->
            ok
    end,
    Acc#{Key => Value}.

put_field(<<>>, _Value, _Acc) ->
    throw({empty_rendered_key, field_key});
put_field(Key, _Value, Acc) when is_map_key(Key, Acc) ->
    throw({duplicate_rendered_key, #{type => field_key, key => Key}});
put_field(Key, Value, Acc) ->
    Acc#{Key => Value}.

render_text([Value]) ->
    bin(Value);
render_text(Values) when is_list(Values) ->
    iolist_to_binary([bin(Value) || Value <- Values]).

bin(Data) when is_list(Data) ->
    case io_lib:printable_unicode_list(Data) of
        true -> unicode:characters_to_binary(Data);
        false -> emqx_utils_conv:bin(Data)
    end;
bin(Data) ->
    emqx_utils_conv:bin(Data).

data_filter(undefined) -> undefined;
data_filter(Number) when is_number(Number) -> Number;
data_filter(Bool) when is_boolean(Bool) -> Bool;
data_filter(Data) -> bin(Data).

parse_boolean(true) ->
    {ok, true};
parse_boolean(false) ->
    {ok, false};
parse_boolean(Value) when is_binary(Value) ->
    try
        case string:lowercase(Value) of
            <<"true">> -> {ok, true};
            <<"t">> -> {ok, true};
            <<"false">> -> {ok, false};
            <<"f">> -> {ok, false};
            _ -> error
        end
    catch
        error:_ -> error
    end;
parse_boolean(_Value) ->
    error.

is_float_literal(Value) ->
    re:run(
        Value,
        <<"^[+-]?(?:[0-9]+(?:\\.[0-9]*)?|\\.[0-9]+)(?:[eE][+-]?[0-9]+)?$">>,
        [{capture, none}]
    ) =:= match.
