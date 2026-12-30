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
    convert_message/1,
    render/2,
    render_timestamp/3,
    render_measurement/2,
    render_tags/3,
    render_field/3,
    put_field/3,
    render_text/1,
    bin/1,
    legacy_bin/1,
    format_float/2,
    data_filter/1,
    parse_boolean/1,
    parse_float/1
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

%% Rule results may contain non-byte-aligned bitstrings, either directly
%% or inside a list or map that needs JSON encoding.
convert_message(Convert) ->
    try
        Convert()
    catch
        error:{Kind, _Value} when
            Kind =:= invalid_bin;
            Kind =:= invalid_ejson;
            Kind =:= invalid_object_member_key
        ->
            {error, [{error, {unsupported_placeholder_value, Kind}}]}
    end.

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
    emqx_placeholder:proc_tmpl(Tmpl, Data, #{return => rawlist, var_trans => fun structured_value/1}).

structured_value(null) -> undefined;
structured_value(Value) -> data_filter(Value).

render_timestamp(#{measurement := {structured, _}, timestamp := Tmpl}, Data, _LegacyFilter) ->
    render(Tmpl, Data);
render_timestamp(#{timestamp := Tmpl}, Data, LegacyFilter) ->
    emqx_placeholder:proc_tmpl(Tmpl, Data, #{return => rawlist, var_trans => LegacyFilter}).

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
    legacy_bin(Data).

legacy_bin(Value) when is_float(Value) ->
    %% Match emqx_utils_conv:number_to_binary/1 for ordinary placeholders.
    format_float(Value, 10);
legacy_bin(Data) ->
    emqx_utils_conv:bin(Data).

%% Fixed-point formatting has a size limit even for finite float64 values.
format_float(Value, Decimals) ->
    try float_to_binary(Value, [{decimals, Decimals}, compact]) of
        Text -> Text
    catch
        error:badarg -> float_to_binary(Value, [short])
    end.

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

%% Check the float64 range while keeping the original digits for line protocol.
%% Erlang needs a decimal point even for "1e3". InfluxDB accepts "1e3" but
%% requires digits on both sides of a decimal point when one is present.
parse_float(Value) ->
    Pattern =
        ~B"""
        ^([+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+))([eE][+-]?[0-9]+)?\z
        """,
    case re:run(Value, Pattern, [{capture, [1, 2], binary}]) of
        {match, [Mantissa, Exponent]} ->
            Text = normalize_decimal(Mantissa),
            Decimal =
                case binary:match(Text, <<".">>) of
                    nomatch -> <<Text/binary, ".0">>;
                    _ -> Text
                end,
            try
                Float = binary_to_float(<<Decimal/binary, Exponent/binary>>),
                {ok, Float, <<Text/binary, Exponent/binary>>}
            catch
                error:badarg -> error
            end;
        nomatch ->
            error
    end.

normalize_decimal(<<".", Rest/binary>>) ->
    <<"0.", Rest/binary>>;
normalize_decimal(<<Sign, ".", Rest/binary>>) when Sign =:= $-; Sign =:= $+ ->
    <<Sign, "0.", Rest/binary>>;
normalize_decimal(Value) ->
    case binary:last(Value) of
        $. -> <<Value/binary, "0">>;
        _ -> Value
    end.
