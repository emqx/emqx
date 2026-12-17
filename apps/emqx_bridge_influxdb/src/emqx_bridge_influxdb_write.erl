%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_bridge_influxdb_write).

-moduledoc """
Structured write templates and tag handling shared by InfluxDB and GreptimeDB.
""".

-include_lib("emqx/include/logger.hrl").

-export([template/1, tags/1, fields/1, render_tags/4, put_field/3]).

-type tags() :: [{emqx_placeholder:tmpl_token(), emqx_placeholder:tmpl_token()}].
-export_type([tags/0]).

template(Value) ->
    Tokens = emqx_placeholder:preproc_tmpl(emqx_utils_conv:bin(Value)),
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

render_tags(Tags, Data, Filter, Encode) ->
    Opts = #{return => rawlist, var_trans => Filter},
    lists:foldl(
        fun({Key, Value}, Acc) ->
            K = emqx_placeholder:proc_tmpl(Key, Data, Opts),
            V = emqx_placeholder:proc_tmpl(Value, Data, Opts),
            case {K, V} of
                {[undefined], _} -> Acc;
                {_, [undefined]} -> Acc;
                {_, []} -> Acc;
                {_, [<<>>]} -> Acc;
                {[], _} -> throw({empty_rendered_key, tag_key});
                {[<<>>], _} -> throw({empty_rendered_key, tag_key});
                {[Name], _} -> put_tag(emqx_utils_conv:bin(Name), V, Encode, Acc)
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
