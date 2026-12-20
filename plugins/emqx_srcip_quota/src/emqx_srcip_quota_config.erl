%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.

-module(emqx_srcip_quota_config).
-define(DEFAULTS, {100, [], connack, 1000}).

-export([load/0, update/1, limit/1, rejection/0, timeout/0, normalize/1]).

load() ->
    {ok, Vsn} = application:get_key(emqx_srcip_quota, vsn),
    update(emqx_plugins:get_config("emqx_srcip_quota-" ++ Vsn, #{})).

update(Raw) when is_map(Raw) ->
    try
        Default = maps:get(<<"max_connections">>, Raw, 100),
        require(is_integer(Default) andalso Default > 0, invalid_max_connections),
        Timeout = maps:get(<<"call_timeout_ms">>, Raw, 1000),
        require(
            is_integer(Timeout) andalso Timeout > 0 andalso Timeout =< 5000,
            invalid_call_timeout_ms
        ),
        Rejection = rejection(maps:get(<<"rejection">>, Raw, <<"connack">>)),
        AllowList = maps:get(<<"allow_list">>, Raw, []),
        require(is_list(AllowList), invalid_allow_list),
        Rules = lists:map(fun rule/1, AllowList),
        require(length(Rules) =:= length(lists:ukeysort(1, Rules)), duplicate_cidr),
        Sorted = lists:reverse(lists:keysort(1, Rules)),
        persistent_term:put(?MODULE, {Default, Sorted, Rejection, Timeout})
    catch
        throw:Reason -> {error, Reason}
    end;
update(_) ->
    {error, invalid_config}.

require(true, _) -> ok;
require(false, Reason) -> throw(Reason).

rule(#{<<"cidr">> := Text, <<"max_connections">> := Max}) when
    is_binary(Text), is_integer(Max), Max >= 0
->
    try
        [Addr | Suffix] = binary:split(Text, <<"/">>, [global]),
        {ok, IP} = inet:parse_strict_address(binary_to_list(Addr)),
        true = IP =:= normalize(IP),
        Bits = address_bits(IP),
        Width = bit_size(Bits),
        Prefix =
            case Suffix of
                [] -> Width;
                [Len] -> binary_to_integer(Len)
            end,
        true = Prefix >= 0 andalso Prefix =< Width,
        <<Network:Prefix/bitstring, 0:(Width - Prefix)>> = Bits,
        {{Prefix, Width, Network}, Max}
    catch
        error:_ -> throw({invalid_cidr, Text})
    end;
rule(_) ->
    throw(invalid_allow_list_entry).

limit(IP) ->
    {Default, Rules, _, _} = persistent_term:get(?MODULE, ?DEFAULTS),
    case Rules of
        [] -> Default;
        _ -> limit(address_bits(IP), Rules, Default)
    end.

limit(_Bits, [], Default) ->
    Default;
limit(Bits, [{{Prefix, Width, Network}, Max} | Rest], Default) ->
    case Bits of
        <<Network:Prefix/bitstring, _/bitstring>> when bit_size(Bits) =:= Width -> Max;
        _ -> limit(Bits, Rest, Default)
    end.

address_bits({A, B, C, D}) -> <<A, B, C, D>>;
address_bits({A, B, C, D, E, F, G, H}) -> <<A:16, B:16, C:16, D:16, E:16, F:16, G:16, H:16>>.

timeout() -> element(4, persistent_term:get(?MODULE, ?DEFAULTS)).

rejection() -> element(3, persistent_term:get(?MODULE, ?DEFAULTS)).
rejection(<<"connack">>) ->
    connack;
rejection(<<"tarpit">>) ->
    require(
        code:ensure_loaded(emqx_banned_tarpit) =:= {module, emqx_banned_tarpit} andalso
            erlang:function_exported(emqx_banned_tarpit, admit, 0),
        unsupported_tarpit
    ),
    tarpit;
rejection(_) ->
    throw(invalid_rejection).

normalize(IP = {0, 0, 0, 0, 0, 16#ffff, _, _}) -> inet:ipv4_mapped_ipv6_address(IP);
normalize(IP) -> IP.
