%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.

-module(emqx_srcip_quota_cli).
-export([cmd/1]).

cmd(["top"]) ->
    top(10);
cmd(["top", Limit]) ->
    case string:to_integer(Limit) of
        {N, []} when N > 0 -> top(N);
        _ -> emqx_ctl:print("Expected a positive number of addresses~n")
    end;
cmd(["ip", Address]) ->
    case inet:parse_address(Address) of
        {ok, IP0} ->
            IP = emqx_srcip_quota_config:normalize(IP0),
            print(IP, emqx_srcip_quota_owner:count(IP));
        {error, _} ->
            emqx_ctl:print("Invalid IP address~n")
    end;
cmd(["counters"]) ->
    emqx_ctl:print("scan_done ~p~n", [emqx_srcip_quota_owner:scan_done()]),
    maps:foreach(
        fun(Key, Value) -> emqx_ctl:print("~s ~B~n", [Key, Value]) end,
        maps:iterator(emqx_srcip_quota:metrics(), ordered)
    );
cmd(_) ->
    emqx_ctl:usage([
        {"srcip_quota top [N]", "Source IPs with the most connections on this node (default 10)"},
        {"srcip_quota ip <address>", "Connections from this address on this node"},
        {"srcip_quota counters", "Admission counters since the plugin started on this node"}
    ]).

top(N) ->
    lists:foreach(fun({IP, Count}) -> print(IP, Count) end, emqx_srcip_quota_owner:top(N)).

print(IP, Count) ->
    emqx_ctl:print("~s ~B~n", [inet:ntoa(IP), Count]).
