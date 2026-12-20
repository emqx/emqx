%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.

-module(emqx_srcip_quota_cli).
-export([cmd/1]).

cmd(["top"]) ->
    lists:foreach(fun({IP, Count}) -> print(IP, Count) end, emqx_srcip_quota_owner:top(10));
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
        fun(Key, Value) -> emqx_ctl:print("~s ~B~n", [Key, Value]) end, emqx_srcip_quota:metrics()
    );
cmd(_) ->
    emqx_ctl:usage([
        {"srcip_quota top", "Ten source IPs with the most connections on this node"},
        {"srcip_quota ip <address>", "Connections from this address on this node"},
        {"srcip_quota counters", "Admission counters since the plugin started on this node"}
    ]).

print(IP, Count) ->
    emqx_ctl:print("~s ~B~n", [inet:ntoa(IP), Count]).
