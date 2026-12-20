%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.

-module(emqx_srcip_quota).
-include_lib("emqx/include/emqx_hooks.hrl").
-include_lib("emqx/include/emqx_cm.hrl").
-include_lib("emqx/include/emqx_mqtt.hrl").
-export([hook/0, unhook/0, connect/2, connected/2, disconnected/3, metrics/0, counts_peer/2]).

-define(OWNER, emqx_srcip_quota_owner).
-define(HOOKS, [
    {'client.connected', connected},
    {'client.disconnected', disconnected},
    {'client.connect', connect}
]).

hook() ->
    lists:foreach(
        fun({H, F}) -> ok = emqx_hooks:put(H, {?MODULE, F, []}, ?HP_NODE_REBALANCE - 1) end, ?HOOKS
    ).

unhook() ->
    lists:foreach(fun({H, F}) -> ok = emqx_hooks:del(H, {?MODULE, F, []}) end, ?HOOKS).

counts_peer(Mod, IP) ->
    lists:member(Mod, ?CHAN_CONN_MODULES) andalso inet:is_ip_address(IP).

connect(#{peername := {IP, _}, conn_mod := Mod} = Info, _Props) ->
    case counts_peer(Mod, IP) of
        true -> admit(emqx_srcip_quota_config:normalize(IP), Info);
        false -> ok
    end;
connect(_, _) ->
    ok.

admit(IP, Info) ->
    try gen_server:call(?OWNER, {admit, IP}, emqx_srcip_quota_config:timeout()) of
        allow -> inc(accepted);
        reject -> reject(Info)
    catch
        exit:{timeout, _} -> fail_open(IP, fail_open_timeout);
        exit:_ -> fail_open(IP, fail_open_unavailable)
    end.

fail_open(IP, Cause) ->
    gen_server:cast(?OWNER, {connected, self(), IP}),
    inc(Cause).

reject(Info) ->
    inc(rejected),
    case try_tarpit(Info) of
        {ok, Delay} ->
            inc(tarpitted),
            {stop, {error, {tarpit, Delay}}};
        false ->
            {stop, {error, ?RC_QUOTA_EXCEEDED}}
    end.

try_tarpit(#{socktype := quic}) ->
    false;
try_tarpit(_) ->
    try
        emqx_banned_tarpit:admit()
    catch
        _:_ -> false
    end.

connected(_, #{peername := {IP, _}, conn_mod := Mod}) ->
    case counts_peer(Mod, IP) of
        true -> gen_server:cast(?OWNER, {connected, self(), emqx_srcip_quota_config:normalize(IP)});
        false -> ok
    end;
connected(_, _) ->
    ok.

%% Zero expiry shuts the channel down with its socket. Its monitor releases the slot.
disconnected(_, _, #{expiry_interval := 0}) ->
    ok;
disconnected(_, _, #{conn_mod := Mod}) ->
    case lists:member(Mod, ?CHAN_CONN_MODULES) of
        true -> gen_server:cast(?OWNER, {disconnected, self()});
        false -> ok
    end;
disconnected(_, _, _) ->
    ok.

inc(Key) ->
    try ets:update_counter(emqx_srcip_quota_metrics, Key, 1, {Key, 0}) of
        _ -> ok
    catch
        error:badarg -> ok
    end.

metrics() ->
    maps:from_list([
        {K, ets:lookup_element(emqx_srcip_quota_metrics, K, 2, 0)}
     || K <- [accepted, rejected, tarpitted, fail_open_timeout, fail_open_unavailable]
    ]).
