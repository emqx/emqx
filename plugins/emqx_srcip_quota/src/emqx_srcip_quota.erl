%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.

-module(emqx_srcip_quota).
-include_lib("emqx/include/emqx_hooks.hrl").
-include_lib("emqx/include/emqx_mqtt.hrl").
-export([hook/0, unhook/0, connect/2, connected/2, disconnected/3, metrics/0]).

-define(IS_MQTT(Mod),
    (Mod =:= emqx_connection orelse Mod =:= emqx_socket_connection orelse
        Mod =:= emqx_ws_connection)
).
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

connect(#{peername := {Addr, _}, conn_mod := Mod} = Info, _Props) when ?IS_MQTT(Mod) ->
    IP = emqx_srcip_quota_config:normalize(Addr),
    try gen_server:call(?OWNER, {admit, IP}, emqx_srcip_quota_config:timeout()) of
        allow -> inc(accepted);
        Mode -> reject(Mode, Info)
    catch
        exit:{timeout, _} -> fail_open(IP, fail_open_timeout);
        exit:_ -> fail_open(IP, fail_open_unavailable)
    end;
connect(_, _) ->
    ok.

fail_open(IP, Cause) ->
    gen_server:cast(?OWNER, {connected, self(), IP}),
    inc(Cause).

reject(Mode, Info) ->
    inc(rejected),
    case
        Mode =:= tarpit andalso maps:get(socktype, Info, undefined) =/= quic andalso
            emqx_banned_tarpit:admit()
    of
        {ok, Delay} ->
            inc(tarpitted),
            {stop, {error, {tarpit, Delay}}};
        false ->
            {stop, {error, ?RC_QUOTA_EXCEEDED}}
    end.

connected(_, #{peername := {IP, _}, conn_mod := Mod}) when ?IS_MQTT(Mod) ->
    gen_server:cast(?OWNER, {connected, self(), emqx_srcip_quota_config:normalize(IP)});
connected(_, _) ->
    ok.

disconnected(_, _, #{conn_mod := Mod}) when ?IS_MQTT(Mod) ->
    gen_server:cast(?OWNER, {disconnected, self()});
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
