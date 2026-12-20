%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.

-module(emqx_srcip_quota_app).
-behaviour(application).
-emqx_plugin(?MODULE).
-export([start/2, prep_stop/1, stop/1, on_config_changed/2, on_health_check/1]).

start(_, _) ->
    maybe
        ok ?= emqx_srcip_quota_config:load(),
        {ok, Sup} ?= emqx_srcip_quota_sup:start_link(),
        emqx_ctl:register_command(srcip_quota, {emqx_srcip_quota_cli, cmd}),
        {ok, Sup}
    end.

prep_stop(State) ->
    ok = emqx_srcip_quota:unhook(),
    emqx_ctl:unregister_command(srcip_quota),
    State.

stop(_) ->
    persistent_term:erase(emqx_srcip_quota_config),
    ok.

on_config_changed(_Old, New) ->
    emqx_srcip_quota_config:update(New).

on_health_check(_) ->
    case emqx_srcip_quota_owner:scan_done() of
        true -> ok;
        false -> {error, <<"Source IP counts unavailable or rebuilding">>}
    end.
