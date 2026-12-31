%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.

-module(emqx_srcip_quota_sup).
-behaviour(supervisor).
-export([start_link/0, init/1]).

start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

init([]) ->
    Owner = emqx_srcip_quota_owner,
    ets:new(emqx_srcip_quota_metrics, [named_table, public, {write_concurrency, true}]),
    {ok, {#{intensity => 10, period => 10}, [#{id => Owner, start => {Owner, start_link, []}}]}}.
