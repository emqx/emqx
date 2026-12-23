%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.

-module(emqx_client_activity_log_sup).

-behaviour(supervisor).

-export([start_link/0]).
-export([init/1]).

start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

init([]) ->
    Writer = #{
        id => emqx_client_activity_log_writer,
        start => {emqx_client_activity_log_writer, start_link, []},
        restart => permanent,
        shutdown => 5_000,
        type => worker
    },
    {ok, {#{strategy => one_for_one, intensity => 10, period => 10}, [Writer]}}.
