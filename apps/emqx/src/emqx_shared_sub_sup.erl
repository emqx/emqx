%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_shared_sub_sup).

-behaviour(supervisor).

-export([start_link/0, init/1]).

start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

init([]) ->
    %% NOTE
    %% `emqx_shared_sub` server owns the local subscription tables.
    %% Mark it significant so its termination propagates to `emqx_broker_sup`.
    SharedSub = #{
        id => shared_sub,
        start => {emqx_shared_sub, start_link, []},
        restart => temporary,
        significant => true,
        type => worker,
        modules => [emqx_shared_sub]
    },
    SharedSubPostStart = #{
        id => shared_sub_post_start,
        start => {emqx_shared_sub, post_start, []},
        restart => transient,
        shutdown => brutal_kill,
        type => worker
    },
    Flags = #{
        strategy => one_for_one,
        intensity => 10,
        period => 100,
        auto_shutdown => any_significant
    },
    Children = [SharedSub, SharedSubPostStart | emqx_shared_sub:child_specs()],
    {ok, {Flags, Children}}.
