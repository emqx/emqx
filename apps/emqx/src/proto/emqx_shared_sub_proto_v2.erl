%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_shared_sub_proto_v2).

-behaviour(emqx_bpapi).

-include("bpapi.hrl").

-export([introduced_in/0, dead_pids/2]).

introduced_in() ->
    "6.0.6, 6.1.7, 6.2.5, 6.3.5, 7.0.0".

-spec dead_pids(node(), [pid()]) -> [pid()] | {badrpc, term()}.
dead_pids(Node, Pids) ->
    rpc:call(Node, emqx_shared_sub, dead_pids, [Pids], 5_000).
