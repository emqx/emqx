%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_shared_sub_proto_v2).

-behaviour(emqx_bpapi).

-include("bpapi.hrl").

-export([introduced_in/0, members_of/2]).

introduced_in() ->
    "6.3.4".

-spec members_of([node()], node()) -> emqx_rpc:erpc_multicall([tuple()]).
members_of(Nodes, Owner) ->
    erpc:multicall(Nodes, emqx_shared_sub, members_of, [Owner], 5_000).
