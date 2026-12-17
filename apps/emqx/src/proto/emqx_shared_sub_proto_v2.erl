%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_shared_sub_proto_v2).

-behaviour(emqx_bpapi).

-include("bpapi.hrl").
-include("emqx.hrl").

-export([introduced_in/0, members_of/2, delete_members/1]).

introduced_in() ->
    "6.3.4".

-spec members_of([node()], node()) -> emqx_rpc:erpc_multicall([emqx_shared_sub:member()]).
members_of(Nodes, Owner) ->
    erpc:multicall(Nodes, emqx_shared_sub, members_of, [Owner], 5_000).

-spec delete_members([emqx_shared_sub:member()]) -> ok.
delete_members(Records) ->
    mria:sync_dirty(?SHARED_SUB_SHARD, fun emqx_shared_sub:delete_members/1, [Records]).
