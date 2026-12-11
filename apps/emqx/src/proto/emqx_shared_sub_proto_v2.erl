%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_shared_sub_proto_v2).

-moduledoc "Shared subscription delivery and membership schema discovery between brokers.".

-behaviour(emqx_bpapi).

-include("bpapi.hrl").

-export([
    introduced_in/0,

    %% Inherited from v1
    send/4,

    %% Introduced in v2
    get_membership_schema_vsn/1
]).

introduced_in() ->
    "6.3.4".

-spec send(node(), pid(), emqx_types:topic(), term()) -> true.
send(Node, Pid, Topic, Msg) ->
    emqx_rpc:cast(Topic, Node, erlang, send, [Pid, Msg]).

-spec get_membership_schema_vsn([node()]) ->
    [emqx_rpc:erpc(emqx_shared_sub:schemavsn())].
get_membership_schema_vsn(Nodes) ->
    erpc:multicall(Nodes, emqx_shared_sub, get_schema_vsn, [], 5_000).
