%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_shared_sub_feedback_proto_v1).

-behaviour(emqx_bpapi).

-include("bpapi.hrl").

-export([introduced_in/0, send/6, delete_member/4]).

introduced_in() ->
    "6.0.6".

-spec send(node(), node(), pid(), emqx_types:group(), emqx_types:topic(), emqx_types:message()) ->
    true.
send(Node, Sender, Pid, Group, Topic, Msg) ->
    emqx_rpc:cast(Topic, Node, emqx_shared_sub, send_local, [Sender, Pid, Group, Topic, Msg]).

-spec delete_member(node(), pid(), emqx_types:group(), emqx_types:topic()) -> true.
delete_member(Sender, Pid, Group, Topic) ->
    emqx_rpc:cast(Sender, emqx_shared_sub, delete_member, [Pid, Group, Topic]).
