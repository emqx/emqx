%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_retainer_proto_v3).

-behaviour(emqx_bpapi).

-include_lib("emqx/include/bpapi.hrl").

-export([
    introduced_in/0,
    wait_dispatch_complete/2,
    active_mnesia_indices/1,
    store_retained/4,
    delete_message/3
]).

-define(TIMEOUT, 5000).

introduced_in() ->
    "6.0.6".

-spec wait_dispatch_complete(list(node()), timeout()) -> emqx_rpc:multicall_result(ok).
wait_dispatch_complete(Nodes, Timeout) ->
    rpc:multicall(Nodes, emqx_retainer_dispatcher, wait_dispatch_complete, [Timeout]).

-spec active_mnesia_indices(list(node())) ->
    emqx_rpc:multicall_result({list(emqx_retainer_index:index()), list(emqx_retainer_index:index())}).
active_mnesia_indices(Nodes) ->
    rpc:multicall(Nodes, emqx_retainer_mnesia_v2, active_indices, [], ?TIMEOUT).

-doc """
Store a retained message and its index entries on a core node.

`Upstream` is the core node that the calling replicant replicates from. The core node
refuses the call when its own writes do not reach `Upstream`.

The call has no timeout. When the caller repeats a write after a timeout, the first call
can still end later and overwrite a newer message.
""".
-spec store_retained(node(), emqx_types:message(), non_neg_integer(), node()) ->
    emqx_rpc:call_result(ok | {error, term()}).
store_retained(Core, Msg, ExpiryTime, Upstream) ->
    rpc:call(Core, emqx_retainer_mnesia_v2, do_store_retained_on_core, [
        Msg, ExpiryTime, Upstream
    ]).

-doc """
Delete the retained message of a topic, and its index entries, on a core node.

`Topic` is not a wildcard. See `store_retained/4` for `Upstream` and the timeout.
""".
-spec delete_message(node(), emqx_types:topic(), node()) ->
    emqx_rpc:call_result(ok | {error, term()}).
delete_message(Core, Topic, Upstream) ->
    rpc:call(Core, emqx_retainer_mnesia_v2, do_delete_message_on_core, [
        Topic, Upstream
    ]).
