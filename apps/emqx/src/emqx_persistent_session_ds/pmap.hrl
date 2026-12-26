%%--------------------------------------------------------------------
%% Copyright (c) 2025-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-ifndef(EMQX_PMAP_HRL).
-define(EMQX_PMAP_HRL, true).

-include_lib("emqx_durable_storage/include/emqx_ds_pmap.hrl").

%% State structure keys:
-define(id, id).
-define(checkpoint_ref, checkpoint_ref).
-define(checkpoint_n, checkpoint_n).
%% Session shound not attempt to commit the state in the future:
-define(invalid, invalid).

%%   Pmap names:
-define(metadata, metadata).
-define(subscriptions, subscriptions).
-define(subscription_states, subscription_states).
-define(seqnos, seqnos).
-define(qos2_rejected, qos2_rejected).
-define(streams, streams).
-define(ranks, ranks).
-define(awaiting_rel, awaiting_rel).

-define(sessds_pmaps, [
    ?metadata,
    ?subscriptions,
    ?subscription_states,
    ?seqnos,
    ?qos2_rejected,
    ?streams,
    ?ranks,
    ?awaiting_rel
]).

-endif.
