%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_bcast_storage).

%% Message records (authoritative mria state).
-export([
    create_message/4,
    lookup_message_by_hash/1,
    lookup_message_id_by_hash/1,
    lookup_message/1,
    refresh_message_ttl/1,
    lookup_or_create_message/4,
    ensure_batch_message/3,
    mark_message_registered/1
]).

%% Promotion primitives for the async intake path (emqx_bcast_promoter).
-export([promote_batch/1, promote_entry_tx/1, committed_delivery_ids/1]).

%% Delivery / index facade: the per-device pending index lives in the
%% in-memory state of the ?SHARD_COUNT emqx_bcast_index_owner shard
%% processes (partitioned by {ProductKey, DeviceName} hash; each shard's
%% owner core serves it). Every index operation below routes to the owning
%% shard process (serialized, no mnesia locks). The mnesia bcast_msg_index
%% / bcast_quota tables remain for compatibility but are no longer
%% written.
-export([
    create_message_and_delivery/8,
    create_message_and_delivery_quota/9,
    create_delivery/6,
    add_index_entries/3,
    remove_index_entries/3,
    get_device_deliveries/1,
    get_device_delivery_entries/1,
    pending_delivery_count/0,
    pending_delivery_count_for/1
]).

%% Acking and claim (owner-routed).
-export([
    process_ack/3,
    process_ack_batch/1,
    ack_batch_results/1,
    claim_want_next_batch/1,
    claim_want_next_batch/2,
    release_claim/3,
    release_client_claims/3
]).

%% Durable delivery ACK state.
-export([
    recovered_acked_devices/1,
    recovered_acked_devices/3,
    remaining_targets/2,
    all_targets_acked/2,
    flush_delivery_acks/2,
    flush_delivery_acks/3
]).

%% Management and cleanup.
-export([
    list_messages/2,
    get_message_by_api_id/1,
    delete_message/1,
    get_delivery/1,
    deliveries_for_device/2,
    delete_delivery/1,
    cleanup_expired/0,
    cleanup_expired/1
]).

-include("emqx_bcast.hrl").
-include_lib("emqx/include/logger.hrl").

-type api_msg_id() :: binary().
-type msg_id() :: binary().
-type delivery_id() :: binary().
-type product_key() :: binary().
-type device_name() :: binary().
-type anchor() :: {trusted, binary()}.
-type flush_mode() :: full | {fresh, non_neg_integer()} | {incremental, pos_integer(), anchor()}.
-type marker_progress() :: {non_neg_integer(), {first, pos_integer()} | anchor() | undefined}.
-type ack_names() :: sets:set(binary()) | [binary()].

-define(PART_ACCOUNTING_SCAN_BUDGET, 1000).

%%--------------------------------------------------------------------
%% Message create / lookup (unchanged: authoritative mria state)
%%--------------------------------------------------------------------

-spec lookup_or_create_message(binary(), binary(), api_msg_id(), msg_id()) ->
    {created | existing, api_msg_id(), msg_id()} | {error, term()}.
lookup_or_create_message(Payload, Hash, ApiMsgId, MsgId) ->
    Now = emqx_bcast_utils:now_sec(),
    End = Now + emqx_bcast_utils:ttl(),
    sync_message(fun() -> store_message_tx(Payload, Hash, {ApiMsgId, MsgId}, Now, End) end).

%% An inline publish may create a message. An explicit reference can only
%% extend the lifetime of the exact message resolved by the API.
-spec ensure_batch_message(map(), integer(), integer()) ->
    {created | existing, api_msg_id(), msg_id()} | {error, term()}.
ensure_batch_message(#{payload := Payload, hash := Hash, epoch := Epoch}, Now, End) ->
    sync_message(fun() -> store_message_tx(Payload, Hash, {batch, Epoch}, Now, End) end);
ensure_batch_message(#{msg_id := MsgId}, _Now, End) ->
    sync_message(fun() ->
        case mnesia:read(?TAB_MSG, MsgId) of
            [Msg] -> retain_message_tx(Msg, End);
            [] -> {error, not_found}
        end
    end).

%% The next request may run on another core and read its local API-id index.
sync_message(Fun) ->
    case mnesia:sync_transaction(Fun, 20) of
        {atomic, Result} -> Result;
        {aborted, Reason} -> {error, Reason}
    end.

-spec mark_message_registered(msg_id()) -> ok.
mark_message_registered(MsgId) ->
    %% Best-effort dirty write; the table exists on core nodes after
    %% init_tables/1. Called only from RegisterMessage (API is funneled to
    %% core), so the local table copy is always present.
    try
        mnesia:dirty_write(#bcast_message_reg{
            msg_id = MsgId,
            registered_at = erlang:system_time(second)
        })
    of
        _ -> ok
    catch
        error:badarg -> ok
    end.

-spec create_message(api_msg_id(), msg_id(), binary(), binary()) -> ok.
create_message(ApiMsgId, MsgId, Hash, Payload) ->
    Now = emqx_bcast_utils:now_sec(),
    TTL = emqx_bcast_utils:ttl(),
    Record = #bcast_message{
        msg_id = MsgId,
        api_msg_id = ApiMsgId,
        content_hash = Hash,
        payload = Payload,
        created_at = Now,
        expires_at = Now + TTL
    },
    {atomic, ok} = transaction(fun() -> write_message_rows_tx(Record) end),
    ok.

-spec lookup_message_by_hash(binary()) -> {ok, #bcast_message{}} | {error, not_found}.
lookup_message_by_hash(Hash) ->
    maybe
        {ok, MsgId} ?= lookup_message_id_by_hash(Hash),
        lookup_message(MsgId)
    end.

-spec lookup_message_id_by_hash(binary()) -> {ok, msg_id()} | {error, not_found}.
lookup_message_id_by_hash(Hash) ->
    case mnesia:dirty_read(?TAB_MSG_HASH, Hash) of
        [#bcast_message_hash{msg_id = MsgId}] -> {ok, MsgId};
        [] -> {error, not_found}
    end.

-spec lookup_message(msg_id()) -> {ok, #bcast_message{}} | {error, not_found}.
lookup_message(MsgId) ->
    case mnesia:dirty_read(?TAB_MSG, MsgId) of
        [#bcast_message{} = Msg] ->
            {ok, Msg};
        [] ->
            {error, not_found}
    end.

-spec refresh_message_ttl(msg_id()) ->
    {atomic, ok | {error, not_found}} | {aborted, term()}.
refresh_message_ttl(MsgId) ->
    Now = emqx_bcast_utils:now_sec(),
    TTL = emqx_bcast_utils:ttl(),
    transaction(fun() ->
        case mnesia:read(?TAB_MSG, MsgId, write) of
            [#bcast_message{} = Msg] ->
                mnesia:write(Msg#bcast_message{
                    expires_at = max(Msg#bcast_message.expires_at, Now + TTL)
                }),
                ok;
            [] ->
                {error, not_found}
        end
    end).

%%--------------------------------------------------------------------
%% Promotion primitives (async intake path)
%%--------------------------------------------------------------------

%% Commit only the deliveries. The message and its indexes are already
%% visible to callers, even if this batch has been deferred.
-spec promote_batch([map()]) ->
    {ok, [ok | already_promoted | committed_gone | deleted | {error, term()}]}
    | {error, term()}.
promote_batch(Entries) ->
    case transaction(fun() -> [promote_delivery_tx(E) || E <- Entries] end) of
        {atomic, Results} -> {ok, Results};
        {aborted, Reason} -> {error, Reason}
    end.

%% Each entry references one specific message. Hold its read lock through
%% the delivery write so a management delete can sweep any concurrent append.
promote_delivery_tx(#{delivery_id := Did, msg_id := MsgId, hash := Hash} = Entry) ->
    Message = mnesia:read(?TAB_MSG, MsgId),
    Promoted = maps:get(promoted, Entry, false),
    case maps:get(epoch, Entry, 0) < emqx_bcast:msg_epoch(Hash) of
        true ->
            deleted;
        false ->
            case mnesia:wread({?TAB_MSG_REC, Did}) of
                [_] ->
                    already_promoted;
                [] when Promoted -> committed_gone;
                [] when Message =:= [] -> deleted;
                [] ->
                    write_delivery_tx(Entry, MsgId),
                    ok
            end
    end.

%% Which of these entries already have their delivery rows committed. The
%% promoter uses it on the crash path, where the per-entry results are lost and
%% the durable rows are the only evidence of what was written.
-spec committed_delivery_ids([map()]) -> [delivery_id()].
committed_delivery_ids(Entries) ->
    lists:filtermap(
        fun(Entry) ->
            DeliveryId = maps:get(delivery_id, Entry),
            case mnesia:dirty_read(?TAB_MSG_REC, DeliveryId) of
                [_] -> {true, DeliveryId};
                [] -> false
            end
        end,
        Entries
    ).

%% The synchronous create path also creates or refreshes the message.
-spec promote_entry_tx(map()) -> {ok, api_msg_id(), #bcast_msg{}} | {error, term()}.
promote_entry_tx(Entry) ->
    DeliveryId = maps:get(delivery_id, Entry),
    case mnesia:wread({?TAB_MSG_REC, DeliveryId}) of
        [_] ->
            {error, already_exists};
        [] ->
            promote_entry_tx_new(Entry)
    end.

promote_entry_tx_new(Entry) ->
    Payload = maps:get(payload, Entry),
    Hash = maps:get(hash, Entry),
    ApiMsgId = maps:get(api_msg_id, Entry),
    MsgId = maps:get(msg_id, Entry),
    CreatedAt = maps:get(created_at, Entry),
    ExpiresAt = maps:get(expires_at, Entry),
    {_Status, ResolvedApiMsgId, ResolvedMsgId} = store_message_tx(
        Payload, Hash, {ApiMsgId, MsgId}, CreatedAt, ExpiresAt
    ),
    {ok, ResolvedApiMsgId, write_delivery_tx(Entry, ResolvedMsgId)}.

write_delivery_tx(Entry, MsgId) ->
    Devices = maps:get(devices, Entry),
    Delivery = #bcast_msg{
        delivery_id = maps:get(delivery_id, Entry),
        msg_id = MsgId,
        product_key = maps:get(product_key, Entry),
        topic_template = maps:get(topic_template, Entry),
        target_ack_count = length(Devices),
        counter = 0,
        device_names = Devices,
        created_at = maps:get(created_at, Entry),
        expires_at = maps:get(expires_at, Entry)
    },
    mnesia:write(Delivery),
    Delivery.

%%--------------------------------------------------------------------
%% Delivery / index facade (routes to the ETS index owner)
%%--------------------------------------------------------------------

-spec create_message_and_delivery(
    binary(),
    binary(),
    api_msg_id(),
    msg_id(),
    delivery_id(),
    product_key(),
    binary(),
    [device_name()]
) -> {ok, api_msg_id(), #bcast_msg{}} | {error, term()}.
create_message_and_delivery(
    Payload, Hash, ApiMsgId, MsgId, DeliveryId, ProductKey, TopicTemplate, DeviceNames
) ->
    create_message_and_delivery_quota(
        Payload,
        Hash,
        ApiMsgId,
        MsgId,
        DeliveryId,
        ProductKey,
        TopicTemplate,
        DeviceNames,
        #{global => infinity, per_device => infinity}
    ).

-spec create_message_and_delivery_quota(
    binary(),
    binary(),
    api_msg_id(),
    msg_id(),
    delivery_id(),
    product_key(),
    binary(),
    [device_name()],
    #{global := non_neg_integer() | infinity, per_device := non_neg_integer() | infinity}
) -> {ok, api_msg_id(), #bcast_msg{}} | {error, term()}.
create_message_and_delivery_quota(
    Payload, Hash, ApiMsgId, MsgId, DeliveryId, ProductKey, TopicTemplate, DeviceNames, Quota
) ->
    Now = emqx_bcast_utils:now_sec(),
    TTL = emqx_bcast_utils:ttl(),
    Entry = #{
        payload => Payload,
        hash => Hash,
        api_msg_id => ApiMsgId,
        msg_id => MsgId,
        delivery_id => DeliveryId,
        product_key => ProductKey,
        topic_template => TopicTemplate,
        devices => DeviceNames,
        created_at => Now,
        expires_at => Now + TTL
    },
    emqx_bcast_index_owner:create_sync(Entry, Quota).

-spec create_delivery(
    delivery_id(), msg_id(), product_key(), binary(), [device_name()], non_neg_integer()
) -> {ok, #bcast_msg{}} | {error, term()}.
create_delivery(DeliveryId, MsgId, ProductKey, TopicTemplate, DeviceNames, TargetCount) ->
    emqx_bcast_index_owner:create_delivery(
        DeliveryId, MsgId, ProductKey, TopicTemplate, DeviceNames, TargetCount
    ).

-spec add_index_entries(product_key(), [device_name()], delivery_id()) -> ok.
add_index_entries(ProductKey, DeviceNames, DeliveryId) ->
    _ = emqx_bcast_index_owner:append_batch(
        [{ProductKey, DN, DeliveryId} || DN <- DeviceNames]
    ),
    ok.

-spec remove_index_entries(product_key(), [device_name()], delivery_id()) -> ok.
remove_index_entries(ProductKey, DeviceNames, DeliveryId) ->
    _ = emqx_bcast_index_owner:remove_batch(
        [{ProductKey, DN, DeliveryId} || DN <- DeviceNames]
    ),
    ok.

-spec get_device_deliveries({product_key(), device_name()}) -> {ok, [delivery_id()]}.
get_device_deliveries(Key) ->
    emqx_bcast_index_owner:device_deliveries(Key).

-spec get_device_delivery_entries({product_key(), device_name()}) -> {ok, [bcast_index_entry()]}.
get_device_delivery_entries(Key) ->
    emqx_bcast_index_owner:device_delivery_entries(Key).

-spec pending_delivery_count() -> non_neg_integer().
pending_delivery_count() ->
    emqx_bcast_index_owner:pending_count().

-spec pending_delivery_count_for({product_key(), device_name()}) -> non_neg_integer().
pending_delivery_count_for(Key) ->
    emqx_bcast_index_owner:pending_count_for(Key).

%%--------------------------------------------------------------------
%% Acking and claim (owner-routed)
%%--------------------------------------------------------------------

-spec process_ack(product_key(), device_name(), delivery_id()) ->
    counted | duplicate | not_found | {error, term()}.
process_ack(ProductKey, DeviceName, DeliveryId) ->
    case process_ack_batch([{ProductKey, DeviceName, DeliveryId}]) of
        [Result | _] -> Result;
        [] -> not_found
    end.

-spec process_ack_batch([{product_key(), device_name(), delivery_id()}]) ->
    [counted | duplicate | not_found | {error, term()}].
process_ack_batch(Acks) ->
    %% Normalized shape: counted acks are reported as the bare atom
    %% counted; the remaining-queued flag that index_owner:ack_batch
    %% returns stays internal to the ack pipeline (see
    %% emqx_bcast_pull_server_pool, which reads the raw results).
    [normalize_ack_result(R) || R <- ack_batch_results(Acks)].

%% Raw ack results ({counted, RemQueued} | not_found | ...) for the ack
%% pipeline, which needs the remaining-queued flag to refill windows.
-spec ack_batch_results([{product_key(), device_name(), delivery_id()}]) ->
    [{counted, boolean()} | duplicate | not_found | {error, term()}].
ack_batch_results(Acks) ->
    try emqx_bcast_index_owner:ack_batch(Acks) of
        Results -> Results
    catch
        Error:Reason ->
            ?SLOG(warning, #{
                msg => "bcast_ack_owner_call_failed",
                exception => Error,
                reason => Reason
            }),
            [{error, Reason} || _ <- Acks]
    end.

normalize_ack_result({counted, _RemQueued}) -> counted;
normalize_ack_result(Other) -> Other.

%% Recover all durable ACK evidence for a delivery without applying legacy
%% counters. Numeric part-account rows contribute their whole canonical
%% partition only when their count matches that partition; an inconsistent
%% row is fail-closed and never acknowledges an unnamed device.
-spec recovered_acked_devices(#bcast_msg{}) -> sets:set(binary()).
recovered_acked_devices(#bcast_msg{delivery_id = DeliveryId} = Delivery) ->
    Accounts = mnesia:dirty_read(?TAB_MSG_PART_ACCOUNTED, DeliveryId),
    Markers = mnesia:dirty_read(?TAB_MSG_ACKED, DeliveryId),
    recovered_acked_devices(Delivery, Markers, Accounts).

%% Persist the ACK set known to the delivery owner. The two-argument form
%% always runs the full completion check and maps pending details to pending.
%% The three-argument form separates normal batch persistence from completion
%% verification:
%%
%%   * full: read the canonical target list, durable markers and legacy
%%     accounting, then complete or return {pending, RemainingTargets,
%%     {MarkerRows, undefined}} with the exact remaining target and row counts.
%%   * {fresh, PriorSize}: run a full check for the first two local batches.
%%     A clean start returns {first, Size}. The second verifies that size and
%%     anchors the larger first name, which cannot lead a consolidated row.
%%   * {incremental, ExpectedMarkerRows, Anchor}: under the existing locks,
%%     verify the marker count and anchor without copying the device lists.
%%     Only the full path reads the canonical targets and decides completion.
-spec flush_delivery_acks(delivery_id(), ack_names()) ->
    complete | pending | {error, term()}.
flush_delivery_acks(DeliveryId, Acks) ->
    case flush_delivery_acks(DeliveryId, Acks, full) of
        {pending, _Remaining, _MarkerProgress} -> pending;
        Result -> Result
    end.

-spec flush_delivery_acks(delivery_id(), ack_names(), flush_mode()) ->
    complete
    | pending
    | {pending, non_neg_integer(), marker_progress()}
    | {error, term()}.
flush_delivery_acks(DeliveryId, Acks, Mode) ->
    case transaction(fun() -> flush_delivery_acks_tx(DeliveryId, Acks, Mode) end) of
        {atomic, Result} -> Result;
        {aborted, Reason} -> {error, Reason}
    end.

flush_delivery_acks_tx(DeliveryId, Names, Mode) ->
    lock_delivery_acks_tx(DeliveryId),
    Acks = ack_names_set(Names),
    case can_append_delta(DeliveryId, Acks, Mode) of
        true ->
            mnesia:write(ack_marker(DeliveryId, Acks)),
            pending;
        false ->
            full_flush_delivery_tx(DeliveryId, Acks, Mode)
    end.

%% ACK, accounting, legacy meta and the canonical row follow the same order as
%% every delete path, with bcast_msg last. The incremental path still locks the
%% canonical row even though it does not copy it: without that lock a delete
%% could remove the row between the existence check and the delta write.
lock_delivery_acks_tx(DeliveryId) ->
    _ = mnesia:lock({record, ?TAB_MSG_ACKED, DeliveryId}, write),
    _ = mnesia:lock({record, ?TAB_MSG_PART_ACCOUNTED, DeliveryId}, write),
    _ = mnesia:lock({record, ?TAB_MSG_META, DeliveryId}, write),
    _ = mnesia:lock({record, ?TAB_MSG_META_CNT, DeliveryId}, write),
    _ = mnesia:lock({record, ?TAB_MSG_REC, DeliveryId}, write),
    ok.

can_append_delta(Did, Acks, {incremental, ExpectedRows, {trusted, Anchor}}) when
    is_integer(ExpectedRows), ExpectedRows > 1, is_binary(Anchor)
->
    Row = #bcast_msg_acked{delivery_id = Did, device_names = '_'},
    Anchored = Row#bcast_msg_acked{device_names = [Anchor | '_']},
    try
        sets:size(Acks) > 0 andalso
            ets:member(?TAB_MSG_REC, Did) andalso
            not ets:member(?TAB_MSG_PART_ACCOUNTED, Did) andalso
            no_legacy_meta(Did) andalso
            ets:select_count(?TAB_MSG_ACKED, [{Row, [], [true]}]) =:= ExpectedRows andalso
            ets:select_count(?TAB_MSG_ACKED, [{Anchored, [], [true]}]) =:= 1
    catch
        error:badarg -> false
    end;
can_append_delta(_Did, _Acks, _Mode) ->
    false.

no_legacy_meta(Did) ->
    try
        not ets:member(?TAB_MSG_META, Did) andalso not ets:member(?TAB_MSG_META_CNT, Did)
    catch
        error:badarg -> false
    end.

full_flush_delivery_tx(DeliveryId, Acks, Mode) ->
    case mnesia:read(?TAB_MSG_REC, DeliveryId, write) of
        [] ->
            {error, not_found};
        [#bcast_msg{} = Delivery] ->
            Accounts = mnesia:read(?TAB_MSG_PART_ACCOUNTED, DeliveryId, write),
            OldMarkers = mnesia:read(?TAB_MSG_ACKED, DeliveryId, write),
            Durable = recovered_acked_devices(Delivery, OldMarkers, Accounts),
            Effective = sets:union(Acks, Durable),
            case remaining_targets(Delivery, Effective) of
                0 ->
                    complete_delivery_tx(DeliveryId);
                Remaining when Accounts =:= [] ->
                    Progress = append_delta_tx(DeliveryId, Acks, Durable, OldMarkers, Mode),
                    {pending, Remaining, Progress};
                Remaining ->
                    consolidate_legacy_acks_tx(DeliveryId, Effective, OldMarkers),
                    mnesia:delete({?TAB_MSG_PART_ACCOUNTED, DeliveryId}),
                    mnesia:delete({?TAB_MSG_META, DeliveryId}),
                    mnesia:delete({?TAB_MSG_META_CNT, DeliveryId}),
                    %% Consolidation leaves one aggregate marker row, so there
                    %% is no anchor and the next flush runs full.
                    {pending, Remaining, {1, undefined}}
            end
    end.

append_delta_tx(Did, Acks, Durable, Markers, Mode) ->
    Delta = sets:subtract(Acks, Durable),
    case sets:size(Delta) of
        0 ->
            {length(Markers), undefined};
        Size ->
            Marker = ack_marker(Did, Delta),
            mnesia:write(Marker),
            Hint = marker_hint(Mode, Markers, Marker, Size, sets:size(Acks)),
            {length(Markers) + 1, Hint}
    end.

marker_hint({fresh, PriorSize}, Markers, Marker, Size, Size) ->
    #bcast_msg_acked{delivery_id = Did, device_names = [Next | _]} = Marker,
    case {PriorSize, Markers, no_legacy_meta(Did)} of
        {0, [], true} ->
            {first, Size};
        {_, [#bcast_msg_acked{device_names = [First | _] = Names}], true} when
            PriorSize > 0, length(Names) =:= PriorSize
        ->
            {trusted, max(First, Next)};
        _ ->
            undefined
    end;
marker_hint(_, _, _, _, _) ->
    undefined.

-spec remaining_targets(#bcast_msg{}, sets:set(binary())) -> non_neg_integer().
remaining_targets(#bcast_msg{device_names = Names}, Acked) ->
    sets:size(sets:from_list([DN || DN <- Names, not sets:is_element(DN, Acked)])).

-spec all_targets_acked(#bcast_msg{}, sets:set(binary())) -> boolean().
all_targets_acked(#bcast_msg{device_names = Names}, Acked) ->
    lists:all(fun(DN) -> sets:is_element(DN, Acked) end, Names).

complete_delivery_tx(DeliveryId) ->
    mnesia:delete({?TAB_MSG_ACKED, DeliveryId}),
    mnesia:delete({?TAB_MSG_PART_ACCOUNTED, DeliveryId}),
    mnesia:delete({?TAB_MSG_META, DeliveryId}),
    mnesia:delete({?TAB_MSG_META_CNT, DeliveryId}),
    mnesia:delete({?TAB_MSG_REC, DeliveryId}),
    complete.

consolidate_legacy_acks_tx(DeliveryId, Effective, OldMarkers) ->
    Marker = ack_marker(DeliveryId, Effective),
    mnesia:write(Marker),
    lists:foreach(
        fun mnesia:delete_object/1,
        [OldMarker || OldMarker <- OldMarkers, OldMarker =/= Marker]
    ).

ack_marker(DeliveryId, DeviceNames) ->
    #bcast_msg_acked{
        delivery_id = DeliveryId,
        device_names = lists:sort(sets:to_list(DeviceNames))
    }.

ack_names_set(Names) when is_list(Names) -> sets:from_list(Names);
ack_names_set(Names) -> Names.

%% With no legacy accounting rows the markers are the complete durable
%% evidence, so returning them must not hash the target list into partitions.
-spec recovered_acked_devices(#bcast_msg{}, [#bcast_msg_acked{}], [#bcast_msg_part_accounted{}]) ->
    sets:set(binary()).
recovered_acked_devices(_Delivery, MarkerRows, []) ->
    marker_acked_devices(MarkerRows);
recovered_acked_devices(Delivery, MarkerRows, AccountRows) ->
    Acked = marker_acked_devices(MarkerRows),
    Partitions = canonical_device_partitions(Delivery),
    lists:foldl(
        fun
            (#bcast_msg_part_accounted{shard = Shard, acked = Count}, Acc) when
                is_integer(Shard), is_integer(Count)
            ->
                case maps:get(Shard, Partitions, undefined) of
                    {Count, PartDevices} ->
                        sets:union(Acc, PartDevices);
                    {Expected, _} ->
                        ?SLOG(warning, #{
                            msg => "bcast_legacy_part_account_inconsistent",
                            delivery_id => Delivery#bcast_msg.delivery_id,
                            shard => Shard,
                            acked => Count,
                            expected => Expected
                        }),
                        Acc;
                    undefined ->
                        Acc
                end;
            (_, Acc) ->
                Acc
        end,
        Acked,
        AccountRows
    ).

marker_acked_devices(MarkerRows) ->
    sets:from_list(
        lists:append([
            DeviceNames
         || #bcast_msg_acked{device_names = DeviceNames} <- MarkerRows
        ])
    ).

canonical_device_partitions(#bcast_msg{product_key = ProductKey, device_names = DeviceNames}) ->
    lists:foldl(
        fun(DeviceName, Acc) ->
            Shard = emqx_bcast_index_owner:shard_of({ProductKey, DeviceName}),
            {Count, Devices} = maps:get(Shard, Acc, {0, sets:new()}),
            case sets:is_element(DeviceName, Devices) of
                true -> Acc;
                false -> maps:put(Shard, {Count + 1, sets:add_element(DeviceName, Devices)}, Acc)
            end
        end,
        #{},
        DeviceNames
    ).

-spec claim_want_next_batch([map()]) ->
    [
        {
            binary(),
            map() | {no_more, non_neg_integer()} | {no_more, non_neg_integer(), restage_acked}
        }
    ]
    | {error, term()}.
claim_want_next_batch(Entries) ->
    claim_want_next_batch(Entries, node()).

-spec claim_want_next_batch([map()], node()) ->
    [
        {
            binary(),
            map() | {no_more, non_neg_integer()} | {no_more, non_neg_integer(), restage_acked}
        }
    ]
    | {error, term()}.
claim_want_next_batch(Entries, Origin) ->
    try emqx_bcast_index_owner:claim(Entries, Origin) of
        Results -> downgrade_unless_residual_capable(Results, Entries)
    catch
        Error:Reason ->
            ?SLOG(error, #{
                msg => "bcast_claim_owner_call_failed",
                exception => Error,
                reason => Reason
            }),
            {error, Reason}
    end.

%% The extended no_more answers only exist for a shard that announced the
%% matching capability in its claim request. A shard from an earlier build has
%% no clause for those shapes, so answer it with the bare no_more it expects.
downgrade_unless_residual_capable(Results, Entries) ->
    Capable = maps:from_keys(
        [maps:get(clientid, E) || E <- Entries, maps:get(residual, E, false)],
        true
    ),
    [
        case {maps:is_key(DN, Capable), Result} of
            {false, {no_more, _}} -> {DN, no_more};
            {false, {no_more, _, _}} -> {DN, no_more};
            _ -> {DN, Result}
        end
     || {DN, Result} <- Results
    ].

-spec release_claim(product_key(), device_name(), delivery_id()) -> ok.
release_claim(ProductKey, DeviceName, Did) ->
    _ = emqx_bcast_index_owner:release_claim(ProductKey, DeviceName, Did),
    ok.

-spec release_client_claims(product_key(), device_name(), pos_integer()) -> ok | {error, term()}.
release_client_claims(ProductKey, DeviceName, ClaimTag) ->
    _ = emqx_bcast_index_owner:release_client_claims(ProductKey, DeviceName, ClaimTag),
    ok.

%%--------------------------------------------------------------------
%% Management queries
%%--------------------------------------------------------------------

%% Keyset pagination over messages ordered by (created_at, msg_id)
%% descending. The cursor is an opaque token encoding the last seen
%% (created_at, msg_id); messages are immutable so the order is stable
%% between pages. The page is read from the order index
%% (?TAB_MSG_ORDER, kept in step with the message rows), so a page costs its
%% own size - scanning and sorting the whole message table per request does not
%% scale and eventually outlives the API budget.
-spec list_messages(pos_integer(), undefined | {non_neg_integer(), msg_id()}) ->
    {[#bcast_message{}], undefined | {non_neg_integer(), msg_id()}}.
list_messages(Limit, Cursor) ->
    ok = prime_message_order_if_empty(),
    Keys = order_page(Cursor, Limit),
    Messages = [
        M
     || Key <- Keys,
        {ok, M} <- [message_of_order_key(Key)]
    ],
    {Messages, maybe_cursor(Cursor, Keys, Limit)}.

%% The newest keys that are strictly older than the cursor, at most Limit of
%% them. The index is ordered, so this is O(page): no scan, no sort.
order_page(Cursor, Limit) ->
    Start =
        case Cursor of
            undefined -> ets:last(?TAB_MSG_ORDER);
            {Created, MsgId} -> ets:prev(?TAB_MSG_ORDER, {Created, MsgId})
        end,
    order_keys(Start, Limit, []).

order_keys('$end_of_table', _Limit, Acc) ->
    lists:reverse(Acc);
order_keys(_Key, 0, Acc) ->
    lists:reverse(Acc);
order_keys(Key, Limit, Acc) ->
    order_keys(ets:prev(?TAB_MSG_ORDER, Key), Limit - 1, [Key | Acc]).

message_of_order_key({_Created, MsgId}) ->
    case mnesia:dirty_read(?TAB_MSG, MsgId) of
        [#bcast_message{} = M] -> {ok, M};
        [] -> {error, not_found}
    end.

%% The order index is derived state (the message table is authoritative), so it
%% is rebuilt from the messages when it is empty - a node starting with an
%% empty ram_copies table, or a node that was not running when the messages
%% were created. Only missing keys are ever written, and the tables stay in
%% step through create/delete from then on.
prime_message_order_if_empty() ->
    case ets:info(?TAB_MSG_ORDER, size) of
        0 ->
            case ets:info(?TAB_MSG, size) of
                0 ->
                    ok;
                _ ->
                    lists:foreach(
                        fun(M) ->
                            mnesia:dirty_write(#bcast_message_order{
                                key = {M#bcast_message.created_at, M#bcast_message.msg_id}
                            })
                        end,
                        mnesia:dirty_match_object(?TAB_MSG, #bcast_message{_ = '_'})
                    )
            end;
        _ ->
            ok
    end.

%% A cursor is only meaningful when the page handed out `Limit` keys: fewer
%% means the index is exhausted. It is built from the keys that were read, not
%% from the messages that resolved, so a key whose message row is already gone
%% cannot end pagination early.
maybe_cursor(_Cursor, Keys, Limit) when length(Keys) < Limit ->
    undefined;
maybe_cursor(_Cursor, [], _Limit) ->
    undefined;
maybe_cursor(_Cursor, Keys, _Limit) ->
    lists:last(Keys).

-spec get_message_by_api_id(api_msg_id()) ->
    {ok, #bcast_message{}, non_neg_integer()} | {error, not_found}.
get_message_by_api_id(ApiMsgId) ->
    case mnesia:dirty_read(?TAB_MSG_API_ID, ApiMsgId) of
        [#bcast_message_api_id{msg_id = MsgId}] ->
            case lookup_message(MsgId) of
                {ok, Msg} ->
                    %% delivery_count is no longer maintained transactionally
                    %% (messages are GC'd by TTL); count the message's
                    %% outstanding delivery rows on demand. This is a
                    %% management GET, so the O(outstanding) scan is fine.
                    {ok, Msg, outstanding_delivery_count(MsgId)};
                Error ->
                    Error
            end;
        [] ->
            {error, not_found}
    end.

%% Outstanding delivery rows for a message (one bcast_msg row per pending
%% delivery-request). Replaces the former transactional delivery_count, and
%% reads through the secondary index on msg_id (emqx_bcast:ensure_query_indexes/0)
%% so the cost is the message's own deliveries, not the whole delivery table.
outstanding_delivery_count(MsgId) ->
    length(mnesia:dirty_index_read(?TAB_MSG_REC, MsgId, #bcast_msg.msg_id)).

-spec delete_message(api_msg_id()) -> ok | {error, term()}.
delete_message(ApiMsgId) ->
    emqx_bcast_index_owner:delete_message(ApiMsgId).

-spec get_delivery(delivery_id()) ->
    {ok, #bcast_msg{}, api_msg_id() | undefined} | {error, not_found}.
get_delivery(DeliveryId) ->
    case mnesia:dirty_read(?TAB_MSG_REC, DeliveryId) of
        [#bcast_msg{} = D] ->
            ApiMsgId =
                case lookup_message(D#bcast_msg.msg_id) of
                    {ok, M} -> M#bcast_message.api_msg_id;
                    _ -> undefined
                end,
            {ok, D#bcast_msg{counter = management_pending_count(D)}, ApiMsgId};
        [] ->
            {error, not_found}
    end.

management_pending_count(Delivery) ->
    try remaining_targets(Delivery, recovered_acked_devices(Delivery)) of
        Count -> Count
    catch
        _:_ -> legacy_pending_count(Delivery)
    end.

legacy_pending_count(#bcast_msg{
    delivery_id = DeliveryId,
    counter = Counter,
    target_ack_count = Target
}) ->
    first_positive_counter(
        [
            read_legacy_counter(?TAB_MSG_META_CNT, DeliveryId),
            read_legacy_counter(?TAB_MSG_META, DeliveryId),
            Counter
        ],
        Target
    ).

read_legacy_counter(Tab, DeliveryId) ->
    try mnesia:dirty_read(Tab, DeliveryId) of
        [#bcast_msg_meta_counter{counter = Counter}] -> Counter;
        [#bcast_msg_meta{counter = Counter}] -> Counter;
        _ -> undefined
    catch
        _:_ -> undefined
    end.

first_positive_counter([Counter | _], Target) when
    is_integer(Counter), Counter > 0, Counter =< Target
->
    Counter;
first_positive_counter([_ | Rest], Target) ->
    first_positive_counter(Rest, Target);
first_positive_counter([], Target) ->
    Target.

-spec deliveries_for_device(product_key(), device_name()) ->
    {ok, [{#bcast_msg{}, api_msg_id() | undefined}]}.
deliveries_for_device(ProductKey, DeviceName) ->
    {ok, Entries} = emqx_bcast_index_owner:device_delivery_entries({ProductKey, DeviceName}),
    Found = lists:filtermap(
        fun({Id, _State}) ->
            case get_delivery(Id) of
                {ok, D, ApiMsgId} -> {true, {D, ApiMsgId}};
                {error, not_found} -> false
            end
        end,
        Entries
    ),
    {ok, Found}.

-spec delete_delivery(delivery_id()) -> ok | {error, term()}.
delete_delivery(DeliveryId) ->
    emqx_bcast_index_owner:delete_delivery(DeliveryId).

-spec cleanup_expired() -> ok.
cleanup_expired() ->
    {ok, _Continuation} = cleanup_expired(undefined),
    ok.

-spec cleanup_expired(term()) -> {ok, term()}.
cleanup_expired(PartAccountingContinuation) ->
    ok = emqx_bcast_index_owner:cleanup_expired(),
    {ok, cleanup_orphan_part_accounting(PartAccountingContinuation)}.

%% Older plugin nodes do not know the watermark table, so completing or
%% deleting a delivery on such a node leaves its rows behind. Scan a bounded
%% slice per cleanup tick with a persisted ETS continuation; only rows whose
%% delivery and meta are both gone are deleted.
cleanup_orphan_part_accounting({retry_orphans, Dids, Next}) ->
    retry_orphan_part_accounting(Dids, Next);
cleanup_orphan_part_accounting(Continuation) ->
    MatchSpec = [
        {
            #bcast_msg_part_accounted{delivery_id = '$1', _ = '_'},
            [],
            ['$1']
        }
    ],
    try
        Selection =
            case Continuation of
                undefined ->
                    ets:select(?TAB_MSG_PART_ACCOUNTED, MatchSpec, ?PART_ACCOUNTING_SCAN_BUDGET);
                '$end_of_table' ->
                    ets:select(?TAB_MSG_PART_ACCOUNTED, MatchSpec, ?PART_ACCOUNTING_SCAN_BUDGET);
                Cont ->
                    ets:select(Cont)
            end,
        case Selection of
            '$end_of_table' ->
                undefined;
            {Dids, Next} ->
                Orphans = [
                    Did
                 || Did <- lists:usort(Dids),
                    not ets:member(?TAB_MSG_REC, Did),
                    not ets:member(?TAB_MSG_META, Did)
                ],
                case delete_orphan_part_accounting(Orphans) of
                    ok -> Next;
                    {error, _} -> {retry_orphans, Orphans, Next}
                end
        end
    catch
        error:badarg ->
            %% Table recreation invalidates the opaque continuation.
            undefined
    end.

retry_orphan_part_accounting(Dids, Next) ->
    try
        StillOrphans = [
            Did
         || Did <- Dids,
            not ets:member(?TAB_MSG_REC, Did),
            not ets:member(?TAB_MSG_META, Did)
        ],
        case delete_orphan_part_accounting(StillOrphans) of
            ok -> Next;
            {error, _} -> {retry_orphans, StillOrphans, Next}
        end
    catch
        error:badarg -> undefined
    end.

delete_orphan_part_accounting([]) ->
    ok;
delete_orphan_part_accounting(Dids) ->
    try
        mnesia:transaction(
            fun() ->
                lists:foreach(
                    fun(Did) -> mnesia:delete({?TAB_MSG_PART_ACCOUNTED, Did}) end,
                    Dids
                )
            end,
            20
        )
    of
        {atomic, _} ->
            ?SLOG(warning, #{
                msg => "bcast_orphan_part_accounting_reclaimed",
                count => length(Dids),
                node => node()
            }),
            ok;
        {aborted, Reason} ->
            ?SLOG(warning, #{
                msg => "bcast_orphan_part_accounting_reclaim_failed",
                count => length(Dids),
                reason => Reason
            }),
            {error, Reason}
    catch
        Class:Reason:Stacktrace ->
            ?SLOG(warning, #{
                msg => "bcast_orphan_part_accounting_reclaim_failed",
                count => length(Dids),
                exception => Class,
                reason => Reason,
                stacktrace => Stacktrace
            }),
            {error, {Class, Reason}}
    end.

%%--------------------------------------------------------------------
%% Message tx internals
%%--------------------------------------------------------------------

%% A read-only hit lets callers sharing a payload proceed concurrently.
%% Only a new or extended lifetime needs a write on the cores.
store_message_tx(Payload, Hash, Ids, Now, End) ->
    %% Hold the hash lock before checking the admission epoch on each
    %% transaction attempt. Delete Message takes the same lock to remove it.
    Rows = mnesia:read(?TAB_MSG_HASH, Hash),
    maybe
        ok ?= check_message_epoch(Ids, Hash),
        [#bcast_message_hash{msg_id = ExistingId}] ?= Rows,
        [Existing] ?= mnesia:read(?TAB_MSG, ExistingId),
        retain_message_tx(Existing, End)
    else
        {error, _} = Error ->
            Error;
        [] ->
            {ApiId, Guid} =
                case Ids of
                    {batch, _} -> emqx_bcast_id:generate_message_id_from_hash(Hash);
                    _ -> Ids
                end,
            write_message_rows_tx(#bcast_message{
                msg_id = Guid,
                api_msg_id = ApiId,
                content_hash = Hash,
                payload = Payload,
                created_at = Now,
                expires_at = End
            }),
            {created, ApiId, Guid}
    end.

check_message_epoch({batch, Epoch}, Hash) ->
    case Epoch =:= emqx_bcast:msg_epoch(Hash) of
        true -> ok;
        false -> {error, not_found}
    end;
check_message_epoch({_ApiId, _Guid}, _Hash) ->
    ok.

retain_message_tx(
    #bcast_message{api_msg_id = ApiId, msg_id = MsgId, expires_at = Until} = Msg, End
) ->
    case Until < End of
        true -> write_message_rows_tx(Msg#bcast_message{expires_at = End});
        false -> ok
    end,
    {existing, ApiId, MsgId}.

%% One place that writes a message's rows: the record, both of its lookups and
%% the management order index. The order row goes in the same transaction, so a
%% page can never see a message without an order key or the other way round.
write_message_rows_tx(
    #bcast_message{} = Record
) ->
    mnesia:write(Record),
    write_message_index_rows(Record).

%% The rows that make a message findable: content hash -> msg_id (the index
%% RegisterMessage and BatchPub de-duplicate through), API id -> msg_id (the
%% management API), and the order key the message list pages through. Written
%% with the message body, and rewritten by every refresh.
write_message_index_rows(#bcast_message{
    msg_id = MsgId,
    api_msg_id = ApiMsgId,
    content_hash = Hash,
    created_at = CreatedAt
}) ->
    mnesia:write(#bcast_message_hash{hash = Hash, msg_id = MsgId}),
    mnesia:write(#bcast_message_api_id{api_msg_id = ApiMsgId, msg_id = MsgId}),
    mnesia:write(#bcast_message_order{key = {CreatedAt, MsgId}}),
    ok.

%%--------------------------------------------------------------------
%% Internal
%%--------------------------------------------------------------------

transaction(Fun) ->
    %% Retry on lock clashes. mnesia re-runs the fun from scratch on a
    %% retry, so transaction semantics are preserved.
    %%
    %% A plain `mnesia:transaction/2` is the right call for these tables, not
    %% `mria:transaction/3`: mria replicates at the *mnesia* level rather than
    %% through its own write API. `mria_rlog:init/0` registers a mnesia
    %% `post_commit` hook, every commit fires it - transactions and dirty
    %% operations alike (`mnesia_tm:do_dirty/2 -> do_commit/2 ->
    %% mnesia_hook:do_post_commit/2`) - and the hook routes the commit to the
    %% owning shard's replication log (`mria_rlog:intercept_trans/2` ->
    %% `mria_rlog_server:dispatch/3`). Core-to-core copies travel on mnesia's
    %% own upstream, because every core holds a local ram copy of the table
    %% (`emqx_bcast:ensure_core_copies/0`). `mria:transaction/3` would
    %% therefore not replicate anything this call does not; what it adds is the
    %% "no writes outside this shard" assertion, which the plugin's single
    %% shard never trips.
    mnesia:transaction(Fun, 20).
