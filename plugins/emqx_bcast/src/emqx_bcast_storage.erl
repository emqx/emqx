%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_bcast_storage).

%% Message records (authoritative mria state).
-export([
    create_message/4,
    lookup_message_by_hash/1,
    lookup_message/1,
    refresh_message_ttl/1,
    lookup_or_create_message/4,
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
-type flush_mode() :: full | {incremental, non_neg_integer(), binary()}.
-type marker_progress() :: {non_neg_integer(), binary() | undefined}.
-type ack_names() :: sets:set(binary()) | [binary()].

-define(PART_ACCOUNTING_SCAN_BUDGET, 1000).

%%--------------------------------------------------------------------
%% Message create / lookup (unchanged: authoritative mria state)
%%--------------------------------------------------------------------

-spec lookup_or_create_message(binary(), binary(), api_msg_id(), msg_id()) ->
    {created | existing, api_msg_id(), msg_id()} | {error, term()}.
lookup_or_create_message(Payload, Hash, ApiMsgId, MsgId) ->
    Now = emqx_bcast_utils:now_sec(),
    TTL = emqx_bcast_utils:ttl(),
    case
        transaction(fun() ->
            {Status, ResolvedApiMsgId, ResolvedMsgId, NewMsg} = resolve_message_tx(
                Hash, ApiMsgId, MsgId, Now, TTL
            ),
            write_message_tx(NewMsg, Payload, Hash, ResolvedApiMsgId, ResolvedMsgId, Now, TTL),
            {Status, ResolvedApiMsgId, ResolvedMsgId}
        end)
    of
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
    case mnesia:dirty_read(?TAB_MSG_HASH, Hash) of
        [#bcast_message_hash{msg_id = MsgId}] ->
            lookup_message(MsgId);
        [] ->
            {error, not_found}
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

%% Promote one batch of intake entries with a single mnesia transaction:
%% per entry one hash resolve + message create/refresh and one canonical
%% delivery row write. The number of mnesia rows per entry is independent
%% of the batch size (the per-device index is appended to ETS by the index
%% owner after the commit), which is what keeps promotion capacity above
%% the 1600 req/s target at any batch size.
%%
%% Idempotent: an entry whose delivery row already exists (crash between
%% commit and queue dequeue) resolves to `already_promoted` and is safe to
%% re-append to the ETS index (dedup by delivery id).
-spec promote_batch([map()]) ->
    {ok, [ok | already_promoted | committed_gone | deleted | {error, term()}]}
    | {error, term()}.
promote_batch(Entries) ->
    case transaction(fun() -> promote_batch_tx(Entries) end) of
        {atomic, Results} -> {ok, Results};
        {aborted, Reason} -> {error, Reason}
    end.

promote_batch_tx(Entries) ->
    %% Group entries by content hash: identical payloads (the loadtest
    %% sends the same 256B body for every request) share one message row,
    %% so the TTL refresh happens once per group instead of once per
    %% entry. With one hash for the whole run this turns N read-modify-
    %% write pairs on the same mnesia row into a single write, removing
    %% the cross-worker lock contention that capped promotion at ~520
    %% req/s. Delivery rows stay per entry (idempotent:
    %% already-committed entries resolve to already_promoted).
    %% O(n) map grouping (lists:keyfind/keyreplace per entry was
    %% O(n x distinct-hash) inside the mnesia transaction, extending lock
    %% hold time).
    Groups = maps:to_list(
        lists:foldl(
            fun(Entry, Acc) ->
                Hash = maps:get(hash, Entry),
                maps:update_with(Hash, fun(List) -> [Entry | List] end, [Entry], Acc)
            end,
            #{},
            Entries
        )
    ),
    ByDid = maps:from_list(lists:append([promote_group_tx(Group) || {_Hash, Group} <- Groups])),
    %% Re-emit the results in the caller's entry order: hash grouping reorders
    %% entries while the promoter zips the results against its own list, so a
    %% misaligned `deleted` result would drop an entry whose message still
    %% exists and keep one whose message was deleted.
    [promoted_result(Entry, ByDid) || Entry <- Entries].

%% A missing promote result means the result alignment lost an entry: that
%% delivery is neither appended nor counted as wanted, and its admission
%% reservation is only reclaimed by the stale-reservation sweep. It must never
%% happen, so it is an error rather than a silent drop.
promoted_result(Entry, ByDid) ->
    Did = maps:get(delivery_id, Entry),
    case maps:find(Did, ByDid) of
        {ok, Result} ->
            Result;
        error ->
            ?SLOG(error, #{msg => "bcast_promote_result_missing", delivery_id => Did}),
            {error, missing_promote_result}
    end.

%% Promote one hash-group: drop the entries that a Delete Message already
%% superseded, then one message create/refresh for the survivors and one
%% canonical delivery row per survivor. Runs inside the promote_batch
%% transaction.
%%
%% Order matters: the hash row's write lock is taken FIRST and the delete
%% epoch is only read afterwards. A Delete removes the message/hash rows in a
%% transaction that needs this same lock and bumps the epoch before it, so
%% reading the epoch under the lock means a promotion can no longer slip
%% between "epoch read" and "hash row looked up" and re-create a message the
%% delete just removed.
%%
%% The decisions are per ENTRY, never per group:
%%   - an entry admitted before a delete carries an older epoch than the
%%     current one and is dropped, while an entry admitted after it (a
%%     legitimate new publish of the same content) is promoted;
%%   - when the message row is gone, only entries that may CREATE a message
%%     (inline content) are promoted. An explicit MessageId entry is a
%%     reference to an existing message, so it is dropped rather than written
%%     back just because a sibling inline entry re-created the message.
%%
%% Returns {DeliveryId, Result} pairs so the caller can re-align them with
%% its own entry list (the grouping reorders entries).
promote_group_tx(Entries) ->
    case Entries of
        [] ->
            [];
        [First | _] ->
            Hash = maps:get(hash, First),
            HashRow = mnesia:wread({?TAB_MSG_HASH, Hash}),
            Current = emqx_bcast:msg_epoch(Hash),
            {Live, Stale} = lists:partition(
                fun(Entry) -> maps:get(epoch, Entry, 0) >= Current end,
                Entries
            ),
            Dropped = [{delivery_id(Entry), deleted} || Entry <- Stale],
            %% An entry whose rows were already committed is never written
            %% again, whatever removed them since. Every purge path (the TTL
            %% reaper, a completed delivery, a management delete) deletes the
            %% canonical delivery row, so a retried batch that trusted "no
            %% delivery row = never promoted" would re-create the delivery and
            %% deliver a message that already expired, was already delivered,
            %% or was deleted.
            {Committed, Fresh} = lists:partition(
                fun(Entry) -> maps:get(promoted, Entry, false) end,
                Live
            ),
            CommittedResults = committed_results(Committed),
            case Fresh of
                [] ->
                    Dropped ++ CommittedResults;
                _ ->
                    {Creators, Reusers} = lists:partition(
                        fun(Entry) -> maps:get(can_create, Entry, true) end,
                        Fresh
                    ),
                    case {message_row_exists(HashRow), Creators} of
                        {true, _} ->
                            Dropped ++ CommittedResults ++ promote_entries(Fresh);
                        {false, []} ->
                            Dropped ++ CommittedResults ++ dropped_results(Fresh);
                        {false, _} ->
                            Dropped ++ CommittedResults ++ dropped_results(Reusers) ++
                                promote_entries(Creators)
                    end
            end
    end.

%% An entry that already wrote its rows: report what is still durable, so the
%% promoter keeps appending and triggering a delivery that survived. A missing
%% row means the delivery committed and then completed or was purged. Report it
%% separately from a never-committed deletion so the promoter counts its
%% logical devices in wanted without re-creating or re-indexing the delivery.
committed_results(Entries) ->
    [
        case mnesia:wread({?TAB_MSG_REC, delivery_id(Entry)}) of
            [_] -> {delivery_id(Entry), already_promoted};
            [] -> {delivery_id(Entry), committed_gone}
        end
     || Entry <- Entries
    ].

%% Which of these entries already have their delivery rows committed. The
%% promoter uses it on the crash path, where the per-entry results are lost and
%% the durable rows are the only evidence of what was written.
-spec committed_delivery_ids([map()]) -> [delivery_id()].
committed_delivery_ids(Entries) ->
    lists:filtermap(
        fun(Entry) ->
            DeliveryId = delivery_id(Entry),
            case mnesia:dirty_read(?TAB_MSG_REC, DeliveryId) of
                [_] -> {true, DeliveryId};
                [] -> false
            end
        end,
        Entries
    ).

dropped_results(Entries) ->
    [{delivery_id(Entry), deleted} || Entry <- Entries].

%% One message create/refresh for the group, then one canonical delivery row
%% per entry. The message rows are keyed by the content hash, so a single
%% create/refresh covers the whole group.
promote_entries([First | _] = Entries) ->
    %% A deferred entry can rejoin the ready queue behind a newer request for
    %% the same content. The shared payload must therefore live until the last
    %% delivery in this batch, not just until the entry chosen as the group
    %% representative expires.
    ExpiresAt = lists:max([maps:get(expires_at, Entry) || Entry <- Entries]),
    {_Status, ResolvedApiMsgId, ResolvedMsgId} =
        write_message_group_tx(First, ExpiresAt),
    [
        {delivery_id(Entry), promote_entry_delivery_tx(Entry, ResolvedApiMsgId, ResolvedMsgId)}
     || Entry <- Entries
    ].

%% Does the message row the hash points at still exist? Runs inside the
%% promote_batch transaction, after the hash row's write lock is held.
message_row_exists([#bcast_message_hash{msg_id = ExistingMsgId}]) ->
    mnesia:wread({?TAB_MSG, ExistingMsgId}) =/= [];
message_row_exists([]) ->
    false.

delivery_id(Entry) ->
    maps:get(delivery_id, Entry).

%% Hash resolve + one message create/refresh for the whole group; the
%% message row carries the payload and the TTL refresh, while delivery rows
%% stay per entry. delivery_count is no longer maintained (TTL-only GC).
%%
%% Only entries allowed to create reach this with a missing row, so creating
%% it here is the intended new publish, not a resurrection.
write_message_group_tx(Entry, ExpiresAt) ->
    Payload = maps:get(payload, Entry),
    Hash = maps:get(hash, Entry),
    ApiMsgId = maps:get(api_msg_id, Entry),
    MsgId = maps:get(msg_id, Entry),
    Now = maps:get(created_at, Entry),
    case mnesia:wread({?TAB_MSG_HASH, Hash}) of
        [] ->
            write_new_message_group_tx(MsgId, ApiMsgId, Hash, Payload, Now, ExpiresAt),
            {created, ApiMsgId, MsgId};
        [#bcast_message_hash{msg_id = ExistingMsgId}] ->
            case mnesia:wread({?TAB_MSG, ExistingMsgId}) of
                [#bcast_message{} = Existing] ->
                    %% Refresh: bump the expiry AND rewrite the index rows (see
                    %% write_message_tx/7) so a TTL reap that already removed
                    %% them cannot leave the live message unfindable.
                    mnesia:write(Existing#bcast_message{
                        expires_at = max(Existing#bcast_message.expires_at, ExpiresAt)
                    }),
                    write_message_index_rows(Existing),
                    {existing, Existing#bcast_message.api_msg_id, ExistingMsgId};
                [] ->
                    write_new_message_group_tx(MsgId, ApiMsgId, Hash, Payload, Now, ExpiresAt),
                    {created, ApiMsgId, MsgId}
            end
    end.

write_new_message_group_tx(MsgId, ApiMsgId, Hash, Payload, Now, ExpiresAt) ->
    write_message_rows_tx(#bcast_message{
        msg_id = MsgId,
        api_msg_id = ApiMsgId,
        content_hash = Hash,
        payload = Payload,
        created_at = Now,
        expires_at = ExpiresAt
    }).

%% Canonical delivery row for one entry, using the group-resolved message.
promote_entry_delivery_tx(Entry, _ResolvedApiMsgId, ResolvedMsgId) ->
    DeliveryId = maps:get(delivery_id, Entry),
    case mnesia:wread({?TAB_MSG_REC, DeliveryId}) of
        [_] ->
            already_promoted;
        [] ->
            Delivery = #bcast_msg{
                delivery_id = DeliveryId,
                msg_id = ResolvedMsgId,
                product_key = maps:get(product_key, Entry),
                topic_template = maps:get(topic_template, Entry),
                target_ack_count = length(maps:get(devices, Entry)),
                counter = 0,
                device_names = maps:get(devices, Entry),
                created_at = maps:get(created_at, Entry),
                expires_at = maps:get(expires_at, Entry)
            },
            mnesia:write(Delivery),
            ok
    end.

%% Entry shape matches emqx_bcast_intake:entry(). Runs inside a mnesia
%% transaction (promoter batch or owner create_sync).
%% Idempotent: an already-committed delivery returns {error, already_exists}
%% instead of re-writing the rows (a create_sync retry after an
%% index-append failure used to double-count; test/legacy path).
-spec promote_entry_tx(map()) -> {ok, api_msg_id(), #bcast_msg{}} | {error, term()}.
promote_entry_tx(Entry) ->
    DeliveryId = maps:get(delivery_id, Entry),
    case mnesia:wread({?TAB_MSG_REC, DeliveryId}) of
        [_] ->
            {error, already_exists};
        [] ->
            promote_entry_tx_new(Entry, DeliveryId)
    end.

promote_entry_tx_new(Entry, DeliveryId) ->
    Payload = maps:get(payload, Entry),
    Hash = maps:get(hash, Entry),
    ApiMsgId = maps:get(api_msg_id, Entry),
    MsgId = maps:get(msg_id, Entry),
    ProductKey = maps:get(product_key, Entry),
    TopicTemplate = maps:get(topic_template, Entry),
    Devices = maps:get(devices, Entry),
    CreatedAt = maps:get(created_at, Entry),
    ExpiresAt = maps:get(expires_at, Entry),
    %% Hash resolve and message create/refresh are one step; dedup
    %% resolves to an existing message whose TTL is refreshed in the same
    %% write.
    {_Status, ResolvedApiMsgId, ResolvedMsgId} = write_message_inc_tx(
        Payload, Hash, ApiMsgId, MsgId, CreatedAt, ExpiresAt - CreatedAt
    ),
    Delivery = #bcast_msg{
        delivery_id = DeliveryId,
        msg_id = ResolvedMsgId,
        product_key = ProductKey,
        topic_template = TopicTemplate,
        target_ack_count = length(Devices),
        counter = 0,
        device_names = Devices,
        created_at = CreatedAt,
        expires_at = ExpiresAt
    },
    mnesia:write(Delivery),
    {ok, ResolvedApiMsgId, Delivery}.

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
    recovered_acked_devices(
        Delivery,
        mnesia:dirty_read(?TAB_MSG_ACKED, DeliveryId),
        mnesia:dirty_read(?TAB_MSG_PART_ACCOUNTED, DeliveryId)
    ).

%% Persist the ACK set known to the delivery owner. The two-argument form
%% always runs the full completion check and maps pending details to pending.
%% The three-argument form separates normal batch persistence from completion
%% verification:
%%
%%   * full: read the canonical target list, durable markers and legacy
%%     accounting, then complete or return {pending, RemainingTargets,
%%     {MarkerRows, Anchor}} with the exact remaining target count,
%%     marker-row count and optional anchor;
%%   * {incremental, ExpectedMarkerRows, Anchor}: under the existing locks,
%%     count this delivery's marker rows and verify that one marker row still
%%     starts with Anchor without copying device names. Append the named ACK
%%     delta only when the count and anchor still match a multi-row history,
%%     no legacy rows exist and the batch is non-empty; otherwise fall back to
%%     full. It never decides completion.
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

flush_delivery_acks_tx(DeliveryId, Acks, Mode) ->
    lock_delivery_acks_tx(DeliveryId),
    case Mode of
        {incremental, ExpectedMarkerRows, Anchor} when
            is_integer(ExpectedMarkerRows), ExpectedMarkerRows > 1, is_binary(Anchor)
        ->
            incremental_flush_delivery_tx(DeliveryId, Acks, ExpectedMarkerRows, Anchor);
        _ ->
            full_flush_delivery_tx(DeliveryId, ack_names_set(Acks))
    end.

incremental_flush_delivery_tx(DeliveryId, Acks, ExpectedMarkerRows, Anchor) ->
    case can_incremental_flush_tx(DeliveryId, Acks, ExpectedMarkerRows, Anchor) of
        true ->
            write_ack_delta(DeliveryId, Acks),
            pending;
        false ->
            full_flush_delivery_tx(DeliveryId, ack_names_set(Acks))
    end.

can_incremental_flush_tx(DeliveryId, Acks, ExpectedMarkerRows, Anchor) ->
    ExpectedMarkerRows > 1 andalso
        local_delivery_row_present(DeliveryId) andalso
        ack_names_nonempty(Acks) andalso
        local_marker_row_count(DeliveryId) =:= {ok, ExpectedMarkerRows} andalso
        local_marker_anchor_present(DeliveryId, Anchor) andalso
        not has_legacy_ack_rows_tx(DeliveryId).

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

%% Only a local ETS hit can skip the full path. A miss delegates to the full
%% transaction, whose canonical mnesia:read/3 is the sole not_found authority.
local_delivery_row_present(DeliveryId) ->
    try
        ets:member(?TAB_MSG_REC, DeliveryId)
    catch
        error:badarg -> false
    end.

%% Legacy accounting and meta rows are rare and must be folded into the named
%% evidence under the same locks. Checking local presence avoids three extra
%% reads on the normal incremental path.
has_legacy_ack_rows_tx(DeliveryId) ->
    try
        ets:member(?TAB_MSG_PART_ACCOUNTED, DeliveryId) orelse
            ets:member(?TAB_MSG_META, DeliveryId) orelse
            ets:member(?TAB_MSG_META_CNT, DeliveryId)
    catch
        error:badarg ->
            true
    end.

%% Count only this delivery's marker rows without copying device names.
%% A changed count, unavailable local table or legacy rows forces full.
local_marker_row_count(DeliveryId) ->
    MatchSpec = [
        {
            #bcast_msg_acked{delivery_id = DeliveryId, _ = '_'},
            [],
            [true]
        }
    ],
    try
        {ok, ets:select_count(?TAB_MSG_ACKED, MatchSpec)}
    catch
        error:badarg ->
            unavailable
    end.

%% Verify that one marker row for this delivery still starts with Anchor
%% without copying its device names.
local_marker_anchor_present(DeliveryId, Anchor) ->
    MatchSpec = [
        {
            #bcast_msg_acked{delivery_id = DeliveryId, device_names = [Anchor | '_']},
            [],
            [true]
        }
    ],
    try
        ets:select_count(?TAB_MSG_ACKED, MatchSpec) > 0
    catch
        error:badarg ->
            false
    end.

full_flush_delivery_tx(DeliveryId, Acks) ->
    case mnesia:read(?TAB_MSG_REC, DeliveryId, write) of
        [] ->
            {error, not_found};
        [#bcast_msg{} = Delivery] ->
            Accounts = mnesia:read(?TAB_MSG_PART_ACCOUNTED, DeliveryId, write),
            OldMarkers = mnesia:read(?TAB_MSG_ACKED, DeliveryId, write),
            OldRows = length(OldMarkers),
            Durable = recovered_acked_devices(Delivery, OldMarkers, Accounts),
            Effective = sets:union(Acks, Durable),
            case all_targets_acked(Delivery, Effective) of
                true ->
                    complete_delivery_tx(DeliveryId);
                false when Accounts =:= [] ->
                    Delta = sets:subtract(Acks, Durable),
                    {MarkerRowCount, FinalMarkers} =
                        case sets:size(Delta) of
                            0 ->
                                {OldRows, OldMarkers};
                            _ ->
                                Marker = ack_marker(DeliveryId, Delta),
                                mnesia:write(Marker),
                                {OldRows + 1, [Marker | OldMarkers]}
                        end,
                    Remaining = remaining_targets(Delivery, Effective),
                    Anchor = marker_anchor(FinalMarkers),
                    {pending, Remaining, {MarkerRowCount, Anchor}};
                false ->
                    consolidate_legacy_acks_tx(DeliveryId, Effective, OldMarkers),
                    mnesia:delete({?TAB_MSG_PART_ACCOUNTED, DeliveryId}),
                    mnesia:delete({?TAB_MSG_META, DeliveryId}),
                    mnesia:delete({?TAB_MSG_META_CNT, DeliveryId}),
                    %% Consolidation leaves one aggregate marker row, so there
                    %% is no anchor and the next flush runs full.
                    Remaining = remaining_targets(Delivery, Effective),
                    {pending, Remaining, {1, undefined}}
            end
    end.

%% Anchor at the larger of two distinct first names from non-empty marker
%% rows. Consolidation rewrites every row into one sorted row whose first name
%% is smaller, so the anchor stops being any row's first name and forces full.
marker_anchor(MarkerRows) ->
    FirstNames = lists:usort([
        First
     || #bcast_msg_acked{device_names = [First | _]} <- MarkerRows,
        is_binary(First)
    ]),
    case FirstNames of
        [_, _ | _] -> lists:max(FirstNames);
        _ -> undefined
    end.

remaining_targets(Delivery, Acked) ->
    sets:size(sets:subtract(target_devices(Delivery), Acked)).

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

write_ack_delta(DeliveryId, AckNames) ->
    case ack_names_list(AckNames) of
        [] ->
            ok;
        DeviceNames ->
            mnesia:write(#bcast_msg_acked{
                delivery_id = DeliveryId,
                device_names = lists:sort(DeviceNames)
            })
    end.

ack_names_set(Names) when is_list(Names) -> sets:from_list(Names);
ack_names_set(Names) -> Names.

ack_names_list(Names) when is_list(Names) -> Names;
ack_names_list(Names) -> sets:to_list(Names).

ack_names_nonempty([]) -> false;
ack_names_nonempty([_ | _]) -> true;
ack_names_nonempty(Names) -> sets:size(Names) > 0.

%% With no legacy accounting rows the markers are the complete durable
%% evidence, so returning them must not hash the target list into partitions.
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
    try sets:size(sets:subtract(target_devices(Delivery), recovered_acked_devices(Delivery))) of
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

target_devices(#bcast_msg{device_names = DeviceNames}) ->
    sets:from_list(DeviceNames).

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

%% Hash lookup only; decides whether the message record must be created
%% (NewMsg = true) or refreshed (false).
resolve_message_tx(Hash, ApiMsgId, MsgId, _Now, _TTL) ->
    case mnesia:wread({?TAB_MSG_HASH, Hash}) of
        [] ->
            {created, ApiMsgId, MsgId, true};
        [#bcast_message_hash{msg_id = ExistingMsgId}] ->
            case mnesia:wread({?TAB_MSG, ExistingMsgId}) of
                [#bcast_message{} = Existing] ->
                    {existing, Existing#bcast_message.api_msg_id, ExistingMsgId, false};
                [] ->
                    {created, ApiMsgId, MsgId, true}
            end
    end.

%% Hash resolve + message create/refresh in one step. Callers must
%% finish every delivery write before calling this.
write_message_inc_tx(Payload, Hash, ApiMsgId, MsgId, Now, TTL) ->
    case mnesia:wread({?TAB_MSG_HASH, Hash}) of
        [] ->
            write_new_message_inc_tx(MsgId, ApiMsgId, Hash, Payload, Now, TTL),
            {created, ApiMsgId, MsgId};
        [#bcast_message_hash{msg_id = ExistingMsgId}] ->
            case mnesia:wread({?TAB_MSG, ExistingMsgId}) of
                [#bcast_message{} = Existing] ->
                    mnesia:write(Existing#bcast_message{
                        expires_at = max(Existing#bcast_message.expires_at, Now + TTL)
                    }),
                    {existing, Existing#bcast_message.api_msg_id, ExistingMsgId};
                [] ->
                    %% The hash points at a message record that is already
                    %% gone; create a fresh one under the new id.
                    write_new_message_inc_tx(MsgId, ApiMsgId, Hash, Payload, Now, TTL),
                    {created, ApiMsgId, MsgId}
            end
    end.

write_new_message_inc_tx(MsgId, ApiMsgId, Hash, Payload, Now, TTL) ->
    write_message_rows_tx(#bcast_message{
        msg_id = MsgId,
        api_msg_id = ApiMsgId,
        content_hash = Hash,
        payload = Payload,
        created_at = Now,
        expires_at = Now + TTL
    }).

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

write_message_tx(true, Payload, Hash, ApiMsgId, MsgId, Now, TTL) ->
    Record = #bcast_message{
        msg_id = MsgId,
        api_msg_id = ApiMsgId,
        content_hash = Hash,
        payload = Payload,
        created_at = Now,
        expires_at = Now + TTL
    },
    mnesia:write(Record),
    mnesia:write(#bcast_message_hash{hash = Hash, msg_id = MsgId}),
    mnesia:write(#bcast_message_api_id{api_msg_id = ApiMsgId, msg_id = MsgId}),
    mnesia:write(#bcast_message_order{key = {Now, MsgId}});
write_message_tx(false, _Payload, _Hash, _ApiMsgId, MsgId, Now, TTL) ->
    case mnesia:wread({?TAB_MSG, MsgId}) of
        [#bcast_message{} = Existing] ->
            %% A refresh re-establishes the whole row set, not just the expiry.
            %% The TTL reaper removes a message's hash / API-id / order rows
            %% before the body, and a refresh that lands in that window keeps
            %% the body: a refresh that wrote the body alone would leave a live
            %% message with no content index, and the next registration of the
            %% same content would resolve to a different MessageId.
            mnesia:write(Existing#bcast_message{
                expires_at = max(Existing#bcast_message.expires_at, Now + TTL)
            }),
            write_message_index_rows(Existing);
        [] ->
            ok
    end.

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
