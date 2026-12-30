# EMQX Bcast Plugin -- Developer Guide

This document is for plugin developers. End users should read the
[README](../README.md) and [USAGE.md](USAGE.md) instead.

## Build

From the repository root:

```bash
MIX_ENV=emqx-enterprise make plugin-emqx_bcast
```

or from `plugins/emqx_bcast`:

```bash
MIX_ENV=emqx-enterprise mix do deps.get, emqx.plugin
```

The package is generated at `<repo>/_build/plugins/emqx_bcast-<vsn>.tar.gz`
(`vsn` is read from `plugins/emqx_bcast/VERSION`).

## Architecture

Acceptance and durability (QoS=1):

```
HTTP POST /pub
  └── emqx_bcast_api.erl                 -- routes by Action, forwards to a core node
        ├── emqx_bcast_pub_broadcast.erl -- PubBroadcast (QoS0 fanout)
        ├── emqx_bcast_batch_pub.erl     -- BatchPub QoS0/QoS1, validation, topic resolution
        └── emqx_bcast_register_message.erl -- RegisterMessage create/refresh

emqx_bcast_intake.erl     -- bounded node-local ETS acceptance queue (the 200 path)
emqx_bcast_promoter.erl   -- commits queued deliveries, appends index, broadcasts trigger
emqx_bcast_storage.erl    -- mria message/delivery tables, durable ACK rows,
                             legacy recovery, promotion tx, management queries, cleanup
emqx_bcast_id.erl         -- emqx_guid <-> API UUID mapping, content-hash derived message ids
```

Delivery and accounting:

```
emqx_bcast_index_owner.erl    -- 48 core-side shards; authoritative per-device FIFO,
                                 delivery-owned ACK aggregation, claim/ack/release,
                                 admission quota, ledger gauges, rebuild
emqx_bcast_pull_shard.erl     -- per-node device pull shards; per-client state row
                                 (claim round + unacked window + cached subscriptions)
emqx_bcast_pull_server_pool.erl -- core-side worker pool: want_next claims, ack workers,
                                 QoS0 broadcast and QoS1 trigger fanout
emqx_bcast_ack_shard.erl      -- per-node ack accumulation partitioned like pull shards
```

Device and infrastructure:

```
emqx_bcast.erl            -- hooks (connect/subscribe/resume/ping/acked), device registry,
                             core routing helpers, legacy table migration
emqx_bcast_app.erl        -- application lifecycle, config change -> pool restart
emqx_bcast_sup.erl        -- supervisor: pools, pull/ack shards, core-only children
emqx_bcast_config.erl     -- normalizes plugin config (defaults, clamping, topic validation)
emqx_bcast_utils.erl      -- GUID/UUID, SHA-256, Base64, topic expansion, pool helpers
emqx_bcast_cleanup.erl    -- cleanup timer on the cleanup-leader core
emqx_bcast_metrics.erl    -- Prometheus counters + scrape-time gauges
emqx_bcast_mgmt_api.erl   -- messages/deliveries management endpoints
```

Key contracts:

- **QoS 1 stores the message before returning its ID.** BatchPub and
  RegisterMessage share a synchronous transaction for message creation
  and TTL extension. A `200` from BatchPub also confirms that the core
  queued the delivery locally. If that core crashes before the promoter
  commits the delivery, the queued work can be lost.
- **Storage is `ram_copies`.** Every core keeps a copy so transactions run
  locally, but a full cluster restart drops pending deliveries.
- **The per-device index is derived state.** `emqx_bcast_index_owner`
  shards own it in their process heaps and rebuild it from `bcast_msg` on
  activation/takeover; the legacy `bcast_msg_index`/`bcast_quota` mnesia
  tables are migration-only.
- **Admission checks one core.** The quota owner checks global usage and
  the full-device ETS set. If the set is empty, it skips all device lookups.
  The plugin supervisor owns the quota tables. A shard restart retains
  both the counters and the last delta position reported to the owner.
  Admission atomically adds the batch size if usage before the batch is
  below the global limit. One batch can cross the limit. A failed enqueue
  releases the charge. Other cores send their quota deltas every second.
- **Intake tracks one charge per delivery ID.** A successful append transfers
  the charge to the device index. After a partial append, intake retains
  only the targets on failed shards and retries those shards. Each shard
  skips live entries and devices with pending or durable ACKs. If the
  committed delivery has gone, the promoter clears the intake charge and
  requests a recount because the index may have released the quota already.
- **Device limits are approximate.** Each shard reports threshold crossings.
  Recounts, activation and limit changes refresh the full-device set. A burst
  can exceed the limit while a batch waits for indexing or a remote update.
- **Pull shards limit concurrent claims.** Each shard can have 2,000 claims
  in progress. It remembers up to 2,000 additional device keys for a quick
  retry when slots open. The five-second sweep picks up any remaining
  requests from the device rows.
- **Activation and the 60-second recount share one correction.** The owner
  samples peer balances before and after reading its local counters. Remote
  calls stay outside the interval where local admissions invalidate a sample.
  On recovery, the coordinator transfers intake charges for the deliveries
  in the snapshot to the shards that completed their rebuild. If a read or
  write RPC fails, the recount worker retries the handoff for that snapshot.
  The owner adds the correction to the live total to preserve concurrent updates.
  If quota accounting is busy or the membership snapshot changes, the owner
  schedules a recount in 501–1000 ms.
- **ACK ownership is split.** The device shard removes the index entry and
  sends the device name to `shard_of_delivery(Did)`. The delivery owner
  normally batches ACKs for 10 ms. It waits for any active write to finish
  before scheduling the next window. If a pending delivery has a partial
  commit recorded in the progress cache, the owner batches for 100 ms.
  New arrivals share that window. Deliveries in backoff do not extend it
  and retry separately after 500 ms. Normal
  flushes and periodic cleanup share one monitored worker per owner.
  Explicit flushes and activation wait for it. Reset stops it. A local
  delivery miss gets 100 ms to replicate before a transactional check.
- **ACK and delete transactions lock records in order.** Acquire
  `bcast_msg_acked`, `bcast_msg_part_accounted`, `bcast_msg_meta`,
  `bcast_msg_meta_counter`, then `bcast_msg`. Delete `bcast_msg` last.
- **Only a full check decides completion.** It compares canonical targets
  with durable ACK evidence plus the batch. Source retries, replay entries,
  remote ACKs and `flush_delivery_acks/2` always take this path.
- **Fresh local ACKs establish an anchor.** Only initial local ACK sends
  for non-replay entries qualify. Each owner caches only `first` and
  `trusted` hints for up to 4096 deliveries. A full check that returns
  no hint frees the slot. Existing markers cannot establish an anchor
  without a cached first batch. The first two partial batches run full checks.
  Starting with no markers or legacy rows, the first records its delta size.
  The second must find one marker of that size and add only new names.
  The larger of the two sorted markers' first names becomes the anchor.
- **Incremental flushes append one delta.** A later fresh local batch must
  be smaller than the remaining target count. Under the same locks, storage
  checks local delivery existence and absence of legacy rows. Two
  `ets:select_count/2` calls verify the expected marker count and exactly
  one row starting with the anchor without copying ACK history. A failed
  check falls back to full verification in the same transaction.
- **Each name has two retry deadlines, 500 ms apart.** At the first
  deadline the source sends only the delivery ID and a timer reference
  to a local owner. The owner can cancel that resend while it holds
  the delivery. Otherwise the source resends names still unconfirmed
  after 200 ms. Remote owners and second attempts use direct retries.
  The probe never confirms a name or postpones the second deadline.
  At the next deadline a monitored worker checks durable ACKs and delivery
  existence. Confirmed names and deleted deliveries leave the retry set.
  Missing ACKs or a failed check restore deliveries at the head of the FIFO.
  Only restored deliveries use publication order. A released claim follows
  them and precedes the unchanged queue. Restoration preserves claim
  attempts and charges only added entries.
  The source triggers online delivery and resends restored ACKs every 5 s.
- **Confirmation follows commit.** The owner groups names by source shard
  and forwards the product key when available. A late confirmation removes
  a restored entry and releases quota only if the entry still exists.
  Management and TTL deletes send `forget_delivery_acks` after commit.
- **Activation preserves ACK progress.** Each shard must flush its deliveries
  before rebuilding. A live source keeps pending names and deadlines.
  Rebuild skips durable ACKs and unconfirmed names except those marked
  `restored`. It verifies a local delivery miss in a transaction. Ownership
  loss triggers a best-effort flush before volatile state is dropped.
- **Legacy recovery is read-only.** New deliveries write only `bcast_msg`.
  Recovery unions ACK markers with each numeric `bcast_msg_part_accounted`
  partition whose `acked` matches its unique target count. A counter or
  missing queue entry never proves an ACK.
- **Legacy maintenance runs in transactions.** Consolidating part accounts
  removes the old accounts, meta and counter even on a partial flush. The
  sweep checks up to 10,000 nonpositive counters per pass. Without meta it
  removes only the counter. With meta it clears orphan rows, deletes fully
  ACKed deliveries or writes back the same distinct remaining target count
  that management reads and full ACK checks use.
  Only committed delivery deletions trigger `forget_delivery_acks`.
  Follow the [cluster upgrade procedure](USAGE.md#cluster-wide-upgrades-and-operations).
- **Public behavior is unchanged.** Metric names, 200/429 acceptance, QoS0
  delivery, offline replay and management API shapes keep their contracts.
- **Metrics distinguish index updates from persistence.** The device node
  counts a matched PUBACK when the core reports `counted`. A replay still
  tracked by the source returns `duplicate`. Losing that state before ACK
  commit can let a new matched PUBACK count again. Check quota and
  durable rows separately from the [delivery ledger](API.md#qos1-delivery-ledger-counters).

## Config compatibility

`priv/config_schema.avsc` and `priv/config.hocon` still declare three settings
that drive no behaviour: `msg_warn_threshold`, `force_upgrade_qos` and
`delivery_queue_max`. Their features were removed in the 0.2.0 delivery
redesign (`msg_warn_threshold` lost its consumer when the pending-delivery
quota replaced the warning threshold). **Keep the declarations**:

- A config stored by an older plugin version still carries those names, and the
  schema validation that runs while such a config is decoded rejects a field the
  schema no longer declares, so the plugin fails to load after an upgrade.
  `delivery_queue_max` is the one an 0.1.1-era config sets.
- The dashboard plugin config page requires every field the schema declares to
  be present in the config it serves, and does not fall back to the avsc default
  for a missing field, so the defaults file has to ship them as well.

They are declared without `$ui`, which hides them on the config page, and
`emqx_bcast_config:normalize/1` accepts `msg_warn_threshold` without using it.
`t_default_config_covers_schema` in `emqx_bcast_SUITE` guards both directions.

## API request budget

Plugin endpoints are served through `/plugin_api/:plugin/[...]`, and the
framework runs each callback under its own budget:
`plugins.api_endpoint.timeout`, **5 seconds by default**. When that expires the
framework kills the callback and answers `503`. The next quota recount can
reclaim the charge of a callback that died before enqueueing its request.

So an RPC the plugin issues *inside a request* has to finish well before that
budget, and the plugin has to answer for itself:

- `emqx_bcast_utils:api_budget_ms/0` reads the live setting (with the legacy
  `plugins.api_gateway.timeout` fallback the framework uses) and
  `api_rpc_timeout_ms/0` derives the per-call budget from it, leaving room to
  build the answer.
- The replicant-to-core API forward, the quota owner call and the
  cluster-wide metrics reset use it. A reset
  also runs its per-node calls together, so its cost is one per-node timeout
  rather than one per node, per phase.
- Everything no request waits for — maintenance sweeps, table waits, copy-type
  checks — is not bound by it and uses the plugin's own budgets
  (`?BCAST_RPC_CALL_TIMEOUT_MS` and friends in `include/emqx_bcast.hrl`), where
  a slow cluster may take seconds and nothing is lost by waiting.

Management reads follow the same rule and read through indexes rather than
scanning: `bcast_msg` carries a secondary index on `msg_id` for a message's
outstanding deliveries, and `bcast_message_order` orders the message list by
`{created_at, msg_id}` so a page costs its own size. `t_quota_suspended_device_shard`,
`t_metrics_reset_fits_the_endpoint_budget` and `t_management_reads_use_indexes`
guard this.

## Tests

```bash
# Unit tests
MIX_ENV=emqx-enterprise-test mix test

# CT suite (Docker-based)
scripts/ct/run.sh --app plugins/emqx_bcast
```

The single-core Mnesia probes in `emqx_bcast_topo_perf_SUITE` enable tracing
by default. Each delivery allows at most four `mnesia:read` calls per table for `bcast_msg` and
`bcast_msg_acked`, at most one marker write per partial flush and none on
completion. The two 12k workloads and the 12-round test require zero
non-empty `send_delivery_acks/3` retry sends.

Across cores, initial ACKs and retries carry the same source shard ID.
Each flush that includes a remote ACK reads the delivery and its markers
to exclude previously persisted names and check completion. Five such
flushes for one live delivery exceed the single-core read budget.

- **12k clients.** Both workloads cap Mnesia calls, bytes and dirty writes.
  `5 * Flushes <= Locks <= 5 * (Flushes + Deliveries) + 16` and
  `Flushes <= Transactions <= Flushes + 2 * Deliveries`. Online allows
  64 flushes and 100 transactions. Offline replay with 6k online and 6k
  serial reconnects allows `64 + ceil(ElapsedMs / 10)` flushes.
- **`t_mnesia_ack_flush_same_did_12_rounds`.** One source shard ACKs
  1200 devices in 12 rounds. Each round checks confirmation within 250 ms
  and the remaining count or final deletion. Tracing requires 12 flushes,
  12 transactions and 60 locks. A separate `ets:lookup(bcast_msg_acked, Did)`
  probe must see the suite's control call and no direct calls from
  `emqx_bcast_storage`. It excludes lookups inside traced marker reads.

`t_mnesia_ack_flush_append_scaled` drives 1200 targets through seven partial
flushes and one completing flush. It checks each persisted delta, the bytes
written to Mnesia for each marker and marker removal on completion.
