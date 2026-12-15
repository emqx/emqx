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
emqx_bcast_promoter.erl   -- drains intake, commits to mria, appends index, broadcasts trigger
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

- **Acceptance is in-memory.** A QoS=1 `200` only means the request was
  enqueued in the node-local intake queue; the promoter's mria commit is
  the durability point. Entries queued at a node crash may be lost.
- **Storage is `ram_copies`.** Every core keeps a copy so transactions run
  locally, but a full cluster restart drops pending deliveries.
- **The per-device index is derived state.** `emqx_bcast_index_owner`
  shards own it in their process heaps and rebuild it from `bcast_msg` on
  activation/takeover; the legacy `bcast_msg_index`/`bcast_quota` mnesia
  tables are migration-only.
- **ACK ownership is split.** A device shard removes the index entry and
  forwards the named ACK to `shard_of_delivery(Did)`. The delivery owner
  batches device names and their source shards for 10 ms. Storage merges
  these names under a transaction lock and confirms a committed batch to its
  source shards after the transaction returns. Normal flushes run in at most
  one monitored worker per delivery owner so a blocked storage write does not
  stall admission. Explicit flushes and activation wait for that worker, and
  reset stops it before clearing state. A failed delivery retries
  after 500 ms independently of other deliveries. Delivery ACK and delete
  paths take these five records in the same order: `bcast_msg_acked`,
  `bcast_msg_part_accounted`, `bcast_msg_meta`, `bcast_msg_meta_counter`,
  then `bcast_msg`.
- **Normal local batches append a delta.** Only an initial send from a local
  source shard carries `{fresh, Source}` and can choose incremental
  persistence. Cross-node sends, retries, old-format casts, histories with
  fewer than two marker rows or no valid anchor, and batches that could cover
  the remaining targets run the full check. The two-argument
  `flush_delivery_acks/2` API always runs the full check. The owner keeps a
  bounded per-delivery hint, `{RemainingTargets, ExpectedMarkerRows, Anchor}`
  in `delivery_ack_progress` (at most 4096 entries), only to select a mode;
  the hint never proves completion. Completion, deletion, rebuild, and
  partition reset clear it.
- **Incremental flushes verify evidence cheaply.** Under the five-record
  locks, an incremental flush checks that the canonical row is locally
  present, counts exactly this delivery's marker rows with an exact-key
  `ets:select_count`, verifies that a marker row still starts with `Anchor`
  through a bound `Did` match spec (`[Anchor | '_']`), and checks for legacy
  rows. It copies no history names and appends only the new delta names. A
  completion candidate runs the full mode, and a local miss, changed row
  count, missing anchor, or legacy row falls back to the full check inside
  the same storage transaction; canonical `mnesia:read/3` is the only
  authority for `not_found`. The full check reads the canonical targets,
  named markers, and legacy evidence, completes the delivery only when named
  evidence covers every target, and otherwise returns the exact remaining
  count plus `{MarkerRows, Anchor}` (`flush_delivery_acks/2` maps this to
  `pending`). When at least two marker rows have distinct non-empty first
  names, `Anchor` is the larger of those first names; otherwise it is
  undefined. Legacy consolidation rewrites all rows into one sorted row whose
  first name is below the saved anchor. A legal later delta cannot start
  with that already durable anchor. Even if later appends restore the
  expected row count, the anchor remains absent, so repeated consolidation
  and appends force the full check instead of hiding a changed history. An
  external `/2` merge or append changes the row count or drops the anchor in
  the same way. This prevents duplicate bag rows and missed completions
  without caching all history names.
- **The source tracks unconfirmed names.** Each name carries its own 500 ms
  deadline starting from arrival, so a late ACK is not pulled into an
  earlier name's retry tick. One timer tracks the earliest due name.
  Removing a name keeps an existing timer, or cancels it when no names
  remain, instead of rescanning all pending names. On the first two due
  ticks the name is resent to the delivery owner. On the third due tick it
  is removed from the pending set, its index entry and quota are restored
  without consuming another request's reservation, and online delivery is
  triggered. The normal 10 ms owner flush window is unchanged, and retries
  keep their own 500 ms deadlines. A confirmation or delete removes only the
  named entries. Old pending values from earlier builds remain readable
  during an upgrade. Management and expiry deletion send
  `forget_delivery_acks` after commit. If the notification is lost, the owner
  tolerates a temporary local miss and checks the canonical row under the
  storage transaction's lock.
- **Recovery uses durable ACK evidence.** Both targeted activation and a
  full rebuild exclude devices with durable ACKs. A lost volatile ACK can
  cause redelivery. Activation flushes pending names before rebuilding.
  If any flush fails, the shard keeps its index and retries only the
  unfinished work. Ownership loss makes a best-effort flush before the
  shard drops volatile state.
- **New deliveries write one canonical row.** Promotion writes `bcast_msg` and
  does not write `bcast_msg_meta`, `bcast_msg_meta_counter`, or
  `bcast_msg_part_accounted`. The old tables remain for read-only recovery and
  old-backlog drain. Recovery unions legacy ACK subsets; a numeric
  `bcast_msg_part_accounted` row contributes its canonical partition only when
  `acked` equals that partition's unique device count. A counter or a missing
  queue entry never proves an ACK. An aggregate flush or delete removes the old
  rows for that delivery after the new ACK evidence is durable; startup does not
  purge the old backlog.
- **Public behavior is unchanged.** Metric names and logical-delivery units,
  200/429 acceptance, QoS0 delivery, offline replay, and management API shapes
  keep their existing contracts.
- **Counters are node-local and eventually consistent**, anchored at the
  durable commit; the ledger identity is
  `wanted = acked + auto_acked + ttl_expired + canceled + queued + inflight`.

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
framework kills the callback and answers `503` — while the plugin's request may
still be running with nobody to answer it, and with any quota reservation it
took left behind until the stale-reservation sweep.

So an RPC the plugin issues *inside a request* has to finish well before that
budget, and the plugin has to answer for itself:

- `emqx_bcast_utils:api_budget_ms/0` reads the live setting (with the legacy
  `plugins.api_gateway.timeout` fallback the framework uses) and
  `api_rpc_timeout_ms/0` derives the per-call budget from it, leaving room to
  build the answer.
- The replicant-to-core API forward, the admission legs (global reserve plus the
  per-device shard calls) and the cluster-wide metrics reset use it. A reset
  also runs its per-node calls together, so its cost is one per-node timeout
  rather than one per node, per phase.
- Everything no request waits for — maintenance sweeps, table waits, copy-type
  checks — is not bound by it and uses the plugin's own budgets
  (`?BCAST_RPC_CALL_TIMEOUT_MS` and friends in `include/emqx_bcast.hrl`), where
  a slow cluster may take seconds and nothing is lost by waiting.

Management reads follow the same rule and read through indexes rather than
scanning: `bcast_msg` carries a secondary index on `msg_id` for a message's
outstanding deliveries, and `bcast_message_order` orders the message list by
`{created_at, msg_id}` so a page costs its own size. `t_admission_fits_the_endpoint_budget`,
`t_metrics_reset_fits_the_endpoint_budget` and `t_management_reads_use_indexes`
guard this.

## Tests

```bash
# Unit tests
MIX_ENV=emqx-enterprise-test mix test

# CT suite (Docker-based)
scripts/ct/run.sh --app plugins/emqx_bcast
```

`emqx_bcast_topo_perf_SUITE` keeps the original 12k-client online and
serial-reconnect offline workloads (6k online, then 6k absent clients
reconnect) with Mnesia tracing enabled by default. Its assertions separate
four budgets:

- **Fixed overhead**: total Mnesia call count, in/out bytes, dirty writes,
  and legacy table writes keep their absolute ceilings. Batch `bcast_msg`
  dirty read calls and bytes also keep absolute ceilings, and each delivery
  may read `bcast_msg` and `bcast_msg_acked` at most four times.
- **Incremental batches**: each delivery flushes at least once, partial
  flushes append at most one marker delta, and each delivery's final flush
  writes no marker. Every flush takes all five record locks, so
  `5 * Flushes <= Locks <= 5 * (Flushes + Deliveries) + 16`. Transactions
  stay between the flush count and `Flushes + 2 * Deliveries`, and the
  remaining Mnesia operation counts keep absolute ceilings.
- **Time window**: the online workload keeps the original 64-flush and
  100-transaction caps. The offline replay workload uses
  `64 + ceil(ElapsedMs / 10)` flushes, where `ElapsedMs` is the serial
  reconnect workload runtime and 10 ms is the unchanged normal coalescing
  window. The reconnect cadence and coalescing window are not changed.
- **Retries and same-Did latency**: actual source retransmissions are counted
  from `send_delivery_acks/3` only when `Kind =:= retry` and the pair list is
  non-empty; empty `retry_pending_delivery_acks/1` ticks are not counted.
  Both 12k workloads require zero actual retries.
  `t_mnesia_ack_flush_same_did_12_rounds` drives 1200 devices on one device
  shard through 12 rounds, waits for durable confirmation, and checks the
  management `PendingCount` each round. It requires exactly 12 flushes,
  12 transactions, 60 record locks, at most 4 reads of each table, zero
  actual retries, and confirmation latency below 250 ms.

`t_mnesia_ack_flush_append_scaled` forces eight partial flushes for 1200
targets and checks that each round persists only its delta names with bounded
marker input bytes.
