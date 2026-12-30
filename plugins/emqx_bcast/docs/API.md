# EMQX Bcast Plugin -- API Reference

## General

**Endpoint**: `POST /api/v5/plugin_api/emqx_bcast/pub`

**Authentication**: HTTP Basic Auth using an EMQX API Key as username and API Secret as password.

```bash
curl -u "<api_key>:<api_secret>" -X POST "http://<host>:18083/api/v5/plugin_api/emqx_bcast/pub" \
  -H "Content-Type: application/json" -d '{...}'
```

**Success Response**:

```json
{ "Success": true, "RequestId": "550e8400-e29b-41d4-a716-446655440000", "MessageId": "550e8400-e29b-41d4-a716-446655440000" }
```

**Error Response**:

```json
{ "Success": false, "RequestId": "550e8400-e29b-41d4-a716-446655440000", "Code": "ErrorCode", "ErrorMessage": "human-readable description" }
```

`RequestId` is UUID v4. `MessageId` is a UUID string: v4 for PubBroadcast and QoS=0 BatchPub; for RegisterMessage and BatchPub QoS=1 with new inline `MessageContent` it is derived from the payload's SHA-256 (a valid UUID string, not necessarily v4), and reused content returns the stored id.

---

## Action: PubBroadcast

Broadcasts a message to all online devices within a product. Offline devices do not receive the message; no storage is performed.

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `Action` | String | Yes | `"PubBroadcast"` |
| `ProductKey` | String | Yes | Target product identifier |
| `MessageContent` | String | Yes | Base64-encoded payload, max 64 KiB |
| `TopicFullName` | String | No | Custom broadcast topic. A concrete topic: wildcards and `${...}` placeholders are rejected with `InvalidTopicTemplate`. Defaults to the plugin-configured `broadcast_topic` template |

```json
// Request
{ "Action": "PubBroadcast", "ProductKey": "P1", "MessageContent": "SGVsbG8=" }

// Response
{ "Success": true, "RequestId": "550e8400-e29b-41d4-a716-446655440000", "MessageId": "550e8400-e29b-41d4-a716-446655440000" }
```

```bash
curl -u "<api_key>:<api_secret>" \
  -X POST "http://127.0.0.1:18083/api/v5/plugin_api/emqx_bcast/pub" \
  -H "Content-Type: application/json" \
  -d '{"Action":"PubBroadcast","ProductKey":"P1","MessageContent":"SGVsbG8="}'
```

---

## Action: BatchPub

Publishes messages to a specified list of devices, up to 10,000 per call (configurable). Supports `MessageContent` or `MessageId` (mutually exclusive) for specifying the message body.

For sustained throughput, use up to 1,000 devices per request. Larger
batches take more time to index and deliver.

> Messages are delivered directly to the target client processes via internal channels, bypassing ACL checks. Delivery is gated by the device's MQTT subscription: a device that is not subscribed to the delivery topic does not receive the message.

**QoS 1** stores the message before returning `200`. You can immediately
use the returned `MessageId` in another BatchPub request, including one
handled by a different core. You can also look up the message with
`GET /messages/:messageId`. The plugin queues the delivery locally and
commits it asynchronously, so `DeliveryCount` can still be zero.

**QoS 0** sends inline content without storing it. The ID returned for
that content cannot be used to retrieve the payload.

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `Action` | String | Yes | `"BatchPub"` |
| `ProductKey` | String | Yes | Target product identifier |
| `DeviceName` | [String] | Yes | Target device list, max 10,000 (configurable), must not contain duplicates |
| `MessageContent` | String | Conditional | Base64-encoded, max 10 KiB binary (API input limit: 13,656 characters). Mutually exclusive with `MessageId` |
| `MessageId` | String | Conditional | UUID string: hash-derived for newly registered messages and QoS=1 inline content; existing messages retain their stored IDs. Mutually exclusive with `MessageContent` |
| `Qos` | Integer | No | 0 (default, online only) or 1 (online + offline storage). Committed QoS 1 records in `ram_copies` survive a single core failure in a multi-core cluster. A full cluster restart clears them. |
| `MessageExpiryInterval` | Integer | No | Lifetime of this batch in seconds, from 1 through the configured `msg_ttl` (default 1,296,000 seconds). Defaults to `msg_ttl`. QoS 0 validates the value and ignores it. |
| `TopicShortName` | String | No | Custom topic suffix |
| `TopicTemplateName` | String | No | Custom topic template. Higher priority than `TopicShortName` |

**QoS Behavior**:

| QoS | Online Devices | Offline Devices | Storage | ACK Tracking |
|-----|---------------|-----------------|---------|-------------|
| 0 | Deliver | Skip | None | None |
| 1 | Deliver + wait PUBACK | Replay if subscribed before expiry | `MessageExpiryInterval` or `msg_ttl` plus 60 seconds for pending pulls | Deleted atomically with its ACK rows when a flush confirms every target device ACKed |

When a QoS 1 request includes `MessageExpiryInterval`, the response echoes it
and returns `ExpiresAt` in Unix seconds. All targets share the same deadline,
calculated after quota admission, before the message transaction.
Omitting the field or using QoS 0 keeps the standard three-field response.

A matching subscription must be active strictly before the batch deadline.
Subscribing at the deadline is too late, even if the device connected earlier.
The plugin records each filter separately. A restored subscription becomes
active when the session resumes. For subscriptions already active when the
plugin starts, it uses the time it first observes the subscription.

For a resumed session or a connection with a nonzero session expiry,
QoS 1 pulls wait for the first PINGREQ the plugin observes on that connection.
If the connection stays open across a plugin restart, the plugin must see
another PINGREQ after startup. Neither the batch deadline nor the 60-second
grace period changes. See the
[session requirements](USAGE.md#session-requirements).

Eligible devices can finish pulling a batch for up to 60 seconds after its
deadline. This grace period also applies to the default `msg_ttl`.
Cleanup reclaims batches and shared payloads whose expiry is more than
60 seconds in the past. Pending quota can stay in use until that sweep.

Reusing a `MessageId` leaves earlier batches' deadlines unchanged. The plugin
retains the shared payload until the latest expiry, so its expiry in
`GET /messages/:messageId` can be later than the batch's `ExpiresAt`.
The interval only controls eligibility for delivery in the plugin. It does
not set the MQTT 5 Message Expiry Interval property.

```json
// Request (inline MessageContent)
{
  "Action": "BatchPub", "ProductKey": "P1",
  "DeviceName": ["D1", "D2", "D3"],
  "MessageContent": "SGVsbG8=", "Qos": 1
}

// Response to the first request
{
  "Success": true, "RequestId": "22b1e7e3-ff66-4e52-9ed2-6e828f5e04ca",
  "MessageId": "185f8db3-2271-fe25-f561-a6fc938b2e26"
}

// Request (MessageId reuse with a one-minute lifetime)
{
  "Action": "BatchPub", "ProductKey": "P1",
  "DeviceName": ["D4", "D5", "D6"],
  "MessageId": "185f8db3-2271-fe25-f561-a6fc938b2e26", "Qos": 1,
  "MessageExpiryInterval": 60
}

// Response to the second request
{
  "Success": true, "RequestId": "da6897e1-d025-414c-8db5-a2f3a96ce4a0",
  "MessageId": "185f8db3-2271-fe25-f561-a6fc938b2e26",
  "MessageExpiryInterval": 60, "ExpiresAt": 1797086460
}
```

If the message transaction fails, the API returns `500 InternalError`
and queues no delivery. If the queue fills while that transaction runs,
the API returns `429 Busy`. The message remains available until cleanup
or explicit deletion, and the batch has no delivery.

QoS=1 BatchPub checks the global pending count before charging the batch.
If the count is below `max_pending_deliveries`, one batch can cross the limit.
At or above the limit, the API returns `429 QuotaExceeded`.

The API also rejects the entire batch if any target is marked full. The
`Devices` array lists those targets. A device becomes full when its queued
and in-flight deliveries reach `max_pending_deliveries_per_device`. An ACK,
expiry or deletion can bring the count below the limit and reopen the device.
Concurrent requests can exceed this limit while the index or a remote update
is pending.

Plugin-generated 429 responses use the same error shape.

```json
// Global pending-delivery quota
{ "Success": false, "RequestId": "550e8400-e29b-41d4-a716-446655440000", "Code": "QuotaExceeded", "ErrorMessage": "Pending delivery quota exceeded" }

// Per-device pending-delivery quota
{ "Success": false, "RequestId": "550e8400-e29b-41d4-a716-446655440000", "Code": "QuotaExceeded", "ErrorMessage": "Device pending delivery quota exceeded", "Devices": ["D1"] }

// Intake queue full
{ "Success": false, "RequestId": "550e8400-e29b-41d4-a716-446655440000", "Code": "Busy", "ErrorMessage": "Intake queue full, retry later" }
```

```bash
# QoS=0 inline content
curl -u "<api_key>:<api_secret>" -X POST "http://127.0.0.1:18083/api/v5/plugin_api/emqx_bcast/pub" \
  -H "Content-Type: application/json" \
  -d '{"Action":"BatchPub","ProductKey":"P1","DeviceName":["D1","D2"],"MessageContent":"SGVsbG8=","Qos":0}'

# QoS=1 with MessageId reuse
curl -u "<api_key>:<api_secret>" -X POST "http://127.0.0.1:18083/api/v5/plugin_api/emqx_bcast/pub" \
  -H "Content-Type: application/json" \
  -d '{"Action":"BatchPub","ProductKey":"P1","DeviceName":["D3"],"MessageId":"550e8400-e29b-41d4-a716-446655440000","Qos":1}'
```

**Topic Priority** (BatchPub only):

1. `TopicTemplateName` (API parameter) -- used directly, placeholders `${productKey}` and `${deviceName}` are expanded
2. `TopicShortName` (API parameter) -- appended to `/${productKey}/${deviceName}/user/${TopicShortName}`
3. Plugin config `batch_topic` template (default)

---

## Action: RegisterMessage

Pre-registers a message or refreshes an existing message's TTL. `MessageContent` and `MessageId` are mutually exclusive.

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `Action` | String | Yes | `"RegisterMessage"` |
| `MessageContent` | String | Conditional | Base64-encoded, max 10 KiB binary. Creates a new message. Mutually exclusive with `MessageId` |
| `MessageId` | String | Conditional | UUID string. Refreshes an existing message's TTL. Mutually exclusive with `MessageContent` |

**SHA-256 Deduplication**: Identical `MessageContent` → same `MessageId`. Repeated calls refresh the TTL rather than creating duplicates.

| Input | Behavior | Response MessageId |
|-------|----------|--------------------|
| `MessageContent` (first) | Create message, TTL = now + `msg_ttl` (default 15d) | UUID derived from the content hash |
| `MessageContent` (duplicate) | Content dedup, refresh TTL | Existing stored UUID |
| `MessageId` | Refresh TTL | Same UUID |

```json
// Create new message
{ "Action": "RegisterMessage", "MessageContent": "SGVsbG8=" }

// Refresh existing message TTL
{ "Action": "RegisterMessage", "MessageId": "550e8400-e29b-41d4-a716-446655440000" }

// Response
{ "Success": true, "RequestId": "550e8400-e29b-41d4-a716-446655440000", "MessageId": "550e8400-e29b-41d4-a716-446655440000" }
```

```bash
# Create
curl -u "<api_key>:<api_secret>" -X POST "http://127.0.0.1:18083/api/v5/plugin_api/emqx_bcast/pub" \
  -H "Content-Type: application/json" \
  -d '{"Action":"RegisterMessage","MessageContent":"SGVsbG8="}'

# Refresh TTL
curl -u "<api_key>:<api_secret>" -X POST "http://127.0.0.1:18083/api/v5/plugin_api/emqx_bcast/pub" \
  -H "Content-Type: application/json" \
  -d '{"Action":"RegisterMessage","MessageId":"550e8400-e29b-41d4-a716-446655440000"}'
```

**Response body** (both create and refresh, HTTP 200):

```json
{ "Success": true, "RequestId": "550e8400-e29b-41d4-a716-446655440000", "MessageId": "550e8400-e29b-41d4-a716-446655440000" }
```

On error (HTTP 400), the body matches the general error shape:

```json
{ "Success": false, "RequestId": "550e8400-e29b-41d4-a716-446655440000", "Code": "InvalidBase64", "ErrorMessage": "Invalid Base64 encoding" }
```

---

## Management API

Endpoints for inspecting and deleting registered messages and deliveries.
These are separate from the `POST /pub` data plane and use the same
authentication. A registered message's payload is immutable: messages can
only be created (via RegisterMessage or BatchPub), have their TTL refreshed,
or be deleted; the payload itself is never updated.
No endpoint returns payload content.

### List Messages

```
GET /api/v5/plugin_api/emqx_bcast/messages?limit=100
GET /api/v5/plugin_api/emqx_bcast/messages?limit=100&cursor=<cursor>
```

`limit` defaults to 100 and must be between 1 and 1000 (a value outside
that range returns 400 `InvalidParams`). Messages are returned newest
first. When more pages remain, the response includes a `Cursor` field;
pass it back as the `cursor` query parameter to fetch the next page. The
last page carries no `Cursor`. An absent or empty cursor starts from the
first page; a malformed non-empty cursor is a client error and returns
400 `InvalidParams` rather than silently restarting from the first page.

```json
{
  "Success": true,
  "RequestId": "...",
  "Cursor": "1753200000_1a2b3c4d",
  "Messages": [
    { "MessageId": "...", "CreatedAt": 1753200000, "ExpiresAt": 1754496000, "PayloadSize": 128 }
  ]
}
```

### Get Message

```
GET /api/v5/plugin_api/emqx_bcast/messages/:messageId
```

Returns the list fields plus `DeliveryCount`, the number of delivery records
that still reference the message. This includes batches past the subscription
deadline during the 60-second grace period and until cleanup removes them.
An unknown message returns 404 `MessageNotFound`.

### Delete Message

```
DELETE /api/v5/plugin_api/emqx_bcast/messages/:messageId
```

Deletes the message record and cascade-deletes all deliveries referencing
it together with their replay index entries. 404 `MessageNotFound` if
unknown.

If deletion overtakes an inline QoS 1 request during quota admission,
the publish returns `400 MessageNotFound` and releases its quota. A new
request after deletion can publish the same content again.

The delete advances the delete generation on every running core before it
removes any row, so a delivery admitted concurrently with the delete cannot
rebuild the message afterwards. That makes the request all-or-nothing across
the cluster: if any running core cannot serve the generation advance — it is
still on a build that predates it, or its plugin is uninstalled, or the call
fails — the request answers 500 `InternalError` and **no** row is removed.
Retry it once every core runs this plugin version. A delete that does succeed
can still be observed by a device whose delivery was already in flight when it
ran: the guarantee is that the message is not re-created afterwards, not that
no copy reaches a client after the call returns.

### Get Delivery

```
GET /api/v5/plugin_api/emqx_bcast/deliveries/:deliveryId
```

```json
{
  "Success": true,
  "RequestId": "...",
  "DeliveryId": "...",
  "MessageId": "...",
  "ProductKey": "...",
  "DeviceNames": ["device-1", "device-2"],
  "TargetCount": 2,
  "PendingCount": 1,
  "CreatedAt": 1753200000,
  "ExpiresAt": 1754496000
}
```

GET returns 404 `DeliveryNotFound` immediately if `mnesia:dirty_read`
finds no delivery row. During index recovery, a local miss triggers a
transactional read to verify that the delivery is gone.

`PendingCount` counts target devices without durable ACK evidence. It can
lag until the ACK batch commits. If ACK evidence is unreadable, the count
falls back to a positive legacy counter or the full target count.

Once all targets are confirmed, ACK processing deletes the delivery and
its ACK rows in one transaction. Management deletion and TTL cleanup can
also remove deliveries with unconfirmed targets.

For deliveries from older plugin versions, recovery unions the legacy ACK
subsets. A numeric `bcast_msg_part_accounted` row contributes its canonical
partition only when its count equals that partition's unique device count. A
counter, a missing queue entry, or an inconsistent part account never proves an
ACK for an unnamed device. `MessageId` is `null` if the associated message
has already been deleted or reclaimed after expiry.

### Query Deliveries by Device

```
GET /api/v5/plugin_api/emqx_bcast/deliveries?product_key=PK&device_name=DN
```

Returns all pending deliveries targeting the given device as a
`Deliveries` array with the same fields as above. Both query parameters
are required; missing either returns 400 `InvalidParams`.

### Delete Delivery

```
DELETE /api/v5/plugin_api/emqx_bcast/deliveries/:deliveryId
```

Removes the delivery record and its replay index entries. Delivery tasks
already queued in the async pool are not recalled; acknowledgements
arriving afterwards are ignored as duplicates. 404 `DeliveryNotFound` if
unknown.

---

## Error Codes

| Code | HTTP | Description |
|------|------|-------------|
| `InvalidProductKey` | 400 | ProductKey is missing or contains invalid characters (`/`, `+`, `#`, `$`) |
| `InvalidDeviceName` | 400 | DeviceName list is missing, empty, not a list of strings, or contains invalid entries |
| `DeviceCountExceeded` | 400 | DeviceName exceeds the configurable limit (default 10,000) |
| `DuplicateDeviceName` | 400 | DeviceName list contains duplicates |
| `MessageTooLarge` | 400 | MessageContent exceeds size limit |
| `InvalidBase64` | 400 | MessageContent Base64 decoding failed |
| `InvalidTopicTemplate` | 400 | TopicShortName, TopicTemplateName or a PubBroadcast TopicFullName is malformed (wildcards, separators or unknown placeholders) |
| `MessageNotFound` | 400/404 | A refresh or reuse references a missing message, or deletion overtook an inline QoS 1 publish (400). Management lookups return 404 for a missing message. |
| `MessageIdContentConflict` | 400 | Both MessageContent and MessageId provided, or neither |
| `InvalidQos` | 400 | Qos value is not 0 or 1 |
| `InvalidMessageExpiryInterval` | 400 | BatchPub requires a JSON integer from 1 through `msg_ttl` in seconds. Values such as `0`, `60.0`, `"60"` and `null` are invalid. |
| `MissingAction` | 400 | Request body does not contain an Action field |
| `UnknownAction` | 400 | Action value is not recognized |
| `MessageContentRequired` | 400 | `PubBroadcast` was sent without a `MessageContent` (a broadcast has no `MessageId` to fall back on) |
| `InvalidMessageId` | 400 | `MessageId` is not a UUID string; it cannot name a stored message, so it is rejected as input rather than reported as not found |
| `InvalidParams` | 400 | Invalid query parameters on management endpoints: missing `product_key`/`device_name`, `limit` outside 1..1000, or a malformed `cursor` |
| `DeliveryNotFound` | 404 | DeliveryId does not exist (management endpoints) |
| `QuotaExceeded` | 429 | Pending delivery quota exceeded. For per-device over-limit the body includes a `Devices` array listing the devices over their cap. A node-throttled warning records the request ID, ProductKey, device count, quota scope, and number suppressed since the previous warning |
| `Busy` | 429 | BatchPub QoS=1 intake queue is full; retry later. A node-throttled warning records the request ID, ProductKey, device count, admission depth, and number suppressed since the previous warning |
| `PendingDeliveries` | 409 | Metrics reset refused because at least one node still has queued or in-flight deliveries; the body lists the `BlockedNodes` |
| `PartialReset` | 500 | Metrics reset failed on at least one node during the reset phase; the body lists the already zeroed `ResetNodes` and the `FailedNodes` with reasons |
| `InternalError` | 500 | Internal server error |

---

## Prometheus Metrics

Plugin metrics are exposed at a dedicated endpoint:

```
GET /api/v5/plugin_api/emqx_bcast/metrics
Content-Type: text/plain; version=0.0.4
```

This endpoint is separate from the built-in EMQX Prometheus endpoints.

The endpoint carries **bcast plugin business metrics only**. System-level
values (node CPU, memory, connections, broker `messages.delivered`) are
not duplicated here: they are available from EMQX's own Prometheus
endpoint.

### QoS=1 delivery ledger (counters)

Each target of a BatchPub request represents one **logical delivery**.
One delivery can produce several sends and confirmations during recovery.
All counters are node-local, updated by
asynchronous workers, and lag the API response; scrape **every node** and
sum the values for cluster totals. Each node only ever serves its own
registry — it never fetches another node's numbers — but the counters come
in **three scopes** that are counted on *different* nodes:

- **Intake scope** — counted on the node that accepted and committed the API
  request (the core that ran the intake queue and the promoter):
  `in`, `enqueued`, `intake_rejected`, `promote_error`, `wanted`,
  `intake_depth`. A **replicant forwards BatchPub to a core** for admission,
  so it reports **0** for every counter in this scope — in particular
  `wanted` on a replicant is always 0. `wanted` counts **every device of
  each batch that node committed**, not only the devices attached to it: it
  is that node's commit (intake) share, not its delivery share.
- **Device scope** — counted on the node whose pull shard served the client:
  `delivered`, `redelivered`, `acked`, `auto_acked`. In a core/replicant
  deployment these live on the replicants holding the connections.
- **Index scope (cores)** — counted on the core that owns the device's index
  shard, or that runs the delete/cleanup for it: `queued`, `inflight`,
  `ttl_expired`, `canceled`. Index owner shards are distributed over the
  **core** nodes (`shard_owner/1` round-robins `core_nodes()`), so a
  replicant reports 0 for the shard gauges even while it serves devices.

Compare **`sum()` over all nodes** for each metric. If API traffic is pinned
to one node and clients connect elsewhere, that node's `wanted` can exceed
its own `delivered` and `acked` even when the cluster has drained.

| Metric | Scope | Description |
|--------|-------|-------------|
| `bcast_batch_pub_qos1_wanted` | intake | Logical deliveries durably committed to mria (promotion). Ledger base; incremented once per committed device of every batch this node accepted, NOT at API acceptance |
| `bcast_batch_pub_qos1_delivered` | device | Actual PUBLISH sends by this node (includes redeliveries and the QoS0-subscription auto path) |
| `bcast_batch_pub_qos1_redelivered` | device | Sends on the second or later claim attempt. A release that reaches the index before the next claim rolls back an unsent attempt. |
| `bcast_batch_pub_qos1_acked` | device | Matched PUBACKs counted when the core confirms it applied the ACK to the device index. Persistence follows asynchronously. |
| `bcast_batch_pub_qos1_auto_acked` | device | One automatic confirmation per PUBLISH sent to a QoS 0 subscription, including replays |
| `bcast_batch_pub_qos1_ttl_expired` | index | Logical deliveries abandoned because the delivery TTL expired before confirmation; counted on the core that reclaims them |
| `bcast_batch_pub_qos1_canceled` | index | Logical deliveries removed by management delete or reset before confirmation; counted on the core that runs the removal |

**When the counters balance**

For deliveries observed from promotion onward, the cluster totals converge
to this identity if each logical delivery reaches a terminal state once
and no node restarts or resets its counters during the observation period.

`wanted = acked + auto_acked + ttl_expired + canceled + queued + inflight`

Duplicate PUBACKs for the same pending send count once. If a shard loses
an applied ACK before it commits, recovery can requeue that device.
A new matched PUBACK then increments `acked` again while `wanted` stays
unchanged. Each replay to a QoS 0 subscription increments `auto_acked`
instead. Add `acked` and `auto_acked` for the combined confirmation count.
Recovery skips devices with durable ACKs.

For example, a batch of two devices can finish with `wanted = 2`, `acked = 3`
and no backlog after one such replay. The extra count persists until reset.
Use **`queued + inflight`** for the live backlog. Each node resets its own
counters on restart. Estimate first sends as `delivered - redelivered`.
If a new connection claims a delivery before the previous worker reports
a failed send, the index cannot tell whether the first send reached the
client. The new send counts as a redelivery even if the old worker never
sent the packet. The late report leaves the new claim intact.

### Admission counters (request level)

| Metric | Description |
|--------|-------------|
| `bcast_batch_pub_qos1_in` | BatchPub QoS=1 API requests accepted by this node |
| `bcast_batch_pub_qos1_enqueued` | QoS=1 requests accepted into this node's intake queue |
| `bcast_batch_pub_qos1_intake_rejected` | QoS=1 requests rejected because this node's intake queue is full |
| `bcast_batch_pub_qos1_promote_error` | QoS=1 promotion batch failures on this node (retries exhausted) |
| `bcast_batch_pub_qos1_deferred` | QoS=1 batches handed back to the intake queue for a later retry after the in-worker budget ran out - index append, promotion or batch processing kept failing (retried until they succeed, never dropped) |

All five are **intake scope**: a replicant forwards BatchPub to a core for
admission and reports 0 for them. A non-zero `append_deferred` means an index
shard is unreachable or slow, not that data was lost; those deliveries are
counted in `bcast_batch_pub_qos1_wanted` only when the append finally succeeds.

Within a node's lifetime `in = enqueued + intake_rejected + quota
rejections`; quota (429 QuotaExceeded) rejections are not exported
separately — they are the derivable residual.

### QoS=0 / broadcast / register counters

| Metric | Description |
|--------|-------------|
| `bcast_batch_pub_qos0_in` | BatchPub QoS=0 API requests |
| `bcast_batch_pub_qos0_targeted` | QoS=0 devices targeted |
| `bcast_qos0_delivery_count` | QoS=0 one-shot deliveries to online clients |
| `bcast_broadcast_pub_in` | PubBroadcast API requests |
| `bcast_broadcast_pub_error` | PubBroadcast errors |
| `bcast_register_message_in` | RegisterMessage API requests |
| `bcast_register_message_refresh` | RegisterMessage TTL refresh |
| `bcast_register_message_error` | RegisterMessage errors |

### Gauges

Sampled at scrape time from live state; sum over nodes for cluster totals
(index shards run on core nodes, so replicants report 0 for the shard
gauges).

| Metric | Scope | Description |
|--------|-------|-------------|
| `bcast_intake_depth` | intake | QoS=1 intake ready-queue depth on this node (requests awaiting promotion; admission also counts the deferred entries below, so the two together are bounded by the intake queue depth) |
| `bcast_intake_deferred_depth` | intake | QoS=1 committed batches on this node waiting out an index-append retry backoff (not yet takeable by the promoter) |
| `bcast_batch_pub_qos1_queued` | index | Committed logical deliveries queued on this node's shards but not yet claimed |
| `bcast_batch_pub_qos1_inflight` | index | Claimed logical deliveries on this node's shards not yet terminal (awaiting ack/release/expiry) |

### Metrics reset

`POST /api/v5/plugin_api/emqx_bcast/metrics/reset`

Resets the metric registry to zero on **every** running node (a partial
reset would permanently break cross-node sums). The whole cluster is checked
first and only reset when every node is idle; refuses with
`409 PendingDeliveries` while any node still holds queued or in-flight
deliveries. A node that becomes busy in the small check-to-reset window still
refuses; because the reset phase is inspected per node, that case is reported
as `500 PartialReset` listing the nodes that were already zeroed
(`ResetNodes`) and the ones that refused (`FailedNodes`) — it is never
reported as a success. Resetting counters leaves delivery state unchanged.
Use this endpoint during maintenance windows or tests.

### Prometheus Configuration

```yaml
scrape_configs:
  - job_name: emqx_bcast
    metrics_path: /api/v5/plugin_api/emqx_bcast/metrics
    static_configs:
      - targets:
          - 'emqx-core-1:18083'
          - 'emqx-core-2:18083'
          - 'emqx-replicant-1:18083'
          - 'emqx-replicant-2:18083'
    basic_auth:
      username: <api_key>
      password: <api_secret>
```
