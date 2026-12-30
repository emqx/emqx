# EMQX Bcast Plugin -- Usage Guide

## Prerequisites

- EMQX 6.1.x Enterprise with a valid license
- API key with administrator role (for plugin API access)
- MQTT clients with usernames following the `ProductKey-DeviceName` convention

## Setup

### 1. EMQX Namespace Configuration

Configure `client_attrs_init` to derive the namespace from the MQTT client's username:

```hocon
mqtt.client_attrs_init = [
  { expression = "nth(1, tokens(username, '-'))", set_as_attr = tns }
]
```

With this configuration, a client connecting with `username = "P1-device001"` has:
- `namespace` (via `client_attrs.tns`) = `"P1"`
- `DeviceName` = the client's `clientId`

### 2. Install Plugin

```bash
emqx ctl plugins install emqx_bcast-<vsn>.tar.gz
emqx ctl plugins start emqx_bcast
```

### 3. Create API Key

**Option A -- Bootstrap file** (recommended for Docker):

```bash
# bootstrap-api-key.txt format: key:secret:role
echo "my_api_key:my_api_secret_min_32_chars:administrator" > bootstrap-api-key.txt

# Docker compose:
#   EMQX_API_KEY__BOOTSTRAP_FILE: /etc/emqx/bootstrap-api-key.txt
#   volumes:
#     - ./bootstrap-api-key.txt:/etc/emqx/bootstrap-api-key.txt:ro
```

**Option B -- Dashboard**:

Management → API Keys → Create

---

## Workflow Examples

### Scenario 1: Pre-register Message + Batch Delivery

This pattern optimizes bandwidth at scale -- register the payload once, then reference it across many BatchPub calls.

```bash
API_KEY="my_api_key:my_api_secret_min_32_chars"
HOST="http://127.0.0.1:18083"

# Step 1: Pre-register the message body
MSG_ID=$(curl -su "$API_KEY" \
  -X POST "$HOST/api/v5/plugin_api/emqx_bcast/pub" \
  -H "Content-Type: application/json" \
  -d '{"Action":"RegisterMessage","MessageContent":"SGVsbG8gV29ybGQ="}' \
  | python3 -c "import sys,json; print(json.load(sys.stdin)['MessageId'])")

# Step 2: BatchPub to 1000 devices (reuse MessageId, no payload transfer)
curl -su "$API_KEY" \
  -X POST "$HOST/api/v5/plugin_api/emqx_bcast/pub" \
  -H "Content-Type: application/json" \
  -d "{\"Action\":\"BatchPub\",\"ProductKey\":\"P1\",\"DeviceName\":[\"D1\",\"D2\",\"D3\"],\"MessageId\":\"$MSG_ID\",\"Qos\":1}"
```

For large-scale scenarios (500,000+ devices), pre-register once and send ~50 BatchPub calls of 10,000 devices each, all sharing the same `MessageId`.

### Scenario 2: Broadcast to All Online Devices

```bash
curl -su "$API_KEY" \
  -X POST "$HOST/api/v5/plugin_api/emqx_bcast/pub" \
  -H "Content-Type: application/json" \
  -d '{"Action":"PubBroadcast","ProductKey":"P1","MessageContent":"SGVsbG8gV29ybGQ="}'
```

The message reaches all online devices of product `P1`. Offline devices do not receive the broadcast.

### Scenario 3: QoS=1 with Offline Replay

For QoS 1, `msg_ttl` (default 15 days) sets the default subscription deadline.
Cleanup retains expired batches for at least 60 more seconds to let eligible pulls finish.
Messages survive a single core failure because mria replicates the `ram_copies` tables
across the cores. A **full cluster restart** does not preserve them — storage is
in memory by design, so replay from the producer rather than relying on the
cluster to come back with its backlog. Changing `msg_ttl` only affects messages
stored after the change; it is not applied retroactively to rows already in the
tables.

Set `MessageExpiryInterval` to the number of seconds after quota admission that
devices have to subscribe. The plugin replays eligible batches in FIFO order.
For example, if a batch expires at 12:05:00, a device that subscribed at
12:04:59 can still pull it through 12:06:00. A device that first subscribes
at 12:05:00 cannot. Cleanup at 12:05:01 only removes batches that expired
before 12:04:01. Pending quota remains in use until acknowledgement or cleanup.

A confirmed subscription starts a pull for a clean session. Each device
has one pull at a time, even when one SUBSCRIBE contains several filters. If a
subscription changes during a pull, the plugin records it and waits for the
next ping, subscription or acknowledgement to pull again. New batches can
still wake the device. When several timely subscriptions match, the plugin
uses the highest matching QoS, capped at the batch QoS. Once the plugin
commits a send, resubscribing cannot change that send's QoS or MQTT 5
subscription identifier. The plugin is the publisher, so MQTT 5 No Local
subscriptions can receive these messages.

If an eligible pull misses the 60-second grace period, the plugin skips
the batch and logs `bcast_expired_pull_timeout` at error level. The plugin
limits repeated errors per node.

```bash
# Device list includes both online and offline devices
curl -su "$API_KEY" \
  -X POST "$HOST/api/v5/plugin_api/emqx_bcast/pub" \
  -H "Content-Type: application/json" \
  -d '{"Action":"BatchPub","ProductKey":"P1","DeviceName":["online_device","offline_device"],"MessageContent":"SGVsbG8=","Qos":1,"MessageExpiryInterval":60}'
```

- `online_device` -- the core broadcasts a trigger, the node serving the device pulls the delivery and waits for PUBACK
- `offline_device` can receive this batch if it reconnects and subscribes before the 60 seconds expire.

After a QoS 1 `200` response, you can immediately send another BatchPub
with the returned `MessageId` in place of `MessageContent`. You can skip
RegisterMessage when the first batch supplies the payload.

The delivery is queued locally. A crash of that core before the promoter
commits the delivery can lose the batch even though the message is stored.
Clients should tolerate duplicate delivery during reconnection or session
takeover. Once all devices acknowledge, the plugin deletes the delivery
record and keeps the shared message until expiry cleanup or explicit deletion.

#### Session requirements

For a resumed session or a connection with a nonzero session expiry, the
plugin waits for the first MQTT PINGREQ before it pulls QoS 1 batches.
This includes MQTT 3.1.1 clients with `Clean Session=false` under the
default broker settings. If the plugin restarts while the connection stays
open, send another PINGREQ after startup to resume delivery.

The plugin compares the time the subscription took effect with `ExpiresAt`.
For a restored subscription it uses the time the session resumed. If the
subscription was already active when the plugin started, it uses the time
it first observed that subscription after startup. This must be before
`ExpiresAt`. The 60-second grace period gives eligible clients time to
finish pulling. Sending a PINGREQ does not extend either deadline.

**Known limitation with Durable Sessions.** Use in-memory sessions for
BatchPub QoS 1. With `durable_sessions.enable = true`, a client using the
Durable Sessions engine can receive the first message but stall on the
next one. Its PUBACK hook does not carry the original delivery ID, so
the plugin cannot match the acknowledgement. PINGREQ does not acknowledge
messages. In-memory sessions can resume with Durable Sessions disabled.

### Scenario 4: QoS=0 Fire-and-Forget

```bash
curl -su "$API_KEY" \
  -X POST "$HOST/api/v5/plugin_api/emqx_bcast/pub" \
  -H "Content-Type: application/json" \
  -d '{"Action":"BatchPub","ProductKey":"P1","DeviceName":["D1","D2"],"MessageContent":"SGVsbG8=","Qos":0}'
```

Only currently online devices receive the message. No storage, no ACK tracking.

---

## Monitoring

### Real-time Metrics

```bash
curl -su "$API_KEY" "$HOST/api/v5/plugin_api/emqx_bcast/metrics"
```

### Prometheus + Grafana

1. Configure Prometheus to scrape `http://<emqx>:18083/api/v5/plugin_api/emqx_bcast/metrics`
2. Import the Grafana dashboard

Key metrics to watch (sum over all nodes; `wanted` is anchored at the
durable commit point, `ttl_expired`/`canceled` close the ledger):
- **Backlog (live)**: `sum(bcast_batch_pub_qos1_queued) + sum(bcast_batch_pub_qos1_inflight)`
- **Delivery rate**: `sum(rate(delivered[5m]))`; **confirmation rate**:
  `sum(rate(acked[5m])) + sum(rate(auto_acked[5m]))`
- **Redelivery rate (health)**: `sum(rate(redelivered[5m])) / clamp_min(sum(rate(delivered[5m])), 1e-9)`
- **Replays**: Each send to a QoS 0 subscription produces an automatic
  confirmation. After a replay, total confirmations can exceed `wanted`.
  Do not subtract confirmations from `wanted` to measure backlog.

---

## Configuration Reference

| Parameter | Default | Description |
|-----------|---------|-------------|
| `broadcast_topic` | `/sys/broadcast/${productKey}` | Topic template for PubBroadcast |
| `batch_topic` | `/${productKey}/${deviceName}/user/get` | Default topic template for BatchPub |
| `msg_ttl` | `15d` | Default message lifetime and maximum BatchPub `MessageExpiryInterval` |
| `cleanup_interval` | `60s` | How often to scan for expired records |
| `max_device_count` | `10000` | Max DeviceName list size per BatchPub call |
| `max_message_size_broadcast` | `65536` | Max PubBroadcast payload (bytes, 64 KiB) |
| `max_message_size_batch` | `10240` | Max BatchPub payload binary (bytes, 10 KiB) |
| `max_pending_deliveries` | `10000000` | Global QoS=1 limit including accepted batches awaiting indexing. The batch that crosses the limit can succeed. Further requests return 429 until the count falls below the limit. |
| `max_pending_deliveries_per_device` | `100` | Per-device soft limit (10–200) on queued and in-flight deliveries. A full target causes a 429 for the entire batch. Concurrent requests can exceed the limit before the index and full-device markers catch up. |
| `delivery_pool_size` | `0` | Worker count for each delivery pool (the per-node claim pool and the core-side server pool). 0 means one worker per scheduler. Changing it restarts the pools |

Configuration updates through the plugin config API reject negative values for
the schema-bounded limits above and reject a per-device cap outside `10..200`;
the previous configuration remains active. On plugin startup, legacy stored
values are still accepted and normalized with the documented fallback/clamp so
an upgrade does not fail because of an old configuration.

`msg_ttl` and `cleanup_interval` take the duration forms the rest of EMQX
accepts — `15d`, `60s`, `1h30m`, `500ms`, `0.5s` — and a bare number means
seconds. Both are stored as whole seconds, so a value under a second rounds up
to one. Anything that does not parse falls back to the field default and is
logged at warning level when the config is loaded, rather than taking effect
later at request time.

### Legacy settings (no runtime effect)

These keys are still declared in the config schema and shipped in the defaults
so that existing configuration files keep validating: a config that sets a name
the schema no longer declares fails validation when it is decoded, which leaves
the plugin unable to load after an upgrade. Their values are accepted and
normalized for compatibility, but they have **no runtime effect** and there is no
way to change behaviour through them.

| Parameter | Default | Notes |
|-----------|---------|-------|
| `msg_warn_threshold` | `100000` | Accepted and normalized, but no behaviour consumer. Superseded by the pending-delivery quota metrics |
| `force_upgrade_qos` | `true` | No-op. QoS is taken from the request (`Qos` field) and the subscription |
| `delivery_queue_max` | `10000` | No-op. The intake queue depth is fixed at 20000; use `max_pending_deliveries` for backpressure |

---

## Troubleshooting

**"Plugin API Not Found"**: Ensure the plugin is installed and started. Check `emqx ctl plugins list`.

**"BAD_API_KEY_OR_SECRET"**: Verify the API key exists and has administrator role. For bootstrap files, restart EMQX after creating the file.

**Missing messages after reconnect**

Check that the device subscribed before `ExpiresAt` and that its
`ProductKey` and `DeviceName` match the request. If the request omitted
`MessageExpiryInterval`, the plugin reads `msg_ttl` during request validation.
The interval starts after quota admission.
For a resumed or persistent session, check the first PINGREQ and the
[session requirements](#session-requirements).

**High pending count**

If the live backlog (`sum(queued) + sum(inflight)`) grows steadily, check
whether devices reconnect and subscribe before the batch deadline. Cleanup
counts unconfirmed deliveries in `ttl_expired` when it reclaims them after
the 60-second grace period. If the live gauges stall while `wanted` keeps
growing, check node health and the pull pools and index owners.


## Cluster-wide upgrades and operations

Different versions of the `emqx_bcast` plugin must never run in one cluster.

- To upgrade the plugin, stop and uninstall the old version on every node,
  then install the new version on every node.
- For an EMQX rolling upgrade, a recommended procedure is to stop the plugin on
  every node before the upgrade and enable it again after every node has been
  upgraded. This is operational guidance, not a plugin compatibility
  requirement.

While the plugin is stopped, its API is unavailable. On restart, the plugin
recovers persisted deliveries, acknowledgements and messages. A device can
receive a QoS 1 message again if the plugin stopped before it stored the
device's PUBACK, even during a planned upgrade.
