# Offline Messages

This plugin stores messages in an external database and replays them to subscribers.
All backends store matching QoS 1/2 publishes, deliver them in per-topic order, and track
independent progress for each client.

Supported backends:

- [MySQL](MYSQL.md)
- [PostgreSQL](POSTGRESQL.md)
- [Redis](REDIS.md), as a single server, with Sentinel, or as a Redis Cluster

## Configuration

The plugin is configured through the standard EMQX plugin configuration API:

`PUT /api/v5/plugins/<name-vsn>/config`

The defaults are in `priv/config.hocon`. The plugin configuration schema is `priv/config_schema.avsc`.

MySQL, PostgreSQL and Redis can run simultaneously.
The plugin rejects a configuration in which the topic filters of two backends overlap.
Each backend has separate connection pools, writers and metrics.

## Upgrade to 3.0.0

While the plugin is stopped, EMQX can accept publishes to managed topics without storing
them in MySQL or Redis. The plugin cannot replay those messages after the upgrade.

1. Pause publishers on managed topics. Stop the old plugin on every node and keep it stopped
   throughout the EMQX upgrade.
2. If you run EMQX 6.x, upgrade all nodes to EMQX 7.0 or later before installing plugin 3.0.0.
   Do not run both plugin versions in the same cluster.
3. Prepare the backend before enabling it. To keep legacy MySQL data, follow the
   [MySQL conversion steps](MYSQL.md#upgrade-from-plugin-versions-before-300).
   The [Redis backend](REDIS.md#upgrade-from-plugin-versions-before-300) ignores legacy keys.
4. Install plugin 3.0.0, configure the backends again and start the plugin on all nodes.
   Check that each enabled backend is healthy.
5. Reconnect subscribers that were online when the plugin started. Subscribe again to any
   topics whose subscriptions were not migrated. Resume publishing.

## How it works

The following behavior applies to all three backends. A *managed topic* matches one of the
filters in a backend's `topics` setting.

### Clients already connected at startup

Reconnect clients with in-memory sessions if they were online when the plugin started
or when you enabled the first backend. The plugin does not migrate existing subscriptions.
Until these clients reconnect, exact-topic subscriptions receive neither live nor replayed
QoS 1/2 messages from managed topics. Wildcard subscriptions receive live copies, but the
plugin does not store them for restore.

Repeating SUBSCRIBE on the same connection can return a successful SUBACK without
starting delivery. After reconnecting, subscribe again to all managed topics and filters,
even if the session resumed.

### Message processing

1. A client publishes a QoS 1 or QoS 2 message to a managed topic.
2. The plugin stores the message with the next number in the topic's sequence, called its *offset*.
3. The plugin sends the stored message to online subscribers.
4. For each exact-topic subscription, the plugin saves the subscriber's progress as a *checkpoint*.
   Acknowledging a message does not remove it for other subscribers.
5. When the client reconnects, replay starts after the saved offset.
6. A cleanup job deletes old messages according to the [retention policy](#retention).

## Durable sessions

EMQX manages subscriptions, acknowledgements and replay for durable sessions.
The plugin does not store or restore their subscriptions. The subscription limits
and replay settings below apply to in-memory sessions.

For managed QoS 1/2 publishes, the plugin also submits the message to EMQX durable storage
when a durable route matches. It does this after the database commit in synchronous mode
or after the writer accepts the message in asynchronous mode. The two stores commit independently.
If a buffered write fails later, durable subscribers can still receive the message.

Durable sessions use direct delivery for QoS 0 subscriptions. These receive live copies
after the plugin commits the message, without replay.

Before switching a client to a durable session, unsubscribe from managed topics and filters
while the client still uses its in-memory session. Otherwise, the plugin keeps the old
subscriptions indefinitely. An UNSUBSCRIBE in the durable session does not remove them.
They prevent cleanup from deleting empty topics. With `new_subscription_start = latest`,
they can also keep messages until the age or count limit removes them.

## Subscribing

A subscription that overlaps the managed topics must meet these conditions:

- The client uses MQTT and meets the backend's client ID length limit.
- The topic or filter is no longer than `max_topic_length`.
- A subscription to an exact topic, without `+` or `#`, uses QoS 1.

The broker rejects other overlapping subscriptions with reason code `0x87` (not authorized).
This includes exact-topic subscriptions with QoS 0 or QoS 2, and gateway clients.

| | Exact topic, for example `offline/device-1` | Wildcard filter, for example `offline/#` or `#` |
| --- | --- | --- |
| Subscription QoS | 1 | Any |
| Stored and restored on connect | Yes | Yes |
| Replays stored messages | Yes, with independent progress | No |
| Live messages | In offset order | Through normal session delivery and queue limits |

A wildcard filter receives live managed messages after the database write succeeds.
A filter such as `#` also receives unmanaged messages through regular routing.
A client with several matching subscriptions receives one copy per subscription.

Shared subscriptions (`$share/...`) to an exact managed topic are accepted but receive nothing.
Subscriptions created through the REST API or auto-subscribe skip the subscription checks.
Do not use them for managed topics.

The plugin stores subscriptions in the configured backend:

- On connect, the plugin restores exact and wildcard subscriptions, even after a clean start.
  It restores subscription message filters for both live delivery and replay.
- An explicit UNSUBSCRIBE deletes the stored subscription.
- A repeated SUBSCRIBE keeps the stored progress.
- A disconnect keeps the stored subscription, even if the client never reconnects.

For a new exact-topic subscription, `new_subscription_start` determines where replay begins:

- `earliest` (default): the client receives all stored messages that match the subscription.
- `latest`: the client receives only messages published after it subscribed.

### Subscription write failures

For in-memory sessions, SUBACK and UNSUBACK can report success even if the database write fails.
An unsaved exact subscription misses managed QoS 1/2 messages. An unsaved wildcard receives live
messages only until disconnect. A failed deletion can restore the subscription on reconnect.
After the database recovers, repeat SUBSCRIBE or unsubscribe again if the subscription returns.

## Publishing

Publishers can use any QoS. The plugin stores only QoS 1 and QoS 2 messages.
The broker delivers QoS 0 messages as usual.

The `async_batched` setting determines when the publisher receives PUBACK or PUBREC:

| `async_batched` | Acknowledgement | Risk |
| --- | --- | --- |
| `false` (default) | After the database write succeeds or fails | If a write times out but commits, a client retry can store a duplicate. |
| `true` | When the plugin accepts the message into its write buffer | The message is lost if the buffered write later fails. |

If the connection drops after the database commits a write, a retry can store the message twice.
The Redis Cluster driver can retry automatically, even when the publisher sees no error.

If the plugin reports a QoS 1/2 publish failure, it skips live delivery.
MQTT 5 publishers receive an error PUBACK or PUBREC and stay connected.
MQTT 3.x has no publish error reason code, so publishers receive a normal acknowledgement.
The plugin logs and counts the failure.

The HTTP publish API reports a stored message as a success, even when the topic has no subscribers.
The broker's retainer stores retained messages as usual, and the plugin stores them as regular messages.

### Message hook

The plugin handles publishes in a `message.publish` hook with priority -1, after hooks with the default priority 0.
Register message transformations before this hook so the plugin stores the transformed message.
The hook skips messages that an earlier hook rejected.
For a stored message, the broker suppresses routing of the original message and counts the publish once in `messages.publish`.

### Asynchronous writing

With `async_batched = true`, the plugin groups writes into batches to increase throughput.
The `writer.*` settings control batch size and delay.

- Each topic uses one batch writer. Writes on that writer run in sequence.
  Many busy topics on one writer can delay acceptance beyond `writer.call_timeout`, which fails the publish.
  A message whose acceptance timed out can still be stored later.
- When the backend stops or restarts after a configuration change, each writer has up to
  `writer.call_timeout` to flush its buffer. If the database is slow, the writer can time out
  and lose messages that the broker already acknowledged.
- If a writer crashes, the plugin drops its buffered messages and counts them in `write_failed`.
  It does not retry the batch.

## Delivery

Exact-topic subscribers receive matching stored messages at QoS 1 in offset order.
Messages from one publisher at one QoS keep their order. Messages from different publishers
or at different QoS levels can be stored in any order.
QoS 0 messages can arrive before an earlier QoS 1/2 message.

In-memory sessions provide at-least-once delivery. A client can receive messages again after
a reconnect or session takeover because the plugin saves progress periodically.
Live delivery and replay skip messages whose MQTT 5 `Message Expiry Interval` has elapsed.
The reader checks buffered messages when it releases them. Replay also skips messages the plugin cannot decode.

### Live delivery and recovery

After a successful write, the plugin sends the batch to subscribers on all nodes.
Each subscriber connection has a reader for each exact managed subscription.
The reader tracks the last offset it processed.

- When the next message arrives in order, the reader delivers it immediately without a database read.
- When a batch arrives ahead of a missing message, the reader holds it for up to `read.reorder_timeout`.
  If the missing messages do not arrive, the reader reads them from storage.
- The reader limits how far a batch can end ahead of the last delivered offset.
  The window covers two recent batches per running node, with a minimum of `read.reorder_max_distance`
  and a maximum of `read.reorder_max_messages`. When a batch ends beyond this window, the reader
  drops the held batches and reads from storage immediately.
- An idle reader checks storage every `read.idle_poll_interval` for missed live messages.
- The reader retries failed reads with exponential backoff from 1 second up to `read.idle_poll_interval`.

### Flow control

The reader takes new messages only while the connection can accept them.
The broker allows about 100 undelivered or unacknowledged messages per subscription.
When the reader reaches this limit, it drops new live copies and reads them from storage later.
The broker's `force_shutdown` settings limit messages already queued for a stalled connection.

### Checkpoints

For in-memory sessions, each PUBACK advances progress, even when it carries an error reason code.
When the subscription has no buffered messages or outstanding deliveries, progress also advances
past messages the session dropped, including those excluded by no-local or a subscription message filter.
Messages buffered for retry still count as outstanding.

The reader starts a `checkpoint.interval` timer when progress advances.
It saves progress when the timer expires, when the offset advances by `checkpoint.max_pending`
since the last save, or on disconnect.
The reader sends checkpoints asynchronously. It does not retry failed saves.
After a crash or a configuration reload, a client can receive messages again if it acknowledged
them after the last saved checkpoint.

Session hooks wait for the database when saving subscriptions on SUBSCRIBE or deleting them
on UNSUBSCRIBE. They log failed writes without retrying them.

## Retention

One node runs the cleanup job every `retention.interval` (1 minute by default).
The job deletes messages for each topic when any of these conditions applies:

- The message is older than `retention.max_age` (7 days by default).
- The topic exceeds `retention.max_messages` (1,000,000 by default). The job removes the oldest messages first.
- `new_subscription_start = latest` and every subscription to the topic has advanced past the message.

With `earliest`, acknowledged messages stay until the age or count limit removes them so new subscribers can read them.
With `latest`, a topic without subscriptions keeps no messages. Cleanup can delete messages published
while a new subscription is being created, before the new subscriber reads them.
A client that never reconnects can keep unread messages until the age or count limit removes them.
Delete its stored subscriptions to release the messages earlier.

Cleanup covers only the configured namespace. Remove data from unused namespaces manually.
If cleanup deletes an empty topic, the next message on that topic starts at offset 1.

## Delivery settings

Configure these settings separately for each backend. Durations are in milliseconds and sizes are in bytes.

| Setting | Description |
| --- | --- |
| `namespace` | Separates deployments that share a database |
| `topics` | Filters for managed topics. Include the mountpoint in the topic name |
| `max_topic_length` | Maximum length of a managed topic name |
| `new_subscription_start` | Where a new subscription starts: `earliest` or `latest` |
| `async_batched` | Acknowledge publishers before the write. See [Publishing](#publishing) |

### Write batching

These settings apply only when `async_batched = true`.

| Setting | Description |
| --- | --- |
| `writer.pool_size` | Number of batch writers. Each topic always uses the same writer |
| `writer.min_flush_timeout` | Write a batch when no new message arrives for this time |
| `writer.max_flush_timeout` | Maximum time from the first message until the batch is written |
| `writer.flush_max_messages`, `writer.flush_max_bytes` | Write a batch when it reaches this size |
| `writer.call_timeout` | Timeout for accepting a message and for stopping each writer |

### Replay and checkpoints

| Setting | Description |
| --- | --- |
| `read.page_max_messages` | Maximum number of messages read from storage at once |
| `read.idle_poll_interval` | How often an idle subscription checks for missed messages |
| `read.reorder_timeout` | How long to wait for a missing message before reading from storage |
| `read.reorder_max_distance`, `read.reorder_max_messages` | Lower and upper bounds on the reorder window, in messages |
| `checkpoint.interval` | How long progress can stay unsaved, 5 seconds by default |
| `checkpoint.max_pending` | Save progress earlier when the offset advances by this much |
| `retention.max_age` | Delete messages older than this |
| `retention.max_messages` | Keep at most this many messages per topic |
| `retention.interval` | How often the cleanup job runs |

### Configuration changes

Changing one backend's configuration restarts only that backend.
During the restart, QoS 1/2 publishes to its managed topics fail without disconnecting the publisher.
If the backend fails to start, these publishes and the health check keep failing until the next configuration change.
Changing the backend or namespace does not copy existing subscriptions.
Subscribe again to save them under the new configuration.

## Build And Test

Build the plugin from the repository root:

```bash
make
```

Run this plugin's Common Test suite:

```bash
./scripts/ct/run.sh --app plugins/emqx_offline_messages
```

## Database Schema

### MySQL

Use `priv/mysql.sql` or enable `mysql.init_default_schema` to provision the tables at startup.
See [MySQL](MYSQL.md) for requirements and conversion from the legacy tables.

### Redis

Redis needs no schema. The keys are under `omp:*`. See [Redis](REDIS.md).
