# Client audit

Requires EMQX 6.3.4 or later.

Record which source IP address and client used which topic. An operator of an open or
multi-tenant broker can use the record to answer an abuse report or a lawful request.
The plugin writes one JSON line for each event. It never writes a message payload.

This is not the EMQX audit log (`log.audit`), which records the operations of administrators.

The records are personal data: IP address, client ID, username and topic. Before you
enable the plugin, set a retention period and decide who can read the records.

## Events

| `event` | When | Fields in addition to the common fields |
|---|---|---|
| `connected` | A client completed CONNECT | `listener`, `protocol`, `proto_ver` |
| `disconnected` | A client disconnected | `reason`, `publishes_over_topic_cap` |
| `subscribed` | A client subscribed. One line for each topic filter | `topic_filter`, `qos` |
| `published` | A client published to a topic that is not in the topic set of its connection. See [Topics](#topics) | `topic` |
| `topic_cap_reached` | The first publish to a new topic when the topic set of a connection is full | `topic`, `max_topics` |

Common fields: `log` (always `client_audit`), `event`, `time` (UTC), `node`, `clientid`,
`username`, `peerhost`, `peerport`.

```json
{"log":"client_audit","event":"published","time":"2026-01-01T12:00:00.123Z","node":"emqx@127.0.0.1","clientid":"c1","username":null,"peerhost":"192.0.2.1","peerport":50000,"topic":"t/1"}
```

- The lines are ASCII. Other characters are escaped as `\uXXXX`.
- A client ID, username or topic that is not valid UTF-8 is written in Base64, in
  `clientid_base64`, `username_base64`, `topic_base64` or `topic_filter_base64`.
- `peerhost` is the effective address of the listener, including an address from PROXY
  protocol. An IPv4-mapped IPv6 address is written as IPv4.

### What is not logged

- Connection attempts that fail, and publishes or subscriptions that authorization denies.
- Clients of gateway protocols.
- Messages that no client sent: rule engine republish, bridges, the REST API and `$SYS`.
- The subscriptions that a persistent session resumes. The `connected` line has the new
  address for the same client ID.
- A `disconnected` line for a connection process that is killed.

### Topics

- `topic` includes the mountpoint of the listener. It is the topic before topic rewrite and
  message transformation. `topic_filter` is the filter after topic rewrite. A message can still be
  dropped after it is logged, for example by schema validation.
- A delayed publish is logged once, when the client sends it, without the `$delayed` prefix.
- A will message is logged as a publish. The line can come after the `disconnected` line.
- For a durable session, each will message is logged, also when the connection published to the
  topic before. `peerhost` and `peerport` are `null`, because the address is not known at that
  point. `clientid` and `username` are those of the CONNECT packet, so `clientid` is empty when the
  broker assigned the ID.
- A connection has a set of at most `max_topics_per_connection` topics that are already logged. When
  the set is full, publishes to other topics are only counted. When a full set is at least
  `topic_set_reset_minutes` old, counted from its first topic, the next topic that is not in it
  starts a new set, and all topics are logged again. A set that is not full is never reset, so a
  client with few topics logs each topic once.
- Each QUIC data stream has its own topic set and cap. `publishes_over_topic_cap` covers only the
  control stream.
- After a restart of the plugin, the topics of connected clients are logged again.
- The plugin tracks topics by a 32-bit hash to limit memory use. If two topics have the same
  hash, the second one is treated as a repeat.

## Configuration

```hocon
events { connected = true, disconnected = true, subscribed = true, published = true }
max_topics_per_connection = 1024
topic_set_reset_minutes = 10
output = "file"
file { path = "${EMQX_LOG_DIR}/client_audit.log", max_size_mb = 100, max_files = 10 }
max_queue_bytes = 16777216
```

`output = "file"` is the default. The plugin writes to `file.path`. The older files are `path.1`,
`path.2` and so on, up to `max_files` files in total. An external tool can also move the file. A
file is larger than `max_size_mb` only when it holds one line that is larger. When the file cannot
be opened, written or rotated, the plugin drops and counts the lines, and tries again after one
second.

`output = "stdout"` writes to the standard output of the node, next to the console log, and does not
use the `file` settings. Use it when a collector reads the container log, for example in Kubernetes.
The collector can select the lines by `"log":"client_audit"`. It works with a container or with
`emqx foreground`. `emqx start` sends the standard output to `erlang.log.*`.

The lines do not go through the EMQX log. The log level and the log handlers do not affect them,
and they do not appear in `emqx.log`.

A config change applies at runtime. Lines queued before an output change go to the
previous output. The plugin refuses a file that it cannot open.

Build with `make plugin-emqx_client_audit`. To pin the plugin, extract the package into the
plugin install directory, set `node.pinned_plugins = ["emqx_client_audit-1.0.0"]`, and
override the defaults in `etc/plugins/emqx_client_audit.hocon`.

## Overload

Clients never wait for the output. The lines wait in a queue of at most `max_queue_bytes`. When the
output is too slow and the queue is full, the plugin drops new lines and counts them. If the line
for a new topic is dropped, the next publish to that topic is logged instead. One client that
subscribes at a high rate can fill the queue and cause drops for other clients.

```sh
emqx ctl client_audit status
```

The command shows the counters of one node since plugin start. `active output` differs from
`configured output` while the writer still waits for the old output after a config change. `dropped`
is the number of lines lost to a full queue or an output error. A `published` line that is lost to an
output error is not written again while its topic stays in the topic set of the connection. `failed` is
the number of lines that the plugin could not encode, and must stay 0.

## Cost

Most publishes go to a topic that the connection already used. For them, the plugin only looks up
the topic in the set of the connection.

| Build and plugin state | QoS 1 publish to a topic already seen (reductions/msg, lower is better) | QoS 1 publish to a new topic (reductions/msg, lower is better) |
|---|---|---|
| EMQX 6.3.4, hooks removed (baseline) | 916 | 907 |
| EMQX 6.3.4, plugin 1.0.0, only `published` enabled | 936 | 1248 |
| EMQX 6.3.4, plugin 1.0.0, all events enabled | 936 | 1243 |

The table shows the work of the connection process: the median of 5 runs, with a spread of at most
12 reductions/msg. It does not include the writer process.

Each distinct topic of a connection uses about 30 bytes, and no copy of the topic. The worst case is
connections × `max_topics_per_connection` × 30 bytes: about 30 KB for a connection at the default cap.
A disconnected client with a persistent session uses 4 bytes for each topic until its session ends.
