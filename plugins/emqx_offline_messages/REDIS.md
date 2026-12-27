# Redis backend

See [How it works](README.md#how-it-works) for subscription, replay, batching and retention behavior
shared by all backends.

## Requirements

- EMQX 7.0 or later on every node.
- Redis 6.2 or later, as a single server, with Sentinel, or as a Redis Cluster.
- Set `maxmemory-policy noeviction` on every Redis data node. The plugin stores messages,
  offsets and subscriptions in separate keys. If Redis evicts the offset counter but keeps
  the message stream, it can reject new writes because the stream IDs repeat.
- The same plugin version, namespace and topic configuration on all nodes serving those topics.
- Topic names of at most 2048 bytes.

## Setup

Redis needs no schema. `init_default_schema` has no effect.

```hocon
redis {
    enable = true
    redis_type = single
    servers = "redis.example.net:6379"
    password = "secret"
    namespace = "production"
    topics = ["redis-offline/#"]
    ssl { enable = true, verify = verify_peer, cacertfile = "/certs/ca.pem" }
}
```

Connection settings are `redis_type`, `servers`, `database`, `username`, `password`, `ssl` and
`query_timeout`.

- `redis_type = single`: `servers` is one `host:port`.
- `redis_type = sentinel`: `servers` lists the Sentinel servers, and `sentinel` names the master.
  `sentinel_username` and `sentinel_password` authenticate to the Sentinel servers.
- `redis_type = cluster`: `servers` lists some of the cluster nodes. `database` is not used.

`query_timeout` defaults to 5000 ms. It sets the TCP connection timeout for a single server
or a primary discovered through Sentinel. Redis Cluster uses its own connection timeout.

The plugin waits `query_timeout` plus 1000 ms for synchronous pool requests and
`query_timeout` plus 5000 ms for asynchronous replay reads. The Redis driver waits up to
5000 ms per command attempt regardless of `query_timeout`. A write can still complete
after the plugin stops waiting.

See [Delivery settings](README.md#delivery-settings) for the shared configuration.

Every worker of the three connection pools (`message_publish_pool_size`, `message_read_pool_size`
and `subscription_meta_pool_size`) and the cleanup job opens its own connection. With Redis
Cluster, each of them opens one connection to every master.

TLS verifies the server certificate by default: `verify = verify_peer`.
The default `server_name_indication = auto` verifies a single server by its host name in `servers`.
Sentinel masters and cluster nodes are reached at the addresses that Redis reports, so `auto`
verifies those addresses. Set `server_name_indication` to the name in their certificates, or
include the addresses in the certificates.
Without `cacertfile`, the plugin trusts the CA certificates of the EMQX setting
`node.trusted_certs`, which are the system CA bundle by default.

## Storage

Each topic belongs to a slab of its namespace. In Redis Cluster a namespace has 64 slabs, so that
its topics spread over the masters, and a topic's slab is chosen by the CRC32 of the namespace, a
zero byte and the topic. A single server or a Sentinel master has one slab per namespace, slab
`0`. All keys of a slab share the hash tag `{<namespace>.<slab>}`, with the namespace encoded in
base62. Because the slabs differ, data copied between a Redis Cluster and a single
server or Sentinel deployment is not found by the plugin. Every operation on a topic runs as one Lua script on one
Redis Cluster slot. Scripts are run by their SHA-1 hash and sent again when a node does not
have them.

| Key | Type | Content |
| --- | --- | --- |
| `omp:{<namespace>.<slab>}:meta` | Hash | `id:<topic>` (topic ID) and `next:<topic>` (next offset) of each topic in the slab |
| `omp:{<namespace>.<slab>}:log:<topic>` | Stream | One entry per message, with the entry ID `<offset>-0` |
| `omp:{<namespace>.<slab>}:subs:<topic>` | Hash | Subscription ID of each client |
| `omp:{<namespace>.<slab>}:opts:<topic>` | Hash | Subscription options of each client |
| `omp:{<namespace>.<slab>}:acks:<topic>` | Sorted set | Acknowledged offset of each subscription |
| `omp:{<namespace>.<client ID>}:client` | Hash | Subscription options of each topic of a client, for restore on connect |

Cleanup walks the `meta` hashes of the slabs of the configured namespace, trims the streams and
deletes topics without messages and subscriptions. A topic that is created again gets a new topic
ID and starts at offset 1. Keys of other namespaces are left alone: each deployment cleans its own
namespace, and nothing cleans a namespace that no deployment is configured with any more. Delete
the keys of such a namespace by hand, for example with `SCAN` and the pattern `omp:{<namespace>.*`.

On a single server or a Sentinel master, one script updates the slab and the client hash of a
subscribe or unsubscribe. In Redis Cluster the client hash is in another slot, so subscribe and
unsubscribe write the slab first and the client hash second. If the second write fails:

- After subscribe, a subscription can be missing from the client hash. Restore misses it and
  the slab entry can prevent topic cleanup. Rebuild the missing entry as described below.
- After unsubscribe, the client hash can still list the topic.
- After a subscribe that changes the options, the client hash can keep the old options.

On reconnect in Redis Cluster, the plugin takes the topics from the client hash and runs one
`HGET` per topic to read the client's options from the slab. It restores the subscription with
the slab options. If the slab has no options for the client, the plugin removes the client hash
entry and skips the topic. A lookup error fails restore without deleting the entry.

### Rebuilding the client hashes

The slabs hold every subscription with its options. To rebuild the client hashes of a namespace
after a data loss or, in Redis Cluster, a failed write, for each slab of the namespace (`0..63` in Redis Cluster,
`0` otherwise):

1. List the topics of the slab: `HSCAN omp:{<namespace>.<slab>}:meta 0 MATCH id:*`, until the
   cursor returns to `0`. Each field `id:<topic>` names a topic.
2. Read the options of the topic's subscriptions: `HGETALL omp:{<namespace>.<slab>}:opts:<topic>`.
3. For each client ID and options, write
   `HSET omp:{<namespace>.<base62(client ID)>}:client <topic> <options>`.

This procedure overwrites the options of existing fields with the slab options.
It does not remove stale fields. To clean them up without waiting for reconnect,
pause subscription changes and scan the affected client hashes with `HSCAN`. For each topic,
run `HEXISTS omp:{<namespace>.<slab>}:subs:<topic> <client ID>`. Remove the topic from the
client hash with `HDEL` only if `HEXISTS` returns `0`.

## Failures

Redis acknowledges a write when it reaches the memory of the primary. Replication is
asynchronous, so a failover can lose acknowledged messages, also with `async_batched = false`.
Configure Redis persistence and replication for the durability that you need.

The Redis Cluster driver retries `MOVED`, `no_connection` and `tcp_closed` errors.
If Redis stored a batch before the connection closed, the retry can store the entire batch twice.
Errors such as `ASK`, `TRYAGAIN` and `CLUSTERDOWN` fail the operation. Readers retry failed reads.

A batch that fails in the middle, for example when Redis runs out of memory, keeps the messages
that it wrote. The offsets of the missing messages stay unused, and readers skip them.

## Upgrade from plugin versions before 3.0.0

Follow the [upgrade steps](README.md#upgrade-to-300). Pause publishers before stopping
the old plugin. Subscribe again before you resume publishing.

The new backend uses new `omp:*` keys. It does not read the `mqtt:msg:*` and `mqtt:sub:*` keys
of earlier versions, and it does not delete them. There is no conversion.
Version 3.0.0 starts with its default configuration. Configure it again.
The `pool_size`, `message_key_prefix`, `subscription_key_prefix`, `message_ttl`, `batch_size`
and `batch_time` settings no longer exist. Use the connection pool, `writer` and `retention`
settings instead.

Subscription behavior changes for Redis-managed topics as for MySQL. See [MySQL](MYSQL.md).
