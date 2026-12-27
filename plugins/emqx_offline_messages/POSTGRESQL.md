# PostgreSQL backend

See [How it works](README.md#how-it-works) for subscription, replay, batching and retention behavior
shared by all backends.

## Requirements

- EMQX 7.0 or later on every node of the cluster.
- PostgreSQL 13 or later.
- The same plugin version and the same `namespace` and `topics` settings on all nodes that serve the same topics.

## Quick start

1. Create the schema. Run `priv/postgresql.sql` as the database owner:

   ```sh
   psql -h postgres.example.net -U owner -d mqtt -f priv/postgresql.sql
   ```

   For development, you can set `init_default_schema = true` instead.
   The plugin then creates the schema with its own database account at startup.

2. Configure the `postgresql` section of the plugin configuration:

   ```hocon
   postgresql {
       enable = true
       host = "postgres.example.net"
       port = 5432
       database = "mqtt"
       username = "emqx"
       password = "secret"
       namespace = "production"
       topics = ["offline/#"]
       ssl { enable = true, verify = verify_peer, cacertfile = "/certs/ca.pem" }
   }
   ```

3. Subscribe with QoS 1 to an exact managed topic, for example `offline/device-1`.

Clients that were connected before the backend started must connect or subscribe again.

## Configuration

See [Delivery settings](README.md#delivery-settings) for the shared configuration.
Durations are in milliseconds. The defaults are in `priv/config.hocon`.

### Connection

| Setting | Description |
| --- | --- |
| `host`, `port`, `database`, `username`, `password` | PostgreSQL connection |
| `ssl.*` | TLS. With TLS enabled, the plugin verifies the server certificate and host name by default. Without `ssl.cacertfile`, it trusts the CA certificates of the EMQX setting `node.trusted_certs`, which are the system CA bundle by default |
| `query_timeout` | Timeout of connections and database requests |
| `set_statement_timeout` | Set the PostgreSQL `statement_timeout` of each connection to `query_timeout`. Set to `false` when a connection pooler does not keep session settings |
| `message_publish_pool_size` | Connections for writing messages |
| `message_read_pool_size` | Connections for reading messages for subscribers |
| `subscription_meta_pool_size` | Connections for subscription changes and saved progress |
| `init_default_schema` | Create the schema at startup. Use for development only |

### Connection pools

The plugin uses three connection pools, so that one kind of load does not delay another:

- writes of messages, with connections selected by topic,
- reads of messages for subscribers,
- subscription changes and saved progress, with connections selected by client ID.
  Changes of one client therefore run in order.

The cleanup job uses its own connection.

## Operations

### Health and metrics

The plugin health check fails when PostgreSQL is not reachable or the schema version does not match.
The backends are checked in parallel. A backend that does not answer within 5 seconds fails the check.
The plugin reports these counters:

- `write_failed`: messages that could not be written,
- `rejected`: deliveries that a client acknowledged with an error reason code,
- `skipped`: stored messages that could not be decoded,
- `live_delivered`: live copies delivered to exact-topic subscribers without a database read,
  directly or after waiting in the reorder buffer,
- `live_buffered`: live copies that arrived ahead of a missing offset and waited in the reorder buffer,
- `live_dropped`: live copies dropped because the subscriber had no free in-flight slots or the gap
  was too large; the reader gets these messages from the database instead,
- `pages_read`: page reads from the database by exact-topic subscribers.

When `pages_read` grows with the message rate, subscribers are reading from storage instead of
receiving live copies.

### Connection poolers

The plugin uses regular queries only. It does not use `LISTEN`/`NOTIFY`.
PgBouncer in transaction mode has not been tested.
If a pooler does not keep session settings, set `set_statement_timeout = false` and set the timeout on the database role:

```sql
ALTER ROLE emqx SET statement_timeout = '5s';
```

### Topic cleanup

In addition to [message retention](README.md#retention), the cleanup job deletes the row of a topic
that has no messages and no subscriptions once its one-day lease ends.
Creating the topic, subscribing to it and publishing to it renew the lease.

### Resetting a topic

The plugin does not support resetting a topic.
To start a topic from scratch, delete its message, subscription and topic rows while no client uses the topic.

### Schema version

The plugin checks the schema version at startup.

## Tests

```sh
./scripts/ct/run.sh --app plugins/emqx_offline_messages
make plugin-emqx_offline_messages
```
