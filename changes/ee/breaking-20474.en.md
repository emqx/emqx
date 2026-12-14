The database replication between core and replicant nodes now always uses Erlang distribution.

The settings `node.rpc_module`, `node.default_shard_transport` and `node.shard_transports` are deprecated and have no effect. A configuration that still sets them loads without an error, and the value is ignored. You can remove these settings from the configuration.
