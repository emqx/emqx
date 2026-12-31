REST API endpoints that change the configuration of a whole feature now require global callers to be unrestricted global administrators. An unrestricted global administrator is a login user or an API key that has the administrator role, belongs to the global namespace, and has no scope list or a scope list that contains `system`.

A global administrator with any other scope list now gets `403` from these endpoints:

- `PUT /configs`, `PUT /configs/{root}`, `PUT /configs/global_zone` and `POST /configs_reset/{root}`
- `GET /configs` when the response type is `text/plain`
- `PUT /mqtt/retainer`, `PUT /mqtt/delayed`, `PUT /mqtt/auto_subscribe` and `PUT /mqtt/topic_rewrite`
- `PUT /queues/config` and `PUT /streams/config`, and their aliases `PUT /message_queues/config` and `PUT /message_streams/config`
- `PUT /file_transfer`
- `PUT /authentication/settings`, `PUT /authorization/settings` and `PUT /authorization/node_cache`
- `PUT /rule_engine`
- Create, update, delete and move operations on `/exhooks`
- Create, update and delete operations on `/cluster/links`
- `PUT /cluster`
- `PUT /tracing`, `PUT /slow_subscriptions/settings` and `PUT /telemetry/status`
- `POST /mt/bulk_export_ns_configs` and `POST /mt/bulk_import_ns_configs`

A global administrator whose scope list contains `system` can use all of these endpoints without the scope of the feature.

For global callers, `GET /mqtt/retainer` now accepts the `system` scope in addition to `connections`. The scopes for reading the other settings do not change. The scopes for individual resources, such as rules, connectors, actions, authenticators and gateways, do not change. The rules for namespaced administrators do not change.

If an API key or a login user with a restricted scope list changes these settings, remove its scope list or use an administrator with the `system` scope.
