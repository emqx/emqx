# MQTT Agent Plugin Changelog

## 1.0.5

### Breaking change: MQTT client reply topics

MQTT Agent now includes the client ID in tool and session reply topics. Before upgrading, update client subscriptions and ACLs to include the client ID before the request or session ID. Pipeline topics stay the same.

| Reply | MQTT client topic |
|---|---|
| Tool | `$cap/<type>/<tool_id>/response/<clientid>/<req_id>` |
| Session | `$sess/out/<clientid>/<sid>` |

Use the same client ID for all messages in a session. Choose a nonempty client ID without `/`, `+`, or `#`. Configure authentication to bind each client ID to its user.

The agent no longer accepts tool or session requests from the HTTP publish API or MQTT bridge ingress. When a rule republishes a request, the agent uses the rule ID as the client ID.
