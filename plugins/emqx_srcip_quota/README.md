# Source IP connection quota

Requires EMQX 6.3.4 or later.

Limit concurrent MQTT connections from each source IP on each EMQX node.
The default is 100. Once an IP reaches its limit, the broker refuses new
connections from that IP and keeps its existing connections.

TCP, TLS, WebSocket and QUIC connections on the node share the same count.
The plugin reads the listener's effective peer address, including an address
supplied by PROXY protocol. IPv4-mapped IPv6 addresses use the IPv4 count.
Gateway protocols are excluded.

## Configuration

```hocon
max_connections = 100
call_timeout_ms = 1000
allow_list = [
  { cidr = "192.0.2.0/24", max_connections = 500 }
  { cidr = "192.0.2.1/32", max_connections = 0 }
]
```

The longest matching prefix wins. Use a network address with its host bits
cleared, or a single host address. Use IPv4 CIDRs for mapped addresses.
Zero in an allow-list entry means unlimited. The node still counts these
connections. A change to a limit applies to subsequent CONNECT packets.

When a connection exceeds its quota, the plugin tries to take a slot from
the broker's `banned.tarpit`. If it gets a slot, the connection closes after
the configured delay without a CONNACK. Hooks and traces report it as banned.
If the tarpit is disabled, full or unavailable, the broker immediately sends
CONNACK 0x97 (Quota exceeded) for MQTT 5 or code 3 (Server unavailable) for
MQTT 3. QUIC connections always receive the corresponding CONNACK.
Each attempt consumes the listener's connection-rate budget.

Build with `make plugin-emqx_srcip_quota`. To pin the plugin on EMQX 6.3.4
or later, extract its package into `plugins/emqx_srcip_quota-1.0.0/` under
the EMQX installation (use the configured plugin install directory).
Set `node.pinned_plugins = ["emqx_srcip_quota-1.0.0"]`. Override the packaged
defaults in `etc/plugins/emqx_srcip_quota.hocon`. A configuration saved via
the plugin config API takes precedence over both files. When a ConfigMap manages
the override, make changes there. A save through the Dashboard or API supersedes
later ConfigMap edits.

## Operation

```sh
emqx ctl srcip_quota top 10
emqx ctl srcip_quota ip 192.0.2.1
emqx ctl srcip_quota counters
```

The counters cover CONNECT decisions since plugin start. Accepted includes
reservations later refused by authentication or the ban check. Rejected
includes tarpitted connections. A reservation ends on disconnect or process
exit. If the owner is unavailable or takes longer than `call_timeout_ms`
(1–5000 ms), the client proceeds. The counters distinguish those two cases.

On startup and after an owner restart, the plugin monitors existing local MQTT
connections in batches. The CLI reports `scan_done false` until the rebuild
finishes. Admissions during this interval can exceed the configured limit.
