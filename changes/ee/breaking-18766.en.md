Check existing InfluxDB, GreptimeDB and EMQX Tables actions before upgrading.

**InfluxDB**

- In `write_syntax`, a missing custom timestamp such as `${payload.ts}`
  now fails the message. EMQX previously used the current time. Omit the
  timestamp or use `${timestamp}` to keep the fallback to the current time.
- A placeholder with an integer suffix, such as `${x}i` or `${x}u`, now
  requires an integer in the signed or unsigned 64-bit range. For example,
  `${x}i` with the string `"12"` previously wrote the string `"12i"`.
  A fractional literal such as `1.5i` previously wrote `1i`. Both now fail
  the message. Convert the value to an integer in the rule SQL.
- A missing placeholder in a mixed template such as `dev-${payload.id}`
  fails the message. This also applies when the placeholder comes first.
  Previously, EMQX could omit the field or tag if the first value was missing.
- EMQX now sends points to each bucket in input order. Earlier versions
  reversed the order within a batch. When points have the same measurement,
  tag set and timestamp, the last value for a field now wins. Use distinct
  timestamps to keep both points.

**GreptimeDB and EMQX Tables**

- The native driver now rejects writes when the action precision differs
  from the time index precision of an existing table. Previously, a write
  could succeed if the supplied timestamp already used the table's precision.
  Match the action precision to the table. To store finer timestamps, migrate
  the table to the required precision first.
- In `write_syntax`, if the rule result lacks a message timestamp, EMQX now
  uses the current time when the timestamp is omitted or set to `${timestamp}`.
  A missing custom timestamp still fails the message.
