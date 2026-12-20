An authorization `allow` rule now allows a subscription only to a topic filter that the rule's topic filter fully contains. For example, `{allow, all, subscribe, ["t/+"]}` allows `t/a` and `t/+`, but no longer allows `t/#`. The same applies to shared subscriptions, for example `$share/g/t/#`.

After the upgrade, a client that subscribes to a wider topic filter than its allow rule gives is refused. To keep such a subscription, add the wider topic filter to the rule.

This applies to every authorization source that uses rules: the ACL file, the built-in database, MongoDB, LDAP, Redis, MySQL, PostgreSQL, and the `acl` rules from JWT or HTTP authentication. `deny` rules and publish checks are not changed. A `deny` rule still refuses a topic filter that is wider than its own, for example `{deny, all, subscribe, ["t/+"]}` still refuses `t/#`.
