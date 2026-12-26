Authorization rules now check a subscription by the topics that the requested topic filter covers.

- An `allow` rule allows a subscription only to a topic filter that the rule's topic filter fully contains. For example, `{allow, all, subscribe, ["t/+"]}` allows `t/a` and `t/+`, but no longer allows `t/#`.
- A `deny` rule refuses a subscription to a topic filter that has at least one topic in common with the rule's topic filter. For example, `{deny, all, subscribe, ["t/a"]}` refuses `t/a`, `t/+`, `+/a` and `#`, but not `t/b` or `u/+`.

The same applies to shared subscriptions, for example `$share/g/t/#`. A topic filter written with `eq` still matches only the same topic filter, for example `{deny, all, subscribe, [{eq, "#"}]}` refuses `#` and nothing else. Publish checks are not changed.

After the upgrade, a client can be refused a subscription that was allowed before. For an `allow` rule, add the wider topic filter to the rule. For a `deny` rule, the client must subscribe to topic filters that do not cover the denied topics.

This applies to every authorization source that uses rules: the ACL file, the built-in database, MongoDB, LDAP, Redis, MySQL, PostgreSQL, and the `acl` rules from JWT or HTTP authentication.
