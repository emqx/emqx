Changed the default security profile from `legacy` to `hardened`. The profile sets the default of a group of security behaviours at once; each behaviour still has its own configuration option, and an explicitly configured value always wins.

Listeners:

- Default MQTT and Dashboard listeners bind to loopback instead of all interfaces. Set `node.default_listener_address` to serve remote clients without leaving the profile. The official Docker image already sets it to `all`.

Authentication:

- Clients are denied when no authenticator is configured.
- Clients are denied when an authentication backend fails, instead of the failure being ignored.
- A JWT authenticator denies clients that present no token.
- Dashboard login is denied while the default admin password is unchanged.
- Built-in database authentication auto-generates user passwords, hashes manually set passwords with `pbkdf2` by default, and rejects the weak hash algorithms `plain`, `md5`, `sha`, and `pbkdf2` with `mac_fun = sha`, and the deprecated `bcrypt`, in new and in existing authenticator configurations.
- A namespaced built-in database user is rejected when a global user has the same user ID.

Authorization:

- Clients are denied when an authorization backend fails, instead of the failure being ignored.
- Authorization runs on the topic with the mountpoint prefix included. See the `authorization.include_mountpoint` change for how to migrate existing rules.
- Subscriptions made on a client's behalf (REST API, CLI, auto-subscribe) are authorized like client subscriptions.
- Delayed messages are re-authorized when they are published.
- Authentication and authorization are interrupted when a hook callback crashes, instead of the crash being ignored.
- Namespaced built-in database authorization rules are rejected when they conflict with explicit global rules, and a configured namespace no longer falls back to global rules.

Other:

- Outbound TLS verifies peer certificates, for example the JWKS endpoint of JWT authentication.
- An ExHook failure denies the hooked action, and an unreachable ExHook server denies it rather than applying the configured `failed_action`.
- Pre-approving a plugin installation requires a SHA-256 checksum, which the plugin package is verified against.
- The node refuses to start with the default Erlang cookie.
- Importing a data backup exported under `legacy` requires `--allow-security-profile-mismatch`, so the differences above are reviewed before they take effect.

Set `EMQX_SECURITY_PROFILE=legacy` to retain the previous behaviour during migration.

Check the `password_hash_algorithm` of each existing built-in database authenticator before the upgrade:

- `sha256`, `sha512`, and `pbkdf2` with a SHA-2 `mac_fun` (`sha224`, `sha256`, `sha384` or `sha512`) remain valid.
- With `plain`, `md5`, `sha`, `bcrypt`, or `pbkdf2` with `mac_fun = sha`, the node does not start in the `hardened` profile. Set `EMQX_SECURITY_PROFILE=legacy` to start the node with the existing configuration. Do not only change the algorithm in the configuration: versions before 7.0 do not store the algorithm with each user, so EMQX checks the existing users with the algorithm in the configuration, and they can no longer log in.
