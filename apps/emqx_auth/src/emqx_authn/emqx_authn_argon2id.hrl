%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-ifndef(EMQX_AUTHN_ARGON2ID_HRL).
-define(EMQX_AUTHN_ARGON2ID_HRL, true).

%% Limits for the settings, for imported hashes, and for every hash that is
%% read from a database at login. Memory is in KiB, lengths are in bytes.
-define(ARGON2ID_MIN_MEMORY_PER_LANE, 8).
-define(ARGON2ID_MAX_MEMORY, 131072).
-define(ARGON2ID_MIN_TIME, 1).
-define(ARGON2ID_MAX_TIME, 10).
-define(ARGON2ID_MIN_PARALLELISM, 1).
-define(ARGON2ID_MAX_PARALLELISM, 16).
-define(ARGON2ID_MIN_SALT_LEN, 8).
-define(ARGON2ID_MAX_SALT_LEN, 64).
-define(ARGON2ID_MIN_HASH_LEN, 16).
-define(ARGON2ID_MAX_HASH_LEN, 64).

%% Defaults for new hashes.
-define(ARGON2ID_DEFAULT_MEMORY, 19456).
-define(ARGON2ID_DEFAULT_TIME, 2).
-define(ARGON2ID_DEFAULT_PARALLELISM, 1).
-define(ARGON2ID_SALT_LEN, 16).
-define(ARGON2ID_HASH_LEN, 32).

%% How long a login waits for a free slot.
-define(ARGON2ID_MAX_WAIT_MS, 5000).

-endif.
