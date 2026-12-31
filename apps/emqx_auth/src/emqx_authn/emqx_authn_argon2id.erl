%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_authn_argon2id).

-moduledoc """
Argon2id password hashes in the standard string format:

```
$argon2id$v=19$m=<memory in KiB>,t=<iterations>,p=<parallelism>$<salt>$<hash>
```

The Argon2 library allocates the memory that the string asks for. So this module parses each
string and checks it against the limits before it calls the library.

All calls to the library go through `emqx_authn_argon2id_limiter`, which limits how many of them
run at the same time on this node.
""".

-include("emqx_authn_argon2id.hrl").

-export([
    parse/1,
    validate_params/1,
    hash/2,
    check/2,
    check_cluster_support/0
]).

-export_type([params/0, parsed/0, parse_error/0]).

%% The first version of the `emqx_authn' backplane API that only nodes with
%% argon2id support announce.
-define(MIN_BPAPI_VSN, 3).

%% More digits than any allowed parameter has.
-define(MAX_DIGITS, 10).

-type params() :: #{
    memory_cost := pos_integer(),
    time_cost := pos_integer(),
    parallelism := pos_integer(),
    _ => _
}.

-type parsed() :: #{
    memory_cost := pos_integer(),
    time_cost := pos_integer(),
    parallelism := pos_integer(),
    salt := binary(),
    hash := binary()
}.

-type param_error() ::
    memory_cost_out_of_range | time_cost_out_of_range | parallelism_out_of_range.

-type parse_error() ::
    param_error()
    | not_argon2id
    | unsupported_version
    | invalid_format
    | invalid_parameters
    | invalid_salt
    | invalid_hash
    | salt_length_out_of_range
    | hash_length_out_of_range.

-doc """
Parses an Argon2id string and checks it against the limits. The parser is strict: the version is
19, the parameters are `m`, `t` and `p` in this order, and the encoding is canonical.
""".
-spec parse(term()) -> {ok, parsed()} | {error, parse_error()}.
parse(<<"$argon2id$v=19$", Rest/binary>>) ->
    maybe
        [ParamsStr, SaltStr, HashStr] ?= binary:split(Rest, <<"$">>, [global]),
        {ok, Params} ?= parse_params(ParamsStr),
        ok ?= validate_params(Params),
        {ok, Salt} ?= decode_base64(SaltStr, invalid_salt),
        {ok, Hash} ?= decode_base64(HashStr, invalid_hash),
        ok ?=
            validate_length(
                Salt, ?ARGON2ID_MIN_SALT_LEN, ?ARGON2ID_MAX_SALT_LEN, salt_length_out_of_range
            ),
        ok ?=
            validate_length(
                Hash, ?ARGON2ID_MIN_HASH_LEN, ?ARGON2ID_MAX_HASH_LEN, hash_length_out_of_range
            ),
        {ok, Params#{salt => Salt, hash => Hash}}
    else
        {error, _} = Error -> Error;
        Parts when is_list(Parts) -> {error, invalid_format}
    end;
parse(<<"$argon2id$v=", _/binary>>) ->
    {error, unsupported_version};
parse(<<"$argon2id$", _/binary>>) ->
    {error, invalid_format};
parse(_) ->
    {error, not_argon2id}.

-doc "Checks the parameters against the limits.".
-spec validate_params(params()) -> ok | {error, param_error()}.
validate_params(#{parallelism := P}) when
    P < ?ARGON2ID_MIN_PARALLELISM; P > ?ARGON2ID_MAX_PARALLELISM
->
    {error, parallelism_out_of_range};
validate_params(#{time_cost := T}) when T < ?ARGON2ID_MIN_TIME; T > ?ARGON2ID_MAX_TIME ->
    {error, time_cost_out_of_range};
validate_params(#{memory_cost := M, parallelism := P}) when
    M < ?ARGON2ID_MIN_MEMORY_PER_LANE * P; M > ?ARGON2ID_MAX_MEMORY
->
    {error, memory_cost_out_of_range};
validate_params(#{}) ->
    ok.

-doc """
Hashes a password with a new random salt. Waits for a free slot without a time limit, so an import
of many users does not fail when many clients log in.
""".
-spec hash(params(), binary()) -> {ok, binary()} | {error, term()}.
hash(#{memory_cost := M, time_cost := T, parallelism := P} = Params, Password) ->
    maybe
        ok ?= validate_params(Params),
        Salt = crypto:strong_rand_bytes(?ARGON2ID_SALT_LEN),
        Job = fun() -> jargon:hash(Password, Salt, argon2id, T, M, P, ?ARGON2ID_HASH_LEN) end,
        {ok, {ok, _Raw, Encoded}} ?= emqx_authn_argon2id_limiter:run(Job, infinity),
        {ok, Encoded}
    else
        {ok, {error, Reason}} -> {error, Reason};
        {error, _} = Error -> Error
    end.

-doc """
Checks a password against an Argon2id string. The string gives the parameters and the salt.

The result is `server_busy` when no slot is free within the wait time. All other errors mean that
the string is not acceptable or that the check failed.
""".
-spec check(term(), binary()) ->
    {ok, boolean()} | {error, server_busy | {invalid_password_hash, parse_error()} | term()}.
check(Encoded, Password) ->
    case parse(Encoded) of
        {ok, _} ->
            Job = fun() -> jargon:verify(Encoded, Password) end,
            case emqx_authn_argon2id_limiter:run(Job, ?ARGON2ID_MAX_WAIT_MS) of
                {ok, Result} -> Result;
                {error, _} = Error -> Error
            end;
        {error, Reason} ->
            {error, {invalid_password_hash, Reason}}
    end.

-doc """
Checks that all nodes in the cluster know `argon2id`. A replicant can miss the version for a short
time after it reconnects. The answer is then an error, because an older node cannot check a user
that has an Argon2id hash.
""".
-spec check_cluster_support() -> ok | {error, argon2id_not_supported_by_cluster}.
check_cluster_support() ->
    try emqx_bpapi:supported_version(emqx_authn) >= ?MIN_BPAPI_VSN of
        true -> ok;
        false -> {error, argon2id_not_supported_by_cluster}
    catch
        error:badarg -> {error, argon2id_not_supported_by_cluster}
    end.

%%------------------------------------------------------------------------------
%% Internal functions
%%------------------------------------------------------------------------------

parse_params(ParamsStr) ->
    maybe
        [<<"m=", MStr/binary>>, <<"t=", TStr/binary>>, <<"p=", PStr/binary>>] ?=
            binary:split(ParamsStr, <<",">>, [global]),
        {ok, M} ?= parse_integer(MStr),
        {ok, T} ?= parse_integer(TStr),
        {ok, P} ?= parse_integer(PStr),
        {ok, #{memory_cost => M, time_cost => T, parallelism => P}}
    else
        _ -> {error, invalid_parameters}
    end.

%% Accepts only the canonical decimal form: no sign and no leading zero.
parse_integer(Bin) when byte_size(Bin) =< ?MAX_DIGITS ->
    try binary_to_integer(Bin) of
        Int when Int >= 0 ->
            case integer_to_binary(Int) of
                Bin -> {ok, Int};
                _ -> error
            end;
        _ ->
            error
    catch
        error:badarg -> error
    end;
parse_integer(_) ->
    error.

%% `base64:decode/2' skips whitespace and ignores unused bits, the Argon2 library
%% does not. Accept only the canonical form.
decode_base64(Bin, ErrorReason) ->
    Opts = #{padding => false},
    try
        Decoded = base64:decode(Bin, Opts),
        Bin = base64:encode(Decoded, Opts),
        {ok, Decoded}
    catch
        error:_ -> {error, ErrorReason}
    end.

validate_length(Bin, Min, Max, _) when byte_size(Bin) >= Min, byte_size(Bin) =< Max ->
    ok;
validate_length(_, _, _, ErrorReason) ->
    {error, ErrorReason}.
