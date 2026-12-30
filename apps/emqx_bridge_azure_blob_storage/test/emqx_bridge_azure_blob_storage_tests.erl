%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_bridge_azure_blob_storage_tests).

-include_lib("eunit/include/eunit.hrl").

-define(SCHEMA, emqx_bridge_azure_blob_storage_connector_schema).

-doc """
The config check does not read the file of a `file://` account key. The connector checks
the key when it starts, and an error from the read of the file is not replaced.
""".
account_key_file_secret_test() ->
    Config = fun(AccountKey) ->
        emqx_bridge_v2_testlib:parse_and_check_connector(<<"azure_blob_storage">>, <<"c">>, #{
            <<"endpoint">> => <<"http://127.0.0.1:10000/">>,
            <<"account_name">> => <<"account">>,
            <<"account_key">> => AccountKey
        })
    end,
    %% No file is read in the config check.
    FileRef = <<"file:///no/such/dir/account_key">>,
    ?assertMatch(#{<<"account_key">> := FileRef}, Config(FileRef)),
    Secret = emqx_schema_secret:convert_secret(FileRef, #{}),
    ?assertThrow(
        #{msg := failed_to_read_secret_file},
        ?SCHEMA:validate_account_key(Secret)
    ),
    %% A value that is not a file is still checked.
    ?assertThrow(_, Config(<<"not base64 !">>)),
    ?assertMatch({error, <<"bad account key", _/binary>>}, ?SCHEMA:validate_account_key(<<"!">>)),
    ?assertEqual(ok, ?SCHEMA:validate_account_key(base64:encode(<<"key">>))).

account_key_file_not_in_allow_list_test() ->
    File = filename:join("/tmp", ?MODULE_STRING ++ "-" ++ os:getpid()),
    ok = file:write_file(File, base64:encode(<<"key">>)),
    Secret = emqx_schema_secret:convert_secret(iolist_to_binary(["file://", File]), #{}),
    try
        ?assertEqual(ok, ?SCHEMA:validate_account_key(Secret)),
        ok = application:set_env(emqx_utils, secret_file_allow_list, []),
        ?assertThrow(
            #{msg := secret_file_rejected, reason := not_in_allow_list},
            ?SCHEMA:validate_account_key(Secret)
        )
    after
        application:unset_env(emqx_utils, secret_file_allow_list),
        file:delete(File)
    end.
