%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_dashboard_rbac_config_write_SUITE).
-moduledoc """
Check that each REST API handler that writes the configuration is classified.

A handler that changes the configuration of a whole feature belongs in
`emqx_dashboard_rbac:unrestricted_admin_handlers/0`. A handler that keeps its
feature scope belongs in `feature_scope_handlers/0` of this suite. A handler
whose path declares only the `system` scope belongs in `system_scope_handlers/0`.

The suite finds the handlers with a static call graph of all EMQX applications.
A handler writes the configuration when a chain of calls leads from it to
`emqx_conf` or to the `emqx` configuration update functions. The graph does not
see a call whose module or function is a variable, or a message to a process.
""".

-compile(nowarn_export_all).
-compile(export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("emqx_utils/include/emqx_api_key_scopes.hrl").

-define(FEATURES_ENV_VAR, "EMQX_FEATURES").

suite() -> [{timetrap, {minutes, 5}}].

all() ->
    emqx_common_test_helpers:all(?MODULE).

init_per_suite(Config) ->
    OldPath = code:get_path(),
    EbinDirs = filelib:wildcard(
        filename:join([filename:dirname(code:lib_dir(emqx)), "emqx*", "ebin"])
    ),
    ok = code:add_pathsz(EbinDirs),
    %% A module can register its paths only when its feature is on, for example
    %% `emqx_mgmt_api_plugins'. The lists of this suite are for all features.
    OldFeatures = set_features("FULL"),
    %% Reading the roots injects the authentication and authorization schemas,
    %% which the `schema/1' callbacks need.
    _ = emqx_conf_schema:roots(),
    Beams = lists:flatmap(fun(Dir) -> filelib:wildcard(filename:join(Dir, "*.beam")) end, EbinDirs),
    [
        {old_features, OldFeatures},
        {old_path, OldPath},
        {handlers, non_get_handlers(Beams)},
        {config_writers, config_writers(Beams)}
        | Config
    ].

end_per_suite(Config) ->
    _ = emqx_schema_hooks:erase_injections(),
    _ = set_features(?config(old_features, Config)),
    true = code:set_path(?config(old_path, Config)),
    ok.

%% Set the feature set of the node and return the previous setting. `false'
%% means that the variable is not set.
set_features(Features) ->
    Old = os:getenv(?FEATURES_ENV_VAR),
    case Features of
        false -> true = os:unsetenv(?FEATURES_ENV_VAR);
        _ -> true = os:putenv(?FEATURES_ENV_VAR, Features)
    end,
    %% The feature set is cached on first use.
    ok = emqx_machine_features:clear_features(),
    Old.

%%--------------------------------------------------------------------
%% Test cases
%%--------------------------------------------------------------------

-doc """
Each handler that writes the configuration must be classified. When this case
fails for a new handler, read the handler and add it to one of the three lists.
""".
t_config_writers_are_classified(Config) ->
    Detected = [
        Handler
     || {{Module, _Method, Function} = Handler, _Scopes} <- ?config(handlers, Config),
        is_config_writer(Module, Function, Config)
    ],
    ?assertEqual([], Detected -- classified_handlers()).

-doc """
A handler in `system_scope_handlers/0` must declare the `system` scope and no
other scope. When this case fails, the scope of the handler has changed, so
read the handler and classify it again.
""".
t_system_scope_handlers_declare_only_system(Config) ->
    Scopes = maps:from_list(?config(handlers, Config)),
    ?assertEqual(
        [],
        [
            {Handler, maps:get(Handler, Scopes)}
         || Handler <- system_scope_handlers(),
            maps:get(Handler, Scopes) =/= [?SCOPE_SYSTEM]
        ]
    ).

-doc """
Each classified handler must exist. An entry that names a removed or renamed
handler has no effect, so a renamed handler would lose its rule.
""".
t_classified_handlers_exist(Config) ->
    Handlers = [Handler || {Handler, _Scopes} <- ?config(handlers, Config)],
    ?assertEqual([], classified_handlers() -- Handlers).

-doc "A handler must be in one list only.".
t_classification_is_unambiguous(_Config) ->
    Classified = classified_handlers(),
    ?assertEqual([], Classified -- lists:usort(Classified)).

-doc """
The call graph must find each handler that is known to write the configuration.
This case fails when the detection stops working, for example because the
modules have no debug information.
""".
t_known_config_writers_are_detected(Config) ->
    %% This handler reads the complete configuration and writes nothing.
    ReadOnly = [{emqx_mt_api, post, '/mt/bulk_export_ns_configs'}],
    Known = classified_handlers() -- ReadOnly,
    Missed = [
        H
     || {Module, _, Function} = H <- Known, not is_config_writer(Module, Function, Config)
    ],
    ?assertEqual([], Missed).

-doc """
The call graph must follow a call to an imported function. Such a call has no
module name in the source.
""".
t_imported_calls_are_followed(Config) ->
    Module = emqx_dashboard_rbac_config_write_fixture,
    Dir = ?config(priv_dir, Config),
    Source = filename:join(Dir, atom_to_list(Module) ++ ".erl"),
    ok = file:write_file(
        Source,
        ~"""
    -module(emqx_dashboard_rbac_config_write_fixture).
    -export([qualified/0, imported/0, via_local/0, no_write/0]).
    -import(emqx_conf, [update/3]).
    qualified() -> emqx_conf:update([root], #{}, #{}).
    imported() -> update([root], #{}, #{}).
    via_local() -> imported().
    no_write() -> ok.
    """
    ),
    {ok, Module} = compile:file(Source, [debug_info, {outdir, Dir}]),
    Writers = config_writers([filename:join(Dir, atom_to_list(Module) ++ ".beam")]),
    ?assertEqual(
        [imported, qualified, via_local],
        lists:sort([Function || {M, Function, 0} <- maps:keys(Writers), M =:= Module])
    ).

%%--------------------------------------------------------------------
%% Classification
%%--------------------------------------------------------------------

classified_handlers() ->
    emqx_dashboard_rbac:unrestricted_admin_handlers() ++
        feature_scope_handlers() ++
        system_scope_handlers().

%% The path of these handlers declares only the `system' scope. The scope check
%% already limits them to a caller with no scope list or with `system'.
system_scope_handlers() ->
    [
        {emqx_mgmt_api_listeners, delete, crud_listeners_by_id},
        {emqx_mgmt_api_listeners, post, crud_listeners_by_id},
        {emqx_mgmt_api_listeners, post, list_listeners},
        {emqx_mgmt_api_listeners, post, restart_listeners_by_id},
        {emqx_mgmt_api_listeners, post, start_listeners_by_id},
        {emqx_mgmt_api_listeners, post, stop_listeners_by_id},
        {emqx_mgmt_api_listeners, put, crud_listeners_by_id},
        {emqx_mgmt_api_plugins, post, sync_plugin},
        {emqx_mgmt_api_plugins, post, update_boot_order},
        {emqx_mgmt_api_plugins, put, update_plugin},
        {emqx_otel_api, put, config},
        {emqx_prometheus_api, put, setting}
    ].

%% These handlers write the configuration and keep the scope that their path
%% declares.
feature_scope_handlers() ->
    resource_handlers() ++ dedicated_scope_handlers().

%% Create, update, delete, enable or reorder individual named resources.
resource_handlers() ->
    [
        {emqx_ai_completion_api, delete, '/ai/completion_profiles/:name'},
        {emqx_ai_completion_api, delete, '/ai/providers/:name'},
        {emqx_ai_completion_api, post, '/ai/completion_profiles'},
        {emqx_ai_completion_api, post, '/ai/providers'},
        {emqx_ai_completion_api, put, '/ai/completion_profiles/:name'},
        {emqx_ai_completion_api, put, '/ai/providers/:name'},
        {emqx_authn_api, delete, authenticator},
        {emqx_authn_api, post, authenticators},
        {emqx_authn_api, put, authenticator},
        {emqx_authn_api, put, authenticator_position},
        {emqx_authn_api, put, authenticators_order},
        {emqx_authz_api_sources, delete, source},
        {emqx_authz_api_sources, post, source_move},
        {emqx_authz_api_sources, post, sources},
        {emqx_authz_api_sources, put, source},
        {emqx_authz_api_sources, put, sources_order},
        {emqx_bridge_v2_api, delete, '/actions/:id'},
        {emqx_bridge_v2_api, delete, '/sources/:id'},
        {emqx_bridge_v2_api, post, '/actions'},
        {emqx_bridge_v2_api, post, '/sources'},
        {emqx_bridge_v2_api, put, '/actions/:id'},
        {emqx_bridge_v2_api, put, '/actions/:id/enable/:enable'},
        {emqx_bridge_v2_api, put, '/sources/:id'},
        {emqx_bridge_v2_api, put, '/sources/:id/enable/:enable'},
        {emqx_connector_api, delete, '/connectors/:id'},
        {emqx_connector_api, post, '/connectors'},
        {emqx_connector_api, put, '/connectors/:id'},
        {emqx_connector_api, put, '/connectors/:id/enable/:enable'},
        {emqx_gateway_api, put, gateway},
        {emqx_gateway_api, put, gateway_enable},
        {emqx_gateway_api_authn, delete, authn},
        {emqx_gateway_api_authn, post, authn},
        {emqx_gateway_api_authn, put, authn},
        {emqx_gateway_api_listeners, delete, listeners_insta},
        {emqx_gateway_api_listeners, delete, listeners_insta_authn},
        {emqx_gateway_api_listeners, post, listeners},
        {emqx_gateway_api_listeners, post, listeners_insta_authn},
        {emqx_gateway_api_listeners, put, listeners_insta},
        {emqx_gateway_api_listeners, put, listeners_insta_authn},
        {emqx_message_transformation_http_api, delete,
            '/message_transformations/transformation/:name'},
        {emqx_message_transformation_http_api, post, '/message_transformations'},
        {emqx_message_transformation_http_api, post, '/message_transformations/reorder'},
        {emqx_message_transformation_http_api, post,
            '/message_transformations/transformation/:name/enable/:enable'},
        {emqx_message_transformation_http_api, put, '/message_transformations'},
        {emqx_rule_engine_api, delete, '/rules/:id'},
        {emqx_rule_engine_api, post, '/rules'},
        {emqx_rule_engine_api, put, '/rules/:id'},
        {emqx_schema_registry_http_api, delete, '/schema_registry/:name'},
        {emqx_schema_registry_http_api, delete, '/schema_registry_external/registry/:name'},
        {emqx_schema_registry_http_api, post, '/schema_registry'},
        {emqx_schema_registry_http_api, post, '/schema_registry_external'},
        {emqx_schema_registry_http_api, post, '/schema_registry_protobuf/bundle'},
        {emqx_schema_registry_http_api, put, '/schema_registry/:name'},
        {emqx_schema_registry_http_api, put, '/schema_registry_external/registry/:name'},
        {emqx_schema_registry_http_api, put, '/schema_registry_protobuf/bundle'},
        {emqx_schema_validation_http_api, delete, '/schema_validations/validation/:name'},
        {emqx_schema_validation_http_api, post, '/schema_validations'},
        {emqx_schema_validation_http_api, post, '/schema_validations/reorder'},
        {emqx_schema_validation_http_api, post,
            '/schema_validations/validation/:name/enable/:enable'},
        {emqx_schema_validation_http_api, put, '/schema_validations'},
        {emqx_topic_metrics_api, delete, operate_topic_metrics},
        {emqx_topic_metrics_api, post, topic_metrics},
        {emqx_topic_metrics_api, put, topic_metrics}
    ].

%% The scope covers only this part of the configuration.
dedicated_scope_handlers() ->
    [
        {emqx_dashboard_sso_api, delete, backend},
        {emqx_dashboard_sso_api, put, backend},
        {emqx_license_http_api, post, '/license'},
        {emqx_license_http_api, put, '/license/setting'}
    ].

%%--------------------------------------------------------------------
%% Handlers
%%--------------------------------------------------------------------

non_get_handlers(Beams) ->
    Modules = [list_to_atom(filename:basename(Beam, ".beam")) || Beam <- Beams],
    lists:usort(lists:flatmap(fun module_handlers/1, lists:filter(fun is_api_module/1, Modules))).

is_api_module(Module) ->
    IsTest = lists:suffix("_SUITE", atom_to_list(Module)),
    {module, Module} = code:ensure_loaded(Module),
    Attributes = Module:module_info(attributes),
    Behaviours =
        proplists:append_values(behaviour, Attributes) ++
            proplists:append_values(behavior, Attributes),
    not IsTest andalso lists:member(minirest_api, Behaviours).

module_handlers(Module) ->
    Scopes = Module:scopes(),
    lists:flatmap(
        fun(Path) ->
            Schema = #{'operationId' := Function} = Module:schema(Path),
            [
                {{Module, Method, Function}, path_scopes(Path, Scopes)}
             || Method <- [post, put, patch, delete], is_map_key(Method, Schema)
            ]
        end,
        Module:paths()
    ).

path_scopes(Path, #{} = Scopes) -> path_scopes(Path, maps:get(Path, Scopes));
path_scopes(_Path, Scopes) when is_list(Scopes) -> Scopes;
path_scopes(_Path, Scope) -> [Scope].

%%--------------------------------------------------------------------
%% Call graph
%%--------------------------------------------------------------------

%% minirest calls a handler with two or three arguments.
is_config_writer(Module, Function, Config) ->
    Writers = ?config(config_writers, Config),
    is_map_key({Module, Function, 2}, Writers) orelse is_map_key({Module, Function, 3}, Writers).

%% All functions from which a chain of calls leads to a configuration write.
config_writers(Beams) ->
    Callers = lists:foldl(fun add_callers/2, #{}, Beams),
    Writes = [MFA || MFA <- maps:keys(Callers), is_config_write(MFA)],
    collect_callers(Writes, Callers, #{}).

is_config_write({emqx_conf, F, _}) -> lists:member(F, [update, remove, reset]);
is_config_write({emqx, F, _}) -> lists:member(F, [update_config, remove_config, reset_config]);
is_config_write(_) -> false.

collect_callers([], _Callers, Seen) ->
    Seen;
collect_callers([MFA | Rest], Callers, Seen) when is_map_key(MFA, Seen) ->
    collect_callers(Rest, Callers, Seen);
collect_callers([MFA | Rest], Callers, Seen) ->
    collect_callers(maps:get(MFA, Callers, []) ++ Rest, Callers, Seen#{MFA => true}).

add_callers(Beam, Acc0) ->
    {ok, {Module, [{abstract_code, {raw_abstract_v1, Forms}}]}} =
        beam_lib:chunks(Beam, [abstract_code]),
    Scope = {Module, imports(Forms)},
    lists:foldl(
        fun({Callee, Caller}, Acc) ->
            maps:update_with(Callee, fun(L) -> [Caller | L] end, [Caller], Acc)
        end,
        Acc0,
        [
            {Callee, {Module, Name, Arity}}
         || {function, _, Name, Arity, Clauses} <- Forms,
            Callee <- lists:usort(callees(Clauses, Scope, []))
        ]
    ).

%% A call without a module name is a call to an imported function or to a
%% function of the same module.
imports(Forms) ->
    maps:from_list([
        {NameArity, Module}
     || {attribute, _, import, {Module, NameArities}} <- Forms, NameArity <- NameArities
    ]).

local_or_imported(Name, Arity, {Module, Imports}) ->
    {maps:get({Name, Arity}, Imports, Module), Name, Arity}.

callees({call, _, {remote, _, {atom, _, M}, {atom, _, F}}, Args}, Scope, Acc) ->
    callees(Args, Scope, [{M, F, length(Args)} | Acc]);
callees({call, _, {atom, _, F}, Args}, Scope, Acc) ->
    callees(Args, Scope, [local_or_imported(F, length(Args), Scope) | Acc]);
callees({'fun', _, {function, {atom, _, M}, {atom, _, F}, {integer, _, A}}}, _Scope, Acc) ->
    [{M, F, A} | Acc];
callees({'fun', _, {function, F, A}}, {Module, _Imports}, Acc) ->
    %% `fun F/A' cannot refer to an imported function.
    [{Module, F, A} | Acc];
callees(Form, Scope, Acc) when is_tuple(Form) ->
    callees(tuple_to_list(Form), Scope, Acc);
callees([Form | Rest], Scope, Acc) ->
    callees(Rest, Scope, callees(Form, Scope, Acc));
callees(_Form, _Scope, Acc) ->
    Acc.
