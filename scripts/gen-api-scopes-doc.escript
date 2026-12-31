#!/usr/bin/env escript
%% -*- erlang -*-
%%--------------------------------------------------------------------
%% Copyright (c) 2020-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
%%
%% Generate API scope mapping documentation from compiled beam files.
%%
%% Usage:
%%   ./scripts/gen-api-scopes-doc.escript <lib_dir> [output_file]
%%
%%   lib_dir:     Path to _build/<profile>/lib (contains app ebin dirs)
%%   output_file: Optional. Defaults to "api-scopes.md"
%%
%% Example:
%%   ./scripts/gen-api-scopes-doc.escript _build/emqx-enterprise/lib
%%
%% This script scans all minirest_api modules, calls their scopes/0
%% and paths/0 callbacks, and produces a Markdown document mapping
%% each scope to its endpoints.

-mode(compile).

-define(PUBLIC, <<"$public">>).

main([LibDir]) ->
    main([LibDir, "api-scopes.md"]);
main([LibDir, OutFile]) ->
    Globs = filelib:wildcard(LibDir ++ "/*/ebin"),
    code:add_pathsa(Globs),
    load_all_beams(Globs),
    Modules = find_api_modules(),
    {ScopeMap, DeniedPaths} = collect_scope_map(Modules),
    Doc = format_doc(ScopeMap, DeniedPaths),
    ok = file:write_file(OutFile, Doc),
    Scopes = maps:remove(?PUBLIC, ScopeMap),
    io:format(
        "Generated ~s (~p scopes, ~p endpoints)~n",
        [OutFile, maps:size(Scopes), count_paths(Scopes)]
    );
main(_) ->
    io:format("Usage: gen-api-scopes-doc.escript <lib_dir> [output_file]~n"),
    halt(1).

load_all_beams(EbinDirs) ->
    lists:foreach(
        fun(Dir) ->
            Beams = filelib:wildcard(Dir ++ "/*.beam"),
            lists:foreach(
                fun(B) ->
                    Mod = list_to_atom(filename:rootname(filename:basename(B))),
                    code:ensure_loaded(Mod)
                end,
                Beams
            )
        end,
        EbinDirs
    ).

find_api_modules() ->
    AllLoaded = [M || {M, _} <- code:all_loaded()],
    [M || M <- AllLoaded, is_api_module(M)].

is_api_module(Module) ->
    try
        Attrs = Module:module_info(attributes),
        Behaviours =
            proplists:get_value(behaviour, Attrs, []) ++
                proplists:get_value(behavior, Attrs, []),
        lists:member(minirest_api, Behaviours)
    catch
        _:_ -> false
    end.

collect_scope_map(Modules) ->
    lists:foldl(
        fun(Mod, Acc) ->
            try
                true = erlang:function_exported(Mod, scopes, 0),
                ScopeSpec = Mod:scopes(),
                lists:foldl(
                    fun(Path, Acc1) ->
                        add_path(Mod, Path, path_scopes(Path, ScopeSpec), Acc1)
                    end,
                    Acc,
                    Mod:paths()
                )
            catch
                _:_ -> Acc
            end
        end,
        {#{}, []},
        lists:sort(Modules)
    ).

%% A map is keyed by the exact terms that `paths/0' returns. A path declares
%% one scope or a list of scopes. Any one scope of a list grants access.
path_scopes(Path, #{} = ScopeSpec) -> declared_scopes(maps:get(Path, ScopeSpec, []));
path_scopes(_Path, ScopeSpec) -> declared_scopes(ScopeSpec).

declared_scopes(Scope) when is_binary(Scope) -> [Scope];
declared_scopes(Scopes) when is_list(Scopes) -> Scopes.

add_path(Mod, Path, Scopes, Acc) ->
    Entry = {path_to_bin(Path), Mod},
    lists:foldl(
        fun
            (<<"$deny_api_key">>, {AccMap, AccDenied}) ->
                {AccMap, [Entry | AccDenied]};
            (Scope, {AccMap, AccDenied}) ->
                {maps:update_with(Scope, fun(L) -> [Entry | L] end, [Entry], AccMap), AccDenied}
        end,
        Acc,
        Scopes
    ).

%% The operations that need more than a scope: `{Path, Method, Module}'.
unrestricted_admin_operations() ->
    try
        %% Reading the roots injects the schemas that some `schema/1' callbacks need.
        _ = emqx_conf_schema:roots(),
        lists:sort([
            {path_to_bin(Path), Method, Mod}
         || {Mod, Method, OperationId} <- emqx_dashboard_rbac:unrestricted_admin_handlers(),
            Path <- Mod:paths(),
            #{'operationId' := Id} = Schema <- [Mod:schema(Path)],
            Id =:= OperationId,
            is_map_key(Method, Schema)
        ])
    catch
        _:_ -> []
    end.

path_to_bin(P) when is_binary(P) -> ensure_slash(P);
path_to_bin(P) when is_list(P) -> ensure_slash(list_to_binary(filename:join("/", P))).

ensure_slash(<<"/", _/binary>> = P) -> P;
ensure_slash(P) -> <<"/", P/binary>>.

%% The number of distinct paths. A path can be listed under several scopes.
count_paths(ScopeMap) ->
    length(lists:usort([Path || {Path, _Mod} <- lists:append(maps:values(ScopeMap))])).

%% The scopes that only a Dashboard login user can hold.
login_only_scopes() ->
    try
        [Name || #{name := Name} <- emqx_scope_catalog:admin_only_scope_catalog()]
    catch
        _:_ -> []
    end.

format_doc(ScopeMap, DeniedPaths) ->
    Scopes = maps:remove(?PUBLIC, ScopeMap),
    PublicPaths = maps:get(?PUBLIC, ScopeMap, []),
    LoginOnly = [Name || Name <- login_only_scopes(), is_map_key(Name, Scopes)],
    Header = [
        "# API scopes for Dashboard users and API keys\n\n",
        "> Auto-generated by `scripts/gen-api-scopes-doc.escript`.\n",
        "> Do not edit manually.\n\n",
        io_lib:format(
            "**~p scopes** covering **~p endpoints**. "
            "~p of the scopes are for Dashboard login users only. "
            "~p endpoints need no scope. "
            "~p denied endpoints (not accessible via API keys).\n\n",
            [
                maps:size(Scopes),
                count_paths(Scopes),
                length(LoginOnly),
                length(PublicPaths),
                length(DeniedPaths)
            ]
        )
    ],
    ScopeSections = [
        format_scope(Name, scope_note(Name, LoginOnly), maps:get(Name, Scopes))
     || Name <- lists:sort(maps:keys(Scopes))
    ],
    PublicSection = format_public(PublicPaths),
    DeniedSection = format_denied(DeniedPaths),
    AdminSection = format_unrestricted_admin(unrestricted_admin_operations()),
    iolist_to_binary([Header, ScopeSections, PublicSection, DeniedSection, AdminSection]).

scope_note(Name, LoginOnly) ->
    case lists:member(Name, LoginOnly) of
        true -> " (Dashboard login only)";
        false -> ""
    end.

format_scope(Name, Note, PathMods) ->
    Sorted = lists:sort(PathMods),
    [
        io_lib:format("## `~s`~s\n\n", [Name, Note]),
        "| Endpoint | Module |\n",
        "|----------|--------|\n",
        [io_lib:format("| `~s` | `~s` |\n", [P, M]) || {P, M} <- Sorted],
        "\n"
    ].

format_unrestricted_admin([]) ->
    [];
format_unrestricted_admin(Operations) ->
    [
        "## Operations that require an unrestricted global administrator\n\n",
        "For global callers, these operations require an administrator with no scope\n",
        "list or with the `system` scope. Such a caller does not need the scope under\n",
        "which the endpoint is listed above. Namespaced administrators keep their\n",
        "existing per-operation rules.\n\n",
        "`GET /configs` has the same requirement for global callers when the response\n",
        "type is `text/plain`. Namespaced callers cannot use that response type.\n\n",
        "| Method | Endpoint | Module |\n",
        "|--------|----------|--------|\n",
        [
            io_lib:format("| `~s` | `~s` | `~s` |\n", [string:uppercase(atom_to_list(Me)), P, M])
         || {P, Me, M} <- Operations
        ],
        "\n"
    ].

format_public([]) ->
    [];
format_public(PathMods) ->
    Sorted = lists:sort(PathMods),
    [
        "## `$public` (no scope required)\n\n",
        "These endpoints need no scope. Some of them still require authentication.\n\n",
        "| Endpoint | Module |\n",
        "|----------|--------|\n",
        [io_lib:format("| `~s` | `~s` |\n", [P, M]) || {P, M} <- Sorted],
        "\n"
    ].

format_denied(PathMods) ->
    Sorted = lists:sort(PathMods),
    [
        "## `$deny_api_key` (API Key access blocked)\n\n",
        "| Endpoint | Module |\n",
        "|----------|--------|\n",
        [io_lib:format("| `~s` | `~s` |\n", [P, M]) || {P, M} <- Sorted],
        "\n"
    ].
