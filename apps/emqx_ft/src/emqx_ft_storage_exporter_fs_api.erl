%%--------------------------------------------------------------------
%% Copyright (c) 2023-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_ft_storage_exporter_fs_api).

-behaviour(minirest_api).

-include_lib("typerefl/include/types.hrl").
-include_lib("hocon/include/hoconsc.hrl").
-include_lib("emqx/include/logger.hrl").
-include("emqx_ft_api.hrl").
-include_lib("emqx_utils/include/emqx_api_key_scopes.hrl").

%% Swagger specs from hocon schema
-export([
    api_spec/0,
    paths/0,
    schema/1,
    namespace/0
]).

-export([
    fields/1,
    roots/0
]).

%% API callbacks
-export([
    '/file_transfer/file'/2
]).

-export([mk_export_uri/2]).
-export([scopes/0]).

%%

namespace() -> "file_transfer".

api_spec() ->
    emqx_dashboard_swagger:spec(?MODULE, #{
        check_schema => true, filter => fun emqx_ft_api:check_ft_enabled/2
    }).

scopes() -> ?SCOPE_CONNECTIONS.

paths() ->
    [
        "/file_transfer/file"
    ].

schema("/file_transfer/file") ->
    #{
        'operationId' => '/file_transfer/file',
        get => #{
            tags => ?TAGS,
            description => ?DESC("file_get"),
            parameters => [
                hoconsc:ref(file_node),
                hoconsc:ref(file_ref)
            ],
            responses => #{
                200 => ?DESC("operation_success"),
                404 => emqx_dashboard_swagger:error_codes(['NOT_FOUND'], ?DESC("not_found")),
                503 => emqx_dashboard_swagger:error_codes(
                    ['SERVICE_UNAVAILABLE'], ?DESC("service_unavailable")
                )
            }
        }
    }.

roots() ->
    [
        file_node,
        file_ref
    ].

-spec fields(hocon_schema:name()) -> hocon_schema:fields().
fields(file_ref) ->
    [
        {fileref,
            hoconsc:mk(binary(), #{
                in => query,
                desc => ?DESC("file_reference"),
                example => <<"file1">>,
                required => true
            })}
    ];
fields(file_node) ->
    [
        {node,
            hoconsc:mk(binary(), #{
                in => query,
                desc => ?DESC("node_location"),
                example => atom_to_list(node()),
                required => true
            })}
    ].

'/file_transfer/file'(get, #{query_string := Query}) ->
    try
        Node = parse_node(maps:get(<<"node">>, Query)),
        Filepath = parse_filepath(maps:get(<<"fileref">>, Query)),
        case emqx_ft_storage_exporter_fs_proto_v1:read_export_file(Node, Filepath, self()) of
            {ok, ReaderPid} ->
                FileData = emqx_ft_storage_fs_reader:table(ReaderPid),
                {200,
                    #{
                        <<"content-type">> => <<"application/data">>,
                        <<"content-disposition">> => <<"attachment">>
                    },
                    FileData};
            {error, enoent} ->
                {404, error_msg('NOT_FOUND', <<"Not found">>)};
            {error, Error} ->
                ?SLOG(warning, #{msg => "get_ready_transfer_fail", error => Error}),
                {503, error_msg('SERVICE_UNAVAILABLE', <<"Service unavailable">>)}
        end
    catch
        throw:node_unavailable ->
            {503, error_msg('SERVICE_UNAVAILABLE', <<"Service unavailable">>)};
        throw:{invalid, Param} ->
            {404,
                error_msg(
                    'NOT_FOUND',
                    iolist_to_binary(["Invalid query parameter: ", Param])
                )};
        error:{erpc, _} ->
            {503, error_msg('SERVICE_UNAVAILABLE', <<"Service unavailable">>)};
        error:{exception, Reason, Stacktrace} ->
            ?SLOG(warning, #{
                msg => "get_ready_transfer_fail",
                error => Reason,
                stacktrace => Stacktrace
            }),
            {503, error_msg('SERVICE_UNAVAILABLE', <<"Service unavailable">>)}
    end.

error_msg(Code, Msg) ->
    #{code => Code, message => emqx_utils:readable_error_msg(Msg)}.

-spec mk_export_uri(node(), file:name()) ->
    uri_string:uri_string().
mk_export_uri(Node, Filepath) ->
    emqx_dashboard_swagger:relative_uri([
        "/file_transfer/file?",
        uri_string:compose_query([
            {"node", atom_to_list(Node)},
            {"fileref", Filepath}
        ])
    ]).

%%

parse_node(NodeBin) ->
    case emqx_cluster:lookup_member(NodeBin) of
        {ok, Node} ->
            Node;
        {error, {not_member, _}} ->
            throw(node_unavailable);
        {error, invalid_node} ->
            throw({invalid, NodeBin})
    end.

parse_filepath(PathBin) ->
    case filename:pathtype(PathBin) of
        relative ->
            ok;
        absolute ->
            throw({invalid, PathBin})
    end,
    PathComponents = filename:split(PathBin),
    case PathComponents == [] orelse lists:any(fun is_special_component/1, PathComponents) of
        false ->
            filename:join(PathComponents);
        true ->
            throw({invalid, PathBin})
    end.

is_special_component(<<".", _/binary>>) ->
    true;
is_special_component([$. | _]) ->
    true;
is_special_component(_) ->
    false.
