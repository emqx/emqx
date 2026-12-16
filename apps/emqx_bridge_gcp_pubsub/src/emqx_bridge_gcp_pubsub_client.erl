%%--------------------------------------------------------------------
%% Copyright (c) 2022-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_bridge_gcp_pubsub_client).

-include_lib("jose/include/jose_jwk.hrl").
-include_lib("emqx_connector_jwt/include/emqx_connector_jwt_tables.hrl").
-include_lib("emqx_resource/include/emqx_resource.hrl").
-include_lib("typerefl/include/types.hrl").
-include_lib("emqx/include/logger.hrl").
-include_lib("snabbkaffe/include/snabbkaffe.hrl").

%% API
-export([
    start/2,
    stop/1,
    stop/2,
    query_sync/2,
    query_async/3,
    get_status/1
]).
-export([reply_delegator/3]).

-export([
    pubsub_get_topic/3,
    resolve_topic/2,
    do_get_attached_sa_token/0
]).

%% Internal exports for other GCP-based connectors
-export([
    stop_auth_resources/2,
    maybe_initialize_auth_resources/2,
    get_authorization_token/1,
    get_authorization_token_safe/1
]).

%% Only for tests.
-export([get_transport/1, do_metadata_request/1]).

-type service_account_json() :: map().
-type project_id() :: binary().
-type duration() :: non_neg_integer().
-type config() :: #{
    connect_timeout := emqx_schema:duration_ms(),
    max_retries := non_neg_integer(),
    max_inactive := non_neg_integer(),
    resource_opts := #{atom() => term()},
    authentication := authentication_config(),
    any() => term()
}.
-type authentication_config() :: service_account_json_auth_config().
-type service_account_json_auth_config() :: #{
    type := service_account_json,
    service_account_json := binary()
}.
-opaque state() :: #{
    connect_timeout := duration(),
    auth_config := auth_state(),
    max_retries := non_neg_integer(),
    pool_name := binary(),
    project_id := project_id()
}.
-type extra_info() :: #{
    project_id := project_id(),
    any() => term()
}.
-type auth_ctx() :: #{
    auth_config := auth_state(),
    project_id := project_id()
}.
-type auth_state() ::
    service_account_json_auth_state()
    | wif_auth_state()
    | attached_service_account_auth_state().
-type service_account_json_auth_state() :: #{
    type := service_account_json,
    jwt_config := emqx_connector_jwt:jwt_config()
}.
-type wif_auth_state() :: #{
    type := wif,
    gcp_project_id := project_id(),
    resource_id := resource_id(),
    token_table := ets:table(),
    supervisor := gen_server:server_ref()
}.
-type attached_service_account_auth_state() :: #{
    type := attached_service_account,
    resource_id := resource_id(),
    sa_token_table := ets:table(),
    sa_server_ref := gen_server:server_ref()
}.
-type stop_ctx() :: #{
    sa_token_table => ets:table(),
    sa_server_ref => gen_server:server_ref(),
    token_table => ets:table(),
    supervisor => gen_server:server_ref()
}.

-type headers() :: [{binary(), iodata()}].
-type body() :: iodata().
-type status_code() :: 100..599.
-type method() :: get | post | put | patch.
-type path() :: binary().
-type prepared_request() :: {method(), path(), body()}.
-type request_opts() :: #{request_ttl := emqx_schema:duration_ms() | infinity}.
-type topic() :: binary().
-type reply_callback() ::
    {ReplyFun :: function(), Args :: list()}
    | #{
        %% where to send the final results
        final_reply := {function(), list()},
        %% optional; sends the gun stream ref and the worker pid so the caller may cancel
        %% it.
        stream_ref => {function(), list()}
    }.

-export_type([
    authentication_config/0,
    auth_ctx/0,
    service_account_json/0,
    state/0,
    extra_info/0,
    stop_ctx/0,
    headers/0,
    body/0,
    status_code/0,
    project_id/0,
    topic/0
]).

-define(DEFAULT_PIPELINE_SIZE, 100).
-define(DEFAULT_MAX_INACTIVE, 10_000).

-define(TOKEN_ROW(RES_ID, TOKEN), {RES_ID, TOKEN}).

%%-------------------------------------------------------------------------------------------------
%% API
%%-------------------------------------------------------------------------------------------------

-spec start(resource_id(), config()) -> {ok, extra_info(), state()} | {error, term()}.
start(
    ResourceId,
    #{
        connect_timeout := ConnectTimeout,
        max_retries := MaxRetries
    } = Config
) ->
    case maybe_initialize_auth_resources(ResourceId, Config) of
        {ok, AuthCtx} ->
            #{
                auth_config := AuthConfig,
                project_id := ProjectId
            } = AuthCtx,
            State = #{
                connect_timeout => ConnectTimeout,
                auth_config => AuthConfig,
                max_retries => MaxRetries,
                pool_name => ResourceId,
                project_id => ProjectId
            },
            do_start_pool(ResourceId, State, Config);
        {error, Reason} ->
            {error, Reason}
    end.

do_start_pool(ResourceId, State, Config) ->
    #{
        connect_timeout := ConnectTimeout,
        pool_size := PoolSize,
        transport := Transport,
        host := Host,
        port := Port
    } = Config,
    PoolType = random,
    TLSOpts0 = maps:get(ssl, Config, #{}),
    TLSOpts = emqx_utils_maps:deep_merge(#{enable => true, verify => verify_none}, TLSOpts0),
    TransportOpts =
        case Transport of
            tls -> emqx_tls_lib:to_client_opts(TLSOpts);
            tcp -> []
        end,
    NTransportOpts = emqx_utils:ipv6_probe(TransportOpts),
    Protocols = maps:get(protocols, Config, [http]),
    PoolOpts = [
        {host, Host},
        {port, Port},
        {protocols, Protocols},
        {connect_timeout, ConnectTimeout},
        {keepalive, 30_000},
        {pool_type, PoolType},
        {pool_size, PoolSize},
        {transport, Transport},
        {transport_opts, NTransportOpts},
        {max_inactive, maps:get(max_inactive, Config, ?DEFAULT_MAX_INACTIVE)},
        {enable_pipelining, maps:get(pipelining, Config, ?DEFAULT_PIPELINE_SIZE)}
    ],
    ?tp(
        gcp_on_start_before_starting_pool,
        #{
            resource_id => ResourceId,
            pool_name => ResourceId,
            pool_opts => PoolOpts
        }
    ),
    ?tp(gcp_starting_ehttpc_pool, #{pool_name => ResourceId}),
    case ehttpc_sup:start_pool(ResourceId, PoolOpts) of
        {ok, _} ->
            ?tp(gcp_ehttpc_pool_started, #{pool_name => ResourceId}),
            ExtraInfo = maps:with([project_id], State),
            {ok, ExtraInfo, State};
        {error, {already_started, _}} ->
            ?tp(gcp_ehttpc_pool_already_started, #{pool_name => ResourceId}),
            _ = ehttpc_sup:stop_pool(ResourceId),
            ok = emqx_connector_jwt:delete_jwt(?JWT_TABLE, ResourceId),
            case ehttpc_sup:start_pool(ResourceId, PoolOpts) of
                {ok, _} ->
                    ExtraInfo = maps:with([project_id], State),
                    {ok, ExtraInfo, State};
                {error, Reason} ->
                    ?tp(gcp_ehttpc_pool_start_failure, #{
                        pool_name => ResourceId,
                        reason => Reason
                    }),
                    {error, Reason}
            end;
        {error, Reason} ->
            ?tp(gcp_ehttpc_pool_start_failure, #{
                pool_name => ResourceId,
                reason => Reason
            }),
            {error, Reason}
    end.

-spec stop(state()) -> ok | {error, term()}.
stop(Client) ->
    #{pool_name := ResourceId} = Client,
    Ctx =
        case Client of
            #{
                auth_config := #{
                    type := attached_service_account,
                    sa_token_table := Tab0,
                    sa_server_ref := ServerRef
                }
            } ->
                #{sa_token_table => Tab0, sa_server_ref => ServerRef};
            #{auth_config := #{type := wif, token_table := Tab0, supervisor := Sup0}} ->
                #{token_table => Tab0, supervisor => Sup0};
            _ ->
                #{}
        end,
    stop(ResourceId, Ctx).

-spec stop(resource_id(), stop_ctx()) -> ok | {error, term()}.
stop(ResourceId, Ctx) ->
    ?tp(gcp_client_stop, #{instance_id => ResourceId, resource_id => ResourceId}),
    ?SLOG(info, #{
        msg => "stopping_gcp_client",
        connector => ResourceId
    }),
    stop_auth_resources(ResourceId, Ctx),
    case ehttpc_sup:stop_pool(ResourceId) of
        ok ->
            ok;
        {error, not_found} ->
            ok;
        Error ->
            Error
    end.

-spec stop_auth_resources(resource_id(), stop_ctx()) -> ok.
stop_auth_resources(ResourceId, Ctx) ->
    ok = emqx_connector_jwt:delete_jwt(?JWT_TABLE, ResourceId),
    maybe
        #{token_table := Tab, supervisor := Sup} ?= Ctx,
        ok = stop_worker_and_clear_token(ResourceId, Sup, Tab)
    end,
    maybe
        #{sa_token_table := Tab1, sa_server_ref := ServerRef} ?= Ctx,
        _ = emqx_connector_jwt_token_cache:unregister(ServerRef, ResourceId),
        _ = emqx_connector_jwt_token_cache:clear_cache(Tab1, ResourceId)
    end,
    ok.

-spec query_sync(
    {prepared_request, prepared_request(), request_opts()},
    state()
) ->
    {ok, map()} | {error, term()}.
query_sync({prepared_request, PreparedRequest = {_Method, _Path, _Body}, ReqOpts}, State) ->
    PoolName = maps:get(pool_name, State),
    ?TRACE(
        "QUERY_SYNC",
        "gcp_client_received",
        #{requests => PreparedRequest, connector => PoolName, state => State}
    ),
    do_send_requests_sync(State, {prepared_request, PreparedRequest, ReqOpts}).

-spec query_async(
    {prepared_request, prepared_request(), request_opts()},
    reply_callback(),
    state()
) -> {ok, pid()} | {error, no_pool_worker_available}.
query_async(
    {prepared_request, PreparedRequest = {_Method, _Path, _Body}, ReqOpts},
    ReplyFunAndArgs,
    State
) ->
    PoolName = maps:get(pool_name, State),
    ?TRACE(
        "QUERY_ASYNC",
        "gcp_client_received",
        #{requests => PreparedRequest, connector => PoolName, state => State}
    ),
    do_send_requests_async(State, {prepared_request, PreparedRequest, ReqOpts}, ReplyFunAndArgs).

-spec get_status(state()) -> ?status_connected | {?status_disconnected, term()}.
get_status(#{connect_timeout := _, pool_name := _} = State) ->
    case do_get_status(State) of
        ok ->
            ?status_connected;
        {error, Reason} ->
            ?SLOG(error, #{
                msg => "gcp_client_get_status_failed",
                state => State,
                reason => Reason
            }),
            {?status_disconnected, Reason}
    end.

%%-------------------------------------------------------------------------------------------------
%% API
%%-------------------------------------------------------------------------------------------------

-spec pubsub_get_topic(topic(), state(), request_opts()) -> {ok, map()} | {error, term()}.
pubsub_get_topic(Topic, ClientState, ReqOpts) ->
    #{project_id := SAProjectId} = ClientState,
    {ProjectId, TopicName} = resolve_topic(Topic, SAProjectId),
    Method = get,
    Path = <<"/v1/projects/", ProjectId/binary, "/topics/", TopicName/binary>>,
    Body = <<>>,
    PreparedRequest = {prepared_request, {Method, Path, Body}, ReqOpts},
    ?MODULE:query_sync(PreparedRequest, ClientState).

-doc """
Resolves a configured Pub/Sub topic to the `{ProjectId, TopicName}` pair to use when
building resource paths.

A fully-qualified `projects/<project-id>/topics/<topic-name>` value targets the topic in
`<project-id>`, which may differ from the service account's own project; a bare topic
name resolves to the service account's project.
""".
-spec resolve_topic(topic(), project_id()) -> {project_id(), topic()}.
resolve_topic(PubSubTopic, SAProjectId) ->
    case binary:split(PubSubTopic, <<"/">>, [global]) of
        [<<"projects">>, ProjectId, <<"topics">>, TopicName] when
            ProjectId =/= <<>>, TopicName =/= <<>>
        ->
            {ProjectId, TopicName};
        [TopicName] ->
            {SAProjectId, TopicName};
        _ ->
            %% Config validation rejects other shapes before they reach runtime.
            error({invalid_pubsub_topic, PubSubTopic})
    end.

%%-------------------------------------------------------------------------------------------------
%% Only for tests
%%-------------------------------------------------------------------------------------------------

-spec get_transport(pubsub | bigquery) -> {tls | tcp, string()}.
get_transport(Type) ->
    %% emulating the emulator behavior
    %% https://cloud.google.com/pubsub/docs/emulator
    {Env, RealURL} =
        case Type of
            pubsub ->
                {"PUBSUB_EMULATOR_HOST", "pubsub.googleapis.com:443"};
            bigquery ->
                {"BIGQUERY_EMULATOR_HOST", "bigquery.googleapis.com:443"}
        end,
    case os:getenv(Env) of
        false ->
            {tls, RealURL};
        HostPort0 ->
            %% The emulator is plain HTTP...
            Transport0 = persistent_term:get(
                {emqx_bridge_gcp_pubsub_client, Type, transport}, tcp
            ),
            {Transport0, HostPort0}
    end.

do_metadata_request(Params) ->
    #{url := URL} = Params,
    Method = get,
    Headers = [{<<"Metadata-Flavor">>, <<"Google">>}],
    Body = <<"">>,
    ReqOpts = [],
    case hackney:request(Method, URL, Headers, Body, ReqOpts) of
        {ok, Code, RespHeaders, ClientRef} ->
            {ok, RespBody} = hackney:body(ClientRef),
            {ok, Code, RespHeaders, RespBody};
        {error, Reason} ->
            {error, Reason}
    end.

%%-------------------------------------------------------------------------------------------------
%% Helper fns (attached service account authn)
%%-------------------------------------------------------------------------------------------------

get_attached_project_id() ->
    URL = <<
        "http://metadata.google.internal/computeMetadata"
        "/v1/project/project-id"
    >>,
    Params = #{url => URL},
    case ?MODULE:do_metadata_request(Params) of
        {ok, 200, _, ProjectId} ->
            {ok, ProjectId};
        {ok, Status, Headers, Body} ->
            Ctx = #{status => Status, headers => Headers, body => Body},
            {error, {bad_project_id_response, Ctx}};
        Error ->
            {error, {bad_project_id_response, Error}}
    end.

do_get_attached_sa_token() ->
    URL = <<
        "http://metadata.google.internal/computeMetadata"
        "/v1/instance/service-accounts/default/token"
    >>,
    Params = #{url => URL},
    case ?MODULE:do_metadata_request(Params) of
        {ok, 200, _, RespBody} ->
            case emqx_utils_json:safe_decode(RespBody) of
                {ok, #{<<"access_token">> := Token, <<"expires_in">> := ExpiryS}} ->
                    ExpiryMS = erlang:convert_time_unit(ExpiryS, second, millisecond),
                    {ok, ExpiryMS, Token};
                {ok, BadResp} ->
                    {error, {bad_token_response, BadResp}};
                {error, Reason} ->
                    {error, {bad_token_response, Reason}}
            end;
        {ok, Status, Headers, RespBody} ->
            Ctx = #{status => Status, headers => Headers, body => RespBody},
            {error, {bad_token_response, Ctx}};
        Error ->
            {error, {bad_token_response, Error}}
    end.

get_or_refresh_attached_sa_token(ServerRef, Tab, ResId) ->
    RefreshFn = {?MODULE, do_get_attached_sa_token, []},
    case emqx_connector_jwt_token_cache:get_or_refresh(ServerRef, Tab, ResId, RefreshFn) of
        {ok, Token} ->
            {ok, Token};
        {error, Reason} ->
            {error, {get_sa_token_failed, Reason}}
    end.

%%-------------------------------------------------------------------------------------------------
%% Helper fns
%%-------------------------------------------------------------------------------------------------

-spec maybe_initialize_auth_resources(resource_id(), _) -> {ok, auth_ctx()} | {error, any()}.
maybe_initialize_auth_resources(
    ResourceId, #{authentication := #{type := attached_service_account}} = Config
) ->
    #{
        authentication := AuthConfig0,
        sa_server_ref := ServerRef,
        sa_token_table := Tab
    } = Config,
    maybe
        {ok, ProjectId} ?= get_attached_project_id(),
        {ok, _} ?= get_or_refresh_attached_sa_token(ServerRef, Tab, ResourceId),
        AuthConfig1 = maps:with([type], AuthConfig0),
        AuthConfig = AuthConfig1#{
            resource_id => ResourceId,
            sa_token_table => Tab,
            sa_server_ref => ServerRef
        },
        {ok, #{auth_config => AuthConfig, project_id => ProjectId}}
    end;
maybe_initialize_auth_resources(
    ResourceId, #{authentication := #{type := service_account_json} = AuthConfig} = Config
) ->
    #{service_account_json := ServiceAccountJSON0} = AuthConfig,
    %% The config check does not read the value of a `file://' secret, so the value is
    %% checked here, with the same rules.
    case
        emqx_bridge_gcp_pubsub_schema_lib:decode_service_account_json(
            emqx_secret:unwrap(ServiceAccountJSON0)
        )
    of
        {ok, ServiceAccountJSON} ->
            {ok, parse_jwt_config(ResourceId, Config, ServiceAccountJSON)};
        {error, Reason} ->
            ?tp(error, gcp_client_startup_error, #{error => invalid_service_account_json}),
            {error, {invalid_service_account_json, Reason}}
    end;
maybe_initialize_auth_resources(ResourceId, #{authentication := #{type := wif}} = Config) ->
    #{
        authentication := #{gcp_project_id := ProjectId} = AuthConfig0,
        supervisor := Sup,
        token_table := Tab
    } = Config,
    ChildSpec = prepare_wif_worker_spec(ResourceId, Tab, Config),
    case supervisor:start_child(Sup, ChildSpec) of
        {ok, _} ->
            case do_check_token_exists(Tab, ResourceId) of
                ok ->
                    AuthConfig1 = maps:with([type, gcp_project_id], AuthConfig0),
                    AuthConfig = AuthConfig1#{
                        resource_id => ResourceId,
                        token_table => Tab,
                        supervisor => Sup
                    },
                    {ok, #{auth_config => AuthConfig, project_id => ProjectId}};
                {error, Reason} ->
                    _ = supervisor:terminate_child(Sup, ResourceId),
                    _ = supervisor:delete_child(Sup, ResourceId),
                    {error, {failed_to_wait_for_initial_token, Reason}}
            end;
        {error, {already_started, _}} ->
            _ = supervisor:terminate_child(Sup, ResourceId),
            _ = supervisor:delete_child(Sup, ResourceId),
            maybe_initialize_auth_resources(ResourceId, Config);
        {error, Reason} ->
            {error, Reason}
    end.

-spec parse_jwt_config(resource_id(), config(), service_account_json()) -> map().
parse_jwt_config(ResourceId, #{jwt_opts := #{aud := Aud}}, ServiceAccountJSON) ->
    #{
        <<"project_id">> := ProjectId,
        <<"private_key_id">> := KId,
        <<"private_key">> := PrivateKeyPEM,
        <<"client_email">> := ServiceAccountEmail
    } = ServiceAccountJSON,
    ExpirationMS = timer:hours(1),
    Alg = <<"RS256">>,
    JWK =
        try jose_jwk:from_pem(PrivateKeyPEM) of
            JWK0 = #jose_jwk{} ->
                %% Don't wrap the JWK with `emqx_secret:wrap' here;
                %% this is stored in mnesia and synchronized among the
                %% nodes, and will easily become a bad fun.
                JWK0;
            [] ->
                ?tp(error, gcp_client_startup_error, #{error => empty_key}),
                throw("empty private in service account json");
            {error, Reason} ->
                Error = {invalid_private_key, Reason},
                ?tp(error, gcp_client_startup_error, #{error => Error}),
                throw("invalid private key in service account json");
            Error0 ->
                Error = {invalid_private_key, Error0},
                ?tp(error, gcp_client_startup_error, #{error => Error}),
                throw("invalid private key in service account json")
        catch
            error:function_clause ->
                %% Function clause error inside `jose_jwk', nothing much to do...
                %% Possibly `base64:mime_decode_binary/5' while trying to decode an
                %% invalid private key that would probably not appear under normal
                %% conditions...
                ?tp(error, gcp_client_startup_error, #{error => invalid_private_key}),
                throw("invalid private key in service account json");
            Kind:Reason ->
                Error = {Kind, Reason},
                ?tp(error, gcp_client_startup_error, #{error => Error}),
                throw("invalid private key in service account json")
        end,
    JWTConfig = #{
        jwk => emqx_secret:wrap(JWK),
        resource_id => ResourceId,
        expiration => ExpirationMS,
        table => ?JWT_TABLE,
        iss => ServiceAccountEmail,
        sub => ServiceAccountEmail,
        aud => Aud,
        kid => KId,
        alg => Alg
    },
    #{
        auth_config => #{type => service_account_json, jwt_config => JWTConfig},
        project_id => ProjectId
    }.

prepare_wif_worker_spec(ResourceId, Tab, Config) ->
    Opts = prepare_wif_worker_steps(Config, ResourceId, Tab),
    emqx_bridge_gcp_pubsub_auth_wif_worker:child_spec(ResourceId, Opts).

prepare_wif_worker_steps(
    #{authentication := #{type := wif} = AuthConfig}, ResourceId, Tab
) ->
    #{
        initial_token := InitialTokenConfig,
        service_account_email := ServiceAccountEmail,
        gcp_project_number := ProjectNumber,
        gcp_wif_pool_id := WIFPoolId,
        gcp_wif_pool_provider_id := WIFPoolProviderId
    } = AuthConfig,
    SSLOpts = emqx_connector_lib:to_hackney_tls_client_opts(#{
        enable => true,
        verify => verify_peer,
        cacertfile => ~"system_default"
    }),
    Step1Name = initial_token,
    Step1 = prepare_initial_step(Step1Name, InitialTokenConfig),
    Step2Name = gcp_access_token,
    Step2 = #{
        name => Step2Name,
        method => post,
        lifetime => timer:hours(1),
        url => fun(_StepContext) -> <<"https://sts.googleapis.com/v1/token">> end,
        body => fun(#{{step, Step1Name} := #{token := InitialToken}}) ->
            Audience = fmt(
                <<
                    "//iam.googleapis.com/projects/${gcp_project_number}"
                    "/locations/global/workloadIdentityPools/${gcp_wif_pool_id}"
                    "/providers/${gcp_wif_pool_provider_id}"
                >>,
                #{
                    gcp_project_number => ProjectNumber,
                    gcp_wif_pool_id => WIFPoolId,
                    gcp_wif_pool_provider_id => WIFPoolProviderId
                }
            ),
            emqx_utils_json:encode(#{
                <<"grantType">> => <<"urn:ietf:params:oauth:grant-type:token-exchange">>,
                <<"audience">> => Audience,
                <<"scope">> => <<"https://www.googleapis.com/auth/cloud-platform">>,
                <<"requestedTokenType">> => <<"urn:ietf:params:oauth:token-type:access_token">>,
                <<"subjectTokenType">> => <<"urn:ietf:params:oauth:token-type:jwt">>,
                <<"subjectToken">> => emqx_secret:unwrap(InitialToken)
            })
        end,
        headers => fun(_StepContext) ->
            [{<<"Content-Type">>, <<"application/json">>}]
        end,
        req_opts => fun(_StepContext) ->
            [{ssl_options, SSLOpts}]
        end,
        extract_result => fun(#{body := RespBody}) ->
            case emqx_utils_json:safe_decode(RespBody) of
                {ok, #{<<"access_token">> := Token}} ->
                    {ok, #{token => Token}};
                Error ->
                    {error, {bad_token_response, Error}}
            end
        end
    },
    Step3 = #{
        name => gcp_impersonate_service_account,
        method => post,
        lifetime => timer:hours(1),
        url => fun(_StepContext) ->
            Name = fmt(
                <<"projects/-/serviceAccounts/${service_account_email}">>,
                #{service_account_email => ServiceAccountEmail}
            ),
            fmt(
                <<"https://iamcredentials.googleapis.com/v1/${name}:generateAccessToken">>,
                #{name => Name}
            )
        end,
        body => fun(_StepContext) ->
            emqx_utils_json:encode(#{
                <<"scope">> => [
                    <<"https://www.googleapis.com/auth/cloud-platform">>,
                    <<"https://www.googleapis.com/auth/userinfo.email">>,
                    <<"https://www.googleapis.com/auth/userinfo.profile">>,
                    <<"https://www.googleapis.com/auth/admin.directory.user">>,
                    <<"https://www.googleapis.com/auth/admin.directory.group">>
                ],
                <<"lifetime">> => <<"3600s">>
            })
        end,
        headers => fun(#{{step, Step2Name} := #{token := WIFToken0}}) ->
            WIFToken = emqx_secret:unwrap(WIFToken0),
            [
                {<<"Content-Type">>, <<"application/json">>},
                {<<"Authorization">>, <<"Bearer ", WIFToken/binary>>}
            ]
        end,
        req_opts => fun(_StepContext) ->
            [{ssl_options, SSLOpts}]
        end,
        extract_result => fun(#{body := RespBody}) ->
            case emqx_utils_json:safe_decode(RespBody) of
                {ok, #{<<"accessToken">> := Token}} ->
                    {ok, #{token => Token}};
                Error ->
                    {error, {bad_token_response, Error}}
            end
        end
    },
    Steps = [Step1, Step2, Step3],
    InsertFn = {fun(FinalToken) -> ets:insert(Tab, ?TOKEN_ROW(ResourceId, FinalToken)) end, []},
    #{
        resource_id => ResourceId,
        steps => Steps,
        insert_fn => InsertFn
    }.

prepare_initial_step(Step1Name, #{type := oidc_client_credentials} = InitialTokenConfig) ->
    #{
        endpoint_uri := EndpointURI,
        client_id := ClientId,
        client_secret := ClientSecret,
        scope := Scope,
        ssl := SSLOpts0
    } = InitialTokenConfig,
    Audience = maps:get(audience, InitialTokenConfig, undefined),
    SSLOpts = emqx_connector_lib:to_hackney_tls_client_opts(SSLOpts0),
    #{
        name => Step1Name,
        method => post,
        lifetime => timer:hours(1),
        url => fun(_StepContext) -> EndpointURI end,
        body => fun(_StepContext) ->
            uri_string:compose_query(
                lists:flatten([
                    {<<"grant_type">>, <<"client_credentials">>},
                    {<<"client_id">>, ClientId},
                    {<<"client_secret">>, emqx_secret:unwrap(ClientSecret)},
                    {<<"scope">>, Scope},
                    [{<<"audience">>, Audience} || is_binary(Audience)]
                ])
            )
        end,
        headers => fun(_StepContext) ->
            [{<<"Content-Type">>, <<"application/x-www-form-urlencoded">>}]
        end,
        req_opts => fun(_StepContext) ->
            [{ssl_options, SSLOpts}]
        end,
        extract_result => fun(#{body := RespBody}) ->
            case emqx_utils_json:safe_decode(RespBody) of
                {ok, #{<<"access_token">> := Token}} ->
                    {ok, #{token => Token}};
                Error ->
                    {error, {bad_token_response, Error}}
            end
        end
    }.

stop_worker_and_clear_token(ResourceId, Sup, Tab) ->
    _ = ets:delete(Tab, ResourceId),
    _ = supervisor:terminate_child(Sup, ResourceId),
    _ = supervisor:delete_child(Sup, ResourceId),
    ok.

fmt(FmtStr, Context) ->
    Template = emqx_template:parse(FmtStr),
    iolist_to_binary(emqx_template:render_strict(Template, Context)).

-spec get_authorization_header(auth_state()) -> [{binary(), binary()}].
get_authorization_header(#{} = AuthConfig) ->
    JWT = get_authorization_token(AuthConfig),
    [{<<"Authorization">>, <<"Bearer ", JWT/binary>>}].

get_authorization_token(AuthCtx) ->
    {ok, JWT} = get_authorization_token_safe(AuthCtx),
    JWT.

-spec get_authorization_token_safe(auth_state()) ->
    {ok, binary()}
    | {error, {get_sa_token_failed, term()} | no_wif_token}.
get_authorization_token_safe(#{type := attached_service_account} = AuthConfig) ->
    #{
        sa_server_ref := ServerRef,
        sa_token_table := Tab,
        resource_id := ResId
    } = AuthConfig,
    get_or_refresh_attached_sa_token(ServerRef, Tab, ResId);
get_authorization_token_safe(#{type := service_account_json, jwt_config := JWTConfig}) ->
    JWT = emqx_connector_jwt:ensure_jwt(JWTConfig),
    {ok, JWT};
get_authorization_token_safe(#{type := wif, resource_id := ResourceId, token_table := Tab}) ->
    case ets:lookup(Tab, ResourceId) of
        [?TOKEN_ROW(_, JWT)] ->
            {ok, JWT};
        [] ->
            {error, no_wif_token}
    end.

-spec do_send_requests_sync(
    state(),
    {prepared_request, prepared_request(), request_opts()}
) ->
    {ok, map()} | {error, term()}.
do_send_requests_sync(State, {prepared_request, {Method, Path, Body}, ReqOpts}) ->
    #{
        pool_name := PoolName,
        max_retries := MaxRetries
    } = State,
    #{request_ttl := RequestTTL} = ReqOpts,
    ?tp(
        gcp_pubsub_bridge_do_send_requests,
        #{
            request => {prepared_request, {Method, Path, Body}, ReqOpts},
            query_mode => sync,
            resource_id => PoolName
        }
    ),
    Request = to_ehttpc_request(State, Method, Path, Body),
    Response = ehttpc:request(
        PoolName,
        Method,
        Request,
        RequestTTL,
        MaxRetries
    ),
    handle_response(Response, PoolName, _QueryMode = sync).

-spec do_send_requests_async(
    state(),
    {prepared_request, prepared_request(), request_opts()},
    reply_callback()
) -> {ok, pid()} | {error, no_pool_worker_available}.
do_send_requests_async(
    State, {prepared_request, {Method, Path, Body}, ReqOpts}, ReplyFunAndArgs0
) ->
    #{pool_name := PoolName} = State,
    #{request_ttl := RequestTTL} = ReqOpts,
    ?tp(
        gcp_pubsub_bridge_do_send_requests,
        #{
            request => {prepared_request, {Method, Path, Body}, ReqOpts},
            query_mode => async,
            resource_id => PoolName
        }
    ),
    Request = to_ehttpc_request(State, Method, Path, Body),
    ReplyFunAndArgs =
        case ReplyFunAndArgs0 of
            #{final_reply := ReplyFunAndArgs1} ->
                ReplyFunAndArgs0#{
                    final_reply := {fun ?MODULE:reply_delegator/3, [PoolName, ReplyFunAndArgs1]}
                };
            {_, _} ->
                {fun ?MODULE:reply_delegator/3, [PoolName, ReplyFunAndArgs0]}
        end,
    %% `ehttpc_pool'/`gproc_pool' might return `false' if there are no workers...
    case ehttpc_pool:pick_worker(PoolName) of
        false ->
            {error, no_pool_worker_available};
        Worker ->
            ok = ehttpc:request_async(
                Worker,
                Method,
                Request,
                RequestTTL,
                ReplyFunAndArgs
            ),
            {ok, Worker}
    end.

to_ehttpc_request(State, Method, Path, Body) ->
    #{auth_config := AuthConfig} = State,
    Headers = get_authorization_header(AuthConfig),
    case {Method, Body} of
        {get, <<>>} -> {Path, Headers};
        {delete, <<>>} -> {Path, Headers};
        _ -> {Path, Headers, Body}
    end.

-spec handle_response(term(), resource_id(), sync | async) -> {ok, map()} | {error, term()}.
handle_response(Result, ResourceId, QueryMode) ->
    case Result of
        {error, {shutdown, Reason}} ->
            {error, Reason};
        {error, Reason} when
            Reason =:= econnrefused;
            %% this comes directly from `gun'...
            %% `{closed, "The connection was lost."}`
            element(1, Reason) =:= closed;
            Reason =:= closed;
            Reason =:= closing;
            %% The normal reason happens when the HTTP connection times out before
            %% the request has been fully processed
            Reason =:= normal;
            Reason =:= timeout
        ->
            ?tp(
                gcp_client_request_failed,
                #{
                    reason => Reason,
                    recoverable_error => true,
                    connector => ResourceId
                }
            ),
            ?SLOG_THROTTLE(
                warning,
                ResourceId,
                #{
                    msg => gcp_client_request_failed,
                    reason => Reason,
                    recoverable_error => true,
                    connector => ResourceId
                },
                #{tag => ?TAG}
            ),
            {error, {recoverable_error, Reason}};
        {error, Reason} ->
            {error, Reason};
        {ok, StatusCode, RespHeaders} ->
            ?tp(
                gcp_pubsub_response,
                #{
                    response => Result,
                    query_mode => QueryMode,
                    connector => ResourceId
                }
            ),
            Status = response_status(StatusCode),
            {Status, #{status_code => StatusCode, headers => RespHeaders}};
        {ok, StatusCode, RespHeaders, RespBody} ->
            ?tp(
                gcp_pubsub_response,
                #{
                    response => Result,
                    query_mode => QueryMode,
                    connector => ResourceId
                }
            ),
            Status = response_status(StatusCode),
            {Status, #{status_code => StatusCode, headers => RespHeaders, body => RespBody}}
    end.

response_status(StatusCode) when StatusCode >= 200 andalso StatusCode < 300 ->
    ok;
response_status(_StatusCode) ->
    error.

-spec reply_delegator(
    resource_id(),
    {ReplyFun :: function(), Args :: list()},
    term() | {error, econnrefused | timeout | term()}
) -> ok.
reply_delegator(ResourceId, ReplyFunAndArgs, Response) ->
    Result = handle_response(Response, ResourceId, _QueryMode = async),
    emqx_resource:apply_reply_fun(ReplyFunAndArgs, Result).

-spec do_get_status(state()) -> ok | {error, term()}.
do_get_status(State) ->
    case check_token_exists(State) of
        ok ->
            #{connect_timeout := Timeout, pool_name := PoolName} = State,
            do_get_status_pool(PoolName, Timeout);
        {error, Reason} ->
            {error, Reason}
    end.

do_get_status_pool(ResourceId, Timeout) ->
    case ehttpc:check_pool_integrity(ResourceId) of
        ok ->
            do_get_status_pool1(ResourceId, Timeout);
        {error, Reason} ->
            {error, Reason}
    end.

do_get_status_pool1(ResourceId, Timeout) ->
    Workers = [Worker || {_WorkerName, Worker} <- ehttpc:workers(ResourceId)],
    DoPerWorker =
        fun(Worker) ->
            case ehttpc:health_check(Worker, Timeout) of
                ok ->
                    ok;
                {error, Reason} ->
                    ?SLOG_THROTTLE(
                        error,
                        ResourceId,
                        #{
                            msg => gcp_client_ehttpc_health_check_failed,
                            resource_id => ResourceId,
                            reason => Reason,
                            worker => Worker,
                            wait_time => Timeout
                        },
                        #{tag => ?TAG}
                    ),
                    {error, Reason}
            end
        end,
    try emqx_utils:pmap(DoPerWorker, Workers, Timeout) of
        [_ | _] = Status ->
            Errors = lists:filter(
                fun
                    (ok) -> false;
                    (_) -> true
                end,
                Status
            ),
            case Errors of
                [{error, FirstReason} | _] ->
                    {error, FirstReason};
                [] ->
                    ok
            end;
        [] ->
            {error, no_workers_alive}
    catch
        exit:timeout ->
            {error, timeout}
    end.

check_token_exists(#{auth_config := #{type := wif} = AuthConfig} = _State) ->
    #{token_table := Tab, resource_id := ResourceId} = AuthConfig,
    do_check_token_exists(Tab, ResourceId);
check_token_exists(_State) ->
    ok.

do_check_token_exists(Tab, ResourceId) ->
    case ets:lookup(Tab, ResourceId) of
        [?TOKEN_ROW(ResourceId, _)] ->
            ok;
        [] ->
            Timeout = 10_000,
            emqx_bridge_gcp_pubsub_auth_wif_worker:ensure_token(ResourceId, Timeout)
    end.
