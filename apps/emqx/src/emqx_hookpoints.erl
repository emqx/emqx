%%--------------------------------------------------------------------
%% Copyright (c) 2017-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_hookpoints).

-include("logger.hrl").

-doc """
Return `stop` to end a notification chain.
Any other term continues the chain.
""".
-type callback_result() :: stop | any().

-doc """
Return:
* `{ok, NewAcc}` to continue with `NewAcc`,
* or `{stop, NewAcc}` to end with it,
* or `stop` to end with the current accumulator.
Any other term continues with the current accumulator.
""".
-type fold_callback_result(Acc) :: {stop, Acc} | {ok, Acc} | stop | any().

%% See `emqx_channel:info/2`.
-type chan_info_fn() :: fun((atom() | [atom()] | tuple()) -> term()).

%% See `emqx_session:info/2`.
-type session_info_fn() :: fun((atom() | [atom()] | {atom(), term()}) -> term()).

-export_type([
    fold_callback_result/1,
    callback_result/0,
    chan_info_fn/0,
    session_info_fn/0
]).

-export([
    default_hookpoints/0,
    register_hookpoints/0,
    register_hookpoints/1,
    verify_hookpoint/1,
    registered_hookpoints/0
]).

%%-----------------------------------------------------------------------------
%% Hookpoints
%%-----------------------------------------------------------------------------

-define(MQTT_CLIENT_LIFECYCLE_HOOKPOINTS, [
    'client.connect',
    'client.connack',
    'client.connected',
    'client.disconnected',
    'client.authorize',
    'client.check_authz_complete',
    'client.check_authn_complete',
    'client.authenticate',
    'client.post_authn',
    'client.subscribe',
    'client.unsubscribe',
    'client.timeout',
    'client.handle_info',
    'client.ping',
    'session.created',
    'session.subscribed',
    'session.unsubscribed',
    'session.disconnected',
    'session.resumed',
    'session.discarded',
    'session.takenover',
    'session.terminated',
    'session.save_subopts',
    'message.publish',
    'message.retained_cleanup',
    'message.ingress',
    'message.puback',
    'message.pubrec',
    'message.dropped',
    'message.transformation_failed',
    'schema.validation_failed',
    'message.delivered',
    'message.acked',
    'message.nack',
    'delivery.dropped',
    'delivery.completed',
    'cm.channel.unregistered',
    'channel.limiter_adjustment',
    'session.limiter_adjustment'
]).

-define(MANAGEMENT_HOOKPOINTS, [
    'alarm.activated',
    'alarm.deactivated',
    'tls_handshake.psk_lookup',
    'config.zones_updated',
    'api_actor.pre_create',
    'namespace.delete',
    'namespace.resource_pre_create',
    'schema_registry.serde_updated'
]).

-define(HOOKPOINTS, (?MQTT_CLIENT_LIFECYCLE_HOOKPOINTS ++ ?MANAGEMENT_HOOKPOINTS)).

%% Our template plugin used this hookpoints before its 5.1.0 version,
%% so we keep them here
-define(DEPRECATED_HOOKPOINTS, [
    %% This is a deprecated hookpoint renamed to 'client.authorize'
    'client.check_acl',
    %% Misspelled hookpoint
    'session.takeovered',
    %% Unused specific hookpoint, previously used by emqx_ft
    %% Superseded by 'client.handle_info'
    'client.monitored_process_down'
]).

-type alarm_activated_context() :: #{
    name := emqx_alarm:name(),
    details := map() | list(),
    message := binary(),
    activated_at := integer()
}.
-type alarm_deactivated_context() :: #{
    name := emqx_alarm:name(),
    details := map() | list() | no_details,
    message := binary(),
    activated_at := integer(),
    deactivated_at := integer()
}.
-type transformation_context() :: #{name := binary()}.
-type validation_context() :: #{name := binary()}.

%%-----------------------------------------------------------------------------
%% Callbacks
%%-----------------------------------------------------------------------------

%% These declarations document the arguments and results of one registered callback.
%% See the "Named hooks" section in `emqx_hooks` for the corresponding hook dispatch.
%%
%% * When adding a built-in hookpoint, add its name to the registry above and add
%%   its callback declaration and named hook function in the same change.
%% * When changing a hookpoint, review both specs against the actual callers and
%%   registered callbacks.
%% * For folds, check the initial accumulator, what later callbacks may receive, and
%%   which results end the chain.
%%
%% Each callback can accept extra arguments from `{Module, Function, ExtraArgs}`
%% after the arguments listed here.
%%
%% By default, callbacks are executed in the channel process context.

-callback 'alarm.activated'(alarm_activated_context()) ->
    callback_result().

-callback 'alarm.deactivated'(alarm_deactivated_context()) ->
    callback_result().

%% Return {stop, {error, Reason}} to reject the connection.
-callback 'client.connect'(emqx_types:conninfo(), Props) ->
    fold_callback_result(Props | {error, term()})
when
    Props :: emqx_types:properties().

-callback 'client.connack'(emqx_types:conninfo(), _Reason :: atom(), Props) ->
    fold_callback_result(Props)
when
    Props :: emqx_types:properties().

-callback 'client.connected'(emqx_types:clientinfo(), emqx_types:conninfo()) -> callback_result().

-callback 'client.disconnected'(emqx_types:clientinfo(), _Reason :: atom(), emqx_types:conninfo()) ->
    callback_result().

-callback 'client.authorize'(
    emqx_authz_context:t(),
    emqx_types:pubsub(),
    emqx_types:topic(),
    AuthzResult
) ->
    fold_callback_result(AuthzResult)
when
    AuthzResult :: emqx_access_control:authorize_hook_result().

%% Return {stop, {error, Reason}} to reject the message.
-callback 'message.ingress'(emqx_message_ingress:context(), Msg) ->
    fold_callback_result(Msg | {error, term()})
when
    Msg :: emqx_types:message().

-callback 'client.check_authz_complete'(
    emqx_authz_context:t(),
    emqx_types:pubsub(),
    emqx_types:topic(),
    emqx_access_control:authz_result(),
    _From :: term()
) ->
    callback_result().

-callback 'client.check_authn_complete'(emqx_types:clientinfo(), map()) ->
    callback_result().

-callback 'client.authenticate'(emqx_types:clientinfo(), AuthnResult) ->
    fold_callback_result(AuthnResult)
when
    AuthnResult :: emqx_access_control:authenticate_hook_result().

-type post_authn_context() :: #{
    client_info := emqx_types:clientinfo()
    %% Future-proofing: more input fields (e.g. conninfo) and/or extra output
    %% fields (e.g. log_metadata) may be added without breaking callbacks that
    %% ignore unknown keys.
}.

-export_type([post_authn_context/0]).

%% Return {stop, {error, Reason}} to reject the connection.
-callback 'client.post_authn'(Ctx) ->
    fold_callback_result(Ctx | {error, term()})
when
    Ctx :: post_authn_context().

-callback 'client.subscribe'(emqx_types:clientinfo(), emqx_types:properties(), TopicFilters) ->
    fold_callback_result(TopicFilters)
when
    TopicFilters :: list({emqx_types:topic() | emqx_types:share(), map()}).

-callback 'client.unsubscribe'(emqx_types:clientinfo(), emqx_types:properties(), TopicFilters) ->
    fold_callback_result(TopicFilters)
when
    TopicFilters :: list({emqx_types:topic() | emqx_types:share(), map()}).

%% Channel and session info functions are available in `emqx_hooks:context('client.timeout')`.
-callback 'client.timeout'(
    _TimerReference :: reference(),
    _Msg :: term(),
    Replies
) ->
    fold_callback_result(Replies)
when
    Replies :: emqx_channel:replies().

%% Channel and session info functions are available in `emqx_hooks:context('client.handle_info')`.
-callback 'client.handle_info'(emqx_types:clientinfo(), _Msg :: term(), Replies) ->
    fold_callback_result(Replies)
when
    Replies :: #{deliver := list(emqx_types:deliver()), replies := emqx_channel:replies()}.

-callback 'client.ping'(emqx_types:clientinfo(), emqx_types:conninfo(), Acc) ->
    fold_callback_result(Acc)
when
    Acc :: term().

%% Connection info is available in `conninfo` field of `emqx_hooks:context('session.created')`.
-callback 'session.created'(emqx_types:clientinfo(), _SessionInfo :: emqx_types:infos()) ->
    callback_result().

-callback 'session.subscribed'(
    emqx_types:clientinfo(),
    emqx_types:topic() | emqx_types:share(),
    emqx_types:subopts()
) ->
    callback_result().

-callback 'session.unsubscribed'(
    emqx_types:clientinfo(),
    emqx_types:topic() | emqx_types:share(),
    emqx_types:subopts()
) ->
    callback_result().

-callback 'session.disconnected'(emqx_types:clientinfo(), _SessionInfo :: emqx_types:infos()) ->
    callback_result().

%% Connection info is available in the `conninfo` field of `emqx_hooks:context('session.resumed')`.
-callback 'session.resumed'(emqx_types:clientinfo(), _SessionInfo :: emqx_types:infos()) ->
    callback_result().

-callback 'session.discarded'(emqx_types:clientinfo(), _SessionInfo :: emqx_types:infos()) ->
    callback_result().

-callback 'session.takenover'(emqx_types:clientinfo(), _SessionInfo :: emqx_types:infos()) ->
    callback_result().

-callback 'session.terminated'(
    emqx_types:clientinfo(), _Reason :: atom(), _SessionInfo :: emqx_types:infos()
) -> callback_result().

-callback 'session.save_subopts'(
    #{
        topic_filter := emqx_types:topic() | emqx_types:share()
    },
    SubOpts
) -> fold_callback_result(SubOpts) when
    SubOpts :: #{
        rh => _,
        rap => _,
        nl => _,
        qos => _,
        subid => _,
        _ => _
    }.

%%  Return {stop, Messages} to publish a list and end the chain.
-callback 'message.publish'(Msg) ->
    fold_callback_result(Msg) | {stop, [emqx_types:message()]}
when
    Msg :: emqx_types:message().

%% Cleanup for a retained publish that expired on receipt. Only topic
%% rewrite and retained-message deletion register here.
-callback 'message.retained_cleanup'(Msg) -> fold_callback_result(Msg) when
    Msg :: emqx_types:message().

%% Return {stop, undefined} to skip the automatic QoS 1 PUBACK.
-callback 'message.puback'(
    emqx_types:packet_id(),
    emqx_types:message(),
    emqx_types:publish_routes(),
    ReasonCode
) ->
    fold_callback_result(undefined | ReasonCode)
when
    ReasonCode :: emqx_types:reason_code().

-callback 'message.dropped'(emqx_types:message(), #{node => node()}, _Reason :: atom()) ->
    callback_result().

-callback 'message.pubrec'(
    emqx_types:packet_id(),
    emqx_types:message(),
    emqx_types:publish_routes(),
    emqx_types:reason_code()
) ->
    fold_callback_result(emqx_types:reason_code()).

-callback 'message.transformation_failed'(emqx_types:message(), transformation_context()) ->
    callback_result().

-callback 'schema.validation_failed'(emqx_types:message(), validation_context()) ->
    callback_result().

-callback 'message.delivered'(emqx_types:clientinfo(), Msg) -> fold_callback_result(Msg) when
    Msg :: emqx_types:message().

-callback 'message.acked'(emqx_types:clientinfo(), emqx_types:message()) -> callback_result().

%% `emqx_hooks:context('message.nack')' returns
%% `#{clientinfo := ClientInfo, session_info_fn := session_info_fn()}'.
-callback 'message.nack'(emqx_types:message(), boolean()) ->
    fold_callback_result(boolean()).

-callback 'delivery.dropped'(emqx_types:clientinfo(), emqx_types:message(), _Reason :: atom()) ->
    callback_result().

-callback 'delivery.completed'(emqx_types:message(), #{
    session_birth_time := emqx_utils_calendar:epoch_millisecond(),
    clientid := emqx_types:clientid(),
    reason_code => emqx_types:reason_code()
}) ->
    callback_result().

-callback 'channel.limiter_adjustment'(emqx_types:clientinfo(), Limiter) ->
    fold_callback_result(Limiter)
when
    Limiter :: undefined | emqx_limiter_client:t().

-callback 'session.limiter_adjustment'(emqx_types:clientinfo(), Limiter) ->
    fold_callback_result(Limiter)
when
    Limiter :: emqx_limiter_client:t() | {lazy, emqx_limiter:listener_id()}.

%% NOTE
%% Executed out of channel process context
-callback 'cm.channel.unregistered'(_ChanPid :: pid()) -> callback_result().

%% NOTE
%% Executed out of channel process context
-callback 'tls_handshake.psk_lookup'(emqx_tls_psk:psk_identity(), normal) ->
    fold_callback_result(
        {ok, _SharedSecret :: binary()}
        | {error, term()}
        | normal
    ).

%% NOTE
%% Executed out of channel process context
-callback 'config.zones_updated'(_Old :: emqx_config:config(), _New :: emqx_config:config()) ->
    callback_result().

%% NOTE
%% Executed out of channel process context
-callback 'api_actor.pre_create'(emqx_dashboard_admin:actor_props(), Result) ->
    fold_callback_result(Result)
when
    Result :: ok | {error, term()}.

%% NOTE
%% Executed out of channel process context
%% Implementations must be idempotent.
-callback 'namespace.delete'(emqx_config:namespace()) -> callback_result().

%% NOTE
%% Executed out of channel process context
%% Set the `exists` field to indicate whether the managed namespace exists.
-callback 'namespace.resource_pre_create'(#{namespace := emqx_config:namespace()}, Acc) ->
    fold_callback_result(Acc)
when
    Acc :: #{exists := boolean()}.

%%-----------------------------------------------------------------------------
%% API
%%-----------------------------------------------------------------------------

%% Binary hookpoint names are dynamic and used for bridges
-type registered_hookpoint() :: atom().
-type registered_hookpoint_status() :: valid | deprecated.

-spec default_hookpoints() -> #{registered_hookpoint() => registered_hookpoint_status()}.
default_hookpoints() ->
    maps:merge(
        maps:from_keys(?HOOKPOINTS, valid),
        maps:from_keys(?DEPRECATED_HOOKPOINTS, deprecated)
    ).

-spec register_hookpoints() -> ok.
register_hookpoints() ->
    register_hookpoints(default_hookpoints()).

-spec register_hookpoints(
    [registered_hookpoint()] | #{registered_hookpoint() => registered_hookpoint_status()}
) -> ok.
register_hookpoints(HookPoints) when is_list(HookPoints) ->
    register_hookpoints(maps:from_keys(HookPoints, valid));
register_hookpoints(HookPoints) when is_map(HookPoints) ->
    persistent_term:put(?MODULE, HookPoints).

-spec verify_hookpoint(registered_hookpoint() | binary()) -> ok | no_return().
verify_hookpoint(HookPoint) when is_binary(HookPoint) -> ok;
verify_hookpoint(HookPoint) ->
    case maps:get(HookPoint, registered_hookpoints(), invalid) of
        valid -> ok;
        deprecated -> ?SLOG(warning, #{msg => deprecated_hookpoint, hookpoint => HookPoint});
        invalid -> error({invalid_hookpoint, HookPoint})
    end.

-spec registered_hookpoints() -> #{registered_hookpoint() => registered_hookpoint_status()}.
registered_hookpoints() ->
    persistent_term:get(?MODULE, #{}).
