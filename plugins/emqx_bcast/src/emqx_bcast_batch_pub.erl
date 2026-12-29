%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_bcast_batch_pub).

-export([handle/2]).

-include("emqx_bcast.hrl").
-include_lib("emqx/include/logger.hrl").

handle(Body, RequestId) ->
    ProductKey = maps:get(<<"ProductKey">>, Body, undefined),
    DeviceNames = maps:get(<<"DeviceName">>, Body, undefined),
    MessageContent = maps:get(<<"MessageContent">>, Body, undefined),
    MessageId = maps:get(<<"MessageId">>, Body, undefined),
    Qos = maps:get(<<"Qos">>, Body, 0),
    TopicShortName = maps:get(<<"TopicShortName">>, Body, undefined),
    TopicTemplateName = maps:get(<<"TopicTemplateName">>, Body, undefined),

    maybe
        ok ?=
            validate_input(
                ProductKey,
                DeviceNames,
                MessageContent,
                MessageId,
                Qos,
                TopicShortName,
                TopicTemplateName
            ),
        TTL = emqx_bcast_utils:ttl(),
        Interval = maps:get(<<"MessageExpiryInterval">>, Body, TTL),
        true ?= is_integer(Interval) andalso Interval >= 1 andalso Interval =< TTL,
        {ok, Content} ?= prepare_content(Qos, MessageContent, MessageId),
        TopicTemplate = resolve_topic(TopicTemplateName, TopicShortName, ProductKey),
        case Qos of
            0 ->
                do_qos0(Content, DeviceNames, ProductKey, TopicTemplate, RequestId);
            1 ->
                Expiry = {Interval, is_map_key(<<"MessageExpiryInterval">>, Body)},
                enqueue_request(Content, DeviceNames, ProductKey, TopicTemplate, RequestId, Expiry)
        end
    else
        {error, Code, Msg} ->
            {ok, 400, #{}, emqx_bcast_api:error_response(RequestId, Code, Msg)};
        false ->
            {ok, 400, #{},
                emqx_bcast_api:error_response(
                    RequestId,
                    <<"InvalidMessageExpiryInterval">>,
                    <<"MessageExpiryInterval must be an integer from 1 to msg_ttl in seconds">>
                )}
    end.

%%--------------------------------------------------------------------
%% QoS0: one-shot delivery, no storage, no pending, no retry.
%% Core broadcasts full deliver data to every pull_shard; each pull_shard
%% checks online + subscription and drops otherwise.
%%--------------------------------------------------------------------

do_qos0(#{payload := Payload, api_msg_id := Id}, DeviceNames, ProductKey, TopicTemplate, RequestId) ->
    emqx_bcast_metrics:qos0_in(),
    emqx_bcast_metrics:qos0_targeted(length(DeviceNames)),
    ok = emqx_bcast_pull_server_pool:qos0_broadcast(
        ProductKey, DeviceNames, TopicTemplate, Payload
    ),
    {ok, 200, #{}, emqx_bcast_api:success_response(RequestId, Id)}.

prepare_content(Qos, MessageContent, _MessageId) when MessageContent =/= undefined ->
    maybe
        {ok, Payload} ?= emqx_bcast_utils:decode_base64(MessageContent),
        true ?= byte_size(Payload) =< get_max_message_size_batch(),
        {ok, inline_content(Qos, Payload)}
    else
        false -> {error, <<"MessageTooLarge">>, <<"Message too large">>};
        {error, _} -> {error, <<"InvalidBase64">>, <<"Invalid Base64 encoding">>}
    end;
prepare_content(Qos, undefined, MessageId) ->
    maybe
        {ok, MsgGuid} ?= emqx_bcast_id:resolve_message_id(MessageId),
        {ok, Msg} ?= emqx_bcast_storage:lookup_message(MsgGuid),
        ApiMsgId =
            case Qos of
                0 -> Msg#bcast_message.api_msg_id;
                1 -> MessageId
            end,
        {ok, #{
            payload => Msg#bcast_message.payload,
            hash => Msg#bcast_message.content_hash,
            api_msg_id => ApiMsgId,
            msg_id => MsgGuid,
            can_create => false
        }}
    else
        {error, not_found} ->
            {error, <<"MessageNotFound">>, <<"MessageId not found">>}
    end.

inline_content(0, Payload) ->
    #{payload => Payload, api_msg_id => emqx_bcast_utils:gen_api_uuid()};
inline_content(1, Payload) ->
    Hash = emqx_bcast_utils:sha256(Payload),
    {ApiMsgId, MsgGuid} = resolve_content_ids(Hash),
    #{
        payload => Payload,
        hash => Hash,
        api_msg_id => ApiMsgId,
        msg_id => MsgGuid,
        can_create => true
    }.

resolve_content_ids(Hash) ->
    case emqx_bcast_storage:lookup_message_by_hash(Hash) of
        {ok, #bcast_message{api_msg_id = ExistingApiMsgId, msg_id = ExistingMsgId}} ->
            {ExistingApiMsgId, ExistingMsgId};
        {error, not_found} ->
            emqx_bcast_id:generate_message_id_from_hash(Hash)
    end.

%% Async acceptance: the request is enqueued into the node-local intake
%% queue and the HTTP 200 is returned immediately (SLO: in-memory
%% acceptance; the subscriber's PUBACK is the final confirmation). The
%% promoter then commits it to mria (delivery + message rows, the
%% durability point) and appends the per-device index on the owner core.
%% Entries still queued when a node dies may be lost (by contract);
%% everything committed to mria survives single-node crashes.
%%
%% Every entry carries the content hash's delete epoch as observed at
%% admission; promotion drops entries whose epoch is older than the current
%% one, which is how a Delete Message that already returned success
%% linearizes against requests admitted before it - regardless of how those
%% entries are grouped or ordered at promotion time.
%%
%% Only inline content can recreate a message that disappears before promotion.
enqueue_request(
    #{api_msg_id := ApiMsgId, hash := Hash} = Content,
    DeviceNames,
    ProductKey,
    TopicTemplate,
    RequestId,
    {Interval, Explicit}
) ->
    emqx_bcast_metrics:qos1_in(),
    Did = emqx_bcast_utils:gen_guid(),
    Epoch = emqx_bcast:msg_epoch(Hash),
    maybe
        false ?= emqx_bcast_intake:admission_depth() >= emqx_bcast_intake:queue_limit(),
        ok ?= quota_admit(ProductKey, DeviceNames, Did),
        Now = emqx_bcast_utils:now_sec(),
        ExpiresAt = Now + Interval,
        Entry = Content#{
            epoch => Epoch,
            delivery_id => Did,
            product_key => ProductKey,
            topic_template => TopicTemplate,
            devices => DeviceNames,
            created_at => Now,
            expires_at => ExpiresAt
        },
        {ok, _Seq} ?= emqx_bcast_intake:enqueue(Entry),
        %% The promoter counts wanted deliveries at commit time.
        Response = emqx_bcast_api:success_response(RequestId, ApiMsgId),
        {ok, 200, #{}, with_expiry(Response, Explicit, Interval, ExpiresAt)}
    else
        true ->
            emqx_bcast_metrics:intake_rejected(),
            intake_busy(RequestId, ProductKey, DeviceNames);
        full ->
            _ = emqx_bcast_index_owner:release_admit(ProductKey, DeviceNames, Did),
            intake_busy(RequestId, ProductKey, DeviceNames);
        {error, {quota_exceeded, OverLimit}} ->
            quota_exceeded_response(RequestId, ProductKey, DeviceNames, OverLimit)
    end.

intake_busy(RequestId, ProductKey, DeviceNames) ->
    log_intake_busy(RequestId, ProductKey, DeviceNames),
    {ok, 429, #{},
        emqx_bcast_api:error_response(
            RequestId, <<"Busy">>, <<"Intake queue full, retry later">>, #{}
        )}.

with_expiry(Response, false, _, _) ->
    Response;
with_expiry(Response, true, Interval, ExpiresAt) ->
    Response#{<<"MessageExpiryInterval">> => Interval, <<"ExpiresAt">> => ExpiresAt}.

quota_admit(ProductKey, DeviceNames, Did) ->
    try emqx_bcast_index_owner:admit(ProductKey, DeviceNames, Did) of
        ok ->
            ok;
        {error, {quota_exceeded, _} = Exceeded} ->
            {error, Exceeded};
        _Other ->
            %% Owner not active yet (startup/takeover): degrade to
            %% acceptance; the bounded queue provides the backpressure.
            ok
    catch
        Error:Reason ->
            %% Admission is degraded to plain acceptance on any owner
            %% failure, which silently disables the pending-delivery quota
            %% for this request - log it.
            ?SLOG(error, #{
                msg => "bcast_quota_admit_degraded",
                product_key => ProductKey,
                devices => length(DeviceNames),
                exception => Error,
                reason => Reason
            }),
            ok
    end.

quota_exceeded_response(RequestId, ProductKey, DeviceNames, []) ->
    log_global_quota_exceeded(RequestId, ProductKey, DeviceNames),
    {ok, 429, #{},
        emqx_bcast_api:error_response(
            RequestId, <<"QuotaExceeded">>, <<"Pending delivery quota exceeded">>, #{}
        )};
quota_exceeded_response(RequestId, ProductKey, DeviceNames, OverLimit) ->
    log_device_quota_exceeded(RequestId, ProductKey, DeviceNames, OverLimit),
    {ok, 429, #{},
        emqx_bcast_api:error_response(
            RequestId,
            <<"QuotaExceeded">>,
            <<"Device pending delivery quota exceeded">>,
            #{<<"Devices">> => OverLimit}
        )}.

log_intake_busy(RequestId, ProductKey, DeviceNames) ->
    maybe_log_rate_limit(
        bcast_batch_pub_intake_busy,
        fun(Suppressed) ->
            (rate_limit_fields(RequestId, ProductKey, DeviceNames))#{
                intake_depth => emqx_bcast_intake:admission_depth(),
                suppressed_since_last_log => Suppressed
            }
        end
    ).

log_global_quota_exceeded(RequestId, ProductKey, DeviceNames) ->
    maybe_log_rate_limit(
        bcast_batch_pub_global_quota_exceeded,
        fun(Suppressed) ->
            (rate_limit_fields(RequestId, ProductKey, DeviceNames))#{
                quota => max_pending_deliveries,
                suppressed_since_last_log => Suppressed
            }
        end
    ).

log_device_quota_exceeded(RequestId, ProductKey, DeviceNames, OverLimit) ->
    maybe_log_rate_limit(
        bcast_batch_pub_device_quota_exceeded,
        fun(Suppressed) ->
            (rate_limit_fields(RequestId, ProductKey, DeviceNames))#{
                over_limit_devices => length(OverLimit),
                quota => max_pending_deliveries_per_device,
                suppressed_since_last_log => Suppressed
            }
        end
    ).

rate_limit_fields(RequestId, ProductKey, DeviceNames) ->
    #{
        request_id => RequestId,
        product_key => ProductKey,
        devices => length(DeviceNames)
    }.

maybe_log_rate_limit(Msg, FieldsFun) ->
    case logger:allow(warning, ?MODULE) of
        true ->
            case emqx_bcast_log_throttle:allow(Msg) of
                {true, Suppressed} ->
                    ?SLOG(warning, (FieldsFun(Suppressed))#{msg => Msg});
                false ->
                    ok
            end;
        false ->
            ok
    end.

%%--------------------------------------------------------------------
%% Validation
%%--------------------------------------------------------------------

validate_input(PK, DNs, MC, MI, Qos, ShortName, TemplateName) ->
    case validate_product_key(PK) of
        ok -> validate_input2(DNs, MC, MI, Qos, ShortName, TemplateName);
        Error -> Error
    end.

validate_product_key(PK) when not is_binary(PK) orelse PK =:= <<>> ->
    {error, <<"InvalidProductKey">>, <<"ProductKey is required">>};
validate_product_key(PK) ->
    case contains_any(PK, [<<"/">>, <<"+">>, <<"#">>, <<"$">>]) of
        false -> ok;
        true -> {error, <<"InvalidProductKey">>, <<"ProductKey contains invalid characters">>}
    end.

validate_input2(undefined, _, _, _, _, _) ->
    {error, <<"InvalidDeviceName">>, <<"DeviceName is required">>};
validate_input2(_DeviceNames, undefined, undefined, _Qos, _, _) ->
    {error, <<"MessageIdContentConflict">>, <<"MessageContent or MessageId required">>};
validate_input2(_DeviceNames, _MC, _MI, _Qos, _, _) when _MC =/= undefined, _MI =/= undefined ->
    {error, <<"MessageIdContentConflict">>, <<"Only one of MessageContent or MessageId allowed">>};
validate_input2(_DeviceNames, _MC, _MI, Qos, _, _) when Qos =/= 0, Qos =/= 1 ->
    {error, <<"InvalidQos">>, <<"QoS must be 0 or 1">>};
validate_input2(DeviceNames, _MC, _MI, _Qos, ShortName, TemplateName) when is_list(DeviceNames) ->
    case validate_topic_fields(ShortName, TemplateName) of
        ok ->
            case validate_device_names(DeviceNames) of
                ok ->
                    Max = get_max_device_count(),
                    case length(DeviceNames) > Max of
                        true ->
                            {error, <<"DeviceCountExceeded">>, <<"Too many devices">>};
                        false ->
                            case has_duplicates(DeviceNames) of
                                true ->
                                    {error, <<"DuplicateDeviceName">>,
                                        <<"Duplicate DeviceName entries">>};
                                false ->
                                    ok
                            end
                    end;
                Error ->
                    Error
            end;
        {error, Code, Msg} ->
            {error, Code, Msg}
    end;
validate_input2(_, _, _, _, _, _) ->
    {error, <<"InvalidDeviceName">>, <<"DeviceName must be a list">>}.

%% DeviceName becomes a topic level, so reject wildcards and separators in
%% addition to the non-binary check. An empty list would create a delivery
%% with target_ack_count = 0 that never completes, so reject it too.
validate_device_names([]) ->
    {error, <<"InvalidDeviceName">>, <<"DeviceName must not be empty">>};
validate_device_names(DeviceNames) ->
    case lists:all(fun erlang:is_binary/1, DeviceNames) of
        false ->
            {error, <<"InvalidDeviceName">>, <<"DeviceName entries must be strings">>};
        true ->
            Patterns = binary:compile_pattern([<<"/">>, <<"+">>, <<"#">>, <<"$">>]),
            case
                lists:all(
                    fun(DN) ->
                        not contains_any(DN, Patterns)
                    end,
                    DeviceNames
                )
            of
                true ->
                    ok;
                false ->
                    {error, <<"InvalidDeviceName">>, <<"DeviceName contains invalid characters">>}
            end
    end.

%% TopicShortName is a suffix appended to the delivery topic, so it must not
%% carry topic separators, wildcards or placeholder syntax. TopicTemplateName
%% is a full template: reject wildcards (they would turn the delivery topic
%% into a subscription filter) and any placeholder other than ${productKey}
%% and ${deviceName}, which expand_topic/3 resolves before delivery.
validate_topic_fields(ShortName, TemplateName) ->
    case validate_short_name(ShortName) of
        ok -> validate_template_name(TemplateName);
        Error -> Error
    end.

validate_short_name(undefined) ->
    ok;
validate_short_name(ShortName) when is_binary(ShortName) ->
    case contains_any(ShortName, [<<"/">>, <<"+">>, <<"#">>, <<"$">>, <<"{">>, <<"}">>]) of
        false ->
            ok;
        true ->
            {error, <<"InvalidTopicTemplate">>, <<"TopicShortName contains invalid characters">>}
    end;
validate_short_name(_) ->
    {error, <<"InvalidTopicTemplate">>, <<"TopicShortName must be a string">>}.

validate_template_name(undefined) ->
    ok;
%% An empty template is not "use the configured default" (that is what an
%% absent field means): it is an explicit empty MQTT topic, which the broker
%% rejects, so the request would be accepted and never delivered.
validate_template_name(<<>>) ->
    {error, <<"InvalidTopicTemplate">>, <<"TopicTemplateName must not be empty">>};
validate_template_name(TemplateName) when is_binary(TemplateName) ->
    case contains_any(TemplateName, [<<"+">>, <<"#">>]) of
        false -> validate_placeholders(TemplateName);
        true -> {error, <<"InvalidTopicTemplate">>, <<"TopicTemplateName contains wildcards">>}
    end;
validate_template_name(_) ->
    {error, <<"InvalidTopicTemplate">>, <<"TopicTemplateName must be a string">>}.

%% Byte scan for any of the constant ASCII patterns. Faster than a
%% per-call re:run (which recompiles the pattern every time) and the
%% rejected characters are all single-byte ASCII. Returns true when any
%% pattern occurs; callers must test the BOOLEAN (an earlier version kept
%% kept the old re:run-style nomatch case branches, which rejected every
%% valid product key with InvalidProductKey and broke all BatchPub /
%% RegisterMessage API calls).
contains_any(Bin, Patterns) ->
    binary:match(Bin, Patterns) =/= nomatch.

validate_placeholders(TemplateName) ->
    %% Remove the supported placeholders, then reject any remaining ${...}
    %% syntax (unknown placeholders would silently leak into the topic).
    Rest0 = binary:replace(TemplateName, <<"${productKey}">>, <<>>, [global]),
    Rest = binary:replace(Rest0, <<"${deviceName}">>, <<>>, [global]),
    case binary:match(Rest, <<"${">>) of
        nomatch -> ok;
        _ -> {error, <<"InvalidTopicTemplate">>, <<"TopicTemplateName has invalid placeholders">>}
    end.

resolve_topic(TemplateName, _, _Pk) when TemplateName =/= undefined ->
    TemplateName;
resolve_topic(_, ShortName, Pk) when ShortName =/= undefined ->
    <<"/", Pk/binary, "/${deviceName}/user/", ShortName/binary>>;
resolve_topic(_, _, _Pk) ->
    emqx_bcast_config:get(batch_topic).

has_duplicates(List) ->
    length(lists:usort(List)) =/= length(List).

get_max_device_count() ->
    emqx_bcast_config:get(max_device_count).

get_max_message_size_batch() ->
    emqx_bcast_config:get(max_message_size_batch).
