%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_agent_tool_helpers).

-include_lib("emqx/include/emqx_mqtt.hrl").

-export([cap_response/1, format_error/1, publish_reply/4, error_response/1, unwrap_union/1]).
-export([publisher/2]).

-doc "Keep the original caller when a messaging tool sends another agent request.".
-spec publisher(binary(), map()) -> atom() | binary().
publisher(<<"$sess/in/", _/binary>>, #{from := From}) ->
    From;
publisher(<<"$cap/", _/binary>> = Topic, #{from := From} = Request) ->
    case emqx_agent_topics:parse_cap_request_topic(Topic) of
        {ok, _, _, _} -> From;
        error -> publisher_arg(Request)
    end;
publisher(_Topic, Request) ->
    publisher_arg(Request).

publisher_arg(#{<<"args">> := Args}) ->
    maps:get(<<"from">>, Args, <<>>).

%% Copies correlation fields from an invoke Request into a reply skeleton.
%%
%% Fields forwarded: req_id (required), trace_id, iid, sid (optional, default undefined).
%% The caller merges the returned map with tool-specific fields.
%% Converts a service-layer error term to a human-readable binary for the LLM.
-spec format_error(term()) -> binary().
format_error(#{field_name := F, reason := R}) ->
    iolist_to_binary(io_lib:format("invalid field '~s': ~p", [F, R]));
format_error(#{field_name := F, expected := E}) ->
    iolist_to_binary(io_lib:format("unknown value for '~s', expected one of: ~p", [F, E]));
format_error({missing_field, F}) when is_binary(F) ->
    <<"missing required field: ", F/binary>>;
format_error({missing_field, F}) when is_atom(F) ->
    <<"missing required field: ", (atom_to_binary(F, utf8))/binary>>;
format_error({missing_tools, Refs}) when is_list(Refs) ->
    iolist_to_binary(["missing referenced tools: ", lists:join(", ", Refs)]);
format_error(Reason) ->
    iolist_to_binary(io_lib:format("~p", [Reason])).

error_response(Reason) ->
    #{<<"status">> => <<"error">>, <<"reason">> => format_error(Reason)}.

%% Publish a unary tool reply to the caller's response topic.
-spec publish_reply(binary(), binary(), map(), map()) -> ok.
publish_reply(Type, ToolId, Request, Data) ->
    #{from := From, <<"req_id">> := ReqId} = Request,
    Reply = correlation(
        Request,
        #{
            <<"tool">> => #{<<"type">> => Type, <<"id">> => ToolId},
            <<"response">> => Data
        }
    ),
    ReplyTopic = emqx_agent_topics:cap_response_topic(Type, ToolId, From, ReqId),
    Msg = emqx_message:make(ToolId, ?QOS_0, ReplyTopic, emqx_utils_json:encode(Reply)),
    _ = emqx_broker:publish(Msg),
    ok.

-spec cap_response(map()) -> map().
cap_response(Frame) ->
    maps:get(<<"response">>, Frame, #{}).

unwrap_union(Map) when is_map(Map), map_size(Map) =:= 1 ->
    case maps:to_list(Map) of
        [{Key, Value}] when is_binary(Key), is_map(Value) -> Value;
        _ -> Map
    end;
unwrap_union(Value) ->
    Value.

-spec correlation(_Request :: map(), _Reply :: map()) -> map().
correlation(Request, Reply) ->
    maps:merge(
        #{
            <<"req_id">> => maps:get(<<"req_id">>, Request),
            <<"trace_id">> => maps:get(<<"trace_id">>, Request, undefined),
            <<"iid">> => maps:get(<<"iid">>, Request, undefined),
            <<"sid">> => maps:get(<<"sid">>, Request, undefined)
        },
        Reply
    ).
