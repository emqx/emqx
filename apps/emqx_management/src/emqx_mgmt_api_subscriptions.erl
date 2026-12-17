%%--------------------------------------------------------------------
%% Copyright (c) 2020-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_mgmt_api_subscriptions).

-behaviour(minirest_api).

-include_lib("typerefl/include/types.hrl").
-include_lib("emqx/include/emqx.hrl").
-include_lib("emqx/include/emqx_router.hrl").
-include_lib("emqx/include/emqx_mqtt.hrl").
-include_lib("hocon/include/hoconsc.hrl").
-include_lib("emqx_utils/include/emqx_api_key_scopes.hrl").

-export([
    api_spec/0,
    paths/0,
    schema/1,
    fields/1,
    namespace/0
]).

-export([subscriptions/2]).

-export([
    qs2ms/2,
    run_fuzzy_filter/2,
    format/2
]).
-export([scopes/0]).

-define(SUBS_QSCHEMA, [
    {<<"clientid">>, binary},
    {<<"topic">>, binary},
    {<<"share">>, binary},
    {<<"share_group">>, binary},
    {<<"qos">>, integer},
    {<<"match_topic">>, binary}
]).

namespace() ->
    undefined.

api_spec() ->
    emqx_dashboard_swagger:spec(?MODULE, #{check_schema => true}).

scopes() -> ?SCOPE_CONNECTIONS.

paths() ->
    ["/subscriptions"].

schema("/subscriptions") ->
    #{
        'operationId' => subscriptions,
        get => #{
            description => ?DESC(list_subs),
            tags => [<<"Subscriptions">>],
            parameters => parameters(),
            responses => #{
                200 => hoconsc:mk(hoconsc:array(hoconsc:ref(?MODULE, subscription)), #{}),
                400 => emqx_dashboard_swagger:error_codes(
                    ['INVALID_PARAMETER'], ?DESC("invalid_parameter")
                ),
                500 => emqx_dashboard_swagger:error_codes(['NODE_DOWN'], ?DESC("bad_rpc"))
            }
        }
    }.

fields(subscription) ->
    [
        {node, hoconsc:mk(binary(), #{desc => ?DESC("node"), example => <<"emqx@127.0.0.1">>})},
        {topic, hoconsc:mk(binary(), #{desc => ?DESC("topic"), example => <<"testtopic/1">>})},
        {clientid,
            hoconsc:mk(binary(), #{
                desc => ?DESC("clientid"), example => <<"emqx_clientid_xx128cdhfc">>
            })},
        {qos, hoconsc:mk(emqx_schema:qos(), #{desc => ?DESC("qos"), example => 0})},
        {nl, hoconsc:mk(integer(), #{desc => ?DESC("nl"), example => 0})},
        {rap, hoconsc:mk(integer(), #{desc => ?DESC("rap"), example => 0})},
        {rh, hoconsc:mk(integer(), #{desc => ?DESC("rh"), example => 0})},
        {durable, hoconsc:mk(boolean(), #{desc => ?DESC("durable"), example => false})}
    ].

parameters() ->
    [
        hoconsc:ref(emqx_dashboard_swagger, page),
        hoconsc:ref(emqx_dashboard_swagger, limit),
        {
            node,
            hoconsc:mk(binary(), #{
                in => query,
                required => false,
                desc => ?DESC("node_name"),
                example => atom_to_list(node())
            })
        },
        {
            clientid,
            hoconsc:mk(binary(), #{
                in => query,
                required => false,
                desc => ?DESC("client_id")
            })
        },
        {
            qos,
            hoconsc:mk(emqx_schema:qos(), #{
                in => query,
                required => false,
                desc => ?DESC("qos")
            })
        },
        {
            topic,
            hoconsc:mk(binary(), #{
                in => query,
                required => false,
                desc => ?DESC("topic_url_encoding")
            })
        },
        {
            match_topic,
            hoconsc:mk(binary(), #{
                in => query,
                required => false,
                desc => ?DESC("match_topic_url_encoding")
            })
        },
        {
            share_group,
            hoconsc:mk(binary(), #{
                in => query,
                required => false,
                desc => ?DESC("shared_subscription_group_name")
            })
        },
        {
            durable,
            hoconsc:mk(boolean(), #{
                in => query,
                required => false,
                desc => ?DESC("filter_subscriptions_by_durability")
            })
        }
    ].

subscriptions(get, #{query_string := QString}) ->
    Response =
        maybe
            ok ?= check_match_topic(QString),
            do_subscriptions_query(QString)
        end,
    case Response of
        {error, invalid_match_topic} ->
            {400, #{code => <<"INVALID_PARAMETER">>, message => <<"match_topic_invalid">>}};
        {error, page_limit_invalid} ->
            {400, #{code => <<"INVALID_PARAMETER">>, message => <<"page_limit_invalid">>}};
        {error, invalid_query_string_param, {_Key, _Type, _Value} = Reason} ->
            Message = emqx_mgmt_api:format_bad_value_type(Reason),
            {400, #{code => <<"INVALID_PARAMETER">>, message => Message}};
        {error, Node, {badrpc, R}} ->
            Message = list_to_binary(io_lib:format("bad rpc call ~p, Reason ~p", [Node, R])),
            {500, #{code => <<"NODE_DOWN">>, message => Message}};
        Result ->
            {200, Result}
    end.

format(WhichNode, {{Topic, Subscriber}, SubOpts}) ->
    FallbackClientId =
        case is_binary(Subscriber) of
            true ->
                Subscriber;
            false ->
                %% e.g.: could be a pid...
                null
        end,
    maps:merge(
        #{
            topic => emqx_topic:maybe_format_share(Topic),
            clientid => maps:get(subid, SubOpts, FallbackClientId),
            node => convert_null(WhichNode),
            durable => false
        },
        maps:with([qos, nl, rap, rh, durable], SubOpts)
    ).

%%--------------------------------------------------------------------
%% Internal functions
%%--------------------------------------------------------------------

convert_null(undefined) -> null;
convert_null(Val) -> Val.

check_match_topic(#{<<"match_topic">> := MatchTopic}) ->
    try emqx_topic:parse(MatchTopic) of
        {#share{}, _} -> {error, invalid_match_topic};
        _ -> ok
    catch
        error:{invalid_topic_filter, _} ->
            {error, invalid_match_topic}
    end;
check_match_topic(_) ->
    ok.

%% A node name that is not an existing atom names no cluster node.
check_node(#{<<"node">> := Node}) ->
    case emqx_utils:safe_to_existing_atom(Node) of
        {ok, _} -> ok;
        {error, _} -> {error, invalid_query_string_param, {<<"node">>, atom, Node}}
    end;
check_node(_) ->
    ok.

do_subscriptions_query(QString0) ->
    {IsDurable, QString} = maps:take(
        <<"durable">>, maps:merge(#{<<"durable">> => undefined}, QString0)
    ),
    %% Only the in-memory query reads the `node' filter, so only its paths check it.
    case emqx_persistent_message:is_persistence_enabled() andalso IsDurable of
        false ->
            maybe
                ok ?= check_node(QString),
                do_subscriptions_query_mem(QString)
            end;
        true ->
            do_subscriptions_query_persistent(QString);
        undefined ->
            maybe
                ok ?= check_node(QString),
                merge_queries(
                    QString,
                    fun do_subscriptions_query_mem/1,
                    fun do_subscriptions_query_persistent/1
                )
            end
    end.

do_subscriptions_query_mem(QString) ->
    Options = #{accumulate_rows_on_node => true},
    case maps:get(<<"node">>, QString, undefined) of
        undefined ->
            emqx_mgmt_api:cluster_query(
                ?SUBOPTION,
                QString,
                ?SUBS_QSCHEMA,
                fun ?MODULE:qs2ms/2,
                fun ?MODULE:format/2,
                Options
            );
        Node0 ->
            case emqx_utils:safe_to_existing_atom(Node0) of
                {ok, Node1} ->
                    emqx_mgmt_api:node_query(
                        Node1,
                        ?SUBOPTION,
                        QString,
                        ?SUBS_QSCHEMA,
                        fun ?MODULE:qs2ms/2,
                        fun ?MODULE:format/2,
                        Options
                    );
                {error, _} ->
                    {error, Node0, {badrpc, <<"invalid node">>}}
            end
    end.

do_subscriptions_query_persistent(#{<<"page">> := Page, <<"limit">> := Limit} = QString) ->
    Stream0 = emqx_utils_stream:ets(
        %% FIXME
        fun
            (undefined) ->
                {[], emqx_persistent_session_ds_state:make_subscription_iterator()};
            (It) ->
                emqx_persistent_session_ds_state:subscription_iterator_next(It, _ReadAhead = 20)
        end
    ),
    SubMap = fun enrich_dssub/1,
    SubPred = fun(Sub) ->
        Sub =/= undefined andalso dssub_durable(Sub) andalso
            compare_optional(<<"topic">>, QString, fun dssub_topic/1, Sub) andalso
            compare_optional(<<"clientid">>, QString, fun dssub_session_id/1, Sub) andalso
            compare_optional(<<"qos">>, QString, fun dssub_qos/1, Sub) andalso
            compare_optional(<<"share_group">>, QString, fun dssub_group/1, Sub) andalso
            compare_match_topic_optional(<<"match_topic">>, QString, fun dssub_topic/1, Sub)
    end,
    NDropped = (Page - 1) * Limit,
    Stream1 = emqx_utils_stream:filter(SubPred, emqx_utils_stream:map(SubMap, Stream0)),
    Stream2 = emqx_utils_stream:drop(NDropped, Stream1),
    {DSSubs, Stream} = consume_n(Limit, Stream2),
    Subscriptions = [dssub_to_subscription(S) || S <- DSSubs],
    %% NOTE
    %% We have `emqx_persistent_session_ds_state:total_subscriptions_count/0` but it's
    %% too expensive for now, because it essentially is a full-scan. There is also
    %% `emqx_persistent_session_bookkeeper:get_subscription_count/0` but it lags behind
    %% on the other hand, and that breaks few assumptions. Thus, API clients have to do
    %% w/o `count` here, even when there's no filtering.
    Meta = #{
        limit => Limit,
        page => Page,
        hasnext => Stream =/= []
    },
    #{
        meta => Meta,
        data => Subscriptions
    }.

dssub_session_id({SessionID, _Topic, _Sub}) ->
    SessionID.

dssub_topic({_SessionID, #share{topic = Topic}, _Sub}) ->
    Topic;
dssub_topic({_SessionID, Topic, _Sub}) ->
    Topic.

dssub_group({_SessionID, #share{group = Group}, _Sub}) ->
    Group;
dssub_group({_SessionID, _Topic, _Sub}) ->
    undefined.

dssub_subopts({_SessionID, _Topic, Sub}) ->
    maps:get(subopts, Sub, #{}).

dssub_qos(DSSub) ->
    maps:get(qos, dssub_subopts(DSSub), undefined).

dssub_durable({_SessionID, _Topic, Sub}) ->
    maps:get(mode, Sub, durable) =:= durable.

dssub_to_subscription(DSSub = {SessionID, Topic, _}) ->
    Sub = #{
        topic => emqx_topic:maybe_format_share(Topic),
        clientid => SessionID,
        node => all,
        durable => true
    },
    case dssub_subopts(DSSub) of
        #{qos := Qos, nl := Nl, rh := Rh, rap := Rap} ->
            Sub#{
                qos => Qos,
                nl => Nl,
                rh => Rh,
                rap => Rap
            };
        undefined ->
            Sub
    end.

enrich_dssub({SessionID, Topic}) ->
    %% TODO: Suboptimal, especially with DS-backed session storage.
    case emqx_persistent_session_ds:get_client_subscription(SessionID, Topic) of
        Subscription = #{} ->
            {SessionID, Topic, Subscription};
        undefined ->
            undefined
    end.

compare_optional(QField, Query, AccessF, DSSub) ->
    case Query of
        #{QField := Expected} ->
            AccessF(DSSub) =:= Expected;
        _ ->
            true
    end.

compare_match_topic_optional(QField, Query, AccessF, DSSub) ->
    case Query of
        #{QField := TopicFilter} ->
            Topic = AccessF(DSSub),
            emqx_topic:match(Topic, TopicFilter);
        _ ->
            true
    end.

%% @doc Consume the stream until encountered N elements.
-spec consume_n(non_neg_integer(), emqx_utils_stream:stream(T)) ->
    {[T], emqx_utils_stream:stream(T) | []}.
consume_n(N, S) ->
    consume_n(N, S, []).

consume_n(_N, [], Acc) ->
    {lists:reverse(Acc), []};
consume_n(0, S, Acc) ->
    case emqx_utils_stream:next(S) of
        [] ->
            {lists:reverse(Acc), []};
        _ ->
            {lists:reverse(Acc), S}
    end;
consume_n(N, S0, Acc) ->
    case emqx_utils_stream:next(S0) of
        [] ->
            consume_n(N, [], Acc);
        [Elem | S] ->
            consume_n(N - 1, S, [Elem | Acc])
    end.

%% @private This function merges paginated results from two sources.
%%
%% Note: this implementation is far from ideal: `count' for the
%% queries may be missing, it may be larger than the actual number of
%% elements. This may lead to empty pages that can confuse the user.
%%
%% Not much can be done to mitigate that, though: since the count may
%% be incorrect, we cannot run simple math to determine when one
%% stream begins and another ends: it requires actual iteration.
%%
%% Ideally, the dashboard must be split between durable and mem
%% subscriptions, and this function should be removed for good.
merge_queries(QString0, Q1, Q2) ->
    maybe
        {ok, C1} ?= resp_count(QString0, Q1),
        {ok, C2} ?= resp_count(QString0, Q2),
        merge_queries(QString0, Q1, Q2, C1, C2)
    end.

merge_queries(QString0, Q1, Q2, C1, C2) ->
    #{<<"limit">> := Limit, <<"page">> := Page} = QString0,
    Meta =
        case is_number(C1) andalso is_number(C2) of
            true ->
                #{
                    count => C1 + C2,
                    limit => Limit,
                    page => Page
                };
            false ->
                #{
                    limit => Limit,
                    page => Page
                }
        end,
    case {C1, C2} of
        {_, 0} ->
            %% The second query is empty. Just return the result of Q1 as usual:
            Q1(QString0);
        {0, _} ->
            %% The first query is empty. Just return the result of Q2 as usual:
            Q2(QString0);
        _ when is_number(C1) ->
            %% Both queries are potentially non-empty, but we at least
            %% have the page number for the first query. We try to
            %% stich the pages together and thus respect the limit
            %% (except for the page where the results switch from Q1
            %% to Q2).

            %% Page where data from the second query is estimated to
            %% begin:
            Q2Page = ceil(C1 / Limit),
            case Page =< Q2Page of
                true ->
                    %% `Q1' can return an RPC error; it is returned as is.
                    maybe
                        #{data := Data1, meta := #{hasnext := HN1}} ?= Q1(QString0),
                        maybe_fetch_from_second_query(#{
                            rows1 => Data1,
                            limit => Limit,
                            hasnext1 => HN1,
                            meta => Meta,
                            count2 => C2,
                            query2 => Q2,
                            query_string => QString0
                        })
                    end;
                false ->
                    QString = QString0#{<<"page">> => Page - Q2Page},
                    #{data := Data, meta := #{hasnext := HN}} = Q2(QString),
                    #{data => Data, meta => Meta#{hasnext => HN}}
            end;
        _ ->
            %% We don't know how many items is there in the first
            %% query, and the second query is not empty (this includes
            %% the case where `C2' is `undefined'). Best we can do is
            %% to interleave the queries. This may produce less
            %% results per page than `Limit'.
            QString = QString0#{<<"limit">> => ceil(Limit / 2)},
            maybe
                #{data := D1, meta := #{hasnext := HN1}} ?= Q1(QString),
                #{data := D2, meta := #{hasnext := HN2}} = Q2(QString),
                #{
                    meta => Meta#{hasnext => HN1 or HN2},
                    data => D1 ++ D2
                }
            end
    end.

maybe_fetch_from_second_query(Params) ->
    #{
        rows1 := Data1,
        limit := Limit,
        hasnext1 := HN1,
        meta := Meta,
        count2 := C2,
        query2 := Q2,
        query_string := QString0
    } = Params,
    NumRows1 = length(Data1),
    {Data, HN} =
        case (NumRows1 >= Limit) orelse HN1 of
            true ->
                {Data1, HN1 orelse C2 > 0};
            false ->
                #{data := Data2, meta := #{hasnext := HN2}} =
                    Q2(QString0#{<<"limit">> := Limit - NumRows1}),
                {Data1 ++ Data2, HN2}
        end,
    #{
        data => Data,
        meta => Meta#{hasnext => HN}
    }.

%% Returns the error of the query, such as an RPC error, as is.
resp_count(Query, QFun) ->
    case QFun(Query#{<<"limit">> => 1, <<"page">> => 1}) of
        #{meta := Meta} -> {ok, maps:get(count, Meta, undefined)};
        Error -> Error
    end.

%%--------------------------------------------------------------------
%% QueryString to MatchSpec (mem sessions)
%%--------------------------------------------------------------------

-spec qs2ms(atom(), {list(), list()}) -> emqx_mgmt_api:match_spec_and_filter().
qs2ms(_Tab, {Qs, Fuzzy}) ->
    #{match_spec => gen_match_spec(Qs), fuzzy_fun => fuzzy_filter_fun(Fuzzy)}.

gen_match_spec(Qs) ->
    MtchHead = gen_match_spec(Qs, {{'_', '_'}, #{}}),
    [{MtchHead, [], ['$_']}].

gen_match_spec([], MtchHead) ->
    MtchHead;
gen_match_spec([{Key, '=:=', Value} | More], MtchHead) ->
    gen_match_spec(More, update_ms(Key, Value, MtchHead)).

update_ms(clientid, X, {{Topic, Pid}, Opts}) ->
    {{Topic, Pid}, Opts#{subid => X}};
update_ms(topic, X, {{Topic, Pid}, Opts}) when
    is_record(Topic, share)
->
    %% NOTE: Equivalent to `#share{group = '_', topic = X}`, but dialyzer is happy.
    Share = setelement(#share.group, #share{group = <<>>, topic = X}, '_'),
    {{Share, Pid}, Opts};
update_ms(topic, X, {{Topic, Pid}, Opts}) when
    is_binary(Topic) orelse Topic =:= '_'
->
    {{X, Pid}, Opts};
update_ms(share_group, X, {{Topic, Pid}, Opts}) when
    not is_record(Topic, share)
->
    Share = #share{group = X, topic = Topic},
    {{Share, Pid}, Opts};
update_ms(qos, X, {{Topic, Pid}, Opts}) ->
    {{Topic, Pid}, Opts#{qos => X}}.

fuzzy_filter_fun([]) ->
    undefined;
fuzzy_filter_fun(Fuzzy) ->
    {fun ?MODULE:run_fuzzy_filter/2, [Fuzzy]}.

run_fuzzy_filter(_, []) ->
    true;
run_fuzzy_filter(E = {{SubedTopic, _}, _}, [{topic, match, TopicFilter} | Fuzzy]) ->
    emqx_topic:match(SubedTopic, TopicFilter) andalso run_fuzzy_filter(E, Fuzzy).
