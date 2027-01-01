%%--------------------------------------------------------------------
%% Copyright (c) 2020-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%
%% Licensed under the Apache License, Version 2.0 (the "License");
%% you may not use this file except in compliance with the License.
%% You may obtain a copy of the License at
%%
%%     http://www.apache.org/licenses/LICENSE-2.0
%%
%% Unless required by applicable law or agreed to in writing, software
%% distributed under the License is distributed on an "AS IS" BASIS,
%% WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
%% See the License for the specific language governing permissions and
%% limitations under the License.
%%--------------------------------------------------------------------

-module(emqx_mgmt_api_lib_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("emqx/include/http_api.hrl").
-include_lib("eunit/include/eunit.hrl").

-define(DUMMY, dummy_module).

all() -> emqx_common_test_helpers:all(?MODULE).

init_per_suite(Config) ->
    Apps = emqx_cth_suite:start([emqx], #{work_dir => emqx_cth_suite:work_dir(Config)}),
    [{apps, Apps} | Config].

end_per_suite(Config) ->
    emqx_cth_suite:stop(proplists:get_value(apps, Config)).

init_per_testcase(_Case, Config) ->
    meck:new(?DUMMY, [non_strict]),
    meck:expect(?DUMMY, expect_not_called, 1, fun(Node) -> throw({blow_this_up, Node}) end),
    meck:expect(?DUMMY, expect_success, 1, {ok, success}),
    meck:expect(?DUMMY, expect_error, 1, {error, error}),
    Config.

end_per_testcase(_Case, _Config) ->
    meck:unload(?DUMMY).

t_with_node(_) ->
    test_with(fun emqx_mgmt_api_lib:with_node/2, [<<"all">>]).

t_with_node_or_cluster(_) ->
    test_with(fun emqx_mgmt_api_lib:with_node_or_cluster/2, []),
    meck:reset(?DUMMY),
    ?assertEqual(
        ?OK(success),
        emqx_mgmt_api_lib:with_node_or_cluster(
            <<"all">>,
            fun ?DUMMY:expect_success/1
        )
    ),
    ?assertMatch([{_, {?DUMMY, expect_success, [all]}, {ok, success}}], meck:history(?DUMMY)).

-doc "Check node selection and the responses for a node outside the cluster.".
t_node_parameters(_) ->
    Node = 'ct_peer@127.0.0.1',
    Name = atom_to_binary(Node),
    Session = trace:session_create(?MODULE, self(), []),
    try
        Kernel = whereis(net_kernel),
        1 = trace:process(Session, Kernel, true, [call]),
        1 = trace:function(Session, {inet_tcp_dist, setup, 5}, true, []),
        Invite = #{bindings => #{node => Name}, body => #{}},
        ?assertMatch({400, _}, emqx_mgmt_api_cluster:invite_node(put, Invite)),
        ?assertMatch([_ | _], connection_attempts(Session, Kernel, Node)),
        Attempts = fun() -> connection_attempts(Session, Kernel, Node) end,
        check_node_requests(Node, Attempts)
    after
        trace:session_destroy(Session)
    end.

check_node_requests(Node, Attempts) ->
    Name = atom_to_binary(Node),
    Local = atom_to_binary(node()),
    ?assertMatch(
        {200, [#{node := _}]},
        emqx_mgmt_api_metrics:metrics(get, #{query_string => #{<<"node">> => Local}})
    ),
    meck:new(emqx_gateway, [passthrough]),
    try
        meck:expect(emqx_gateway, lookup, fun(stomp) -> #{} end),
        Results = [{Id, catch Request(), Attempts()} || {Id, Request} <- node_requests(Name)],
        ?assertEqual(expected_responses(Name), Results),
        check_stopped_member(Node, Attempts)
    after
        meck:unload(emqx_gateway)
    end.

check_stopped_member(Node, Attempts) ->
    ?assertNot(lists:member(Node, emqx:running_nodes())),
    meck:new(emqx, [passthrough]),
    try
        meck:expect(emqx, cluster_nodes, fun
            (all) -> [Node | meck:passthrough([all])];
            (Type) -> meck:passthrough([Type])
        end),
        Name = atom_to_binary(Node),
        Expected = expected_responses(Name),
        lists:foreach(
            fun({Id, Request}) ->
                {Id, Response, []} = lists:keyfind(Id, 1, Expected),
                ?assertEqual(stopped_response(Id, Response), Request(), Id),
                ?assertMatch([_ | _], Attempts(), Id)
            end,
            node_requests(Name)
        )
    after
        meck:unload(emqx)
    end.

stopped_response(Id, _) when Id =:= delete; Id =:= configs ->
    {500, 'INTERNAL_ERROR', <<"Node unavailable">>};
stopped_response(_Id, Response) ->
    Response.

connection_attempts(Session, Kernel, Node) ->
    Ref = trace:delivered(Session, Kernel),
    receive
        {trace_delivered, Kernel, Ref} -> ok
    end,
    collect_attempts(Node).

collect_attempts(Node) ->
    receive
        {trace, _, call, {inet_tcp_dist, setup, [Node | _]}} -> [Node | collect_attempts(Node)]
    after 0 ->
        []
    end.

node_requests(Name) ->
    Query = #{query_string => #{<<"node">> => Name}},
    Gateway = Query#{bindings => #{name => stomp}},
    Message = #{bindings => #{node => Name, msgid => emqx_guid:to_hexstr(emqx_guid:gen())}},
    File = #{query_string => #{<<"node">> => Name, <<"fileref">> => <<"file">>}},
    Local = #{bindings => #{node => atom_to_binary(node())}},
    [
        {configs, fun() ->
            Req = #{headers => #{}, query_string => #{<<"node">> => binary_to_existing_atom(Name)}},
            emqx_mgmt_api_configs:configs(get, Req, #{})
        end},
        {clients, fun() -> emqx_mgmt_api_clients:clients(get, Query) end},
        {subscriptions, fun() -> emqx_mgmt_api_subscriptions:subscriptions(get, Query) end},
        {gateway, fun() -> emqx_gateway_api_clients:clients(get, Gateway) end},
        {metrics, fun() -> emqx_mgmt_api_metrics:metrics(get, Query) end},
        {read, fun() -> emqx_delayed_api:delayed_message(get, Message) end},
        {delete, fun() -> emqx_delayed_api:delayed_message(delete, Message) end},
        {download, fun() -> emqx_ft_storage_exporter_fs_api:'/file_transfer/file'(get, File) end},
        {rebalance, fun() ->
            emqx_node_rebalance_api:'/load_rebalance/:node/start'(
                post, Local#{body => #{<<"nodes">> => [Name]}}
            )
        end},
        {evacuation, fun() ->
            emqx_node_rebalance_api:'/load_rebalance/:node/evacuation/start'(
                post, Local#{body => #{<<"migrate_to">> => [Name]}}
            )
        end}
    ].

expected_responses(Name) ->
    Node = binary_to_existing_atom(Name),
    Down = fun(Reason) ->
        Msg = iolist_to_binary(io_lib:format("bad rpc call ~p, Reason ~p", [Node, Reason])),
        {500, #{code => <<"NODE_DOWN">>, message => Msg}}
    end,
    Delayed =
        {400, #{
            code => 'INVALID_NODE', message => <<"The node name ", Name/binary, " is invalid">>
        }},
    File = {503, #{code => 'SERVICE_UNAVAILABLE', message => <<"Service unavailable">>}},
    BadNodes = iolist_to_binary(io_lib:format("Nodes unavailable: ~p", [[Node]])),
    Rebalance = {400, #{code => 'NOT_FOUND', message => BadNodes}},
    [
        {configs, {500, 'INTERNAL_ERROR', <<"Node not found">>}, []},
        {clients, Down(nodedown), []},
        {subscriptions, Down(nodedown), []},
        {gateway, Down({badrpc, nodedown}), []},
        {metrics, {200, []}, []},
        {read, Delayed, []},
        {delete, {500, 'INTERNAL_ERROR', <<"Node not found">>}, []},
        {download, File, []},
        {rebalance, Rebalance, []},
        {evacuation, Rebalance, []}
    ].

%% helpers
test_with(TestFun, ExtraBadNodes) ->
    % make sure this is an atom
    'unknownnode@unknownnohost',
    BadNodes =
        [
            <<"undefined">>,
            <<"this_should_not_be_an_atom">>,
            <<"unknownnode@unknownnohost">>
        ] ++ ExtraBadNodes,
    [ensure_not_found(TestFun(N, fun ?DUMMY:expect_not_called/1)) || N <- BadNodes],
    ensure_not_called(?DUMMY, expect_not_called),
    ensure_not_existing_atom(<<"this_should_not_be_an_atom">>),

    GoodNode = node(),

    ?assertEqual(
        ?OK(success),
        TestFun(GoodNode, fun ?DUMMY:expect_success/1)
    ),

    ?assertEqual(
        ?BAD_REQUEST(error),
        TestFun(GoodNode, fun ?DUMMY:expect_error/1)
    ),
    ok.

ensure_not_found(Result) ->
    ?assertMatch({404, _}, Result).

ensure_not_called(Mod, Fun) ->
    ?assert(not meck:called(Mod, Fun, '_')).

ensure_not_existing_atom(Bin) ->
    try binary_to_existing_atom(Bin) of
        _ -> throw(is_atom)
    catch
        error:badarg ->
            ok
    end.
