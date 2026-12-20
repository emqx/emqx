%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.

-module(emqx_srcip_quota_owner).
-behaviour(gen_server).
-include_lib("emqx/include/emqx_cm.hrl").
-export([start_link/0, scan_done/0, count/1, top/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-define(COUNTS, emqx_srcip_quota_counts).

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

scan_done() ->
    ets:info(?COUNTS, owner) =:= whereis(?MODULE) andalso
        ets:info(?COUNTS) =/= undefined andalso
        ets:lookup_element(emqx_srcip_quota_metrics, scan_owner, 2, undefined) =:= whereis(?MODULE).

init([]) ->
    ets:new(?COUNTS, [named_table, protected, {read_concurrency, true}]),
    ets:new(?MODULE, [named_table, private]),
    ok = emqx_srcip_quota:hook(),
    self() ! scan,
    {ok, undefined}.

handle_call({admit, IP}, {Pid, _}, State) ->
    Max = emqx_srcip_quota_config:limit(IP),
    case ets:member(?MODULE, Pid) orelse Max =:= 0 orelse count(IP) < Max of
        true ->
            track(Pid, IP),
            {reply, allow, State};
        false ->
            {reply, emqx_srcip_quota_config:rejection(), State}
    end.

handle_cast({connected, Pid, IP}, State) ->
    track(Pid, IP),
    {noreply, State};
handle_cast({disconnected, Pid}, State) ->
    release(Pid),
    {noreply, State}.

handle_info(scan, State) ->
    Info = #{conn_state => '$3', conninfo => #{peername => {'$2', '_'}, conn_mod => '$4'}},
    Mods = [{'==', '$4', Mod} || Mod <- ?CHAN_CONN_MODULES],
    Live = {'orelse', {'==', '$3', connected}, {'==', '$3', reauthenticating}},
    MS = [{{{'_', '$1'}, Info, '_'}, [Live, list_to_tuple(['orelse' | Mods])], [{{'$1', '$2'}}]}],
    scan(ets:select(?CHAN_INFO_TAB, MS, 256)),
    {noreply, State};
handle_info({scan, Continuation}, State) ->
    scan(ets:select(Continuation)),
    {noreply, State};
handle_info({'DOWN', Ref, process, Pid, _}, State) ->
    case ets:lookup(?MODULE, Pid) of
        [{Pid, Ref, _}] -> release(Pid);
        _ -> ok
    end,
    {noreply, State};
handle_info(_, State) ->
    {noreply, State}.

track(Pid, IP) ->
    case ets:member(?MODULE, Pid) of
        true ->
            ok;
        false ->
            Ref = monitor(process, Pid),
            ets:insert(?MODULE, {Pid, Ref, IP}),
            ets:update_counter(?COUNTS, IP, 1, {IP, 0}),
            ok
    end.

release(Pid) ->
    case ets:take(?MODULE, Pid) of
        [{Pid, Ref, IP}] ->
            demonitor(Ref, [flush]),
            case ets:update_counter(?COUNTS, IP, -1) of
                0 -> ets:delete(?COUNTS, IP);
                _ -> ok
            end;
        [] ->
            ok
    end.

scan('$end_of_table') ->
    ets:insert(emqx_srcip_quota_metrics, {scan_owner, self()});
scan({Rows, Cont}) ->
    lists:foreach(fun({Pid, IP}) -> track(Pid, emqx_srcip_quota_config:normalize(IP)) end, Rows),
    self() ! {scan, Cont}.

count(IP) ->
    ets:lookup_element(?COUNTS, IP, 2, 0).

top(N) ->
    lists:sublist(lists:reverse(lists:keysort(2, ets:tab2list(?COUNTS))), N).
