%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_shared_sub_sticky).

%% API
-export([
    start_link/0,
    lookup/1,
    bind/2,
    num_bindings/0
]).

-behaviour(gen_server).
-export([
    init/1,
    handle_call/3,
    handle_cast/2,
    handle_info/2
]).

-define(BINDINGS, emqx_shared_sub_bindings).

-type key() :: {pid(), emqx_types:group(), emqx_types:topic()}.
-type binding() :: {emqx_shared_sub_v2:group_alias(), pid()}.

%% API

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-spec lookup(key()) -> binding() | undefined.
lookup(Key) ->
    ets:lookup_element(?BINDINGS, Key, 2, undefined).

-spec bind(key(), binding()) -> ok.
bind(Key, Binding) ->
    gen_server:call(?MODULE, {bind, Key, Binding}).

-spec num_bindings() -> non_neg_integer() | undefined.
num_bindings() ->
    ets:info(?BINDINGS, size).

%% gen_server

init([]) ->
    ok = emqx_utils_ets:new(?BINDINGS, [protected, ordered_set, {read_concurrency, true}]),
    {ok, #{}}.

handle_call({bind, {Publisher, _, _} = Key, Binding}, _From, Monitors) ->
    NMonitors = ensure_monitor(Publisher, Monitors),
    ets:insert(?BINDINGS, {Key, Binding}),
    {reply, ok, NMonitors}.

handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info({'DOWN', Ref, process, Publisher, _Reason}, Monitors) ->
    case Monitors of
        #{Publisher := Ref} ->
            ets:match_delete(?BINDINGS, {{Publisher, '_', '_'}, '_'}),
            {noreply, maps:remove(Publisher, Monitors)};
        _ ->
            {noreply, Monitors}
    end;
handle_info(_Info, State) ->
    {noreply, State}.

%%

ensure_monitor(Publisher, Monitors) when is_map_key(Publisher, Monitors) ->
    Monitors;
ensure_monitor(Publisher, Monitors) ->
    Monitors#{Publisher => monitor(process, Publisher)}.
