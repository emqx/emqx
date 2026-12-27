%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_shared_sub_counter).

-moduledoc """
Node-local counters for `round_robin_per_group` dispatch.
Publishers increment counters directly, while the server periodically
reclaims counters for group-topic pairs with no owners.
""".

-include("emqx_shared_sub.hrl").

-export([
    start_link/0,
    init_table/0,
    next_counter/2,
    all/0
]).

-behaviour(gen_server).
-export([
    init/1,
    handle_call/3,
    handle_cast/2,
    handle_info/2
]).

-ifdef(TEST).
-define(INTERVAL, {1000, '±', 100}).
-else.
-define(INTERVAL, {timer:hours(1), '±', timer:minutes(5)}).
-endif.

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-spec init_table() -> ok.
init_table() ->
    emqx_utils_ets:new(?SHARED_SUBS_ROUND_ROBIN_COUNTER, [
        public,
        set,
        {write_concurrency, true}
    ]).

-doc "Return the next counter value for this group and topic filter, starting at zero.".
-spec next_counter(emqx_types:group(), emqx_types:topic()) -> non_neg_integer().
next_counter(G, T) ->
    Key = {G, T},
    ets:update_counter(?SHARED_SUBS_ROUND_ROBIN_COUNTER, Key, 1, {Key, -1}).

-doc "Return the current round-robin counters on this node.".
-spec all() -> #{{emqx_types:group(), emqx_types:topic()} => non_neg_integer()}.
all() ->
    maps:from_list(ets:tab2list(?SHARED_SUBS_ROUND_ROBIN_COUNTER)).

%%

init([]) ->
    {ok, schedule(), hibernate}.

handle_call(_Request, _From, Timer) ->
    {reply, ignored, Timer}.

handle_cast(_Msg, Timer) ->
    {noreply, Timer}.

handle_info({timeout, Timer, collect}, Timer) ->
    ok = ets:foldl(fun collect/2, ok, ?SHARED_SUBS_ROUND_ROBIN_COUNTER),
    {noreply, schedule(), hibernate};
handle_info(_Info, Timer) ->
    {noreply, Timer}.

schedule() ->
    emqx_utils:start_timer(choose_timeout(?INTERVAL), collect).

choose_timeout({Baseline, '±', Jitter}) ->
    Baseline + rand:uniform(Jitter * 2) - Jitter.

collect({{G, T}, _C} = Counter, ok) ->
    case emqx_shared_sub_v2:has_owners(G, T) of
        true ->
            ok;
        false ->
            %% NOTE: Preserve counter if a publisher changes it concurrently.
            ets:delete_object(?SHARED_SUBS_ROUND_ROBIN_COUNTER, Counter),
            ok
    end.
