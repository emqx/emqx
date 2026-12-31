%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_authn_argon2id_limiter).

-moduledoc """
Limits how many Argon2id jobs run at the same time on this node.

Each job allocates several MiB of memory outside of the Erlang VM and keeps a dirty CPU scheduler
busy. A caller waits here until a slot is free.

Each job runs in its own process, not in the caller. A dirty NIF continues to run after its process
is killed, but the monitors of that process fire at once. If the caller ran the job, a killed caller
would free its slot while the job still uses the memory. The job process is not known outside of
this module, so its exit means that the job is done.

A caller that dies while it waits leaves the queue. Jobs without a time limit go first: these are
new hashes for the user management, which runs one of them at a time and blocks configuration
changes of the authentication while it waits.
""".

-behaviour(gen_server).

-export([
    start_link/0,
    run/2
]).

-export([
    init/1,
    handle_call/3,
    handle_cast/2,
    handle_info/2
]).

-ifdef(TEST).
-export([info/0]).
-endif.

-define(PRIO_NO_TIMEOUT, 0).
-define(PRIO_TIMEOUT, 1).

-type job() :: fun(() -> term()).

-record(run, {job :: job(), timeout :: timeout()}).
-record(expired, {key}).

%%------------------------------------------------------------------------------
%% API
%%------------------------------------------------------------------------------

-spec start_link() -> gen_server:start_ret().
start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-doc """
Runs a job when a slot is free. `WaitTimeout` limits the time in the queue, not the time that the
job takes.
""".
-spec run(job(), timeout()) -> {ok, term()} | {error, server_busy | term()}.
run(Job, WaitTimeout) ->
    try
        gen_server:call(?MODULE, #run{job = Job, timeout = WaitTimeout}, infinity)
    catch
        exit:_ -> {error, argon2id_limiter_down}
    end.

-ifdef(TEST).
info() ->
    #{waiting := Waiting, running := Running} = sys:get_state(?MODULE),
    #{waiting => gb_trees:size(Waiting), running => map_size(Running)}.
-endif.

%%------------------------------------------------------------------------------
%% gen_server callbacks
%%------------------------------------------------------------------------------

init([]) ->
    {ok, #{waiting => gb_trees:empty(), running => #{}}}.

handle_call(#run{} = Run, From, State) ->
    {noreply, start_jobs(enqueue(Run, From, State))};
handle_call(_Call, _From, State) ->
    {reply, {error, unknown_call}, State}.

handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info({job_down, MRef, process, _Pid, Reason}, #{running := Running0} = State) ->
    {From, Running} = maps:take(MRef, Running0),
    %% The job process replies before a normal exit.
    Reason =:= normal orelse gen_server:reply(From, {error, argon2id_job_killed}),
    {noreply, start_jobs(State#{running := Running})};
handle_info({{caller_down, Key}, _MRef, process, _Pid, _Reason}, State) ->
    {_, NState} = take_waiting(Key, State),
    {noreply, start_jobs(NState)};
handle_info(#expired{key = Key}, State) ->
    case take_waiting(Key, State) of
        {undefined, NState} ->
            {noreply, NState};
        {#{from := From}, NState} ->
            gen_server:reply(From, {error, server_busy}),
            {noreply, start_jobs(NState)}
    end;
handle_info(_Info, State) ->
    {noreply, State}.

%%------------------------------------------------------------------------------
%% Internal functions
%%------------------------------------------------------------------------------

enqueue(#run{job = Job, timeout = Timeout}, {Pid, _} = From, #{waiting := Waiting} = State) ->
    Key = {priority(Timeout), erlang:unique_integer([monotonic])},
    Waiter = #{
        from => From,
        job => Job,
        timer => start_timer(Timeout, Key),
        monitor => erlang:monitor(process, Pid, [{tag, {caller_down, Key}}])
    },
    State#{waiting := gb_trees:insert(Key, Waiter, Waiting)}.

priority(infinity) -> ?PRIO_NO_TIMEOUT;
priority(_) -> ?PRIO_TIMEOUT.

start_timer(infinity, _Key) -> undefined;
start_timer(Timeout, Key) -> erlang:send_after(Timeout, self(), #expired{key = Key}).

take_waiting(Key, #{waiting := Waiting0} = State) ->
    case gb_trees:take_any(Key, Waiting0) of
        error ->
            {undefined, State};
        {Waiter, Waiting} ->
            ok = cleanup_waiter(Waiter),
            {Waiter, State#{waiting := Waiting}}
    end.

cleanup_waiter(#{timer := Timer, monitor := MRef}) ->
    _ = Timer =:= undefined orelse erlang:cancel_timer(Timer),
    true = erlang:demonitor(MRef, [flush]),
    ok.

%% The limit is read each time, so a config change needs no restart.
start_jobs(#{waiting := Waiting0, running := Running} = State) ->
    case not gb_trees:is_empty(Waiting0) andalso map_size(Running) < max_concurrency() of
        true ->
            {_Key, Waiter, Waiting} = gb_trees:take_smallest(Waiting0),
            ok = cleanup_waiter(Waiter),
            #{from := From, job := Job} = Waiter,
            MRef = start_job(From, Job),
            start_jobs(State#{waiting := Waiting, running := Running#{MRef => From}});
        false ->
            State
    end.

start_job(From, Job) ->
    {_Pid, MRef} = erlang:spawn_opt(
        fun() -> gen_server:reply(From, run_job(Job)) end,
        [{monitor, [{tag, job_down}]}]
    ),
    MRef.

%% The exception and its stacktrace can have the password. Do not let it reach
%% the crash log or the caller.
run_job(Job) ->
    try
        {ok, Job()}
    catch
        _:_ -> {error, argon2id_job_crashed}
    end.

max_concurrency() ->
    case emqx:get_config([authentication_settings, argon2id_max_concurrency], auto) of
        auto -> max(1, erlang:system_info(dirty_cpu_schedulers_online) div 2);
        N when is_integer(N) -> N
    end.
