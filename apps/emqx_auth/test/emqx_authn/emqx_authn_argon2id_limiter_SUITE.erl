%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_authn_argon2id_limiter_SUITE).

-compile(nowarn_export_all).
-compile(export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").

-define(LIMITER, emqx_authn_argon2id_limiter).
-define(WAIT_MS, 10_000).

all() ->
    emqx_common_test_helpers:all(?MODULE).

init_per_suite(Config) ->
    Apps = emqx_cth_suite:start(
        [{emqx_conf, emqx_authn_test_lib:emqx_appspec()}, emqx_auth],
        #{work_dir => emqx_cth_suite:work_dir(Config)}
    ),
    [{apps, Apps} | Config].

end_per_suite(Config) ->
    ok = emqx_cth_suite:stop(?config(apps, Config)).

end_per_testcase(_Case, _Config) ->
    wait_info(#{waiting => 0, running => 0}),
    set_limit(auto).

%%------------------------------------------------------------------------------
%% Tests
%%------------------------------------------------------------------------------

-doc "The default limit is half of the dirty CPU schedulers, and at least 1.".
t_default_limit(_Config) ->
    Limit = max(1, erlang:system_info(dirty_cpu_schedulers_online) div 2),
    Callers = [start_caller(infinity) || _ <- lists:seq(1, Limit + 1)],
    wait_info(#{waiting => 1, running => Limit}),
    finish_all(Callers, Limit + 1).

-doc "Jobs above the limit wait, and each job that ends lets one of them start.".
t_waiting_jobs_run(_Config) ->
    set_limit(2),
    Callers = [start_caller(?WAIT_MS) || _ <- lists:seq(1, 4)],
    wait_info(#{waiting => 2, running => 2}),
    release(wait_started()),
    wait_info(#{waiting => 1, running => 2}),
    release(wait_started()),
    wait_info(#{waiting => 0, running => 2}),
    finish_all(Callers, 2).

-doc "The number of jobs that run at the same time reaches the limit and never exceeds it.".
t_limit_is_not_exceeded(_Config) ->
    Limit = 3,
    set_limit(Limit),
    Counter = atomics:new(1, []),
    Job = fun() ->
        Running = atomics:add_get(Counter, 1, 1),
        {ok, _, _} = jargon:hash(<<"p">>, <<"somesalt">>, argon2id, 1, 1024, 1, 32),
        ok = atomics:sub(Counter, 1, 1),
        Running
    end,
    Results = emqx_utils:pmap(fun(_) -> ?LIMITER:run(Job, infinity) end, lists:seq(1, 200)),
    ?assertEqual(Limit, lists:max([Running || {ok, Running} <- Results])),
    ?assertEqual(200, length(Results)).

-doc "A caller gets `server_busy` when no slot is free within its wait time.".
t_wait_timeout(_Config) ->
    set_limit(1),
    Running = start_caller(?WAIT_MS),
    Job = wait_started(),
    ?assertEqual({error, server_busy}, ?LIMITER:run(fun() -> error(must_not_run) end, 10)),
    wait_info(#{waiting => 0, running => 1}),
    release(Job),
    ?assertEqual({ok, done}, wait_result(Running)).

-doc "The wait time does not limit a job that has started.".
t_running_job_does_not_time_out(_Config) ->
    set_limit(1),
    Running = start_caller(10),
    Job = wait_started(),
    ?assertEqual({error, server_busy}, ?LIMITER:run(fun() -> error(must_not_run) end, 50)),
    release(Job),
    ?assertEqual({ok, done}, wait_result(Running)).

-doc "A caller that is killed while it waits leaves the queue.".
t_killed_waiting_caller(_Config) ->
    set_limit(1),
    Running = start_caller(?WAIT_MS),
    Job = wait_started(),
    Waiting = start_caller(?WAIT_MS),
    wait_info(#{waiting => 1, running => 1}),
    kill(Waiting),
    wait_info(#{waiting => 0, running => 1}),
    release(Job),
    ?assertEqual({ok, done}, wait_result(Running)),
    wait_info(#{waiting => 0, running => 0}).

-doc """
The job of a killed caller keeps its slot until the job ends, because it still uses the memory. The
slot is free after that.
""".
t_killed_running_caller(_Config) ->
    set_limit(1),
    Killed = start_caller(?WAIT_MS),
    Job1 = wait_started(),
    Next = start_caller(?WAIT_MS),
    wait_info(#{waiting => 1, running => 1}),
    kill(Killed),
    ?assertEqual(#{waiting => 1, running => 1}, ?LIMITER:info()),
    release(Job1),
    release(wait_started()),
    ?assertEqual({ok, done}, wait_result(Next)).

-doc "A changed limit applies to the running limiter.".
t_config_change(_Config) ->
    set_limit(1),
    Pid = whereis(?LIMITER),
    Callers = [start_caller(?WAIT_MS) || _ <- lists:seq(1, 3)],
    wait_info(#{waiting => 2, running => 1}),
    set_limit(3),
    release(wait_started()),
    wait_info(#{waiting => 0, running => 2}),
    More = [start_caller(?WAIT_MS) || _ <- lists:seq(1, 2)],
    wait_info(#{waiting => 1, running => 3}),
    ?assertEqual(Pid, whereis(?LIMITER)),
    finish_all(Callers ++ More, 4).

-doc "A job without a time limit, for a new hash, starts before the logins that wait.".
t_no_timeout_goes_first(_Config) ->
    set_limit(1),
    Running = start_caller(?WAIT_MS),
    Job = wait_started(),
    Login = start_caller(?WAIT_MS),
    wait_info(#{waiting => 1, running => 1}),
    Hash = start_caller(infinity),
    wait_info(#{waiting => 2, running => 1}),
    release(Job),
    ?assertEqual({ok, done}, wait_result(Running)),
    release(wait_started()),
    ?assertEqual({ok, done}, wait_result(Hash)),
    release(wait_started()),
    ?assertEqual({ok, done}, wait_result(Login)).

-doc "A job that fails or is killed gives an error to its caller and frees its slot.".
t_failed_job(_Config) ->
    set_limit(1),
    ?assertEqual({error, argon2id_job_crashed}, ?LIMITER:run(fun() -> error(secret) end, 100)),
    ?assertEqual(
        {error, argon2id_job_killed}, ?LIMITER:run(fun() -> exit(self(), kill) end, 100)
    ),
    ?assertEqual({ok, done}, ?LIMITER:run(fun() -> done end, ?WAIT_MS)).

-doc "Real checks and new hashes from many processes all succeed with one slot.".
t_real_jobs(_Config) ->
    set_limit(1),
    Algorithm = #{name => argon2id, memory_cost => 64, time_cost => 1, parallelism => 1},
    Results = emqx_utils:pmap(
        fun(N) ->
            Password = integer_to_binary(N),
            {Hash, Salt} = emqx_authn_password_hashing:hash(Algorithm, Password),
            {
                emqx_authn_password_hashing:check_password(Algorithm, Salt, Hash, Password),
                emqx_authn_password_hashing:check_password(Algorithm, Salt, Hash, <<"wrong">>)
            }
        end,
        lists:seq(1, 100),
        ?WAIT_MS
    ),
    ?assertEqual([{true, false}], lists:usort(Results)).

%%------------------------------------------------------------------------------
%% Helpers
%%------------------------------------------------------------------------------

set_limit(Limit) ->
    {ok, _} = emqx:update_config(
        [authentication_settings, argon2id_max_concurrency], Limit
    ),
    ok.

%% Starts a process that runs a job. The job ends when `release/1' is called.
start_caller(WaitTimeout) ->
    TestPid = self(),
    Job = fun() ->
        TestPid ! {started, self()},
        receive
            release -> done
        end
    end,
    spawn_monitor(fun() -> exit({result, ?LIMITER:run(Job, WaitTimeout)}) end).

wait_started() ->
    receive
        {started, JobPid} -> JobPid
    after ?WAIT_MS -> error(job_not_started)
    end.

release(JobPid) ->
    JobPid ! release,
    ok.

%% Releases the given number of jobs and checks that all callers succeed.
finish_all(Callers, Jobs) ->
    lists:foreach(fun(_) -> release(wait_started()) end, lists:seq(1, Jobs)),
    [?assertEqual({ok, done}, wait_result(Caller)) || Caller <- Callers],
    ok.

wait_result({Pid, MRef}) ->
    receive
        {'DOWN', MRef, process, Pid, {result, Result}} -> Result
    after ?WAIT_MS -> error(no_result)
    end.

kill({Pid, MRef}) ->
    exit(Pid, kill),
    receive
        {'DOWN', MRef, process, Pid, killed} -> ok
    after ?WAIT_MS -> error(not_killed)
    end.

wait_info(Expected) ->
    emqx_common_test_helpers:wait_for(
        ?FUNCTION_NAME, ?LINE, fun() -> ?LIMITER:info() =:= Expected end, ?WAIT_MS
    ).
