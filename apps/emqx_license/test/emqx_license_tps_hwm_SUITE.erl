%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_license_tps_hwm_SUITE).

-moduledoc "Tests of the TPS history in the `emqx_license_tps_hwm` table.".

-compile(nowarn_export_all).
-compile(export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").
-include("emqx_license.hrl").

-define(HWM, emqx_license_session_hwm).
-define(TABS, [emqx_license_session_hwm, emqx_license_tps_hwm]).

all() ->
    emqx_common_test_helpers:all(?MODULE).

init_per_suite(Config) ->
    Apps = emqx_cth_suite:start(
        [
            emqx,
            emqx_conf,
            {emqx_license, #{
                config => #{license => #{key => ?DEFAULT_EVALUATION_LICENSE_KEY}}
            }}
        ],
        #{work_dir => emqx_cth_suite:work_dir(Config)}
    ),
    [{suite_apps, Apps} | Config].

end_per_suite(Config) ->
    ok = emqx_cth_suite:stop(?config(suite_apps, Config)).

init_per_testcase(_Case, Config) ->
    %% `emqx_license_resources' observes the live cluster every 5 seconds.
    %% Suspend it so that only the observations of the test case reach the table.
    ok = sys:suspend(emqx_license_resources),
    ok = clear_tables(),
    %% Use an explicit timezone in all tests to avoid host-timezone dependence.
    emqx_config:put([license, high_watermark_timezone], <<"+00:00">>),
    Config.

end_per_testcase(_Case, _Config) ->
    ok = clear_tables(),
    ok = sys:resume(emqx_license_resources).

observe(Metric, Timestamp, Value) ->
    ok = ?HWM:observe(Metric, Timestamp, Value),
    ok = ?HWM:sync().

observe(Timestamp, Value) ->
    observe(tps, Timestamp, Value).

%%------------------------------------------------------------------------------
%% Tests
%%------------------------------------------------------------------------------

-doc "A single day produces one row; lower observations do not reduce the peak.".
t_daily_high_watermark(_Config) ->
    %% 2026-04-18T13:53:05Z
    Ts = 1_776_520_385_000,
    observe(Ts, 1000),
    observe(Ts + 10, 900),
    PeakTs = Ts + 20,
    observe(PeakTs, 1200),
    ?assertMatch(
        [#{period := <<"2026-04-18">>, high_watermark := 1200, observed_at_ms := PeakTs}],
        ?HWM:list_history(tps, daily, 10)
    ).

-doc "Day rollover produces separate rows for each day, newest first.".
t_day_rollover(_Config) ->
    %% 2026-04-18T19:00:00Z
    observe(1_776_538_800_000, 1000),
    %% 2026-04-19T00:00:00Z (next day)
    observe(1_776_556_800_000, 500),
    ?assertMatch(
        [
            #{period := <<"2026-04-19">>, high_watermark := 500},
            #{period := <<"2026-04-18">>, high_watermark := 1000}
        ],
        ?HWM:list_history(tps, daily, 10)
    ).

-doc "Monthly query folds daily rows into month-level peaks.".
t_monthly_fold(_Config) ->
    %% 2026-04-07T04:00:00Z
    observe(1_775_534_400_000, 1000),
    %% 2026-04-18T04:00:00Z
    observe(1_776_484_800_000, 2500),
    %% 2026-05-16T00:00:00Z (different month)
    observe(1_778_889_600_000, 1800),
    ?assertMatch(
        [
            #{period := <<"2026-05">>, high_watermark := 1800},
            #{period := <<"2026-04">>, high_watermark := 2500}
        ],
        ?HWM:list_history(tps, monthly, 10)
    ).

-doc "A +02:00 timezone shifts a late-UTC timestamp into the next day.".
t_timezone_daily_boundary(_Config) ->
    emqx_config:put([license, high_watermark_timezone], <<"+02:00">>),
    %% 2026-04-18T22:30:00Z => 2026-04-19 in +02:00
    observe(1_776_551_400_000, 2000),
    ?assertMatch(
        [#{period := <<"2026-04-19">>, high_watermark := 2000}],
        ?HWM:list_history(tps, daily, 10)
    ).

-doc "Session and TPS peaks of the same day go to separate tables.".
t_separate_tables(_Config) ->
    %% 2026-04-18T00:00:00Z
    Ts = 1_776_470_400_000,
    observe(tps, Ts, 3000),
    observe(sessions, Ts, 7),
    ?assertEqual([{2026, 4, 18}], mnesia:dirty_all_keys(emqx_license_session_hwm)),
    ?assertEqual([{2026, 4, 18}], mnesia:dirty_all_keys(emqx_license_tps_hwm)),
    ?assertMatch([#{period := <<"2026-04-18">>, high_watermark := 3000}], tps_daily()),
    ?assertMatch([#{period := <<"2026-04-18">>, high_watermark := 7}], sessions_daily()),
    ?assertMatch(
        [#{period := <<"2026-04">>, high_watermark := 3000}], ?HWM:list_history(tps, monthly, 10)
    ),
    ?assertMatch([#{period := <<"2026-04">>, high_watermark := 7}], ?HWM:list_history(monthly, 10)).

-doc "GC removes rows of both metrics older than 24 months, and keeps recent ones.".
t_gc_retains_recent_months(_Config) ->
    %% 2024-03-30T00:00:00Z: older than 24 months on 2026-04 and later.
    Old = 1_711_756_800_000,
    observe(tps, Old, 1),
    observe(sessions, Old, 1),
    %% 2025-05-18T01:46:40Z
    observe(tps, 1_747_532_800_000, 2),
    %% 2026-04-18T00:00:00Z
    observe(tps, 1_776_470_400_000, 3),
    observe(sessions, 1_776_470_400_000, 3),
    %% A fixed clock, so that the rows do not age out as time goes by.
    %% 2026-04-18T00:00:00Z: the earliest kept day is 2024-04-01.
    ok = ?HWM:gc(1_776_470_400_000),
    ?assertEqual([<<"2026-04-18">>, <<"2025-05-18">>], [P || #{period := P} <- tps_daily()]),
    ?assertEqual([<<"2026-04-18">>], [P || #{period := P} <- sessions_daily()]).

-doc "Data survives application stop/start because the table uses disc_copies.".
t_persist_after_restart(_Config) ->
    %% The restart runs the GC with the real clock, so use a recent time.
    Ts = erlang:system_time(millisecond),
    Period = utc_day(Ts),
    observe(Ts, 1500),
    ok = sys:resume(emqx_license_resources),
    ok = application:stop(emqx_license),
    ok = application:start(emqx_license),
    ok = sys:suspend(emqx_license_resources),
    ?assertMatch(
        [#{period := Period, high_watermark := 1500}],
        filter_by_period(tps_daily(), [Period])
    ).

-doc """
Without a running recorder, as on a replicant node, `observe/3` is a no-op
and the history stays readable.
""".
t_no_recorder(_Config) ->
    ok = supervisor:terminate_child(emqx_license_sup, license_session_hwm),
    try
        ?assertEqual(undefined, whereis(?HWM)),
        ?assertEqual(ok, ?HWM:observe(tps, 1_776_470_400_000, 1000)),
        ?assertEqual([], tps_daily())
    after
        {ok, _} = supervisor:restart_child(emqx_license_sup, license_session_hwm)
    end.

-doc "An empty table returns an empty list for both periods.".
t_empty_history(_Config) ->
    ?assertEqual([], ?HWM:list_history(tps, daily, 10)),
    ?assertEqual([], ?HWM:list_history(tps, monthly, 10)).

%%------------------------------------------------------------------------------
%% Helpers
%%------------------------------------------------------------------------------

tps_daily() ->
    ?HWM:list_history(tps, daily, 100).

sessions_daily() ->
    ?HWM:list_history(sessions, daily, 100).

clear_tables() ->
    lists:foreach(fun(Tab) -> {atomic, ok} = mria:clear_table(Tab) end, ?TABS).

%% The day of `Ts' as the history formats it; the suite uses `+00:00'.
utc_day(Ts) ->
    {{Y, M, D}, _} = calendar:system_time_to_universal_time(Ts, millisecond),
    iolist_to_binary(io_lib:format("~4..0B-~2..0B-~2..0B", [Y, M, D])).

filter_by_period(Rows, Periods) ->
    [R || #{period := P} = R <- Rows, lists:member(P, Periods)].
