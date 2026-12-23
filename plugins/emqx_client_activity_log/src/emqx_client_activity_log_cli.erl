%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.

-module(emqx_client_activity_log_cli).

-export([load/0, unload/0, cmd/1]).

load() ->
    emqx_ctl:register_command(client_activity_log, {?MODULE, cmd}, []).

unload() ->
    emqx_ctl:unregister_command(client_activity_log).

cmd(["status"]) ->
    #{output := Output, max_queue_bytes := Max} = emqx_client_activity_log_config:settings(),
    #{
        queued_bytes := Queued,
        publishes_over_topic_cap := OverCap,
        events := Events
    } = emqx_client_activity_log_queue:info(),
    Active = emqx_client_activity_log_writer:active_output(),
    emqx_ctl:print("configured output: ~ts~n", [format_output(Output)]),
    emqx_ctl:print("active output: ~ts~n", [format_output(Active)]),
    emqx_ctl:print("queue: ~b of ~b bytes~n", [Queued, Max]),
    emqx_ctl:print("publishes over topic cap: ~b~n", [OverCap]),
    emqx_ctl:print("~-20s~12s~12s~12s~n", ["event", "logged", "dropped", "failed"]),
    lists:foreach(
        fun({Type, #{logged := Logged, dropped := Dropped, failed := Failed}}) ->
            emqx_ctl:print("~-20s~12b~12b~12b~n", [Type, Logged, Dropped, Failed])
        end,
        Events
    );
cmd(_) ->
    emqx_ctl:usage([
        {"client_activity_log status", "Show the output and the line counters of this node"}
    ]).

format_output(undefined) -> "none";
format_output(stdout) -> "stdout";
format_output(#{path := Path}) -> ["file ", Path].
