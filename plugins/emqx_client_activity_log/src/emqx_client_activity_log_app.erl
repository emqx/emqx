%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.

-module(emqx_client_activity_log_app).

-behaviour(application).

-emqx_plugin(?MODULE).

-export([start/2, prep_stop/1, stop/1]).
-export([on_config_changed/2]).

start(_StartType, _StartArgs) ->
    maybe
        ok ?= emqx_client_activity_log_config:load(),
        ok = emqx_client_activity_log_queue:create(),
        {ok, Sup} ?= emqx_client_activity_log_sup:start_link(),
        ok = emqx_client_activity_log:hook(),
        ok = emqx_client_activity_log_cli:load(),
        {ok, Sup}
    end.

%% Remove the hooks before the writer stops, so that it can write the lines
%% that are still in its mailbox.
prep_stop(State) ->
    ok = emqx_client_activity_log:unhook(),
    State.

%% `prep_stop' does not run when the supervisor crashes, so remove the hooks here too.
stop(_State) ->
    ok = emqx_client_activity_log:unhook(),
    ok = emqx_client_activity_log_cli:unload().

on_config_changed(_OldConfig, NewConfig) ->
    maybe
        ok ?= emqx_client_activity_log_config:update(NewConfig),
        emqx_client_activity_log_writer:reconfigure()
    end.
