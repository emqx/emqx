%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.

-module(emqx_client_activity_log_writer).

-moduledoc """
Write the queued lines to stdout or to a file, and rotate the file.

A slow or stalled output blocks only this process. The queue then fills, and
the client processes drop their lines.
""".

-behaviour(gen_server).

-include_lib("emqx/include/logger.hrl").
-include_lib("kernel/include/file.hrl").

-export([start_link/0, reconfigure/0, check_output/1, active_output/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-define(APP, emqx_client_activity_log).

%% Limits of one write call
-define(BATCH_LINES, 500).
-define(BATCH_BYTES, 1048576).

-define(FILE_CHECK_INTERVAL_MS, 1_000).
-define(ERROR_LOG_INTERVAL_MS, 60_000).
-define(OPEN_MODES, [append, raw, binary]).

%%--------------------------------------------------------------------
%% API
%%--------------------------------------------------------------------

start_link() ->
    %% Reset before the name is registered: from then on, clients can send lines.
    ok = emqx_client_activity_log_queue:reset(),
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-doc """
Use the output of the current settings. The lines that are already queued go to
the old output. This call does not wait: the writer can be blocked in a write.
""".
-spec reconfigure() -> ok.
reconfigure() ->
    gen_server:cast(?MODULE, reconfigure).

-doc """
The output that the writer uses now. It differs from the configured output while the
writer is blocked in a write, or still has lines for the old output.
""".
-spec active_output() -> emqx_client_activity_log_config:output() | undefined.
active_output() ->
    application:get_env(?APP, active_output, undefined).

-doc "Check that the output can be opened. This creates a missing file.".
-spec check_output(emqx_client_activity_log_config:output()) -> ok | {error, map()}.
check_output(stdout) ->
    ok;
check_output(#{path := Path}) ->
    maybe
        {ok, Fd} ?= open(Path),
        file:close(Fd)
    else
        {error, Reason} ->
            {error, #{reason => cannot_open_file, path => Path, cause => Reason}}
    end.

%%--------------------------------------------------------------------
%% gen_server callbacks
%%--------------------------------------------------------------------

init([]) ->
    process_flag(trap_exit, true),
    %% The mailbox is the queue. Off the heap, a garbage collection does not copy it.
    process_flag(message_queue_data, off_heap),
    {ok, new_state()}.

handle_call(_Request, _From, State) ->
    {reply, {error, unexpected_call}, State}.

handle_cast(reconfigure, State) ->
    ok = close(State),
    {noreply, new_state()};
handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info({line, Type, Line}, State) ->
    {noreply, write_batch(Type, Line, State)};
handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, State) ->
    close(drain(State)).

%%--------------------------------------------------------------------
%% Internal functions
%%--------------------------------------------------------------------

new_state() ->
    #{output := Output} = emqx_client_activity_log_config:settings(),
    ok = application:set_env(?APP, active_output, Output),
    #{
        output => Output,
        %% Only tests set this env
        stdout => application:get_env(?APP, stdout_device, user),
        fd => undefined,
        size => 0,
        inode => undefined,
        %% Time of the last attempt to open or check the file
        checked_at => undefined,
        %% Why `fd' is undefined
        open_error => undefined,
        error_logged_at => undefined
    }.

drain(State) ->
    receive
        {line, Type, Line} -> drain(write_batch(Type, Line, State))
    after 0 -> State
    end.

write_batch(Type, Line, State0) ->
    {Types, Lines, Bytes} = collect([Type], [Line], 1, byte_size(Line)),
    case write(Lines, Bytes, State0) of
        {ok, State} ->
            ok = emqx_client_activity_log_queue:done(logged, Types, Bytes),
            State;
        {error, Reason, State} ->
            ok = emqx_client_activity_log_queue:done(dropped, Types, Bytes),
            log_error("client_activity_log_write_failed", Reason, State)
    end.

%% Take the lines that are already in the mailbox, up to the batch limits.
collect(Types, Lines, Count, Bytes) when Count < ?BATCH_LINES, Bytes < ?BATCH_BYTES ->
    receive
        {line, Type, Line} ->
            collect([Type | Types], [Line | Lines], Count + 1, Bytes + byte_size(Line))
    after 0 -> {Types, lists:reverse(Lines), Bytes}
    end;
collect(Types, Lines, _Count, Bytes) ->
    {Types, lists:reverse(Lines), Bytes}.

write(Lines, _Bytes, #{output := stdout, stdout := Device} = State) ->
    try io:put_chars(Device, Lines) of
        ok -> {ok, State};
        {error, Reason} -> {error, Reason, State}
    catch
        _:Reason -> {error, Reason, State}
    end;
write(Lines, Bytes, State0) ->
    case prepare_file(Bytes, State0) of
        #{fd := undefined, open_error := Reason} = State ->
            {error, Reason, State};
        #{fd := Fd, size := Size} = State ->
            case file:write(Fd, Lines) of
                ok -> {ok, State#{size := Size + Bytes}};
                {error, Reason} -> {error, Reason, close_fd(State#{open_error := Reason})}
            end
    end.

prepare_file(Bytes, State0) ->
    State1 = maybe_reopen(State0),
    case State1 of
        #{fd := Fd, size := Size, output := #{max_bytes := Max}} when
            Fd =/= undefined, Size > 0, Size + Bytes > Max
        ->
            rotate(State1);
        _ ->
            State1
    end.

%% Open the file, or open it again when another program moved or deleted it.
maybe_reopen(#{checked_at := CheckedAt} = State) ->
    Now = erlang:monotonic_time(millisecond),
    case CheckedAt =/= undefined andalso Now - CheckedAt < ?FILE_CHECK_INTERVAL_MS of
        true -> State;
        false -> check_file(State#{checked_at := Now})
    end.

check_file(#{fd := undefined} = State) ->
    open_file(State);
check_file(#{output := #{path := Path}, inode := Inode} = State) ->
    case file:read_file_info(Path, [raw]) of
        {ok, #file_info{inode = Inode}} -> State;
        _ -> open_file(close_fd(State))
    end.

open_file(#{output := #{path := Path, max_files := MaxFiles}} = State) ->
    maybe
        {ok, Fd} ?= open(Path),
        {ok, #file_info{inode = Inode, size = Size}} ?= file:read_file_info(Path, [raw]),
        ok = delete_extra_files(Path, MaxFiles),
        State#{fd := Fd, inode := Inode, size := Size}
    else
        {error, Reason} -> State#{open_error := Reason}
    end.

open(Path) ->
    maybe
        ok ?= filelib:ensure_dir(Path),
        file:open(Path, ?OPEN_MODES)
    end.

%% `Path' is the current file. `Path.1' is the newest rotated file.
rotate(#{output := #{path := Path, max_files := MaxFiles}} = State0) ->
    State = close_fd(State0),
    case shift_files(Path, MaxFiles - 1) of
        ok ->
            open_file(State);
        {error, Reason} ->
            %% Continue in the same file: a file over the limit is better than lost lines.
            open_file(log_error("client_activity_log_rotation_failed", Reason, State))
    end.

shift_files(Path, 0) ->
    file:delete(Path, [raw]);
shift_files(Path, Last) ->
    shift_files(Path, Last, Last).

shift_files(Path, _Last, 0) ->
    file:rename(Path, rotated(Path, 1));
shift_files(Path, Last, Last) ->
    _ = file:delete(rotated(Path, Last), [raw]),
    shift_files(Path, Last, Last - 1);
shift_files(Path, Last, N) ->
    _ = file:rename(rotated(Path, N), rotated(Path, N + 1)),
    shift_files(Path, Last, N - 1).

%% Remove the files that a larger `max_files' left.
delete_extra_files(Path, N) ->
    case file:delete(rotated(Path, N), [raw]) of
        ok -> delete_extra_files(Path, N + 1);
        {error, _} -> ok
    end.

rotated(Path, N) ->
    lists:flatten([Path, $., integer_to_list(N)]).

close(State) ->
    _ = close_fd(State),
    ok.

close_fd(#{fd := undefined} = State) ->
    State;
close_fd(#{fd := Fd} = State) ->
    _ = file:close(Fd),
    State#{fd := undefined}.

log_error(Msg, Reason, #{error_logged_at := LoggedAt, output := Output} = State) ->
    Now = erlang:monotonic_time(millisecond),
    case LoggedAt =/= undefined andalso Now - LoggedAt < ?ERROR_LOG_INTERVAL_MS of
        true ->
            State;
        false ->
            ?SLOG(error, #{msg => Msg, reason => Reason, output => Output}),
            State#{error_logged_at := Now}
    end.
