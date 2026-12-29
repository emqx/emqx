%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.

-module(emqx_client_audit_writer).

-moduledoc """
Write the queued lines to a file or to stdout, and rotate the file.

A slow or stalled output blocks only this process. The queue then fills, and
the client processes drop their lines.
""".

-behaviour(gen_server).

-include_lib("emqx/include/logger.hrl").
-include_lib("kernel/include/file.hrl").

-export([start_link/0, reconfigure/0, check_output/1, active_output/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-define(APP, emqx_client_audit).

%% Limits of one write call. The file size limit is never smaller than `BATCH_BYTES', so
%% a batch always fits in an empty file.
-define(BATCH_LINES, 500).
-define(BATCH_BYTES, 1048576).

%% Also the delay before a retry when the file cannot be opened, written or rotated.
-define(FILE_CHECK_INTERVAL_MS, 1_000).
-define(ERROR_LOG_INTERVAL_MS, 60_000).
-define(OPEN_MODES, [append, raw, binary]).

%%--------------------------------------------------------------------
%% API
%%--------------------------------------------------------------------

start_link() ->
    %% Reset before the name is registered: from then on, clients can send lines.
    ok = emqx_client_audit_queue:reset(),
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-doc """
Queue the new output after any lines that still use the old output.
The caller can continue while the writer waits for a write to finish.
""".
-spec reconfigure() -> ok.
reconfigure() ->
    #{output := Output} = emqx_client_audit_config:settings(),
    case whereis(?MODULE) of
        undefined ->
            ok;
        Pid ->
            Pid ! {reconfigure, Output},
            ok
    end.

-doc """
The output that the writer uses now. It differs from the configured output while the
writer is blocked in a write, or still has lines for the old output.
""".
-spec active_output() -> emqx_client_audit_config:output() | undefined.
active_output() ->
    application:get_env(?APP, active_output, undefined).

-doc "Check that the output can be opened. This creates a missing file.".
-spec check_output(emqx_client_audit_config:output()) -> ok | {error, map()}.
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
    #{output := Output} = emqx_client_audit_config:settings(),
    {ok, new_state(Output)}.

handle_call(_Request, _From, State) ->
    {reply, {error, unexpected_call}, State}.

handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info({line, Type, Line}, State) ->
    {noreply, write_batch(Type, Line, State)};
handle_info({reconfigure, Output}, State) ->
    {noreply, switch_output(Output, State)};
handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, State) ->
    close(drain(State)).

%%--------------------------------------------------------------------
%% Internal functions
%%--------------------------------------------------------------------

switch_output(Output, State) ->
    ok = close(State),
    new_state(Output).

new_state(Output) ->
    ok = application:set_env(?APP, active_output, Output),
    #{
        output => Output,
        %% Only tests set this env.
        stdout => application:get_env(?APP, stdout_device, user),
        fd => undefined,
        size => 0,
        inode => undefined,
        %% Time of the last attempt to open or check the file
        checked_at => undefined,
        %% Why `fd' is undefined
        file_error => undefined,
        error_logged_at => undefined
    }.

drain(State) ->
    receive
        {line, Type, Line} -> drain(write_batch(Type, Line, State));
        {reconfigure, Output} -> drain(switch_output(Output, State))
    after 0 -> State
    end.

write_batch(Type, Line, State0) ->
    {Types, Lines, Bytes, Next} = collect([Type], [Line], 1, byte_size(Line)),
    State = write_lines(Types, Lines, Bytes, State0),
    case Next of
        none ->
            State;
        {reconfigure, Output} ->
            switch_output(Output, State);
        {line, NextType, NextLine} ->
            %% Do not collect again: the writer must return to its other messages.
            write_lines([NextType], [NextLine], byte_size(NextLine), State)
    end.

write_lines(Types, Lines, Bytes, State0) ->
    case write(Lines, Bytes, State0) of
        {ok, State} ->
            ok = emqx_client_audit_queue:done(logged, Types, Bytes),
            State;
        {error, Reason, State} ->
            ok = emqx_client_audit_queue:done(dropped, Types, Bytes),
            log_error("client_audit_write_failed", Reason, State)
    end.

%% A batch ends at the next output change or at either batch limit.
%% Write a line larger than the limit on its own.
collect(Types, Lines, Count, Bytes) when Count < ?BATCH_LINES, Bytes < ?BATCH_BYTES ->
    receive
        {line, Type, Line} when Bytes + byte_size(Line) =< ?BATCH_BYTES ->
            collect([Type | Types], [Line | Lines], Count + 1, Bytes + byte_size(Line));
        {line, _, _} = Next ->
            {Types, lists:reverse(Lines), Bytes, Next};
        {reconfigure, _} = Change ->
            {Types, lists:reverse(Lines), Bytes, Change}
    after 0 -> {Types, lists:reverse(Lines), Bytes, none}
    end;
collect(Types, Lines, _Count, Bytes) ->
    {Types, lists:reverse(Lines), Bytes, none}.

write(Lines, _Bytes, #{output := stdout, stdout := Device} = State) ->
    %% This returns after the device accepted the lines, so a blocked stdout fills the queue.
    try io:put_chars(Device, Lines) of
        ok -> {ok, State};
        {error, Reason} -> {error, Reason, State}
    catch
        _:Reason -> {error, Reason, State}
    end;
write(Lines, Bytes, State0) ->
    case prepare_file(Bytes, State0) of
        #{fd := undefined, file_error := Reason} = State ->
            {error, Reason, State};
        #{fd := Fd, size := Size} = State ->
            case file:write(Fd, Lines) of
                ok ->
                    {ok, State#{size := Size + Bytes}};
                {error, Reason} ->
                    %% A full disk can leave a part of a line at the end of the file.
                    ok = truncate(Fd, Size),
                    {error, Reason, close_fd(State#{file_error := Reason})}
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
        {error, Reason} -> State#{file_error := Reason}
    end.

open(Path) ->
    maybe
        ok ?= filelib:ensure_dir(Path),
        file:open(Path, ?OPEN_MODES)
    end.

truncate(Fd, Size) ->
    _ = file:position(Fd, Size),
    _ = file:truncate(Fd),
    ok.

%% `Path' is the current file. `Path.1' is the newest rotated file. When the rotation fails,
%% the file stays closed until the next check. That check opens the file, finds that it is
%% full, and tries the rotation again. The lines in between are dropped, so that the file
%% does not grow over its limit.
rotate(#{output := #{path := Path, max_files := MaxFiles}} = State0) ->
    State = close_fd(State0),
    case remove_current(Path, MaxFiles - 1) of
        ok ->
            open_file(State);
        {error, enoent} ->
            %% Another program moved the file.
            open_file(State);
        {error, Reason} ->
            State#{
                file_error := {rotation_failed, Reason},
                checked_at := erlang:monotonic_time(millisecond)
            }
    end.

remove_current(Path, 0) ->
    file:delete(Path, [raw]);
remove_current(Path, Last) ->
    maybe
        ok ?= free_slot(Path, 1, Last),
        file:rename(Path, rotated(Path, 1))
    end.

%% Move `Path.N' and the files after it, up to the first free number. Stop at the first
%% error, so that a failed rotation never overwrites a file. A retry then continues from
%% there, and deletes only the oldest file.
free_slot(Path, N, Last) ->
    File = rotated(Path, N),
    case file:read_link_info(File, [raw]) of
        {error, enoent} ->
            ok;
        {error, Reason} ->
            {error, {File, Reason}};
        {ok, #file_info{type = Type}} when Type =/= regular ->
            {error, {File, Type}};
        {ok, _} when N =:= Last ->
            file_result(File, file:delete(File, [raw]));
        {ok, _} ->
            maybe
                ok ?= free_slot(Path, N + 1, Last),
                file_result(File, file:rename(File, rotated(Path, N + 1)))
            end
    end.

file_result(_File, ok) -> ok;
file_result(_File, {error, enoent}) -> ok;
file_result(File, {error, Reason}) -> {error, {File, Reason}}.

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
