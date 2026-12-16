%%--------------------------------------------------------------------
%% Copyright (c) 2023-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%
%% Licensed under the Apache License, Version 2.0 (the "License");
%% you may not use this file except in compliance with the License.
%% You may obtain a copy of the License at
%%
%%     http://www.apache.org/licenses/LICENSE-2.0
%%
%% Unless required by applicable law or agreed to in writing, software
%% distributed under the License is distributed on an "AS IS" BASIS,
%% WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
%% See the License for the specific language governing permissions and
%% limitations under the License.
%%--------------------------------------------------------------------

-module(emqx_secret_loader).

-moduledoc """
Loads the value of a secret from its source.

The only source is a file: a secret that is set to `file://<path>` reads its value
from that file each time it is unwrapped. This module decides which files such a
secret can read:

- The file must match a pattern in `node.secret_file_allow_list`, see `is_allowed/2`.
- The file that `node.cookie` points to is never read. Only the boot script reads
  it, before the node starts. The script passes its path to the node in the
  environment variable `EMQX_NODE_COOKIE_FILE`.

Both rules apply to the file that is opened: the symbolic links in the path are
resolved first, and that file is the one that is read.

No rule is checked when the secret is set. A file that is not allowed is refused
when the secret is unwrapped: `file/1` throws, as it does for a file that it cannot
read.
""".

-include_lib("kernel/include/file.hrl").

%% API
-export([load/1]).
-export([file/1]).

%% Internal exports
-export([is_allowed/2]).

-export_type([source/0]).

-type source() :: {file, string() | binary()}.

%% The pattern that allows every path.
-define(ALLOW_ALL, <<"**">>).
%% `node.secret_file_allow_list' sets the list, through the application environment.
-define(DEFAULT_ALLOW_LIST, [?ALLOW_ALL]).
-define(COOKIE_FILE_ENV, "EMQX_NODE_COOKIE_FILE").
%% The number of symbolic links that one path can go through, as on Linux.
-define(MAX_LINKS, 40).
%% The length of the longest path that can be opened, as on Linux.
-define(MAX_PATH, 4096).

%% The size limit applies to the raw file content, before trailing whitespace is trimmed.
%% `node.secret_file_max_size' sets it, through the application environment.
-define(DEFAULT_MAX_FILE_SIZE, 1048576).
-define(READ_CHUNK_SIZE, 65536).

-spec load(source()) -> binary() | no_return().
load({file, <<"file://", Path/binary>>}) ->
    file(Path);
load({file, "file://" ++ Path}) ->
    file(Path).

-doc """
Read a secret from a file and trim trailing whitespace.

An I/O error throws `failed_to_read_secret_file` with the path and the reason.
When the path is not a regular file (a symlink is followed), when the file is larger
than `node.secret_file_max_size` (default 1 MiB), or when its content is not UTF-8
text, the function throws `secret_file_rejected` with the path, the reason and the
limit. When the file matches no pattern in `node.secret_file_allow_list`, or when it
is the file that `node.cookie` points to, the function throws `secret_file_rejected`
with the path and the reason, and the file is not opened. The thrown map has no file
content.
""".
-spec file(file:filename_all()) -> binary() | no_return().
file(Filename0) ->
    Filename = emqx_utils_schema:naive_env_interpolation(Filename0),
    MaxSize = max_size(),
    maybe
        {ok, RealName} ?= check_file(Filename, allow_list()),
        {ok, Secret} ?= read_bounded(RealName, MaxSize),
        ok ?= validate_text(Secret),
        string:trim(Secret, trailing)
    else
        {error, {denied, Denied}} ->
            throw(Denied#{msg => secret_file_rejected});
        {error, {io, Reason}} ->
            throw(#{
                msg => failed_to_read_secret_file,
                path => Filename,
                reason => emqx_utils:explain_posix(Reason)
            });
        {error, Rejection} ->
            throw(#{
                msg => secret_file_rejected,
                path => Filename,
                reason => Rejection,
                max_size => MaxSize
            })
    end.

%%--------------------------------------------------------------------
%% Internal functions
%%--------------------------------------------------------------------

%% Read a regular file only. Check the type before the open, because the open of a
%% FIFO blocks until a writer appears. `read_file_info/1' follows symlinks.
read_bounded(Filename, Limit) ->
    case file:read_file_info(Filename) of
        {ok, #file_info{type = regular}} ->
            open_and_read(Filename, Limit);
        {ok, #file_info{}} ->
            {error, not_regular_file};
        {error, Reason} ->
            {error, {io, Reason}}
    end.

open_and_read(Filename, Limit) ->
    case file:open(Filename, [read, raw, binary]) of
        {ok, Fd} ->
            try
                read_fd(Fd, Limit)
            after
                _ = file:close(Fd)
            end;
        {error, Reason} ->
            {error, {io, Reason}}
    end.

%% Check the type again on the open file, in case the path changed after the first check.
%% Read at most `Limit + 1' bytes. The size can understate the content, for example for
%% a file under /proc or a file that grows, so the read itself is bounded too.
read_fd(Fd, Limit) ->
    case file:read_file_info(Fd) of
        {ok, #file_info{type = regular, size = Size}} when Size > Limit ->
            {error, too_large};
        {ok, #file_info{type = regular}} ->
            read_loop(Fd, Limit + 1, []);
        {ok, #file_info{}} ->
            {error, not_regular_file};
        {error, Reason} ->
            {error, {io, Reason}}
    end.

read_loop(_Fd, 0, _Acc) ->
    {error, too_large};
read_loop(Fd, Remaining, Acc) ->
    case file:read(Fd, min(Remaining, ?READ_CHUNK_SIZE)) of
        {ok, Data} ->
            read_loop(Fd, Remaining - byte_size(Data), [Data | Acc]);
        eof ->
            {ok, iolist_to_binary(lists:reverse(Acc))};
        {error, Reason} ->
            {error, {io, Reason}}
    end.

%% Accept UTF-8 text. Reject C0 and C1 control characters except tab, LF and CR.
%% The `utf8' segment type rejects overlong encodings, surrogates and truncated sequences.
validate_text(<<>>) ->
    ok;
validate_text(<<C, Rest/binary>>) when C >= 16#20, C < 16#7F ->
    validate_text(Rest);
validate_text(<<C, Rest/binary>>) when C =:= $\t; C =:= $\n; C =:= $\r ->
    validate_text(Rest);
validate_text(<<C, _/binary>>) when C < 16#80 ->
    {error, control_character};
validate_text(<<C/utf8, _/binary>>) when C =< 16#9F ->
    {error, control_character};
validate_text(<<_/utf8, Rest/binary>>) ->
    validate_text(Rest);
validate_text(_) ->
    {error, invalid_utf8}.

max_size() ->
    case application:get_env(emqx_utils, secret_file_max_size) of
        {ok, Size} when is_integer(Size), Size >= 0 -> Size;
        _ -> ?DEFAULT_MAX_FILE_SIZE
    end.

allow_list() ->
    case application:get_env(emqx_utils, secret_file_allow_list) of
        {ok, Patterns} when is_list(Patterns) -> Patterns;
        _ -> ?DEFAULT_ALLOW_LIST
    end.

%%--------------------------------------------------------------------
%% Allowed files
%%--------------------------------------------------------------------

%% Return the name of the file to read. It is the file that the path leads to,
%% so the file that is checked is the file that is read.
check_file(Filename, AllowList) when is_list(Filename) ->
    case {lists:member(?ALLOW_ALL, AllowList), cookie_file()} of
        {true, false} ->
            %% No rule can deny the file, so there is no need to resolve the path.
            {ok, Filename};
        _ ->
            check_real_file(Filename, AllowList)
    end;
check_file(Filename, _AllowList) ->
    %% Not a valid file name. Reading it fails with the usual error.
    {ok, Filename}.

check_real_file(Filename, AllowList) ->
    Components = components(Filename),
    Real = real_components(Components),
    case denied_reason(Filename, Real, AllowList) of
        false ->
            real_name(Filename, Real);
        Reason ->
            Denied = #{path => Filename, reason => Reason},
            {error, {denied, with_real_path(Denied, Components, Real)}}
    end.

denied_reason(Filename, Real, AllowList) ->
    case is_node_cookie_file(Filename, Real) of
        true ->
            node_cookie_file;
        false ->
            AllowAll = lists:member(?ALLOW_ALL, AllowList),
            case AllowAll orelse is_real_allowed(Real, AllowList) of
                true -> false;
                false -> not_in_allow_list
            end
    end.

%% The lookup of the path as it is written must succeed before the resolved name is
%% read. The resolved name hides a part of the path that the operating system does
%% not accept, for example `file/..' or `file/.' where `file' is not a directory.
real_name(Filename, {ok, Real}) ->
    case file:read_file_info(Filename, [raw]) of
        {ok, _} -> {ok, join(Real)};
        {error, Reason} -> {error, {io, Reason}}
    end;
real_name(Filename, error) ->
    %% The path cannot be resolved. Reading it fails with the usual error.
    {ok, Filename}.

%% The file that the path leads to, when it is not the path itself.
with_real_path(Denied, Components, {ok, Real}) when Real =/= Components ->
    Denied#{real_path => join(Real)};
with_real_path(Denied, _Components, _Real) ->
    Denied.

cookie_file() ->
    case os:getenv(?COOKIE_FILE_ENV) of
        false -> false;
        "" -> false;
        CookieFile -> CookieFile
    end.

%% The cookie file is recognized as a file, not as a name: a symbolic link or a hard
%% link to it is the cookie file too.
is_node_cookie_file(Filename, Real) ->
    case cookie_file() of
        false ->
            false;
        CookieFile ->
            is_same_file(Filename, CookieFile) orelse
                (Real =/= error andalso Real =:= real_components(components(CookieFile)))
    end.

is_same_file(Filename1, Filename2) ->
    case {file_id(Filename1), file_id(Filename2)} of
        {{ok, Id}, {ok, Id}} -> true;
        _ -> false
    end.

%% The file system and the inode number identify a file. Links are followed.
file_id(Filename) ->
    case file:read_file_info(Filename, [raw]) of
        {ok, #file_info{major_device = Device, inode = Inode}} -> {ok, {Device, Inode}};
        {error, _} = Error -> Error
    end.

-doc """
Return `true` when a pattern in `Patterns` matches the file that `Path` leads to.

A pattern is an absolute path in which:

- `*` matches any number of characters inside one path component;
- `?` matches one character inside one path component;
- `**`, as a whole component, matches any number of components, including none.

`Path` is made absolute, and its symbolic links and `..` components are resolved,
before it is compared. So a pattern is compared with the real path of the file,
and a symbolic link in an allowed directory does not give access to a file
outside it. The directory at the start of a pattern, up to its first wildcard,
can have symbolic links too: the pattern is also tried with them resolved.
A path that is too long to be opened matches no pattern.

A file in a mounted secret volume is often a symbolic link to a file in a
subdirectory of the volume. The pattern `<volume>/**` matches such a file, and
`<volume>/*` does not.

The pattern `**` on its own allows every path.
""".
-spec is_allowed(file:filename_all(), [binary() | string()]) -> boolean().
is_allowed(Path, Patterns) ->
    lists:member(?ALLOW_ALL, Patterns) orelse
        is_real_allowed(real_components(components(Path)), Patterns).

is_real_allowed({ok, Real}, Patterns) ->
    lists:any(fun(Pattern) -> match_pattern(pattern_components(Pattern), Real) end, Patterns);
is_real_allowed(error, _Patterns) ->
    false.

match_pattern(Pattern, Real) ->
    match_components(Pattern, Real) orelse match_real_pattern(Pattern, Real).

match_real_pattern(Pattern, Real) ->
    {Dir, Wildcards} = lists:splitwith(fun is_literal/1, Pattern),
    case real_components(Dir) of
        {ok, Dir} -> false;
        {ok, RealDir} -> match_components(RealDir ++ Wildcards, Real);
        error -> false
    end.

is_literal(Component) ->
    not lists:any(fun(Char) -> Char =:= $* orelse Char =:= $? end, Component).

%%--------------------------------------------------------------------
%% Paths
%%--------------------------------------------------------------------

%% The components of the absolute form of the path, without the `.` components.
components(Path) ->
    [C || C <- split(filename:absname(to_list(Path))), C =/= "."].

pattern_components(Pattern) ->
    split(to_list(Pattern)).

%% Split at each `/`, as the operating system does. The `string` module is not
%% used here: it does not split at a `/` that a combining character follows.
split(Path) ->
    case filename:split(Path) of
        ["/" | Components] -> Components;
        Components -> Components
    end.

%% `filename:join/1` is not used here: its cost grows with the square of the
%% number of components.
join([]) ->
    "/";
join(Components) ->
    lists:append([[$/ | Component] || Component <- Components]).

%% Resolve the symbolic links and the `..` components of a path, one component at
%% a time, as the operating system does when it opens the file. A component that
%% does not exist is kept: the path can still be compared, and reading it fails.
%% The result is `error` when the path cannot lead to a file.
real_components(Components) ->
    %% The path can come from an API request. The limit keeps the cost of a check
    %% small: each component takes one call to the file server.
    case path_length(Components) =< ?MAX_PATH of
        true -> real_components(Components, [], ?MAX_LINKS);
        false -> error
    end.

path_length(Components) ->
    lists:foldl(fun(Component, Length) -> Length + length(Component) + 1 end, 0, Components).

real_components([], Acc, _Links) ->
    {ok, lists:reverse(Acc)};
real_components([".." | Components], Acc, Links) ->
    real_components(Components, parent(Acc), Links);
real_components([Component | Components], Acc, Links) ->
    case file:read_link_all(join(lists:reverse([Component | Acc]))) of
        {ok, Target} when Links > 0 ->
            real_link_target(Target, Components, Acc, Links - 1);
        {ok, _Target} ->
            %% Too many links: a loop.
            error;
        {error, _NotALink} ->
            real_components(Components, [Component | Acc], Links)
    end.

real_link_target(Target, Components, Acc, Links) when is_list(Target) ->
    case [C || C <- filename:split(Target), C =/= "."] of
        ["/" | Absolute] -> real_components(Absolute ++ Components, [], Links);
        Relative -> real_components(Relative ++ Components, Acc, Links)
    end;
real_link_target(_RawName, _Components, _Acc, _Links) ->
    %% The target is not a valid file name in the encoding of the node.
    error.

parent([]) -> [];
parent([_ | Acc]) -> Acc.

to_list(Path) when is_binary(Path) -> unicode:characters_to_list(Path);
to_list(Path) when is_list(Path) -> Path.

%%--------------------------------------------------------------------
%% Pattern matching
%%--------------------------------------------------------------------

%% Both matchers below go back only to the last wildcard when a comparison fails.
%% This is enough to find a match when there is one, and it keeps the cost
%% proportional to the pattern length times the path length. The path can come
%% from an API request, so the cost must not grow faster than that.

match_components(Patterns, Components) ->
    match_components(Patterns, Components, none).

match_components(["**" | Patterns], Components, _Last) ->
    match_components(Patterns, Components, {Patterns, Components});
match_components([Pattern | Patterns], [Component | Components], Last) ->
    case match_name(Pattern, Component) of
        true -> match_components(Patterns, Components, Last);
        false -> retry_components(Last)
    end;
match_components([], [], _Last) ->
    true;
match_components(_Patterns, _Components, Last) ->
    retry_components(Last).

%% Let the last `**` take one more component.
retry_components({Patterns, [_ | Components]}) ->
    match_components(Patterns, Components, {Patterns, Components});
retry_components(_) ->
    false.

match_name(Pattern, Name) ->
    match_name(Pattern, Name, none).

match_name([$* | Pattern], Name, _Last) ->
    match_name(Pattern, Name, {Pattern, Name});
match_name([$? | Pattern], [_ | Name], Last) ->
    match_name(Pattern, Name, Last);
match_name([Char | Pattern], [Char | Name], Last) ->
    match_name(Pattern, Name, Last);
match_name([], [], _Last) ->
    true;
match_name(_Pattern, _Name, Last) ->
    retry_name(Last).

%% Let the last `*` take one more character.
retry_name({Pattern, [_ | Name]}) ->
    match_name(Pattern, Name, {Pattern, Name});
retry_name(_) ->
    false.
