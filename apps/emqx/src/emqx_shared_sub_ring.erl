%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_shared_sub_ring).

-moduledoc """
Insertion point sampling, member sampling and traversal over token rings.

The ETS table `Tab` must be an `ordered_set` keyed by `{G, T, R, X}`.
Each group `G` and topic filter `T` forms a separate ring. The token `R` is a
float in `[0, 1)` that determines the member's position on the ring.

`X` is a globally unique member identifier, here the subscriber PID.
Uniqueness permits members independently choose the same token. It must
sort after `0` in Erlang term order so that the seek key `{G, T, R, 0}`
precedes every member at `R`.
""".

-export([
    sample_insertion/4,
    sample_member/7,
    next_member/3
]).

-type group() :: term().
-type topic() :: term().
-type member() :: {group(), topic(), float(), _X :: term()}.

-doc """
Sample a token for a new member of the ring.
Probe `NSamples` random positions, weighted by enclosing gap length,
and choose a token uniformly from the middle half of the selected gap.
If the ring is empty, return the random probe position.
""".
-spec sample_insertion(ets:table(), group(), topic(), pos_integer()) -> float().
sample_insertion(Tab, Group, Topic, NSamples) ->
    sample_insertion(Tab, Group, Topic, NSamples, 0.0, undefined).

sample_insertion(_Tab, _Group, _Topic, 0, _Weight, Sample) ->
    random_gap_midpoint(Sample);
sample_insertion(Tab, Group, Topic, NSamples, Weight, Sample) ->
    R = rand:uniform(),
    case successor(Tab, Group, Topic, R) of
        none ->
            R;
        Next ->
            sample_gap(Tab, Group, Topic, R, Next, NSamples, Weight, Sample)
    end.

sample_gap(Tab, G, T, R, {G, T, Right, _}, NS0, W0, Sample0) ->
    maybe
        {G, T, Left, _} ?= predecessor(Tab, G, T, R),
        %% Each probe contributes its enclosing gap to a weighted reservoir:
        Gap = clockwise_gap(Left, Right),
        Weight = W0 + Gap,
        %% Replace the sample with probability Gap / Weight:
        Sample =
            case rand:uniform() * Weight < Gap of
                true -> {Left, Gap};
                false -> Sample0
            end,
        sample_insertion(Tab, G, T, NS0 - 1, Weight, Sample)
    else
        %% Last member left in the meantime:
        none ->
            R
    end.

clockwise_gap(Left, Right) when Right > Left ->
    Right - Left;
clockwise_gap(Left, Right) ->
    1.0 - (Left - Right).

random_gap_midpoint({Left, Gap}) ->
    P = Left + Gap * (0.25 + 0.5 * rand:uniform()),
    P - floor(P).

successor(Tab, G, T, R) ->
    %% NOTE
    %% In an ordered_set, 0 compares equal to 0.0, and integers sort before any PID.
    case ets:next(Tab, {G, T, R, 0}) of
        S = {G, T, _, _} ->
            S;
        _ ->
            case ets:next(Tab, {G, T, 0, 0}) of
                S0 = {G, T, _, _} ->
                    S0;
                _ ->
                    none
            end
    end.

predecessor(Tab, G, T, R) ->
    %% NOTE
    %% In an ordered_set, any `rand:uniform()` compares less than 1, and integers sort
    %% before any PID.
    case ets:prev(Tab, {G, T, R, 0}) of
        P = {G, T, _, _} ->
            P;
        _ ->
            case ets:prev(Tab, {G, T, 1, 0}) of
                P0 = {G, T, _, _} ->
                    P0;
                _ ->
                    none
            end
    end.

-doc """
Select a member from the first `Window` eligible members at or after token `R0`,
wrapping at the end of the ring. Return `false` if no member is eligible.

Always taking the first member favors members preceded by large gaps.
To spread those picks across the window, choose `Offset` in `[0; 1)`:
* For random picks, draw offset uniformly and independently of `R0`.
* For repeatable picks, `hashf(Input)` to obtain `R0`, then `hashf(R0)` to obtain
  `Offset`, where `hashf(X) ∈ [0; 1)`.

If fewer than `Window` members are eligible, each gets an equal share of the
offset range.
""".
-spec sample_member(
    ets:table(),
    group(),
    topic(),
    _R0 :: float(),
    _Offset :: float(),
    _Window :: pos_integer(),
    fun((_X :: term()) -> boolean())
) ->
    member() | false.
sample_member(Tab, Group, Topic, R0, Offset, Window, Eligible) ->
    Start = {Group, Topic, R0, 0},
    M = ets:next(Tab, Start),
    sample_member(Tab, M, Start, false, Offset * Window, Window, [], Eligible).

%% After wrapping, stop before revisiting keys above Start.
%% The first member we visited may already have left the ring.
sample_member(_Tab, M, Start, true, Offset, Wnd, Seen, _) when M > Start ->
    sample_seen(Offset, Wnd, Seen);
sample_member(
    Tab,
    M = {G, T, _, X},
    Start = {G, T, _, _},
    Wrapped,
    Offset,
    Wnd,
    Seen,
    Eligible
) ->
    case Eligible(X) of
        true when Offset < 1 ->
            M;
        true ->
            MN = ets:next(Tab, M),
            sample_member(Tab, MN, Start, Wrapped, Offset - 1, Wnd, [M | Seen], Eligible);
        false ->
            MN = ets:next(Tab, M),
            sample_member(Tab, MN, Start, Wrapped, Offset, Wnd, Seen, Eligible)
    end;
sample_member(Tab, _, Start = {G, T, _, _}, false, Offset, Wnd, Seen, Eligible) ->
    sample_member(Tab, ets:next(Tab, {G, T, 0, 0}), Start, true, Offset, Wnd, Seen, Eligible);
sample_member(_Tab, _, _, true, Offset, Wnd, Seen, _) ->
    sample_seen(Offset, Wnd, Seen).

sample_seen(_, _, []) ->
    false;
sample_seen(Offset, Window, Seen) ->
    %% NOTE
    %% After skipping N eligible members, Offset is uniform on [0, Window - N).
    %% Redistribute that interval evenly among the members we saw.
    N = length(Seen),
    lists:nth(1 + trunc(Offset * N / (Window - N)), Seen).

-doc """
Return the first eligible member after `Start`, wrapping at the end of the ring.
If only `Start` is eligible, return it.
Return `false` if no member is eligible.
""".
-spec next_member(ets:table(), member(), fun((_X :: term()) -> boolean())) ->
    member() | false.
next_member(Tab, Start, Eligible) ->
    next_member(Tab, ets:next(Tab, Start), Start, false, Eligible).

next_member(_Tab, M, Start, true, _) when M > Start ->
    false;
next_member(Tab, M = {G, T, _, X}, Start = {G, T, _, _}, Wrapped, Eligible) ->
    case Eligible(X) of
        true ->
            M;
        false ->
            next_member(Tab, ets:next(Tab, M), Start, Wrapped, Eligible)
    end;
next_member(Tab, _, Start = {G, T, _, _}, false, Eligible) ->
    next_member(Tab, ets:next(Tab, {G, T, 0, 0}), Start, true, Eligible);
next_member(_Tab, _, _, true, _) ->
    false.
