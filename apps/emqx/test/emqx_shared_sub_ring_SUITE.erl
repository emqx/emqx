%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_shared_sub_ring_SUITE).

-include_lib("proper/include/proper.hrl").
-include_lib("stdlib/include/assert.hrl").

-export([
    all/0,
    t_middle_half/1,
    t_pick_window/1,
    t_next_member/1,
    t_short_window/1
]).

all() ->
    emqx_common_test_helpers:all(?MODULE).

t_pick_window(_) ->
    Ring = new_ring(),
    G = ~"g",
    T = ~"t",
    add(Ring, ~"before", T, 0.5, self()),
    add(Ring, ~"next", T, 0.5, self()),
    First = 0.0,
    Last = 0.9999999999999999,
    All = fun(_) -> true end,
    %% Search in an empty ring must skip members of neighboring groups:
    ?assertEqual(
        false,
        emqx_shared_sub_ring:sample_member(Ring, G, T, 0.9, First, 3, All)
    ),
    %% Insert 6 tokens, all of which precede position 0.9.
    [M1, _M2, M3 | _] = [
        add(Ring, G, T, N / 8, self())
     || N <- lists:seq(1, 6)
    ],
    %% Three-member window wraps to [M1, M2, M3].
    %% Smallest and largest offsets select the first and last members of that window.
    ?assertEqual(M1, emqx_shared_sub_ring:sample_member(Ring, G, T, 0.9, First, 3, All)),
    ?assertEqual(M3, emqx_shared_sub_ring:sample_member(Ring, G, T, 0.9, Last, 3, All)),
    %% Rejecting every member gives the same result as an empty ring:
    ?assertEqual(
        false,
        emqx_shared_sub_ring:sample_member(Ring, G, T, 0.9, First, 3, fun(_) -> false end)
    ).

-doc "Visit members sharing a token in key order, then wrap back to the first.".
t_next_member(_) ->
    Ring = new_ring(),
    G = ~"g",
    T = ~"t",
    [M1, M2] = lists:sort([
        add(Ring, G, T, 0.5, m1),
        add(Ring, G, T, 0.5, m2)
    ]),
    All = fun(_) -> true end,
    ?assertEqual(M1, emqx_shared_sub_ring:sample_member(Ring, G, T, 0.5, 0.0, 5, All)),
    ?assertEqual(M2, emqx_shared_sub_ring:next_member(Ring, M1, All)),
    ?assertEqual(M1, emqx_shared_sub_ring:next_member(Ring, M2, All)).

-doc "The insertion token falls in the middle half of a gap, even when the gap wraps around zero.".
t_middle_half(_) ->
    ?assert(proper:quickcheck(middle_half_prop(), [{numtests, 100}])).

middle_half_prop() ->
    %% NOTE
    %% `?TRAPEXIT` runs in a fresh process that owns ETS tables and RNG state.
    Epsilon = 1.0e-12,
    ?FORALL(
        {Positions, NSamples, Seed},
        {non_empty(list(token_t())), integer(1, 16), noshrink(non_neg_integer())},
        ?TRAPEXIT(begin
            rand:seed(exsss, Seed),
            Tokens = lists:usort(Positions),
            Gaps = lists:zip(Tokens, tl(Tokens) ++ [hd(Tokens) + 1]),
            Ring = mk_ring(~"g", ~"t", Tokens),
            R = emqx_shared_sub_ring:sample_insertion(Ring, ~"g", ~"t", NSamples),
            R >= 0.0 andalso R < 1.0 andalso
                lists:any(
                    fun({Left, Right}) ->
                        Pos =
                            case R < Left of
                                true -> R + 1;
                                false -> R
                            end,
                        Margin = (Right - Left) / 4,
                        Pos >= Left + Margin - Epsilon andalso
                            Pos =< Right - Margin + Epsilon
                    end,
                    Gaps
                )
        end)
    ).

-doc "When fewer members are eligible than the window size, each gets an equal share of offsets.".
t_short_window(_) ->
    ?assert(proper:quickcheck(short_window_prop(), [{numtests, 100}])).

short_window_prop() ->
    ?FORALL(
        {{Window, Tokens}, Excluded, R0},
        {
            ?LET(
                W,
                integer(2, 16),
                ?LET(N, integer(1, W - 1), {W, tokens_t(N)})
            ),
            list(token_t()),
            token_t()
        },
        ?TRAPEXIT(begin
            %% Each window slot gets N samples:
            %% Unused slots split evenly across N members.
            N = length(Tokens),
            NSamples = N * Window,
            Ring = new_ring(),
            Members = [
                add(Ring, ~"g", ~"t", R, X)
             || {X, R} <- lists:enumerate(Tokens ++ Excluded)
            ],
            Eligible = fun(ID) -> ID =< N end,
            Picks = [
                emqx_shared_sub_ring:sample_member(
                    Ring, ~"g", ~"t", R0, (I + 0.5) / NSamples, Window, Eligible
                )
             || I <- lists:seq(0, NSamples - 1)
            ],
            Expected = maps:from_keys(lists:sublist(Members, N), Window),
            Hits = maps:map(
                fun(_, Ms) -> length(Ms) end,
                maps:groups_from_list(fun(M) -> M end, Picks)
            ),
            Hits =:= Expected
        end)
    ).

tokens_t(N) ->
    vector(N, token_t()).

token_t() ->
    ?SUCHTHAT(R, float(0.0, 1.0), R < 1.0).

new_ring() ->
    ets:new(ring, [private, ordered_set, {keypos, 2}]).

add(Ring, G, T, R, X) ->
    Key = {G, T, R, X},
    true = ets:insert(Ring, {member, Key}),
    Key.

mk_ring(G, T, Tokens) ->
    Ring = new_ring(),
    lists:foreach(fun(R) -> add(Ring, G, T, R, self()) end, Tokens),
    Ring.
