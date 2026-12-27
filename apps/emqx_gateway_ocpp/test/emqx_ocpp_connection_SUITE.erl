%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_ocpp_connection_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").

-define(SOCK_PEER, {{127, 0, 0, 1}, 3456}).
-define(CLIENT_DATA, <<"client-data-0a7c5d24">>).

all() ->
    emqx_common_test_helpers:all(?MODULE).

req() ->
    #{
        peer => ?SOCK_PEER,
        headers => #{
            <<"x-forwarded-for">> => <<"100.100.100.100, 99.99.99.99">>,
            <<"x-forwarded-port">> => <<"1000">>
        }
    }.

opts(AddrHeaderName, PortHeaderName) ->
    #{
        websocket => #{
            proxy_address_header => AddrHeaderName,
            proxy_port_header => PortHeaderName
        }
    }.

-doc """
Empty `proxy_address_header` and `proxy_port_header` (the default) mean
forwarded headers are not consulted; the socket peer address and port are used.
""".
t_get_peer_empty_header_names(_Config) ->
    ?assertEqual(?SOCK_PEER, emqx_ocpp_connection:get_peer(req(), opts("", ""))).

-doc """
Configured header names select the client address and port from the forwarded
headers; the name match is case-insensitive.
""".
t_get_peer_configured_header_names(_Config) ->
    ?assertEqual(
        {{100, 100, 100, 100}, 1000},
        emqx_ocpp_connection:get_peer(req(), opts("X-Forwarded-For", "X-Forwarded-Port"))
    ).

-doc """
A `Sec-WebSocket-Protocol' value Cowboy cannot parse is treated as absent,
so the request gets the normal no-subprotocol handling instead of crashing
the connection process.
""".
t_parse_sec_websocket_protocol_unparseable(_Config) ->
    ok = meck:new(cowboy_req, [passthrough, no_history, no_link]),
    ok = meck:expect(cowboy_req, parse_header, fun(<<"sec-websocket-protocol">>, _Req) ->
        exit({request_error, {header, <<"sec-websocket-protocol">>}, 'Malformed header.'})
    end),
    Opts = #{
        websocket => #{
            fail_if_no_subprotocol => true,
            supported_subprotocols => ["ocpp1.6"]
        }
    },
    ?assertEqual(
        {error, no_subprotocol},
        emqx_ocpp_connection:parse_sec_websocket_protocol([req(), Opts, ws_opts()], st)
    ),
    ok = meck:expect(cowboy_req, set_resp_header, fun(_Name, _Value, Req) -> Req end),
    Opts1 = #{
        websocket => #{
            fail_if_no_subprotocol => false,
            supported_subprotocols => ["ocpp1.6"]
        }
    },
    ?assertEqual(
        {ok, [req(), Opts1, ws_opts()], st},
        emqx_ocpp_connection:parse_sec_websocket_protocol([req(), Opts1, ws_opts()], st)
    ),
    meck:unload(cowboy_req).

-doc """
An exception in `websocket_init/1` leaves the callback with the class kept and
with no client data in the reason or in the stacktrace arguments.
""".
t_websocket_init_exception_scrubbed(_Config) ->
    assert_raises_scrubbed(fun() ->
        emqx_ocpp_connection:websocket_init([req(), #{}, bad_state()])
    end).

-doc """
An exception in `websocket_handle/2` leaves the callback with the class kept
and with no client data in the reason or in the stacktrace arguments.
""".
t_websocket_handle_exception_scrubbed(_Config) ->
    assert_raises_scrubbed(fun() ->
        emqx_ocpp_connection:websocket_handle({ping, ?CLIENT_DATA}, bad_state())
    end).

-doc """
An exception in `websocket_info/2` leaves the callback with the class kept and
with no client data in the reason or in the stacktrace arguments.
""".
t_websocket_info_exception_scrubbed(_Config) ->
    assert_raises_scrubbed(fun() ->
        emqx_ocpp_connection:websocket_info(
            {call, {self(), make_ref()}, {req, ?CLIENT_DATA}}, bad_state()
        )
    end).

ws_opts() ->
    #{}.

st() ->
    st.

%% A term that is not the state of the connection, so the callback fails on it.
bad_state() ->
    {not_a_state, ?CLIENT_DATA}.

assert_raises_scrubbed(Fun) ->
    try Fun() of
        Result -> ct:fail({unexpected_return, Result})
    catch
        Class:Reason:Stacktrace ->
            ?assertEqual(error, Class),
            Printed = iolist_to_binary(io_lib:format("~p", [{Class, Reason, Stacktrace}])),
            ?assertEqual(nomatch, binary:match(Printed, ?CLIENT_DATA), Printed)
    end.
