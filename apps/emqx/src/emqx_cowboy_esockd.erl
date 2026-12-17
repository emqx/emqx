%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_cowboy_esockd).

-moduledoc """
Runs cowboy's HTTP/1.1, HTTP/2 and WebSocket code on an esockd listener.

esockd accepts the socket and applies the listener's connection limits, rate
limit and access rules. It then calls `start_link/4` through the listener's
`connection_mfargs`. The new process runs esockd's proxy protocol and TLS
upgrades, then calls `cowboy_http:init/6` or `cowboy_http2:init/6` with the
same arguments that cowboy's own `cowboy_clear` and `cowboy_tls` give them.

cowboy reads and writes the socket only through a transport module, and
matches the active-mode messages against the socket term it got. So the
process gives cowboy the plain `gen_tcp` port or `ssl` socket from inside the
esockd socket record, and ranch's stateless `ranch_tcp` or `ranch_ssl`
module. The proxy protocol information goes to cowboy in the format of
`ranch_proxy_header:proxy_info()`, which `cowboy_req:proxy_header/1` returns.
""".

-include_lib("esockd/include/esockd.hrl").

-export([esockd_options/3, open/3, listen_on/1]).
-export([start_link/4, init/4]).
-export([proxy_info/1]).
-export([classify_shutdown/1]).

-type proxy_socket() :: #proxy_socket{}.

%% The defaults that `ranch_tcp' applies to a listen socket.
-define(TCP_DEFAULTS, [
    binary,
    {packet, raw},
    {reuseaddr, true},
    {backlog, 1024},
    {nodelay, true},
    {send_timeout, 30000},
    {send_timeout_close, true}
]).

%% The ALPN list that `cowboy:start_tls/3' adds to every TLS listener.
-define(ALPN, [<<"h2">>, <<"http/1.1">>]).

%% The time a connection gets to stop when the listener stops, the same as the
%% ranch default.
-define(SHUTDOWN, 5000).

-doc """
Return the options for `esockd:open/3` that run cowboy on the listener `Ref`
with the cowboy protocol options `ProtoOpts`.

`Opts` are the esockd options of the listener: acceptors, limits, access rules,
proxy protocol, `tcp_options` and, for TLS, `ssl_options`. The function adds:

- the TCP defaults that ranch gives a cowboy listener, below `tcp_options`;
- the ALPN list `h2, http/1.1` that cowboy gives a TLS listener, unless
  `ssl_options` already has one;
- `proxy_header` in `ProtoOpts`, from the esockd `proxy_protocol` option, so the
  two cannot disagree;
- `{classify_shutdown, fun classify_shutdown/1}`: cowboy connections exit with
  `{shutdown, Reason}` on every close, and esockd would report each one at
  error level.
""".
-spec esockd_options(atom(), cowboy:opts(), [esockd:option()]) -> [esockd:option()].
esockd_options(Ref, ProtoOpts0, Opts0) ->
    TcpOpts = emqx_utils:merge_opts(?TCP_DEFAULTS, proplists:get_value(tcp_options, Opts0, [])),
    Opts1 = lists:keystore(tcp_options, 1, Opts0, {tcp_options, TcpOpts}),
    Opts =
        case lists:keyfind(ssl_options, 1, Opts1) of
            {ssl_options, SslOpts} ->
                lists:keystore(ssl_options, 1, Opts1, {ssl_options, ensure_alpn(SslOpts)});
            false ->
                Opts1
        end,
    ProtoOpts = ProtoOpts0#{
        proxy_header => proplists:get_bool(proxy_protocol, Opts),
        ranch_remove_connection => false
    },
    [
        {connection_mfargs, {?MODULE, start_link, [Ref, ProtoOpts]}},
        {classify_shutdown, fun ?MODULE:classify_shutdown/1},
        {shutdown, ?SHUTDOWN}
        | lists:foldl(fun proplists:delete/2, Opts, [
            connection_mfargs, classify_shutdown, shutdown
        ])
    ].

-doc """
Open the esockd listener `Id` on `ListenOn`, with options from `esockd_options/3`.

A TLS listener without a certificate is refused with `{error, no_cert}`, as
`ranch_ssl:listen/1` refuses it. esockd would start it, and then every TLS
handshake would fail.
""".
-spec open(atom(), esockd:listen_on(), [esockd:option()]) -> {ok, pid()} | {error, term()}.
open(Id, ListenOn, Opts) ->
    case has_cert(proplists:get_value(ssl_options, Opts)) of
        true -> esockd:open(Id, ListenOn, Opts);
        false -> {error, no_cert}
    end.

%% The keys that `ranch_ssl:listen/1' accepts as a certificate.
has_cert(undefined) ->
    true;
has_cert(SslOpts) ->
    lists:any(
        fun(Key) -> lists:keymember(Key, 1, SslOpts) end,
        [cert, certfile, certs_keys, sni_fun, sni_hosts, user_lookup_fun]
    ).

-doc "Return the address that the running esockd listener `Id` listens on.".
-spec listen_on(atom()) -> {ok, esockd:listen_on()} | error.
listen_on(Id) ->
    case [ListenOn || {{ListenerId, ListenOn}, _Pid} <- esockd:listeners(), ListenerId =:= Id] of
        [ListenOn | _] -> {ok, ListenOn};
        [] -> error
    end.

ensure_alpn(SslOpts) ->
    case lists:keymember(alpn_preferred_protocols, 1, SslOpts) of
        true -> SslOpts;
        false -> [{alpn_preferred_protocols, ?ALPN} | SslOpts]
    end.

-doc "The esockd `connection_mfargs` callback. Starts one connection process.".
-spec start_link(esockd_transport, esockd_transport:socket(), atom(), cowboy:opts()) ->
    {ok, pid()}.
start_link(esockd_transport, Sock, Ref, ProtoOpts) ->
    {ok, proc_lib:spawn_link(?MODULE, init, [self(), Sock, Ref, ProtoOpts])}.

-doc false.
-spec init(pid(), esockd_transport:socket(), atom(), cowboy:opts()) -> no_return().
init(Parent, RawSock, Ref, ProtoOpts) ->
    case esockd_transport:wait(RawSock) of
        {ok, Sock} ->
            {Transport, Socket} = transport(Sock),
            ProxyInfo = proxy_info(Sock, ProtoOpts),
            Protocol = protocol(Transport, Socket, ProtoOpts),
            _ =
                case maps:get(connection_type, ProtoOpts, supervisor) of
                    worker -> ok;
                    supervisor -> process_flag(trap_exit, true)
                end,
            case Protocol of
                cowboy_http ->
                    cowboy_http:init(Parent, Ref, Socket, Transport, ProxyInfo, ProtoOpts);
                cowboy_http2 ->
                    cowboy_http2:init(Parent, Ref, Socket, Transport, ProxyInfo, ProtoOpts)
            end;
        {error, Reason} ->
            ok = esockd_transport:fast_close(RawSock),
            exit_on_sock_error(Reason)
    end.

transport(#proxy_socket{socket = Sock}) ->
    transport(Sock);
transport(#ssl_socket{ssl = SslSock}) ->
    {ranch_ssl, SslSock};
transport(Port) when is_port(Port) ->
    {ranch_tcp, Port}.

%% The same choice as cowboy_tls and cowboy_clear.
protocol(ranch_ssl, Socket, ProtoOpts) ->
    case ssl:negotiated_protocol(Socket) of
        {ok, <<"h2">>} ->
            cowboy_http2;
        _ ->
            case maps:get(alpn_default_protocol, ProtoOpts, http) of
                http -> cowboy_http;
                http2 -> cowboy_http2
            end
    end;
protocol(ranch_tcp, _Socket, ProtoOpts) ->
    case maps:get(protocols, ProtoOpts, [http2, http]) of
        [http2] -> cowboy_http2;
        [_ | _] -> cowboy_http
    end.

%% esockd returns the plain socket for a PROXY v1 `UNKNOWN' or a v2 `LOCAL'
%% header. ranch returns the header with `command => local' for both. esockd
%% does not keep the header version.
proxy_info(#proxy_socket{} = Sock, _ProtoOpts) ->
    proxy_info(Sock);
proxy_info(_Sock, #{proxy_header := true}) ->
    #{version => 2, command => local};
proxy_info(_Sock, _ProtoOpts) ->
    undefined.

-doc """
Convert esockd's proxy protocol socket to the map that
`cowboy_req:proxy_header/1` returns for a ranch listener.

esockd does not keep the header version. The function gives `version => 2`
when the header has v2 TLVs, otherwise `version => 1`.
""".
-spec proxy_info(proxy_socket()) -> ranch_proxy_header:proxy_info().
proxy_info(#proxy_socket{
    inet = Inet,
    src_addr = SrcAddr,
    src_port = SrcPort,
    dst_addr = DstAddr,
    dst_port = DstPort,
    pp2_additional_info = TLVs
}) ->
    Info = #{
        version => version(TLVs),
        command => proxy,
        transport_family => family(Inet),
        transport_protocol => stream,
        src_address => SrcAddr,
        src_port => SrcPort,
        dest_address => DstAddr,
        dest_port => DstPort
    },
    lists:foldl(fun tlv/2, Info, TLVs).

version([]) -> 1;
version([_ | _]) -> 2.

family(inet4) -> ipv4;
family(inet6) -> ipv6;
family(unix) -> unix;
family(_) -> undefined.

tlv({pp2_alpn, ALPN}, Info) ->
    Info#{alpn => ALPN};
tlv({pp2_authority, Authority}, Info) ->
    Info#{authority => Authority};
tlv({pp2_netns, NetNS}, Info) ->
    Info#{netns => NetNS};
tlv({pp2_ssl, Fields}, Info) ->
    Info#{ssl => ssl_tlv(Fields)};
%% PP2_TYPE_UNIQUE_ID, which esockd does not parse.
tlv({{pp2_raw, 16#05}, UniqueID}, Info) ->
    Info#{unique_id => UniqueID};
tlv({{pp2_raw, Type}, Value}, Info) ->
    Info#{raw_tlvs => [{Type, Value} | maps:get(raw_tlvs, Info, [])]};
%% ranch checks the CRC32C TLV and does not return it.
tlv(_, Info) ->
    Info.

ssl_tlv(Fields) ->
    Client = [
        Flag
     || {Key, Flag} <- [
            {pp2_ssl_client, ssl},
            {pp2_ssl_client_cert_conn, cert_conn},
            {pp2_ssl_client_cert_sess, cert_sess}
        ],
        proplists:get_value(Key, Fields, false)
    ],
    SSL = #{client => Client, verified => proplists:get_value(pp2_ssl_verify, Fields) =:= success},
    lists:foldl(fun ssl_tlv/2, SSL, Fields).

ssl_tlv({pp2_ssl_version, V}, SSL) -> SSL#{version => V};
ssl_tlv({pp2_ssl_cipher, V}, SSL) -> SSL#{cipher => V};
ssl_tlv({pp2_ssl_sig_alg, V}, SSL) -> SSL#{sig_alg => V};
ssl_tlv({pp2_ssl_key_alg, V}, SSL) -> SSL#{key_alg => V};
ssl_tlv({pp2_ssl_cn, V}, SSL) -> SSL#{cn => V};
ssl_tlv(_, SSL) -> SSL.

%% The same exits as `emqx_connection', so esockd counts the same shutdown
%% reasons for every listener type.
exit_on_sock_error(Reason) when
    Reason =:= closed; Reason =:= einval; Reason =:= enotconn
->
    exit(normal);
exit_on_sock_error(timeout) ->
    exit({shutdown, ssl_upgrade_timeout});
exit_on_sock_error(Reason) ->
    exit({shutdown, emqx_connection_util:sock_error_shutdown(Reason)}).

-doc """
Name the shutdown counter for the `Reason` of a cowboy connection that exits
with `{shutdown, Reason}`. esockd calls it for a `Reason` that it cannot count
itself. cowboy's HTTP/1.1 and HTTP/2 connections stop with
`{Class, Reason, HumanReadable}`:

- `socket_error`: the socket reason, as for an MQTT connection. `closed` is the
  usual end of an HTTP connection.
- `connection_error`: the HTTP error code, for example `protocol_error` or
  `enhance_your_calm`, or `timeout` for an idle connection.
- `internal_error` with `timeout`, or `stop` with `timeout`: the connection was idle.
- `stop`: a graceful stop, such as an HTTP/2 GOAWAY or a listener shutdown.

After the WebSocket upgrade, `emqx_ws_connection` stops with the reason the
socket closed for, from `cowboy_websocket_linger`:

- the status code of a close frame from the client: `remote`, the same name as
  for a close frame without a code;
- `{error, sock_closed}`, `{error, {sock_error, Reason}}`, or
  `{error, badframe | badsize | badencoding}`: the socket reason, as above.

Any other reason raises `function_clause`, and esockd reports it at error level.
""".
-spec classify_shutdown(term()) -> atom().
classify_shutdown({socket_error, Reason, _Human}) ->
    socket_error(Reason);
classify_shutdown({connection_error, Reason, _Human}) when is_atom(Reason) ->
    Reason;
classify_shutdown({internal_error, timeout, _Human}) ->
    timeout;
classify_shutdown({stop, timeout, _Human}) ->
    timeout;
classify_shutdown({stop, _Reason, _Human}) ->
    stop;
classify_shutdown(Code) when is_integer(Code) ->
    remote;
classify_shutdown({error, {sock_error, Reason}}) ->
    socket_error(Reason);
classify_shutdown({error, Reason}) ->
    socket_error(Reason).

socket_error(Reason) when is_atom(Reason) ->
    Reason;
socket_error({tls_alert, {Kind, _Text}}) when is_atom(Kind) ->
    Kind;
socket_error(_Reason) ->
    sock_error.
