%%--------------------------------------------------------------------
%% Copyright (c) 2022-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_connector_lib).

%% connectivity check
-export([
    http_connectivity/2,
    tcp_connectivity/3,
    to_hackney_tls_client_opts/1
]).

-export([resolve_dns/2]).

-spec http_connectivity(uri_string:uri_string(), timeout()) ->
    ok | {error, Reason :: term()}.
http_connectivity(Url, Timeout) ->
    case emqx_http_lib:uri_parse(Url) of
        {ok, #{host := Host, port := Port}} ->
            tcp_connectivity(Host, Port, Timeout);
        {error, Reason} ->
            {error, Reason}
    end.

-spec tcp_connectivity(
    Host :: inet:socket_address() | inet:hostname(),
    Port :: inet:port_number(),
    timeout()
) ->
    ok | {error, Reason :: term()}.
tcp_connectivity(Host, Port, Timeout) ->
    case gen_tcp:connect(Host, Port, emqx_utils:ipv6_probe([]), Timeout) of
        {ok, Sock} ->
            gen_tcp:close(Sock),
            ok;
        {error, Reason} ->
            {error, Reason}
    end.

%% @doc Mostly for meck.
resolve_dns(DNS, Type) ->
    inet_res:lookup(DNS, in, Type).

-doc """
Wrapper for `emqx_tls_lib:to_client_opts/1` when construction options for `hackney`.

`hackney` is a bit clunky and has weird options.  In particular, even if one sets
`verify_none` in their TLS options, if `{insecure, true}` is not also specified, `hackney`
will ignore the former and force `verify_peer`...

When SSL is disabled, the URL scheme can still select HTTPS. `hackney` then
applies its own defaults: verification with the CA certificates of the OS and a
hostname check. Only the signature schemes are set in that case, as for enabled
SSL options. `hackney` merges them with its defaults.
""".
to_hackney_tls_client_opts(#{} = SSLOpts0) ->
    case emqx_tls_lib:to_client_opts(SSLOpts0) of
        [] ->
            emqx_tls_lib:to_disabled_client_signature_opts(SSLOpts0);
        SSLOpts1 ->
            case proplists:get_value(verify, SSLOpts1, undefined) of
                verify_none ->
                    [{insecure, true} | SSLOpts1];
                _ ->
                    SSLOpts1
            end
    end.
