//! Rustls backend for the Erlang module `emqx_tls`.

mod atoms;
mod tls;

rustler::init!("emqx_tls_nif");
