//! A small Redis: the wire format (`frame`), a framed socket (`connection`),
//! the shared store and server (`server`), a client many tasks can share (`client`),
//! and product reads that try Redis before the database (`products`).

pub mod client;
pub mod connection;
pub mod frame;
pub mod products;
pub mod server;

/// All programs read `REDIS_ADDR`. For clients it can list several servers, separated by commas.
/// The default is loopback only, because there is no password.
pub fn addr() -> String {
    std::env::var("REDIS_ADDR").unwrap_or_else(|_| "127.0.0.1:6379".into())
}
