//! Channels: many tasks share one connection by sending messages to the task that owns it.

use crate::connection::Connection;
use crate::frame::Frame;
use bytes::Bytes;
use std::io::{Error, ErrorKind};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use tokio::time::timeout;

/// Redis answers in about a millisecond, so after this long it is stuck, and the database is quicker.
const PATIENCE: Duration = Duration::from_secs(1);

/// A command plus the return envelope for its answer.
struct Request {
    frame: Frame,
    reply: oneshot::Sender<Result<Frame, Error>>,
}

/// One Redis server, reached through the task that owns its connection.
struct Server {
    addr: String,
    requests: mpsc::Sender<Request>,
}

/// Cheap to clone: every clone talks through the same connections.
#[derive(Clone)]
pub struct Client {
    servers: Arc<[Server]>,
}

impl Client {
    /// Takes one address, or several separated by commas to split the keys between them.
    /// Connects on the first request, so an app can start while Redis is down.
    pub fn new(addrs: &str) -> Client {
        let addrs = addrs.split(',').map(str::trim).filter(|a| !a.is_empty());
        let servers: Arc<[Server]> = addrs.map(Server::new).collect();
        assert!(!servers.is_empty(), "no server address given");
        Client { servers }
    }

    /// The server that holds `key`: the one that scores highest for it. Every app with the same
    /// list agrees, in any order, and adding a server only moves the keys it wins.
    // shortcut: a stopped server's keys go to the database, not to its neighbours; keep copies on two servers if that load matters.
    fn server(&self, key: &[u8]) -> &Server {
        let best = self.servers.iter().max_by_key(|s| score(&s.addr, key));
        best.expect("new() refuses an empty list")
    }

    pub async fn get(&self, key: &str) -> Result<Option<Bytes>, Error> {
        match self.send(&[b"GET", key.as_bytes()]).await? {
            Frame::Bulk(value) => Ok(Some(value)),
            Frame::Null => Ok(None),
            other => Err(unexpected(other)),
        }
    }

    pub async fn set(&self, key: &str, value: &[u8]) -> Result<(), Error> {
        match self.send(&[b"SET", key.as_bytes(), value]).await? {
            Frame::Simple(_) => Ok(()),
            other => Err(unexpected(other)),
        }
    }

    /// Like `set`, but the server forgets the value after `life`.
    pub async fn set_for(&self, key: &str, value: &[u8], life: Duration) -> Result<(), Error> {
        let ms = life.as_millis().to_string();
        let parts: [&[u8]; 5] = [b"SET", key.as_bytes(), value, b"PX", ms.as_bytes()];
        match self.send(&parts).await? {
            Frame::Simple(_) => Ok(()),
            other => Err(unexpected(other)),
        }
    }

    pub async fn del(&self, key: &str) -> Result<(), Error> {
        match self.send(&[b"DEL", key.as_bytes()]).await? {
            Frame::Integer(_) => Ok(()),
            other => Err(unexpected(other)),
        }
    }

    async fn send(&self, parts: &[&[u8]]) -> Result<Frame, Error> {
        let server = self.server(parts[1]); // every command here is a name, then its key
        let (reply, answer) = oneshot::channel();
        let frame = Frame::command(parts);
        let closed = || Error::new(ErrorKind::BrokenPipe, "connection closed");
        // Covers the wait in line too, not only the exchange.
        let round_trip = async {
            let request = Request { frame, reply };
            server.requests.send(request).await.map_err(|_| closed())?;
            answer.await.map_err(|_| closed())?
        };
        timeout(PATIENCE, round_trip)
            .await
            .unwrap_or_else(|_| Err(too_slow()))
    }
}

impl Server {
    fn new(addr: &str) -> Server {
        let name = addr.to_string();
        let addr = name.clone();
        let mut connection = None;
        // Bounded: when 32 requests are waiting, senders wait too instead of filling memory.
        let (requests, mut inbox) = mpsc::channel::<Request>(32);

        // The manager task. It ends when the last Client is dropped. After any error it drops
        // the connection, because a late answer would be taken for the next request's, and
        // the next request opens a new one.
        tokio::spawn(async move {
            while let Some(Request { frame, reply }) = inbox.recv().await {
                if reply.is_closed() {
                    continue; // the caller stopped waiting while this was in line
                }
                let answer = timeout(PATIENCE, exchange(&mut connection, &addr, &frame)).await;
                let answer = answer.unwrap_or_else(|_| Err(too_slow()));
                if answer.is_err() {
                    connection = None;
                }
                let _ = reply.send(answer);
            }
        });
        Server {
            addr: name,
            requests,
        }
    }
}

/// FNV-1a, then a final mix because FNV alone spreads short keys unevenly. Written out because
/// the standard library's hash may change between Rust versions, and every app must agree.
fn score(addr: &str, key: &[u8]) -> u64 {
    let bytes = addr.bytes().chain([0]).chain(key.iter().copied());
    let mut hash = bytes.fold(0xcbf2_9ce4_8422_2325, |hash: u64, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
    });
    hash = (hash ^ (hash >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    hash = (hash ^ (hash >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    hash ^ (hash >> 31)
}

async fn open(addr: &str) -> Result<Connection, Error> {
    let stream = timeout(PATIENCE, TcpStream::connect(addr)).await;
    Ok(Connection::new(stream.map_err(|_| too_slow())??))
}

fn too_slow() -> Error {
    Error::new(ErrorKind::TimedOut, "redis took too long")
}

async fn exchange(
    connection: &mut Option<Connection>,
    addr: &str,
    frame: &Frame,
) -> Result<Frame, Error> {
    let connection = match connection {
        Some(open) => open,
        None => connection.insert(open(addr).await?),
    };
    connection.write_frame(frame).await?;
    connection
        .read_frame()
        .await?
        .ok_or_else(|| ErrorKind::UnexpectedEof.into())
}

fn unexpected(frame: Frame) -> Error {
    match frame {
        Frame::Error(message) => Error::other(message),
        other => Error::other(format!("unexpected reply: {other:?}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn keys_spread_evenly_and_few_move_when_a_server_joins() {
        let two = Client::new("127.0.0.1:6379, 127.0.0.1:6380");
        let swapped = Client::new("127.0.0.1:6380,127.0.0.1:6379");
        let three = Client::new("127.0.0.1:6379,127.0.0.1:6380,127.0.0.1:6381");
        let (mut on_first, mut moved) = (0, 0);
        for n in 0..10_000 {
            let key = format!("product:{n}");
            let addr = |client: &Client| client.server(key.as_bytes()).addr.clone();
            assert_eq!(addr(&two), addr(&swapped));
            on_first += usize::from(addr(&two).ends_with("6379"));
            if addr(&two) != addr(&three) {
                assert!(
                    addr(&three).ends_with("6381"),
                    "only the new one gains keys"
                );
                moved += 1;
            }
        }
        assert!((4_700..5_300).contains(&on_first), "{on_first}");
        assert!((3_000..3_700).contains(&moved), "{moved}");
    }
}
