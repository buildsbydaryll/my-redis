//! Spawning and shared state: one task per connection, one map behind a lock.

use crate::connection::Connection;
use crate::frame::Frame;
use bytes::Bytes;
use std::collections::HashMap;
use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::{TcpListener, TcpSocket};
use tokio::sync::Semaphore;

/// `Arc` lets every task own the store. The std `Mutex` is right here because
/// the lock is never held across an `.await`.
type Db = Arc<Mutex<Store>>;

pub struct Limits {
    pub connections: usize,
    /// Bytes of stored data, counting an estimate of the map's own cost.
    pub memory: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Limits {
            connections: 1000,
            memory: 100 * 1024 * 1024,
        }
    }
}

struct Entry {
    value: Bytes,
    expires: Option<Instant>,
}

impl Entry {
    fn expired(&self, now: Instant) -> bool {
        self.expires.is_some_and(|at| at <= now)
    }
}

/// What one key costs besides its own bytes, measured with a million small keys.
const OVERHEAD: usize = 256;

fn cost(key: &Bytes, value: &Bytes) -> usize {
    key.len() + value.len() + OVERHEAD
}

struct Store {
    map: HashMap<Bytes, Entry>,
    used: usize,
    limit: usize,
}

impl Store {
    fn new(limit: usize) -> Self {
        Store {
            map: HashMap::new(),
            used: 0,
            limit,
        }
    }

    /// The sweep is not instant, so an expired value can still be here. It must not be served.
    fn get(&self, key: &Bytes) -> Option<Bytes> {
        let entry = self.map.get(key)?;
        (!entry.expired(Instant::now())).then(|| entry.value.clone())
    }

    /// Returns false, and changes nothing, when the value does not fit.
    fn set(&mut self, key: Bytes, entry: Entry) -> bool {
        let old = self.map.get(&key).map_or(0, |e| cost(&key, &e.value));
        let used = self.used - old + cost(&key, &entry.value);
        if used > self.limit {
            return false;
        }
        self.used = used;
        self.map.insert(key, entry);
        true
    }

    fn remove(&mut self, key: &Bytes) -> bool {
        let Some(entry) = self.map.remove(key) else {
            return false;
        };
        self.used -= cost(key, &entry.value);
        !entry.expired(Instant::now())
    }

    // shortcut: looks at every key with the lock held, fine up to the default memory limit; sweep in parts beyond it.
    fn sweep(&mut self) {
        let now = Instant::now();
        let used = &mut self.used;
        self.map.retain(|key, entry| {
            let keep = !entry.expired(now);
            if !keep {
                *used -= cost(key, &entry.value);
            }
            keep
        });
    }
}

/// Like `TcpListener::bind`, with a longer line for new connections. The usual 128 overflows
/// when a few hundred clients arrive at once, and each one turned away waits a second to retry.
pub async fn bind(addr: &str) -> std::io::Result<TcpListener> {
    let addr = tokio::net::lookup_host(addr).await?.next();
    let addr = addr.ok_or(std::io::ErrorKind::AddrNotAvailable)?;
    let socket = if addr.is_ipv4() {
        TcpSocket::new_v4()?
    } else {
        TcpSocket::new_v6()?
    };
    socket.set_reuseaddr(true)?; // lets a restarted server take its port back at once
    socket.bind(addr)?;
    socket.listen(1024)
}

/// Serves until the caller drops it. No single connection's failure ends it.
pub async fn run(listener: TcpListener, limits: Limits) {
    let db: Db = Arc::new(Mutex::new(Store::new(limits.memory)));
    let slots = Arc::new(Semaphore::new(limits.connections));
    let mut sweep = tokio::time::interval(Duration::from_secs(1));
    loop {
        let accepted = tokio::select! {
            accepted = listener.accept() => accepted,
            _ = sweep.tick() => {
                db.lock().unwrap().sweep();
                continue;
            }
        };
        let (socket, peer) = match accepted {
            Ok(accepted) => accepted,
            Err(e) => {
                // Usually out of file handles. Pause, because retrying at once would spin.
                eprintln!("cannot accept: {e}");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        let Ok(slot) = slots.clone().try_acquire_owned() else {
            // Best effort: the peer is being turned away whether or not it hears why.
            let _ = socket
                .into_std()
                .and_then(|mut s| s.write_all(b"-ERR max number of clients reached\r\n"));
            continue;
        };
        let db = db.clone(); // another handle to the same store, not a copy of it
        tokio::spawn(async move {
            let _slot = slot; // given back when this task ends
            if let Err(e) = serve(Connection::new(socket), db).await {
                eprintln!("{peer}: {e}");
            }
        });
    }
}

async fn serve(mut connection: Connection, db: Db) -> std::io::Result<()> {
    while let Some(request) = connection.read_frame().await? {
        let response = apply(request, &db);
        connection.write_frame(&response).await?;
    }
    Ok(())
}

fn apply(request: Frame, db: &Db) -> Frame {
    let Frame::Array(items) = request else {
        return Frame::Error("ERR expected an array".into());
    };
    let mut args = Vec::new();
    for item in items {
        match item {
            Frame::Bulk(data) => args.push(data),
            _ => return Frame::Error("ERR expected bulk strings".into()),
        }
    }
    let Some((name, args)) = args.split_first() else {
        return Frame::Error("ERR empty command".into());
    };

    match (name.to_ascii_uppercase().as_slice(), args) {
        (b"PING", []) => Frame::Simple("PONG".into()),
        (b"GET", [key]) => db.lock().unwrap().get(key).map_or(Frame::Null, Frame::Bulk),
        (b"SET", [key, value, options @ ..]) => {
            let expires = match options {
                [] => None,
                [unit, amount] => match deadline(unit, amount) {
                    Some(at) => Some(at),
                    None => return Frame::Error("ERR invalid expire option".into()),
                },
                _ => return Frame::Error("ERR syntax error".into()),
            };
            let value = value.clone();
            if db
                .lock()
                .unwrap()
                .set(key.clone(), Entry { value, expires })
            {
                Frame::Simple("OK".into())
            } else {
                Frame::Error("OOM memory limit reached".into())
            }
        }
        (b"DEL", [key]) => Frame::Integer(db.lock().unwrap().remove(key).into()),
        _ => Frame::Error("ERR unknown command or wrong arguments".into()),
    }
}

/// Reads `EX seconds` or `PX milliseconds`. Zero, junk and overflow are all refused.
fn deadline(unit: &[u8], amount: &[u8]) -> Option<Instant> {
    let amount: u64 = std::str::from_utf8(amount).ok()?.parse().ok()?;
    let life = match unit.to_ascii_uppercase().as_slice() {
        b"EX" => Duration::from_secs(amount),
        b"PX" => Duration::from_millis(amount),
        _ => return None,
    };
    Instant::now().checked_add(life).filter(|_| amount > 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(value: &'static str, life: Option<Duration>) -> Entry {
        Entry {
            value: value.into(),
            expires: life.map(|life| Instant::now() + life),
        }
    }

    #[test]
    fn the_memory_count_follows_every_change() {
        let mut store = Store::new(2 * OVERHEAD + 10);
        assert!(store.set("a".into(), entry("1", None)));
        assert!(store.set("b".into(), entry("1", Some(Duration::ZERO))));
        assert!(
            !store.set("c".into(), entry("1", None)),
            "third key is over"
        );
        assert!(!store.set("a".into(), entry("too long now", None)));
        assert_eq!(
            store.get(&"a".into()).unwrap(),
            "1",
            "refusal keeps the old"
        );
        assert!(
            store.set("a".into(), entry("22", None)),
            "replacing is not adding"
        );

        assert_eq!(store.get(&"b".into()), None, "expired but not swept yet");
        store.sweep();
        assert_eq!((store.map.len(), store.used), (1, OVERHEAD + 3));
        assert!(store.remove(&"a".into()));
        assert!(!store.remove(&"a".into()));
        assert_eq!(store.used, 0);
    }
}
