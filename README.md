<a id="readme-top"></a>

<div align="center">

# my-redis

**A small Redis client and server, built from scratch in Rust to learn how Redis works inside.**

[![Tests][tests-shield]][tests-url]
[![Rust][rust-shield]][rust-url]
[![Tokio][tokio-shield]][tokio-url]
[![PostgreSQL][postgres-shield]][postgres-url]

<a href="#about">About</a> &nbsp;&bull;&nbsp;
<a href="#architecture">Architecture</a> &nbsp;&bull;&nbsp;
<a href="#what-i-built-and-what-happens-without-it">With and without</a> &nbsp;&bull;&nbsp;
<a href="#how-it-works">How it works</a> &nbsp;&bull;&nbsp;
<a href="#performance">Performance</a> &nbsp;&bull;&nbsp;
<a href="#getting-started">Getting started</a>

<img src=".assets/demo.gif" alt="A read misses in Redis, goes to PostgreSQL through an SSH tunnel, and is saved in Redis. The second read is answered by Redis alone." width="900">

</div>

<details>
  <summary>Table of contents</summary>

- [About](#about)
  - [Built with](#built-with)
- [Architecture](#architecture)
- [What I built, and what happens without it](#what-i-built-and-what-happens-without-it)
- [How it works](#how-it-works)
- [Performance](#performance)
- [Getting started](#getting-started)
  - [Prerequisites](#prerequisites)
  - [Run it](#run-it)
- [Usage](#usage)
- [Tests](#tests)
- [License](#license)
- [References](#references)

</details>

## About

Redis keeps data in memory, so apps often put it in front of a slower database and ask it first. I wanted to know what it takes to build that, so I followed the ideas in the [Tokio tutorial](https://tokio.rs/tokio/tutorial) and wrote both sides: a **server** that stores values and a **client** that many tasks can share.

Then I put it in front of a real PostgreSQL database that holds a small list of products. The example app looks up a product's name by its number, and can rename it. Whenever this page says "Redis" from here on, it means my server.

After that I tried to break it. I flooded it with connections, filled its memory, froze it, and killed one of two servers in the middle of a run. The limits, timeouts and key splitting described below came out of that.

It speaks the real Redis protocol, so [mini-redis](https://github.com/tokio-rs/mini-redis), the example project from Tokio's authors, can talk to it in both directions.

### Built with

| Crate | What it does here |
|---|---|
| [tokio](https://docs.rs/tokio/latest/tokio/) | Runs the tasks, sockets, channels and timers |
| [bytes](https://docs.rs/bytes/latest/bytes/) | Holds values that can be shared without copying them |
| [tokio-postgres](https://docs.rs/tokio-postgres/latest/tokio_postgres/) | Talks to PostgreSQL |

There is no Redis library in the project. The protocol, the store and the client are all written here.

<p align="right">(<a href="#readme-top">back to top</a>)</p>

## Architecture

<picture>
  <source media="(prefers-color-scheme: dark)" srcset=".assets/architecture-dark.png">
  <img src=".assets/architecture-light.png" alt="Three tasks in client 1 send requests through a channel to a manager, which owns one connection to the server. The server runs one task per client, and those tasks share one map behind a lock. When a value is missing, the client asks PostgreSQL through an SSH tunnel.">
</picture>

Solid lines are requests and dashed lines are answers. A **task** is a small job that Tokio runs alongside many others, like a very light thread. The database in the picture was on another computer, reached through an SSH tunnel, which is an encrypted connection between two machines. You don't need one to run the project.

| File | Its job |
|---|---|
| [`src/frame.rs`](src/frame.rs) | Turns bytes into Redis messages and back |
| [`src/connection.rs`](src/connection.rs) | Reads and writes whole messages on a socket |
| [`src/server.rs`](src/server.rs) | Accepts clients and keeps the shared map |
| [`src/client.rs`](src/client.rs) | Shares one connection per server between many tasks |
| [`src/products.rs`](src/products.rs) | Asks Redis first, then PostgreSQL |

<p align="right">(<a href="#readme-top">back to top</a>)</p>

## What I built, and what happens without it

| What I built | With it | Without it |
|---|---|---|
| **Copies kept in memory** | A repeated read is answered by Redis. | Every read makes the full trip to the database: 109 ms instead of 0.55 ms, with the database on another computer. |
| **Framing** | The server finds where each message starts and ends. | A message that arrives in pieces is misread. |
| **A task for each client** | Clients are served side by side. | One slow client makes everyone else wait. |
| **One shared map behind a lock** | Every client sees the same values. | A value saved by one client is invisible to the others. |
| **A channel to one connection** | Many tasks share a connection, one request at a time. | Tasks sharing a connection get each other's answers, or each one opens its own and uses up the server's places. |
| **Copies that expire** | A copy lasts 60 seconds at most, and renaming a product removes it. | People keep seeing the product's old name. |
| **Limits on clients and memory** | Extra clients and data are refused, and the server stays up. | In my test, the server ran out of file handles for new connections, shut down, and lost every copy. |
| **Timeout and reconnect** | After one second, the app asks the database instead. | If Redis freezes, the app waits forever. |
| **Shared database reads** | 100 people asking at once cause one database read. | All 100 go to the database together. |
| **Keys split across servers** | When I stopped one of two servers, the app kept working and the other kept its copies. | One server holds every copy, so losing it sends every read back to the slow database. |
| **Separate keys for each database** | Two databases can use the same Redis safely. | Product 1 from one database shows up as product 1 from the other. |

<p align="right">(<a href="#readme-top">back to top</a>)</p>

## How it works

Each topic opens on its own, so you can read only the ones you want. The explanations stand without the code, which is there for readers who know some Rust.

<details>
  <summary><b>Framing</b>: finding whole messages in a stream of bytes</summary>
  <br>

TCP delivers bytes, not messages. One `SET` can arrive in three pieces, and two commands can arrive in one. The connection keeps what it has received so far and asks the parser whether the front of it is a complete message, called a frame, yet:

```rust
if let Some((frame, len)) = Frame::parse(&self.buffer)? {
    if len > MAX_FRAME {
        return Err(too_large());
    }
    self.buffer.advance(len);
```

`None` means "keep waiting", and an error means the bytes can never become a valid message, so the connection closes. A message can be at most 1 MB, and the server disconnects anyone who takes more than 10 seconds to finish one. Otherwise they could fill its memory by never finishing.

[Tokio tutorial: Framing](https://tokio.rs/tokio/tutorial/framing) &nbsp;&bull;&nbsp; [The Redis protocol](https://redis.io/docs/latest/develop/reference/protocol-spec/)

</details>

<details>
  <summary><b>Spawning</b>: one task for each client</summary>
  <br>

The server starts a Tokio task for every client that connects. Tasks are much lighter than threads, and one that is waiting for its client doesn't hold up the others.

```rust
tokio::spawn(async move {
    let _slot = slot; // given back when this task ends
    if let Err(e) = serve(Connection::new(socket), db).await {
        eprintln!("{peer}: {e}");
    }
});
```

The `slot` is one of 1,000. When none are left, the next client gets an error instead of a place. If accepting a client fails, for example because the computer has run out of file handles, the server waits a moment and carries on.

[Tokio tutorial: Spawning](https://tokio.rs/tokio/tutorial/spawning)

</details>

<details>
  <summary><b>Shared state</b>: one map that every task can use</summary>
  <br>

```rust
type Db = Arc<Mutex<Store>>;
```

`Mutex` is a lock: one task at a time can touch the store. `Arc` keeps the store alive for as long as any task still uses it. Tokio has a lock of its own, made for holding on to while you wait for something. This one is only held for a quick lookup and never while waiting for the network, so the standard library's simpler lock is enough.

The store counts how many bytes it holds and refuses new values above 100 MB. Once a second it removes the keys that have expired.

[Tokio tutorial: Shared state](https://tokio.rs/tokio/tutorial/shared-state)

</details>

<details>
  <summary><b>Channels</b>: many tasks, one connection</summary>
  <br>

A connection can only carry one conversation, so one manager task owns it. Every other task sends the manager a request, together with a one-time channel for the answer:

```rust
struct Request {
    frame: Frame,
    reply: oneshot::Sender<Result<Frame, Error>>,
}
```

The channel holds 32 requests. When it is full, a task has to wait before it can add another, so the queue itself can never grow without end.

This side has a time limit too: the app waits one second for an answer and then gives up. The manager drops that connection, because a late answer would be mistaken for the answer to the next question, and opens a new one for the next request.

[Tokio tutorial: Channels](https://tokio.rs/tokio/tutorial/channels)

</details>

<details>
  <summary><b>Cache-aside</b>: ask Redis first, then the database</summary>
  <br>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset=".assets/read-twice-dark.png">
  <img src=".assets/read-twice-light.png" width="420" alt="The first read misses in Redis, goes to the database, and saves a copy for 60 seconds. The second read is answered by Redis alone.">
</picture>

PostgreSQL always holds the truth. A rename changes the database first and then deletes the copy, so the next read fetches the new name. One gap remains: a read that fetched the old name just before the rename can save its copy just after, and that copy lasts until its 60 seconds are up. If Redis is down, reads still work and are only slower.

Two databases can share one Redis, even when both have a product 1, because every key starts with where it came from. That is the database's name plus an ID that each PostgreSQL server creates when it is first set up. The name alone is not enough, since two servers can both have a database called `postgres`.

[The cache-aside pattern](https://learn.microsoft.com/en-us/azure/architecture/patterns/cache-aside)

</details>

<details>
  <summary><b>Shared database reads</b>: when a popular copy expires</summary>
  <br>

When a copy that everyone wants expires, everyone misses at the same moment. This is called a cache stampede. Here, the first reader leaves an empty cell under the product's number and starts the database read. Anyone else who misses finds that cell and waits for it to be filled:

```rust
let cell = self.loading.lock().unwrap().entry(id).or_default().clone();
let load = || self.load(id, usable);
let name = cell.get_or_try_init(load).await.cloned();
```

A test sends 100 readers at once and counts the database reads. It counts 1, and it counted 100 when I took the sharing out.

[Cache stampede](https://en.wikipedia.org/wiki/Cache_stampede)

</details>

<details>
  <summary><b>Splitting keys</b>: using more than one server</summary>
  <br>

Give the client several addresses and it picks one server for each key. It mixes the server's address and the key into one number, a hash, and takes the server with the highest:

```rust
let best = self.servers.iter().max_by_key(|s| score(&s.addr, key));
```

This is called rendezvous hashing. Every app with the same list makes the same choice, so the servers never need to talk to each other. Adding a third server doesn't change the numbers of the first two, so a key only moves if the new server scores highest for it. That is about a third of them.

If a server stops, its keys are read from PostgreSQL until it comes back.

[Rendezvous hashing](https://en.wikipedia.org/wiki/Rendezvous_hashing)

</details>

<p align="right">(<a href="#readme-top">back to top</a>)</p>

## Performance

<picture>
  <source media="(prefers-color-scheme: dark)" srcset=".assets/speed-dark.png">
  <img src=".assets/speed-light.png" width="420" alt="One read took 109 milliseconds from PostgreSQL and 0.55 milliseconds from Redis.">
</picture>

These are the middle times of 100 reads each. PostgreSQL was on a remote server reached through an SSH tunnel, and Redis was on my laptop, so most of the gap is probably the trip. Saving that trip is what the copy is for.

The two kinds of read took turns, so Redis sat idle for about 109 ms before each one, and a program that has been idle takes longer to answer. Back to back, reads are much faster, which is why one client below manages 39,000 a second.

One server under load, with every client reading the same small value as fast as it can:

| Clients | Reads a second |
|---:|---:|
| 1 | 39,000 |
| 50 | 216,000 |
| 500 | 313,000 |
| 900 | 325,000 |

Each number is the middle of three runs, with the server and the clients sharing one laptop (AMD Ryzen 5 7535HS). To measure your own, follow [Getting started](#getting-started) first, because `latency` needs the PostgreSQL database from there. Then start a server with `cargo run --release --bin server` and run one of these:

```sh
cargo run --release --example load      # reads a second
cargo run --release --example latency   # Redis against PostgreSQL
```

With the database on your own computer, the gap will be much smaller than mine. `load` opens up to 900 connections, so if it stops with "too many open files", run `ulimit -n 4096` in both terminals and start again.

<p align="right">(<a href="#readme-top">back to top</a>)</p>

## Getting started

### Prerequisites

- [Rust](https://rustup.rs) 1.95 (the version I used)
- Docker or Podman, only for the PostgreSQL examples

### Run it

```sh
git clone https://github.com/buildsbydaryll/my-redis.git
cd my-redis
```

Start the server:

```sh
cargo run --bin server
```

Then use a second terminal:

```sh
cargo run --bin client set foo bar   # OK
cargo run --bin client get foo       # bar
```

The server only listens on your own computer, at `127.0.0.1:6379`. It has no password, so keep it there.

To add PostgreSQL, start a throwaway database with three made-up products. With Podman, type `podman` instead of `docker`:

```sh
docker run -d --rm --name my-redis-test-db -p 127.0.0.1:5433:5432 \
  -e POSTGRES_HOST_AUTH_METHOD=trust docker.io/library/postgres:18.7-alpine3.24
```

Give it a few seconds to start, then load the products:

```sh
docker exec -i my-redis-test-db psql -U postgres < testdb.sql
```

`docker stop my-redis-test-db` removes it again.

<p align="right">(<a href="#readme-top">back to top</a>)</p>

## Usage

**Read a product twice.** The first read comes from the database and the second from Redis:

```sh
cargo run --bin product get 1             # Notebook (from Database, ...)
cargo run --bin product get 1             # Notebook (from Redis, ...)
cargo run --bin product rename 1 Journal  # renamed
cargo run --bin product get 1             # Journal (from Database, ...)
```

**Share one connection between five tasks:**

```sh
cargo run --bin client demo
```

**Split the keys between two servers.** Keep the first one running and start a second:

```sh
REDIS_ADDR=127.0.0.1:6380 cargo run --bin server
```

Then list both for the app:

```sh
REDIS_ADDR=127.0.0.1:6379,127.0.0.1:6380 cargo run --bin product get 2
```

To see the split, read products 1, 2 and 3 twice so that Redis has them all, then stop one server and read them again within a minute. The ones that now say `from Database` were on the server you stopped. With only three products, they can all land on the same server, so if nothing changes, try stopping the other one instead.

The server understands four commands:

| Command | What it does |
|---|---|
| `PING` | Answers `PONG` |
| `GET key` | Returns the value, or nil |
| `SET key value [EX seconds \| PX milliseconds]` | Saves a value, with an optional lifetime |
| `DEL key` | Removes one key |

Two settings change where the programs connect:

| Variable | Default |
|---|---|
| `REDIS_ADDR` | `127.0.0.1:6379` |
| `DATABASE_URL` | The throwaway database above. Put its password in `PGPASSWORD`, not in the address. |

The connection to PostgreSQL is not encrypted. Use a database on your own computer, or reach a remote one through an SSH tunnel as I did.

<p align="right">(<a href="#readme-top">back to top</a>)</p>

## Tests

```sh
cargo test                              # 12 tests, nothing to set up
cargo test --test cache -- --ignored    # 5 more, using the database above
```

The tests start their own Redis servers, so it doesn't matter whether yours is running. They cover messages that arrive one byte at a time, 200 tasks sharing one connection, a full server, a frozen server, Redis being off, and losing one of two servers. GitHub runs all 17 on every push.

<p align="right">(<a href="#readme-top">back to top</a>)</p>

## License

Released under the [MIT License](LICENSE).

<p align="right">(<a href="#readme-top">back to top</a>)</p>

## References

- [Tokio tutorial](https://tokio.rs/tokio/tutorial), where the starting ideas came from
- [mini-redis](https://github.com/tokio-rs/mini-redis), the project I tested against
- [Redis protocol specification](https://redis.io/docs/latest/develop/reference/protocol-spec/)
- README layout inspired by [EventualShop](https://github.com/AntonioFalcaoJr/EventualShop) and [Best-README-Template](https://github.com/othneildrew/Best-README-Template)

<p align="right">(<a href="#readme-top">back to top</a>)</p>

[tests-shield]: https://img.shields.io/github/actions/workflow/status/buildsbydaryll/my-redis/ci.yml?branch=main&style=for-the-badge&label=Tests
[tests-url]: https://github.com/buildsbydaryll/my-redis/actions/workflows/ci.yml
[rust-shield]: https://img.shields.io/badge/Rust-2024_edition-2d3142?style=for-the-badge&logo=rust&logoColor=white
[rust-url]: https://www.rust-lang.org/
[tokio-shield]: https://img.shields.io/badge/Tokio-async-4f5d75?style=for-the-badge
[tokio-url]: https://tokio.rs/
[postgres-shield]: https://img.shields.io/badge/PostgreSQL-database-bf4520?style=for-the-badge&logo=postgresql&logoColor=white
[postgres-url]: https://www.postgresql.org/
