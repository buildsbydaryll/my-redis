//! Needs the laptop test database: `cargo test --test cache -- --ignored`

use my_redis::products::{From, Products};
use my_redis::{client::Client, server};
use std::sync::Arc;

/// A database connection with its own `products`, made by `setup`, that hides the real one.
async fn database(setup: &str) -> Arc<tokio_postgres::Client> {
    database_named("postgres", setup).await
}

async fn database_named(name: &str, setup: &str) -> Arc<tokio_postgres::Client> {
    let url = format!("postgres://postgres@127.0.0.1:5433/{name}");
    let (db, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(connection);
    db.batch_execute(setup).await.unwrap();
    Arc::new(db)
}

const TABLE: &str = "CREATE TEMP TABLE products (id int PRIMARY KEY, name text NOT NULL);
    INSERT INTO products VALUES (1, 'Old')";

async fn redis() -> Client {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(server::run(listener, Default::default()));
    Client::new(&addr)
}

#[tokio::test]
#[ignore = "needs the test database on port 5433"]
async fn second_read_skips_the_database_and_rename_is_seen_at_once() {
    let products = Products::new(redis().await, database(TABLE).await)
        .await
        .unwrap();
    let read = async |id| products.name(id).await.unwrap();
    assert_eq!(read(1).await, Some(("Old".into(), From::Database)));
    assert_eq!(read(1).await, Some(("Old".into(), From::Redis)));
    assert!(products.rename(1, "New").await.unwrap());
    assert_eq!(read(1).await, Some(("New".into(), From::Database)));
    assert_eq!(read(99).await, None);
}

#[tokio::test]
#[ignore = "needs the test database on port 5433"]
async fn products_are_still_read_when_redis_is_off() {
    // Nothing listens here once the listener is dropped.
    let unused = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = unused.local_addr().unwrap().to_string();
    drop(unused);
    let products = Products::new(Client::new(&addr), database(TABLE).await)
        .await
        .unwrap();
    for _ in 0..2 {
        let found = products.name(1).await.unwrap();
        assert_eq!(found, Some(("Old".into(), From::Database)));
    }
}

#[tokio::test]
#[ignore = "needs the test database on port 5433"]
async fn readers_who_miss_together_share_one_database_read() {
    // Each real read counts itself and is slow enough for everyone to arrive during it.
    let db = database(
        "CREATE TEMP SEQUENCE reads;
         CREATE TEMP VIEW products AS
         SELECT 1 AS id, 'Old' AS name, nextval('reads') AS n, pg_sleep(0.3)::text AS wait",
    )
    .await;
    let products = Arc::new(Products::new(redis().await, db.clone()).await.unwrap());
    let readers: Vec<_> = (0..100)
        .map(|_| {
            let products = products.clone();
            tokio::spawn(async move { products.name(1).await.unwrap().unwrap().0 })
        })
        .collect();
    for reader in readers {
        assert_eq!(reader.await.unwrap(), "Old");
    }
    // A copy is in Redis now, and the finished read is no longer shared.
    assert_eq!(products.name(1).await.unwrap().unwrap().1, From::Redis);
    let count = db.query_one("SELECT last_value FROM reads", &[]);
    assert_eq!(count.await.unwrap().get::<_, i64>(0), 1);
}

#[tokio::test]
#[ignore = "needs the test database on port 5433"]
async fn two_databases_can_share_one_redis() {
    let redis = redis().await;
    let one = database(TABLE).await;
    let two = database_named("template1", &TABLE.replace("Old", "Other")).await;
    let one = Products::new(redis.clone(), one).await.unwrap();
    let two = Products::new(redis, two).await.unwrap();
    for from in [From::Database, From::Redis] {
        let found = (one.name(1).await.unwrap(), two.name(1).await.unwrap());
        let (a, b) = (found.0.unwrap(), found.1.unwrap());
        assert_eq!((a.0.as_str(), b.0.as_str()), ("Old", "Other"));
        assert!(a.1 == from && b.1 == from);
    }
}

#[tokio::test]
#[ignore = "needs the test database on port 5433"]
async fn losing_one_of_two_servers_only_loses_its_copies() {
    let (mut addrs, mut servers) = (Vec::new(), Vec::new());
    for _ in 0..2 {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        addrs.push(listener.local_addr().unwrap().to_string());
        // Its own runtime, so stopping it also ends its open connections, like a real crash.
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.spawn(server::run(listener, Default::default()));
        servers.push(runtime);
    }
    let db = database(
        "CREATE TEMP TABLE products AS SELECT id, 'p' || id AS name FROM generate_series(1, 40) id",
    )
    .await;
    let redis = Client::new(&addrs.join(","));
    let products = Products::new(redis, db).await.unwrap();
    let read_all = async || {
        let mut from_redis = 0;
        for id in 1..=40 {
            let (name, from) = products.name(id).await.unwrap().unwrap();
            assert_eq!(name, format!("p{id}"));
            from_redis += usize::from(from == From::Redis);
        }
        from_redis
    };
    assert_eq!(read_all().await, 0);
    assert_eq!(read_all().await, 40);

    servers.pop().unwrap().shutdown_background();
    let left = read_all().await;
    assert!((1..40).contains(&left), "{left} of 40 still in Redis");
    servers.pop().unwrap().shutdown_background(); // a plain drop is not allowed in async code
}
