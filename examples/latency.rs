//! Compares one read from Redis with one from the database in `DATABASE_URL`, or the test one.
//! Needs a running server: `cargo run --release --example latency`

use my_redis::{client::Client, products};
use std::time::{Duration, Instant};

/// Few enough to be polite to a shared database.
const READS: usize = 100;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let db = products::connect().await?;
    let redis = Client::new(&my_redis::addr());
    redis.set("latency", b"Notebook").await?;

    let (mut cache, mut database) = (Vec::new(), Vec::new());
    // Taking turns means a busy moment on the machine hits both sides alike.
    for _ in 0..READS {
        let start = Instant::now();
        redis.get("latency").await?;
        cache.push(start.elapsed());
        let start = Instant::now();
        db.query_opt("SELECT name FROM products WHERE id = $1", &[&1])
            .await?;
        database.push(start.elapsed());
    }
    report("redis", cache);
    report("database", database);
    Ok(())
}

fn report(name: &str, mut times: Vec<Duration>) {
    times.sort();
    let (median, p90) = (times[READS / 2], times[READS * 9 / 10]);
    println!("{name}: median {median:?}, 90th percentile {p90:?}");
}
