//! How many reads a second one server answers as more clients connect.
//! Needs a running server: `cargo run --release --example load`

use my_redis::client::Client;
use std::time::{Duration, Instant};

const RUN: Duration = Duration::from_secs(3);

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let addr = my_redis::addr();
    Client::new(&addr).set("load", b"Notebook").await?;
    for clients in [1, 50, 500, 900] {
        let end = Instant::now() + RUN;
        let tasks: Vec<_> = (0..clients)
            .map(|_| {
                let client = Client::new(&addr); // its own connection
                tokio::spawn(async move {
                    let mut reads = 0;
                    while Instant::now() < end {
                        client.get("load").await?;
                        reads += 1;
                    }
                    std::io::Result::Ok(reads)
                })
            })
            .collect();
        let mut total = 0;
        for task in tasks {
            total += task.await??;
        }
        println!(
            "{clients} clients: {} reads a second",
            total / RUN.as_secs()
        );
    }
    Ok(())
}
