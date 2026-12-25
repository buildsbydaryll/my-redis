use my_redis::client::Client;
use my_redis::products::{self, Products};
use std::time::Instant;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let (id, new_name) = match args[..] {
        ["get", id] => (id.parse()?, None),
        ["rename", id, name] => (id.parse()?, Some(name)),
        _ => {
            eprintln!("usage: product get <id> | rename <id> <name>");
            std::process::exit(2);
        }
    };

    let db = products::connect().await?;
    let products = Products::new(Client::new(&my_redis::addr()), db.into()).await?;

    if let Some(name) = new_name {
        let changed = products.rename(id, name).await?;
        println!(
            "{}",
            if changed {
                "renamed"
            } else {
                "no such product"
            }
        );
        return Ok(());
    }
    let start = Instant::now();
    match products.name(id).await? {
        Some((name, from)) => println!("{name} (from {from:?}, {:?})", start.elapsed()),
        None => println!("no such product"),
    }
    Ok(())
}
