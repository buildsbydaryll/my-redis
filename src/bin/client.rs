use my_redis::client::Client;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    if !matches!(args[..], ["get", _] | ["set", _, _] | ["demo"]) {
        eprintln!("usage: client get <key> | set <key> <value> | demo");
        std::process::exit(2);
    }

    let client = Client::new(&my_redis::addr());
    match args[..] {
        ["get", key] => match client.get(key).await? {
            Some(value) => println!("{}", String::from_utf8_lossy(&value)),
            None => println!("(nil)"),
        },
        ["set", key, value] => {
            client.set(key, value.as_bytes()).await?;
            println!("OK");
        }
        _ => demo(client).await?,
    }
    Ok(())
}

/// Five tasks, one connection.
async fn demo(client: Client) -> std::io::Result<()> {
    let tasks: Vec<_> = (1..=5)
        .map(|n| {
            let client = client.clone();
            tokio::spawn(async move {
                let key = format!("task:{n}");
                client
                    .set(&key, format!("hello from {n}").as_bytes())
                    .await?;
                let value = client.get(&key).await?.unwrap_or_default();
                println!("{key} = {}", String::from_utf8_lossy(&value));
                std::io::Result::Ok(())
            })
        })
        .collect();
    for task in tasks {
        task.await??;
    }
    Ok(())
}
