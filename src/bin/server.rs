use my_redis::server;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = server::bind(&my_redis::addr()).await?;
    println!("listening on {}", listener.local_addr()?);
    server::run(listener, Default::default()).await;
    Ok(())
}
