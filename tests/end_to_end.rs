use my_redis::{client::Client, server};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

async fn start() -> String {
    start_with(server::Limits::default()).await
}

async fn start_with(limits: server::Limits) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(server::run(listener, limits));
    addr
}

#[tokio::test]
async fn tasks_share_one_client_and_connections_share_one_map() {
    let addr = start().await;
    let client = Client::new(&addr);
    assert_eq!(client.get("foo").await.unwrap(), None);

    // More tasks than the channel holds, so senders also have to wait their turn.
    let tasks: Vec<_> = (0..200)
        .map(|n| {
            let client = client.clone();
            tokio::spawn(async move {
                let (key, value) = (format!("k{n}"), format!("v{n}"));
                client.set(&key, value.as_bytes()).await.unwrap();
                assert_eq!(client.get(&key).await.unwrap().unwrap(), value);
            })
        })
        .collect();
    for task in tasks {
        task.await.unwrap();
    }

    let other = Client::new(&addr);
    assert_eq!(other.get("k7").await.unwrap().unwrap(), "v7");
}

#[tokio::test]
async fn split_and_joined_frames_are_both_understood() {
    let mut socket = TcpStream::connect(start().await).await.unwrap();
    socket.set_nodelay(true).unwrap();
    // One command in single bytes, then two commands in one write.
    for byte in b"*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n" {
        socket.write_all(&[*byte]).await.unwrap();
        tokio::task::yield_now().await;
    }
    let two = b"*2\r\n$3\r\nget\r\n$1\r\na\r\n*3\r\n$3\r\nSET\r\n$1\r\na\r\n:5\r\n";
    socket.write_all(two).await.unwrap();

    let expected = b"+OK\r\n$1\r\n1\r\n-ERR expected bulk strings\r\n";
    let mut got = vec![0; expected.len()];
    socket.read_exact(&mut got).await.unwrap();
    assert_eq!(got, expected);
}

#[tokio::test]
async fn values_expire_and_can_be_deleted() {
    let client = Client::new(&start().await);
    let life = std::time::Duration::from_millis(80);
    client.set_for("short", b"1", life).await.unwrap();
    client.set("long", b"1").await.unwrap();
    assert!(client.get("short").await.unwrap().is_some());
    tokio::time::sleep(life * 2).await;
    assert_eq!(client.get("short").await.unwrap(), None);
    assert!(client.get("long").await.unwrap().is_some());
    client.del("long").await.unwrap();
    assert_eq!(client.get("long").await.unwrap(), None);
    let none = std::time::Duration::ZERO;
    assert!(client.set_for("bad", b"1", none).await.is_err());
}

#[tokio::test]
async fn a_full_server_turns_clients_away_until_one_leaves() {
    let addr = start_with(server::Limits {
        connections: 1,
        ..Default::default()
    })
    .await;
    let first = Client::new(&addr);
    first.set("a", b"1").await.unwrap();

    let mut refused = String::new();
    let mut second = TcpStream::connect(&addr).await.unwrap();
    second.read_to_string(&mut refused).await.unwrap();
    assert_eq!(refused, "-ERR max number of clients reached\r\n");

    drop(first);
    let third = Client::new(&addr);
    for _ in 0..50 {
        if third.get("a").await.is_ok_and(|v| v.is_some()) {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("the slot was never given back");
}

#[tokio::test]
async fn a_frozen_server_times_out_and_the_client_reconnects() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let client = Client::new(&addr);
    // Keeps the connection open and never answers. All callers give up together, not in turn.
    let start = std::time::Instant::now();
    let (a, b, c, frozen) = tokio::join!(
        client.get("a"),
        client.get("b"),
        client.get("c"),
        listener.accept()
    );
    for answer in [a, b, c] {
        assert_eq!(answer.unwrap_err().kind(), std::io::ErrorKind::TimedOut);
    }
    assert!(start.elapsed() < std::time::Duration::from_millis(1500));

    // The same client works again once something answers at that address.
    drop(frozen);
    tokio::spawn(server::run(listener, Default::default()));
    for _ in 0..5 {
        if client.set("a", b"1").await.is_ok() {
            assert_eq!(client.get("a").await.unwrap().unwrap(), "1");
            return;
        }
    }
    panic!("never reconnected");
}

#[tokio::test]
async fn large_values_wait_for_a_slot_and_all_get_through() {
    let addr = start().await;
    // More of them than there are slots, which the client and server here share.
    let tasks: Vec<_> = (0..60)
        .map(|n| {
            let client = Client::new(&addr);
            tokio::spawn(async move {
                let (key, value) = (format!("big{n}"), vec![n; 200_000]);
                client.set(&key, &value).await.unwrap();
                assert_eq!(client.get(&key).await.unwrap().unwrap(), value);
            })
        })
        .collect();
    for task in tasks {
        task.await.unwrap();
    }
}

#[tokio::test]
async fn a_message_over_the_limit_is_refused_even_when_complete() {
    let addr = start().await;
    let client = Client::new(&addr);
    client.set("fits", &vec![0; 1_000_000]).await.unwrap();
    // Just over 1 MiB, so it can be complete by the time the server first sees it is too big.
    assert!(client.set("big", &vec![0; 1_048_600]).await.is_err());
    assert_eq!(client.get("big").await.unwrap(), None);
}

#[tokio::test]
async fn a_stray_comma_in_the_server_list_is_ignored() {
    let client = Client::new(&format!("{}, ,", start().await));
    // Enough keys that some would go to a server with no address.
    for n in 0..20 {
        client.set(&format!("key{n}"), b"1").await.unwrap();
    }
}
