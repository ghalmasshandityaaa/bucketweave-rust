use crate::support::*;
use bucketweave::{Client, Code, PutOptions};
use bucketweave_examples::content_scan::ClamAv;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// Speaks as clamd does, and says what the content asks for.
async fn clamd() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        loop {
            let (mut connection, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let mut command = [0; 10];
                connection.read_exact(&mut command).await.unwrap();
                assert_eq!(&command, b"zINSTREAM\0");
                let mut content = Vec::new();
                loop {
                    let mut chunk = vec![0; connection.read_u32().await.unwrap() as usize];
                    if chunk.is_empty() {
                        break;
                    }
                    connection.read_exact(&mut chunk).await.unwrap();
                    content.extend(chunk);
                }
                let reply: &[u8] = match content.as_slice() {
                    b"virus" => b"stream: Eicar-Test-Signature FOUND\0",
                    b"error" => b"INSTREAM size limit exceeded. ERROR\0",
                    b"twice" => b"stream: OK\0stream: OK\0",
                    b"silent" => b"",
                    b"slow" => {
                        tokio::time::sleep(Duration::from_secs(60)).await;
                        b""
                    }
                    _ => b"stream: OK\0",
                };
                connection.write_all(reply).await.unwrap();
            });
        }
    });
    address
}

#[tokio::test]
async fn only_a_clean_verdict_publishes() {
    let folder = Folder::new();
    let scanner = ClamAv::new(clamd().await).step_timeout(Duration::from_secs(1));
    let client = Client::open(config(&folder).content_policy(scanner)).await.unwrap();
    let large = "x".repeat(200_000);
    put(&client, "large", &large).await;
    assert_eq!(read(&client, "large").await, large);
    put(&client, "empty", "").await;
    for (content, code) in [
        ("virus", Code::ContentRejected),
        ("error", Code::ContentCheckFailed),
        ("twice", Code::ContentCheckFailed),
        ("silent", Code::ContentCheckFailed),
        ("slow", Code::ContentCheckFailed),
    ] {
        let refused = client.put(content, content, PutOptions::default()).await.unwrap_err();
        assert_eq!(refused.code(), code, "{content}");
        assert!(!client.exists(content).await.unwrap());
    }
    let folder = Folder::new();
    let away = Client::open(config(&folder).content_policy(ClamAv::new("127.0.0.1:1"))).await.unwrap();
    let refused = away.put("k", "x", PutOptions::default()).await.unwrap_err();
    assert_eq!(refused.code(), Code::ContentCheckFailed);
}
