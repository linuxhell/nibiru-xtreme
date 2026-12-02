use nibiru_xtreme::{
    engine::{Engine, RequestOptions, cleanup_metalink_staging, metalink_staging_directory},
    logging::LogSink,
    metalink,
};
use std::sync::{Arc, Mutex, atomic::AtomicBool};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

struct Origin {
    url: String,
    requests: Arc<Mutex<Vec<String>>>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Origin {
    fn drop(&mut self) {
        self.task.abort();
    }
}
async fn origin(body: &'static [u8]) -> Origin {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/payload", listener.local_addr().unwrap());
    let requests = Arc::new(Mutex::new(Vec::new()));
    let seen = requests.clone();
    let task = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let seen = seen.clone();
            tokio::spawn(async move {
                let mut head = Vec::new();
                let mut buf = [0; 1024];
                while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                    let Ok(n) = socket.read(&mut buf).await else {
                        return;
                    };
                    if n == 0 || head.len() > 32768 {
                        return;
                    };
                    head.extend_from_slice(&buf[..n]);
                }
                seen.lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&head).into_owned());
                let header = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nETag: \"stable\"\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                if socket.write_all(header.as_bytes()).await.is_ok() {
                    let _ = socket.write_all(body).await;
                }
            });
        }
    });
    Origin {
        url,
        requests,
        task,
    }
}
fn manifest(urls: &[&str], piece: bool) -> metalink::File {
    let mut xml = String::from(
        r#"<metalink xmlns="urn:ietf:params:xml:ns:metalink"><file name="payload.bin"><size>3</size><hash type="sha-256">ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad</hash>"#,
    );
    if piece {
        xml.push_str(r#"<pieces length="2" type="sha-1"><hash>da23614e02469a0d7c7bd1bdab5c9c474b1904dc</hash><hash>84a516841ba77a5b4648de2cd0dfcb30ea46dbb4</hash></pieces>"#);
    }
    for (i, url) in urls.iter().enumerate() {
        xml.push_str(&format!(r#"<url priority="{}">{url}</url>"#, i + 1));
    }
    xml.push_str("</file></metalink>");
    metalink::parse(xml.as_bytes(), None).unwrap().remove(0)
}
fn engine() -> Engine {
    Engine::new(Arc::new(LogSink::new(None).unwrap())).unwrap()
}

#[tokio::test]
async fn corrupt_and_oversized_mirrors_fail_over_before_atomic_publication() {
    let corrupt = origin(b"abd").await;
    let oversized = origin(b"far too much").await;
    let good = origin(b"abc").await;
    let file = manifest(&[&corrupt.url, &oversized.url, &good.url], true);
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("payload.bin");
    let engine = engine()
        .with_request_options(RequestOptions {
            headers: vec![
                ("Authorization".into(), "Bearer private".into()),
                ("Cookie".into(), "sid=secret".into()),
                ("X-Api-Key".into(), "private".into()),
            ],
            ..Default::default()
        })
        .unwrap();
    engine
        .download_metalink_file(
            &file,
            path.clone(),
            Arc::new(AtomicBool::new(false)),
            |_| {},
        )
        .await
        .unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), b"abc");
    assert!(!metalink_staging_directory(&path).exists());
    for server in [&corrupt, &oversized, &good] {
        let seen = server.requests.lock().unwrap();
        assert!(!seen.is_empty());
        for head in seen.iter() {
            let head = head.to_ascii_lowercase();
            assert!(
                !head.contains("authorization:")
                    && !head.contains("cookie:")
                    && !head.contains("x-api-key:"),
                "{head}"
            );
        }
    }
}

#[tokio::test]
async fn bad_content_never_replaces_a_destination_and_cleanup_preserves_neighbors() {
    let corrupt = origin(b"abd").await;
    let file = manifest(&[&corrupt.url], false);
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("payload.bin");
    assert!(
        engine()
            .download_metalink_file(
                &file,
                path.clone(),
                Arc::new(AtomicBool::new(false)),
                |_| {}
            )
            .await
            .is_err()
    );
    assert!(!path.exists());
    let stage = metalink_staging_directory(&path);
    assert!(stage.join("owner.json").is_file());
    let neighbor = stage.join("unrelated.txt");
    std::fs::write(&neighbor, b"preserve").unwrap();
    cleanup_metalink_staging(&path).unwrap();
    assert_eq!(std::fs::read(&neighbor).unwrap(), b"preserve");
    std::fs::remove_file(neighbor).unwrap();
    cleanup_metalink_staging(&path).unwrap();
    assert!(!stage.exists());
    std::fs::write(&path, b"existing").unwrap();
    assert!(
        engine()
            .download_metalink_file(
                &file,
                path.clone(),
                Arc::new(AtomicBool::new(false)),
                |_| {}
            )
            .await
            .is_err()
    );
    assert_eq!(std::fs::read(&path).unwrap(), b"existing");
}

#[tokio::test]
async fn rpc_select_file_enqueues_only_the_selected_metalink_entry() {
    use base64::Engine as _;
    use nibiru_xtreme::rpc::RpcServer;
    use serde_json::{Value, json};
    let good = origin(b"abc").await;
    let skipped = origin(b"should never be requested").await;
    let a = manifest(&[&good.url], false);
    let b = manifest(&[&skipped.url], false);
    let xml = format!(r#"<metalink xmlns="urn:ietf:params:xml:ns:metalink">{}</metalink>"#, [&a, &b].iter().enumerate().map(|(i, f)| format!(r#"<file name="{i}.bin"><size>3</size><hash type="sha-256">{}</hash><url>{}</url></file>"#, f.checksums[0].hex, f.mirrors[0].url)).collect::<String>());
    let root = tempfile::tempdir().unwrap();
    let log = Arc::new(LogSink::new(None).unwrap());
    let server =
        RpcServer::new(engine(), log, "token".into()).with_default_dir(root.path().to_owned());
    let bind = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = bind.local_addr().unwrap().port();
    drop(bind);
    let task = tokio::spawn(async move { server.serve(port).await });
    let client = reqwest::Client::new();
    let endpoint = format!("http://127.0.0.1:{port}/jsonrpc");
    let mut ready = false;
    for _ in 0..100 {
        if tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .is_ok()
        {
            ready = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(ready);
    let answer: Value = client.post(&endpoint).json(&json!({"jsonrpc":"2.0","id":1,"method":"nibiru.addMetalink","params":["token:token",base64::engine::general_purpose::STANDARD.encode(xml),{"select-file":"1"}]})).send().await.unwrap().json().await.unwrap();
    let gids = answer["result"]
        .as_array()
        .expect("valid Metalink RPC result");
    assert_eq!(gids.len(), 1, "{answer}");
    let gid = gids[0].as_str().unwrap();
    let mut completed = false;
    for _ in 0..100 {
        let status: Value = client.post(&endpoint).json(&json!({"jsonrpc":"2.0","id":2,"method":"nibiru.tellStatus","params":["token:token",gid]})).send().await.unwrap().json().await.unwrap();
        assert_ne!(status["result"]["status"], "error", "{status}");
        if status["result"]["status"] == "complete" {
            completed = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    task.abort();
    assert!(completed);
    assert_eq!(std::fs::read(root.path().join("0.bin")).unwrap(), b"abc");
    assert!(!root.path().join("1.bin").exists());
    assert!(skipped.requests.lock().unwrap().is_empty());
}
