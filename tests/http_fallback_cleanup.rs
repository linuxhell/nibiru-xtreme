use nibiru_xtreme::{
    engine::{DownloadRequest, Engine, RequestOptions},
    logging::LogSink,
};
use std::sync::{Arc, atomic::AtomicBool};
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

async fn fallback_case(fail_single: bool, stale_from_previous_run: bool) {
    const BLOCK: usize = 4 << 20;
    let payload = Arc::new(
        (0..(9 * 1024 * 1024 + 321))
            .map(|n| (n % 251) as u8)
            .collect::<Vec<_>>(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/payload", listener.local_addr().unwrap());
    let body = payload.clone();
    let server = tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let body = body.clone();
            tokio::spawn(async move {
                let mut request = Vec::new();
                while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                    let mut chunk = [0; 4096];
                    let n = socket.read(&mut chunk).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    request.extend_from_slice(&chunk[..n]);
                }
                let request = String::from_utf8(request).unwrap().to_ascii_lowercase();
                let range = request
                    .lines()
                    .find_map(|l| l.strip_prefix("range: bytes="));
                if !stale_from_previous_run && range == Some("0-4194303") {
                    let header = format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Length: {BLOCK}\r\nContent-Range: bytes 0-{}/{}\r\nETag: \"stable\"\r\nConnection: close\r\n\r\n",
                        BLOCK - 1,
                        body.len()
                    );
                    let _ = socket.write_all(header.as_bytes()).await;
                    let _ = socket.write_all(&body[..BLOCK]).await;
                } else {
                    // The initial range works but the server ignores later ranges, as in
                    // the reported installer. A failed plain GET must retain resume state.
                    let header = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nETag: \"stable\"\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = socket.write_all(header.as_bytes()).await;
                    let data = if fail_single && range.is_none() {
                        &body[..128]
                    } else {
                        &body[..]
                    };
                    let _ = socket.write_all(data).await;
                }
            });
        }
    });
    let root = tempfile::tempdir().unwrap();
    let destination = root.path().join("installer.exe");
    let part = root.path().join("installer.exe.nibiru-http.part");
    let state = root.path().join("installer.exe.nibiru-http.part.json");
    let neighbor = root.path().join("installer.exe.other.nibiru-http.part");
    std::fs::write(&neighbor, b"unrelated transfer").unwrap();
    if stale_from_previous_run {
        std::fs::write(&part, b"old partial").unwrap();
        std::fs::write(&state, b"{}").unwrap();
    }
    let log_path = root.path().join("events.jsonl");
    let engine = Engine::new(Arc::new(LogSink::new(Some(&log_path)).unwrap()))
        .unwrap()
        .with_adaptive(false)
        .with_request_options(RequestOptions {
            max_connections: Some(2),
            ..Default::default()
        })
        .unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(20),
        engine.download(
            DownloadRequest {
                url,
                destination: destination.clone(),
            },
            Arc::new(AtomicBool::new(false)),
            |_| {},
        ),
    )
    .await
    .expect("fixture timed out");
    if fail_single {
        assert!(result.is_err());
        assert!(part.exists(), "failed fallback lost resumable bytes");
        assert!(state.exists(), "failed fallback lost resume metadata");
    } else {
        result.unwrap();
        assert_eq!(std::fs::read(&destination).unwrap(), *payload);
        assert!(
            !part.exists(),
            "successful plain GET left a segmented partial"
        );
        assert!(
            !state.exists(),
            "successful plain GET left segmented metadata"
        );
        assert!(!root.path().join("installer.exe.nibiru-http.json").exists());
        assert!(!root.path().join("installer.exe.nibiru-http.lock").exists());
    }
    assert_eq!(std::fs::read(neighbor).unwrap(), b"unrelated transfer");
    if !stale_from_previous_run {
        assert!(
            std::fs::read_to_string(log_path)
                .unwrap()
                .contains("http.segmented_fallback")
        );
    }
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn successful_single_fallback_removes_segmented_remnants() {
    fallback_case(false, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_single_fallback_preserves_resumable_segments() {
    fallback_case(true, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn successful_single_get_cleans_remnants_from_an_earlier_run() {
    fallback_case(false, true).await;
}
