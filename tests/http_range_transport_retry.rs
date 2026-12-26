//! A range request whose response never arrives (slow or overloaded mirror)
//! is retried, and a persistently failing one keeps the verified partial
//! instead of restarting the whole file from zero.
use nibiru_xtreme::{
    engine::{DownloadRequest, Engine, RequestOptions},
    logging::LogSink,
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

async fn run(always: bool) {
    const B: usize = 4 << 20;
    const SIZE: usize = 32 << 20;
    let hung = Arc::new(AtomicUsize::new(0));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/file", listener.local_addr().unwrap());
    let server_hung = hung.clone();
    let server = tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let hung = server_hung.clone();
            tokio::spawn(async move {
                let mut bytes = Vec::new();
                while !bytes.windows(4).any(|w| w == b"\r\n\r\n") {
                    let mut buf = [0; 4096];
                    let n = stream.read(&mut buf).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    bytes.extend_from_slice(&buf[..n]);
                }
                let request = String::from_utf8(bytes).unwrap().to_ascii_lowercase();
                let Some((a, b)) = request
                    .lines()
                    .find_map(|l| l.strip_prefix("range: bytes="))
                    .and_then(|range| range.split_once('-'))
                else {
                    // Whole-file GET: only the initial probe may ask for it.
                    let _ = stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {SIZE}\r\nAccept-Ranges: bytes\r\nETag: \"stable\"\r\nConnection: close\r\n\r\n").as_bytes()).await;
                    let payload = [0x6b; 65536];
                    let mut remaining = SIZE;
                    while remaining > 0 {
                        let n = remaining.min(payload.len());
                        if stream.write_all(&payload[..n]).await.is_err() {
                            return;
                        }
                        remaining -= n;
                    }
                    return;
                };
                let start = a.parse::<usize>().unwrap();
                let end = b.parse::<usize>().unwrap_or(SIZE - 1).min(SIZE - 1);
                // The range starting at B never gets an answer: first time only,
                // or every time.
                if start == B && (always || hung.fetch_add(1, Ordering::SeqCst) == 0) {
                    if !always {
                        hung.fetch_add(0, Ordering::SeqCst);
                    }
                    let mut sink = [0; 1];
                    let _ = stream.read(&mut sink).await;
                    return;
                }
                let _ = stream.write_all(format!("HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {start}-{end}/{SIZE}\r\nETag: \"stable\"\r\nConnection: close\r\n\r\n", end - start + 1).as_bytes()).await;
                let payload = [0x6b; 65536];
                let mut remaining = end - start + 1;
                while remaining > 0 {
                    let n = remaining.min(payload.len());
                    if stream.write_all(&payload[..n]).await.is_err() {
                        return;
                    }
                    remaining -= n;
                }
            });
        }
    });
    let root = tempfile::tempdir().unwrap();
    let destination = root.path().join("file");
    let log = root.path().join("events");
    let result = tokio::time::timeout(
        Duration::from_secs(40),
        Engine::new(Arc::new(LogSink::new(Some(&log)).unwrap()))
            .unwrap()
            .with_read_idle_timeout(Duration::from_secs(1))
            .unwrap()
            .with_request_options(RequestOptions {
                max_connections: Some(2),
                ..Default::default()
            })
            .unwrap()
            .download(
                DownloadRequest {
                    url,
                    destination: destination.clone(),
                },
                Arc::new(AtomicBool::new(false)),
                |_| {},
            ),
    )
    .await
    .expect("download finished in time");
    server.abort();
    let log = std::fs::read_to_string(log).unwrap();
    assert!(log.contains("transport_error=timeout"), "{log}");
    assert!(!log.contains("http.segmented_fallback"), "{log}");
    if always {
        let error = format!("{:#}", result.unwrap_err());
        assert!(error.contains("verified blocks preserved"), "{error}");
        assert!(!destination.exists());
    } else {
        result.unwrap();
        let data = std::fs::read(destination).unwrap();
        assert_eq!(data.len(), SIZE);
        assert!(data.iter().all(|b| *b == 0x6b));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_range_request_that_times_out_once_is_retried() {
    run(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_range_request_that_keeps_timing_out_preserves_progress() {
    run(true).await;
}
