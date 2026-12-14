//! A refused request explains itself in the log, without leaking cookies.
use nibiru_xtreme::{
    engine::{DownloadRequest, Engine},
    logging::LogSink,
};
use std::sync::{Arc, atomic::AtomicBool};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

#[tokio::test]
async fn forbidden_response_logs_headers_body_and_a_hint_but_not_cookie_values() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/doc.pdf", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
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
                let body = "<html><body>Access Denied. Reference #18.abc123</body></html>";
                let head = format!(
                    "HTTP/1.1 403 Forbidden\r\nServer: AkamaiGHost\r\nContent-Type: text/html\r\nSet-Cookie: _abck=SECRETVALUE; Path=/\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(head.as_bytes()).await;
            });
        }
    });
    let root = tempfile::tempdir().unwrap();
    let log_path = root.path().join("engine.log");
    let engine = Engine::new(Arc::new(LogSink::file_only(&log_path).unwrap())).unwrap();
    let error = engine
        .download(
            DownloadRequest {
                url,
                destination: root.path().join("doc.pdf"),
            },
            Arc::new(AtomicBool::new(false)),
            |_| {},
        )
        .await
        .unwrap_err();
    server.abort();
    assert_eq!(error.to_string(), "HTTP error: 403 Forbidden");
    let log = std::fs::read_to_string(&log_path).unwrap();
    let line = log
        .lines()
        .find(|line| line.contains("http.error_details"))
        .expect("details logged");
    assert!(line.contains("hint=cdn_bot_protection_akamai"), "{line}");
    assert!(line.contains("server=AkamaiGHost"), "{line}");
    assert!(line.contains("set_cookie_names=[_abck]"), "{line}");
    assert!(line.contains("Access Denied"), "{line}");
    assert!(!line.contains("SECRETVALUE"), "{line}");
}
