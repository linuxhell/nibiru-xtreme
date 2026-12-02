//! Real-wire extension tests: native uploader proofs and a source reachable only through SX2.
use nibiru_xtreme::ed2k::{
    FileLink, FileSource, IncomingListener, ShareRegistry, TransferEvent, TransferOptions,
    download_with_options, obfuscation::Obfuscation, source_exchange,
};
use std::{
    net::Ipv4Addr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

async fn frame(read: &mut (impl AsyncRead + Unpin)) -> std::io::Result<(u8, u8, Vec<u8>)> {
    let protocol = read.read_u8().await?;
    let len = read.read_u32_le().await? as usize;
    assert!((1..=4 * 1024 * 1024).contains(&len));
    let op = read.read_u8().await?;
    let mut bytes = vec![0; len - 1];
    read.read_exact(&mut bytes).await?;
    Ok((protocol, op, bytes))
}
async fn send(
    write: &mut (impl AsyncWrite + Unpin),
    p: u8,
    op: u8,
    data: &[u8],
) -> std::io::Result<()> {
    write.write_u8(p).await?;
    write.write_u32_le((data.len() + 1) as u32).await?;
    write.write_u8(op).await?;
    write.write_all(data).await
}
fn options(events: Arc<Mutex<Vec<TransferEvent>>>) -> TransferOptions {
    TransferOptions {
        identity: [4; 16],
        client_id: 0x0100007f,
        callbacks: None,
        obfuscation: Obfuscation::Disabled,
        events: Some(Arc::new(move |event| events.lock().unwrap().push(event))),
        late_sources: None,
        source_exchange: None,
        ip_filter: None,
    }
}
async fn shared() -> (
    tempfile::TempDir,
    Vec<u8>,
    ShareRegistry,
    FileLink,
    IncomingListener,
) {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("payload.bin");
    let bytes: Vec<_> = (0..1_300_017)
        .map(|i| ((i * 17 + i / 997) % 251) as u8)
        .collect();
    std::fs::write(&path, &bytes).unwrap();
    let shares = ShareRegistry::default();
    let info = shares.add_file(path).await.unwrap();
    let file = FileLink::parse(&info.link).unwrap();
    assert!(file.aich.is_some());
    let server = IncomingListener::bind_with_shares([7; 16], 0, shares.clone())
        .await
        .unwrap();
    (root, bytes, shares, file, server)
}

#[tokio::test]
async fn aich_recovery_retransmits_only_the_damaged_block() {
    let (_root, bytes, _shares, file, server) = shared().await;
    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = proxy.local_addr().unwrap().port();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let seen = requests.clone();
    let native_port = server.status().tcp_port;
    let proxy_task = tokio::spawn(async move {
        let (client, _) = proxy.accept().await.unwrap();
        let upstream = TcpStream::connect((Ipv4Addr::LOCALHOST, native_port))
            .await
            .unwrap();
        let (mut client_read, mut client_write) = client.into_split();
        let (mut upstream_read, mut upstream_write) = upstream.into_split();
        let requests = async move {
            while let Ok((p, op, data)) = frame(&mut client_read).await {
                if p == 0xe3 && op == 0x47 {
                    for i in 0..3 {
                        let start =
                            u32::from_le_bytes(data[16 + 4 * i..20 + 4 * i].try_into().unwrap());
                        let end =
                            u32::from_le_bytes(data[28 + 4 * i..32 + 4 * i].try_into().unwrap());
                        if end > start {
                            let mut seen = seen.lock().unwrap();
                            assert!(
                                !seen.contains(&(start, end)),
                                "aMule suppresses repeated upload ranges"
                            );
                            seen.push((start, end));
                        }
                    }
                }
                if send(&mut upstream_write, p, op, &data).await.is_err() {
                    break;
                }
            }
        };
        let replies = async move {
            let mut corrupted = false;
            while let Ok((p, op, mut data)) = frame(&mut upstream_read).await {
                if !corrupted && p == 0xe3 && op == 0x46 && data.len() > 24 {
                    data[24] ^= 1;
                    corrupted = true;
                }
                if send(&mut client_write, p, op, &data).await.is_err() {
                    break;
                }
            }
        };
        tokio::join!(requests, replies);
    });
    let out = tempfile::tempdir().unwrap();
    let events = Arc::new(Mutex::new(Vec::new()));
    let path = tokio::time::timeout(
        Duration::from_secs(10),
        download_with_options(
            &file,
            out.path(),
            &[FileSource::direct(Ipv4Addr::LOCALHOST, port)],
            options(events.clone()),
            Arc::new(AtomicBool::new(false)),
            |_| {},
        ),
    )
    .await
    .unwrap()
    .unwrap();
    proxy_task.abort();
    assert_eq!(std::fs::read(path).unwrap(), bytes);
    let requested = requests.lock().unwrap();
    let total: u64 = requested.iter().map(|(a, b)| u64::from(b - a)).sum();
    assert!(requested.contains(&(0, 184_320)));
    assert!(requested.contains(&(0, 92_160)));
    assert!(requested.contains(&(92_160, 184_320)));
    assert_eq!(
        total,
        bytes.len() as u64 + 184_320,
        "only one damaged block should be fetched twice"
    );
    assert!(events.lock().unwrap().iter().any(|event|matches!(event,TransferEvent::AichRecovered{preserved_blocks,missing_blocks:1,..} if *preserved_blocks>0)));
}

#[tokio::test]
async fn sx2_discovers_a_working_source_while_the_original_peer_is_queued() {
    let (_root, bytes, _shares, file, server) = shared().await;
    let queued = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = queued.local_addr().unwrap().port();
    let offered = file.clone();
    let good_port = server.status().tcp_port;
    let answered = Arc::new(AtomicBool::new(false));
    let replied = answered.clone();
    let fixture = tokio::spawn(async move {
        let (mut stream, _) = queued.accept().await.unwrap();
        assert_eq!(frame(&mut stream).await.unwrap().1, 1);
        let mut hello = vec![3; 16];
        hello.extend(0x0100007f_u32.to_le_bytes());
        hello.extend(port.to_le_bytes());
        hello.extend(1_u32.to_le_bytes());
        hello.extend([3, 1, 0, 0xfe]);
        hello.extend(((1_u32 << 10) | (1 << 4)).to_le_bytes());
        hello.extend([0; 6]);
        send(&mut stream, 0xe3, 0x4c, &hello).await.unwrap();
        while let Ok((p, op, data)) = frame(&mut stream).await {
            match (p, op) {
                (0xe3, 0x58) => {
                    let mut name = offered.hash.to_vec();
                    name.extend(11_u16.to_le_bytes());
                    name.extend(b"payload.bin");
                    send(&mut stream, 0xe3, 0x59, &name).await.unwrap();
                }
                (0xc5, 0x83) => {
                    assert_eq!(&data[..3], &[4, 0, 0]);
                    assert_eq!(&data[3..], &offered.hash);
                    let source = FileSource::direct(Ipv4Addr::LOCALHOST, good_port);
                    let answer = source_exchange::encode(
                        &offered.hash,
                        &[source],
                        4,
                        true,
                        Ipv4Addr::LOCALHOST,
                    )
                    .unwrap();
                    send(&mut stream, 0xc5, 0x84, &answer).await.unwrap();
                    replied.store(true, Ordering::Release);
                }
                (0xe3, 0x54) => {
                    send(
                        &mut stream,
                        0xc5,
                        0x60,
                        &[1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
                    )
                    .await
                    .unwrap();
                }
                _ => {}
            }
        }
    });
    let out = tempfile::tempdir().unwrap();
    let events = Arc::new(Mutex::new(Vec::new()));
    let result = tokio::time::timeout(
        Duration::from_secs(10),
        download_with_options(
            &file,
            out.path(),
            &[FileSource::direct(Ipv4Addr::LOCALHOST, port)],
            options(events.clone()),
            Arc::new(AtomicBool::new(false)),
            |_| {},
        ),
    )
    .await
    .unwrap()
    .unwrap();
    fixture.abort();
    assert!(answered.load(Ordering::Acquire));
    assert_eq!(std::fs::read(result).unwrap(), bytes);
    assert!(events.lock().unwrap().iter().any(|event|matches!(event,TransferEvent::Connecting{peer} if peer==&format!("127.0.0.1:{good_port}"))));
}
