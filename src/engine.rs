use anyhow::{Context, Result, anyhow, bail};
use futures_util::StreamExt;
use reqwest::{
    Client, StatusCode,
    header::{ACCEPT_RANGES, CONTENT_LENGTH, CONTENT_RANGE, ETAG, IF_RANGE, LAST_MODIFIED, RANGE},
    redirect::Policy,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::OpenOptions as StdOpenOptions,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    fs::{self, OpenOptions},
    io::AsyncWriteExt,
    task::JoinSet,
    time,
};
use url::Url;

use crate::{bittorrent::limiter::RateLimiter, logging::LogSink, storage};

mod adaptive;
mod budget;
mod metalink;
pub use metalink::{
    cleanup_staging as cleanup_metalink_staging, staging_directory as metalink_staging_directory,
};
mod profiles;
mod ranges;
mod retry;
mod transport;

/// Useful transport diagnostics without copying nested URLs, proxy credentials or headers.
pub(crate) fn download_error_message(error: &anyhow::Error) -> String {
    let causes = error
        .chain()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_lowercase();
    let detail = if causes.contains("unknownissuer") {
        Some("TLS certificate validation failed (untrusted issuer)")
    } else if causes.contains("invalid peer certificate")
        || causes.contains("certificate verify failed")
    {
        Some("TLS certificate validation failed")
    } else if let Some(request) = error.downcast_ref::<reqwest::Error>() {
        if request.is_timeout() {
            Some("request timed out")
        } else if request.is_connect() {
            Some("connection failed")
        } else {
            None
        }
    } else {
        None
    };
    detail.map_or_else(|| error.to_string(), |detail| format!("{error}: {detail}"))
}

#[cfg(test)]
mod transport_diagnostic_tests {
    #[test]
    fn certificate_diagnostics_keep_the_cause_without_nested_secrets() {
        let error = anyhow::anyhow!("invalid peer certificate: UnknownIssuer https://user:secret@example.test/?token=private")
            .context("HTTP request failed");
        let message = super::download_error_message(&error);
        assert_eq!(
            message,
            "HTTP request failed: TLS certificate validation failed (untrusted issuer)"
        );
        assert!(!message.contains("secret"));
        assert!(!message.contains("private"));
    }
}

const MIN_SEGMENTED_SIZE: u64 = 8 * 1024 * 1024;
const RANGE_CHUNK_SIZE: u64 = 4 * 1024 * 1024;
// Requests can amortize a high RTT without increasing the 4 MiB write buffer.
// Idle workers can still split a busy tail at a committed block boundary.
const MAX_HTTP_RANGE_SIZE: u64 = 128 * 1024 * 1024;
const MAX_HTTP_WORKERS: usize = 16;
const HTTP2_CONNECTION_WINDOW: u32 = 16 * 1024 * 1024;

/// TLS settings that delegate certificate validation to the operating system.
fn platform_tls(http1_only: bool) -> Result<rustls::ClientConfig> {
    use rustls_platform_verifier::BuilderVerifierExt;
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut tls = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_platform_verifier()
        .context("cannot use the system certificate verifier")?
        .with_no_client_auth();
    // reqwest does not set ALPN on a preconfigured TLS stack.
    if !http1_only {
        tls.alpn_protocols.push(b"h2".to_vec());
    }
    tls.alpn_protocols.push(b"http/1.1".to_vec());
    Ok(tls)
}

#[cfg(test)]
mod platform_tls_tests {
    #[test]
    fn system_verifier_keeps_protocol_negotiation() {
        let tls = super::platform_tls(false).unwrap();
        assert_eq!(tls.alpn_protocols, [b"h2".to_vec(), b"http/1.1".to_vec()]);
        let tls = super::platform_tls(true).unwrap();
        assert_eq!(tls.alpn_protocols, [b"http/1.1".to_vec()]);
    }
}

#[derive(Serialize, Deserialize)]
struct HttpIdentity {
    origin: String,
    final_url: String,
    etag: Option<String>,
    modified: Option<String>,
    total: Option<u64>,
}

fn url_identity(url: &Url) -> String {
    let digest = Sha256::digest(url.as_str().as_bytes());
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

impl HttpIdentity {
    fn response(origin: &Url, response: &reqwest::Response) -> Self {
        let header = |key| {
            response
                .headers()
                .get(key)
                .and_then(|v| v.to_str().ok())
                .filter(|v| v.len() <= 4096)
                .map(str::to_owned)
        };
        Self {
            origin: url_identity(origin),
            final_url: url_identity(response.url()),
            etag: header(ETAG).filter(|v| !v.starts_with("W/")),
            modified: header(LAST_MODIFIED),
            total: response.content_length(),
        }
    }
    fn matches(&self, origin: &Url, response: &reqwest::Response) -> bool {
        let actual = Self::response(origin, response);
        self.final_url == actual.final_url
            && self.etag.as_ref().map_or_else(
                || self.modified.is_some() && self.modified == actual.modified,
                |_| self.etag == actual.etag,
            )
    }
}
/// The lock that keeps two downloads from writing the same destination. It lives only while the
/// download runs: the file is removed afterwards, so a finished or failed download leaves no
/// `.nibiru-http.lock` next to it. A lock held by another download is never removed.
pub struct DestinationLock {
    _file: Option<std::fs::File>,
    path: PathBuf,
}

impl DestinationLock {
    pub fn acquire(destination: &Path) -> Result<Self> {
        let mut path = destination.as_os_str().to_owned();
        path.push(".nibiru-http.lock");
        let path = PathBuf::from(path);
        if let Ok(metadata) = std::fs::symlink_metadata(&path) {
            anyhow::ensure!(metadata.is_file(), "invalid destination lock path");
        }
        let mut options = StdOpenOptions::new();
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            // Deny replacement while any contender holds an open handle.
            options.share_mode(3);
        }
        let file = options
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&path)?;
        file.try_lock()
            .context("download destination is already in use")?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            // An opener may have raced the previous holder's unlink.
            let current = std::fs::symlink_metadata(&path)?;
            let held = file.metadata()?;
            anyhow::ensure!(
                current.is_file() && current.dev() == held.dev() && current.ino() == held.ino(),
                "download destination lock changed"
            );
        }
        Ok(Self {
            _file: Some(file),
            path,
        })
    }
}

impl Drop for DestinationLock {
    fn drop(&mut self) {
        // Unix unlinks under the lease. Windows denies deletion if a successor opened it.
        #[cfg(windows)]
        drop(self._file.take());
        let _ = std::fs::remove_file(&self.path);
    }
}

fn http_identity_path(destination: &Path) -> PathBuf {
    let mut path = destination.as_os_str().to_owned();
    path.push(".nibiru-http.json");
    PathBuf::from(path)
}

/// Hands out the next stretch of missing bytes. Blocks a previous run already wrote (`done`) are
/// skipped; a stretch never spans one, so every request covers only bytes still needed.
fn claim_range(
    next: &AtomicU64,
    total: u64,
    workers: usize,
    done: &[AtomicBool],
) -> Option<(u64, u64)> {
    let is_done = |offset: u64| {
        done.get((offset / RANGE_CHUNK_SIZE) as usize)
            .is_some_and(|block| block.load(Ordering::Acquire))
    };
    loop {
        let start = next.load(Ordering::Acquire);
        if start >= total {
            return None;
        }
        let mut first = start;
        while first < total && is_done(first) {
            first = (first / RANGE_CHUNK_SIZE + 1) * RANGE_CHUNK_SIZE;
        }
        if first != start {
            // Publish the skip so the other workers do not rescan the same blocks.
            let _ = next.compare_exchange_weak(
                start,
                first.min(total),
                Ordering::AcqRel,
                Ordering::Acquire,
            );
            continue;
        }
        let remaining = total - start;
        // Keep requests large enough to amortize latency, while leaving queued
        // work for the other workers. Busy tails can be split later at a block
        // boundary, instead of issuing a new request for every 4 MiB at the tail.
        let size = remaining
            .div_ceil(workers.max(1) as u64)
            .min(MAX_HTTP_RANGE_SIZE)
            .div_ceil(RANGE_CHUNK_SIZE)
            * RANGE_CHUNK_SIZE;
        let mut end_exclusive = start + remaining.min(size);
        let mut probe = start + RANGE_CHUNK_SIZE;
        while probe < end_exclusive {
            if is_done(probe) {
                end_exclusive = probe;
                break;
            }
            probe += RANGE_CHUNK_SIZE;
        }
        if next
            .compare_exchange_weak(start, end_exclusive, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            return Some((start, end_exclusive - 1));
        }
    }
}

/// Where an unfinished segmented download keeps its bytes and the record of finished blocks.
fn partial_paths(destination: &Path) -> (PathBuf, PathBuf) {
    let mut part = destination.as_os_str().to_owned();
    part.push(".nibiru-http.part");
    let mut state = part.clone();
    state.push(".json");
    (PathBuf::from(part), PathBuf::from(state))
}

/// What a later run needs to trust the partial file: the resource it came from (the URL without
/// its query, so a refreshed signed link still matches) and the blocks that are on disk.
#[derive(Serialize, Deserialize)]
struct PartialState {
    version: u32,
    total: u64,
    block: u64,
    origin: String,
    etag: Option<String>,
    modified: Option<String>,
    done: String,
    #[serde(default)]
    hashes: std::collections::BTreeMap<usize, String>,
}

const PARTIAL_STATE_VERSION: u32 = 2;

fn resume_key(url: &Url) -> String {
    let mut stripped = url.clone();
    stripped.set_query(None);
    stripped.set_fragment(None);
    url_identity(&stripped)
}

fn encode_blocks(blocks: &[bool]) -> String {
    let mut bytes = vec![0_u8; blocks.len().div_ceil(8)];
    for (index, done) in blocks.iter().enumerate() {
        if *done {
            bytes[index / 8] |= 1 << (index % 8);
        }
    }
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn decode_blocks(text: &str, count: usize) -> Option<Vec<bool>> {
    if text.len() != count.div_ceil(8) * 2 || !text.is_ascii() {
        return None;
    }
    let mut blocks = Vec::with_capacity(count);
    for index in 0..count {
        let byte = u8::from_str_radix(&text[index / 8 * 2..index / 8 * 2 + 2], 16).ok()?;
        blocks.push(byte & (1 << (index % 8)) != 0);
    }
    Some(blocks)
}

fn block_len(index: usize, total: u64) -> u64 {
    total
        .saturating_sub(index as u64 * RANGE_CHUNK_SIZE)
        .min(RANGE_CHUNK_SIZE)
}

/// Writes the finished-block record. The blocks are noted first and flushed to disk before the
/// record is replaced, so a record never claims bytes that a crash could still lose.
async fn save_partial_state(
    file: Arc<std::fs::File>,
    state_path: PathBuf,
    mut state: PartialState,
    done: Arc<Vec<AtomicBool>>,
    digests: Arc<storage::integrity::BlockDigests>,
) -> Result<()> {
    let blocks: Vec<bool> = done
        .iter()
        .map(|block| block.load(Ordering::Acquire))
        .collect();
    state.done = encode_blocks(&blocks);
    state.hashes = digests.snapshot(&blocks);
    tokio::task::spawn_blocking(move || -> Result<()> {
        use std::io::Write;
        file.sync_data()?;
        let parent = state_path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let mut temporary = tempfile::NamedTempFile::new_in(parent)?;
        temporary.write_all(&serde_json::to_vec(&state)?)?;
        temporary.as_file().sync_all()?;
        temporary
            .persist(&state_path)
            .map_err(|error| error.error)?;
        Ok(())
    })
    .await
    .map_err(|error| anyhow!("storage worker failed: {error}"))?
}

type ResourceIdentity = (String, Option<String>, Option<String>);

/// The record for the current transfer, or `None` when the server gave nothing to validate a
/// later run against (such a download is not resumable).
fn partial_template(
    identity: &std::sync::Mutex<Option<ResourceIdentity>>,
    total: u64,
    origin: &str,
) -> Option<PartialState> {
    let (_, etag, modified) = identity.lock().ok()?.as_ref()?.clone();
    if etag.is_none() && modified.is_none() {
        return None;
    }
    Some(PartialState {
        version: PARTIAL_STATE_VERSION,
        total,
        block: RANGE_CHUNK_SIZE,
        origin: origin.to_owned(),
        etag,
        modified,
        done: String::new(),
        hashes: Default::default(),
    })
}

/// Leaves an interrupted download resumable, or removes the partial file when it cannot be.
async fn suspend_partial(
    file: Arc<std::fs::File>,
    part_path: &Path,
    state_path: &Path,
    state: Option<PartialState>,
    done: Arc<Vec<AtomicBool>>,
    digests: Arc<storage::integrity::BlockDigests>,
) {
    if let Some(state) = state
        && save_partial_state(file, state_path.to_path_buf(), state, done, digests)
            .await
            .is_ok()
    {
        return;
    }
    let _ = fs::remove_file(part_path).await;
    let _ = fs::remove_file(state_path).await;
}

async fn write_range_block(
    writer: storage::writer::Writer,
    offset: u64,
    buffer: Vec<u8>,
    completed: Arc<AtomicU64>,
    done: Arc<Vec<AtomicBool>>,
    digests: Arc<storage::integrity::BlockDigests>,
) -> Result<(u64, Vec<u8>)> {
    let len = buffer.len() as u64;
    let started = Instant::now();
    let hash = blake3::hash(&buffer).to_hex().to_string();
    let buffer = writer.write(offset, buffer).await?;
    digests.record_hash((offset / RANGE_CHUNK_SIZE) as usize, hash);
    completed.fetch_add(len, Ordering::AcqRel);
    // Writes start on block boundaries, so each one finishes exactly one block.
    if let Some(block) = done.get((offset / RANGE_CHUNK_SIZE) as usize) {
        block.store(true, Ordering::Release);
    }
    Ok((started.elapsed().as_micros() as u64, buffer))
}

#[cfg(test)]
#[path = "engine/h2_tests.rs"]
mod h2_tests;

#[derive(Default)]
struct RangeMetrics {
    ranges: AtomicU64,
    http1_ranges: AtomicU64,
    http2_ranges: AtomicU64,
    http3_ranges: AtomicU64,
    header_wait_us: AtomicU64,
    body_wait_us: AtomicU64,
    storage_wait_us: AtomicU64,
}

impl RangeMetrics {
    fn report(&self, log: &LogSink) {
        log.info(
            "http.segmented_metrics",
            &format!(
                "ranges={} http1_ranges={} http2_ranges={} http3_ranges={} header_wait_us_sum={} body_wait_us_sum={} storage_wait_us_sum={} timing_scope=worker_sum",
                self.ranges.load(Ordering::Relaxed),
                self.http1_ranges.load(Ordering::Relaxed),
                self.http2_ranges.load(Ordering::Relaxed),
                self.http3_ranges.load(Ordering::Relaxed),
                self.header_wait_us.load(Ordering::Relaxed),
                self.body_wait_us.load(Ordering::Relaxed),
                self.storage_wait_us.load(Ordering::Relaxed),
            ),
        );
    }
}

struct TransferLog {
    mode: &'static str,
    started: Instant,
    last_at: Instant,
    last_bytes: u64,
}

impl TransferLog {
    fn new(mode: &'static str, started: Instant, initial_bytes: u64) -> Self {
        Self {
            mode,
            started,
            last_at: started,
            last_bytes: initial_bytes,
        }
    }

    fn record(
        &mut self,
        log: &LogSink,
        downloaded: u64,
        total: Option<u64>,
        workers_remaining: usize,
        force: bool,
    ) {
        let now = Instant::now();
        let interval = now.duration_since(self.last_at);
        if !force && interval < Duration::from_secs(1) {
            return;
        }
        let delta = downloaded.saturating_sub(self.last_bytes);
        let speed = (delta as f64 / interval.as_secs_f64().max(0.001)) as u64;
        let total_text = total.map_or_else(|| "unknown".to_owned(), |value| value.to_string());
        let remaining = total.map_or_else(
            || "unknown".to_owned(),
            |value| value.saturating_sub(downloaded).to_string(),
        );
        log.info(
            "http.progress",
            &format!(
                "mode={} downloaded={downloaded} total={total_text} remaining={remaining} interval_bytes={delta} interval_ms={} speed_bytes_per_second={speed} elapsed_ms={} workers_remaining={workers_remaining}",
                self.mode,
                interval.as_millis(),
                now.duration_since(self.started).as_millis(),
            ),
        );
        self.last_at = now;
        self.last_bytes = downloaded;
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Progress {
    pub downloaded: u64,
    pub total: Option<u64>,
    pub speed_bytes_per_second: u64,
}

/// Per-request HTTP settings (what a browser extension or the download manager passes along).
#[derive(Debug, Clone, Default)]
pub struct RequestOptions {
    /// Extra request headers: cookies, referer, user agent, authorization...
    pub headers: Vec<(String, String)>,
    /// `http://`, `https://` or `socks5://` proxy for every request.
    pub proxy: Option<ProxyOptions>,
    /// An upper bound requested by RPC split/max-connection-per-server.
    pub max_connections: Option<usize>,
    pub min_split_size: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct ProxyOptions {
    pub url: String,
    pub username: Option<String>,
    pub password: Option<String>,
}

#[derive(Debug, Clone)]
pub struct DownloadRequest {
    pub url: String,
    pub destination: PathBuf,
}

#[derive(Clone)]
pub struct Engine {
    client: Client,
    http1_only: bool,
    request_options: RequestOptions,
    limiters: Vec<Arc<RateLimiter>>,
    log: Arc<LogSink>,
    sync_interval_bytes: u64,
    adaptive: bool,
    http3_only: bool,
    portable_io: bool,
    auto_http3: bool,
    http3_selected: bool,
    profiles: Arc<profiles::Profiles>,
    transport_options: crate::protocols::TransportOptions,
    read_idle_timeout: Duration,
    origin_limits: Arc<budget::OriginLimits>,
    expected_size: Option<u64>,
}

impl Engine {
    fn connection_count(&self, total: u64) -> usize {
        let suggested = if total < MIN_SEGMENTED_SIZE {
            1
        } else {
            suggested_worker_count(total)
        };
        let mut workers = self
            .request_options
            .max_connections
            .map_or(suggested, |n| n.clamp(1, MAX_HTTP_WORKERS))
            .min(total.div_ceil(RANGE_CHUNK_SIZE).max(1) as usize);
        if let Some(size) = self.request_options.min_split_size.filter(|s| *s > 0) {
            workers = workers.min((total / size).max(1).min(MAX_HTTP_WORKERS as u64) as usize);
        }
        workers
    }
    pub fn new(log: Arc<LogSink>) -> Result<Self> {
        Self::build(log, false)
    }

    pub fn with_http1_only(log: Arc<LogSink>) -> Result<Self> {
        Self::build(log, true)
    }

    fn build(log: Arc<LogSink>, http1_only: bool) -> Result<Self> {
        let client = Self::os_trust(Self::client_builder(http1_only), http1_only)?
            .build()
            .context("failed to build HTTP client")?;
        Ok(Self {
            client,
            http1_only,
            request_options: RequestOptions::default(),
            limiters: Vec::new(),
            log,
            sync_interval_bytes: 0,
            adaptive: true,
            http3_only: false,
            portable_io: false,
            auto_http3: true,
            http3_selected: false,
            profiles: Arc::default(),
            transport_options: Default::default(),
            read_idle_timeout: Duration::from_secs(30),
            origin_limits: Arc::default(),
            expected_size: None,
        })
    }

    pub(crate) fn with_stats(mut self, stats: crate::telemetry::SharedStats) -> Self {
        self.log = self.log.scoped(stats);
        self
    }

    /// Experimental checkpoints for segmented downloads. Zero keeps final-only sync.
    pub fn with_sync_interval_mib(mut self, interval_mib: u32) -> Self {
        self.sync_interval_bytes = u64::from(interval_mib) * 1024 * 1024;
        self
    }

    /// Opt-in, bounded concurrency experiments; the default scheduler is unchanged.
    pub fn with_adaptive(mut self, enabled: bool) -> Self {
        self.adaptive = enabled;
        self
    }

    pub fn with_http3_only(mut self, enabled: bool) -> Self {
        self.http3_only = enabled;
        self
    }

    pub fn with_profile_store(mut self, path: PathBuf) -> Self {
        self.profiles = Arc::new(profiles::Profiles::open(path));
        self
    }
    /// Use portable disk I/O for reproducible comparison or OS troubleshooting.
    pub fn with_portable_io(mut self, enabled: bool) -> Self {
        self.portable_io = enabled;
        self
    }

    /// Maximum wait for the next read, excluding disk and rate limiter waits.
    pub fn with_read_idle_timeout(mut self, timeout: Duration) -> Result<Self> {
        anyhow::ensure!(!timeout.is_zero(), "HTTP read timeout must be positive");
        self.read_idle_timeout = timeout;
        let options = self.request_options.clone();
        self.with_request_options(options)
    }

    /// Applies headers and a proxy to every HTTP request of this engine.
    pub fn with_request_options(mut self, options: RequestOptions) -> Result<Self> {
        self.client = self.configured_client(&options, false)?;
        self.http3_selected = false;
        self.request_options = options;
        Ok(self)
    }

    fn configured_client(&self, options: &RequestOptions, http3: bool) -> Result<Client> {
        let mut builder =
            Self::client_builder(self.http1_only).read_timeout(self.read_idle_timeout);
        let mut headers = reqwest::header::HeaderMap::new();
        for (name, value) in &options.headers {
            let name = reqwest::header::HeaderName::from_bytes(name.trim().as_bytes())
                .with_context(|| format!("invalid header name {name:?}"))?;
            // Range and framing headers belong to the engine.
            if matches!(
                name.as_str(),
                "range" | "content-length" | "host" | "transfer-encoding"
            ) {
                continue;
            }
            let mut value = reqwest::header::HeaderValue::from_str(value.trim())
                .with_context(|| format!("invalid value for header {name}"))?;
            if matches!(name.as_str(), "cookie" | "authorization") {
                value.set_sensitive(true);
            }
            headers.append(name, value);
        }
        if let Some(agent) = headers.remove(reqwest::header::USER_AGENT) {
            builder = builder.user_agent(agent);
        }
        builder = builder.default_headers(headers);
        if let Some(path) = &self.transport_options.ca_certificate {
            builder = builder.add_root_certificate(reqwest::Certificate::from_der(
                &std::fs::read(path).context("cannot read additional TLS root")?,
            )?);
        }
        #[cfg(feature = "http3")]
        if http3 {
            builder = builder.http3_prior_knowledge();
        }
        #[cfg(not(feature = "http3"))]
        let _ = http3;
        if let Some(proxy) = &options.proxy {
            let mut p = reqwest::Proxy::all(&proxy.url).context("invalid proxy URL")?;
            if let (Some(user), Some(password)) = (&proxy.username, &proxy.password) {
                p = p.basic_auth(user, password);
            }
            builder = builder.proxy(p);
        }
        // A preconfigured TLS stack would ignore an additional root and cannot serve QUIC.
        if !http3 && self.transport_options.ca_certificate.is_none() {
            builder = Self::os_trust(builder, self.http1_only)?;
        }
        builder.build().context("failed to build HTTP client")
    }

    /// Windows and macOS verifiers can complete a chain whose intermediate the server
    /// omitted, as browsers do. Certificates are still fully validated.
    fn os_trust(
        builder: reqwest::ClientBuilder,
        http1_only: bool,
    ) -> Result<reqwest::ClientBuilder> {
        // Explicit certificate locations keep the previous loader, which honors them.
        let custom_roots = ["SSL_CERT_FILE", "SSL_CERT_DIR"]
            .iter()
            .any(|name| std::env::var_os(name).is_some());
        if cfg!(any(windows, target_os = "macos")) && !custom_roots {
            Ok(builder.use_preconfigured_tls(platform_tls(http1_only)?))
        } else {
            Ok(builder)
        }
    }

    /// Token buckets every received byte must pass (one per task, one global).
    pub fn with_limiters(mut self, limiters: Vec<Arc<RateLimiter>>) -> Self {
        self.limiters = limiters;
        self
    }

    fn bandwidth_limited(&self) -> bool {
        self.limiters.iter().any(|limiter| limiter.rate() > 0)
    }

    fn record_capacity(
        &self,
        key: String,
        workers: usize,
        bytes: u64,
        millis: u128,
        limited: bool,
    ) {
        self.profiles.learn(
            key,
            workers,
            bytes,
            millis,
            limited || self.bandwidth_limited(),
        );
    }

    async fn throttle(limiters: &[Arc<RateLimiter>], bytes: usize) {
        for limiter in limiters {
            limiter.acquire(bytes as u64).await;
        }
    }

    pub fn with_transport_options(mut self, options: crate::protocols::TransportOptions) -> Self {
        self.transport_options = options;
        self
    }

    /// A client configured like the engine's own, for the diagnostics.
    pub fn probe_client() -> Result<Client> {
        Self::os_trust(Self::client_builder(false), false)?
            .pool_max_idle_per_host(64)
            .build()
            .context("failed to build HTTP client")
    }

    fn client_builder(http1_only: bool) -> reqwest::ClientBuilder {
        let mut builder = Client::builder()
            .user_agent(concat!("Nibiru-Xtreme/", env!("CARGO_PKG_VERSION")))
            .connect_timeout(Duration::from_secs(10))
            .read_timeout(Duration::from_secs(30))
            .http2_initial_connection_window_size(HTTP2_CONNECTION_WINDOW)
            .http2_initial_stream_window_size(RANGE_CHUNK_SIZE as u32)
            .redirect(Policy::limited(10))
            .https_only(false);
        if http1_only {
            builder = builder.http1_only();
        }
        builder
    }

    pub fn with_auto_http3(mut self, enabled: bool) -> Self {
        self.auto_http3 = enabled;
        self
    }

    fn version(&self) -> reqwest::Version {
        if self.http3_selected {
            reqwest::Version::HTTP_3
        } else {
            reqwest::Version::HTTP_11
        }
    }
    fn get(&self, url: Url) -> reqwest::RequestBuilder {
        self.client.get(url).version(self.version())
    }
    fn head(&self, url: Url) -> reqwest::RequestBuilder {
        self.client.head(url).version(self.version())
    }

    async fn initial_response(
        &mut self,
        url: &Url,
        resume: bool,
        cancelled: &AtomicBool,
    ) -> Result<reqwest::Response> {
        if self.transport_options.ca_certificate.is_some() {
            self.client = self.configured_client(&self.request_options, false)?;
        }
        let key = self.profile_key(url);
        let build = |client: &Client, version| {
            let mut get = client.get(url.clone()).version(version);
            if self.request_options.max_connections != Some(1) || resume {
                get = get.header(
                    RANGE,
                    format!("bytes=0-{}", if resume { 0 } else { RANGE_CHUNK_SIZE - 1 }),
                );
            }
            get
        };
        let tcp = build(&self.client, reqwest::Version::HTTP_11);
        #[cfg(feature = "http3")]
        let mut h3_client = None;
        #[cfg(not(feature = "http3"))]
        let h3_client: Option<Client> = None;
        #[cfg(feature = "http3")]
        if self.auto_http3
            && !self.http1_only
            && url.scheme() == "https"
            && self.request_options.proxy.is_none()
            && !environment_proxy()
            && self
                .profiles
                .protocol(&key)
                .as_deref()
                .is_none_or(|p| p == "h3")
        {
            h3_client = self.configured_client(&self.request_options, true).ok();
        }
        let (response, h3) = {
            let selected = async {
                if let Some(client) = h3_client.as_ref() {
                    let h3 = async {
                        time::timeout(
                            Duration::from_secs(2),
                            build(client, reqwest::Version::HTTP_3).send(),
                        )
                        .await
                        .context("HTTP/3 initial response timed out")?
                        .map_err(reqwest::Error::without_url)
                        .map_err(Into::into)
                    };
                    let tcp = async {
                        tcp.send()
                            .await
                            .map_err(reqwest::Error::without_url)
                            .map_err(Into::into)
                    };
                    let (initial, used_h3) = transport::compete(h3, tcp).await?;
                    let (client, version) = if used_h3 {
                        (client, reqwest::Version::HTTP_3)
                    } else {
                        (&self.client, reqwest::Version::HTTP_11)
                    };
                    // Both transports expose the first headers to the race. Once
                    // selected, respect 429/503 before issuing another request.
                    let response = retry::range_response_with_initial(
                        build(client, version),
                        initial,
                        &self.log,
                        0,
                    )
                    .await?;
                    Ok((response, used_h3))
                } else {
                    retry::range_response(tcp, &self.log, 0)
                        .await
                        .map(|r| (r, false))
                }
            };
            tokio::pin!(selected);
            let mut ticker = time::interval(Duration::from_millis(50));
            let (response, h3) = loop {
                tokio::select! {
                    result = &mut selected => break result?,
                    _ = ticker.tick() => if cancelled.load(Ordering::Acquire) { bail!("cancelled"); },
                }
            };
            // Drop the racing futures before changing the selected transport.
            (response, h3)
        };
        let protocol = match response.version() {
            reqwest::Version::HTTP_3 => "h3",
            reqwest::Version::HTTP_2 => "h2",
            _ => "h1",
        };
        if response.status().is_success() {
            self.profiles.remember_protocol(key, protocol);
        }
        if h3 {
            self.client = h3_client.expect("selected HTTP/3 client");
            self.http3_selected = true;
        }
        self.log.info(
            "http.transport_selected",
            &format!("protocol={protocol} automatic={}", self.auto_http3),
        );
        Ok(response)
    }

    pub async fn download<F>(
        &self,
        request: DownloadRequest,
        cancelled: Arc<AtomicBool>,
        on_progress: F,
    ) -> Result<()>
    where
        F: FnMut(Progress) + Send,
    {
        if let Some(file) = crate::metalink::File::from_uri(&request.url)? {
            return self
                .download_metalink_file(&file, request.destination, cancelled, on_progress)
                .await;
        }
        self.clone()
            .download_inner(request, cancelled, on_progress)
            .await
    }
    async fn download_inner<F>(
        &mut self,
        mut request: DownloadRequest,
        cancelled: Arc<AtomicBool>,
        mut on_progress: F,
    ) -> Result<()>
    where
        F: FnMut(Progress) + Send,
    {
        // A WebDAV file is downloaded through its HTTP GET representation.
        // No collection traversal or write methods are implied by these aliases.
        if let Some(rest) = request.url.strip_prefix("webdav://") {
            request.url = format!("http://{rest}");
        } else if let Some(rest) = request.url.strip_prefix("webdavs://") {
            request.url = format!("https://{rest}");
        }
        let parsed = Url::parse(&request.url).context("invalid URL")?;
        if let Some(parent) = request.destination.parent() {
            fs::create_dir_all(parent).await?;
        }

        let _destination_lock = DestinationLock::acquire(&request.destination)?;

        #[cfg(any(feature = "ftp", feature = "sftp", feature = "http3"))]
        let context = crate::protocols::TransferContext {
            log: &self.log,
            limiters: &self.limiters,
        };
        if self.http3_only {
            #[cfg(not(feature = "http3"))]
            bail!("HTTP/3 is disabled in this build");
            #[cfg(feature = "http3")]
            return crate::protocols::http3::download(
                &parsed,
                &request.destination,
                &self.transport_options,
                &cancelled,
                &context,
                &mut on_progress,
            )
            .await;
        }
        match parsed.scheme() {
            "http" | "https" => {}
            #[cfg(feature = "ftp")]
            "ftp" | "ftps" | "ftpes" => {
                return crate::protocols::ftp::download(
                    &parsed,
                    &request.destination,
                    &self.transport_options,
                    &cancelled,
                    &context,
                    &mut on_progress,
                )
                .await;
            }
            #[cfg(feature = "sftp")]
            "sftp" => {
                return crate::protocols::sftp::download(
                    &parsed,
                    &request.destination,
                    &self.transport_options,
                    &cancelled,
                    &context,
                    &mut on_progress,
                )
                .await;
            }
            scheme => bail!("unsupported protocol: {scheme}"),
        }

        let existing = fs::metadata(&request.destination)
            .await
            .map(|m| m.len())
            .unwrap_or(0);

        let (_, state_path) = partial_paths(&request.destination);
        let resuming = fs::try_exists(&state_path).await.unwrap_or(false);
        let mut first = None;
        let segmented_total = if existing == 0 {
            let started = Instant::now();
            self.log
                .info("http.initial_get", &format!("url={}", redact_url(&parsed)));
            let response = self.initial_response(&parsed, resuming, &cancelled).await?;
            let total = if response.status() == StatusCode::PARTIAL_CONTENT {
                Some(prefix_total(
                    &response,
                    if resuming { 1 } else { RANGE_CHUNK_SIZE },
                )?)
            } else {
                None
            };
            if response.status() == StatusCode::RANGE_NOT_SATISFIABLE {
                // Empty resources and range-refusing servers can still have a plain GET representation.
                drop(response);
                None
            } else {
                if !resuming {
                    first = Some((response, started));
                }
                total.filter(|total| *total > RANGE_CHUNK_SIZE)
            }
        } else {
            None
        };
        if let Some(total) = segmented_total {
            match self
                .download_segmented(
                    parsed.clone(),
                    &request.destination,
                    total,
                    cancelled.clone(),
                    &mut on_progress,
                    first.take(),
                )
                .await
            {
                Ok(()) => return Ok(()),
                Err(error)
                    if error.is::<storage::checkpoints::BackgroundSyncError>()
                        || error.is::<retry::Throttled>()
                        || error.is::<retry::BodyExhausted>()
                        || error.is::<retry::TransportExhausted>() =>
                {
                    return Err(error);
                }
                Err(error) if !cancelled.load(Ordering::Acquire) => {
                    self.log.warn(
                        "http.segmented_fallback",
                        &format!("url={} reason={error}", redact_url(&parsed)),
                    );
                }
                Err(error) => return Err(error),
            }
        }

        self.download_single(
            parsed,
            request.destination,
            cancelled,
            &mut on_progress,
            first,
        )
        .await
    }

    async fn download_single<F>(
        &self,
        parsed: Url,
        destination: PathBuf,
        cancelled: Arc<AtomicBool>,
        on_progress: &mut F,
        first: Option<(reqwest::Response, Instant)>,
    ) -> Result<()>
    where
        F: FnMut(Progress) + Send,
    {
        let existing = fs::metadata(&destination)
            .await
            .map(|m| m.len())
            .unwrap_or(0);

        let identity_path = http_identity_path(&destination);
        let saved = if existing > 0 {
            anyhow::ensure!(
                fs::metadata(&identity_path)
                    .await
                    .map(|m| m.len() <= 65536)
                    .unwrap_or(false),
                "existing file has no verified HTTP resume identity"
            );
            let mut saved: HttpIdentity = serde_json::from_slice(&fs::read(&identity_path).await?)
                .context("invalid HTTP resume identity")?;
            let expected_origin = url_identity(&parsed);
            if saved.origin == parsed.as_str() {
                // Migrate legacy sidecars that stored URLs in cleartext. Accept them only
                // when the original URL matches exactly, then immediately replace both
                // stored URLs with fingerprints.
                let legacy_final =
                    Url::parse(&saved.final_url).context("invalid legacy HTTP resume identity")?;
                saved.origin = expected_origin.clone();
                saved.final_url = url_identity(&legacy_final);
                let temp = identity_path.with_extension("tmp");
                fs::write(&temp, serde_json::to_vec(&saved)?).await?;
                fs::rename(&temp, &identity_path).await?;
            }
            anyhow::ensure!(
                saved.origin == expected_origin
                    && (saved.etag.is_some() || saved.modified.is_some()),
                "cannot safely resume without the same origin and validator"
            );
            Some(saved)
        } else {
            None
        };
        let mut builder = self.get(parsed.clone());
        if let Some(saved) = &saved {
            builder = builder.header(RANGE, format!("bytes={existing}-")).header(
                IF_RANGE,
                saved.etag.as_ref().or(saved.modified.as_ref()).unwrap(),
            );
        }

        self.log.info(
            "http.request_started",
            &format!(
                "url={} destination={} resume_from={existing} mode=single",
                redact_url(&parsed),
                destination.display()
            ),
        );

        let prefetched = first.is_some();
        let (response, started) = if let Some(first) = first {
            first
        } else {
            let started = Instant::now();
            let response = builder
                .send()
                .await
                .map_err(reqwest::Error::without_url)
                .context("HTTP request failed")?;
            (response, started)
        };
        self.log.info(
            "http.response",
            &format!(
                "mode=single version={:?} status={} url={}",
                response.version(),
                response.status(),
                redact_url(response.url())
            ),
        );
        let status = response.status();

        if status == StatusCode::RANGE_NOT_SATISFIABLE
            && let Some(saved) = &saved
        {
            let head = self
                .head(parsed.clone())
                .send()
                .await
                .map_err(reqwest::Error::without_url)?;
            if head.status().is_success()
                && saved.matches(&parsed, &head)
                && head
                    .headers()
                    .get(CONTENT_LENGTH)
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.parse::<u64>().ok())
                    == Some(existing)
                && saved.total == Some(existing)
            {
                let _ = fs::remove_file(&identity_path).await;
                on_progress(Progress {
                    downloaded: existing,
                    total: Some(existing),
                    speed_bytes_per_second: 0,
                });
                return Ok(());
            }
        }
        if !status.is_success() {
            self.log_http_failure(response).await;
            bail!("HTTP error: {status}");
        }
        let validated_total = if let Some(saved) = &saved {
            anyhow::ensure!(
                status == StatusCode::PARTIAL_CONTENT && saved.matches(&parsed, &response),
                "HTTP source changed or ignored validated resume; existing file preserved"
            );
            let content_range = response
                .headers()
                .get(CONTENT_RANGE)
                .and_then(|v| v.to_str().ok())
                .context("resume response lacks Content-Range")?;
            let (bounds, total) = content_range
                .strip_prefix("bytes ")
                .and_then(|v| v.split_once('/'))
                .context("invalid resume Content-Range")?;
            let (start, end) = bounds.split_once('-').context("invalid resume bounds")?;
            let (start, end, total) = (
                start.parse::<u64>()?,
                end.parse::<u64>()?,
                total.parse::<u64>()?,
            );
            anyhow::ensure!(
                start == existing
                    && end.checked_add(1) == Some(total)
                    && saved.total.is_none_or(|n| n == total),
                "resume range/length mismatch"
            );
            anyhow::ensure!(
                response
                    .content_length()
                    .is_none_or(|n| existing.checked_add(n) == Some(total)),
                "resume body length mismatch"
            );
            Some(total)
        } else {
            anyhow::ensure!(
                status != StatusCode::PARTIAL_CONTENT
                    || prefetched && prefix_total(&response, RANGE_CHUNK_SIZE)? <= RANGE_CHUNK_SIZE,
                "unexpected partial response without Range"
            );
            let mut identity = HttpIdentity::response(&parsed, &response);
            if status == StatusCode::PARTIAL_CONTENT {
                identity.total = Some(prefix_total(&response, RANGE_CHUNK_SIZE)?);
            }
            anyhow::ensure!(
                !fs::try_exists(&destination).await?,
                "destination already exists"
            );
            let temp = identity_path.with_extension("tmp");
            fs::write(&temp, serde_json::to_vec(&identity)?).await?;
            fs::rename(&temp, &identity_path).await?;
            identity.total
        };
        let resumed = saved.is_some();
        let total = validated_total;
        anyhow::ensure!(
            self.expected_size
                .is_none_or(|n| total.is_none_or(|total| total == n)),
            "HTTP length differs from Metalink size"
        );

        // Delay creation until data arrives. Cancellation before byte one must
        // never strand an empty destination or take ownership of a user's file.
        let mut file = if resumed {
            Some(OpenOptions::new().append(true).open(&destination).await?)
        } else {
            None
        };

        let mut downloaded = if resumed { existing } else { 0 };
        let mut telemetry = TransferLog::new("single", started, downloaded);
        let mut last_report = Instant::now();
        let mut last_report_bytes = downloaded;
        let mut stream = response.bytes_stream();
        let mut log_ticker = time::interval(Duration::from_secs(1));
        log_ticker.set_missed_tick_behavior(time::MissedTickBehavior::Skip);

        loop {
            let chunk = tokio::select! {
                chunk = stream.next() => match chunk {
                    Some(chunk) => chunk,
                    None => break,
                },
                _ = log_ticker.tick() => {
                    if cancelled.load(Ordering::Acquire){if let Some(f)=&mut file { f.flush().await?; }bail!("cancelled");}
                    telemetry.record(&self.log, downloaded, total, 1, false);
                    continue;
                }
            };
            if cancelled.load(Ordering::Acquire) {
                if let Some(f) = &mut file {
                    f.flush().await?;
                }
                self.log.warn(
                    "http.download_paused",
                    &format!(
                        "destination={} downloaded={downloaded} mode=single",
                        destination.display()
                    ),
                );
                return Err(anyhow!("cancelled"));
            }
            let chunk = chunk
                .map_err(reqwest::Error::without_url)
                .context("HTTP body read failed")?;
            anyhow::ensure!(
                self.expected_size
                    .is_none_or(|n| downloaded.saturating_add(chunk.len() as u64) <= n),
                "HTTP body exceeds Metalink size"
            );
            Self::throttle(&self.limiters, chunk.len()).await;
            if chunk.is_empty() {
                continue;
            }
            anyhow::ensure!(
                total.is_none_or(|n| downloaded.saturating_add(chunk.len() as u64) <= n),
                "HTTP body length mismatch"
            );
            if file.is_none() {
                file = Some(fs::File::create_new(&destination).await?);
            }
            file.as_mut().unwrap().write_all(&chunk).await?;
            downloaded = downloaded.saturating_add(chunk.len() as u64);

            let now = Instant::now();
            if now.duration_since(last_report) >= Duration::from_millis(250) {
                let elapsed = now.duration_since(last_report).as_secs_f64().max(0.001);
                let delta = downloaded.saturating_sub(last_report_bytes);
                on_progress(Progress {
                    downloaded,
                    total,
                    speed_bytes_per_second: (delta as f64 / elapsed) as u64,
                });
                last_report = now;
                last_report_bytes = downloaded;
            }
        }

        telemetry.record(&self.log, downloaded, total, 0, true);
        anyhow::ensure!(
            total.is_none_or(|n| downloaded == n),
            "HTTP body length mismatch"
        );
        anyhow::ensure!(
            self.expected_size.is_none_or(|n| downloaded == n),
            "HTTP body differs from Metalink size"
        );
        let transfer_ms = started.elapsed().as_millis();
        self.log.info(
            "http.finalization_started",
            &format!("mode=single downloaded={downloaded} transfer_ms={transfer_ms}"),
        );
        let finalizing = Instant::now();
        if let Some(f) = &mut file {
            f.flush().await?;
        } else {
            fs::File::create_new(&destination).await?;
        }
        // A server may accept the prefix range and then ignore later ranges.
        // The segmented workers and checkpoint saver have already been joined
        // before falling back here. Keep their resume state if this GET fails;
        // discard it only after the full plain GET has passed its length check
        // and flush, while we still own the destination lock.
        let (part_path, state_path) = partial_paths(&destination);
        for path in [state_path, part_path] {
            if let Err(error) = fs::remove_file(&path).await
                && error.kind() != std::io::ErrorKind::NotFound
            {
                self.log.warn(
                    "http.auxiliary_cleanup_failed",
                    &format!("path={} error={error}", path.display()),
                );
            }
        }
        let finalize_ms = finalizing.elapsed().as_millis();
        on_progress(Progress {
            downloaded,
            total: total.or(Some(downloaded)),
            speed_bytes_per_second: if started.elapsed().as_secs_f64() > 0.0 {
                (downloaded.saturating_sub(if resumed { existing } else { 0 }) as f64
                    / started.elapsed().as_secs_f64()) as u64
            } else {
                0
            },
        });

        self.log.info(
            "http.download_completed",
            &format!(
                "destination={} bytes={} elapsed_ms={} resumed={} mode=single transfer_ms={transfer_ms} finalize_ms={finalize_ms}",
                destination.display(),
                downloaded,
                started.elapsed().as_millis(),
                resumed,
            ),
        );
        let _ = fs::remove_file(&identity_path).await;
        Ok(())
    }

    /// Reads the record left by an interrupted run and asks the server whether the resource is
    /// still the one it describes. Returns the finished blocks and the resource identity, or
    /// `None` (after deleting the stale files) when the partial cannot be trusted.
    async fn load_partial(
        &self,
        url: &Url,
        paths: (&Path, &Path),
        total: u64,
        block_count: usize,
        origin: &str,
        cancelled: Arc<AtomicBool>,
    ) -> Option<(
        Vec<bool>,
        ResourceIdentity,
        std::collections::BTreeMap<usize, String>,
    )> {
        let (part_path, state_path) = paths;
        let record = fs::read(state_path).await.ok();
        let part_len = fs::metadata(part_path).await.ok().map(|m| m.len());
        if record.is_none() && part_len.is_none() {
            return None;
        }
        let trusted = async {
            let record = record.filter(|bytes| bytes.len() <= 64 << 20)?;
            let state: PartialState = serde_json::from_slice(&record).ok()?;
            if !matches!(state.version, 1 | PARTIAL_STATE_VERSION)
                || state.total != total
                || state.block != RANGE_CHUNK_SIZE
                || state.origin != origin
                || part_len != Some(total)
            {
                return None;
            }
            let mut blocks = decode_blocks(&state.done, block_count)?;
            let validator = state.etag.clone().or_else(|| state.modified.clone())?;
            let response = self
                .get(url.clone())
                .header(RANGE, "bytes=0-0")
                .header(IF_RANGE, validator)
                .send()
                .await
                .ok()?;
            let value = |key| {
                response
                    .headers()
                    .get(key)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned)
            };
            let etag = value(ETAG).filter(|etag| !etag.starts_with("W/"));
            let modified = value(LAST_MODIFIED);
            let same = if state.etag.is_some() {
                etag == state.etag
            } else {
                modified.is_some() && modified == state.modified
            };
            if response.status() != StatusCode::PARTIAL_CONTENT
                || !same
                || validate_content_range(response.headers().get(CONTENT_RANGE), 0, 0, total)
                    .is_err()
            {
                return None;
            }
            let identity = (response.url().to_string(), etag, modified);
            drop(response);
            let path = part_path.to_path_buf();
            let hashes = state.hashes;
            let cancel = cancelled.clone();
            let (blocks, hashes, rejected) = tokio::task::spawn_blocking(move || {
                let rejected = storage::integrity::verify(
                    &path,
                    total,
                    RANGE_CHUNK_SIZE,
                    &mut blocks,
                    &hashes,
                    &cancel,
                )?;
                Ok::<_, std::io::Error>((blocks, hashes, rejected))
            })
            .await
            .ok()?
            .ok()?;
            self.log.info(
                "http.resume_integrity",
                &format!("algorithm=blake3 rejected_blocks={rejected}"),
            );
            Some((blocks, identity, hashes))
        }
        .await;
        match &trusted {
            Some((blocks, _, _)) => self.log.info(
                "http.resume_partial",
                &format!(
                    "blocks_done={} blocks_total={block_count}",
                    blocks.iter().filter(|done| **done).count()
                ),
            ),
            None if cancelled.load(Ordering::Acquire) => {}
            None => {
                self.log.warn(
                    "http.resume_discarded",
                    "reason=partial_not_verifiable_against_the_server",
                );
                let _ = fs::remove_file(part_path).await;
                let _ = fs::remove_file(state_path).await;
            }
        }
        trusted
    }

    async fn download_segmented<F>(
        &self,
        parsed: Url,
        destination: &Path,
        total: u64,
        cancelled: Arc<AtomicBool>,
        on_progress: &mut F,
        mut first: Option<(reqwest::Response, Instant)>,
    ) -> Result<()>
    where
        F: FnMut(Progress) + Send,
    {
        anyhow::ensure!(
            self.expected_size.is_none_or(|n| total == n),
            "HTTP range length differs from Metalink size"
        );
        let mut rate_limited = self.bandwidth_limited();
        let started = first.as_ref().map(|f| f.1).unwrap_or_else(Instant::now);
        let workers = self.connection_count(total);
        let (part_path, state_path) = partial_paths(destination);
        let block_count = total.div_ceil(RANGE_CHUNK_SIZE) as usize;
        let origin = resume_key(&parsed);
        // A partial from an earlier run is reused only after the server confirms it is still the
        // same resource; anything else is discarded and the transfer starts over.
        let resumed = self
            .load_partial(
                &parsed,
                (&part_path, &state_path),
                total,
                block_count,
                &origin,
                cancelled.clone(),
            )
            .await;
        if cancelled.load(Ordering::Acquire) {
            bail!("cancelled");
        }
        let digests = Arc::new(
            resumed
                .as_ref()
                .map_or_else(storage::integrity::BlockDigests::default, |r| {
                    storage::integrity::BlockDigests::restored(r.2.clone(), &r.0)
                }),
        );
        let done_blocks: Arc<Vec<AtomicBool>> = Arc::new(
            (0..block_count)
                .map(|index| AtomicBool::new(resumed.as_ref().is_some_and(|r| r.0[index])))
                .collect(),
        );
        let resumed_bytes: u64 = resumed
            .as_ref()
            .map(|r| {
                r.0.iter()
                    .enumerate()
                    .filter(|(_, done)| **done)
                    .map(|(index, _)| block_len(index, total))
                    .sum()
            })
            .unwrap_or(0);
        if resumed.is_some() {
            first = None;
        }
        let identity_seed = resumed
            .map(|r| r.1)
            .or_else(|| first.as_ref().map(|f| resource_identity(&f.0)));
        let fresh_file = first.is_some() || identity_seed.is_none();
        if identity_seed.is_none() {
            let _ = fs::remove_file(&state_path).await;
        }
        #[cfg(windows)]
        let mut prepared = nibiru_platform::SparseFile::open(&part_path, fresh_file, total)?;
        #[cfg(windows)]
        let file = {
            self.log.info(
                "http.storage_sparse",
                &format!(
                    "enabled={} error={:?}",
                    prepared.is_sparse(),
                    prepared.preparation_error()
                ),
            );
            prepared.file().try_clone()?
        };
        #[cfg(not(windows))]
        let file = StdOpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(fresh_file)
            .open(&part_path)?;
        #[cfg(not(windows))]
        if fresh_file {
            file.set_len(total)?;
        }
        let file = Arc::new(file);
        let writer =
            storage::writer::Writer::open(file.clone(), &part_path, self.portable_io).await;
        self.log.info(
            "http.storage_backend",
            &format!("backend={}", writer.backend()),
        );
        let mut checkpoints = if self.sync_interval_bytes > 0 {
            Some(storage::checkpoints::BackgroundSync::start(
                file.clone(),
                self.sync_interval_bytes,
                self.log.clone(),
            )?)
        } else {
            None
        };

        let identity = Arc::new(std::sync::Mutex::new(identity_seed));
        let prefix_len = first.as_ref().map(|_| total.min(RANGE_CHUNK_SIZE));
        let scheduler = Arc::new(if let Some(n) = prefix_len {
            ranges::Scheduler::with_prefix(workers, n)
        } else {
            ranges::Scheduler::new(workers)
        });
        let completed = Arc::new(AtomicU64::new(resumed_bytes));
        let metrics = Arc::new(RangeMetrics::default());
        let origin_url = first
            .as_ref()
            .map_or(&parsed, |(response, _)| response.url());
        let budget = budget::Budget::new(
            workers,
            self.origin_limits.clone(),
            self.origin_budget_key(origin_url),
        );
        let mut initial_permit = if first.is_some() {
            Some(budget.enter().await)
        } else {
            None
        };
        self.log.info(
            "http.origin_limit",
            &format!(
                "maximum_workers={workers} effective_limit={}",
                budget.limit()
            ),
        );
        let mut set = JoinSet::new();
        let profile_key = self.profile_key(&parsed);
        if let Some(stats) = &self.log.stats
            && let Ok(mut s) = stats.lock()
        {
            s.origin_history = self.profiles.history(&profile_key);
        }
        let initial_workers = if self.adaptive {
            self.profiles.workers(&profile_key, workers)
        } else {
            workers
        };
        let (adaptive_limit, _) = tokio::sync::watch::channel(initial_workers);
        let active_ranges = Arc::new(AtomicU32::new(0));
        let mut controller = self
            .adaptive
            .then(|| adaptive::Controller::with_initial(workers, initial_workers));
        if self.adaptive {
            self.log.info("http.adaptive_started", &format!(
                "maximum_workers={workers} initial_workers={initial_workers} window_ms=4000 sync_interval_bytes={}",
                self.sync_interval_bytes,
            ));
        }

        self.log.info(
            "http.segmented_started",
            &format!(
                "url={} destination={} total={} workers={} chunk_size={} max_range_size={MAX_HTTP_RANGE_SIZE} sync_interval_bytes={} resumed_bytes={resumed_bytes}",
                redact_url(&parsed),
                destination.display(),
                total,
                workers,
                RANGE_CHUNK_SIZE,
                self.sync_interval_bytes,
            ),
        );

        for worker_id in 0..workers {
            let mut first = if worker_id == 0 {
                first.take().map(|f| f.0)
            } else {
                None
            };
            let mut initial_permit = if worker_id == 0 {
                initial_permit.take()
            } else {
                None
            };
            let budget = budget.clone();
            let client = self.client.clone();
            let version = self.version();
            let identity = identity.clone();
            let url = parsed.clone();
            let writer = writer.clone();
            let scheduler = scheduler.clone();
            let completed = completed.clone();
            let done_blocks = done_blocks.clone();
            let digests = digests.clone();
            let cancelled = cancelled.clone();
            let metrics = metrics.clone();
            let log = self.log.clone();
            let limiters = self.limiters.clone();
            let mut gate = self.adaptive.then(|| adaptive::Gate {
                limit: adaptive_limit.subscribe(),
                wake_all: adaptive_limit.clone(),
                maximum: workers,
                active: active_ranges.clone(),
                worker: worker_id,
            });
            set.spawn(async move {
                let mut body_retries = 0;
                let mut buffer = Vec::with_capacity(RANGE_CHUNK_SIZE as usize);
                loop {
                    if cancelled.load(Ordering::Acquire) {
                        return Err(anyhow!("cancelled"));
                    }
                    let range_workers = if let Some(gate) = gate.as_mut() {
                        let Some(limit) = gate.enter().await else {
                            break;
                        };
                        limit
                    } else {
                        workers
                    };
                    let initial = first.take();
                    let Some((start, end)) = (if initial.is_some() { Some((0, prefix_len.unwrap()-1)) } else { scheduler.claim(worker_id, total, range_workers, &done_blocks)? }) else {
                        break;
                    };
                    if end + 1 == total
                        && let Some(gate) = gate.as_ref()
                    {
                        gate.wake_all.send_replace(gate.maximum);
                    }
                    let _active_range = gate.as_ref().map(adaptive::Gate::track);

                    let requesting = Instant::now();
                    let mut request = client
                        .get(url.clone())
                        .version(version)
                        .header(RANGE, format!("bytes={start}-{end}"));
                    let validator = {
                        let guard = identity
                            .lock()
                            .map_err(|_| anyhow!("HTTP identity lock poisoned"))?;
                        guard
                            .as_ref()
                            .and_then(|(_, etag, modified)| etag.clone().or(modified.clone()))
                    };
                    if let Some(validator) = validator {
                        request = request.header(IF_RANGE, validator);
                    }
                    let (response, mut permit) = if let Some(response) = initial { (response, initial_permit.take()) } else { retry::range_response_limited(request, &log, worker_id, Some(&budget)).await? };
                    // An error page has no authority to establish or change the
                    // file's identity. Throttling is handled before this check.
                    if response.status() != StatusCode::PARTIAL_CONTENT {
                        bail!(
                            "range worker {worker_id} expected 206, got {}",
                            response.status()
                        );
                    }
                    validate_content_range(
                        response.headers().get(CONTENT_RANGE),
                        start,
                        end,
                        total,
                    )?;
                    let value = |key| {
                        response
                            .headers()
                            .get(key)
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_owned)
                    };
                    let etag = value(ETAG).filter(|etag| !etag.starts_with("W/"));
                    let actual = (response.url().to_string(), etag, value(LAST_MODIFIED));
                    {
                        let mut expected = identity
                            .lock()
                            .map_err(|_| anyhow!("HTTP identity lock poisoned"))?;
                        if let Some(expected) = expected.as_ref() {
                            anyhow::ensure!(
                                expected == &actual,
                                "HTTP resource identity changed between ranges"
                            );
                        } else {
                            *expected = Some(actual);
                        }
                    }
                    metrics
                        .header_wait_us
                        .fetch_add(requesting.elapsed().as_micros() as u64, Ordering::Relaxed);
                    metrics.ranges.fetch_add(1, Ordering::Relaxed);
                    if let Some(stats)=&log.stats && let Ok(mut stats)=stats.lock(){stats.range(worker_id,start,end,response.version());}
                    match response.version() {
                        reqwest::Version::HTTP_10 | reqwest::Version::HTTP_11 => {
                            metrics.http1_ranges.fetch_add(1, Ordering::Relaxed);
                        }
                        reqwest::Version::HTTP_2 => {
                            metrics.http2_ranges.fetch_add(1, Ordering::Relaxed);
                        }
                        reqwest::Version::HTTP_3 => { metrics.http3_ranges.fetch_add(1, Ordering::Relaxed); }
                        _ => {}
                    }
                    if start == 0 {
                        log.info(
                            "http.response",
                            &format!(
                                "mode=segmented version={:?} status={} url={}",
                                response.version(),
                                response.status(),
                                redact_url(response.url())
                            ),
                        );
                    }

                    let expected = end.saturating_sub(start).saturating_add(1);
                    let mut body = response.bytes_stream();
                    let mut received = 0_u64;
                    let mut written = 0_u64;
                    let mut body_wait_us = 0_u64;
                    let mut storage_wait_us = 0_u64;
                    let mut handed_off = false;
                    buffer.clear();
                    let mut interrupted = None;
                    'body: loop {
                        let receiving = Instant::now();
                        let chunk = body.next().await;
                        body_wait_us += receiving.elapsed().as_micros() as u64;
                        let Some(chunk) = chunk else {
                            break;
                        };
                        if cancelled.load(Ordering::Acquire) {
                            bail!("cancelled");
                        }
                        let chunk = match chunk { Ok(chunk) => chunk, Err(error) => { interrupted = Some(anyhow!(error.without_url())); break; } };
                        if chunk.len() as u64 > expected.saturating_sub(received) {
                            bail!(
                                "range worker {worker_id} body exceeds expected length {expected}"
                            );
                        }
                        if !chunk.is_empty() && let Some(permit) = permit.as_mut() { permit.accepted(); }
                        Self::throttle(&limiters, chunk.len()).await;
                        received += chunk.len() as u64;
                        let mut part = chunk.as_ref();
                        while !part.is_empty() {
                            let take = part.len().min(RANGE_CHUNK_SIZE as usize - buffer.len());
                            buffer.extend_from_slice(&part[..take]);
                            part = &part[take..];
                            if buffer.len() == RANGE_CHUNK_SIZE as usize {
                                let block = std::mem::take(&mut buffer);
                                let (wait, reused) = write_range_block(
                                    writer.clone(),
                                    start + written,
                                    block,
                                    completed.clone(),
                                    done_blocks.clone(),
                            digests.clone(),
                                )
                                .await?;
                                storage_wait_us += wait;
                                written += RANGE_CHUNK_SIZE;
                                buffer = reused;
                                buffer.clear();
                                if !scheduler.advance(worker_id, start + written)?
                                    && written < expected
                                {
                                    // A helper owns the remaining bytes. Dropping this
                                    // response stops the old request before any of
                                    // those bytes can reach disk or the resume bitmap.
                                    handed_off = true;
                                    break 'body;
                                }
                            }
                        }
                    }
                    if !handed_off && received != expected {
                        let error = interrupted.unwrap_or_else(|| anyhow!("range worker {worker_id} length mismatch expected={expected} got={received}"));
                        if body_retries >= 2 { return Err(error).context(retry::BodyExhausted); }
                        body_retries += 1;
                        drop(body);
                        scheduler.requeue(worker_id, start + written)?;
                        log.warn("http.range_body_retry", &format!("worker={worker_id} retry={body_retries} committed_offset={} reason={}", start+written, download_error_message(&error)));
                        continue;
                    }
                    if !buffer.is_empty() {
                        storage_wait_us += write_range_block(
                            writer.clone(),
                            start + written,
                            std::mem::take(&mut buffer),
                            completed.clone(),
                            done_blocks.clone(),
                            digests.clone(),
                        )
                        .await?.0;
                    }
                    metrics
                        .body_wait_us
                        .fetch_add(body_wait_us, Ordering::Relaxed);
                    metrics
                        .storage_wait_us
                        .fetch_add(storage_wait_us, Ordering::Relaxed);
                }
                Ok::<(), anyhow::Error>(())
            });
        }

        let mut telemetry = TransferLog::new("segmented", started, resumed_bytes);
        let mut last_at = Instant::now();
        let mut last_bytes = resumed_bytes;
        let mut saver: Option<tokio::task::JoinHandle<Result<()>>> = None;
        let mut ticks = 0_u32;
        let mut ticker = time::interval(Duration::from_millis(250));
        ticker.set_missed_tick_behavior(time::MissedTickBehavior::Skip);

        while !set.is_empty() {
            tokio::select! {
                _ = ticker.tick() => {
                    rate_limited |= self.bandwidth_limited();
                    if cancelled.load(Ordering::Acquire) {
                        set.abort_all();
                        while set.join_next().await.is_some() {}
                        let _ = storage::checkpoints::finish(checkpoints.take()).await;
                        if let Some(saver) = saver.take() {
                            let _ = saver.await;
                        }
                        writer.finish().await?;
                        suspend_partial(
                            file.clone(),
                            &part_path,
                            &state_path,
                            partial_template(&identity, total, &origin),
                            done_blocks.clone(),
                            digests.clone(),
                        )
                        .await;
                        drop(file);
                        return Err(anyhow!("cancelled"));
                    }
                    let now = Instant::now();
                    let done = completed.load(Ordering::Acquire).min(total);
                    let elapsed = now.duration_since(last_at).as_secs_f64().max(0.001);
                    let speed = (done.saturating_sub(last_bytes) as f64 / elapsed) as u64;
                    on_progress(Progress {
                        downloaded: done,
                        total: Some(total),
                        speed_bytes_per_second: speed,
                    });
                    telemetry.record(&self.log, done, Some(total), set.len(), false);
                    if let Some(controller) = controller.as_mut() {
                        let unclaimed = total.saturating_sub(scheduler.next_offset());
                        if let Some(decision) = controller.observe(
                            started.elapsed().as_millis() as u64, done,
                            active_ranges.load(Ordering::Acquire), unclaimed,
                        ) {
                            adaptive_limit.send_replace(decision.target);
                            self.log.info("http.adaptive_decision", &format!(
                                "previous_workers={} target_workers={} measured_bytes_per_second={} reference_bytes_per_second={} reason={}",
                                decision.previous, decision.target, decision.measured_bps,
                                decision.reference_bps, decision.reason,
                            ));
                        }
                        // All data is assigned: wake parked workers so they can
                        // observe the exhausted allocator and exit without a request.
                        if unclaimed == 0 { adaptive_limit.send_replace(workers); }
                    }
                    if let Some(worker) = checkpoints.as_mut() {
                        worker.consider(done, total);
                    }
                    ticks = ticks.wrapping_add(1);
                    if ticks.is_multiple_of(8)
                        && saver.as_ref().is_none_or(tokio::task::JoinHandle::is_finished)
                        && let Some(state) = partial_template(&identity, total, &origin)
                    {
                        saver = Some(tokio::spawn(save_partial_state(
                            file.clone(),
                            state_path.clone(),
                            state,
                            done_blocks.clone(),
                            digests.clone(),
                        )));
                    }
                    last_at = now;
                    last_bytes = done;
                }
                joined = set.join_next() => {
                    match joined {
                        Some(Ok(Ok(()))) => {}
                        Some(Ok(Err(error))) => {
                            set.abort_all();
                            while set.join_next().await.is_some() {}
                            let checkpoint_result = storage::checkpoints::finish(checkpoints.take()).await;
                            if let Some(saver) = saver.take() {
                                    let _ = saver.await;
                            }
                            // A resource that changed under us cannot be resumed; anything else
                            // (a dropped connection) keeps the finished blocks for the next run.
                            let template = (!error.to_string().contains("resource identity changed"))
                                .then(|| partial_template(&identity, total, &origin))
                                .flatten();
                            writer.finish().await?;
                            suspend_partial(file.clone(), &part_path, &state_path, template, done_blocks.clone(), digests.clone()).await;
                            drop(file);
                            checkpoint_result?;
                            return Err(error);
                        }
                        Some(Err(error)) => {
                            set.abort_all();
                            while set.join_next().await.is_some() {}
                            let checkpoint_result = storage::checkpoints::finish(checkpoints.take()).await;
                            if let Some(saver) = saver.take() {
                                    let _ = saver.await;
                            }
                            writer.finish().await?;
                            suspend_partial(
                                file.clone(),
                                &part_path,
                                &state_path,
                                partial_template(&identity, total, &origin),
                                done_blocks.clone(),
                            digests.clone(),
                            )
                            .await;
                            drop(file);
                            checkpoint_result?;
                            return Err(anyhow!("range worker panicked: {error}"));
                        }
                        None => break,
                    }
                }
            }
        }

        if let Some(saver) = saver.take() {
            let _ = saver.await;
        }
        let done = completed.load(Ordering::Acquire);
        if done != total {
            let checkpoint_result = storage::checkpoints::finish(checkpoints.take()).await;
            writer.finish().await?;
            suspend_partial(
                file.clone(),
                &part_path,
                &state_path,
                partial_template(&identity, total, &origin),
                done_blocks.clone(),
                digests.clone(),
            )
            .await;
            drop(file);
            checkpoint_result?;
            bail!("segmented download incomplete expected={total} got={done}");
        }

        metrics.report(&self.log);
        telemetry.record(&self.log, done, Some(total), 0, true);
        let transfer_ms = started.elapsed().as_millis();
        self.log.info(
            "http.finalization_started",
            &format!("mode=segmented downloaded={done} transfer_ms={transfer_ms}"),
        );
        let finalizing = Instant::now();
        // All bytes are written, but publication still waits for synchronization
        // and the atomic rename. RPC remains active until those steps succeed.
        on_progress(Progress {
            downloaded: done,
            total: Some(total),
            speed_bytes_per_second: 0,
        });
        self.log.info(
            "http.range_handoffs",
            &format!("count={}", scheduler.handoffs()),
        );
        let checkpoint_stats = match storage::checkpoints::finish(checkpoints.take()).await {
            Ok(stats) => stats,
            Err(error) => {
                writer.finish().await?;
                suspend_partial(
                    file.clone(),
                    &part_path,
                    &state_path,
                    partial_template(&identity, total, &origin),
                    done_blocks.clone(),
                    digests.clone(),
                )
                .await;
                drop(file);
                return Err(error);
            }
        };
        let checkpoint_wait_ms = finalizing.elapsed().as_millis();
        #[cfg(windows)]
        if let Err(error) = prepared.finish() {
            self.log
                .warn("http.storage_sparse_finish", &format!("error={error}"));
        }
        let syncing = Instant::now();
        writer.finish().await?;
        file.sync_all()?;
        let sync_ms = syncing.elapsed().as_millis();
        let closing = Instant::now();
        drop(file);
        #[cfg(windows)]
        drop(prepared);
        let close_ms = closing.elapsed().as_millis();

        let renaming = Instant::now();
        let published = tempfile::TempPath::try_from_path(&part_path)
            .map_err(|error| (error, None))
            .and_then(|temporary| {
                temporary
                    .persist_noclobber(destination)
                    .map_err(|error| (error.error, Some(error.path)))
            });
        if let Err((error, kept)) = published {
            // A foreign destination must survive. Retain our completed payload too.
            if let Some(path) = kept {
                let _ = path.keep();
            }
            return Err(error)
                .context("cannot publish completed file without overwriting another file");
        }
        let _ = fs::remove_file(&state_path).await;
        let rename_ms = renaming.elapsed().as_millis();
        let finalize_ms = finalizing.elapsed().as_millis();

        let elapsed = started.elapsed().as_secs_f64().max(0.001);
        on_progress(Progress {
            downloaded: total,
            total: Some(total),
            speed_bytes_per_second: (total as f64 / elapsed) as u64,
        });
        self.log.info(
            "http.download_completed",
            &format!(
                "destination={} bytes={} elapsed_ms={} mode=segmented workers={workers} transfer_ms={transfer_ms} finalize_ms={finalize_ms} sync_ms={sync_ms} close_ms={close_ms} destination_cleanup_ms=0 rename_ms={rename_ms} checkpoint_wait_ms={checkpoint_wait_ms} checkpoint_count={} checkpoint_sync_ms_sum={} adaptive={} adaptive_target_at_end={}",
                destination.display(),
                total,
                started.elapsed().as_millis(),
                checkpoint_stats.count,
                checkpoint_stats.elapsed_ms,
                self.adaptive,
                controller.as_ref().map_or(workers, adaptive::Controller::target),
            ),
        );
        self.record_capacity(
            profile_key,
            controller
                .as_ref()
                .map_or(workers, adaptive::Controller::target),
            total.saturating_sub(resumed_bytes),
            transfer_ms,
            rate_limited || budget.limit() < workers,
        );
        Ok(())
    }

    fn profile_key(&self, url: &Url) -> String {
        // Hints are scoped to both the request context and local route. No
        // hostname, signed URL, credential or address is written to disk.
        let route = std::net::UdpSocket::bind("0.0.0.0:0")
            .ok()
            .and_then(|s| {
                s.connect("192.0.2.1:9").ok()?;
                s.local_addr().ok().map(|a| a.ip().to_string())
            })
            .unwrap_or_default();
        format!(
            "{:x}",
            Sha256::digest(format!("{}|{route}", self.origin_budget_key(url)))
        )
    }

    pub async fn probe(&self, url: &str) -> Result<(Option<u64>, bool)> {
        self.probe_http(url, false).await
    }

    fn origin_budget_key(&self, url: &Url) -> String {
        let context = format!(
            "{}|{:?}|{:?}|{:?}|{:?}",
            url.origin().ascii_serialization(),
            self.request_options.proxy,
            self.request_options.headers,
            url.username(),
            url.password()
        );
        format!("{:x}", Sha256::digest(context.as_bytes()))
    }

    /// Download startup only tests ranges when the length and settings allow splitting.
    /// The public probe still checks range support for files of every size.
    async fn probe_http(&self, url: &str, for_segmentation: bool) -> Result<(Option<u64>, bool)> {
        let parsed = Url::parse(url)?;
        if !matches!(parsed.scheme(), "http" | "https") {
            bail!("unsupported protocol");
        }

        let head = self
            .head(parsed.clone())
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;
        let total = head
            .headers()
            .get(CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<u64>().ok());
        let advertised_ranges = head
            .headers()
            .get(ACCEPT_RANGES)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.eq_ignore_ascii_case("bytes"));

        if total.is_none() {
            return Ok((None, false));
        }

        if advertised_ranges
            && (!for_segmentation
                || total.is_some_and(|n| n >= MIN_SEGMENTED_SIZE && self.connection_count(n) > 1))
        {
            // A real payload range verifies 206, Content-Range, length and
            // resource identity before publication. Do not spend another RTT
            // on a one-byte GET that would be thrown away at download startup.
            if for_segmentation {
                return Ok((total, true));
            }
            let mut probe = self
                .get(parsed)
                .header(RANGE, "bytes=0-0")
                .send()
                .await
                .map_err(reqwest::Error::without_url)?;
            if probe.status() == StatusCode::PARTIAL_CONTENT
                && validate_content_range(
                    probe.headers().get(CONTENT_RANGE),
                    0,
                    0,
                    total.unwrap_or_default(),
                )
                .is_ok()
            {
                // Finish the one-byte probe before opening payload connections.
                // A server can send headers before the probe body.
                if probe.content_length() == Some(1)
                    && probe
                        .chunk()
                        .await
                        .map_err(reqwest::Error::without_url)?
                        .is_some_and(|chunk| chunk.len() == 1)
                {
                    return Ok((total, true));
                }
            }
        }
        Ok((total, false))
    }
}

fn prefix_total(response: &reqwest::Response, requested: u64) -> Result<u64> {
    let raw = response
        .headers()
        .get(CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
        .context("missing initial Content-Range")?;
    let total = raw
        .rsplit_once('/')
        .context("invalid initial Content-Range")?
        .1
        .parse::<u64>()?;
    anyhow::ensure!(total > 0, "empty partial response");
    let length = total.min(requested);
    validate_content_range(response.headers().get(CONTENT_RANGE), 0, length - 1, total)?;
    anyhow::ensure!(
        response.content_length().is_none_or(|n| n == length),
        "initial range length mismatch"
    );
    Ok(total)
}
fn resource_identity(response: &reqwest::Response) -> ResourceIdentity {
    let value = |key| {
        response
            .headers()
            .get(key)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
    };
    (
        response.url().to_string(),
        value(ETAG).filter(|etag| !etag.starts_with("W/")),
        value(LAST_MODIFIED),
    )
}

fn validate_content_range(
    value: Option<&reqwest::header::HeaderValue>,
    expected_start: u64,
    expected_end: u64,
    expected_total: u64,
) -> Result<()> {
    let raw = value
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| anyhow!("missing Content-Range"))?;
    let rest = raw
        .strip_prefix("bytes ")
        .ok_or_else(|| anyhow!("invalid Content-Range unit"))?;
    let (range, total) = rest
        .split_once('/')
        .ok_or_else(|| anyhow!("invalid Content-Range format"))?;
    let (start, end) = range
        .split_once('-')
        .ok_or_else(|| anyhow!("invalid Content-Range range"))?;
    let start = start.parse::<u64>()?;
    let end = end.parse::<u64>()?;
    let total = total.parse::<u64>()?;
    if start != expected_start || end != expected_end || total != expected_total {
        bail!(
            "unexpected Content-Range expected={expected_start}-{expected_end}/{expected_total} got={raw}"
        );
    }
    Ok(())
}

fn suggested_worker_count(total: u64) -> usize {
    let workers = match total {
        0..=33_554_432 => 2,
        33_554_433..=134_217_728 => 4,
        134_217_729..=536_870_912 => 8,
        536_870_913..=2_147_483_648 => 12,
        _ => 16,
    };
    workers.min(MAX_HTTP_WORKERS)
}

/// Response headers that help explain a refused request. Values of
/// credentials-bearing headers (Set-Cookie, authentication challenges that may
/// carry tokens) are never logged; Set-Cookie only contributes cookie names.
const DIAGNOSTIC_RESPONSE_HEADERS: &[&str] = &[
    "server",
    "content-type",
    "content-length",
    "content-encoding",
    "location",
    "retry-after",
    "via",
    "x-cache",
    "x-served-by",
    "x-request-id",
    "cf-ray",
    "cf-mitigated",
    "akamai-grn",
    "x-akamai-error",
    "x-datadome",
    "x-sucuri-id",
    "x-amzn-waf-action",
    "x-amz-cf-id",
    "x-iinfo",
    "x-px",
];

/// Best-effort guess at who refused the request, from response evidence only.
fn classify_http_failure(status: StatusCode, names: &[String], body: &str) -> &'static str {
    let has = |needle: &str| names.iter().any(|name| name.contains(needle));
    let body = body.to_ascii_lowercase();
    if has("cf-ray") || has("cf-mitigated") || body.contains("just a moment") {
        "cdn_bot_challenge_cloudflare"
    } else if has("akamai") || body.contains("akamai") || body.contains("reference #") {
        "cdn_bot_protection_akamai"
    } else if has("datadome") || body.contains("datadome") {
        "bot_protection_datadome"
    } else if has("x-amzn-waf") || body.contains("request blocked") {
        "waf_blocked_request"
    } else if has("x-iinfo") || has("incap") || body.contains("incapsula") {
        "bot_protection_imperva"
    } else if status == StatusCode::UNAUTHORIZED {
        "authentication_required"
    } else if status == StatusCode::TOO_MANY_REQUESTS {
        "rate_limited"
    } else if body.contains("captcha") || body.contains("are you a robot") {
        "captcha_or_bot_check"
    } else if status == StatusCode::FORBIDDEN {
        "forbidden_unknown_cause"
    } else {
        "http_error"
    }
}

fn printable_snippet(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes)
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

impl Engine {
    /// Records why the server refused the request: status, a safe subset of the
    /// response headers, the cookie names it tried to set and the start of the
    /// body (error pages and bot challenges are small and explain themselves).
    async fn log_http_failure(&self, mut response: reqwest::Response) {
        let status = response.status();
        let mut parts = Vec::new();
        let mut names = Vec::new();
        for (name, value) in response.headers() {
            let lower = name.as_str().to_ascii_lowercase();
            names.push(lower.clone());
            if DIAGNOSTIC_RESPONSE_HEADERS.contains(&lower.as_str()) {
                let raw = value.to_str().unwrap_or("<binary>");
                let shown: String = raw.chars().take(160).collect();
                parts.push(format!("{lower}={shown}"));
            }
        }
        let cookie_names: Vec<String> = response
            .headers()
            .get_all(reqwest::header::SET_COOKIE)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .filter_map(|value| value.split('=').next())
            .map(|name| name.trim().to_owned())
            .collect();
        let mut body = Vec::new();
        let read = async {
            while body.len() < 600 {
                match response.chunk().await {
                    Ok(Some(chunk)) => body.extend_from_slice(&chunk),
                    _ => break,
                }
            }
        };
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), read).await;
        body.truncate(600);
        let snippet = printable_snippet(&body);
        let hint = classify_http_failure(status, &names, &snippet);
        self.log.warn(
            "http.error_details",
            &format!(
                "status={status} hint={hint} headers=[{}] set_cookie_names=[{}] header_names=[{}] body_start={snippet:?}",
                parts.join("; "),
                cookie_names.join(","),
                names.join(","),
            ),
        );
    }
}

fn redact_url(url: &Url) -> String {
    let mut copy = url.clone();
    let _ = copy.set_username("");
    let _ = copy.set_password(None);
    copy.set_query(None);
    copy.set_fragment(None);
    copy.to_string()
}

pub fn safe_output_name(value: &str) -> bool {
    crate::file_names::portable_component(value)
}

#[cfg(test)]
mod tests {
    #[test]
    fn explicit_thread_setting_precedes_size_defaults() {
        use super::*;
        let mut engine = Engine::new(Arc::new(LogSink::new(None).unwrap())).unwrap();
        assert_eq!(engine.connection_count(64 << 20), 4);
        engine.request_options.max_connections = Some(8);
        assert_eq!(engine.connection_count(64 << 20), 8);
        engine.request_options.max_connections = Some(1);
        assert_eq!(engine.connection_count(64 << 20), 1);
        engine.request_options.max_connections = Some(128);
        assert_eq!(engine.connection_count(64 << 20), 16);
        engine.request_options.min_split_size = Some(32 << 20);
        assert_eq!(engine.connection_count(64 << 20), 2);
    }
    #[test]
    fn origin_keys_isolate_ports_credentials_and_headers() {
        use super::*;
        let mut engine = Engine::new(Arc::new(LogSink::new(None).unwrap())).unwrap();
        let a = Url::parse("https://one.test:443/a?secret=one").unwrap();
        let first = engine.origin_budget_key(&a);
        assert_eq!(
            first,
            engine.origin_budget_key(&Url::parse("https://one.test/b?secret=two").unwrap())
        );
        for url in [
            "http://one.test/a",
            "https://one.test:444/a",
            "https://two.test/a",
            "https://user:pass@one.test/a",
        ] {
            assert_ne!(first, engine.origin_budget_key(&Url::parse(url).unwrap()));
        }
        engine
            .request_options
            .headers
            .push(("Cookie".into(), "private".into()));
        assert_ne!(first, engine.origin_budget_key(&a));
        assert!(!engine.origin_budget_key(&a).contains("private"));
    }

    use super::{
        MAX_HTTP_RANGE_SIZE, claim_range, safe_output_name, suggested_worker_count, url_identity,
        validate_content_range,
    };
    use reqwest::header::HeaderValue;
    use std::sync::{Arc, atomic::AtomicU64};
    use url::Url;

    #[test]
    fn http_resume_identity_never_stores_url_secrets_in_cleartext() {
        let origin =
            Url::parse("https://user:pass@example.test/file?token=secret#fragment").unwrap();
        let fingerprint = url_identity(&origin);
        assert_eq!(fingerprint.len(), 64);
        assert!(!fingerprint.contains("secret"));
        assert!(!fingerprint.contains("user"));
        assert!(!fingerprint.contains("example.test"));
        assert_eq!(fingerprint, url_identity(&origin));
    }

    #[test]
    fn concurrent_range_claims_cover_file_once_and_shrink_at_tail() {
        let total = 4 * 1024 * 1024 * 1024 + 321;
        let workers = 16;
        let next = Arc::new(AtomicU64::new(0));
        let tasks: Vec<_> = (0..workers)
            .map(|_| {
                let next = next.clone();
                std::thread::spawn(move || {
                    let mut ranges = Vec::new();
                    while let Some(range) = claim_range(&next, total, workers, &[]) {
                        ranges.push(range);
                    }
                    ranges
                })
            })
            .collect();
        let mut ranges: Vec<_> = tasks
            .into_iter()
            .flat_map(|task| task.join().unwrap())
            .collect();
        ranges.sort_unstable();
        let mut position = 0;
        let mut large = false;
        for (start, end) in ranges {
            assert_eq!(start, position);
            assert!(end >= start && end < total);
            let len = end - start + 1;
            assert!(len <= MAX_HTTP_RANGE_SIZE);
            large |= len == MAX_HTTP_RANGE_SIZE;
            position = end + 1;
        }
        assert_eq!(position, total);
        assert!(large);
    }

    #[test]
    fn rejects_traversal_names() {
        assert!(safe_output_name("file.iso"));
        assert!(safe_output_name("$ O'Brien's Movie.mkv"));
        for name in [
            "movie ",
            "movie.",
            "movie\u{a0}",
            "CON.mp4",
            "CON .mp4",
            "LPT¹.txt",
            "clip.mkv:stream",
            "bad\0name",
        ] {
            assert!(!safe_output_name(name), "{name:?}");
        }
        assert!(!safe_output_name("../file.iso"));
        assert!(!safe_output_name("dir/file.iso"));
        assert!(!safe_output_name("dir\\file.iso"));
    }

    #[test]
    fn scales_workers_with_file_size() {
        assert_eq!(suggested_worker_count(8 * 1024 * 1024), 2);
        assert_eq!(suggested_worker_count(64 * 1024 * 1024), 4);
        assert_eq!(suggested_worker_count(256 * 1024 * 1024), 8);
        assert_eq!(suggested_worker_count(1024 * 1024 * 1024), 12);
        assert_eq!(suggested_worker_count(4 * 1024 * 1024 * 1024), 16);
    }

    #[test]
    fn validates_content_range_exactly() {
        let value = HeaderValue::from_static("bytes 0-1023/4096");
        assert!(validate_content_range(Some(&value), 0, 1023, 4096).is_ok());
        assert!(validate_content_range(Some(&value), 0, 1022, 4096).is_err());
    }
}

#[cfg(feature = "http3")]
fn environment_proxy() -> bool {
    ["HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"]
        .iter()
        .any(|key| std::env::var_os(key).is_some_and(|v| !v.is_empty()))
}

#[cfg(test)]
mod capacity_limiter_regression {
    use super::*;
    #[test]
    fn unlimited_rpc_buckets_allow_learning_and_active_limits_do_not() {
        let task = Arc::new(RateLimiter::new(0));
        let global = Arc::new(RateLimiter::new(0));
        let engine = Engine::new(Arc::new(LogSink::new(None).unwrap()))
            .unwrap()
            .with_limiters(vec![task.clone(), global]);
        let key = "a".repeat(64);
        engine.record_capacity(key.clone(), 8, 128 << 20, 5000, false);
        assert_eq!(engine.profiles.workers(&key, 16), 8);
        task.set_rate(10 << 20);
        engine.record_capacity(key.clone(), 4, 128 << 20, 4000, false);
        assert_eq!(engine.profiles.workers(&key, 16), 8);
    }
}

#[cfg(test)]
mod lease_tests {
    use super::*;
    #[test]
    fn consecutive_leases_are_exclusive() {
        let root = tempfile::tempdir().unwrap();
        let target = root.path().join("test");
        for _ in 0..20 {
            let lease = DestinationLock::acquire(&target).unwrap();
            assert!(DestinationLock::acquire(&target).is_err());
            drop(lease);
        }
        assert!(!root.path().join("test.nibiru-http.lock").exists());
    }
}
