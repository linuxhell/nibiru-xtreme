use super::*;
use crate::metalink::{self, Algorithm};
use std::io::Read;

enum Hasher {
    Sha512(sha2::Sha512),
    Sha256(Sha256),
    Sha1(sha1::Sha1),
    Md5(md5::Context),
}
impl Hasher {
    fn new(algorithm: Algorithm) -> Self {
        match algorithm {
            Algorithm::Sha512 => Self::Sha512(sha2::Sha512::new()),
            Algorithm::Sha256 => Self::Sha256(Sha256::new()),
            Algorithm::Sha1 => Self::Sha1(sha1::Sha1::new()),
            Algorithm::Md5 => Self::Md5(md5::Context::new()),
        }
    }
    fn update(&mut self, data: &[u8]) {
        match self {
            Self::Sha512(h) => h.update(data),
            Self::Sha256(h) => h.update(data),
            Self::Sha1(h) => h.update(data),
            Self::Md5(h) => h.consume(data),
        }
    }
    fn finish(self) -> String {
        let bytes = match self {
            Self::Sha512(h) => h.finalize().to_vec(),
            Self::Sha256(h) => h.finalize().to_vec(),
            Self::Sha1(h) => h.finalize().to_vec(),
            Self::Md5(h) => h.finalize().0.to_vec(),
        };
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }
}

fn verify(path: &Path, file: &metalink::File, cancel: &AtomicBool) -> Result<()> {
    let metadata = std::fs::symlink_metadata(path)?;
    anyhow::ensure!(
        metadata.is_file() && !metadata.file_type().is_symlink(),
        "Metalink payload is not a regular file"
    );
    anyhow::ensure!(
        file.size.is_none_or(|n| n == metadata.len()),
        "Metalink payload size mismatch"
    );
    let mut input = std::fs::File::open(path)?;
    let mut hashes: Vec<_> = file
        .checksums
        .iter()
        .map(|h| Hasher::new(h.algorithm))
        .collect();
    let mut piece = file
        .pieces
        .as_ref()
        .map(|p| Hasher::new(p.hashes[0].algorithm));
    let mut piece_bytes = 0;
    let mut piece_index = 0;
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        anyhow::ensure!(
            !cancel.load(Ordering::Acquire),
            "Metalink verification cancelled"
        );
        let n = input.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        for hash in &mut hashes {
            hash.update(&buffer[..n]);
        }
        if let Some(pieces) = &file.pieces {
            let mut rest = &buffer[..n];
            while !rest.is_empty() {
                let take = rest.len().min((pieces.length - piece_bytes) as usize);
                piece.as_mut().unwrap().update(&rest[..take]);
                piece_bytes += take as u64;
                rest = &rest[take..];
                if piece_bytes == pieces.length {
                    let expected = pieces
                        .hashes
                        .get(piece_index)
                        .context("Metalink has too few piece hashes")?;
                    let digest = piece
                        .replace(Hasher::new(expected.algorithm))
                        .unwrap()
                        .finish();
                    anyhow::ensure!(
                        digest.eq_ignore_ascii_case(&expected.hex),
                        "Metalink piece checksum mismatch"
                    );
                    piece_bytes = 0;
                    piece_index += 1;
                }
            }
        }
    }
    if let Some(pieces) = &file.pieces {
        if piece_bytes > 0 {
            let expected = pieces
                .hashes
                .get(piece_index)
                .context("Metalink has too few piece hashes")?;
            anyhow::ensure!(
                piece.unwrap().finish().eq_ignore_ascii_case(&expected.hex),
                "Metalink final piece checksum mismatch"
            );
            piece_index += 1;
        }
        anyhow::ensure!(
            piece_index == pieces.hashes.len(),
            "Metalink piece count mismatch"
        );
    }
    for (actual, expected) in hashes.into_iter().zip(&file.checksums) {
        anyhow::ensure!(
            actual.finish().eq_ignore_ascii_case(&expected.hex),
            "Metalink full-file checksum mismatch"
        );
    }
    Ok(())
}

/// A private staging directory, derived from the destination rather than mirror URLs.
pub fn staging_directory(destination: &Path) -> PathBuf {
    let name = destination
        .file_name()
        .unwrap_or_default()
        .to_string_lossy();
    #[cfg(windows)]
    let name = name.to_lowercase();
    let hash = Sha256::digest(name.as_bytes());
    let key: String = hash[..16].iter().map(|b| format!("{b:02x}")).collect();
    destination
        .parent()
        .unwrap_or(Path::new("."))
        .join(format!(".nibiru-metalink-{key}"))
}

fn owned_name(name: &str) -> bool {
    let Some(rest) = name.strip_prefix("mirror-") else {
        return false;
    };
    rest.len() >= 64
        && rest.as_bytes()[..64].iter().all(u8::is_ascii_hexdigit)
        && matches!(
            &rest[64..],
            "" | ".nibiru-http.json"
                | ".nibiru-http.tmp"
                | ".nibiru-http.part"
                | ".nibiru-http.part.json"
                | ".nibiru-http.part.tmp"
                | ".nibiru-http.lock"
        )
}

/// Remove only engine-owned files inside a positively identified private staging directory.
pub fn cleanup_staging(destination: &Path) -> Result<()> {
    let _lease = DestinationLock::acquire(destination)?;
    cleanup_staging_unlocked(destination)
}

fn cleanup_staging_unlocked(destination: &Path) -> Result<()> {
    let dir = staging_directory(destination);
    let metadata = match std::fs::symlink_metadata(&dir) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    anyhow::ensure!(
        metadata.is_dir() && !metadata.file_type().is_symlink(),
        "invalid Metalink staging directory"
    );
    let marker = dir.join("owner.json");
    let meta = std::fs::symlink_metadata(&marker)?;
    anyhow::ensure!(
        meta.is_file() && !meta.file_type().is_symlink() && meta.len() <= 4096,
        "invalid Metalink staging ownership"
    );
    let owner: serde_json::Value = serde_json::from_slice(&std::fs::read(&marker)?)?;
    anyhow::ensure!(
        owner.get("engine").and_then(|v| v.as_str()) == Some("nibiru-metalink-v1"),
        "foreign Metalink staging directory"
    );
    let mut unknown = false;
    for (index, entry) in std::fs::read_dir(&dir)?.enumerate() {
        anyhow::ensure!(index < 4096, "Metalink staging has too many files");
        let entry = entry?;
        let name = entry.file_name();
        if name == "owner.json" {
            continue;
        }
        if name.to_str().is_some_and(owned_name) && entry.file_type()?.is_file() {
            std::fs::remove_file(entry.path())?;
        } else {
            unknown = true;
        }
    }
    if !unknown {
        std::fs::remove_file(marker)?;
        std::fs::remove_dir(dir)?;
    }
    Ok(())
}

impl Engine {
    /// Fetch a manifest with the configured proxy/TLS/HTTP context, with a hard XML size cap.
    pub async fn metalink_from_url(
        &self,
        raw: &str,
        cancel: Arc<AtomicBool>,
    ) -> Result<Vec<metalink::File>> {
        let url = Url::parse(raw).context("invalid Metalink URL")?;
        anyhow::ensure!(
            matches!(url.scheme(), "http" | "https")
                && url.username().is_empty()
                && url.password().is_none(),
            "Metalink metadata requires HTTP(S) without embedded credentials"
        );
        let response = tokio::select! {
            r = self.get(url).send() => r.map_err(reqwest::Error::without_url)?.error_for_status().map_err(reqwest::Error::without_url)?,
            _ = crate::ed2k::peer::cancelled(&cancel) => bail!("Metalink metadata cancelled"),
        };
        anyhow::ensure!(
            response
                .content_length()
                .is_none_or(|n| n <= metalink::MAX_DOCUMENT as u64),
            "Metalink metadata exceeds size limit"
        );
        let base = response.url().clone();
        let mut bytes = Vec::new();
        let mut stream = response.bytes_stream();
        loop {
            let chunk = tokio::select! { v = stream.next() => v, _ = crate::ed2k::peer::cancelled(&cancel) => bail!("Metalink metadata cancelled") };
            let Some(chunk) = chunk else { break };
            let chunk = chunk.map_err(reqwest::Error::without_url)?;
            anyhow::ensure!(
                bytes.len().saturating_add(chunk.len()) <= metalink::MAX_DOCUMENT,
                "Metalink metadata exceeds size limit"
            );
            bytes.extend_from_slice(&chunk);
        }
        metalink::parse(&bytes, Some(&base))
    }

    /// Download one validated entry. Mirrors use independent resume identities; only a checked
    /// payload is atomically published, without replacing an existing destination.
    pub async fn download_metalink_file<F>(
        &self,
        file: &metalink::File,
        destination: PathBuf,
        cancel: Arc<AtomicBool>,
        mut progress: F,
    ) -> Result<()>
    where
        F: FnMut(Progress) + Send,
    {
        file.validate()?;
        if let Some(parent) = destination.parent().filter(|p| !p.as_os_str().is_empty()) {
            fs::create_dir_all(parent).await?;
        }
        let _lease = DestinationLock::acquire(&destination)?;
        if std::fs::symlink_metadata(&destination).is_ok() {
            let path = destination.clone();
            let file = file.clone();
            let check_cancel = cancel.clone();
            tokio::task::spawn_blocking(move || verify(&path, &file, &check_cancel)).await??;
            return Ok(());
        }
        let dir = staging_directory(&destination);
        match fs::create_dir(&dir).await {
            Ok(()) => {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).await?;
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e.into()),
        }
        let meta = fs::symlink_metadata(&dir).await?;
        anyhow::ensure!(
            meta.is_dir() && !meta.file_type().is_symlink(),
            "invalid Metalink staging directory"
        );
        let owner_path = dir.join("owner.json");
        let identity = serde_json::json!({"engine":"nibiru-metalink-v1", "size":file.size, "checksums":file.checksums});
        match OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&owner_path)
            .await
        {
            Ok(mut owner) => {
                owner.write_all(&serde_json::to_vec(&identity)?).await?;
                owner.sync_all().await?;
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                let meta = fs::symlink_metadata(&owner_path).await?;
                anyhow::ensure!(
                    meta.is_file() && !meta.file_type().is_symlink() && meta.len() <= 4096,
                    "invalid Metalink staging ownership"
                );
                let old: serde_json::Value = serde_json::from_slice(&fs::read(&owner_path).await?)?;
                anyhow::ensure!(
                    old == identity,
                    "Metalink staging belongs to different content; existing data preserved"
                );
            }
            Err(e) => return Err(e.into()),
        }
        let mut mirrors = file.mirrors.clone();
        mirrors.sort_by_key(|m| m.priority);
        for mirror in mirrors {
            anyhow::ensure!(
                !cancel.load(Ordering::Acquire),
                "Metalink download cancelled"
            );
            let url = Url::parse(&mirror.url)?;
            let key = url_identity(&url);
            let payload = dir.join(format!("mirror-{key}"));
            for suffix in [
                "",
                ".nibiru-http.json",
                ".nibiru-http.part",
                ".nibiru-http.part.json",
            ] {
                let path = dir.join(format!("mirror-{key}{suffix}"));
                if let Ok(meta) = fs::symlink_metadata(path).await {
                    anyhow::ensure!(
                        meta.is_file() && !meta.file_type().is_symlink(),
                        "invalid Metalink staging file"
                    );
                }
            }
            let mut attempt = self.clone();
            attempt.expected_size = file.size;
            // A manifest cannot extend the scope of the metadata request's credentials.
            // Mirrors are untrusted even when they are listed first or have priority 1.
            let mut options = attempt.request_options.clone();
            options.headers.retain(|(name, _)| {
                matches!(
                    name.to_ascii_lowercase().as_str(),
                    "accept" | "accept-language" | "accept-encoding" | "user-agent"
                )
            });
            attempt = attempt.with_request_options(options)?;
            self.log.info(
                "metalink.mirror_started",
                &format!("url={} priority={}", redact_url(&url), mirror.priority),
            );
            let downloaded = attempt
                .download_inner(
                    DownloadRequest {
                        url: mirror.url,
                        destination: payload.clone(),
                    },
                    cancel.clone(),
                    &mut progress,
                )
                .await;
            if let Err(error) = downloaded {
                if cancel.load(Ordering::Acquire) {
                    return Err(error);
                }
                self.log.warn(
                    "metalink.mirror_failed",
                    "HTTP mirror failed; trying next priority",
                );
                continue;
            }
            self.log.info(
                "metalink.verifying",
                "checking size, full-file hashes and piece hashes",
            );
            let (path, expected, check_cancel) = (payload.clone(), file.clone(), cancel.clone());
            let checked =
                tokio::task::spawn_blocking(move || verify(&path, &expected, &check_cancel))
                    .await?;
            if let Err(error) = checked {
                if cancel.load(Ordering::Acquire) {
                    return Err(error);
                }
                // This path belongs to the private staging directory and failed authentication.
                let _ = fs::remove_file(&payload).await;
                self.log.warn(
                    "metalink.checksum_failed",
                    "mirror payload failed verification; trying next priority",
                );
                continue;
            }
            anyhow::ensure!(
                !cancel.load(Ordering::Acquire),
                "Metalink download cancelled"
            );
            let path = payload.clone();
            let out = destination.clone();
            tokio::task::spawn_blocking(move || -> Result<()> {
                if let Err(error) = tempfile::TempPath::try_from_path(path)?.persist_noclobber(out)
                {
                    let _ = error.path.keep();
                    return Err(error.error).context(
                        "cannot publish Metalink payload without replacing an existing file",
                    );
                }
                Ok(())
            })
            .await??;
            let out = destination.clone();
            if tokio::task::spawn_blocking(move || cleanup_staging_unlocked(&out))
                .await?
                .is_err()
            {
                self.log.warn(
                    "metalink.cleanup_failed",
                    "completed payload preserved; staging cleanup needs another attempt",
                );
            }
            return Ok(());
        }
        bail!("all Metalink HTTP mirrors failed or supplied invalid content")
    }
}
