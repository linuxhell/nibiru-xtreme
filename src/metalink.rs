//! Bounded Metalink v4/v3 descriptions. No DTDs, external entities or filesystem paths.
use anyhow::{Context, Result, bail, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use roxmltree::{Document, Node, ParsingOptions};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use url::Url;

pub const MAX_DOCUMENT: usize = 4 * 1024 * 1024;
pub const MAX_FILES: usize = 128;
pub const MAX_MIRRORS: usize = 32;
const V4: &str = "urn:ietf:params:xml:ns:metalink";
const V3: &str = "http://www.metalinker.org/";
const INLINE: &str = "metalink:";

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Algorithm {
    Sha512,
    Sha256,
    Sha1,
    Md5,
}
impl Algorithm {
    fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "sha-512" | "sha512" => Some(Self::Sha512),
            "sha-256" | "sha256" => Some(Self::Sha256),
            "sha-1" | "sha1" => Some(Self::Sha1),
            "md5" => Some(Self::Md5),
            _ => None,
        }
    }
    pub(crate) fn bytes(self) -> usize {
        match self {
            Self::Sha512 => 64,
            Self::Sha256 => 32,
            Self::Sha1 => 20,
            Self::Md5 => 16,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Checksum {
    pub algorithm: Algorithm,
    pub hex: String,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pieces {
    pub length: u64,
    pub hashes: Vec<Checksum>,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Mirror {
    pub url: String,
    pub priority: u32,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct File {
    pub name: String,
    pub size: Option<u64>,
    pub checksums: Vec<Checksum>,
    pub pieces: Option<Pieces>,
    pub mirrors: Vec<Mirror>,
}

fn checked_hash(algorithm: Algorithm, text: &str) -> Result<Checksum> {
    let hex = text.trim().to_ascii_lowercase();
    ensure!(
        hex.len() == algorithm.bytes() * 2 && hex.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid Metalink checksum"
    );
    Ok(Checksum { algorithm, hex })
}
fn checked_url(raw: &str, base: Option<&Url>) -> Result<Url> {
    ensure!(
        raw.len() <= 8192 && !raw.chars().any(char::is_control),
        "invalid Metalink mirror URL"
    );
    let url = match base {
        Some(base) => base.join(raw),
        None => Url::parse(raw),
    }
    .context("invalid Metalink mirror URL")?;
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.host_str().is_some()
            && url.fragment().is_none(),
        "Metalink mirrors must be HTTP or HTTPS URLs without fragments"
    );
    // Authentication belongs to the request context, never an untrusted XML mirror list.
    ensure!(
        url.username().is_empty() && url.password().is_none(),
        "Metalink mirror credentials are not accepted"
    );
    Ok(url)
}
fn text(node: Node<'_, '_>) -> Result<String> {
    ensure!(
        !node.children().any(|n| n.is_element()),
        "unexpected nested Metalink value"
    );
    Ok(node
        .children()
        .filter(|n| n.is_text())
        .filter_map(|n| n.text())
        .collect::<String>()
        .trim()
        .to_owned())
}
fn child<'a, 'i>(node: Node<'a, 'i>, name: &str, ns: &str) -> impl Iterator<Item = Node<'a, 'i>> {
    node.children().filter(move |n| {
        n.is_element() && n.tag_name().name() == name && n.tag_name().namespace() == Some(ns)
    })
}

impl File {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.name.len() <= 240 && crate::file_names::portable_component(&self.name),
            "Metalink filename must be a safe single filename"
        );
        ensure!(
            !self.mirrors.is_empty() && self.mirrors.len() <= MAX_MIRRORS,
            "invalid Metalink mirror count"
        );
        ensure!(
            !self.checksums.is_empty() && self.checksums.len() <= 4,
            "Metalink requires a supported full-file checksum"
        );
        let mut algorithms = HashSet::new();
        for hash in &self.checksums {
            checked_hash(hash.algorithm, &hash.hex)?;
            ensure!(
                algorithms.insert(hash.algorithm.bytes()),
                "duplicate Metalink checksum algorithm"
            );
        }
        let mut urls = HashSet::new();
        for mirror in &self.mirrors {
            ensure!(
                (1..=999_999).contains(&mirror.priority),
                "invalid Metalink mirror priority"
            );
            let url = checked_url(&mirror.url, None)?;
            ensure!(urls.insert(url.to_string()), "duplicate Metalink mirror");
        }
        if let Some(pieces) = &self.pieces {
            ensure!(
                pieces.length > 0
                    && pieces.length <= 64 * 1024 * 1024
                    && !pieces.hashes.is_empty()
                    && pieces.hashes.len() <= 65536,
                "invalid Metalink piece layout"
            );
            let algorithm = pieces.hashes[0].algorithm;
            for hash in &pieces.hashes {
                ensure!(
                    hash.algorithm == algorithm,
                    "mixed Metalink piece algorithms"
                );
                checked_hash(algorithm, &hash.hex)?;
            }
            if let Some(size) = self.size {
                ensure!(
                    size.div_ceil(pieces.length) == pieces.hashes.len() as u64,
                    "Metalink piece count does not match size"
                );
            }
        }
        Ok(())
    }
    /// A bounded queue representation; it is data, not a new network protocol.
    pub fn uri(&self) -> Result<String> {
        self.validate()?;
        let json = serde_json::to_vec(self)?;
        ensure!(
            json.len() <= MAX_DOCUMENT,
            "Metalink task exceeds size limit"
        );
        Ok(format!("{INLINE}{}", STANDARD.encode(json)))
    }
    pub fn from_uri(uri: &str) -> Result<Option<Self>> {
        let Some(encoded) = uri.strip_prefix(INLINE) else {
            return Ok(None);
        };
        ensure!(
            encoded.len() <= MAX_DOCUMENT.div_ceil(3) * 4,
            "Metalink task exceeds size limit"
        );
        let bytes = STANDARD
            .decode(encoded)
            .context("invalid Metalink task encoding")?;
        let file: Self = serde_json::from_slice(&bytes).context("invalid Metalink task")?;
        file.validate()?;
        Ok(Some(file))
    }
    pub fn contains_private_url_state(&self) -> bool {
        self.mirrors.iter().any(|m| {
            Url::parse(&m.url).map_or(true, |u| {
                u.query().is_some() || u.password().is_some() || !u.username().is_empty()
            })
        })
    }
}

/// Parse all files before returning any, so a malformed manifest cannot partly enqueue work.
pub fn parse(bytes: &[u8], base: Option<&Url>) -> Result<Vec<File>> {
    ensure!(
        !bytes.is_empty() && bytes.len() <= MAX_DOCUMENT,
        "Metalink document exceeds size limit"
    );
    let xml = std::str::from_utf8(bytes).context("Metalink must be UTF-8 XML")?;
    let doc = Document::parse_with_options(
        xml,
        ParsingOptions {
            allow_dtd: false,
            nodes_limit: 100_000,
            entity_resolver: None,
        },
    )
    .context("invalid Metalink XML")?;
    let root = doc.root_element();
    let ns = root.tag_name().namespace().unwrap_or("");
    ensure!(
        root.tag_name().name() == "metalink" && matches!(ns, V4 | V3),
        "unsupported Metalink root or namespace"
    );
    let parent = if ns == V3 {
        let mut nodes = child(root, "files", ns);
        let files = nodes.next().context("Metalink v3 files missing")?;
        ensure!(nodes.next().is_none(), "duplicate Metalink files container");
        files
    } else {
        root
    };
    let mut files = Vec::new();
    let mut names = HashSet::new();
    for node in child(parent, "file", ns) {
        ensure!(files.len() < MAX_FILES, "too many Metalink files");
        let name = node
            .attribute("name")
            .context("Metalink filename missing")?
            .to_owned();
        // Portable case-insensitive uniqueness also prevents Windows aliases.
        ensure!(
            names.insert(name.to_lowercase()),
            "duplicate Metalink filename"
        );
        let mut sizes = child(node, "size", ns);
        let size = sizes
            .next()
            .map(|n| {
                text(n)?
                    .parse::<u64>()
                    .context("invalid Metalink file size")
            })
            .transpose()?;
        ensure!(sizes.next().is_none(), "duplicate Metalink size");
        let verification = if ns == V3 {
            child(node, "verification", ns).next().unwrap_or(node)
        } else {
            node
        };
        let mut checksums = Vec::new();
        for hash in child(verification, "hash", ns) {
            if let Some(algorithm) = hash.attribute("type").and_then(Algorithm::parse) {
                checksums.push(checked_hash(algorithm, &text(hash)?)?);
            }
        }
        let mut piece_nodes = child(verification, "pieces", ns);
        let pieces = piece_nodes
            .next()
            .map(|piece| -> Result<Pieces> {
                let algorithm = piece
                    .attribute("type")
                    .and_then(Algorithm::parse)
                    .context("unsupported Metalink piece hash")?;
                let length = piece
                    .attribute("length")
                    .context("Metalink piece length missing")?
                    .parse::<u64>()
                    .context("invalid Metalink piece length")?;
                let mut hashes = Vec::new();
                for hash in child(piece, "hash", ns) {
                    ensure!(hashes.len() < 65536, "too many Metalink piece hashes");
                    if let Some(index) = hash.attribute("piece") {
                        ensure!(
                            index.parse::<usize>()? == hashes.len(),
                            "unordered Metalink v3 pieces"
                        );
                    }
                    hashes.push(checked_hash(algorithm, &text(hash)?)?);
                }
                Ok(Pieces { length, hashes })
            })
            .transpose()?;
        ensure!(piece_nodes.next().is_none(), "duplicate Metalink pieces");
        let resources = if ns == V3 {
            child(node, "resources", ns).next().unwrap_or(node)
        } else {
            node
        };
        let mut mirrors = Vec::new();
        let mut seen = HashSet::new();
        for mirror in child(resources, "url", ns) {
            let raw = text(mirror)?;
            let url = match checked_url(&raw, base) {
                Ok(url) => url,
                // Unsupported transport alternatives can coexist with usable HTTP mirrors.
                Err(_)
                    if Url::parse(&raw).is_ok_and(|u| !matches!(u.scheme(), "http" | "https")) =>
                {
                    continue;
                }
                Err(error) => return Err(error),
            };
            let priority = if ns == V3 {
                mirror
                    .attribute("preference")
                    .map(|p| -> Result<u32> {
                        let p = p.parse::<u32>()?;
                        ensure!(p <= 100, "invalid Metalink v3 preference");
                        Ok(101 - p)
                    })
                    .transpose()?
                    .unwrap_or(101)
            } else {
                mirror
                    .attribute("priority")
                    .map(str::parse::<u32>)
                    .transpose()?
                    .unwrap_or(999_999)
            };
            if seen.insert(url.to_string()) {
                ensure!(mirrors.len() < MAX_MIRRORS, "too many Metalink mirrors");
                mirrors.push(Mirror {
                    url: url.to_string(),
                    priority,
                });
            }
        }
        mirrors.sort_by_key(|m| m.priority);
        let file = File {
            name,
            size,
            checksums,
            pieces,
            mirrors,
        };
        file.validate()?;
        files.push(file);
    }
    if files.is_empty() {
        bail!("Metalink contains no downloadable files")
    }
    Ok(files)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn xml(name: &str, extra: &str) -> String {
        format!(
            r#"<m:metalink xmlns:m="{V4}"><m:file name="{name}"><m:size>3</m:size><m:hash type="sha-256">ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad</m:hash>{extra}<m:url priority="2">https://example.test/b</m:url><m:url priority="1">https://example.test/a</m:url></m:file></m:metalink>"#
        )
    }
    #[test]
    fn namespaces_priorities_and_queue_data_round_trip() {
        let files = parse(xml("payload.bin", "").as_bytes(), None).unwrap();
        assert_eq!(files[0].mirrors[0].url, "https://example.test/a");
        assert_eq!(
            File::from_uri(&files[0].uri().unwrap()).unwrap().unwrap(),
            files[0]
        );
        let relative = xml("payload.bin", "").replace("https://example.test/a", "../a");
        assert!(parse(relative.as_bytes(), None).is_err());
        assert_eq!(
            parse(
                relative.as_bytes(),
                Some(&Url::parse("https://example.test/manifests/list.meta4").unwrap())
            )
            .unwrap()[0]
                .mirrors[0]
                .url,
            "https://example.test/a"
        );
    }
    #[test]
    fn untrusted_xml_cannot_escape_paths_expand_entities_or_forge_hashes() {
        for name in ["../x", "a/b", "CON.txt", "x.", "a\\b"] {
            assert!(parse(xml(name, "").as_bytes(), None).is_err());
        }
        let dtd = format!(r#"<!DOCTYPE x [<!ENTITY e "x">]>{}"#, xml("a", ""));
        assert!(parse(dtd.as_bytes(), None).is_err());
        assert!(parse(xml("a", "").replace("sha-256", "unknown").as_bytes(), None).is_err());
        assert!(parse(xml("a", "").replace("ba7816", "zz7816").as_bytes(), None).is_err());
        assert!(
            parse(
                xml("a", "")
                    .replace(V4, "https://attacker.invalid/")
                    .as_bytes(),
                None
            )
            .is_err()
        );
        assert!(
            parse(
                xml("a", "")
                    .replace(
                        "https://example.test/a",
                        "https://user:secret@example.test/a"
                    )
                    .as_bytes(),
                None
            )
            .is_err()
        );
        assert!(
            parse(
                xml("a", "")
                    .replace("priority=\"1\"", "priority=\"0\"")
                    .as_bytes(),
                None
            )
            .is_err()
        );
    }
}
