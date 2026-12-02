//! AICH SHA-1 trees and authenticated recovery packets, independently implemented from the
//! public eMule/aMule wire format. File-level splits use ED2K parts; leaves use 180 KiB blocks.
use super::file::{BLOCK_SIZE, PART_SIZE};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use sha1::{Digest, Sha1};
use std::collections::{HashMap, HashSet};

pub type Hash = [u8; 20];
/// Network roots are session-only: ten distinct IPs and at least 92% agreement are required.
#[derive(Default)]
pub struct RootVotes(HashMap<std::net::Ipv4Addr, Hash>);
impl RootVotes {
    pub fn note(&mut self, ip: std::net::Ipv4Addr, hash: Hash) {
        if self.0.len() < 256 || self.0.contains_key(&ip) {
            self.0.entry(ip).or_insert(hash);
        }
    }
    pub fn trusted(&self) -> Option<Hash> {
        let mut counts = HashMap::new();
        for root in self.0.values() {
            *counts.entry(*root).or_insert(0_usize) += 1;
        }
        counts
            .into_iter()
            .find(|(_, count)| *count >= 10 && count * 100 >= self.0.len() * 92)
            .map(|(hash, _)| hash)
    }
}
const MAX_PROOF_HASHES: usize = 80;
pub fn digest(bytes: &[u8]) -> Hash {
    Sha1::digest(bytes).into()
}
fn combine(left: Hash, right: Hash) -> Hash {
    let mut h = Sha1::new();
    h.update(left);
    h.update(right);
    h.finalize().into()
}

pub fn decode_root(value: &str) -> Result<Hash> {
    ensure!(
        value.len() == 32,
        "AICH root must contain 32 base32 characters"
    );
    let mut out = [0; 20];
    let mut acc = 0_u32;
    let mut bits = 0;
    let mut at = 0;
    for c in value.bytes().map(|b| b.to_ascii_uppercase()) {
        let n = match c {
            b'A'..=b'Z' => c - b'A',
            b'2'..=b'7' => c - b'2' + 26,
            _ => anyhow::bail!("invalid AICH root encoding"),
        };
        acc = (acc << 5) | u32::from(n);
        bits += 5;
        if bits >= 8 {
            bits -= 8;
            out[at] = (acc >> bits) as u8;
            at += 1;
        }
    }
    Ok(out)
}
pub fn encode_root(hash: &Hash) -> String {
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
    let mut out = String::with_capacity(32);
    let mut acc = 0_u32;
    let mut bits = 0;
    for byte in hash {
        acc = (acc << 8) | u32::from(*byte);
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            out.push(ALPHABET[((acc >> bits) & 31) as usize] as char);
        }
    }
    out
}

#[derive(Clone, Copy, Debug)]
struct Node {
    offset: u64,
    size: u64,
    left: bool,
    base: u64,
    id: u32,
}
impl Node {
    fn root(size: u64) -> Result<Self> {
        ensure!(
            size > 0 && size / PART_SIZE < u16::MAX as u64,
            "AICH file size exceeds ED2K bounds"
        );
        Ok(Self {
            offset: 0,
            size,
            left: true,
            base: if size <= PART_SIZE {
                BLOCK_SIZE
            } else {
                PART_SIZE
            },
            id: 1,
        })
    }
    fn children(self) -> Option<(Self, Self)> {
        if self.size <= self.base {
            return None;
        }
        let units = self.size.div_ceil(self.base);
        let left_size = (units + u64::from(self.left)) / 2 * self.base;
        let make = |offset, size, left, id| Self {
            offset,
            size,
            left,
            id,
            base: if size <= PART_SIZE {
                BLOCK_SIZE
            } else {
                PART_SIZE
            },
        };
        Some((
            make(self.offset, left_size, true, self.id * 2 + 1),
            make(
                self.offset + left_size,
                self.size - left_size,
                false,
                self.id * 2,
            ),
        ))
    }
    fn leaves(self, out: &mut Vec<Self>) {
        if let Some((left, right)) = self.children() {
            left.leaves(out);
            right.leaves(out);
        } else {
            out.push(self);
        }
    }
}
fn layout(size: u64, part: usize) -> Result<(Node, Vec<Node>)> {
    let start = (part as u64)
        .checked_mul(PART_SIZE)
        .context("invalid AICH part")?;
    ensure!(start < size, "AICH part outside file");
    let length = (size - start).min(PART_SIZE);
    let mut node = Node::root(size)?;
    let mut siblings = Vec::new();
    while node.offset != start || node.size != length {
        let (left, right) = node.children().context("invalid AICH tree geometry")?;
        if start < right.offset {
            siblings.push(right);
            node = left;
        } else {
            siblings.push(left);
            node = right;
        }
    }
    Ok((node, siblings))
}
fn from_leaves(node: Node, hashes: &mut impl Iterator<Item = Hash>) -> Result<Hash> {
    if let Some((left, right)) = node.children() {
        Ok(combine(
            from_leaves(left, hashes)?,
            from_leaves(right, hashes)?,
        ))
    } else {
        hashes.next().context("missing AICH block hash")
    }
}

pub fn hash_reader(size: u64, input: &mut impl std::io::Read) -> Result<AichHashSet> {
    Node::root(size)?;
    let mut roots = Vec::new();
    let mut remaining = size;
    let mut buffer = [0; 65536];
    while remaining > 0 {
        let mut part = PartHasher::default();
        let length = remaining.min(PART_SIZE);
        let mut left = length;
        while left > 0 {
            let n = buffer.len().min(left as usize);
            input.read_exact(&mut buffer[..n])?;
            part.update(&buffer[..n]);
            left -= n as u64;
        }
        roots.push(part_hash(size, roots.len(), part.finish())?);
        remaining -= length;
    }
    AichHashSet::new(size, roots)
}

pub struct PartHasher {
    hash: Sha1,
    bytes: u64,
    leaves: Vec<Hash>,
}
impl Default for PartHasher {
    fn default() -> Self {
        Self {
            hash: Sha1::new(),
            bytes: 0,
            leaves: Vec::new(),
        }
    }
}
impl PartHasher {
    pub fn update(&mut self, mut bytes: &[u8]) {
        while !bytes.is_empty() {
            let n = bytes.len().min((BLOCK_SIZE - self.bytes) as usize);
            self.hash.update(&bytes[..n]);
            self.bytes += n as u64;
            bytes = &bytes[n..];
            if self.bytes == BLOCK_SIZE {
                self.leaves
                    .push(std::mem::take(&mut self.hash).finalize().into());
                self.bytes = 0;
            }
        }
    }
    pub fn finish(mut self) -> Vec<Hash> {
        if self.bytes > 0 {
            self.leaves.push(self.hash.finalize().into());
        }
        self.leaves
    }
}
pub fn part_hash(size: u64, index: usize, blocks: Vec<Hash>) -> Result<Hash> {
    let (node, _) = layout(size, index)?;
    ensure!(
        blocks.len() as u64 == node.size.div_ceil(BLOCK_SIZE),
        "AICH block count mismatch"
    );
    from_leaves(node, &mut blocks.into_iter())
}

/// Only part roots are cached (at most ~1.3 MiB for the largest supported ED2K file).
/// A recovery request hashes just its part, instead of keeping every block in memory.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AichHashSet {
    pub size: u64,
    pub part_roots: Vec<Hash>,
}
impl AichHashSet {
    pub fn new(size: u64, part_roots: Vec<Hash>) -> Result<Self> {
        Node::root(size)?;
        ensure!(
            part_roots.len() as u64 == size.div_ceil(PART_SIZE),
            "AICH part count mismatch"
        );
        Ok(Self { size, part_roots })
    }
    fn node_hash(&self, node: Node) -> Result<Hash> {
        if node.size <= PART_SIZE {
            self.part_roots
                .get((node.offset / PART_SIZE) as usize)
                .copied()
                .context("missing AICH part root")
        } else {
            let (a, b) = node.children().context("invalid AICH file tree")?;
            Ok(combine(self.node_hash(a)?, self.node_hash(b)?))
        }
    }
    pub fn root(&self) -> Result<Hash> {
        ensure!(
            self.part_roots.len() as u64 == self.size.div_ceil(PART_SIZE),
            "AICH part count mismatch"
        );
        self.node_hash(Node::root(self.size)?)
    }
    pub fn recovery(&self, part: usize, data: &[u8]) -> Result<Vec<u8>> {
        let (node, siblings) = layout(self.size, part)?;
        ensure!(
            node.size > BLOCK_SIZE && data.len() as u64 == node.size,
            "AICH recovery requires a full multi-block part"
        );
        let mut leaves = Vec::new();
        node.leaves(&mut leaves);
        let hashes: Vec<_> = data.chunks(BLOCK_SIZE as usize).map(digest).collect();
        ensure!(
            part_hash(self.size, part, hashes.clone())? == self.part_roots[part],
            "shared part changed after AICH hashing"
        );
        let mut proof: Vec<(u32, Hash)> = siblings
            .into_iter()
            .map(|n| Ok((n.id, self.node_hash(n)?)))
            .collect::<Result<_>>()?;
        proof.extend(
            leaves
                .into_iter()
                .zip(hashes)
                .map(|(node, hash)| (node.id, hash)),
        );
        ensure!(
            proof.len() <= MAX_PROOF_HASHES,
            "AICH proof exceeds size limit"
        );
        let wide = self.size > u32::MAX as u64;
        let mut out = Vec::new();
        if wide {
            out.extend(0_u16.to_le_bytes());
        }
        out.extend((proof.len() as u16).to_le_bytes());
        for (id, hash) in proof {
            if wide {
                out.extend(id.to_le_bytes());
            } else {
                ensure!(
                    id <= u16::MAX as u32,
                    "AICH proof identifier exceeds short encoding"
                );
                out.extend((id as u16).to_le_bytes());
            }
            out.extend(hash);
        }
        if !wide {
            out.extend(0_u16.to_le_bytes());
        }
        Ok(out)
    }
}

/// Verify an entire proof against the publisher-trusted root before returning block hashes.
pub fn verify_recovery(size: u64, part: usize, trusted: Hash, bytes: &[u8]) -> Result<Vec<Hash>> {
    ensure!(
        bytes.len() <= 4 + MAX_PROOF_HASHES * 24,
        "AICH recovery packet exceeds limit"
    );
    let (node, siblings) = layout(size, part)?;
    ensure!(
        node.size > BLOCK_SIZE,
        "AICH recovery part has no sub-blocks"
    );
    let mut leaves = Vec::new();
    node.leaves(&mut leaves);
    let expected: HashSet<_> = leaves.iter().chain(&siblings).map(|n| n.id).collect();
    ensure!(
        expected.len() <= MAX_PROOF_HASHES,
        "AICH proof exceeds size limit"
    );
    let mut input = super::metadata::Reader::new(bytes);
    let mut hashes = HashMap::new();
    for wide in [false, true] {
        let count = input.u16()? as usize;
        ensure!(
            count <= expected.len() && hashes.len() + count <= expected.len(),
            "invalid AICH proof count"
        );
        for _ in 0..count {
            let id = if wide {
                input.u32()?
            } else {
                input.u16()? as u32
            };
            ensure!(
                expected.contains(&id) && !hashes.contains_key(&id),
                "unrequested or duplicate AICH proof node"
            );
            let hash: Hash = input.take(20)?.try_into()?;
            hashes.insert(id, hash);
        }
    }
    input.done()?;
    ensure!(
        hashes.len() == expected.len(),
        "incomplete AICH recovery proof"
    );
    fn rebuild(node: Node, hashes: &HashMap<u32, Hash>) -> Result<Hash> {
        if let Some(hash) = hashes.get(&node.id) {
            return Ok(*hash);
        }
        let (a, b) = node.children().context("missing AICH proof branch")?;
        Ok(combine(rebuild(a, hashes)?, rebuild(b, hashes)?))
    }
    ensure!(
        rebuild(Node::root(size)?, &hashes)? == trusted,
        "AICH proof does not match trusted root"
    );
    leaves
        .iter()
        .map(|n| hashes.get(&n.id).copied().context("missing AICH leaf"))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn base32_roots_are_strict_and_round_trip() {
        let hash = digest(b"abc");
        assert_eq!(encode_root(&hash), "VGMT4NSHA2AWVOR6EVYXQUGCNSONBWE5");
        assert_eq!(decode_root(&encode_root(&hash)).unwrap(), hash);
        assert!(decode_root("00000000000000000000000000000000").is_err());
    }
    #[test]
    fn network_roots_require_unique_ips_and_a_real_quorum() {
        let mut votes = RootVotes::default();
        for _ in 0..20 {
            votes.note(std::net::Ipv4Addr::LOCALHOST, [1; 20]);
        }
        assert!(votes.trusted().is_none());
        for i in 1..=9 {
            votes.note(std::net::Ipv4Addr::new(10, 0, 0, i), [1; 20]);
        }
        assert_eq!(votes.trusted(), Some([1; 20]));
        votes.note(std::net::Ipv4Addr::new(10, 1, 0, 1), [2; 20]);
        assert!(votes.trusted().is_none());
        for i in 10..=11 {
            votes.note(std::net::Ipv4Addr::new(10, 0, 0, i), [1; 20]);
        }
        assert_eq!(votes.trusted(), Some([1; 20]));
    }
    #[test]
    fn large_file_proofs_use_and_verify_wide_identifiers() {
        let size = PART_SIZE * 442 + BLOCK_SIZE * 3 + 1;
        let part = 442;
        let data = vec![17; (size - PART_SIZE * part as u64) as usize];
        let mut roots = vec![[7; 20]; 443];
        roots[part] = part_hash(
            size,
            part,
            data.chunks(BLOCK_SIZE as usize).map(digest).collect(),
        )
        .unwrap();
        let set = AichHashSet::new(size, roots).unwrap();
        let proof = set.recovery(part, &data).unwrap();
        assert_eq!(&proof[..2], &[0, 0]);
        assert_eq!(
            verify_recovery(size, part, set.root().unwrap(), &proof).unwrap(),
            data.chunks(BLOCK_SIZE as usize)
                .map(digest)
                .collect::<Vec<_>>()
        );
    }
    #[test]
    fn multi_part_proofs_authenticate_every_block_and_reject_forgery() {
        let size = PART_SIZE * 2 + BLOCK_SIZE * 3 + 7;
        let mut parts = Vec::new();
        let mut roots = Vec::new();
        for i in 0..size.div_ceil(PART_SIZE) as usize {
            let len = (size - i as u64 * PART_SIZE).min(PART_SIZE) as usize;
            let data: Vec<_> = (0..len).map(|n| ((n + i) % 251) as u8).collect();
            roots.push(
                part_hash(
                    size,
                    i,
                    data.chunks(BLOCK_SIZE as usize).map(digest).collect(),
                )
                .unwrap(),
            );
            parts.push(data);
        }
        let set = AichHashSet::new(size, roots).unwrap();
        let root = set.root().unwrap();
        for (i, data) in parts.iter().enumerate() {
            let proof = set.recovery(i, data).unwrap();
            assert_eq!(
                verify_recovery(size, i, root, &proof).unwrap(),
                data.chunks(BLOCK_SIZE as usize)
                    .map(digest)
                    .collect::<Vec<_>>()
            );
            let mut forged = proof.clone();
            forged[5] ^= 1;
            assert!(verify_recovery(size, i, root, &forged).is_err());
            assert!(verify_recovery(size, i, [0; 20], &proof).is_err());
            assert!(verify_recovery(size, i, root, &proof[..proof.len() - 1]).is_err());
        }
    }
}
