//! Bounded SX1/SX2 (versions 1–4), with explicit hybrid-ID byte order and no Low-ID routing guesses.
use super::{FileSource, metadata::Reader};
use anyhow::{Result, ensure};
use std::{
    collections::{HashMap, HashSet},
    net::Ipv4Addr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

pub const MAX_SOURCES: usize = 500;
const MAX_FILES: usize = 256;
const TTL: Duration = Duration::from_secs(30 * 60);
fn private(ip: Ipv4Addr) -> bool {
    ip.is_private() || ip.is_loopback() || ip.is_link_local() || ip.octets()[0] == 0
}
fn usable(ip: Ipv4Addr, allow_private: bool) -> bool {
    !ip.is_unspecified()
        && !ip.is_multicast()
        && !ip.is_broadcast()
        && (allow_private || !private(ip))
}

pub fn decode(
    data: &[u8],
    file: &[u8; 16],
    version: u8,
    sx2: bool,
    peer: Ipv4Addr,
) -> Result<Vec<FileSource>> {
    let mut r = Reader::new(data);
    let version = if sx2 {
        let actual = r.u8()?;
        ensure!(
            actual <= version,
            "source exchange response exceeds requested version"
        );
        actual
    } else {
        version
    };
    ensure!(
        (1..=4).contains(&version),
        "unsupported source exchange version"
    );
    ensure!(r.take(16)? == file, "source exchange file hash mismatch");
    let count = r.u16()? as usize;
    let width = 12 + if version >= 2 { 16 } else { 0 } + if version >= 4 { 1 } else { 0 };
    ensure!(
        count <= MAX_SOURCES && data.len() - r.pos == count * width,
        "invalid source exchange length or count"
    );
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for _ in 0..count {
        let id = r.u32()?;
        let port = r.u16()?;
        r.take(6)?;
        let hash = if version >= 2 {
            Some(<[u8; 16]>::try_from(r.take(16)?)?)
        } else {
            None
        };
        let crypt = if version >= 4 { r.u8()? } else { 0 };
        // Low-ID entries need an explicitly known server callback route, which SX cannot supply
        // through FileSource. Do not turn a numeric ID into an IP or forward guessed callbacks.
        if id < 0x0100_0000 || port == 0 || crypt & !7 != 0 {
            continue;
        }
        let ip = Ipv4Addr::from(if version >= 3 {
            id.to_be_bytes()
        } else {
            id.to_le_bytes()
        });
        if !usable(ip, private(peer)) || !seen.insert((ip, port)) {
            continue;
        }
        let mut source = FileSource::direct(ip, port);
        source.user_hash = hash.filter(|h| *h != [0; 16]);
        source.crypt = crypt;
        if source.crypt & 4 != 0 && source.user_hash.is_none() {
            continue;
        }
        out.push(source);
    }
    Ok(out)
}

pub fn encode(
    file: &[u8; 16],
    sources: &[FileSource],
    version: u8,
    sx2: bool,
    peer: Ipv4Addr,
) -> Result<Vec<u8>> {
    ensure!(
        (1..=4).contains(&version),
        "unsupported source exchange version"
    );
    let mut out = Vec::new();
    if sx2 {
        out.push(version);
    }
    out.extend(file);
    let count_at = out.len();
    out.extend(0_u16.to_le_bytes());
    let mut count = 0_u16;
    let mut seen = HashSet::new();
    for source in sources.iter().take(MAX_SOURCES) {
        let Some(ip) = source.host.filter(|ip| usable(*ip, private(peer))) else {
            continue;
        };
        if source.requires_callback || source.port == 0 || !seen.insert((ip, source.port)) {
            continue;
        }
        let id = if version >= 3 {
            u32::from_be_bytes(ip.octets())
        } else {
            u32::from_le_bytes(ip.octets())
        };
        if id < 0x0100_0000 {
            continue;
        }
        out.extend(id.to_le_bytes());
        out.extend(source.port.to_le_bytes());
        out.extend([0; 6]);
        if version >= 2 {
            out.extend(source.user_hash.unwrap_or([0; 16]));
        }
        if version >= 4 {
            out.push(if source.user_hash.is_some() {
                source.crypt & 7
            } else {
                0
            });
        }
        count += 1;
    }
    out[count_at..count_at + 2].copy_from_slice(&count.to_le_bytes());
    Ok(out)
}

type Entries = HashMap<[u8; 16], Vec<(FileSource, Instant)>>;
#[derive(Clone, Default)]
pub struct Registry(Arc<Mutex<Entries>>);
impl Registry {
    /// Publish only sources that completed this file's metadata handshake, not unverified referrals.
    pub fn confirmed(&self, file: [u8; 16], source: FileSource) {
        if source.host.is_none() || source.port == 0 || source.requires_callback {
            return;
        }
        let mut entries = self.0.lock().unwrap();
        entries.retain(|_, sources| {
            sources.retain(|(_, at)| at.elapsed() < TTL);
            !sources.is_empty()
        });
        if entries.len() >= MAX_FILES && !entries.contains_key(&file) {
            return;
        }
        let sources = entries.entry(file).or_default();
        if let Some((old, at)) = sources
            .iter_mut()
            .find(|(s, _)| s.host == source.host && s.port == source.port)
        {
            *old = source;
            *at = Instant::now();
        } else if sources.len() < MAX_SOURCES {
            sources.push((source, Instant::now()));
        }
    }
    pub fn sources(&self, file: &[u8; 16]) -> Vec<FileSource> {
        self.0
            .lock()
            .unwrap()
            .get(file)
            .map_or_else(Vec::new, |sources| {
                sources
                    .iter()
                    .filter(|(_, at)| at.elapsed() < TTL)
                    .map(|(s, _)| s.clone())
                    .collect()
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn all_sx_versions_round_trip_without_reversing_ips() {
        let peer = Ipv4Addr::new(8, 8, 8, 8);
        let mut source = FileSource::direct(Ipv4Addr::new(1, 2, 3, 4), 4662);
        source.user_hash = Some([7; 16]);
        source.crypt = 7;
        for version in 1..=4 {
            for sx2 in [false, true] {
                let data = encode(&[9; 16], &[source.clone()], version, sx2, peer).unwrap();
                let found = decode(&data, &[9; 16], version, sx2, peer).unwrap();
                assert_eq!(found.len(), 1);
                assert_eq!(found[0].host, source.host);
                assert_eq!(found[0].port, source.port);
                assert_eq!(found[0].user_hash.is_some(), version >= 2);
                assert_eq!(found[0].crypt, if version >= 4 { 7 } else { 0 });
            }
        }
    }
    #[test]
    fn sx4_matches_an_independent_wire_vector() {
        let mut wire = vec![4];
        wire.extend([9; 16]);
        wire.extend([1, 0]);
        // Hybrid ID 0x01020304 is encoded little-endian: IP bytes are reversed on the wire.
        wire.extend([4, 3, 2, 1, 0x36, 0x12]);
        wire.extend([0; 6]);
        wire.extend([7; 16]);
        wire.push(1);
        let found = decode(&wire, &[9; 16], 4, true, Ipv4Addr::new(8, 8, 8, 8)).unwrap();
        assert_eq!(found[0].host, Some(Ipv4Addr::new(1, 2, 3, 4)));
        assert_eq!(found[0].port, 4662);
        assert_eq!(
            encode(&[9; 16], &found, 4, true, Ipv4Addr::new(8, 8, 8, 8)).unwrap(),
            wire
        );
    }
    #[test]
    fn public_peers_cannot_inject_lan_targets_and_packets_are_bound_to_requests() {
        let peer = Ipv4Addr::new(8, 8, 8, 8);
        let local = FileSource::direct(Ipv4Addr::new(192, 168, 1, 1), 80);
        let bytes = encode(&[1; 16], &[local], 4, true, Ipv4Addr::LOCALHOST).unwrap();
        assert!(decode(&bytes, &[1; 16], 4, true, peer).unwrap().is_empty());
        assert!(decode(&bytes, &[2; 16], 4, true, peer).is_err());
        assert!(decode(&bytes, &[1; 16], 3, true, peer).is_err());
        assert!(decode(&bytes[..bytes.len() - 1], &[1; 16], 4, true, peer).is_err());
    }
}
