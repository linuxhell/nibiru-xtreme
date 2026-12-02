[Português](README.md) · [English](README.en.md) · [简体中文](README.zh-CN.md)

# Nibiru Xtreme

A lightweight, secure download engine written in Rust, shipped as a single executable. It downloads over HTTP/HTTPS (HTTP/2 and HTTP/3), FTP/FTPS, SFTP, BitTorrent (v1, v2 and hybrid) and ED2K/Kad, with verified resume and TLS validation. It offers a native JSON-RPC contract and an aria2 compatibility subset. It is the engine of the Apocalipse Download Manager (ADM) and also works on its own from the command line.

This is alpha software: see [Protocols and limitations](#protocols-and-limitations) for what is implemented and what is missing. Version history is in [CHANGELOG.en.md](CHANGELOG.en.md).

## Installation

Download the executable for Windows x64, Linux x64 (static musl) or macOS x64 from the [Releases](https://github.com/linuxhell/nibiru-xtreme/releases) page and check the SHA-256 file shipped with each one. To build from source, run `cargo build --release --locked`; `rust-toolchain.toml` pins the Rust version.

HTTPS uses public roots together with the operating system trust store while keeping TLS validation enabled. RPC diagnostics identify certificate trust failures without exposing URLs or credentials.

## Status

The native engine for Apocalipse Download Manager, packaged for Windows, Linux and macOS with SHA-256 files. The installed version is shown by `nibiru-xtreme --version`.

ED2K preview does not require a fixed 30–40 MB total: ADM enables it once the first MD4-authenticated part is available (up to 9,728,000 bytes). Other peers help finish the header and tail before middle parts so a slow source cannot monopolize preview data. MP4/AVI may also need their tail index; missing ranges wait for data rather than exposing disk holes.

The user's 2026-10-22 log confirms public ED2K traffic, UPnP with High ID and automatic retry in ADM. It verified 77 of 86 parts; the consulted sources lacked the remaining nine. This does not establish completion of that file or compatibility with every router. See [protocols](docs/protocols.md) and the [capability matrix](docs/CAPABILITY-MATRIX.md) for limitations.

## Protocols and limitations

| Area | Implementation and limitation |
| --- | --- |
| HTTP/1.1, HTTPS, HTTP/2 | Segmentation, identity-checked Range resume, headers/proxy options and HTTP bandwidth limits |
| HTTP/3 | HTTPS/QUIC with automatic selection: the first GET races HTTP/3 against TCP (fallback after 75 ms) and the winning protocol is cached for ten minutes. `--http3-only` forces QUIC and `--no-http3` disables it |
| FTP/FTPS | Downloads and REST resume; explicit/implicit TLS; implicit resume lacks a dedicated test |
| SFTP | Downloads and seek resume; mandatory SSH fingerprint; password or unencrypted OpenSSH key |
| WebDAV | Individual-file GET aliases; no collections, PROPFIND, locks or writes |
| BitTorrent | v1/v2/hybrid, `btih`/`btmh` magnets, metadata, PEX, trackers, web seeds, selection, seeding and streaming |
| TCP/uTP and MSE/PE | Optional/required obfuscation; MSE does not authenticate peers |
| DHT / LSD | IPv4/IPv6 DHT; opt-in LSD is IPv4-only on one interface |
| Hole punching | BEP 55 over uTP; restricted loopback emulation, no validated real NAT traversal |
| ED2K | MD4 part download, up to eight simultaneous sources, resume that keeps the authenticated hashset and checks the partial file before talking to peers, a report of why a transfer stalled, peer obfuscation and server/buddy callbacks |
| UPnP | Maps the requested ports on the router (`serve --upnp`), renews them and removes them on exit; automated simulation plus a user log of real mapping with High ID |
| Kad2 | Persistent session, source lookup, contact verification, IP filter and UDP obfuscation; advanced features incomplete |

**Metalink v4/v3:** CLI and RPC import, file selection, ordered HTTP/HTTPS mirrors, failover, full-file and piece checksums, private staging and non-overwriting completion.

**ED2K:** AICH damaged-block recovery and SX1/SX2 source exchange. Real aMule tests cover plain and mandatory obfuscated transfers, AICH, SX1 v3 source discovery and obfuscated Kad packets. SX2 is covered by protocol and internal integration tests.

Explicit sharing, uploads and an ED2K queue exist as library APIs, not a complete RPC/CLI sharing service. Remaining priorities include full WebDAV, credits, secure identification, ED2K client-server obfuscation, Kad keyword search/publication, firewall testing and acting as a buddy.

## Usage

```sh
cargo build --release --locked
nibiru-xtreme capabilities --json
nibiru-xtreme download https://example.test/file.bin --out file.bin
nibiru-xtreme serve --port 6800 --secret-file secret.txt --dir downloads --session-file session.json
```

Keep the JSON-RPC secret in a file (`--secret-file`, only the first line is used) or in the `NIBIRU_RPC_SECRET` environment variable. `--secret VALUE` still works, but the value shows up in the process list and shell history. Passing `--secret` together with `--secret-file` is rejected.

`serve` binds IPv4 loopback. `nibiru.*` is the native contract; `aria2.*` aliases cover only implemented methods. `--session-file` restores unfinished tasks paused with stable GIDs. Tasks carrying recognized credentials are not persisted; the manager must recreate them. Legacy `--input-file` and `--save-session` are not equivalent to native persistence.

`nibiru-xtreme diagnose URL --dir FOLDER` measures the network without disk, the disk and the engine on the same link and writes `nibiru-diagnose-report.txt`. In `download`, Ctrl+C pauses and the same command continues where it stopped.

For ED2K add `--ed2k`, servers with `--ed2k-server host:port` and optionally `--ed2k-nodes-file nodes.dat`. LSD uses `--enable-lpd [--lpd-interface IP]`. See `--help` and protocol documentation for options and limits. Keep real credentials out of shell history.

## Structure and validation

| Path | Responsibility |
| --- | --- |
| `src/engine.rs`, `src/storage` | HTTP, scheduling and storage |
| `src/protocols` | FTP/FTPS, SFTP and HTTP/3 |
| `src/bittorrent` | BitTorrent, DHT, trackers and transports |
| `src/ed2k` | ED2K, Kad, obfuscation and explicit sharing |
| `src/rpc` and `src/rpc.rs` | Tasks, persistence and JSON-RPC |
| `tests`, `benchmarks` | Regressions, interoperability and measurements |
| `fuzz` | Fuzz targets for the parsers that read network data (see `fuzz/README.md`) |

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --locked --all-targets --all-features
```

Independent tests use libtorrent 2.1.1 and aMule as other clients, not embedded engines; they require separate installation. Tests may skip when external programs or IPv6 are unavailable: inspect the output. A Windows user log shows public ED2K traffic and real UPnP mapping; automated protocol tests use loopback. Completion of that incomplete file and all NAT configurations remain unverified. HTTP adaptivity is enabled by default; `--fixed-connections` keeps the configured connection count. Background checkpoints remain opt-in. Benchmarks do not establish universal superiority.

## Security, CI and license

The Rust engine forbids `unsafe`. The small local MIT dependency `nibiru-platform` confines Win32 sparse-file calls to a safe API for synchronous files it opens; see the [platform boundary](docs/HTTP-0.2.8.md). TLS validates certificates; SFTP requires a known host key. JSON-RPC has an optional token and connection/read/size limits. Configure a manager secret, preferably from a file; the token is compared in constant time. JSON Lines logs remove credentials, query and fragment from diagnostic HTTP URLs, including request errors.

`audit.yml` checks `Cargo.lock` against the RustSec advisory database every week, and `fuzz/` has fuzz targets for the parsers that read network data. Report vulnerabilities as described in [SECURITY.md](SECURITY.md); to contribute, see [CONTRIBUTING.md](CONTRIBUTING.md).

`ci.yml` tests all three systems, verifies interoperability on Linux and uploads only the executable for each platform. The Windows test artifact contains just the EXE. `release.yml` reuses these binaries and publishes Windows x64, Linux x64 (static musl) and macOS x64 with SHA-256 checksums and licenses. After this release, maintenance follows bugs found during everyday use. TCP, uTP, DHT and preview listeners now stop with their owners.

MIT. Dependencies retain their licenses; see [LICENSE](LICENSE), [third-party notices](THIRD_PARTY_NOTICES.md) and [Apache 2.0](LICENSE-APACHE-2.0.txt).

## Support the project

Nibiru Xtreme is free. If it is useful to you, you can contribute through PayPal: [donate to jv12802@gmail.com](https://www.paypal.com/cgi-bin/webscr?cmd=_donations&business=jv12802%40gmail.com&currency_code=BRL). Donations are voluntary, give access to nothing beyond what is already public and do not affect licensing, support or schedules.
