# Fuzzing

These targets feed arbitrary bytes to the parsers that read data from the network or from
files the user does not control: bencode, `server.met`/`nodes.dat`, LSD datagrams and magnet
links. They look for panics, overflows, unbounded allocations and hangs.

```sh
cargo install cargo-fuzz          # needs a nightly toolchain
cd fuzz
RUSTFLAGS="--cfg reqwest_unstable" cargo +nightly fuzz run bencode_decode
```

`RUSTFLAGS` is needed because `cargo fuzz` replaces the `rustflags` from `.cargo/config.toml`,
and the HTTP/3 feature of `reqwest` requires that cfg. Other targets: `ed2k_metadata`,
`lsd_parse`, `magnet_parse`. Corpora and crash files stay under `fuzz/corpus` and
`fuzz/artifacts` (ignored by git). A crash is a bug: please report it following
[SECURITY.md](../SECURITY.md) if it can be triggered remotely.

Candidates for new targets: the BitTorrent peer messages in `src/bittorrent/message.rs`,
the DHT/KRPC decoders, the FTP reply parser and the Kad packet decoders.
