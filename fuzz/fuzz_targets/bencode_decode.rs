#![no_main]
use libfuzzer_sys::fuzz_target;
use nibiru_xtreme::bittorrent::bencode;

// Torrent files, tracker replies, DHT packets and BEP 9/10 messages all pass through here.
fuzz_target!(|data: &[u8]| {
    let _ = bencode::decode(data);
    let _ = bencode::decode_prefix(data);
});
