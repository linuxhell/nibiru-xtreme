#![no_main]
use libfuzzer_sys::fuzz_target;
use nibiru_xtreme::bittorrent::magnet::Magnet;

fuzz_target!(|data: &[u8]| {
    if let Ok(link) = std::str::from_utf8(data) {
        let _ = Magnet::parse(link);
    }
});
