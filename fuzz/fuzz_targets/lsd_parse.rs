#![no_main]
use libfuzzer_sys::fuzz_target;
use nibiru_xtreme::bittorrent::lsd;

// Local Service Discovery datagrams are accepted from anyone on the LAN.
fuzz_target!(|data: &[u8]| {
    let _ = lsd::parse(data);
});
