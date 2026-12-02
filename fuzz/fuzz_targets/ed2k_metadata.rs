#![no_main]
use libfuzzer_sys::fuzz_target;
use nibiru_xtreme::ed2k::metadata;

// server.met and nodes.dat come from files and downloads the user does not control.
fuzz_target!(|data: &[u8]| {
    let _ = metadata::parse_servers(data);
    let _ = metadata::parse_nodes(data);
});
