# Changelog

Detailed entries for versions 0.2.2 to 0.3.0, moved out of the README. Notes for the latest release are in [RELEASE_NOTES.md](RELEASE_NOTES.md).

Version 0.3.0: automatic HTTP/3 with HTTP/2/1.1 fallback, per-origin concurrency learning, IOCP/io_uring disk writes where available and BLAKE3-verified block resume. See [implementation, validation and limits](docs/UPGRADE-2026-11-27.md).

Version 0.2.8 reuses the first GET, honors Retry-After on 429/503, temporarily learns origin limits and recovers interrupted ranges while keeping completed blocks. It reuses buffers and prepares sparse files on Windows. The thread slider takes precedence over size defaults. See the [implementation, tests and limits](docs/HTTP-0.2.8.md) and [MDM audit](docs/MDM-AUDIT-2026-11-10.md).

Version 0.2.7 removes the discarded one-byte probe at segmented HTTP startup and lets idle connections help assigned ranges. Validated resume and direct writes to the partial file are preserved. The [IDM analysis and local comparison](docs/IDM-ANALYSIS-2026-11-10.md) document the measured gains and limits; they do not establish general superiority over IDM or torrent/ed2k acceleration.

Version 0.2.6 fixes incoming ED2K handshake replies: advertise the actual listening TCP port, including fallback ports, instead of zero. UPnP discovery searches local IPv4 interface addresses and retries lost SSDP packets within one shared deadline. Status separates accepted TCP connections from completed ED2K handshakes. These fixes do not guarantee High ID on every network; the server-assigned ID remains authoritative.

Version 0.2.5 fixes automatic peer-port selection: reserve UDP/uTP before binding TCP to the same port. If TCP cannot use that port, retry within a fixed bound and release the abandoned reservation. Explicit ports remain explicit, and uTP stays enabled. This addresses the startup failure reported as error 10013 in Windows CI.

Version 0.2.4 reduces HTTP/HTTPS startup overhead: a single connection starts with GET, and files too small to split skip the unused range test. Resume validation and connection caps are preserved. Measurements show startup and total-time improvements in a [local fixture](benchmarks/http-startup-2026-11-06.md), without claiming higher sustained Internet throughput.

Version 0.2.3 supports an exact torrent payload filename or content-root basename over RPC (`dir` + `out`). This prevents duplicated root folders in ADM and honors reserved names used to avoid destination conflicts. The output is restricted to a portable basename; the default layout without `out` is unchanged.

Version 0.2.2 fixes torrent names after truncation, bounds Unicode names in both bytes and UTF-16 units, separates case-insensitive file aliases and rejects file/directory collisions. ED2K and HTTP RPC reject nonportable names. Legitimate `$` and apostrophes are preserved. Web seeds keep the original on-wire names. See the [October 27 audit](docs/AUDIT-2026-10-27.md).
