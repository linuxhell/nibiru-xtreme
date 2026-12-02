"""Independent AICH recovery against aMule, in loopback only.

The proxy disables compression negotiation and damages one payload byte. aMule supplies
the root and real recovery proof; Nibiru must keep the other blocks and request only the
damaged block again. No public ED2K/Kad servers are contacted.
"""
import argparse
import base64
import collections
import contextlib
import json
import os
import pathlib
import shutil
import socket
import struct
import tempfile
import threading
import time

from interop_amule import Amule, Nibiru, free_port
from interop_ed2k_hash import ed2k_link


def exact(sock, count):
    data = bytearray()
    while len(data) < count:
        block = sock.recv(count - len(data))
        if not block:
            raise EOFError("peer closed")
        data.extend(block)
    return bytes(data)


def frame(sock):
    protocol, length, opcode = struct.unpack("<BIB", exact(sock, 6))
    if not 1 <= length <= 4 * 1024 * 1024:
        raise AssertionError("invalid frame size")
    return protocol, opcode, exact(sock, length - 1)


def send(sock, protocol, opcode, data):
    sock.sendall(struct.pack("<BIB", protocol, len(data) + 1, opcode) + data)


def root_from_amule(port, file_hash):
    tags = b"\x03\x01\x00\xfa" + struct.pack("<I", (1 << 29) | (1 << 28) | 4)
    tags += b"\x03\x01\x00\xfe" + struct.pack("<I", (1 << 10) | (1 << 4))
    hello = b"\x10" + os.urandom(16) + struct.pack("<IHI", 0x0100007F, 4662, 2) + tags + bytes(6)
    with socket.create_connection(("127.0.0.1", port), timeout=10) as sock:
        send(sock, 0xE3, 1, hello)
        while True:
            protocol, opcode, data = frame(sock)
            if (protocol, opcode) == (0xE3, 0x4C):
                break
        send(sock, 0xC5, 0x9E, file_hash)
        while True:
            protocol, opcode, data = frame(sock)
            if (protocol, opcode) == (0xC5, 1):
                send(sock, 0xC5, 2, bytes([60, 1, 0, 0, 0, 0]))
            if (protocol, opcode) == (0xC5, 0x9D):
                assert len(data) == 36 and data[:16] == file_hash
                return data[16:]


class CorruptProxy:
    def __init__(self, upstream):
        self.upstream = upstream
        self.listener = socket.socket()
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen()
        self.port = self.listener.getsockname()[1]
        self.ranges = collections.Counter()
        self.recoveries = 0
        self.recovery_answers = []
        self.corrupted = False
        self.errors = []
        self.sockets = []
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()

    def run(self):
        try:
            client, _ = self.listener.accept()
            source = socket.create_connection(("127.0.0.1", self.upstream), timeout=15)
            client.settimeout(240)
            source.settimeout(240)
            self.sockets = [client, source]

            def relay(incoming, outgoing, requests):
                try:
                    while True:
                        protocol, opcode, data = frame(incoming)
                        if requests and (protocol, opcode) == (0xE3, 1):
                            data = bytearray(data)
                            tag = data.find(b"\x03\x01\x00\xfa", 23)
                            assert tag >= 0, "Nibiru hello has no misc-options tag"
                            flags = struct.unpack_from("<I", data, tag + 4)[0]
                            struct.pack_into("<I", data, tag + 4, flags & ~(15 << 20))
                        if requests and (protocol, opcode) == (0xE3, 0x47):
                            starts = struct.unpack_from("<3I", data, 16)
                            ends = struct.unpack_from("<3I", data, 28)
                            self.ranges.update((a, b) for a, b in zip(starts, ends) if b > a)
                        if requests and (protocol, opcode) == (0xC5, 0x9B):
                            self.recoveries += 1
                        if not requests and opcode == 0x9C and protocol in (0xC5, 0xD4):
                            self.recovery_answers.append((protocol, len(data)))
                        if not requests and not self.corrupted and (protocol, opcode) == (0xE3, 0x46):
                            start = struct.unpack_from("<I", data, 16)[0]
                            if start == 0 and len(data) > 24:
                                data = bytearray(data)
                                data[24] ^= 1
                                self.corrupted = True
                        send(outgoing, protocol, opcode, data)
                except socket.timeout as error:
                    self.errors.append(repr(error))
                except (EOFError, OSError):
                    pass
                except Exception as error:
                    self.errors.append(repr(error))
                finally:
                    with contextlib.suppress(OSError):
                        outgoing.shutdown(socket.SHUT_WR)

            forward = threading.Thread(target=relay, args=(client, source, True), daemon=True)
            forward.start()
            relay(source, client, False)
            forward.join(timeout=1)
        except OSError:
            pass

    def stop(self):
        for sock in [self.listener] + self.sockets:
            with contextlib.suppress(OSError):
                sock.shutdown(socket.SHUT_RDWR)
            sock.close()
        self.thread.join(timeout=2)


def run(binary):
    with tempfile.TemporaryDirectory(prefix="nibiru-aich-amule-") as directory:
        root = pathlib.Path(directory)
        amule = Amule(root, free_port(), 0, free_port(), False)
        content = (bytes(range(251)) * (10_500_017 // 251 + 1))[:10_500_017]
        (amule.config / "Incoming" / "aich.bin").write_bytes(content)
        link = ed2k_link("aich.bin", content)
        proxy = nibiru = None
        try:
            amule.start()
            master = root_from_amule(amule.tcp, bytes.fromhex(link.split("|")[4]))
            link = link[:-1] + "h=" + base64.b32encode(master).decode("ascii") + "|/"
            proxy = CorruptProxy(amule.tcp)
            nr = root / "client"
            nr.mkdir()
            nibiru = Nibiru(binary, nr)
            status = nibiru.download(link, {"x-nibiru-ed2k-source": f"127.0.0.1:{proxy.port}", "x-nibiru-ed2k-obfuscation": "off"}, 240)
            print(json.dumps({
                "aich_diagnostics": {
                    "corrupted": proxy.corrupted,
                    "recovery_requests": proxy.recoveries,
                    "recovery_answers": proxy.recovery_answers,
                    "requested_bytes": sum((end - start) * count for (start, end), count in proxy.ranges.items()),
                    "ranges": sorted((start, end, count) for (start, end), count in proxy.ranges.items()),
                    "proxy_errors": proxy.errors,
                }
            }), flush=True)
            assert status["status"] == "complete", status
            assert (nibiru.dir / "aich.bin").read_bytes() == content
            assert proxy.corrupted and proxy.recoveries >= 1, "AICH recovery was not exercised"
            assert proxy.recovery_answers, "aMule did not supply an AICH proof"
            assert not proxy.errors, proxy.errors
            # Every original block is fetched exactly once. The damaged block alone is
            # re-requested as two subranges because aMule ignores identical upload requests.
            expected = collections.Counter()
            for part in range(0, len(content), 9_728_000):
                part_end = min(part + 9_728_000, len(content))
                for start in range(part, part_end, 184_320):
                    expected[(start, min(start + 184_320, part_end))] += 1
            expected.update([(0, 92_160), (92_160, 184_320)])
            assert proxy.ranges == expected, (proxy.ranges, expected)
            print(json.dumps({"independent_client": "aMule", "feature": "AICH", "bytes_verified": len(content), "damaged_block_bytes": 184_320, "other_first_part_blocks_requested_once": True, "result": "passed"}), flush=True)
        finally:
            if nibiru:
                nibiru.stop()
            if proxy:
                proxy.stop()
            amule.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=pathlib.Path, required=True)
    args = parser.parse_args()
    if not shutil.which("amuled"):
        raise SystemExit("amuled not found")
    run(args.binary.resolve())
