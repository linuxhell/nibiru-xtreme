"""Require discovery and transfer through an actual aMule SX1 response.

Two real amuled daemons share the same file. A loopback fixture advertises the
second daemon as a queued peer of the first (with one complete part). Only the
first daemon is supplied to Nibiru. The first is not allowed to supply payload:
the downloaded file must come from the second endpoint learned via real SX1.
No public servers are used.
"""
import argparse
import contextlib
import json
import os
import pathlib
import shutil
import socket
import struct
import tempfile
import threading
import zlib

from interop_amule import Amule, Nibiru, free_port
from interop_aich import frame, send
from interop_ed2k_hash import ed2k_link


def register_source(amule, port, file_hash):
    # The connection's source address is the secondary daemon's local alias.
    # aMule uses the peer IP and advertised listening port in SX replies.
    sock = socket.create_connection(
        ("127.0.0.1", amule.tcp), timeout=45, source_address=("127.0.0.2", 0)
    )
    try:
        tags = b"\x03\x01\x00\xfa" + struct.pack(
            "<I", (1 << 28) | (1 << 20) | (3 << 12) | (1 << 8) | 4
        )
        tags += b"\x03\x01\x00\xfe" + struct.pack("<I", 1 << 4)
        hello = b"\x10" + os.urandom(16) + struct.pack(
            "<IHI", 0x0200007F, port, 2
        ) + tags + bytes(6)
        send(sock, 0xE3, 1, hello)
        while True:
            protocol, opcode, _ = frame(sock)
            if (protocol, opcode) == (0xE3, 0x4C):
                break
        # Two parts, with the first part advertised as available.
        send(sock, 0xE3, 0x58, file_hash + struct.pack("<H", 2) + b"\x01")
        while True:
            protocol, opcode, data = frame(sock)
            if (protocol, opcode) == (0xC5, 1):
                send(sock, 0xC5, 2, bytes([60, 1, 0, 0, 0, 0]))
            if (protocol, opcode) == (0xE3, 0x59):
                assert data[:16] == file_hash
                break
        send(sock, 0xE3, 0x54, file_hash)
        while True:
            protocol, opcode, _ = frame(sock)
            if (protocol, opcode) in ((0xE3, 0x55), (0xE3, 0x5C), (0xC5, 0x60)):
                break
        return sock
    except BaseException:
        sock.close()
        raise


class MetadataOnlyProxy:
    def __init__(self, upstream):
        self.upstream = upstream
        self.listener = socket.socket()
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen()
        self.port = self.listener.getsockname()[1]
        self.sockets = []
        self.requests = []
        self.answers = []
        self.errors = []
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()

    def run(self):
        try:
            client, _ = self.listener.accept()
            source = socket.create_connection(("127.0.0.1", self.upstream), timeout=15)
            self.sockets = [client, source]
            client.settimeout(240)
            source.settimeout(240)

            def relay(incoming, outgoing, requests):
                try:
                    while True:
                        protocol, opcode, data = frame(incoming)
                        if requests:
                            if protocol == 0xC5 and opcode in (0x81, 0x83):
                                self.requests.append((opcode, data))
                            # Keep the first peer queued; never forward a payload request.
                            if (protocol, opcode) == (0xE3, 0x54):
                                continue
                            if (protocol, opcode) in ((0xE3, 0x47), (0xC5, 0xA3)):
                                raise AssertionError("first peer was asked for payload")
                        elif opcode == 0x82 and protocol in (0xC5, 0xD4):
                            self.answers.append(zlib.decompress(data) if protocol == 0xD4 else data)
                        send(outgoing, protocol, opcode, data)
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
        except OSError as error:
            self.errors.append(repr(error))

    def stop(self):
        for sock in [self.listener] + self.sockets:
            with contextlib.suppress(OSError):
                sock.shutdown(socket.SHUT_RDWR)
            sock.close()
        self.thread.join(timeout=2)


def run(binary):
    with tempfile.TemporaryDirectory(prefix="nibiru-sx-amule-") as directory:
        root = pathlib.Path(directory)
        content = (bytes(range(251)) * (10_500_017 // 251 + 1))[:10_500_017]
        link = ed2k_link("sx.bin", content)
        file_hash = bytes.fromhex(link.split("|")[4])
        first = Amule(root / "first", free_port(), 0, free_port(), False)
        second = Amule(root / "second", free_port(), 0, free_port(), False)
        for daemon in (first, second):
            (daemon.config / "Incoming" / "sx.bin").write_bytes(content)
        peer = proxy = nibiru = None
        try:
            first.start()
            second.start()
            peer = register_source(first, second.tcp, file_hash)
            proxy = MetadataOnlyProxy(first.tcp)
            nr = root / "client"
            nr.mkdir()
            nibiru = Nibiru(binary, nr)
            status = nibiru.download(link, {
                "x-nibiru-ed2k-source": f"127.0.0.1:{proxy.port}",
                "x-nibiru-ed2k-obfuscation": "off",
            }, 240)
            print(json.dumps({
                "sx_diagnostics": {
                    "requests": [(op, data.hex()) for op, data in proxy.requests],
                    "answers": [data.hex() for data in proxy.answers],
                    "errors": proxy.errors,
                }
            }), flush=True)
            assert status["status"] == "complete", status
            assert (nibiru.dir / "sx.bin").read_bytes() == content
            assert (0x81, file_hash) in proxy.requests, "SX1 request missing"
            assert not proxy.errors, proxy.errors
            found = False
            for data in proxy.answers:
                assert data[:16] == file_hash
                count = struct.unpack_from("<H", data, 16)[0]
                assert len(data) == 18 + 28 * count, "not an SX1 v3 answer"
                for offset in range(18, len(data), 28):
                    hybrid_id, port = struct.unpack_from("<IH", data, offset)
                    if hybrid_id == 0x7F000002 and port == second.tcp:
                        found = True
            assert found, "real aMule did not refer the secondary endpoint"
            print(json.dumps({
                "independent_client": "aMule", "feature": "Source Exchange SX1 v3",
                "bytes_verified": len(content), "discovered_source_only": True,
                "result": "passed",
            }), flush=True)
        finally:
            if nibiru:
                nibiru.stop()
            if proxy:
                proxy.stop()
            if peer:
                peer.close()
            first.stop()
            second.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=pathlib.Path, required=True)
    args = parser.parse_args()
    if not shutil.which("amuled"):
        raise SystemExit("amuled not found")
    run(args.binary.resolve())
