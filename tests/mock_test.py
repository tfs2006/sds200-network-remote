#!/usr/bin/env python3
"""Mock end-to-end test for the SDS200 network remote bridge.

No real radio is needed, and no UDP traffic is used: this VM blocks
outbound UDP entirely (even to 127.0.0.1), so a stub UDP scanner
cannot reply here. Instead the test runs the real bridge.py in
process and swaps its two library entry points for fakes:

- SDSScanner.network returns a FakeScanner that answers MDL, VER,
  STS, KEY, VOL, and SQL with canned replies, including a real
  StatusResponse carrying the real raw STS line.
- NetworkAudioTransport returns a FakeAudioTransport that calls the
  bridge's audio handler with real mu-law chunks.

The test then drives the real bridge over a real WebSocket and the
real HTTP page serve, exercising: page serve, hello/state, connect,
STS polling and forwarding, a key send, volume and squelch sets, the
Listen audio path (binary PCM frames to the browser), and disconnect.

Separately, the test runs the REAL NetworkAudioTransport against a
stub RTSP server (TCP only) to prove the library's RTSP handshake
(OPTIONS, DESCRIBE, SETUP, PLAY, TEARDOWN) completes. RTP packets
cannot flow in this VM because sending them needs UDP, which is
blocked here; the audio decode and delivery path is covered by the
fake-audio part of this test instead.

Run from the sds200-network-remote folder:
    .venv/bin/python tests/mock_test.py
"""

from __future__ import annotations

import asyncio
import json
import socket
import sys
import threading
import time
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(HERE))

BRIDGE_PORT = 18765
RTSP_PORT = 8554

STS_LINE = (
    "STS,00000000000000000000,Washington County,00000000,"
    "St. George Simulcast,00000000,774.481250MHz,00000000,"
    "TGID:7425,00000000,St. George Fire 1,00000000,RSSI: -58dBm,"
    "00000000,Batt: 4.18V,00000000,VOL: 10 SQL: 2,00000000"
)

SDP_BODY = (
    "v=0\r\n"
    "o=- 0 0 IN IP4 127.0.0.1\r\n"
    "s=SDS200\r\n"
    "c=IN IP4 127.0.0.1\r\n"
    "t=0 0\r\n"
    "m=audio 0 RTP/AVP 0\r\n"
    "a=control:track1\r\n"
    "a=rtpmap:0 PCMU/8000\r\n"
)

results: list[tuple[str, bool, str]] = []
seen_keys: list[str] = []
seen_levels: list[str] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    results.append((name, ok, detail))
    print(("PASS " if ok else "FAIL ") + name + (f" ({detail})" if detail else ""))


# ---------------------------------------------------------------------------
# Fake scanner and audio transport (stand-ins for the sds200 library)
# ---------------------------------------------------------------------------

def _status_response():
    from sds200.models import Packet, StatusResponse

    return StatusResponse(
        display_form="",
        lines=(),
        reserved=(),
        packet=Packet(
            command="STS",
            fields=tuple(STS_LINE.split(",")[1:]),
            raw=STS_LINE,
        ),
    )


class FakeScanner:
    """Canned SDS200: answers the exact commands the bridge sends."""

    def __init__(self) -> None:
        self.volume = 10
        self.squelch = 2

    @classmethod
    def network(cls, host: str, **_kwargs):
        assert host == "127.0.0.1", host
        return cls()

    def connect(self) -> None:
        return None

    def close(self) -> None:
        return None

    def execute(self, command, *, timeout: float = 2.0):
        from sds200.commands import (
            GetFirmware,
            GetModel,
            GetStatus,
            PressFrontPanelKey,
        )

        if isinstance(command, GetModel):
            return "SDS200"
        if isinstance(command, GetFirmware):
            return "1.26.01"
        if isinstance(command, GetStatus):
            return _status_response()
        if isinstance(command, PressFrontPanelKey):
            seen_keys.append(command.key.value)
            return None
        raise TypeError(f"unexpected command: {command!r}")

    def get_volume(self, *, timeout: float = 2.0) -> int:
        return self.volume

    def set_volume(self, level: int, *, timeout: float = 2.0) -> None:
        self.volume = level
        seen_levels.append(f"VOL,{level}")

    def get_squelch(self, *, timeout: float = 2.0) -> int:
        return self.squelch

    def set_squelch(self, level: int, *, timeout: float = 2.0) -> None:
        self.squelch = level
        seen_levels.append(f"SQL,{level}")


class FakeAudioTransport:
    """Feeds the bridge's audio handler with real mu-law chunks."""

    def __init__(self, host: str, *, rtsp_port: int = 554) -> None:
        self.host = host
        self.rtsp_port = rtsp_port
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self, handler) -> None:
        from sds200.audio import AudioChunk

        def _feed() -> None:
            # 0x00 decodes to a loud PCM sample, 0xFF to silence.
            payload = bytes([0x00, 0xFF] * 80)
            while not self._stop.is_set():
                handler(AudioChunk(data=payload))
                time.sleep(0.02)

        self._thread = threading.Thread(target=_feed, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()


# ---------------------------------------------------------------------------
# Stub RTSP server (TCP only) for the real-library handshake check
# ---------------------------------------------------------------------------

class StubRtspServer(threading.Thread):
    """Minimal RTSP server: OPTIONS, DESCRIBE, SETUP, PLAY, TEARDOWN."""

    def __init__(self) -> None:
        super().__init__(name="stub-rtsp", daemon=True)
        self.server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server.bind(("127.0.0.1", RTSP_PORT))
        self.server.listen(1)
        self.server.settimeout(0.2)
        self.stop_event = threading.Event()
        self.methods: list[str] = []
        self.session = "12345678"

    def run(self) -> None:
        while not self.stop_event.is_set():
            try:
                conn, _addr = self.server.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            self._handle(conn)

    def _read_request(self, conn: socket.socket):
        buf = b""
        while b"\r\n\r\n" not in buf:
            try:
                chunk = conn.recv(4096)
            except OSError:
                return None
            if not chunk:
                return None
            buf += chunk
        head, _, _ = buf.partition(b"\r\n\r\n")
        lines = head.decode("ascii", "replace").split("\r\n")
        method = lines[0].split(" ")[0].upper()
        headers = {}
        for line in lines[1:]:
            if ":" in line:
                name, value = line.split(":", 1)
                headers[name.strip().lower()] = value.strip()
        return method, headers

    def _respond(self, conn, cseq, extra="", body=b"") -> None:
        head = f"RTSP/1.0 200 OK\r\nCSeq: {cseq}\r\n{extra}"
        if body:
            head += f"Content-Length: {len(body)}\r\n"
        head += "\r\n"
        conn.sendall(head.encode("ascii") + body)

    def _handle(self, conn: socket.socket) -> None:
        conn.settimeout(5)
        try:
            while not self.stop_event.is_set():
                parsed = self._read_request(conn)
                if parsed is None:
                    return
                method, headers = parsed
                self.methods.append(method)
                cseq = headers.get("cseq", "0")
                if method == "OPTIONS":
                    self._respond(
                        conn, cseq,
                        "Public: OPTIONS, DESCRIBE, SETUP, PLAY, TEARDOWN\r\n",
                    )
                elif method == "DESCRIBE":
                    body = SDP_BODY.encode("ascii")
                    self._respond(
                        conn, cseq,
                        "Content-Type: application/sdp\r\n"
                        "Content-Base: rtsp://127.0.0.1:8554/au:scanner.au/\r\n",
                        body,
                    )
                elif method == "SETUP":
                    transport = headers.get("transport", "")
                    client_port = 0
                    for part in transport.split(";"):
                        part = part.strip()
                        if part.startswith("client_port="):
                            client_port = int(part.split("=")[1].split("-")[0])
                    self._respond(
                        conn, cseq,
                        f"Session: {self.session}\r\n"
                        f"Transport: RTP/AVP;unicast;client_port={client_port};"
                        f"server_port=50002;source=127.0.0.1\r\n",
                    )
                elif method in ("PLAY", "GET_PARAMETER"):
                    self._respond(conn, cseq, f"Session: {self.session}\r\n")
                elif method == "TEARDOWN":
                    self._respond(conn, cseq, f"Session: {self.session}\r\n")
                    return
                else:
                    self._respond(conn, cseq)
        except OSError:
            return
        finally:
            try:
                conn.close()
            except OSError:
                pass

    def stop(self) -> None:
        self.stop_event.set()
        self.server.close()


# ---------------------------------------------------------------------------
# Test driver
# ---------------------------------------------------------------------------

def wait_for_bridge(timeout: float = 20.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(
                f"http://127.0.0.1:{BRIDGE_PORT}/", timeout=2
            ) as resp:
                if resp.status == 200:
                    return True
        except OSError:
            time.sleep(0.25)
    return False


def recv_type(ws, want: str, timeout: float = 10.0):
    """Read messages until one of the wanted type arrives (or timeout).

    The bridge also sends STS polls and log lines, so the wanted
    message is rarely the next one in the stream.
    """
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            msg = ws.recv(timeout=2)
        except Exception:
            continue
        if isinstance(msg, bytes):
            continue
        try:
            data = json.loads(msg)
        except ValueError:
            continue
        if data.get("type") == want:
            return data
    return None


def rtsp_handshake_check(rtsp_stub: StubRtspServer) -> None:
    """Real NetworkAudioTransport against the stub RTSP server (TCP)."""
    from sds200.network_audio import NetworkAudioTransport

    transport = NetworkAudioTransport("127.0.0.1", rtsp_port=RTSP_PORT)
    received: list[bytes] = []
    try:
        transport.start(lambda chunk: received.append(chunk.data))
        time.sleep(1.0)
    finally:
        transport.stop()
    seen = rtsp_stub.methods
    for step in ("OPTIONS", "DESCRIBE", "SETUP", "PLAY"):
        check(f"RTSP {step} completed", step in seen, str(seen))
    check("RTSP TEARDOWN sent on stop", "TEARDOWN" in seen, str(seen))


def websocket_check() -> None:
    from websockets.sync.client import connect as ws_connect

    with ws_connect(f"ws://127.0.0.1:{BRIDGE_PORT}/ws") as ws:
        ws.send(json.dumps({"type": "hello"}))
        state = recv_type(ws, "state", timeout=5)
        check("hello returns state", state is not None
              and state.get("connected") is False, str(state))

        ws.send(json.dumps({"type": "connect", "host": "127.0.0.1"}))
        connected = recv_type(ws, "connected", timeout=15)
        check(
            "connect reports SDS200 firmware 1.26.01",
            connected is not None
            and connected.get("model") == "SDS200"
            and connected.get("firmware") == "1.26.01",
            str(connected),
        )
        sts_msg = recv_type(ws, "sts", timeout=10)
        sts_raw = sts_msg.get("raw", "") if sts_msg else ""
        check(
            "STS poll forwards the raw status line",
            "TGID:7425" in sts_raw and "774.481250MHz" in sts_raw,
            sts_raw[:60],
        )

        ws.send(json.dumps({"type": "key", "code": "Y"}))
        ack = recv_type(ws, "key", timeout=5)
        check("key Y acknowledged",
              ack is not None and ack.get("ok") is True, str(ack))
        check("bridge sent KEY,Y,P to the scanner", "Y" in seen_keys,
              str(seen_keys))

        ws.send(json.dumps({"type": "vol", "value": 12}))
        recv_type(ws, "vol", timeout=5)
        ws.send(json.dumps({"type": "sql", "value": 3}))
        recv_type(ws, "sql", timeout=5)
        check("bridge set VOL 12 and SQL 3",
              "VOL,12" in seen_levels and "SQL,3" in seen_levels,
              str(seen_levels))

        ws.send(json.dumps({"type": "listen", "on": True}))
        listening = recv_type(ws, "listening", timeout=10)
        check("listen starts", listening is not None
              and listening.get("on") is True, str(listening))
        frames = []
        deadline = time.time() + 10
        while time.time() < deadline and len(frames) < 5:
            try:
                msg = ws.recv(timeout=2)
            except Exception:
                continue
            if isinstance(msg, bytes):
                frames.append(msg)
        check("audio frames arrive as binary PCM",
              len(frames) >= 5, f"{len(frames)} frames")
        ok_frames = bool(frames) and all(
            len(f) == 320 and any(b != 0 for b in f) for f in frames
        )
        check("PCM frames are 320 bytes with real samples",
              ok_frames,
              f"first frame {len(frames[0]) if frames else 0} bytes")

        ws.send(json.dumps({"type": "listen", "on": False}))
        stopped = recv_type(ws, "listening", timeout=5)
        check("listen stops", stopped is not None
              and stopped.get("on") is False, str(stopped))

        ws.send(json.dumps({"type": "disconnect"}))
        gone = recv_type(ws, "disconnected", timeout=5)
        check("disconnect acknowledged", gone is not None, str(gone))


def main() -> int:
    import bridge

    bridge.SDSScanner = FakeScanner
    bridge.NetworkAudioTransport = FakeAudioTransport

    rtsp_stub = StubRtspServer()
    rtsp_stub.start()
    try:
        rtsp_handshake_check(rtsp_stub)

        server_thread = threading.Thread(
            target=lambda: asyncio.run(
                bridge.run_server(
                    "127.0.0.1", BRIDGE_PORT, HERE / "web", RTSP_PORT
                )
            ),
            name="bridge-server",
            daemon=True,
        )
        server_thread.start()
        if not wait_for_bridge():
            check("bridge starts and serves the page", False, "no HTTP response")
            return 1
        with urllib.request.urlopen(
            f"http://127.0.0.1:{BRIDGE_PORT}/", timeout=5
        ) as resp:
            page = resp.read().decode("utf-8")
        check(
            "bridge serves the remote page",
            "SDS200 Network Remote" in page and "Scanner IP" in page,
        )
        websocket_check()
    finally:
        rtsp_stub.stop()

    failed = [r for r in results if not r[1]]
    print(f"\n{len(results) - len(failed)}/{len(results)} checks passed.")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
