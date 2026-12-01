#!/usr/bin/env python3
"""SDS200 network remote bridge.

Runs on the user's own computer, on the same LAN as the radio. It talks
to the SDS200 over the network using the proven sds200 library (UDP
control on port 50536, RTSP audio on port 554) and serves the remote
page plus a WebSocket to the browser. A browser page alone cannot do
this: a page cannot speak raw UDP or RTSP, so this bridge is required.

Usage:
    python3 -m venv .venv
    .venv/bin/pip install -r requirements.txt
    .venv/bin/python bridge.py
    Open http://localhost:8765 in Chrome, Edge, or Opera.

The page is served on localhost only by default. Use --host 0.0.0.0
only if you understand that anyone on your LAN can then open the
remote. The radio's network protocol is unauthenticated and
unencrypted, so keep the radio on a trusted LAN and never expose
UDP port 50536 to the internet.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import queue
import signal
import sys
import threading
import time
from pathlib import Path

import websockets
from websockets.asyncio.server import serve as ws_serve
from websockets.datastructures import Headers
from websockets.http11 import Response

from sds200.audio_recording import decode_mulaw
from sds200.commands import GetFirmware, GetModel, GetStatus, PressFrontPanelKey
from sds200.discovery import discover_network_scanners
from sds200.front_panel_keys import FrontPanelKey
from sds200.network_audio import NetworkAudioTransport
from sds200.radio import SDSScanner

LOG = logging.getLogger("sds200-network-remote")

# One character on the page keypad to the library's typed front-panel
# key. These are the capture-proven codes from the SDS200 V1.02 spec
# (front_panel_keys.py) and the SDS150 PacketLogger capture: SYSTEM=A,
# DEPT=B, CHANNEL=C, REPLAY=Y, ZIP=Z, FUNCTION=F, ROTARY PUSH=^,
# MENU=M, ENTER/YES=E, digits, decimal point, AVOID=L, and the rotary
# left and right arrows. There is no SCAN or HOLD key in the spec's
# front-panel inventory, so this remote does not send KEY,S or KEY,H.
# V is the volume knob push and Q is the squelch knob push, not level
# setters, so they are never sent. Never use SYS=S, DEPT=D, or
# AVOID=A: those were early guesses and they are wrong.
KEY_MAP: dict[str, FrontPanelKey] = {
    "A": FrontPanelKey.SOFT_1,
    "B": FrontPanelKey.SOFT_2,
    "C": FrontPanelKey.SOFT_3,
    "M": FrontPanelKey.MENU,
    "F": FrontPanelKey.FUNCTION,
    "L": FrontPanelKey.AVOID,
    "Y": FrontPanelKey.REPLAY,
    "Z": FrontPanelKey.ZIP,
    "E": FrontPanelKey.ENTER_YES,
    ".": FrontPanelKey.DOT_NO,
    "^": FrontPanelKey.ROTARY_PUSH,
    "<": FrontPanelKey.ROTARY_LEFT,
    ">": FrontPanelKey.ROTARY_RIGHT,
    "0": FrontPanelKey.DIGIT_0,
    "1": FrontPanelKey.DIGIT_1,
    "2": FrontPanelKey.DIGIT_2,
    "3": FrontPanelKey.DIGIT_3,
    "4": FrontPanelKey.DIGIT_4,
    "5": FrontPanelKey.DIGIT_5,
    "6": FrontPanelKey.DIGIT_6,
    "7": FrontPanelKey.DIGIT_7,
    "8": FrontPanelKey.DIGIT_8,
    "9": FrontPanelKey.DIGIT_9,
}

VOL_MIN, VOL_MAX = 0, 29
SQL_MIN, SQL_MAX = 0, 19
STS_POLL_SECONDS = 0.8
MAX_STS_FAILURES = 3


def clamp(value: int, low: int, high: int) -> int:
    return max(low, min(high, value))


class Bridge:
    """Owns the scanner and audio transport on one worker thread.

    The browser talks to this object only through two queues, so the
    blocking sds200 calls never run on the asyncio event loop.
    """

    def __init__(self, rtsp_port: int = 554) -> None:
        self.rtsp_port = rtsp_port
        self.cmd_queue: queue.Queue[dict] = queue.Queue()
        self.out_queue: queue.Queue[dict] = queue.Queue()
        # Live audio: bounded, drop-oldest. A late frame is useless,
        # and an unbounded queue would grow forever if the browser
        # stops reading.
        self.audio_queue: queue.Queue[bytes] = queue.Queue(maxsize=50)
        self.stop_event = threading.Event()
        self.thread = threading.Thread(
            target=self._worker, name="sds200-worker", daemon=True
        )
        self.scanner: SDSScanner | None = None
        self.audio: NetworkAudioTransport | None = None
        self.host: str | None = None
        self.connected = False
        self.listening = False
        self.model: str = ""
        self.firmware: str = ""
        self.vol: int = 10
        self.sql: int = 2

    def start(self) -> None:
        self.thread.start()

    def stop(self) -> None:
        self.stop_event.set()
        self._close_audio()
        self._close_scanner()
        self.thread.join(timeout=5)

    def state_message(self) -> dict:
        """Current state, sent when a browser (re)connects."""
        return {
            "type": "state",
            "connected": self.connected,
            "host": self.host or "",
            "model": self.model,
            "firmware": self.firmware,
            "vol": self.vol,
            "sql": self.sql,
            "listening": self.listening,
        }

    # -- outbound helpers -------------------------------------------------

    def _send(self, message: dict) -> None:
        self.out_queue.put(message)

    def _log(self, line: str) -> None:
        LOG.info("%s", line)
        self._send({"type": "log", "line": line})

    def _error(self, message: str) -> None:
        LOG.warning("%s", message)
        self._send({"type": "error", "message": message})

    # -- scanner lifecycle ------------------------------------------------

    def _close_audio(self) -> None:
        audio, self.audio = self.audio, None
        self.listening = False
        if audio is not None:
            try:
                audio.stop()
            except Exception:  # noqa: BLE001 - teardown must not raise
                LOG.exception("stopping audio transport failed")

    def _close_scanner(self) -> None:
        self._close_audio()
        scanner, self.scanner = self.scanner, None
        self.connected = False
        self.host = None
        self.model = ""
        self.firmware = ""
        if scanner is not None:
            try:
                scanner.close()
            except Exception:  # noqa: BLE001 - teardown must not raise
                LOG.exception("closing scanner failed")

    def _do_connect(self, host: str) -> None:
        host = host.strip()
        if not host:
            self._error("Enter the scanner IP address first.")
            return
        if self.connected:
            self._close_scanner()
        scanner = None
        try:
            scanner = SDSScanner.network(host)
            scanner.connect()
            model = str(scanner.execute(GetModel()))
            firmware = str(scanner.execute(GetFirmware()))
            volume = scanner.get_volume()
            squelch = scanner.get_squelch()
        except Exception as exc:  # noqa: BLE001 - report any failure
            self._error(f"Could not connect to {host}: {exc}")
            if scanner is not None:
                with _suppress():
                    scanner.close()
            return
        self.scanner = scanner
        self.host = host
        self.connected = True
        self.model = model
        self.firmware = firmware
        self.vol = volume
        self.sql = squelch
        self._log(f"Connected: {model} firmware {firmware} at {host}.")
        self._send(
            {
                "type": "connected",
                "host": host,
                "model": model,
                "firmware": firmware,
                "vol": volume,
                "sql": squelch,
            }
        )

    def _do_key(self, code: str) -> None:
        if not self.connected or self.scanner is None:
            self._error("Connect to the radio first.")
            return
        key = KEY_MAP.get(code)
        if key is None:
            self._error(f"Unknown key code: {code!r}.")
            return
        try:
            self.scanner.execute(PressFrontPanelKey(key))
        except Exception as exc:  # noqa: BLE001 - report any failure
            self._error(f"Key {code} failed: {exc}")
            return
        self._send({"type": "key", "code": code, "ok": True})

    def _do_volume(self, value: int) -> None:
        if not self.connected or self.scanner is None:
            self._error("Connect to the radio first.")
            return
        level = clamp(int(value), VOL_MIN, VOL_MAX)
        try:
            self.scanner.set_volume(level)
        except Exception as exc:  # noqa: BLE001 - report any failure
            self._error(f"Volume {level} failed: {exc}")
            return
        self.vol = level
        self._send({"type": "vol", "value": level})

    def _do_squelch(self, value: int) -> None:
        if not self.connected or self.scanner is None:
            self._error("Connect to the radio first.")
            return
        level = clamp(int(value), SQL_MIN, SQL_MAX)
        try:
            self.scanner.set_squelch(level)
        except Exception as exc:  # noqa: BLE001 - report any failure
            self._error(f"Squelch {level} failed: {exc}")
            return
        self.sql = level
        self._send({"type": "sql", "value": level})

    def _do_listen(self, on: bool) -> None:
        if on:
            if self.listening:
                self._send({"type": "listening", "on": True})
                return
            if not self.connected or self.host is None:
                self._error("Connect to the radio first, then listen.")
                return
            try:
                audio = NetworkAudioTransport(
                    self.host, rtsp_port=self.rtsp_port
                )
                audio.start(self._on_audio_chunk)
            except Exception as exc:  # noqa: BLE001 - report any failure
                self._error(f"Could not start audio: {exc}")
                return
            self.audio = audio
            self.listening = True
            self._log("Listening: live audio from the radio.")
            self._send({"type": "listening", "on": True})
        else:
            self._close_audio()
            self._log("Audio stopped.")
            self._send({"type": "listening", "on": False})

    def _on_audio_chunk(self, chunk) -> None:
        """Called on the audio transport's receiver thread."""
        try:
            pcm = decode_mulaw(chunk.data)
        except Exception:  # noqa: BLE001 - one bad packet must not kill audio
            LOG.exception("decoding audio chunk failed")
            return
        try:
            self.audio_queue.put_nowait(pcm)
        except queue.Full:
            try:
                self.audio_queue.get_nowait()
            except queue.Empty:
                pass
            try:
                self.audio_queue.put_nowait(pcm)
            except queue.Full:
                pass

    def _do_discover(self) -> None:
        try:
            found = discover_network_scanners()
        except Exception as exc:  # noqa: BLE001 - report any failure
            self._error(f"Discovery failed: {exc}")
            return
        scanners = [
            {
                "host": item.host,
                "model": str(item.model),
                "latency_ms": round(item.latency_ms, 1),
            }
            for item in found
        ]
        self._log(f"Discovery found {len(scanners)} scanner(s).")
        self._send({"type": "discovered", "scanners": scanners})

    # -- worker thread ----------------------------------------------------

    def _worker(self) -> None:
        failures = 0
        next_poll = 0.0
        while not self.stop_event.is_set():
            try:
                cmd = self.cmd_queue.get(timeout=0.05)
            except queue.Empty:
                cmd = None
            if cmd is not None:
                kind = cmd.get("type")
                try:
                    if kind == "hello":
                        self._send(self.state_message())
                    elif kind == "connect":
                        self._do_connect(str(cmd.get("host", "")))
                    elif kind == "disconnect":
                        self._close_scanner()
                        self._send({"type": "disconnected"})
                    elif kind == "key":
                        self._do_key(str(cmd.get("code", "")))
                    elif kind == "vol":
                        self._do_volume(int(cmd.get("value", 0)))
                    elif kind == "sql":
                        self._do_squelch(int(cmd.get("value", 0)))
                    elif kind == "listen":
                        self._do_listen(bool(cmd.get("on")))
                    elif kind == "discover":
                        self._do_discover()
                    else:
                        self._error(f"Unknown command: {kind!r}.")
                except (ValueError, TypeError) as exc:
                    self._error(f"Bad command {cmd!r}: {exc}")
                failures = 0
                next_poll = time.monotonic()
            if self.connected and self.scanner is not None:
                now = time.monotonic()
                if now >= next_poll:
                    next_poll = now + STS_POLL_SECONDS
                    try:
                        status = self.scanner.execute(GetStatus())
                        self._send({"type": "sts", "raw": status.packet.raw})
                        failures = 0
                    except Exception as exc:  # noqa: BLE001 - keep polling
                        failures += 1
                        LOG.warning("STS poll failed (%d): %s", failures, exc)
                        if failures >= MAX_STS_FAILURES:
                            self._log("Lost contact with the radio.")
                            self._close_scanner()
                            self._send({"type": "disconnected"})
                            failures = 0


class _suppress:
    """Tiny context manager so teardown never raises."""

    def __enter__(self) -> None:
        return None

    def __exit__(self, *exc) -> bool:
        return True


def build_process_request(web_dir: Path):
    """Serve the remote page over plain HTTP on the same port."""

    index = (web_dir / "index.html").read_bytes()

    async def process_request(connection, request):
        if request.path in ("/", "/index.html"):
            return Response(
                200,
                "OK",
                Headers([("Content-Type", "text/html; charset=utf-8")]),
                index,
            )
        if request.path == "/ws":
            return None  # let the WebSocket handshake through
        return Response(
            404,
            "Not Found",
            Headers([("Content-Type", "text/plain")]),
            b"Not found.\n",
        )

    return process_request


async def websocket_handler(websocket, bridge: Bridge, clients: set) -> None:
    clients.add(websocket)
    try:
        async for message in websocket:
            try:
                data = json.loads(message)
            except (TypeError, ValueError):
                continue
            if not isinstance(data, dict):
                continue
            bridge.cmd_queue.put(data)
    except websockets.ConnectionClosed:
        pass
    finally:
        clients.discard(websocket)


async def broadcast_loop(bridge: Bridge, clients: set) -> None:
    """Drain the bridge queues and send everything to every browser."""
    while True:
        sent = False
        try:
            while True:
                message = bridge.out_queue.get_nowait()
                payload = json.dumps(message)
                for ws in list(clients):
                    try:
                        await ws.send(payload)
                    except websockets.ConnectionClosed:
                        clients.discard(ws)
                sent = True
        except queue.Empty:
            pass
        try:
            while True:
                pcm = bridge.audio_queue.get_nowait()
                for ws in list(clients):
                    try:
                        await ws.send(pcm)
                    except websockets.ConnectionClosed:
                        clients.discard(ws)
                sent = True
        except queue.Empty:
            pass
        if not sent:
            await asyncio.sleep(0.005)


async def run_server(host: str, port: int, web_dir: Path, rtsp_port: int) -> None:
    bridge = Bridge(rtsp_port=rtsp_port)
    bridge.start()
    clients: set = set()

    async def handler(websocket):
        await websocket_handler(websocket, bridge, clients)

    loop = asyncio.get_running_loop()
    stop = asyncio.Event()

    def _signal(*_args) -> None:
        stop.set()

    for name in ("SIGINT", "SIGTERM"):
        try:
            loop.add_signal_handler(getattr(signal, name), _signal)
        except (AttributeError, NotImplementedError, RuntimeError, ValueError):
            # No signal handling in a non-main thread or on this platform.
            pass

    async with ws_serve(
        handler,
        host,
        port,
        process_request=build_process_request(web_dir),
    ):
        LOG.info("SDS200 network remote at http://%s:%d", host, port)
        LOG.info("Open that address in Chrome, Edge, or Opera.")
        broadcaster = asyncio.create_task(broadcast_loop(bridge, clients))
        try:
            await stop.wait()
        finally:
            broadcaster.cancel()
            bridge.stop()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="SDS200 network remote bridge (page + WebSocket)."
    )
    parser.add_argument("--host", default="127.0.0.1",
                        help="Address to serve on (default: 127.0.0.1).")
    parser.add_argument("--port", type=int, default=8765,
                        help="Port to serve on (default: 8765).")
    parser.add_argument("--rtsp-port", type=int, default=554,
                        help="SDS200 RTSP port (default: 554).")
    parser.add_argument("--web-dir", default=None,
                        help="Folder holding index.html (default: web/ next to bridge.py).")
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        datefmt="%H:%M:%S",
    )
    base = Path(__file__).resolve().parent
    web_dir = Path(args.web_dir) if args.web_dir else base / "web"
    if not (web_dir / "index.html").is_file():
        print(f"No index.html in {web_dir}.", file=sys.stderr)
        return 2
    try:
        asyncio.run(run_server(args.host, args.port, web_dir, args.rtsp_port))
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
