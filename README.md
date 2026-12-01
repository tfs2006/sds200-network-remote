# SDS200 Network Remote

Control your Uniden SDS200 from your browser over your home network, with live audio in the page. SDS200 only.

## What it is

A small Python bridge program you run on your own computer, plus a web page it serves. The bridge talks to the radio over its Ethernet port using the proven [sds200](https://pypi.org/project/sds200/) library: control over UDP port 50536, and the radio's RTSP audio stream on port 554. The page shows the radio's display, has the full keypad, volume and squelch sliders, a Listen button for live audio, and a Record button that saves what you hear as a WAV file.

A browser page alone cannot do this. A page cannot speak raw UDP or RTSP, so the bridge is required.

## SDS200 only

The SDS100 has no Ethernet port and no network audio, so this remote cannot work with it. For the SDS100 and the SDS200 over a USB cable, use the USB remote instead.

## Setup

You need Python 3.11 or newer, on a computer on the same network as the radio. The radio's Ethernet port must be plugged in.

First, make a virtual environment and install the dependencies:

```
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
```

Then run the bridge:

```
.venv/bin/python bridge.py
```

Then open http://localhost:8765 in Chrome, Edge, or Opera on that same computer. Type the radio's IP address and click Connect to radio. If you do not know the address, click Find my scanner and the bridge will look for it on your network. Click Listen to hear the radio through the page.

Options:

```
.venv/bin/python bridge.py --help
```

The page is served on localhost only by default. Use `--host 0.0.0.0` only if you understand that anyone on your LAN can then open the remote.

## Keep it on a trusted home network

The radio's network protocol is unauthenticated and unencrypted. Anyone on your network who knows the radio's IP can control it. Keep the radio on a trusted home network and never expose UDP port 50536 to the internet.

## Audio

The radio streams 8 kHz mono audio, telephone quality. That is what the radio sends, so voices will sound like a phone call, not like a podcast. Recording saves 16-bit PCM WAV at 8 kHz mono.

## Honest limits

There is no SCAN or HOLD button. The SDS200 spec's front-panel key list has no SCAN or HOLD key, so this remote does not send them. There is no backlight key in the Uniden spec either, so it stays not mapped.

Live testing on a real SDS200 is still owed. The control and audio code comes from the sds200 library, which is hardware-validated on SDS200 firmware 1.26.01, but this bridge and page have not been tested on a real radio yet. If you try it, the author wants to hear whether the mirror fills, the keys work, and the audio plays.

## How it works

- `bridge.py` serves `web/index.html` and a WebSocket on one port (default 8765).
- The browser sends JSON commands over the WebSocket: connect, key, volume, squelch, listen, discover.
- The bridge runs the sds200 library on a worker thread: `SDSScanner.network(host)` for control, `GetStatus` polled every 0.8 seconds for the display mirror, `PressFrontPanelKey` for keys, `set_volume` (0 to 29) and `set_squelch` (0 to 19).
- Audio runs on the library's `NetworkAudioTransport`: the RTSP session is started when you click Listen and torn down when you stop. The bridge decodes the PCMU stream to 16-bit PCM and sends it to the browser as binary WebSocket frames, where the Web Audio API plays it at 8 kHz.
- Key codes are the capture-proven set: SYSTEM=A, DEPT=B, CHANNEL=C, REPLAY=Y, ZIP=Z, FUNCTION=F, ROTARY PUSH=^, MENU=M, E, digits 0-9, decimal point, AVOID=L, rotary left and right arrows. Q is the squelch knob push, not Replay, so it is never sent.

## License

AGPLv3. See LICENSE.
