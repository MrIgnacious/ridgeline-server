#!/usr/bin/env python3
"""Ridgeline multiplayer relay.

A small WebSocket server with no dependencies beyond the Python standard library (3.9+).
Riders join a room by its code; the server gives each rider an id and passes every
rider's state on to the others in the same room. It keeps no game logic and no data.

Run locally:   python3 ridgeline_relay.py            (listens on port 8765)
On a host:     it listens on $PORT if that is set (Render, Fly.io, Railway and similar).

Messages are JSON text frames:
  client -> server  {"t":"join","room":"ABCD","name":"Avi","coat":[r,g,b],"board":0}
  server -> client  {"t":"welcome","id":3,"peers":[{"id":1,"name":...,"coat":...,"board":...}]}
  server -> others  {"t":"joined","id":3,"name":...,"coat":...,"board":...}
  client -> server  {"t":"s", ...state...}       relayed to the room as {"t":"s","i":3, ...}
  client -> server  {"t":"e", ...event...}       relayed the same way (tricks, chat)
  server -> others  {"t":"left","id":3}
A plain HTTP GET serves the web build from ./web if it is there, else answers "Ridgeline relay OK".
"""
import asyncio
import base64
import hashlib
import json
import os
import struct
import time

MAX_ROOM = 16
MAX_FRAME = 16 * 1024
GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

rooms = {}       # code -> {id: Rider}
next_id = 1


class Rider:
    def __init__(self, writer):
        self.writer = writer
        self.id = 0
        self.room = None
        self.info = {}
        self.last = time.monotonic()


async def read_frame(reader):
    """Returns (opcode, payload) for one complete client frame."""
    head = await reader.readexactly(2)
    fin_op, mask_len = head
    opcode = fin_op & 0x0F
    length = mask_len & 0x7F
    if length == 126:
        length = struct.unpack(">H", await reader.readexactly(2))[0]
    elif length == 127:
        length = struct.unpack(">Q", await reader.readexactly(8))[0]
    if length > MAX_FRAME:
        raise ValueError("frame too large")
    mask = await reader.readexactly(4) if mask_len & 0x80 else b"\0\0\0\0"
    data = bytearray(await reader.readexactly(length))
    for i in range(length):
        data[i] ^= mask[i & 3]
    return opcode, bytes(data)


def frame(opcode, payload):
    n = len(payload)
    if n < 126:
        head = struct.pack(">BB", 0x80 | opcode, n)
    elif n < 65536:
        head = struct.pack(">BBH", 0x80 | opcode, 126, n)
    else:
        head = struct.pack(">BBQ", 0x80 | opcode, 127, n)
    return head + payload


def send(rider, message):
    try:
        rider.writer.write(frame(1, json.dumps(message, separators=(",", ":")).encode()))
    except Exception:
        pass


def broadcast(room, message, skip=None):
    for other in list(rooms.get(room, {}).values()):
        if other is not skip:
            send(other, message)


async def handshake(reader, writer):
    """Reads the HTTP request. Returns True after a WebSocket upgrade, False for plain HTTP."""
    request = await reader.readuntil(b"\r\n\r\n")
    lines = request.decode("latin-1").split("\r\n")
    headers = {}
    for line in lines[1:]:
        if ":" in line:
            k, v = line.split(":", 1)
            headers[k.strip().lower()] = v.strip()
    key = headers.get("sec-websocket-key")
    if not key or "websocket" not in headers.get("upgrade", "").lower():
        path = lines[0].split(" ")[1] if len(lines[0].split(" ")) > 1 else "/"
        await serve_file(writer, path.split("?")[0])
        return False
    accept = base64.b64encode(hashlib.sha1((key + GUID).encode()).digest()).decode()
    writer.write(("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                  f"Sec-WebSocket-Accept: {accept}\r\n\r\n").encode())
    await writer.drain()
    return True


WEB = os.environ.get("RIDGELINE_WEB", os.path.join(os.path.dirname(os.path.abspath(__file__)), "web"))
TYPES = {".html": "text/html", ".js": "application/javascript", ".css": "text/css", ".png": "image/png",
         ".ico": "image/x-icon", ".json": "application/json", ".wasm": "application/wasm"}


async def serve_file(writer, path):
    """Plain HTTP: serves the web build from ./web when it is there (so one host runs both the
    game page and the relay), otherwise answers a health check."""
    rel = os.path.normpath(path.lstrip("/") or "index.html")
    full = os.path.join(WEB, rel)
    if rel.startswith("..") or not os.path.isfile(full) or not os.path.isdir(WEB):
        body = b"Ridgeline relay OK\n"
        writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: %d\r\n"
                     b"Access-Control-Allow-Origin: *\r\nConnection: close\r\n\r\n" % len(body) + body)
        await writer.drain()
        return
    ext = os.path.splitext(full)[1]
    kind = TYPES.get(ext, "application/octet-stream")
    if full.endswith(".wasm.unityweb"):
        kind = "application/wasm"
    size = os.path.getsize(full)
    writer.write(("HTTP/1.1 200 OK\r\nContent-Type: %s\r\nContent-Length: %d\r\nCache-Control: %s\r\n"
                  "Connection: close\r\n\r\n" % (kind, size, "no-cache" if ext == ".html" else "max-age=3600")).encode())
    with open(full, "rb") as f:
        while True:
            chunk = f.read(1 << 20)
            if not chunk:
                break
            writer.write(chunk)
            await writer.drain()


def clean_room(code):
    code = "".join(ch for ch in str(code).upper() if ch.isalnum())[:8]
    return code or "OPEN"


async def serve(reader, writer):
    global next_id
    rider = Rider(writer)
    try:
        if not await asyncio.wait_for(handshake(reader, writer), 10):
            return
        while True:
            opcode, data = await asyncio.wait_for(read_frame(reader), 60)
            rider.last = time.monotonic()
            if opcode == 8:            # close
                break
            if opcode == 9:            # ping -> pong
                writer.write(frame(10, data))
                continue
            if opcode != 1:
                continue
            try:
                msg = json.loads(data)
            except ValueError:
                continue
            kind = msg.get("t")
            if kind == "join" and rider.room is None:
                code = clean_room(msg.get("room"))
                room = rooms.setdefault(code, {})
                if len(room) >= MAX_ROOM:
                    send(rider, {"t": "full"})
                    break
                rider.id, next_id = next_id, next_id + 1
                rider.room = code
                rider.info = {"id": rider.id, "name": str(msg.get("name", "Rider"))[:20],
                              "coat": msg.get("coat", [0.8, 0.1, 0.1])[:3], "board": 1 if msg.get("board") else 0}
                send(rider, {"t": "welcome", "id": rider.id, "room": code,
                             "peers": [o.info for o in room.values()]})
                room[rider.id] = rider
                broadcast(code, dict(rider.info, t="joined"), skip=rider)
            elif kind in ("s", "e") and rider.room:
                msg["i"] = rider.id
                broadcast(rider.room, msg, skip=rider)
            await writer.drain()
    except (asyncio.IncompleteReadError, asyncio.TimeoutError, ConnectionError, ValueError, asyncio.LimitOverrunError):
        pass
    finally:
        if rider.room and rider.id in rooms.get(rider.room, {}):
            del rooms[rider.room][rider.id]
            broadcast(rider.room, {"t": "left", "id": rider.id})
            if not rooms[rider.room]:
                del rooms[rider.room]
        try:
            writer.close()
        except Exception:
            pass


async def main():
    port = int(os.environ.get("PORT", "8765"))
    server = await asyncio.start_server(serve, "0.0.0.0", port)
    print(f"Ridgeline relay listening on port {port}", flush=True)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
