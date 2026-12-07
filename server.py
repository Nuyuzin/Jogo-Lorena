#!/usr/bin/env python3
"""
Servidor de salas do "Lutas Por Mulher" (relay WebSocket).
Sem dependências: só Python 3.8+.

    python3 server.py            # porta 8765 (ou a variável PORT)

Protocolo (JSON em texto):
  cliente -> {"t":"create"}                  servidor -> {"t":"created","code":"K7M2Q"}
  cliente -> {"t":"join","code":"K7M2Q"}    servidor -> {"t":"joined"}  (para o convidado)
                                                          {"t":"peer_joined"} (para o anfitrião)
                                                          {"t":"error","msg":"..."}
  cliente -> {"t":"msg","d":{...}}           servidor -> {"t":"msg","d":{...}} (para o outro)
  quando alguém sai:                         servidor -> {"t":"peer_left"} (para o que ficou)
"""
import asyncio, base64, hashlib, json, os, random, struct, time

GUID = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"   # sem O/0/I/1 para evitar confusão
CODE_LEN = 5
MAX_FRAME = 64 * 1024
rooms = {}   # code -> {"host": Client, "guest": Client|None}


class Client:
    def __init__(self, reader, writer):
        self.r, self.w = reader, writer
        self.room = None
        self.role = None
        self.last = time.time()

    async def send_text(self, text):
        data = text.encode()
        n = len(data)
        if n < 126:
            head = struct.pack("!BB", 0x81, n)
        elif n < 65536:
            head = struct.pack("!BBH", 0x81, 126, n)
        else:
            head = struct.pack("!BBQ", 0x81, 127, n)
        self.w.write(head + data)
        await self.w.drain()

    async def send_json(self, obj):
        try:
            await self.send_text(json.dumps(obj, separators=(",", ":")))
        except Exception:
            pass

    async def send_ctl(self, opcode, payload=b""):
        self.w.write(struct.pack("!BB", 0x80 | opcode, len(payload)) + payload)
        await self.w.drain()

    async def read_frame(self):
        """Retorna (opcode, payload). Junta fragmentos."""
        msg, first_op = b"", None
        while True:
            h = await self.r.readexactly(2)
            fin, op = h[0] & 0x80, h[0] & 0x0F
            masked, ln = h[1] & 0x80, h[1] & 0x7F
            if ln == 126:
                ln = struct.unpack("!H", await self.r.readexactly(2))[0]
            elif ln == 127:
                ln = struct.unpack("!Q", await self.r.readexactly(8))[0]
            if ln > MAX_FRAME:
                raise ValueError("frame grande demais")
            mask = await self.r.readexactly(4) if masked else b""
            payload = await self.r.readexactly(ln)
            if masked:
                payload = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
            if op >= 8:                       # controle (ping/pong/close)
                return op, payload
            if first_op is None:
                first_op = op
            msg += payload
            if fin:
                return first_op, msg


def new_code():
    for _ in range(1000):
        code = "".join(random.choice(ALPHABET) for _ in range(CODE_LEN))
        if code not in rooms:
            return code
    raise RuntimeError("sem códigos livres")


async def leave(c):
    room = rooms.get(c.room) if c.room else None
    if not room:
        return
    other = room["guest"] if c.role == "host" else room["host"]
    if c.role == "host":
        del rooms[c.room]                    # sala some quando o anfitrião sai
    else:
        room["guest"] = None                 # vaga reabre
    c.room = None
    if other:
        await other.send_json({"t": "peer_left"})
        if c.role == "host":
            other.room = None


async def handle_msg(c, m):
    t = m.get("t")
    if t == "create":
        await leave(c)
        code = new_code()
        rooms[code] = {"host": c, "guest": None}
        c.room, c.role = code, "host"
        await c.send_json({"t": "created", "code": code})
    elif t == "join":
        code = str(m.get("code", "")).strip().upper()
        room = rooms.get(code)
        if not room:
            await c.send_json({"t": "error", "msg": "Sala não encontrada"})
        elif room["guest"] is not None:
            await c.send_json({"t": "error", "msg": "Sala cheia"})
        else:
            await leave(c)
            room["guest"] = c
            c.room, c.role = code, "guest"
            await c.send_json({"t": "joined", "code": code})
            await room["host"].send_json({"t": "peer_joined"})
    elif t == "msg":
        room = rooms.get(c.room) if c.room else None
        if room:
            other = room["guest"] if c.role == "host" else room["host"]
            if other:
                await other.send_json({"t": "msg", "d": m.get("d")})
    elif t == "ping":
        await c.send_json({"t": "pong"})


async def handler(reader, writer):
    c = Client(reader, writer)
    try:
        raw = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 10)
        lines = raw.decode(errors="replace").split("\r\n")
        hdr = {}
        for ln in lines[1:]:
            if ":" in ln:
                k, v = ln.split(":", 1)
                hdr[k.strip().lower()] = v.strip()
        if hdr.get("upgrade", "").lower() != "websocket" or "sec-websocket-key" not in hdr:
            body = b"Lutas Por Mulher - servidor de salas OK\n"      # health check
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: %d\r\n"
                         b"Connection: close\r\n\r\n" % len(body) + body)
            await writer.drain()
            return
        acc = base64.b64encode(hashlib.sha1(hdr["sec-websocket-key"].encode() + GUID).digest())
        writer.write(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
                     b"Connection: Upgrade\r\nSec-WebSocket-Accept: " + acc + b"\r\n\r\n")
        await writer.drain()
        while True:
            op, payload = await asyncio.wait_for(c.read_frame(), 60)
            if op == 8:
                break
            if op == 9:
                await c.send_ctl(10, payload)
            elif op in (1, 2):
                try:
                    m = json.loads(payload.decode())
                    if isinstance(m, dict):
                        await handle_msg(c, m)
                except (ValueError, UnicodeDecodeError):
                    pass
    except (asyncio.IncompleteReadError, asyncio.TimeoutError, ConnectionError, ValueError, OSError):
        pass
    finally:
        await leave(c)
        try:
            writer.close()
        except Exception:
            pass


async def main():
    port = int(os.environ.get("PORT", "8765"))
    srv = await asyncio.start_server(handler, "0.0.0.0", port)
    print(f"Servidor de salas rodando na porta {port}  (ws://SEU-IP:{port})")
    async with srv:
        await srv.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
