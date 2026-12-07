# Teste automático: dois clientes WebSocket brutos (stdlib) criam sala, entram e trocam mensagens.
import asyncio, base64, json, os, struct, subprocess, sys, time

async def ws_connect(port):
    r, w = await asyncio.open_connection("127.0.0.1", port)
    key = base64.b64encode(os.urandom(16)).decode()
    w.write(f"GET / HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n".encode())
    await w.drain()
    await r.readuntil(b"\r\n\r\n")
    return r, w

def send(w, obj):
    data = json.dumps(obj).encode(); mask = os.urandom(4)
    n = len(data)
    head = bytes([0x81, 0x80 | n]) if n < 126 else bytes([0x81, 0x80 | 126]) + struct.pack("!H", n)
    w.write(head + mask + bytes(b ^ mask[i % 4] for i, b in enumerate(data)))

async def recv(r):
    h = await asyncio.wait_for(r.readexactly(2), 3)
    ln = h[1] & 0x7F
    if ln == 126: ln = struct.unpack("!H", await r.readexactly(2))[0]
    return json.loads(await r.readexactly(ln))

async def main():
    p = subprocess.Popen([sys.executable, "server.py"], env={**os.environ, "PORT": "18765"})
    await asyncio.sleep(0.7)
    try:
        ra, wa = await ws_connect(18765); rb, wb = await ws_connect(18765); rc, wc = await ws_connect(18765)
        send(wa, {"t": "create"}); m = await recv(ra); print("A:", m); code = m["code"]
        assert len(code) == 5
        send(wb, {"t": "join", "code": "ZZZZZ"}); print("B:", await recv(rb))
        send(wb, {"t": "join", "code": code.lower()}); print("B:", await recv(rb)); print("A:", await recv(ra))
        send(wc, {"t": "join", "code": code}); print("C:", await recv(rc))   # sala cheia
        send(wa, {"t": "msg", "d": {"k": "hello", "v": [1, 2, 3]}}); print("B recebeu:", await recv(rb))
        send(wb, {"t": "msg", "d": {"k": "input", "m": -1}}); print("A recebeu:", await recv(ra))
        wb.close(); print("A:", await recv(ra))                               # peer_left
        # codigos unicos
        codes = set()
        for _ in range(30):
            r_, w_ = await ws_connect(18765); send(w_, {"t": "create"}); codes.add((await recv(r_))["code"])
        assert len(codes) == 30
        print("OK - todos os testes passaram")
    finally:
        p.terminate()

asyncio.run(main())
