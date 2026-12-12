#!/usr/bin/env python3
"""
Record REAL live traffic from the Bluesky social network (Jetstream firehose).

No installs needed: pure Python standard library.
Usage:
    python3 record_bluesky.py --minutes 15            # writes trace.jsonl
    python3 record_bluesky.py --minutes 15 --out my_trace.jsonl

Each line of the output is one real Bluesky event (post / like / repost / follow,
create or delete), exactly as Jetstream sent it.
"""
import argparse, base64, json, os, socket, ssl, struct, sys, time

r
COLLECTIONS = ["app.bsky.feed.post", "app.bsky.feed.like",
               "app.bsky.feed.repost", "app.bsky.graph.follow"]


def connect(host):
    path = "/subscribe?" + "&".join("wantedCollections=" + c for c in COLLECTIONS)
    raw = socket.create_connection((host, 443), timeout=30)
    ctx = ssl.create_default_context()
    s = ctx.wrap_socket(raw, server_hostname=host)
    key = base64.b64encode(os.urandom(16)).decode()
    req = (f"GET {path} HTTP/1.1\r\nHost: {host}\r\nUpgrade: websocket\r\n"
           f"Connection: Upgrade\r\nSec-WebSocket-Key: {key}\r\n"
           f"Sec-WebSocket-Version: 13\r\nUser-Agent: nezha-student-project\r\n\r\n")
    s.sendall(req.encode())
    resp = b""
    while b"\r\n\r\n" not in resp:
        chunk = s.recv(4096)
        if not chunk:
            raise ConnectionError("connection closed during handshake")
        resp += chunk
    head, rest = resp.split(b"\r\n\r\n", 1)
    if b" 101 " not in head.split(b"\r\n")[0]:
        raise ConnectionError("handshake failed: " + head.split(b"\r\n")[0].decode())
    return s, rest


class Reader:
    def __init__(self, sock, initial=b""):
        self.s, self.buf = sock, initial

    def read(self, n):
        while len(self.buf) < n:
            chunk = self.s.recv(65536)
            if not chunk:
                raise ConnectionError("connection closed")
            self.buf += chunk
        out, self.buf = self.buf[:n], self.buf[n:]
        return out


def send_frame(sock, opcode, payload=b""):
    mask = os.urandom(4)
    hdr = bytes([0x80 | opcode])
    n = len(payload)
    if n < 126:
        hdr += bytes([0x80 | n])
    elif n < 65536:
        hdr += bytes([0x80 | 126]) + struct.pack(">H", n)
    else:
        hdr += bytes([0x80 | 127]) + struct.pack(">Q", n)
    masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
    sock.sendall(hdr + mask + masked)


def frames(sock, initial):
    r = Reader(sock, initial)
    message, msg_op = b"", None
    while True:
        b0, b1 = r.read(2)
        fin, op = b0 & 0x80, b0 & 0x0F
        n = b1 & 0x7F
        if n == 126:
            n = struct.unpack(">H", r.read(2))[0]
        elif n == 127:
            n = struct.unpack(">Q", r.read(8))[0]
        if b1 & 0x80:
            m = r.read(4)
            payload = bytes(b ^ m[i % 4] for i, b in enumerate(r.read(n)))
        else:
            payload = r.read(n)
        if op == 0x9:                      # ping -> pong
            send_frame(sock, 0xA, payload)
            continue
        if op == 0x8:                      # close
            return
        if op in (0x1, 0x2):
            message, msg_op = payload, op
        elif op == 0x0:
            message += payload
        if fin and msg_op is not None:
            yield message
            message, msg_op = b"", None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--minutes", type=float, default=15)
    ap.add_argument("--max-events", type=int, default=400000)
    ap.add_argument("--out", default="trace.jsonl")
    args = ap.parse_args()

    deadline = time.time() + args.minutes * 60
    count, kinds = 0, {}
    print(f"Connecting to live Bluesky feed ({HOST}) ...")
    with open(args.out, "w") as f:
        while time.time() < deadline and count < args.max_events:
            try:
                sock, rest = connect(HOST)
                print("Connected. Recording real events... (Ctrl+C to stop early)")
                for msg in frames(sock, rest):
                    try:
                        ev = json.loads(msg)
                    except Exception:
                        continue
                    if ev.get("kind") != "commit":
                        continue
                    f.write(json.dumps(ev, separators=(",", ":")) + "\n")
                    count += 1
                    c = ev["commit"]
                    k = c.get("collection", "?").split(".")[-1] + ":" + c.get("operation", "?")
                    kinds[k] = kinds.get(k, 0) + 1
                    if count % 5000 == 0:
                        left = int(deadline - time.time())
                        print(f"  {count:>8} events recorded  ({left}s left)")
                    if time.time() >= deadline or count >= args.max_events:
                        break
                sock.close()
            except KeyboardInterrupt:
                break
            except Exception as e:
                print("  connection issue:", e, "- reconnecting in 3s")
                time.sleep(3)
    print(f"\nDone. {count} real events saved to {args.out}")
    for k, v in sorted(kinds.items(), key=lambda x: -x[1]):
        print(f"  {k:<22} {v}")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nStopped.")
