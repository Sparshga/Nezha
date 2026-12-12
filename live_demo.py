#!/usr/bin/env python3
"""
LIVE DEMO: real Bluesky traffic flows into two stores side by side:
    left  = Nezha baseline
    right = Nezha + our three improvements (threshold, garbage-aware GC, recent cache)
Open http://localhost:8080 in a browser to see the live dashboard.

Usage:
    python3 live_demo.py                      # live feed from Bluesky (needs internet)
    python3 live_demo.py --replay trace.jsonl # fallback: replay a recorded trace
"""
import argparse, json, os, shutil, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from store import Store
from record_bluesky import HOST, connect, frames
from run_experiments import T_BYTES, CACHE_ENTRIES, GC_RATIO, post_key_from_uri

LOCK = threading.Lock()
GC_BYTES = 2 << 20      # small trigger so cleanup happens during a short demo
STATE = {"events": 0, "start": time.time(), "recent": [], "source": "", "status": "starting",
         "last_event_us": 0, "logged": 0, "log_file": ""}
HOSTS = ["jetstream2.us-east.bsky.network", "jetstream1.us-east.bsky.network",
         "jetstream1.us-west.bsky.network", "jetstream2.us-west.bsky.network"]


class Side:
    def __init__(self, name, path, **cfg):
        shutil.rmtree(path, ignore_errors=True)
        self.name = name
        self.s = Store(path, gc_size_limit=GC_BYTES, gc_min_bytes=GC_BYTES, gc_garbage_ratio=GC_RATIO, **cfg)
        self.user_bytes = 0
        self.reads = 0
        self.acc = 0

    def apply(self, op, key, val):
        if op == "put":
            self.s.put(key, val)
            self.user_bytes += len(key) + len(val)
        elif op == "del":
            self.s.delete(key)
            self.user_bytes += len(key)
        else:
            v, a = self.s.get(key)
            if v is not None:
                self.reads += 1
                self.acc += a

    def stats(self):
        c = self.s.c
        written = (c.get("vlog_bytes", 0) + c.get("lsm_wal_bytes", 0) + c.get("lsm_flush_bytes", 0)
                   + c.get("lsm_compaction_bytes", 0) + c.get("gc_rewrite_bytes", 0))
        h, m = c.get("cache_hits", 0), c.get("cache_misses", 0)
        live = self.s.live_bytes()
        return {
            "name": self.name,
            "written_mb": round(written / 1e6, 2),
            "write_amp": round(written / max(1, self.user_bytes), 2),
            "acc_per_read": round(self.acc / self.reads, 2) if self.reads else 0,
            "cache_hit": round(100 * h / (h + m), 1) if (h + m) else None,
            "gc_runs": c.get("gc_runs", 0),
            "gc_rewritten_mb": round(c.get("gc_rewrite_bytes", 0) / 1e6, 2),
            "garbage_pct": round(100 * self.s.dead / max(1, self.s.vlog_total), 1),
            "space_amp": round(self.s.disk_bytes() / max(1, live), 2),
        }


SIDES = []


def event_to_ops(ev):
    c = ev.get("commit") or {}
    coll, op, rkey = c.get("collection"), c.get("operation"), c.get("rkey")
    if not coll or not rkey:
        return []
    key = f"{ev.get('did')}/{coll}/{rkey}"
    if op in ("create", "update"):
        rec = c.get("record") or {}
        out = [("put", key, json.dumps(rec, separators=(",", ":")).encode())]
        tgt = None
        if coll in ("app.bsky.feed.like", "app.bsky.feed.repost"):
            tgt = post_key_from_uri((rec.get("subject") or {}).get("uri"))
        elif coll == "app.bsky.feed.post":
            tgt = post_key_from_uri(((rec.get("reply") or {}).get("parent") or {}).get("uri"))
        if tgt:
            out.append(("get", tgt, None))
        return out
    if op == "delete":
        return [("del", key, None)]
    return []


def feed(ev):
    ops = event_to_ops(ev)
    if not ops:
        return
    c = ev["commit"]
    label = c["collection"].split(".")[-1] + " " + c["operation"]
    size = len(ops[0][2]) if ops[0][0] == "put" else 0
    with LOCK:
        for side in SIDES:
            for op in ops:
                side.apply(*op)
        STATE["events"] += 1
        STATE["last_event_us"] = ev.get("time_us") or 0
        STATE["recent"] = ([f"{time.strftime('%H:%M:%S')}  {label} ({size} B)"] + STATE["recent"])[:12]


def live_loop(log_path):
    STATE["source"] = "LIVE Bluesky feed"
    STATE["log_file"] = log_path
    logf = open(log_path, "a", buffering=1)
    i = 0
    while True:
        host = HOSTS[i % len(HOSTS)]
        try:
            STATE["status"] = f"connecting to {host} ..."
            print(f"[{time.strftime('%H:%M:%S')}] Connecting to {host} ...", flush=True)
            sock, rest = connect(host)
            STATE["status"] = f"connected to {host} at {time.strftime('%H:%M:%S')}"
            print(f"[{time.strftime('%H:%M:%S')}] Connected. Live events are arriving; logging to {log_path}", flush=True)
            for msg in frames(sock, rest):
                try:
                    ev = json.loads(msg)
                except Exception:
                    continue
                if ev.get("kind") == "commit":
                    logf.write(json.dumps({"received_at": time.strftime("%Y-%m-%d %H:%M:%S"), "event": ev},
                                          separators=(",", ":")) + "\n")
                    STATE["logged"] += 1
                    feed(ev)
            raise ConnectionError("server closed the connection")
        except Exception as e:
            STATE["status"] = f"reconnecting ({host}: {e})"
            print(f"[{time.strftime('%H:%M:%S')}] Problem with {host}: {e}. Trying the next server in 2 s ...", flush=True)
            i += 1
            time.sleep(2)


def heartbeat():
    last = 0
    while True:
        time.sleep(2)
        with LOCK:
            n, recent, lu = STATE["events"], STATE["recent"], STATE["last_event_us"]
        latest = recent[0].split("  ", 1)[-1] if recent else "-"
        if not lu:
            when = "waiting for the first event"
        elif STATE["status"] == "replaying":
            when = "replaying an event recorded at " + time.strftime("%d %b %H:%M:%S", time.localtime(lu / 1e6))
        else:
            when = f"happened on Bluesky {max(0.0, time.time() - lu / 1e6):.1f} s ago"
        print(f"[{time.strftime('%H:%M:%S')}] events: {n:,} (+{n - last} in 2 s) | latest: {latest} | {when}",
              flush=True)
        last = n


def replay_loop(path, rate):
    STATE["source"] = f"Replay of recorded real trace ({os.path.basename(path)})"
    STATE["status"] = "replaying"
    while True:
        with open(path) as f:
            for line in f:
                try:
                    ev = json.loads(line)
                except Exception:
                    continue
                feed(ev)
                time.sleep(1.0 / rate)


PAGE = """<!doctype html><html><head><meta charset="utf-8"><title>Live demo</title>
<style>
body{font-family:-apple-system,Segoe UI,sans-serif;margin:24px;color:#1f1f1e;background:#fafaf7}
h1{font-size:22px;font-weight:500;margin:0 0 4px} .sub{color:#5f5e58;margin-bottom:18px}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:16px}
.card{background:#fff;border:1px solid #e3e2dc;border-radius:12px;padding:16px}
.card h2{font-size:17px;font-weight:500;margin:0 0 10px}
.base h2{color:#5f5e58} .ours h2{color:#0f6e56}
table{width:100%;border-collapse:collapse} td{padding:6px 0;border-bottom:1px solid #f0efe9}
td.v{text-align:right;font-variant-numeric:tabular-nums;font-weight:500}
.top{display:flex;gap:24px;margin-bottom:16px} .k{font-size:28px;font-weight:500}
.feed{font-family:ui-monospace,monospace;font-size:13px;color:#5f5e58;line-height:1.6}
</style></head><body>
<h1>Real social-media traffic → Nezha vs Nezha + our improvements</h1>
<div class="sub" id="src"></div><div class="sub" id="proof"></div>
<div class="top"><div><div class="k" id="ev">0</div>events stored</div>
<div><div class="k" id="rate">0</div>events / second</div></div>
<div class="grid"><div class="card base" id="b"></div><div class="card ours" id="o"></div></div>
<div class="card" style="margin-top:16px"><h2 style="font-size:15px;font-weight:500;margin:0 0 6px">Latest real events (type and size only)</h2><div class="feed" id="feed"></div></div>
<script>
const rows=[["Disk data written (MB)","written_mb"],["Write amplification (×)","write_amp"],
["Disk accesses per read","acc_per_read"],["Cache hit rate (%)","cache_hit"],
["Cleanup (GC) runs","gc_runs"],["Data rewritten by cleanup (MB)","gc_rewritten_mb"],
["Garbage in value log (%)","garbage_pct"],["Disk used ÷ live data (×)","space_amp"]];
function card(s){return "<h2>"+s.name+"</h2><table>"+rows.map(r=>"<tr><td>"+r[0]+"</td><td class='v'>"+(s[r[1]]===null?"off":s[r[1]])+"</td></tr>").join("")+"</table>";}
async function tick(){try{const d=await (await fetch("/stats")).json();
document.getElementById("src").textContent="Source: "+d.source+"  |  Status: "+d.status;
document.getElementById("proof").textContent=d.proof;
document.getElementById("ev").textContent=d.events.toLocaleString();
document.getElementById("rate").textContent=d.rate;
document.getElementById("b").innerHTML=card(d.sides[0]);document.getElementById("o").innerHTML=card(d.sides[1]);
document.getElementById("feed").innerHTML=d.recent.join("<br>");}catch(e){}}
setInterval(tick,1000);tick();
</script></body></html>"""


class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_GET(self):
        if self.path.startswith("/stats"):
            with LOCK:
                el = max(1e-6, time.time() - STATE["start"])
                body = json.dumps({"source": STATE["source"], "events": STATE["events"],
                                   "rate": round(STATE["events"] / el, 1), "recent": STATE["recent"],
                                   "status": STATE["status"],
                                   "proof": (f"Latest event happened on Bluesky {max(0.0, time.time() - STATE['last_event_us'] / 1e6):.1f} s ago"
                                             + (f"  |  {STATE['logged']:,} live events saved to {STATE['log_file']}" if STATE["log_file"] else "")
                                             if STATE["last_event_us"] and STATE["status"] != "replaying" else ""),
                                   "sides": [s.stats() for s in SIDES]}).encode()
            ctype = "application/json"
        else:
            body, ctype = PAGE.encode(), "text/html; charset=utf-8"
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--replay", help="recorded trace file to replay instead of the live feed")
    ap.add_argument("--rate", type=float, default=300, help="events per second when replaying")
    ap.add_argument("--port", type=int, default=8080)
    ap.add_argument("--log", default="live_log.jsonl", help="file where every live event is saved, as proof")
    args = ap.parse_args()
    SIDES.append(Side("Nezha baseline", "demo_data/baseline", threshold=0, cache_entries=0, gc_mode="size"))
    SIDES.append(Side("Nezha + our 3 improvements", "demo_data/ours", threshold=T_BYTES,
                      cache_entries=CACHE_ENTRIES, gc_mode="garbage"))
    t = threading.Thread(target=(lambda: replay_loop(args.replay, args.rate)) if args.replay
                         else (lambda: live_loop(args.log)), daemon=True)
    t.start()
    threading.Thread(target=heartbeat, daemon=True).start()
    print(f"Dashboard: http://localhost:{args.port}   (Ctrl+C to stop)")
    ThreadingHTTPServer(("0.0.0.0", args.port), H).serve_forever()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nStopped.")
