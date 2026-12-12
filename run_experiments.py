#!/usr/bin/env python3
"""
Replay a REAL Bluesky trace through the Nezha-style store in five configurations
and measure everything.

Usage:
    python3 run_experiments.py trace.jsonl

Writes results/summary.csv, results/summary.md, results/results.json
(and charts in results/ if matplotlib is installed).

How real events become key-value operations:
  * create / update of a post, like, repost or follow  -> put(key, record JSON)
  * delete (unlike, deleted post, unfollow)             -> delete(key)
  * a like / repost of a post, or a reply to a post     -> get(that post)   (a real read:
    someone just looked at that post in order to interact with it)
"""
import json, os, shutil, statistics, sys, time
from store import Store

T_BYTES = 4096           # improvement 1: inline values smaller than 4 KB (picked by the sweep below)
CACHE_ENTRIES = 20000    # improvement 3: cache size (entries)
GC_RATIO = 0.5           # improvement 2: run GC when >= 50% of the value log is garbage

MODES = [
    ("Nezha baseline",  dict(threshold=0,       cache_entries=0,             gc_mode="size")),
    ("+ threshold",     dict(threshold=T_BYTES, cache_entries=0,             gc_mode="size")),
    ("+ garbage-aware GC", dict(threshold=0,    cache_entries=0,             gc_mode="garbage")),
    ("+ recent cache",  dict(threshold=0,       cache_entries=CACHE_ENTRIES, gc_mode="size")),
    ("All three",       dict(threshold=T_BYTES, cache_entries=CACHE_ENTRIES, gc_mode="garbage")),
]


def post_key_from_uri(uri):
    # at://did:plc:xyz/app.bsky.feed.post/rkey  ->  did:plc:xyz/app.bsky.feed.post/rkey
    if not uri or not uri.startswith("at://"):
        return None
    parts = uri[5:].split("/")
    if len(parts) != 3 or parts[1] != "app.bsky.feed.post":
        return None
    return "/".join(parts)


def load_ops(path):
    ops = []
    with open(path) as f:
        for line in f:
            try:
                ev = json.loads(line)
            except Exception:
                continue
            c = ev.get("commit") or {}
            coll, op, rkey = c.get("collection"), c.get("operation"), c.get("rkey")
            if not coll or not rkey:
                continue
            key = f"{ev.get('did')}/{coll}/{rkey}"
            if op in ("create", "update"):
                rec = c.get("record") or {}
                ops.append(("put", key, json.dumps(rec, separators=(",", ":")).encode()))
                target = None
                if coll in ("app.bsky.feed.like", "app.bsky.feed.repost"):
                    target = post_key_from_uri((rec.get("subject") or {}).get("uri"))
                elif coll == "app.bsky.feed.post":
                    target = post_key_from_uri(((rec.get("reply") or {}).get("parent") or {}).get("uri"))
                if target:
                    ops.append(("get", target, None))
            elif op == "delete":
                ops.append(("del", key, None))
    return ops


def pct(xs, p):
    if not xs:
        return 0.0
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(p / 100 * len(xs)))]


def run_mode(name, cfg, ops, gc_bytes, workdir):
    if os.path.exists(workdir):
        shutil.rmtree(workdir)
    s = Store(workdir, gc_size_limit=gc_bytes, gc_min_bytes=gc_bytes, gc_garbage_ratio=GC_RATIO, **cfg)
    put_lat, get_lat, get_acc = [], [], []
    user_bytes, found = 0, 0
    t_start = time.perf_counter()
    for kind, key, val in ops:
        t0 = time.perf_counter()
        if kind == "put":
            s.put(key, val)
            put_lat.append(time.perf_counter() - t0)
            user_bytes += len(key) + len(val)
        elif kind == "del":
            s.delete(key)
            put_lat.append(time.perf_counter() - t0)
            user_bytes += len(key)
        else:
            v, acc = s.get(key)
            dt = time.perf_counter() - t0
            if v is not None:                    # read of a post that exists in the store
                found += 1
                get_acc.append(acc)
                get_lat.append(dt)
    wall = time.perf_counter() - t_start
    c = s.c
    written = (c.get("vlog_bytes", 0) + c.get("lsm_wal_bytes", 0) + c.get("lsm_flush_bytes", 0)
               + c.get("lsm_compaction_bytes", 0) + c.get("gc_rewrite_bytes", 0))
    hits, misses = c.get("cache_hits", 0), c.get("cache_misses", 0)
    rewritten, reclaimed = c.get("gc_rewrite_bytes", 0), c.get("gc_reclaimed_bytes", 0)
    disk, live = s.disk_bytes(), s.live_bytes()
    r = {
        "mode": name,
        "ops": len(ops),
        "throughput_ops_s": round(len(ops) / wall, 1),
        "disk_bytes_written_MB": round(written / 1e6, 2),
        "write_amplification": round(written / max(1, user_bytes), 2),
        "avg_disk_accesses_per_read": round(statistics.mean(get_acc), 3) if get_acc else 0,
        "read_p50_us": round(pct(get_lat, 50) * 1e6, 1),
        "read_p99_us": round(pct(get_lat, 99) * 1e6, 1),
        "write_p50_us": round(pct(put_lat, 50) * 1e6, 1),
        "write_p99_us": round(pct(put_lat, 99) * 1e6, 1),
        "cache_hit_rate_pct": round(100 * hits / (hits + misses), 1) if (hits + misses) else None,
        "gc_runs": c.get("gc_runs", 0),
        "gc_rewritten_MB": round(rewritten / 1e6, 2),
        "gc_reclaimed_MB": round(reclaimed / 1e6, 2),
        "gc_efficiency": round(reclaimed / rewritten, 2) if rewritten else None,
        "gc_time_s": round(c.get("gc_time_s", 0), 2),
        "space_amplification": round(disk / max(1, live), 2),
        "reads": sum(1 for o in ops if o[0] == "get"), "reads_found": found,
        "reads_not_found": c.get("reads_not_found", 0),
    }
    shutil.rmtree(workdir, ignore_errors=True)
    return r


def describe(ops):
    puts = [len(v) for k, _, v in ops if k == "put"]
    small = sum(1 for x in puts if x < T_BYTES)
    return {
        "puts": len(puts), "deletes": sum(1 for o in ops if o[0] == "del"),
        "reads": sum(1 for o in ops if o[0] == "get"),
        "value_size_p50": int(pct(puts, 50)), "value_size_p90": int(pct(puts, 90)),
        "value_size_p99": int(pct(puts, 99)), "value_size_max": max(puts) if puts else 0,
        "pct_values_below_threshold": round(100 * small / max(1, len(puts)), 1),
    }


SWEEP_T = [1024, 4096, 16384]    # one below, the chosen value, one above


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    trace = args[0] if args else "trace.jsonl"
    do_sweep = "--sweep" in sys.argv
    os.makedirs("results", exist_ok=True)
    ops = load_ops(trace)
    if not ops:
        sys.exit("No operations found in " + trace)
    d = describe(ops)
    total_put = sum(len(k) + len(v) for kind, k, v in ops if kind == "put")
    gc_bytes = max(1 << 20, total_put // 8)            # baseline GC fires ~8 times over the trace
    print(f"Trace: {trace}")
    print(f"  {d['puts']} writes, {d['deletes']} deletes, {d['reads']} reads")
    print(f"  value size p50={d['value_size_p50']} B, p90={d['value_size_p90']} B, "
          f"p99={d['value_size_p99']} B; {d['pct_values_below_threshold']}% below {T_BYTES} B")
    print(f"  Nezha-style GC trigger every {gc_bytes/1e6:.1f} MB written\n")
    results = []
    for name, cfg in MODES:
        print(f"Running: {name} ...", flush=True)
        r = run_mode(name, cfg, ops, gc_bytes, os.path.join("results", "_work"))
        results.append(r)
    sweep = []
    if do_sweep:
        for T in SWEEP_T:
            for label, extra in (("threshold only", dict(cache_entries=0, gc_mode="size")),
                                 ("all three", dict(cache_entries=CACHE_ENTRIES, gc_mode="garbage"))):
                print(f"Sweep: T = {T} B, {label} ...", flush=True)
                r = run_mode(f"T={T}B ({label})", dict(threshold=T, **extra), ops, gc_bytes,
                             os.path.join("results", "_work"))
                r["T"], r["variant"] = T, label
                sweep.append(r)
    json.dump({"trace": d, "gc_trigger_bytes": gc_bytes, "results": results, "sweep": sweep},
              open("results/results.json", "w"), indent=2)
    cols = list(results[0].keys())
    with open("results/summary.csv", "w") as f:
        f.write(",".join(cols) + "\n")
        for r in results:
            f.write(",".join("" if r[c] is None else str(r[c]) for c in cols) + "\n")
    show = ["mode", "write_amplification", "avg_disk_accesses_per_read", "read_p50_us", "read_p99_us",
            "cache_hit_rate_pct", "gc_runs", "gc_rewritten_MB", "gc_reclaimed_MB", "gc_efficiency",
            "space_amplification", "throughput_ops_s"]
    lines = ["| " + " | ".join(show) + " |", "|" + "---|" * len(show)]
    for r in results:
        lines.append("| " + " | ".join("-" if r[c] is None else str(r[c]) for c in show) + " |")
    md = "\n".join(lines)
    open("results/summary.md", "w").write(md + "\n")
    print("\n" + md)
    if sweep:
        sc = ["mode", "avg_disk_accesses_per_read", "read_p99_us", "write_amplification",
              "space_amplification", "cache_hit_rate_pct", "throughput_ops_s"]
        sl = ["| " + " | ".join(sc) + " |", "|" + "---|" * len(sc)]
        for r in sweep:
            sl.append("| " + " | ".join("-" if r[c] is None else str(r[c]) for c in sc) + " |")
        open("results/sweep.md", "w").write("\n".join(sl) + "\n")
        print("\nThreshold sweep:\n" + "\n".join(sl))
    print("\nSaved: results/summary.csv, results/summary.md, results/results.json")
    try:
        import charts
        charts.make("results/results.json", "results")
        print("Charts saved in results/")
    except Exception as e:
        print("(charts skipped:", e, ")")


if __name__ == "__main__":
    main()
