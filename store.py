"""
Nezha-style key-value store (single node) with three optional improvements.

Base design (credited to Nezha, ICDE 2026):
  * every write is appended ONCE to the ValueLog (which plays the role of the Raft log)
  * the index (a small LSM-tree: WAL + memtable + sorted files + compaction) stores
    key -> pointer into the ValueLog
  * garbage collection (GC) rewrites the live values into a new, key-sorted file

Our three improvements (each can be switched on/off):
  1. threshold   : values smaller than T bytes are stored INLINE in the index
                   (one lookup on read); larger values keep Nezha's pointer path
  2. gc_mode     : 'size'    = Nezha-style trigger: run GC after S bytes were written
                   'garbage' = ours: run GC only when dead bytes / total bytes >= ratio
  3. cache       : write-through cache of RECENT data. Small values cached as the
                   value itself; large values cached as their location, tagged with a
                   GC "epoch" so locations made stale by GC are ignored automatically.

Every disk write and every disk read is counted, so all metrics are measured, not modelled.
"""
import os, struct, time
from collections import OrderedDict

TOMB = None
REC_HDR = struct.Struct(">II")          # key length, value length (0xFFFFFFFF = tombstone)
PTR = struct.Struct(">IQI")             # file id, offset, record length


class Counters(dict):
    def add(self, k, v=1):
        self[k] = self.get(k, 0) + v


# ----------------------------------------------------------------------------- index
class MiniLSM:
    """Small LSM-tree: WAL + memtable + L0 sorted files + one L1 file (with compaction)."""

    def __init__(self, path, c, mem_limit=4000, l0_limit=4):
        self.path, self.c = path, c
        self.mem_limit, self.l0_limit = mem_limit, l0_limit
        os.makedirs(path, exist_ok=True)
        self.mem = {}
        self.l0 = []            # newest first: (filepath, {key: (off, len) or None})
        self.l1 = None
        self.seq = 0
        self.wal = open(os.path.join(path, "wal.log"), "ab")

    @staticmethod
    def _enc(key, val):
        kb = key.encode()
        if val is TOMB:
            return REC_HDR.pack(len(kb), 0xFFFFFFFF) + kb
        return REC_HDR.pack(len(kb), len(val)) + kb + val

    def put(self, key, val):
        rec = self._enc(key, val)
        self.wal.write(rec)
        self.c.add("lsm_wal_bytes", len(rec))
        self.mem[key] = val
        if len(self.mem) >= self.mem_limit:
            self._flush()

    def _write_sst(self, items, counter):
        self.seq += 1
        fp = os.path.join(self.path, f"sst_{self.seq:06d}.dat")
        idx, off = {}, 0
        with open(fp, "wb") as f:
            for k in sorted(items):
                v = items[k]
                rec = self._enc(k, v)
                f.write(rec)
                hdr = REC_HDR.size + len(k.encode())
                idx[k] = None if v is TOMB else (off + hdr, len(v))
                off += len(rec)
        self.c.add(counter, off)
        return fp, idx

    def _flush(self):
        self.l0.insert(0, self._write_sst(self.mem, "lsm_flush_bytes"))
        self.mem = {}
        self.wal.close()
        self.wal = open(os.path.join(self.path, "wal.log"), "wb")
        if len(self.l0) >= self.l0_limit:
            self._compact()

    def _read_val(self, fp, off, ln, counter="lsm_disk_reads"):
        with open(fp, "rb") as f:
            f.seek(off)
            v = f.read(ln)
        self.c.add(counter)
        return v

    def _compact(self):
        merged = {}
        for fp, idx in ([self.l1] if self.l1 else []) + list(reversed(self.l0)):
            for k, loc in idx.items():
                if loc is None:
                    merged[k] = TOMB
                else:
                    merged[k] = self._read_val(fp, loc[0], loc[1], "lsm_compaction_reads")
                    self.c.add("lsm_compaction_read_bytes", loc[1])
        merged = {k: v for k, v in merged.items() if v is not TOMB}
        old = [fp for fp, _ in self.l0] + ([self.l1[0]] if self.l1 else [])
        self.l1 = self._write_sst(merged, "lsm_compaction_bytes")
        self.l0 = []
        for fp in old:
            os.remove(fp)
        self.c.add("lsm_compactions")

    def get(self, key):
        """returns (value or TOMB/None-if-missing, found, disk_reads)"""
        if key in self.mem:
            v = self.mem[key]
            return v, v is not TOMB, 0
        for fp, idx in self.l0 + ([self.l1] if self.l1 else []):
            if key in idx:                       # in-memory index acts like a perfect bloom filter
                loc = idx[key]
                if loc is None:
                    return TOMB, False, 0
                return self._read_val(fp, loc[0], loc[1]), True, 1
        return TOMB, False, 0

    def disk_bytes(self):
        tot = 0
        for fn in os.listdir(self.path):
            tot += os.path.getsize(os.path.join(self.path, fn))
        return tot


# ------------------------------------------------------------------------ value log
class ValueLog:
    def __init__(self, path, c):
        self.path, self.c = path, c
        os.makedirs(path, exist_ok=True)
        self.files = {}          # fid -> path
        self.next_id = 0
        self.active = self._new_file()

    def _new_file(self):
        fid = self.next_id
        self.next_id += 1
        fp = os.path.join(self.path, f"vlog_{fid:06d}.dat")
        self.files[fid] = fp
        self.fh = open(fp, "ab")
        self.active_off = 0
        return fid

    def append(self, key, val, counter="vlog_bytes"):
        kb = key.encode()
        if val is TOMB:
            rec = REC_HDR.pack(len(kb), 0xFFFFFFFF) + kb
        else:
            rec = REC_HDR.pack(len(kb), len(val)) + kb + val
        off = self.active_off
        self.fh.write(rec)
        self.active_off += len(rec)
        self.c.add(counter, len(rec))
        return (self.active, off, len(rec))

    def read(self, ptr):
        fid, off, ln = ptr
        self.fh.flush()
        with open(self.files[fid], "rb") as f:
            f.seek(off)
            rec = f.read(ln)
        self.c.add("vlog_disk_reads")
        kl, vl = REC_HDR.unpack_from(rec)
        return rec[REC_HDR.size + kl:]

    def disk_bytes(self):
        self.fh.flush()
        return sum(os.path.getsize(p) for p in self.files.values() if os.path.exists(p))


# ---------------------------------------------------------------------------- store
class Store:
    def __init__(self, path, threshold=0, cache_entries=0, gc_mode="size",
                 gc_size_limit=8 << 20, gc_garbage_ratio=0.5, gc_min_bytes=8 << 20):
        self.c = Counters()
        self.T = threshold
        self.cache_n = cache_entries
        self.cache = OrderedDict()
        self.gc_mode, self.gc_size_limit = gc_mode, gc_size_limit
        self.gc_ratio, self.gc_min = gc_garbage_ratio, gc_min_bytes
        self.lsm = MiniLSM(os.path.join(path, "index"), self.c)
        self.vlog = ValueLog(os.path.join(path, "valuelog"), self.c)
        self.ptrmap = {}         # key -> pointer, for separated values (garbage accounting)
        self.live = {}           # key -> live logical bytes (key + value)
        self.dead = 0            # dead bytes inside the value log
        self.vlog_total = 0      # bytes currently in value log files
        self.since_gc = 0
        self.epoch = 0

    # -- cache helpers
    def _cache_put(self, key, entry):
        if not self.cache_n:
            return
        self.cache[key] = entry
        self.cache.move_to_end(key)
        if len(self.cache) > self.cache_n:
            self.cache.popitem(last=False)

    # -- writes
    def put(self, key, val):
        ptr = self.vlog.append(key, val)                 # Raft-log / ValueLog entry: always once
        self.vlog_total += ptr[2]
        self.since_gc += ptr[2]
        old = self.ptrmap.pop(key, None)
        if old:
            self.dead += old[2]
        if len(val) >= self.T:                           # Nezha path: pointer in the index
            self.lsm.put(key, b"P" + PTR.pack(*ptr))
            self.ptrmap[key] = ptr
            self._cache_put(key, ("P", self.epoch, ptr))
        else:                                            # improvement 1: inline small value
            self.lsm.put(key, b"I" + val)
            self.dead += ptr[2]                          # its log copy is only needed for Raft
            self._cache_put(key, ("V", val))
        self.live[key] = len(key) + len(val)
        self._maybe_gc()

    def delete(self, key):
        ptr = self.vlog.append(key, TOMB)
        self.vlog_total += ptr[2]
        self.since_gc += ptr[2]
        self.dead += ptr[2]
        old = self.ptrmap.pop(key, None)
        if old:
            self.dead += old[2]
        self.lsm.put(key, TOMB)
        self.live.pop(key, None)
        self.cache.pop(key, None)
        self._maybe_gc()

    # -- reads
    def get(self, key):
        """returns (value or None, disk_accesses)"""
        if self.cache_n and key in self.cache:
            e = self.cache[key]
            self.cache.move_to_end(key)
            if e[0] == "V":
                self.c.add("cache_hits")
                return e[1], 0
            if e[1] == self.epoch:
                self.c.add("cache_hits")
                return self.vlog.read(e[2]), 1
            del self.cache[key]                          # stale location after GC: ignore it
        v, found, acc = self.lsm.get(key)
        if not found:
            self.c.add("reads_not_found")   # key never stored (e.g. post made before recording)
            return None, acc
        if self.cache_n:
            self.c.add("cache_misses")      # counted only for keys that exist in the store
        if v[:1] == b"P":
            ptr = PTR.unpack(v[1:])
            val = self.vlog.read(ptr)
            self._cache_put(key, ("P", self.epoch, ptr))
            return val, acc + 1
        self._cache_put(key, ("V", v[1:]))
        return v[1:], acc

    # -- garbage collection
    def _maybe_gc(self):
        if self.gc_mode == "size":
            if self.since_gc >= self.gc_size_limit:
                self.gc()
        else:
            if self.vlog_total >= self.gc_min and self.dead / self.vlog_total >= self.gc_ratio:
                self.gc()

    def gc(self):
        t0 = time.perf_counter()
        frozen = dict(self.vlog.files)
        before = self.vlog_total
        self.vlog.fh.close()
        live = sorted((k, p) for k, p in self.ptrmap.items())
        self.vlog.files = {}
        self.vlog.active = self.vlog._new_file()          # sorted output file
        rewritten = 0
        newmap = {}
        for k, p in live:
            fid, off, ln = p
            with open(frozen[fid], "rb") as f:
                f.seek(off)
                rec = f.read(ln)
            self.c.add("gc_read_bytes", ln)
            kl, vl = REC_HDR.unpack_from(rec)
            val = rec[REC_HDR.size + kl:]
            np_ = self.vlog.append(k, val, counter="gc_rewrite_bytes")
            rewritten += np_[2]
            newmap[k] = np_
            self.lsm.put(k, b"P" + PTR.pack(*np_))         # index updated to new location
        self.vlog.fh.close()
        self.vlog.active = self.vlog._new_file()          # fresh active file for new writes
        for fp in frozen.values():
            os.remove(fp)
        self.ptrmap = newmap
        self.vlog_total = rewritten
        self.dead = 0
        self.since_gc = 0
        self.epoch += 1
        self.c.add("gc_runs")
        self.c.add("gc_reclaimed_bytes", before - rewritten)
        self.c.add("gc_time_s", time.perf_counter() - t0)

    # -- metrics helpers
    def disk_bytes(self):
        return self.lsm.disk_bytes() + self.vlog.disk_bytes()

    def live_bytes(self):
        return sum(self.live.values())
