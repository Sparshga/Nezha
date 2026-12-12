# End-sem project: Nezha + three improvements, tested on real Bluesky traffic

No installs needed (Python 3 is already on your Mac). Open **Terminal** and run:

```bash
cd ~/Desktop/nezha-endsem
```

## Step 1: Record real live traffic (15 minutes)
```bash
python3 record_bluesky.py --minutes 15
```
Saves real Bluesky events (posts, likes, reposts, follows, and their deletes) to `trace.jsonl`.
Keep the Mac awake and online. It prints progress every 5,000 events.

## Step 2: Run the experiments (all five configurations)
```bash
python3 run_experiments.py trace.jsonl --sweep
```
(`--sweep` also compares thresholds of 1 KB, 4 KB and 16 KB; results in `results/sweep.md`.)
Prints the results table and saves `results/summary.md`, `results/summary.csv` and `results/results.json`.
Charts are created only if matplotlib is installed (`python3 -m pip install --user matplotlib`).
If it isn't, send `results/results.json` and the charts can be made from it.

## Step 3: Live demo (for the panel)
```bash
python3 live_demo.py
```
Then open **http://localhost:8080** in your browser. Real Bluesky traffic flows into two stores side by side:
**Nezha baseline** (left) and **Nezha + our 3 improvements** (right), updating every second.

**Backup, if the room's internet blocks the live feed:**
```bash
python3 live_demo.py --replay trace.jsonl
```
This replays the real traffic you recorded in Step 1.

## Files
| File | What it is |
|---|---|
| `store.py` | The Nezha-style store (ValueLog + small LSM index) with the three switchable improvements |
| `record_bluesky.py` | Records the live Bluesky feed (pure Python websocket client) |
| `run_experiments.py` | Replays the trace through 5 configurations and measures everything |
| `charts.py` | Charts from the results (needs matplotlib) |
| `live_demo.py` | Live side-by-side dashboard |

## The five configurations
1. **Nezha baseline**: every value in the ValueLog; GC runs after a fixed amount of data is written; no cache
2. **+ threshold**: values under 4 KB stored inline in the index (4 KB chosen by a threshold sweep on the real trace: 1 KB vs 4 KB vs 16 KB)
3. **+ garbage-aware GC**: GC runs only when at least 50% of the ValueLog is garbage
4. **+ recent cache**: write-through cache of recent data (GC-epoch-safe)
5. **All three**

## Honest scope (say this if asked)
- This is a **single-node prototype** of Nezha's storage path. Replication across nodes is unchanged by our improvements, so we didn't re-implement Raft.
- GC runs inline in the prototype, so byte counts are exact. GC latency is not compared with Nezha's non-blocking design.
- Latency numbers are wall-clock times on a laptop (the OS cache affects them). The **disk-access counts and byte counts are exact**.
