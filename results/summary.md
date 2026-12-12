| mode | write_amplification | avg_disk_accesses_per_read | read_p50_us | read_p99_us | cache_hit_rate_pct | gc_runs | gc_rewritten_MB | gc_reclaimed_MB | gc_efficiency | space_amplification | throughput_ops_s |
|---|---|---|---|---|---|---|---|---|---|---|---|
| Nezha baseline | 23.03 | 1.947 | 30.5 | 206.0 | - | 8 | 436.08 | 1.12 | 0.0 | 1.27 | 2288.8 |
| + threshold | 11.98 | 0.946 | 14.6 | 22.1 | - | 8 | 2.75 | 97.25 | 35.33 | 1.05 | 16905.3 |
| + garbage-aware GC | 3.72 | 1.946 | 31.1 | 46.0 | - | 0 | 0.0 | 0.0 | - | 1.29 | 16974.0 |
| + recent cache | 23.03 | 1.46 | 24.5 | 220.4 | 54.0 | 8 | 436.08 | 1.12 | 0.0 | 1.27 | 2033.8 |
| All three | 11.98 | 0.355 | 0.5 | 23.4 | 64.5 | 8 | 2.71 | 95.27 | 35.11 | 1.07 | 16300.2 |
