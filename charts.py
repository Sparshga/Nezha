"""Charts for results/results.json (needs matplotlib; optional)."""
import json, os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

INK, INK2, GRID = "#1f1f1e", "#5f5e58", "#e6e5df"
BASE, OURS, PART = "#888780", "#1baf7a", "#2a78d6"


def _style():
    plt.rcParams.update({"font.size": 11, "axes.spines.top": False, "axes.spines.right": False,
                         "axes.grid": True, "grid.color": GRID, "axes.axisbelow": True,
                         "axes.edgecolor": INK2, "xtick.color": INK2, "ytick.color": INK2})


def _bar(ax, names, vals, title, ylabel, fmt="{:.2f}"):
    cols = [BASE] + [PART] * (len(names) - 2) + [OURS]
    bars = ax.bar(range(len(names)), vals, color=cols, width=0.62)
    ax.set_xticks(range(len(names)))
    ax.set_xticklabels([n.replace("+ ", "+\n") for n in names], fontsize=9)
    ax.set_title(title, loc="left", fontsize=12, color=INK)
    ax.set_ylabel(ylabel)
    top = max(vals) if vals else 1
    for b, v in zip(bars, vals):
        ax.text(b.get_x() + b.get_width() / 2, b.get_height() + top * 0.02, fmt.format(v),
                ha="center", va="bottom", fontsize=9, color=INK)
    ax.set_ylim(0, top * 1.18 if top else 1)


def make(results_json, outdir):
    _style()
    data = json.load(open(results_json))
    R = data["results"]
    names = [r["mode"] for r in R]

    specs = [
        ("chart_disk_writes", "write_amplification", "Disk bytes written per user byte", "Write amplification (×)", "{:.2f}×"),
        ("chart_read_accesses", "avg_disk_accesses_per_read", "Disk accesses per read", "Accesses per read", "{:.2f}"),
        ("chart_gc_rewritten", "gc_rewritten_MB", "Data rewritten by cleanup (GC)", "MB rewritten", "{:.1f}"),
        ("chart_space", "space_amplification", "Disk used ÷ live data", "Space amplification (×)", "{:.2f}×"),
        ("chart_read_p99", "read_p99_us", "Worst-case (p99) read time", "Microseconds", "{:.0f}"),
    ]
    for fname, key, title, ylabel, fmt in specs:
        fig, ax = plt.subplots(figsize=(7, 3.8))
        _bar(ax, names, [r[key] or 0 for r in R], title, ylabel, fmt)
        fig.tight_layout()
        fig.savefig(os.path.join(outdir, fname + ".png"), dpi=200)
        fig.savefig(os.path.join(outdir, fname + ".pdf"))
        plt.close(fig)

    # cache hit rate (only modes with a cache)
    cr = [(r["mode"], r["cache_hit_rate_pct"]) for r in R if r["cache_hit_rate_pct"] is not None]
    if cr:
        fig, ax = plt.subplots(figsize=(5, 3.6))
        bars = ax.bar(range(len(cr)), [v for _, v in cr], color=[PART, OURS][:len(cr)], width=0.55)
        ax.set_xticks(range(len(cr)))
        ax.set_xticklabels([n for n, _ in cr], fontsize=9)
        ax.set_ylim(0, 110)
        ax.set_ylabel("% of reads served from memory")
        ax.set_title("Recent-data cache hit rate", loc="left", fontsize=12, color=INK)
        for b, (_, v) in zip(bars, cr):
            ax.text(b.get_x() + b.get_width() / 2, v + 2, f"{v:.1f}%", ha="center", fontsize=9)
        fig.tight_layout()
        fig.savefig(os.path.join(outdir, "chart_cache_hit.png"), dpi=200)
        fig.savefig(os.path.join(outdir, "chart_cache_hit.pdf"))
        plt.close(fig)


if __name__ == "__main__":
    make("results/results.json", "results")
