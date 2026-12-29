"""Formatted figures for Chapter 4 (presentation of results; the evidence is in the screenshots)."""
import pandas as pd, matplotlib.pyplot as plt, matplotlib.patches as mp

OUT = "./figures"
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10})

# ---- detector comparison on the two test sets -------------------------------------------------
r = pd.read_csv("./outputs/test_results.csv")
s = pd.read_csv("./outputs/threshold_sensitivity.csv")
cal = s[s.detector.str.startswith("RF @0.8")].copy(); cal["detector"] = "RandomForest (calibrated threshold)"
r = pd.concat([r, cal[["test set", "detector", "precision", "recall", "F1", "FPR"]]])
order = ["RandomForest", "RandomForest (calibrated threshold)", "XGBoost", "IsolationForest", "Sigma (all rules)", "Sigma (medium/high)"]
fig, axes = plt.subplots(1, 3, figsize=(13, 4.2), sharey=True)
cols = {"seen": "#2e6f9e", "unseen": "#e07a3f"}
for ax, met in zip(axes, ["recall", "precision", "FPR"]):
    for j, t in enumerate(["seen", "unseen"]):
        d = r[r["test set"] == t].set_index("detector").reindex(order)
        ax.barh([i + (0.2 if j else -0.2) for i in range(len(order))], d[met], height=0.38, color=cols[t], label=f"'{t}' test set")
    ax.set_title(met if met != "FPR" else "false-positive rate"); ax.set_xlim(0, 1); ax.grid(axis="x", alpha=.3)
axes[0].set_yticks(range(len(order))); axes[0].set_yticklabels(order); axes[0].invert_yaxis(); axes[0].legend(loc="lower right", fontsize=8)
plt.tight_layout(); plt.savefig(f"{OUT}/detector_comparison.png", dpi=300); plt.close()

# ---- architecture of the implemented artefact -------------------------------------------------
fig, ax = plt.subplots(figsize=(13, 3.6)); ax.axis("off"); ax.set_xlim(0, 13); ax.set_ylim(0, 3.6)
boxes = [("1-2  Telemetry & ingestion", "Rate-controlled replayer\n(1 JSON file per second;\nKinesis on AWS)", "#dbe9f6"),
         ("3  Stream processing", "Spark Structured Streaming\nparse, identity key, 11 event\nindicators, 5-min windows\n(RocksDB state, 10-min watermark)", "#e3f1df"),
         ("4  Detection", "58 Sigma rules as PySpark\nexpressions + Random Forest\nas a pandas UDF", "#fdebd3"),
         ("5  Alerting & evaluation", "window scores and alerts\n(Parquet; S3 on AWS) +\nper-batch latency metrics", "#f3dede")]
for i, (t, b, c) in enumerate(boxes):
    x = 0.2 + i * 3.2
    ax.add_patch(mp.FancyBboxPatch((x, 0.35), 2.8, 2.6, boxstyle="round,pad=0.05", fc=c, ec="#555"))
    ax.text(x + 1.4, 2.65, t, ha="center", va="center", weight="bold", fontsize=10)
    ax.text(x + 1.4, 1.45, b, ha="center", va="center", fontsize=9)
    if i < 3:
        ax.annotate("", xy=(x + 3.15, 1.65), xytext=(x + 2.85, 1.65), arrowprops=dict(arrowstyle="-|>", color="#333", lw=1.5))
plt.tight_layout(); plt.savefig(f"{OUT}/architecture.png", dpi=300); plt.close()
print("figures written")

# ---- RQ3: latency across planned and exploratory rates ----------------------------------------
b = pd.read_csv("./outputs/benchmark_runs.csv").groupby(["cores", "rate"])[["lat_p50_s", "lat_p95_s", "proc_rate_eps"]].mean().reset_index()
st = pd.read_csv("./outputs/stress_runs.csv").rename(columns={"target_rate": "rate"})
fig, ax = plt.subplots(1, 2, figsize=(12.5, 4.2))
for c, col in [(1, "#2e6f9e"), (2, "#e07a3f")]:
    d = pd.concat([b[b.cores == c], st[st.cores == c]]).sort_values("rate")
    ax[0].plot(d.rate, d.lat_p50_s, marker="o", color=col, label=f"{c} core - median")
    ax[0].plot(d.rate, d.lat_p95_s, marker="x", ls="--", color=col, label=f"{c} core - p95")
    ax[1].plot(d.rate, d.proc_rate_eps, marker="o", color=col, label=f"{c} core")
ax[1].plot([500, 40000], [500, 40000], ls=":", color="grey", label="input rate")
for a in ax:
    a.set_xscale("log"); a.axvspan(7000, 45000, color="#eee", zorder=0); a.grid(alpha=.3); a.set_xlabel("replay rate (events/s)")
ax[0].set_yscale("log"); ax[0].set_ylabel("event-time latency (s)"); ax[0].set_title("Latency (shaded: exploratory stress runs)")
ax[1].set_yscale("log"); ax[1].set_ylabel("processing rate (events/s)"); ax[1].set_title("Processing rate vs input rate")
ax[0].legend(fontsize=8); ax[1].legend(fontsize=8)
plt.tight_layout(); plt.savefig(f"{OUT}/rq3_latency_capacity.png", dpi=300); plt.close()
print("rq3 figure written")
