"""Re-draw the chart outputs at print resolution (300 dpi) from the saved analysis outputs (no re-analysis)."""
import sys, joblib, numpy as np, pandas as pd, matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt, seaborn as sns
from sklearn.metrics import confusion_matrix, ConfusionMatrixDisplay
sys.path.insert(0, "./src"); import features as fx
F = "./figures/"
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 11})
win = pd.read_parquet("./data/processed/windows.parquet")
tr = win[win.partition == "train"]

# EDA: distributions (log) and correlations -- same code and sample as notebook 01, cell [8]
fig, ax = plt.subplots(figsize=(8, 5))
show = ["event_count", "n_event_names", "n_event_sources", "n_regions", "error_ratio", "read_ratio", "iam_write_count", "write_count"]
long = tr.sample(min(len(tr), 60000), random_state=1).melt(id_vars="label", value_vars=show); long["value"] = np.log1p(long["value"])
sns.boxplot(data=long, y="variable", x="value", hue="label", ax=ax, fliersize=1, palette=["#7a9cc6", "#d1495b"])
ax.set_xlabel("log(1 + value)"); ax.set_ylabel(""); ax.legend(title="class", labels=None)
h, _ = ax.get_legend_handles_labels(); ax.legend(h, ["background (0)", "malicious (1)"], title=None)
plt.tight_layout(); plt.savefig(F + "eda_box_hd.png", dpi=300); plt.close()
fig, ax = plt.subplots(figsize=(8.5, 7.2))
sns.heatmap(tr[fx.FEATURES].corr(method="spearman"), ax=ax, cmap="RdBu_r", center=0, vmin=-1, vmax=1, square=True,
            cbar_kws={"shrink": .7, "label": "Spearman rho"}, xticklabels=True, yticklabels=True)
ax.tick_params(labelsize=9); plt.tight_layout(); plt.savefig(F + "eda_corr_hd.png", dpi=300); plt.close()

# Confusion matrices -- same models and thresholds as notebook 03
b = joblib.load("./outputs/detector.joblib")
sig = pd.read_parquet("./data/processed/sigma_windows.parquet")
sig["window_start"] = pd.to_datetime(sig.window_start).dt.tz_localize("UTC").astype(win.window_start.dtype)
w = win.merge(sig, on=["identity", "window_start"], how="left").fillna({"sigma_alert": 0})
bg = w[w.partition == "test"]
tests = {"seen": pd.concat([bg, w[w.partition == "test_seen"]]), "unseen": pd.concat([bg, w[w.partition == "test_unseen"]])}
fig, axes = plt.subplots(1, 4, figsize=(15, 3.9))
panels = [("Random Forest", "seen"), ("Random Forest", "unseen"), ("Sigma (all rules)", "seen"), ("Isolation Forest", "unseen")]
for ax, (n, t) in zip(axes, panels):
    X = tests[t][fx.FEATURES]; y = tests[t].label
    if n == "Random Forest": yh = (b["model"].predict_proba(X)[:, 1] >= .5).astype(int)
    elif n == "Isolation Forest": yh = (-b["iforest"].score_samples(X) > b["iforest_threshold"]).astype(int)
    else: yh = tests[t].sigma_alert.astype(int)
    ConfusionMatrixDisplay(confusion_matrix(y, yh), display_labels=["background", "malicious"]).plot(ax=ax, colorbar=False, values_format=",")
    ax.set_title(f"{n}\n'{t}' test set", fontsize=11)
plt.tight_layout(); plt.savefig(F + "confusion_hd.png", dpi=300); plt.close()
print("ok")
