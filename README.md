# Real-Time Threat Detection and Data Security Analytics for AWS CloudTrail

Reproducibility package for the MSc dissertation
**"Distributed System Security: A Framework for Real-Time Threat Detection and Data Security Analytics in AWS Cloud Environments using Big Data Processing"** (Northumbria University London, 2026).

The artefact is a five-stage streaming pipeline built with **Spark Structured Streaming**. It replays AWS CloudTrail events, computes 18 features over five-minute identity windows using stateful aggregation, applies 58 **SigmaHQ** rules compiled into PySpark expressions, and scores each window with a **Random Forest** model applied as a pandas UDF. Every table and figure in Chapter 4 of the dissertation can be regenerated from this repository.

## Key results

| Research question | Result |
|---|---|
| RQ1 – Integration | Pilot run processed 45,995 / 45,995 replayed events; streaming outputs identical to the batch implementation (3,287 windows) |
| RQ2 – Detection (seen techniques) | Random Forest recall 0.654 vs Sigma rules 0.333; PR-AUC 0.574. Calibrated threshold: F1 0.21 at 1.3% FPR |
| RQ2 – Detection (unseen techniques) | Sigma rules generalised better; Isolation Forest was ineffective |
| RQ3 – Latency / capacity / cost | Median alert latency 1.7–3.2 s at 500–5,000 events/s; capacity between 20,000 and 40,000 events/s (local mode); estimated AWS cost ≈ $1 per hour |

## Repository layout

```
notebooks/   Executed analysis notebooks (open in Jupyter from this folder)
  01_data_preparation_eda.ipynb       parsing, cleaning, windowing, leakage-aware split, EDA
  02_sigma_baseline_spark.ipynb       Sigma rules -> PySpark baseline
  03_detection_models_rq2.ipynb       RF / XGBoost / Isolation Forest, CV, Wilcoxon & McNemar tests
  03b_threshold_sensitivity.ipynb     exploratory threshold calibration
  04_pilot_verification_rq1.ipynb     streaming vs batch equivalence (RQ1)
  05_benchmark_cost_rq3.ipynb         latency, throughput, stress test and cost (RQ3)
src/         ctparse.py (CloudTrail parsing), features.py (18 window features, pandas + PySpark),
             sigma2spark.py (Sigma -> PySpark compiler), nbtools.py, own_figures.py, hd_figures.py
streaming/   pipeline.py (the streaming artefact), replayer.py (rate-controlled replay, Kinesis stand-in),
             run_pilot.sh, run_benchmark.sh, run_stress.sh, spark_ui_shot.py
terraform/   AWS deployment definition (S3, Kinesis, EMR, IAM, KMS, tags) - not applied in this study
tests/       pytest unit and integration tests (7 tests)
outputs/     result tables (CSV), dataset checksums, trained detector (detector.joblib), threshold.json
figures/     figures used in the dissertation (300 dpi)
runs/        per-run metrics and logs of the pilot, 18 benchmark runs and 6 stress runs
docs/        full HTML print-outs of the executed notebooks (Appendix D)
data/        download_data.sh and the Splunk file list; raw data are NOT included
```

## Data (secondary sources, not redistributed)

| Dataset | Source | Licence | Use |
|---|---|---|---|
| flaws.cloud CloudTrail logs | Summit Route (2020); retrieved from the GitHub mirror `topher-lo/hunts` | Publicly released by the publisher | Realistic background traffic (1.94 M records, 1.23 M after cleaning) |
| Splunk Attack Data | `splunk/attack_data`, commit 5879f54 | Apache 2.0 | Labelled attacks: 47 datasets, 26 MITRE ATT&CK techniques |
| SigmaHQ rules | `SigmaHQ/sigma`, commit cb38b6b, `rules/cloud/aws/cloudtrail` | Detection Rule License (DRL) 1.1 | Rule-based baseline (58 rules) |

Download them and verify the SHA-256 checksums with:

```bash
bash data/download_data.sh
```

## Environment

Python 3.13, OpenJDK 21 (required by Spark) and the packages in `requirements.txt`:

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

The study ran on a 2 vCPU / 7 GB RAM host in Spark local mode.

## How to reproduce

1. `bash data/download_data.sh` – fetch and verify the datasets.
2. Run the notebooks in order, `01` → `05`, with `notebooks/` as the working directory (the default when opened in Jupyter):
   ```bash
   cd notebooks
   jupyter nbconvert --to notebook --execute --inplace 01_data_preparation_eda.ipynb
   # ...then 02, 03, 03b, 04 and 05
   ```
   Notebook 01 creates `data/processed/` (events, windows); notebook 03 trains and saves `outputs/detector.joblib`.
3. Streaming experiments (from the repository root):
   ```bash
   bash streaming/run_pilot.sh       # RQ1 pilot run
   bash streaming/run_benchmark.sh   # RQ3: 3 rates x 2 core settings x 3 repeats
   bash streaming/run_stress.sh      # RQ3: 10k / 20k / 40k events per second
   ```
   Then re-run notebooks 04 and 05 to summarise the runs.
4. Tests: `python3 -m pytest -q tests` (run from the repository root; 7 tests should pass).
5. Optional AWS deployment: `cd terraform && terraform init && terraform plan`. This was **not** applied in the study, and running it will incur AWS charges.

Random seeds are fixed in every notebook (`SEED = 42` and fixed `random_state` values), so re-running reproduces the reported results.

## Ethics

The project uses only public, machine-generated secondary data. No human participants or personal data are involved, and no attacks were executed. It was approved under the University's Low Risk Secondary Data Science route.

## Licence

The code is released under the MIT Licence (see `LICENSE`). The datasets keep their own licences, listed above.
