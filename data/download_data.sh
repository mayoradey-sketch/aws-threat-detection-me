#!/bin/bash
# Re-download the three public secondary datasets used in the study into data/raw/.
# The data are not redistributed in this repository; they belong to their publishers.
# Run from the repository root:  bash data/download_data.sh
set -e
ROOT=$(cd "$(dirname "$0")/.." && pwd); RAW=$ROOT/data/raw; TMP=$(mktemp -d)
mkdir -p "$RAW/flaws" "$RAW/splunk" "$RAW/sigma_rules"

echo "1/3 flaws.cloud CloudTrail logs (Summit Route, 2020) - GitHub mirror topher-lo/hunts"
git clone --depth 1 https://github.com/topher-lo/hunts.git "$TMP/hunts"
find "$TMP/hunts" -name 'flaws_cloudtrail*.json.gz' -exec cp {} "$RAW/flaws/" \;
echo "   $(ls "$RAW/flaws" | wc -l) files (expected 20)"

echo "2/3 Splunk Attack Data (Apache 2.0) - files listed in data/raw/splunk_files.json"
python3 - "$RAW" <<'EOF'
import json, sys, urllib.request, os
raw = sys.argv[1]
for r in json.load(open(f"{raw}/splunk_files.json")):
    if r["http"] != "200":
        continue
    dst = f"{raw}/splunk/{r['file']}"
    if not os.path.exists(dst):
        urllib.request.urlretrieve(r["url"], dst)
print("   done")
EOF

echo "3/3 SigmaHQ AWS CloudTrail rules (commit cb38b6b)"
git clone --filter=blob:none https://github.com/SigmaHQ/sigma.git "$TMP/sigma"
git -C "$TMP/sigma" checkout -q cb38b6b
cp "$TMP/sigma/rules/cloud/aws/cloudtrail/"*.yml "$RAW/sigma_rules/"
echo "   $(ls "$RAW/sigma_rules" | wc -l) rules (expected 58)"

echo "Verifying SHA-256 checksums against outputs/checksums_*.csv"
python3 - "$ROOT" <<'EOF'
import csv, hashlib, sys
root = sys.argv[1]
def sha(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()
for name, sub, col in [("flaws", "flaws", "sha256_full"), ("splunk", "splunk", "sha256")]:
    rows = list(csv.DictReader(open(f"{root}/outputs/checksums_{name}.csv")))
    bad = [r["file"] for r in rows if sha(f"{root}/data/raw/{sub}/{r['file']}") != r[col]]
    print(f"   {name}: {len(rows) - len(bad)}/{len(rows)} files match", ("- MISMATCH: " + ", ".join(bad)) if bad else "")
EOF
rm -rf "$TMP"
