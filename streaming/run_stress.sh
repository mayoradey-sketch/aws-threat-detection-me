#!/bin/bash
# Exploratory capacity test beyond the planned rates: 10,000 / 20,000 / 40,000 events/s, 1 and 2 cores, one repeat, 120 s.
P=$(cd "$(dirname "$0")/.." && pwd)
for cores in 1 2; do for rate in 10000 20000 40000; do
  R=$P/runs/stress/c${cores}_r${rate}; rm -rf $R; mkdir -p $R/landing
  python3 $P/streaming/pipeline.py --landing $R/landing --out $R/out --rules $P/data/raw/sigma_rules \
     --model $P/outputs/detector.joblib --cores $cores --duration 175 > $R/pipeline.log 2>&1 &
  PIPE=$!; sleep 25
  python3 $P/streaming/replayer_fast.py --events $P/data/processed/events.parquet --landing $R/landing --rate $rate \
     --duration 120 --log $R/replayer.csv > $R/replayer.out 2>&1
  wait $PIPE; rm -rf $R/landing $R/out/checkpoint; echo "$(date +%T) done cores=$cores rate=$rate"
done; done; echo ALLDONE
