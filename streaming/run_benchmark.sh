#!/bin/bash
# RQ3 benchmark (RO7): 3 replay rates x 2 executor-core configurations x 3 repeats, 180 s of replay each.
P=$(cd "$(dirname "$0")/.." && pwd)
for rep in 1 2 3; do
 for cores in 1 2; do
  for rate in 500 2000 5000; do
   R=$P/runs/bench/c${cores}_r${rate}_rep${rep}; rm -rf $R; mkdir -p $R/landing
   python3 $P/streaming/pipeline.py --landing $R/landing --out $R/out --rules $P/data/raw/sigma_rules \
      --model $P/outputs/detector.joblib --cores $cores --duration 235 > $R/pipeline.log 2>&1 &
   PIPE=$!
   sleep 25
   python3 $P/streaming/replayer.py --events $P/data/processed/events.parquet --landing $R/landing --rate $rate \
      --duration 180 --log $R/replayer.csv > $R/replayer.out 2>&1
   wait $PIPE
   rm -rf $R/landing $R/out/checkpoint
   echo "$(date +%T) done cores=$cores rate=$rate rep=$rep"
  done
 done
done
echo ALLDONE
