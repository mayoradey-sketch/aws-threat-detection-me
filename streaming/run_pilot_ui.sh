#!/bin/bash
# Pilot run (RO4): replay the 50 attack days of the test partition once and process them end to end.
P=$(cd "$(dirname "$0")/.." && pwd); R=$P/runs/pilot_ui; rm -rf $R; mkdir -p $R/landing
python3 $P/streaming/pipeline.py --landing $R/landing --out $R/out --rules $P/data/raw/sigma_rules \
   --model $P/outputs/detector.joblib --cores 2 --idle-stop 45 > $R/pipeline.log 2>&1 &
PIPE=$!
sleep 25
python3 $P/streaming/spark_ui_shot.py $P/screens/spark_ui_pilot_hd.png 50 > $R/uishot.log 2>&1 &
python3 $P/streaming/replayer.py --events $P/data/processed/events.parquet --landing $R/landing --rate 1000 \
   --attack-days --log $R/replayer.csv > $R/replayer.out 2>&1
wait $PIPE
echo "pilot done"
