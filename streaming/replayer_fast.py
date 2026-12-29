"""Rate-controlled replayer (stress-test variant: identical output, vectorised re-timing for high rates)

Original description: Rate-controlled replayer (local stand-in for the boto3 -> Amazon Kinesis producer).

Reads the prepared event table, orders it by eventTime and writes one newline-delimited
JSON file per second into a landing directory, each event stamped with replay_ts (epoch ms).
Files are written to a temporary name and renamed, so the stream reader never sees partial files.
When the data are exhausted the replay loops, shifting eventTime forward by the data span so
that event time keeps increasing (required by the streaming watermark).
"""
import argparse, json, os, time
import pandas as pd

COLS = ["eventID", "eventTime", "eventSource", "eventName", "awsRegion", "sourceIPAddress", "userAgent",
        "errorCode", "errorMessage", "eventType", "ui_type", "ui_arn", "ui_accessKeyId", "ui_principalId",
        "ui_issuer_type", "requestParameters", "responseElements", "additionalEventData"]


def load(path, partitions, start=None, end=None):
    ev = pd.read_parquet(path, columns=COLS + ["partition", "source"])
    ev = ev[ev.partition.isin(partitions)]
    if start is not None:
        ev = ev[(ev.eventTime >= start) & (ev.eventTime < end)]
    ev = ev.sort_values("eventTime").reset_index(drop=True)
    return ev


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--events", required=True)
    ap.add_argument("--landing", required=True)
    ap.add_argument("--rate", type=int, required=True, help="events per second")
    ap.add_argument("--duration", type=int, default=0, help="seconds (0 = replay data once)")
    ap.add_argument("--partitions", default="test,test_seen,test_unseen")
    ap.add_argument("--start"); ap.add_argument("--end")
    ap.add_argument("--attack-days", action="store_true", help="keep only calendar days that contain attack events (pilot)")
    ap.add_argument("--log", required=True)
    a = ap.parse_args()
    ev = load(a.events, a.partitions.split(","), pd.Timestamp(a.start, tz="UTC") if a.start else None,
              pd.Timestamp(a.end, tz="UTC") if a.end else None)
    if a.attack_days:
        days = set(ev.loc[ev.source == "splunk", "eventTime"].dt.date)
        ev = ev[ev.eventTime.dt.date.isin(days)].reset_index(drop=True)
    span = ev.eventTime.max() - ev.eventTime.min() + pd.Timedelta(days=1)
    recs = ev.drop(columns=["partition", "source"])
    recs["eventTime"] = recs.eventTime.dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    recs = recs.astype(object).where(recs.notna(), None)
    records = recs.to_dict("records")
    base_times = ev.eventTime.reset_index(drop=True)
    loop_cache = {}
    def times_for(lp):            # vectorised re-timing of the whole replay set for each loop
        if lp not in loop_cache:
            loop_cache.clear()
            loop_cache[lp] = (base_times + lp * span).dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ").tolist()
        return loop_cache[lp]
    os.makedirs(a.landing, exist_ok=True)
    n, loop, i, sent, t0 = len(records), 0, 0, 0, time.time()
    log = open(a.log, "w")
    sec = 0
    while True:
        if a.duration and time.time() - t0 >= a.duration:
            break
        if not a.duration and sent >= n:
            break
        tick = t0 + sec
        lines, stamp = [], int(time.time() * 1000)
        for _ in range(a.rate):
            if not a.duration and sent >= n:
                break
            r = dict(records[i])
            if loop:
                r["eventTime"] = times_for(loop)[i]
            r["replay_ts"] = stamp
            lines.append(json.dumps(r))
            i += 1; sent += 1
            if i == n:
                i, loop = 0, loop + 1
        tmp = os.path.join(a.landing, f".part-{sec:06d}.tmp")
        with open(tmp, "w") as f:
            f.write("\n".join(lines) + "\n")
        os.rename(tmp, os.path.join(a.landing, f"part-{sec:06d}.json"))
        log.write(f"{sec},{stamp},{len(lines)},{sent}\n"); log.flush()
        sec += 1
        lag = tick + 1 - time.time()
        if lag > 0:
            time.sleep(lag)
    log.close()
    print(json.dumps({"events_sent": sent, "files": sec, "seconds": round(time.time() - t0, 1), "loops": loop}))


if __name__ == "__main__":
    main()
