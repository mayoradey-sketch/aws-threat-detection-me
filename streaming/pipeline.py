"""Five-stage real-time detection pipeline (Spark Structured Streaming).

Stage 1-2  telemetry + ingestion : JSON event files arriving from the replayer (Kinesis stand-in)
Stage 3    processing            : parse, identity key, event indicators, 5-minute windows (stateful)
Stage 4    detection             : Sigma rules (PySpark expressions) + ML model applied as a pandas UDF
Stage 5    alerting/evaluation   : window scores and alerts written with timestamps; per-batch metrics logged

The same code runs on Amazon EMR by pointing --landing at a Kinesis source and --out at S3
(see terraform/ and streaming/README.md).
"""
import argparse, json, os, sys, time
import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from pyspark.sql import SparkSession, functions as F, types as T
import features as fx
import sigma2spark as s2s

SCHEMA = T.StructType([T.StructField(c, T.StringType()) for c in
                       ["eventID", "eventTime", "eventSource", "eventName", "awsRegion", "sourceIPAddress",
                        "userAgent", "errorCode", "errorMessage", "eventType", "ui_type", "ui_arn", "ui_accessKeyId",
                        "ui_principalId", "ui_issuer_type", "requestParameters", "responseElements",
                        "additionalEventData"]] + [T.StructField("replay_ts", T.LongType())])


def build(spark, landing, rules_dir, model_path, files_per_trigger):
    import joblib
    bundle = joblib.load(model_path)
    model_b = spark.sparkContext.broadcast(bundle["model"])
    feats = bundle["features"]
    rules = s2s.load_rules(rules_dir)

    raw = (spark.readStream.schema(SCHEMA).option("maxFilesPerTrigger", files_per_trigger).json(landing))
    ev = (raw.withColumn("eventTime", F.to_timestamp("eventTime"))
             .withColumn("identity", F.coalesce(F.nullif(F.col("ui_arn"), F.lit("")), F.nullif(F.col("ui_accessKeyId"), F.lit("")),
                                                F.nullif(F.col("ui_principalId"), F.lit("")),
                                                F.concat(F.lit("anon:"), F.coalesce(F.col("sourceIPAddress"), F.lit("unknown"))))))
    ev = fx.spark_indicators(ev)
    ev = ev.withColumn("sigma", F.greatest(*[r["expr"].cast("int") for r in rules]))
    agg = (ev.withWatermark("eventTime", "10 minutes")
             .groupBy(F.col("identity"), F.window("eventTime", "5 minutes").start.alias("window_start"))
             .agg(F.count("*").alias("event_count"),
                  F.collect_set("eventName").alias("s_names"), F.collect_set("eventSource").alias("s_sources"),
                  F.collect_set("awsRegion").alias("s_regions"), F.collect_set("sourceIPAddress").alias("s_ips"),
                  F.collect_set("userAgent").alias("s_uas"),
                  F.sum("is_error").alias("errors"), F.sum("is_access_denied").alias("access_denied_count"),
                  F.sum("is_read").alias("reads"), F.sum("is_iam_write").alias("iam_write_count"),
                  F.sum("is_logging_tamper").alias("logging_tamper_count"), F.sum("is_s3_policy").alias("s3_policy_change_count"),
                  F.sum("is_console_login").alias("console_login_count"), F.sum("is_sts").alias("sts_count"),
                  F.sum("is_ec2_change").alias("ec2_change_count"), F.sum("is_secret").alias("secret_access_count"),
                  F.max("is_root").alias("root_flag"), F.max("sigma").alias("sigma_alert"),
                  F.max("replay_ts").alias("max_replay_ts"), F.min("replay_ts").alias("min_replay_ts")))
    feat = (agg.withColumn("n_event_names", F.size("s_names")).withColumn("n_event_sources", F.size("s_sources"))
               .withColumn("n_regions", F.size("s_regions")).withColumn("n_source_ips", F.size("s_ips"))
               .withColumn("n_user_agents", F.size("s_uas"))
               .withColumn("error_ratio", F.col("errors") / F.col("event_count"))
               .withColumn("read_ratio", F.col("reads") / F.col("event_count"))
               .withColumn("write_count", F.col("event_count") - F.col("reads"))
               .drop("s_names", "s_sources", "s_regions", "s_ips", "s_uas", "errors", "reads"))

    @F.pandas_udf("double")
    def score(*cols: pd.Series) -> pd.Series:
        X = pd.concat(cols, axis=1); X.columns = feats
        return pd.Series(model_b.value.predict_proba(X.astype(float))[:, 1])

    def apply_model(df):          # stage 4: ML scoring as a pandas UDF on the updated windows
        return df.withColumn("ml_score", score(*[F.col(c).cast("double") for c in feats]))
    return feat, apply_model


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--landing", required=True); ap.add_argument("--out", required=True)
    ap.add_argument("--rules", required=True); ap.add_argument("--model", required=True)
    ap.add_argument("--cores", type=int, default=2); ap.add_argument("--duration", type=int, default=0)
    ap.add_argument("--files-per-trigger", type=int, default=1000)
    ap.add_argument("--idle-stop", type=int, default=0, help="stop after N s with no new input (pilot runs)")
    a = ap.parse_args()
    spark = (SparkSession.builder.master(f"local[{a.cores}]").appName(f"cloudtrail-detector-{a.cores}c")
             .config("spark.sql.shuffle.partitions", str(max(2, a.cores * 2)))
             .config("spark.driver.memory", "3g").config("spark.sql.session.timeZone", "UTC")
             .config("spark.ui.showConsoleProgress", "false")
             .config("spark.sql.streaming.stateStore.providerClass",
                     "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    os.makedirs(a.out, exist_ok=True)
    scored, apply_model = build(spark, a.landing, a.rules, a.model, a.files_per_trigger)
    metrics = open(os.path.join(a.out, "batch_metrics.csv"), "w")
    metrics.write("batch_id,alert_ts,windows_updated,alerts_ml,alerts_sigma,lat_p50_ms,lat_p95_ms,lat_p99_ms,lat_max_ms\n")

    def sink(df, batch_id):
        df = apply_model(df).withColumn("batch_id", F.lit(batch_id)).persist()
        df.write.mode("append").parquet(os.path.join(a.out, "window_updates"))
        alert_ts = int(time.time() * 1000)
        s = df.select(F.count("*").alias("n"), F.sum((F.col("ml_score") >= 0.5).cast("int")).alias("ml"),
                      F.sum("sigma_alert").alias("sg"),
                      F.percentile_approx(F.lit(alert_ts) - F.col("max_replay_ts"), [0.5, 0.95, 0.99], 1000).alias("q"),
                      F.max(F.lit(alert_ts) - F.col("max_replay_ts")).alias("mx")).first()
        df.unpersist()
        if s["n"]:
            metrics.write(f"{batch_id},{alert_ts},{s['n']},{s['ml']},{s['sg']},{s['q'][0]},{s['q'][1]},{s['q'][2]},{s['mx']}\n")
            metrics.flush()

    q = (scored.writeStream.outputMode("update").foreachBatch(sink)
               .option("checkpointLocation", os.path.join(a.out, "checkpoint"))
               .trigger(processingTime="1 second").start())
    t0, last_rows, idle = time.time(), time.time(), 0
    progress = open(os.path.join(a.out, "progress.jsonl"), "w")
    seen = set()
    while q.isActive:
        time.sleep(2)
        for p in q.recentProgress:
            p = json.loads(p.json) if hasattr(p, "json") else p
            if p["batchId"] not in seen:
                seen.add(p["batchId"]); progress.write(json.dumps(p) + "\n"); progress.flush()
                if p["numInputRows"] > 0:
                    last_rows = time.time()
        if a.duration and time.time() - t0 > a.duration:
            break
        if a.idle_stop and time.time() - last_rows > a.idle_stop and len(seen) > 0:
            break
    q.stop(); progress.close(); metrics.close(); spark.stop()


if __name__ == "__main__":
    main()
