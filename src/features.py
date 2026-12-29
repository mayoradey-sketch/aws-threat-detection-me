"""Event-level indicators and the 18 window-level features (Chapter 3, Section 3.4).

The same definitions are implemented for pandas (batch) and PySpark (streaming) so
that the streaming pipeline produces exactly the features used in training.
"""
import pandas as pd
import numpy as np

WINDOW = "5min"
READ_PREFIXES = ("Get", "List", "Describe", "Head", "Lookup")
LOGGING_TAMPER = {"StopLogging", "DeleteTrail", "UpdateTrail", "PutEventSelectors",
                  "DeleteFlowLogs", "DeleteDetector", "UpdateDetector", "DeleteLogGroup",
                  "DeleteLogStream", "DisableAlarmActions", "DeleteConfigRule",
                  "StopConfigurationRecorder", "DeleteConfigurationRecorder"}
S3_POLICY = {"PutBucketPolicy", "DeleteBucketPolicy", "PutBucketAcl", "PutObjectAcl",
             "PutBucketPublicAccessBlock", "DeleteBucketPublicAccessBlock",
             "PutBucketVersioning", "DeleteBucketEncryption", "PutBucketLogging"}
EC2_CHANGE = {"RunInstances", "AuthorizeSecurityGroupIngress", "ModifyInstanceAttribute",
              "CreateKeyPair", "ImportKeyPair", "ModifySnapshotAttribute",
              "ModifyImageAttribute", "CreateSnapshot", "StopInstances", "TerminateInstances"}
SECRET_EVENTS = {("secretsmanager.amazonaws.com", "GetSecretValue"),
                 ("secretsmanager.amazonaws.com", "BatchGetSecretValue"),
                 ("ssm.amazonaws.com", "GetParameter"), ("ssm.amazonaws.com", "GetParameters"),
                 ("ssm.amazonaws.com", "GetParametersByPath"), ("kms.amazonaws.com", "Decrypt")}
FEATURES = ["event_count", "n_event_names", "n_event_sources", "n_regions", "n_source_ips",
            "n_user_agents", "error_ratio", "access_denied_count", "read_ratio",
            "iam_write_count", "logging_tamper_count", "s3_policy_change_count",
            "console_login_count", "sts_count", "ec2_change_count", "secret_access_count",
            "root_flag", "write_count"]


def identity_key(df):
    """Identity used for windowing: ARN, else access key, else principal ID, else source IP."""
    o = lambda c: df[c].astype(object)
    key = o("ui_arn")
    for alt in ["ui_accessKeyId", "ui_principalId"]:
        key = key.where(key.notna() & (key != ""), o(alt))
    anon = "anon:" + o("sourceIPAddress").fillna("unknown").astype(str)
    return key.where(key.notna() & (key != ""), anon)


def add_indicators(df):
    o = lambda c: df[c].astype(object)
    en, es, ec = o("eventName").fillna("").astype(str), o("eventSource").fillna("").astype(str), o("errorCode")
    out = pd.DataFrame(index=df.index)
    out["is_error"] = ec.notna().astype("int8")
    out["is_access_denied"] = ec.fillna("").str.contains("AccessDenied|Unauthorized", regex=True).astype("int8")
    out["is_read"] = en.str.startswith(READ_PREFIXES).astype("int8")
    out["is_iam_write"] = ((es == "iam.amazonaws.com") & (out["is_read"] == 0)).astype("int8")
    out["is_logging_tamper"] = en.isin(LOGGING_TAMPER).astype("int8")
    out["is_s3_policy"] = en.isin(S3_POLICY).astype("int8")
    out["is_console_login"] = (en == "ConsoleLogin").astype("int8")
    out["is_sts"] = ((es == "sts.amazonaws.com") &
                     (en.str.startswith("Assume") | en.isin(["GetSessionToken", "GetFederationToken"]))).astype("int8")
    out["is_ec2_change"] = ((es == "ec2.amazonaws.com") & en.isin(EC2_CHANGE)).astype("int8")
    pairs = pd.Series(list(zip(es, en)), index=df.index)
    out["is_secret"] = pairs.isin(SECRET_EVENTS).astype("int8")
    out["is_root"] = (o("ui_type") == "Root").astype("int8")
    return out


def window_features(ev):
    """ev: event table with eventTime (UTC datetime), identity and indicator columns.
    Returns one row per (identity, window_start) with the 18 features."""
    ev = ev.copy()
    ev["window_start"] = ev["eventTime"].dt.floor(WINDOW)
    g = ev.groupby(["identity", "window_start"], sort=False)
    f = pd.DataFrame({
        "event_count": g.size(),
        "n_event_names": g["eventName"].nunique(),
        "n_event_sources": g["eventSource"].nunique(),
        "n_regions": g["awsRegion"].nunique(),
        "n_source_ips": g["sourceIPAddress"].nunique(),
        "n_user_agents": g["userAgent"].nunique(),
        "errors": g["is_error"].sum(),
        "access_denied_count": g["is_access_denied"].sum(),
        "reads": g["is_read"].sum(),
        "iam_write_count": g["is_iam_write"].sum(),
        "logging_tamper_count": g["is_logging_tamper"].sum(),
        "s3_policy_change_count": g["is_s3_policy"].sum(),
        "console_login_count": g["is_console_login"].sum(),
        "sts_count": g["is_sts"].sum(),
        "ec2_change_count": g["is_ec2_change"].sum(),
        "secret_access_count": g["is_secret"].sum(),
        "root_flag": g["is_root"].max(),
    })
    f["error_ratio"] = f.pop("errors") / f["event_count"]
    reads = f.pop("reads")
    f["read_ratio"] = reads / f["event_count"]
    f["write_count"] = f["event_count"] - reads
    return f.reset_index()[["identity", "window_start"] + FEATURES]


# ---------------- PySpark equivalents (used by the streaming pipeline) -------------
def spark_indicators(df):
    from pyspark.sql import functions as F
    en, es, ec = F.coalesce(F.col("eventName"), F.lit("")), F.coalesce(F.col("eventSource"), F.lit("")), F.col("errorCode")
    is_read = F.lit(False)
    for p in READ_PREFIXES:
        is_read = is_read | en.startswith(p)
    secret = F.lit(False)
    for s, n in SECRET_EVENTS:
        secret = secret | ((es == s) & (en == n))
    i = lambda c: c.cast("int")
    return (df.withColumn("is_error", i(ec.isNotNull()))
              .withColumn("is_access_denied", i(F.coalesce(ec, F.lit("")).rlike("AccessDenied|Unauthorized")))
              .withColumn("is_read", i(is_read))
              .withColumn("is_iam_write", i((es == "iam.amazonaws.com") & ~is_read))
              .withColumn("is_logging_tamper", i(en.isin(list(LOGGING_TAMPER))))
              .withColumn("is_s3_policy", i(en.isin(list(S3_POLICY))))
              .withColumn("is_console_login", i(en == "ConsoleLogin"))
              .withColumn("is_sts", i((es == "sts.amazonaws.com") & (en.startswith("Assume") | en.isin("GetSessionToken", "GetFederationToken"))))
              .withColumn("is_ec2_change", i((es == "ec2.amazonaws.com") & en.isin(list(EC2_CHANGE))))
              .withColumn("is_secret", i(secret))
              .withColumn("is_root", i(F.coalesce(F.col("ui_type") == "Root", F.lit(False)))))
