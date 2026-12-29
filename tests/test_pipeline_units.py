"""Unit tests for the artefact (Chapter 3, Section 3.5: unit tests of feature functions)."""
import sys, json
import pandas as pd
import pytest

sys.path.insert(0, "./src")
import features as fx
import sigma2spark as s2s


def ev(**kw):
    base = {"eventID": None, "eventTime": pd.Timestamp("2020-01-01 10:01", tz="UTC"), "eventSource": "s3.amazonaws.com",
            "eventName": "ListBuckets", "awsRegion": "us-east-1", "sourceIPAddress": "198.51.100.1", "userAgent": "aws-cli",
            "errorCode": None, "errorMessage": None, "eventType": "AwsApiCall", "ui_type": "IAMUser",
            "ui_arn": "arn:aws:iam::111111111111:user/a", "ui_accessKeyId": None, "ui_principalId": None,
            "ui_issuer_type": None, "requestParameters": None, "responseElements": None, "additionalEventData": None}
    base.update(kw)
    return base


@pytest.fixture(scope="module")
def toy():
    rows = [ev(), ev(eventName="StopLogging", eventSource="cloudtrail.amazonaws.com"),
            ev(eventName="CreateAccessKey", eventSource="iam.amazonaws.com", errorCode="AccessDenied"),
            ev(eventTime=pd.Timestamp("2020-01-01 10:07", tz="UTC"), ui_arn=None, ui_accessKeyId="AKIAEXAMPLE"),
            ev(ui_arn=None, ui_type="AWSAccount", sourceIPAddress="203.0.113.9")]
    return pd.DataFrame(rows)


def test_identity_key_fallbacks(toy):
    k = fx.identity_key(toy)
    assert k.iloc[0] == "arn:aws:iam::111111111111:user/a"
    assert k.iloc[3] == "AKIAEXAMPLE"
    assert k.iloc[4] == "anon:203.0.113.9"


def test_event_indicators(toy):
    ind = fx.add_indicators(toy)
    assert ind.loc[0, "is_read"] == 1 and ind.loc[1, "is_logging_tamper"] == 1
    assert ind.loc[2, "is_iam_write"] == 1 and ind.loc[2, "is_access_denied"] == 1 and ind.loc[2, "is_error"] == 1


def test_window_features_values(toy):
    d = toy.assign(identity=fx.identity_key(toy)); d = pd.concat([d, fx.add_indicators(d)], axis=1)
    w = fx.window_features(d)
    a = w[(w.identity == "arn:aws:iam::111111111111:user/a")].iloc[0]
    assert len(fx.FEATURES) == 18
    assert a.event_count == 3 and a.n_event_sources == 3 and a.logging_tamper_count == 1
    assert abs(a.error_ratio - 1 / 3) < 1e-9 and abs(a.read_ratio - 1 / 3) < 1e-9 and a.write_count == 2
    assert len(w) == 3                       # AKIA event falls in a different identity/window


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession
    s = SparkSession.builder.master("local[1]").config("spark.sql.session.timeZone", "UTC") \
        .config("spark.ui.enabled", "false").getOrCreate()
    yield s
    s.stop()


def test_spark_indicators_match_pandas(spark, toy):
    pdf = toy.drop(columns=["eventTime"]).astype(object).where(toy.drop(columns=["eventTime"]).notna(), None)
    sdf = spark.createDataFrame(pdf.to_dict("records"), schema=", ".join(f"{c} string" for c in pdf.columns))
    got = fx.spark_indicators(sdf).toPandas()
    exp = fx.add_indicators(toy)
    for c in exp.columns:
        assert got[c].tolist() == exp[c].tolist(), c


def test_sigma_translation_positive_and_negative(spark):
    rules = {r["file"]: r for r in s2s.load_rules("./data/raw/sigma_rules")}
    r = rules["aws_cloudtrail_disable_logging.yml"]
    df = spark.createDataFrame([("cloudtrail.amazonaws.com", "StopLogging"), ("cloudtrail.amazonaws.com", "LookupEvents"),
                                ("s3.amazonaws.com", "StopLogging")], "eventSource string, eventName string")
    assert [x[0] for x in df.select(r["expr"]).collect()] == [True, False, False]


def test_sigma_condition_with_not_filter(spark):
    det = {"selection": {"eventName": "ConsoleLogin"}, "filter": {"errorCode": None}}
    sels = {k: s2s.selection_expr(v) for k, v in det.items()}
    e = s2s.condition_expr("selection and not filter", sels)
    df = spark.createDataFrame([("ConsoleLogin", None), ("ConsoleLogin", "Failed")], "eventName string, errorCode string")
    assert [x[0] for x in df.select(e).collect()] == [False, True]


def test_all_rules_compile():
    assert len(s2s.load_rules("./data/raw/sigma_rules")) == 58
