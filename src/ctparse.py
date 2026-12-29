"""Parsing of raw CloudTrail sources into a flat, typed event table.

Only the fields needed for feature engineering and for the Sigma rules are kept.
Nested objects used by Sigma rules are retained as JSON strings.
"""
import gzip, json, hashlib, os
import pandas as pd

NESTED = ["requestParameters", "responseElements", "additionalEventData"]
COLS = ["eventTime", "eventSource", "eventName", "awsRegion", "sourceIPAddress",
        "userAgent", "errorCode", "errorMessage", "eventType", "ui_type", "ui_arn",
        "ui_accessKeyId", "ui_principalId", "ui_issuer_type"] + NESTED


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def flatten(rec):
    ui = rec.get("userIdentity") or {}
    issuer = ((ui.get("sessionContext") or {}).get("sessionIssuer") or {})
    row = {
        "eventID": rec.get("eventID"),
        "eventTime": rec.get("eventTime"),
        "eventSource": rec.get("eventSource"),
        "eventName": rec.get("eventName"),
        "awsRegion": rec.get("awsRegion"),
        "sourceIPAddress": rec.get("sourceIPAddress"),
        "userAgent": rec.get("userAgent"),
        "errorCode": rec.get("errorCode"),
        "errorMessage": rec.get("errorMessage"),
        "eventType": rec.get("eventType"),
        "ui_type": ui.get("type"),
        "ui_arn": ui.get("arn"),
        "ui_accessKeyId": ui.get("accessKeyId"),
        "ui_principalId": ui.get("principalId"),
        "ui_issuer_type": issuer.get("type"),
        "ui_invokedBy": ui.get("invokedBy"),
    }
    for k in NESTED:
        v = rec.get(k)
        row[k] = None if v is None else json.dumps(v, sort_keys=True)
    return row


def is_cloudtrail(rec):
    return isinstance(rec, dict) and all(k in rec for k in ("eventTime", "eventName", "eventSource"))


def read_flaws_file(path):
    with gzip.open(path, "rt") as f:
        data = json.load(f)
    return [flatten(r) for r in data["Records"]]


def read_splunk_file(path):
    """Splunk Attack Data files are newline-delimited JSON. Lines that are not raw
    CloudTrail records (Splunk search exports, risk events, OCSF/Security Lake) are
    rejected and counted."""
    kept, rejected = [], 0
    with open(path, "r", errors="replace") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
            except json.JSONDecodeError:
                rejected += 1
                continue
            if isinstance(rec, dict) and "Records" in rec:
                for r in rec["Records"]:
                    (kept.append(flatten(r)) if is_cloudtrail(r) else None)
            elif is_cloudtrail(rec):
                kept.append(flatten(rec))
            else:
                rejected += 1
    return kept, rejected
