"""Translate SigmaHQ AWS CloudTrail rules into PySpark Column expressions.

Supports the constructs used by the 58 rules in rules/cloud/aws/cloudtrail:
field maps (AND), lists (OR), list-of-maps (OR of ANDs), the modifiers
contains / startswith / endswith / all / re / fieldref, wildcards, null values,
and conditions with and / or / not / parentheses / '1 of x*' / 'all of x*' / 'them'.
Matching is case-insensitive except for regular expressions, as in the Sigma spec.
"""
import fnmatch, glob, os, re
import yaml
from functools import reduce
from pyspark.sql import functions as F

TOP = {"eventSource": "eventSource", "eventName": "eventName", "errorCode": "errorCode",
       "errorMessage": "errorMessage", "eventType": "eventType", "userAgent": "userAgent",
       "userIdentity.type": "ui_type", "userIdentity.arn": "ui_arn",
       "userIdentity.sessionContext.sessionIssuer.type": "ui_issuer_type",
       "awsRegion": "awsRegion", "sourceIPAddress": "sourceIPAddress"}
NESTED = ("requestParameters", "responseElements", "additionalEventData")


def field_col(name):
    if name in TOP:
        return F.col(TOP[name])
    root = name.split(".")[0]
    if root in NESTED:
        if name == root:
            return F.col(root)
        return F.get_json_object(F.col(root), "$." + name[len(root) + 1:])
    return F.lit(None).cast("string")          # field not present in CloudTrail (e.g. 'status')


def _or(cs):  return reduce(lambda a, b: a | b, cs)
def _and(cs): return reduce(lambda a, b: a & b, cs)


def value_match(col, mods, v):
    if v is None:
        return col.isNull()
    if "fieldref" in mods:
        other = field_col(v)
        return F.lower(col).contains(F.lower(other)) if "contains" in mods else (col == other)
    if "re" in mods:
        return col.rlike(str(v))
    s = str(v).lower() if not isinstance(v, bool) else str(v).lower()
    c = F.lower(col.cast("string"))
    if "contains" in mods:   return c.contains(s)
    if "startswith" in mods: return c.startswith(s)
    if "endswith" in mods:   return c.endswith(s)
    if "*" in s or "?" in s:
        pat = re.escape(s).replace(r"\*", ".*").replace(r"\?", ".")
        return c.rlike("^" + pat + "$")
    return c == s


def field_expr(key, val):
    name, *mods = key.split("|")
    col = field_col(name)
    vals = val if isinstance(val, list) else [val]
    parts = [value_match(col, mods, v) for v in vals]
    expr = _and(parts) if "all" in mods else _or(parts)
    return F.coalesce(expr, F.lit(False))


def selection_expr(sel):
    if isinstance(sel, list):
        if all(isinstance(x, dict) for x in sel):
            return _or([selection_expr(x) for x in sel])
        raise ValueError("keyword lists are not supported")
    return _and([field_expr(k, v) for k, v in sel.items()])


def condition_expr(cond, sels):
    toks = re.findall(r"\(|\)|[\w\*\.]+", cond)
    pos = [0]
    def peek(): return toks[pos[0]] if pos[0] < len(toks) else None
    def take(): pos[0] += 1; return toks[pos[0] - 1]
    def names(pat): return [n for n in sels if fnmatch.fnmatch(n, "*" if pat == "them" else pat)]
    def atom():
        t = take()
        if t == "(":
            e = expr(); take(); return e
        if t == "not":
            return ~atom()
        if t in ("1", "all") and peek() == "of":
            take(); ns = names(take())
            es = [sels[n] for n in ns]
            return _or(es) if t == "1" else _and(es)
        return sels[t]
    def conj():
        e = atom()
        while peek() == "and":
            take(); e = e & atom()
        return e
    def expr():
        e = conj()
        while peek() == "or":
            take(); e = e | conj()
        return e
    return expr()


def load_rules(rule_dir):
    rules = []
    for p in sorted(glob.glob(os.path.join(rule_dir, "*.yml"))):
        y = yaml.safe_load(open(p))
        det = dict(y["detection"])
        cond = det.pop("condition")
        cond = cond[0] if isinstance(cond, list) else cond
        det.pop("timeframe", None)
        sels = {k: selection_expr(v) for k, v in det.items()}
        rules.append({"id": y.get("id"), "title": y["title"], "level": y.get("level"),
                      "file": os.path.basename(p), "condition": cond,
                      "expr": condition_expr(cond, sels)})
    return rules
