"""Sanitized Arcus probe diagnostics, never signed request payloads."""

import json
import re
from datetime import datetime, timezone


def definite_reject(result):
    code = str((result.raw or {}).get("status", ""))
    return (
        result.status == "REJECTED"
        and code.isdecimal()
        and 400 <= int(code) < 500
        and int(code) != 408
    )


def receipt(kind, cid, **fields):
    line = json.dumps(
        dict(utc=datetime.now(timezone.utc).isoformat(), kind=kind, cid=cid, **fields)
    )
    print(line, flush=True)
    try:
        with open("arcus_latency_receipts.jsonl", "a", encoding="utf8") as f:
            f.write(line + "\n")
    except OSError:
        print("receipt file unavailable", flush=True)


def reason(raw):
    if not isinstance(raw, dict):
        return ""
    for key in ("rejectionReason", "error", "message", "reason", "detail", "code"):
        value = raw.get(key)
        if isinstance(value, dict):
            value = reason(value)
        if isinstance(value, (str, int)) and value:
            text = str(value)
            if re.search(
                r"(?i)api.?key|secret|signature|private.?key|authorization|bearer", text
            ):
                return "[redacted]"
            return re.sub(r"[a-fA-F0-9]{32,}", "[redacted]", text)[:300]
    return ""
