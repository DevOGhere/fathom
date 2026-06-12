"""Register marketdata.proto with Redpanda's built-in Schema Registry.

Confluent-compatible REST API. Idempotent: re-registering identical schema
returns the existing id. Stdlib only (urllib) — no extra deps.

Usage:
    python scripts/register_schema.py            # register + verify
    SCHEMA_REGISTRY_URL=http://host:port python scripts/register_schema.py
"""
import json
import os
import sys
import urllib.error
import urllib.request
from pathlib import Path

SR_URL = os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:18081").rstrip("/")
SUBJECT = "marketdata-value"
PROTO_PATH = Path(__file__).resolve().parent.parent / "proto" / "marketdata.proto"
CT = "application/vnd.schemaregistry.v1+json"


def _req(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(f"{SR_URL}{path}", data=data, method=method)
    req.add_header("Content-Type", CT)
    with urllib.request.urlopen(req, timeout=10) as r:
        return r.status, json.loads(r.read() or "null")


def main():
    schema_text = PROTO_PATH.read_text()
    print(f"SR: {SR_URL}  subject: {SUBJECT}")

    # Register (idempotent — SR dedupes identical schema bodies)
    try:
        _, reg = _req("POST", f"/subjects/{SUBJECT}/versions",
                      {"schemaType": "PROTOBUF", "schema": schema_text})
    except urllib.error.HTTPError as e:
        print(f"REGISTER FAILED {e.code}: {e.read().decode()}", file=sys.stderr)
        return 1
    schema_id = reg["id"]
    print(f"registered  id={schema_id}")

    # Verify: subject is listed, latest version round-trips PROTOBUF
    _, subjects = _req("GET", "/subjects")
    _, latest = _req("GET", f"/subjects/{SUBJECT}/versions/latest")
    ok = (
        SUBJECT in subjects
        and latest["schemaType"] == "PROTOBUF"
        and latest["id"] == schema_id
    )
    print(f"subjects={subjects}  latest: v{latest['version']} "
          f"type={latest['schemaType']} id={latest['id']}")
    print("VERIFY PASS" if ok else "VERIFY FAILED")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
