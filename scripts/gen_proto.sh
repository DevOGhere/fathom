#!/usr/bin/env bash
# Regenerate Python bindings from proto/marketdata.proto.
# Generated *_pb2.py / *_pb2.pyi are gitignored — the .proto is the source of
# truth. Run this before tests or after editing the schema.
set -euo pipefail
cd "$(dirname "$0")/.."

PY="${PYTHON:-python3}"
[ -x .venv/bin/python ] && PY=.venv/bin/python

"$PY" -m grpc_tools.protoc -I proto --python_out=proto --pyi_out=proto proto/marketdata.proto
echo "generated proto/marketdata_pb2.py (+ .pyi)"
