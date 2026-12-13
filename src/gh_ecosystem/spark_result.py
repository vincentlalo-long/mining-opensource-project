"""Emit bounded result records for Kubernetes container logs."""

import json


def emit_result(marker, result):
    payload = json.dumps(result, ensure_ascii=True)
    if len(payload) <= 8000:
        print(marker + payload, flush=True)
        return
    for offset in range(0, len(payload), 8000):
        print(f"{marker.rstrip('=')}_PART={offset}:{payload[offset:offset + 8000]}", flush=True)
