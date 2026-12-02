"""Event-specific field extraction for the silver layer."""

import json
from datetime import datetime, timezone
from functools import lru_cache
from pkgutil import get_data

from gh_ecosystem.contracts import utc_timestamp


PAYLOAD_TYPES = {"string": str, "bigint": int, "boolean": bool}


def normalize_timestamp(value):
    """Convert Spark/Python datetimes (naive OS-local or aware) to UTC and validate ISO strings."""
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc)
    return utc_timestamp(value)


def _payload_object(record, context):
    payload = record.get("payload")
    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except json.JSONDecodeError as error:
            raise ValueError(f"{context} payload is invalid JSON") from error
    if not isinstance(payload, dict):
        raise ValueError(f"{context} payload must be a JSON object, got {type(payload).__name__}")
    return payload


def _extract_field(payload, spec, context):
    path = spec["source"]
    value = payload
    for part in path.split("."):
        if not isinstance(value, dict):
            raise ValueError(f"{context} payload.{path} must be inside a JSON object")
        if part not in value or value[part] is None:
            if spec["nullable"]:
                return None
            problem = "missing" if part not in value else "null"
            raise ValueError(f"{context} required field payload.{path} is {problem}")
        value = value[part]

    if spec.get("transform") == "array_length":
        if type(value) is not list:
            raise ValueError(f"{context} payload.{path} must be an array, got {type(value).__name__}")
        return len(value)

    kind = spec["type"]
    if type(value) is not PAYLOAD_TYPES[kind]:
        raise ValueError(f"{context} payload.{path} must be {kind}, got {type(value).__name__}")
    if kind == "bigint" and not -(2**63) <= value < 2**63:
        raise ValueError(f"{context} payload.{path} is outside the signed bigint range")
    return value


def extract_typed_event(record, table):
    """Extract and validate one deduplicated event against its Silver table spec."""
    context = f"{record['event_type']} event_id={record['event_id']}"
    payload = _payload_object(record, context)
    columns = {name: record.get(name) for name in table["common_columns"]}
    columns["created_at"] = normalize_timestamp(columns["created_at"])
    columns.update({
        name: _extract_field(payload, spec, context)
        for name, spec in table["payload_columns"].items()
    })
    return columns


@lru_cache(maxsize=1)
def _push_table_spec():
    contract = json.loads(get_data("gh_ecosystem", "event_contract_v1.json"))
    return next(table for table in contract["silver"] if table.get("event_type") == "PushEvent")


def extract_push_event(record):
    """Extract PushEvent fields using the default v1 contract."""
    if record.get("event_type") != "PushEvent":
        return None
    return extract_typed_event(record, _push_table_spec())
