"""Validate immutable S3 raw objects against the verified archive manifest."""

from __future__ import annotations

import base64
import gzip
import json
import re
import subprocess
import zlib
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

from gh_ecosystem.ingest import parse_hour, read_manifest, sha256_file


class S3OperationError(RuntimeError):
    def __init__(self, operation, hour, code):
        super().__init__(f"S3 {operation} failed for {hour} ({code})")
        self.code = code


@dataclass(frozen=True)
class S3RawStore:
    bucket: str
    prefix: str
    region: str
    timeout_seconds: int
    expires_at: str | None = None
    credential_mode: str = "explicit-session"

    @classmethod
    def from_config(cls, config):
        settings = config["storage"]
        uri = urlsplit(settings["spark_raw_dir"])
        if (uri.scheme not in {"s3", "s3a"} or uri.query or uri.fragment
                or not re.fullmatch(r"[a-z0-9][a-z0-9-]{1,61}[a-z0-9]", uri.netloc)):
            raise ValueError("AWS raw storage needs a plain S3 URI with a valid bucket name")
        prefix = uri.path.strip("/")
        if prefix and any(not re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9._-]*", part)
                          for part in prefix.split("/")):
            raise ValueError("Invalid AWS raw object prefix")
        region = settings.get("s3_region")
        if not isinstance(region, str) or not re.fullmatch(r"[a-z][a-z0-9-]+", region):
            raise ValueError("AWS raw storage requires storage.s3_region")
        timeout = config["inspection"]["timeout_seconds"]
        if type(timeout) is not int or timeout <= 0:
            raise ValueError("inspection.timeout_seconds must be positive")
        return cls(uri.netloc, prefix, region, timeout, config.get("backfill", {}).get("ingest_expires_at"),
                   config.get("deployment", {}).get("credential_mode", "explicit-session"))

    def request(self, operation, hour, *args):
        from gh_ecosystem.aws_credentials import ingest_environment
        env = ingest_environment({
            "inspection": {"timeout_seconds": self.timeout_seconds},
            "backfill": {"ingest_expires_at": self.expires_at},
            "deployment": {"credential_mode": self.credential_mode},
        })
        parse_hour(hour)
        key = f"{hour}.json.gz"
        if self.prefix:
            key = f"{self.prefix}/{key}"
        result = subprocess.run(
            ["aws", "s3api", operation, "--bucket", self.bucket, "--key", key,
             "--region", self.region, "--output", "json", "--no-cli-pager", *args],
            capture_output=True, text=True, timeout=self.timeout_seconds, env=env,
        )
        if result.returncode == 0:
            return result
        match = re.search(r"An error occurred \(([^)]+)\)", result.stderr)
        code = match[1] if match else "unknown"
        raise S3OperationError(operation, hour, code)

    def verify(self, row):
        try:
            result = self.request("head-object", row["hour"])
        except S3OperationError as error:
            if error.code in {"404", "NotFound", "NoSuchKey"}:
                return False
            raise
        metadata = json.loads(result.stdout)
        if (metadata.get("ContentLength") != int(row["compressed_bytes"])
                or (metadata.get("Metadata") or {}).get("sha256") != row["sha256"]):
            raise ValueError(f"Immutable raw object size or checksum mismatch for {row['hour']}")
        return True

    def put_if_absent(self, row, path):
        hour = row["hour"]
        checksum = base64.b64encode(bytes.fromhex(row["sha256"])).decode("ascii")
        for attempt in range(2):
            conflict = False
            try:
                self.request(
                    "put-object", hour, "--body", str(path), "--if-none-match", "*",
                    "--metadata", f"sha256={row['sha256']}", "--checksum-sha256", checksum,
                )
            except S3OperationError as error:
                if error.code in {"409", "ConditionalRequestConflict"}:
                    conflict = True
                elif error.code not in {"412", "PreconditionFailed"}:
                    raise
            if self.verify(row):
                return
            if not conflict or attempt == 1:
                raise ValueError(f"Raw object missing after conditional stage for {hour}")


def checked_local_archive(row, chunk_bytes):
    path = Path(row["local_path"])
    if path.stat().st_size != int(row["compressed_bytes"]) or sha256_file(path, chunk_bytes) != row["sha256"]:
        raise ValueError(f"Local raw archive checksum mismatch for {row['hour']}")
    try:
        with gzip.open(path, "rb") as stream:
            while stream.read(chunk_bytes):
                pass
    except (OSError, EOFError, zlib.error) as error:
        raise ValueError(f"Local raw archive is invalid gzip for {row['hour']}") from error
    return path


def validated_rows(config, rows):
    base = config["source"]["base_url"].rstrip("/")
    seen = set()
    for row in rows:
        hour = row["hour"]
        parse_hour(hour)
        if hour in seen:
            raise ValueError(f"Duplicate manifest hour: {hour}")
        seen.add(hour)
        if (row["status"] != "ok" or row["source_url"] != f"{base}/{hour}.json.gz"
                or not re.fullmatch(r"[0-9a-f]{64}", row["sha256"])
                or not re.fullmatch(r"[1-9][0-9]*", row["compressed_bytes"])
                or not (row["ingested_at"] or row["downloaded_at"])):
            raise ValueError(f"Invalid verified raw manifest row for {hour}")
    return rows


def load_staged_rows(config, hours):
    """Select exactly the requested hours and verify each remote object with HEAD."""
    manifest = read_manifest(config["inspection"]["manifest_path"])
    if not hours:
        raise ValueError("Pre-staged input requires at least one hour")
    rows = []
    for hour in hours:
        parse_hour(hour)
        if hour not in manifest:
            raise ValueError(f"No verified manifest row for {hour}")
        rows.append(manifest[hour])
    validated_rows(config, rows)
    store = S3RawStore.from_config(config)
    for row in rows:
        if not store.verify(row):
            raise ValueError(f"Pre-staged raw object missing for {row['hour']}")
    return rows


def stage_s3(config, rows):
    store = S3RawStore.from_config(config)
    chunk_bytes = config["inspection"]["chunk_bytes"]
    if type(chunk_bytes) is not int or chunk_bytes <= 0:
        raise ValueError("inspection.chunk_bytes must be positive")
    pending = []
    for row in validated_rows(config, rows):
        if not store.verify(row):
            pending.append((row, checked_local_archive(row, chunk_bytes)))
    for row, path in pending:
        store.put_if_absent(row, path)
