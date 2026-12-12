"""Scoped temporary AWS credentials for explicit sessions or rotating profiles."""
import json
import os
import stat
from datetime import datetime, timezone, timedelta
from pathlib import Path

SESSION_KEYS=('AWS_ACCESS_KEY_ID','AWS_SECRET_ACCESS_KEY','AWS_SESSION_TOKEN')
ROTATING_PROFILE = "rotating-profile"
PROFILE_DIR = "/run/gh-aws"
PROFILE_FILE = PROFILE_DIR + "/config"
SESSION_FILE = "session.json"
HOST_PROFILE = Path(PROFILE_DIR) / "ingest.conf"


def rotating_profile(config):
    mode = config.get("deployment", {}).get("credential_mode", "explicit-session")
    if mode not in {"explicit-session", ROTATING_PROFILE}:
        raise ValueError("Unknown AWS credential mode")
    return mode == ROTATING_PROFILE


def process_profile(session_path):
    return f"[default]\ncredential_process = /bin/cat {session_path}\n"


def profile_environment():
    return {
        "AWS_CONFIG_FILE": PROFILE_FILE,
        "AWS_CREDENTIAL_PROFILES_FILE": PROFILE_FILE,
        "AWS_SHARED_CREDENTIALS_FILE": "/dev/null",
        "AWS_PROFILE": "default",
        "AWS_EC2_METADATA_DISABLED": "true",
    }


def profile_pod_environment():
    return [{"name": name, "value": value} for name, value in profile_environment().items()]


def profile_secret(scope):
    return f"gh-{scope}-aws-profile"


def profile_mount(scope):
    return (
        {"name": "aws-profile", "secret": {"secretName": profile_secret(scope), "defaultMode": 0o444}},
        {"name": "aws-profile", "mountPath": PROFILE_DIR, "readOnly": True},
    )


def require_profile_ready(target, scope, margin=300):
    import subprocess

    fields = ('{{index .metadata.annotations "gh-ecosystem/expires-at"}}\n'
              '{{if and (index .data "config") (index .data "session.json")}}ready{{end}}')
    result = subprocess.run(
        target.kubectl("get", "secret", profile_secret(scope), "-o", "go-template=" + fields,
                       serving=scope == "trino"),
        capture_output=True, text=True, timeout=10,
    )
    lines = result.stdout.splitlines()
    if result.returncode or len(lines) != 2 or lines[1] != "ready":
        raise ValueError(f"Rotating AWS profile for {scope} is missing or incomplete")
    if expiry_time(lines[0]) <= datetime.now(timezone.utc) + timedelta(seconds=max(300, margin)):
        raise ValueError(f"Rotating AWS profile for {scope} has insufficient lifetime")


def expiry_time(value):
    try:
        timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if timestamp.tzinfo is None:
            raise ValueError()
        return timestamp
    except (AttributeError, ValueError):
        raise ValueError("AWS session requires a timestamp with a timezone") from None


def rotating_ingest_environment(source):
    # The host service owns both the profile and the command it refers to.
    mode = HOST_PROFILE.lstat()
    if mode.st_uid != 0 or not stat.S_ISREG(mode.st_mode) or mode.st_mode & 0o077:
        raise ValueError("Rotating ingest profile must be a private root-owned file")
    session_path = HOST_PROFILE.parent / "ingest.json"
    if HOST_PROFILE.read_text(encoding="utf-8") != process_profile(session_path):
        raise ValueError("Unexpected rotating ingest process profile")
    session = json.loads(session_path.read_text(encoding="utf-8"))
    if expiry_time(session.get("Expiration")) <= datetime.now(timezone.utc) + timedelta(minutes=5):
        raise ValueError("Rotating ingest profile has insufficient lifetime")
    env = {name: value for name, value in source.items() if not name.startswith("AWS_")}
    env.update(AWS_CONFIG_FILE=str(HOST_PROFILE), AWS_SHARED_CREDENTIALS_FILE=os.devnull,
               AWS_PROFILE="default", AWS_EC2_METADATA_DISABLED="true", AWS_PAGER="")
    return env

def ingest_environment(config, environ=None):
    source=os.environ if environ is None else environ
    if rotating_profile(config):
        return rotating_ingest_environment(source)
    if not all(source.get(k) for k in SESSION_KEYS):
        raise ValueError('Explicit temporary ingest session required; credential fallback forbidden')
    raw=source.get('GH_INGEST_EXPIRES_AT') or config.get('backfill',{}).get('ingest_expires_at')
    try:
        expiry=datetime.fromisoformat(raw.replace('Z','+00:00'))
        if expiry.tzinfo is None:raise ValueError()
    except (AttributeError,TypeError,ValueError):
        raise ValueError('Ingest session requires an explicit UTC expiration') from None
    margin=config.get('deployment',{}).get('credential_margin_seconds',300)
    timeout=config['inspection']['timeout_seconds']
    if type(margin) is not int or margin<0 or type(timeout) is not int or timeout<=0:
        raise ValueError('Invalid ingest credential lifetime margin')
    if expiry<=datetime.now(timezone.utc)+timedelta(seconds=timeout+margin):
        raise ValueError('Ingest session expires too soon; refresh before retry')
    env={k:v for k,v in source.items() if not k.startswith('AWS_')}
    env.update({k:source[k] for k in SESSION_KEYS})
    env.update(AWS_EC2_METADATA_DISABLED='true',AWS_CONFIG_FILE=os.devnull,
               AWS_SHARED_CREDENTIALS_FILE=os.devnull,AWS_PAGER='')
    return env

def admit_raw(config):
    if config.get('storage',{}).get('backend')=='aws_s3' or config.get('deployment',{}).get('mode')=='aws':
        return ingest_environment(config)
