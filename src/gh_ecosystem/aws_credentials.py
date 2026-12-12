"""Explicit temporary ingest credentials; never consult profile files or metadata."""
import os
from datetime import datetime, timezone, timedelta

SESSION_KEYS=('AWS_ACCESS_KEY_ID','AWS_SECRET_ACCESS_KEY','AWS_SESSION_TOKEN')

def ingest_environment(config, environ=None):
    source=os.environ if environ is None else environ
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
