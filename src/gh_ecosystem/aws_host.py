"""Offline host installer and least-privilege IAM documents for the single EC2."""

from __future__ import annotations

import re
import shlex
from pathlib import PurePosixPath
from urllib.parse import urlsplit


def _required(value, pattern, label):
    if not isinstance(value, str) or not re.fullmatch(pattern, value):
        raise ValueError('Invalid or missing ' + label)
    return value


def host_script(config):
    """Render only. Running the returned script is an explicit owner operation."""
    if config['deployment'].get('mode') != 'aws':
        raise ValueError('Host bootstrap requires deployment.mode=aws')
    settings = config['bootstrap']
    commit = _required(settings.get('source_revision'), r'[0-9a-f]{40}', 'bootstrap.source_revision')
    mounts = config['deployment']['mounts']
    paths = []
    uuids = []
    for kind in ('state', 'scratch'):
        value = _required(mounts.get(kind), r'/[A-Za-z0-9_/-]+', 'mount ' + kind)
        path = PurePosixPath(value)
        if len(path.parts) < 3 or any(part in ('.', '..') for part in value.split('/')):
            raise ValueError('Unsafe mount path')
        paths.append(path)
        uuids.append(_required(settings['filesystem_uuids'].get(kind),
                               r'[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}', 'filesystem UUID'))
    if (paths[0] == paths[1] or paths[0] in paths[1].parents or paths[1] in paths[0].parents
            or uuids[0] == uuids[1]):
        raise ValueError('State/scratch require distinct non-overlapping mounts and UUIDs')
    tools = settings['host_tools']
    version = _required(tools.get('docker_version'), r'[A-Za-z0-9][A-Za-z0-9.+:~_-]*', 'Docker package version')
    allowed = {'k3d': ('github.com', '/k3d-io/k3d/releases/download/'),
               'kubectl': ('dl.k8s.io', '/release/'),
               'aws_cli': ('awscli.amazonaws.com', '/awscli-exe-linux-x86_64-')}
    artifacts = {}
    for name, (host, prefix) in allowed.items():
        item = tools.get(name, {})
        parsed = urlsplit(item.get('url', ''))
        if (parsed.scheme != 'https' or parsed.netloc != host or not parsed.path.startswith(prefix)
                or parsed.query or parsed.fragment or '..' in parsed.path.split('/')):
            raise ValueError('Invalid pinned download URL for ' + name)
        artifacts[name] = (item['url'], _required(item.get('sha256'), r'[0-9a-f]{64}', name + ' SHA256'))
    lines = ['#!/usr/bin/env bash', 'set -euo pipefail', 'umask 077',
             'test "$(id -u)" = 0 || { echo "Run as root on the authorized EC2" >&2; exit 1; }',
             '. /etc/os-release',
             'test "$ID" = ubuntu && [[ "$VERSION_ID" = 22.04 || "$VERSION_ID" = 24.04 ]] || exit 1',
             'test "$(uname -m)" = x86_64 || exit 1',
             'test "$(cat /sys/class/dmi/id/sys_vendor)" = "Amazon EC2" || exit 1',
             'command -v git >/dev/null || { apt-get update; apt-get install -y git; }',
             'test "$(git branch --show-current)" = aws-deployment || exit 1',
             'test "$(git rev-parse HEAD)" = ' + shlex.quote(commit) + ' || exit 1',
             'test -z "$(git status --porcelain --untracked-files=no)" || { echo "Tracked checkout is dirty" >&2; exit 1; }',
             'test -z "$(find . -path ./.local -prune -o \( ! -user root -o -perm /022 \) -print -quit)" || { echo "Use a root-owned non-writable trusted checkout" >&2; exit 1; }',
             'apt-get update',
             'DEBIAN_FRONTEND=noninteractive apt-get install -y ca-certificates curl unzip make git python3',
             'work=$(mktemp -d)', 'trap \'rm -rf -- "$work"\' EXIT']
    for name, (url, digest) in artifacts.items():
        destination = '"$work/' + name + '"'
        lines += ['curl --fail --location --proto =https --tlsv1.2 ' + shlex.quote(url) + ' -o ' + destination,
                  'printf \'%s  %s\\n\' ' + shlex.quote(digest) + ' ' + destination + ' | sha256sum --check --status']
        if name == 'aws_cli':
            lines += ['unzip -q "$work/aws_cli" -d "$work"',
                      '"$work/aws/install" --update --bin-dir /usr/local/bin --install-dir /usr/local/aws-cli',
                      'chmod -R a+rX /usr/local/aws-cli']
        else:
            lines += ['install -m 0755 ' + destination + ' /usr/local/bin/' + name]
    lines += ['true',
              'mount_verified() {', '  uuid=$1; target=$2',
              '  device=$(blkid -U "$uuid")', '  test -b "$device" || exit 1',
              '  test "$(blkid -s TYPE -o value "$device")" = ext4 || exit 1',
              '  if mountpoint -q "$target"; then',
              '    test "$(findmnt -n -o UUID --target "$target")" = "$uuid" || exit 1',
              '  else', '    mkdir -p "$target"',
              '    test -z "$(find "$target" -mindepth 1 -maxdepth 1 -print -quit)" || exit 1',
              '    mount -t ext4 "UUID=$uuid" "$target"', '  fi',
              '  expected="UUID=$uuid $target ext4 defaults,nofail 0 2"',
              '  existing=$(awk -v target="$target" \'$2 == target {print}\' /etc/fstab)',
              '  if test -n "$existing"; then', '    test "$existing" = "$expected" || exit 1',
              '  else', '    printf \'%s\\n\' "$expected" >> /etc/fstab', '  fi', '}',
              *['mount_verified ' + shlex.quote(uid) + ' ' + shlex.quote(str(path))
                for uid, path in zip(uuids, paths)],
              'test -z "$(git status --porcelain --untracked-files=no)" || exit 1',
              'install -d -m 0755 /etc/docker /etc/containerd /etc/systemd/system/docker.service.d /etc/systemd/system/containerd.service.d',
              'python3 - '+shlex.quote(str(paths[1]))+' <<\'PY_STORAGE\'',
              'import json, pathlib, sys',
              'scratch=sys.argv[1]',
              'configs={"/etc/docker/daemon.json":json.dumps({"data-root":scratch+"/docker"}),"/etc/containerd/config.toml":"version = 3\\nroot = "+json.dumps(scratch+"/containerd")+"\\nstate = \\"/run/containerd\\"\\n"}',
              'for name,text in configs.items():',
              ' p=pathlib.Path(name)',
              ' if p.exists():',
              '  same=(json.loads(p.read_text())==json.loads(text)) if name.endswith(".json") else p.read_text().strip()==text.strip()',
              '  if not same: raise SystemExit("Existing runtime config differs; review manually: "+name)',
              ' else:',
              '  legacy=pathlib.Path("/var/lib/docker" if name.endswith(".json") else "/var/lib/containerd")',
              '  if legacy.exists() and any(legacy.iterdir()): raise SystemExit("Existing runtime data; no automatic migration")',
              '  p.write_text(text)',
              'PY_STORAGE',
              'test -e /etc/systemd/system/docker.service.d/storage.conf || printf "[Unit]\\nRequiresMountsFor=%s %s\\n" '+shlex.quote(str(paths[0]))+' '+shlex.quote(str(paths[1]))+' > /etc/systemd/system/docker.service.d/storage.conf',
              'test -e /etc/systemd/system/containerd.service.d/storage.conf || printf "[Unit]\\nRequiresMountsFor=%s\\n" '+shlex.quote(str(paths[1]))+' > /etc/systemd/system/containerd.service.d/storage.conf',
              'grep -F '+shlex.quote(str(paths[1]))+' /etc/systemd/system/docker.service.d/storage.conf >/dev/null || exit 1',
              'grep -F '+shlex.quote(str(paths[0]))+' /etc/systemd/system/docker.service.d/storage.conf >/dev/null || exit 1',
              'grep -F '+shlex.quote(str(paths[1]))+' /etc/systemd/system/containerd.service.d/storage.conf >/dev/null || exit 1',
              'systemctl daemon-reload',
              'DEBIAN_FRONTEND=noninteractive apt-get install -y '+shlex.quote('docker.io='+version),
              'systemctl enable --now containerd docker',
              'docker version', 'k3d version', 'kubectl version --client', 'aws --version']
    return '\n'.join(lines) + '\n'


def _document(statements):
    return {'Version': '2012-10-17', 'Statement': statements}


def iam_policies(config):
    """Render attachable policies/trust and bucket guardrails without AWS calls.

    Trino receives a separate base session that can only assume reader roles,
    never host/writer credentials or IMDS fallback. Scoped session credentials
    are issued by the authorized owner, never discovered by bootstrap tooling.
    """
    account = _required(config['infra'].get('account_id'), r'\d{12}', 'account ID')
    bucket = _required(config['infra'].get('bucket_name'), r'[a-z0-9][a-z0-9-]{1,61}[a-z0-9]', 'bucket name')
    settings = config['bootstrap']
    role_pattern = r'arn:aws:iam::' + account + r':role/[A-Za-z0-9_+=,.@/-]+'
    principal = _required(settings.get('operator_role_arn'), role_pattern, 'owner operator principal ARN')
    trino_base = _required(settings.get('trino_base_role_arn'), role_pattern, 'Trino base role ARN')
    readers = {scope: _required(settings['reader_role_arns'].get(scope), role_pattern, scope + ' reader ARN')
               for scope in ('main', 'demo')}
    if len(set([principal, trino_base, *readers.values()])) != 4:
        raise ValueError('Operator, Trino base and scoped reader roles must be distinct')
    raw_uri = urlsplit(config['storage']['spark_raw_dir'])
    if raw_uri.scheme not in ('s3', 's3a') or raw_uri.netloc != bucket or raw_uri.query or raw_uri.fragment:
        raise ValueError('Raw URI must use the configured bucket')
    prefixes = {'raw': raw_uri.path.strip('/')}
    for scope in ('main', 'demo'):
        uri = urlsplit(settings['warehouses'][scope])
        if uri.scheme != 's3' or uri.netloc != bucket or uri.query or uri.fragment:
            raise ValueError('Warehouse must use the configured S3 bucket')
        prefixes[scope] = uri.path.strip('/')
        if prefixes[scope].split('/').count(scope) != 1 or any(
                other in prefixes[scope].split('/') for other in ('main', 'demo') if other != scope):
            raise ValueError('Warehouse must use its exact main/demo scope')
    for value in prefixes.values():
        if not re.fullmatch(r'[A-Za-z0-9_-]+(?:/[A-Za-z0-9_-]+)*', value):
            raise ValueError('Unsafe or empty object prefix')
    values = list(prefixes.values())
    if any(a == b or a.startswith(b + '/') or b.startswith(a + '/')
           for i, a in enumerate(values) for b in values[i+1:]):
        raise ValueError('Raw/main/demo prefixes must not overlap')
    arn = 'arn:aws:s3:::' + bucket

    def listing(selected):
        return {'Effect': 'Allow', 'Action': ['s3:ListBucket'], 'Resource': arn,
                'Condition': {'StringLike': {'s3:prefix': [p + suffix for p in selected for suffix in ('', '/*')]}}}

    trust = _document([{'Effect': 'Allow', 'Principal': {'AWS': principal}, 'Action': 'sts:AssumeRole'}])
    reader_trust = _document([{'Effect': 'Allow', 'Principal': {'AWS': trino_base}, 'Action': 'sts:AssumeRole'}])
    result = {}
    for scope in ('main', 'demo'):
        prefix = prefixes[scope]
        reads = {'Effect': 'Allow', 'Action': ['s3:GetObject'], 'Resource': arn + '/' + prefix + '/*'}
        result[scope + '_reader'] = {'role_arn': readers[scope], 'trust': reader_trust,
                                     'policy': _document([listing([prefix]), reads])}
        result[scope + '_writer'] = {'trust': trust, 'policy': _document([
            listing([prefix, prefixes['raw']]), reads,
            {'Effect': 'Allow', 'Action': ['s3:GetObject'], 'Resource': arn + '/' + prefixes['raw'] + '/*'},
            {'Effect': 'Allow', 'Action': ['s3:PutObject', 's3:DeleteObject', 's3:AbortMultipartUpload',
                                          's3:ListMultipartUploadParts'], 'Resource': arn + '/' + prefix + '/*'}])}
    raw = arn + '/' + prefixes['raw'] + '/*'
    result['ingest'] = {'trust': trust, 'policy': _document([listing([prefixes['raw']]),
        {'Effect': 'Allow', 'Action': ['s3:GetObject'], 'Resource': raw},
        {'Effect': 'Allow', 'Action': ['s3:PutObject'], 'Resource': raw,
         'Condition': {'StringEquals': {'s3:if-none-match': '*'}}}])}
    result['trino_base_policy'] = _document([{'Effect': 'Allow', 'Action': ['sts:AssumeRole'],
                                             'Resource': list(readers.values())}])
    result['trino_base'] = {'role_arn': trino_base, 'trust': trust, 'policy': result['trino_base_policy']}
    result['bucket_policy'] = _document([
        {'Sid': 'DenyInsecureTransport', 'Effect': 'Deny', 'Principal': '*', 'Action': 's3:*',
         'Resource': [arn, arn + '/*'], 'Condition': {'Bool': {'aws:SecureTransport': 'false'}}},
        {'Sid': 'DenyRawMutation', 'Effect': 'Deny', 'Principal': '*',
         'Action': ['s3:DeleteObject', 's3:DeleteObjectVersion'], 'Resource': raw},
        {'Sid': 'RequireRawConditionalCreate', 'Effect': 'Deny', 'Principal': '*',
         'Action': ['s3:PutObject'], 'Resource': raw,
         'Condition': {'StringNotEquals': {'s3:if-none-match': '*'}}}])
    return result
