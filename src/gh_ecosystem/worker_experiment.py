"""EXP-025: one pinned analytical query under an explicitly selected worker profile."""

from __future__ import annotations

import argparse
import hashlib
import inspect
import json
import math
import os
import re
import time
import uuid
from datetime import date, datetime, timedelta
from pathlib import Path

from gh_ecosystem.ingest import load_config, parse_hour, utc_now
from gh_ecosystem.scale_experiment import build_scale_query_df, _fetch_spark_ui_json
from gh_ecosystem.spark_runtime import create_spark, sql_identifier


EXPERIMENT_ID = 'EXP-025'
QUERY_ID = 'daily_repo_activity_and_contributor_hhi_top50_v1'
_DIGEST = re.compile(r'[0-9a-f]{64}')


def query_sha256():
    """Identify the actual reused query implementation, including the final ordering."""
    source = inspect.getsource(build_scale_query_df).replace('\r\n', '\n')
    return hashlib.sha256(source.encode('utf-8')).hexdigest()


def _positive_integer(value, field):
    if type(value) is not int or value <= 0:
        raise ValueError(f'{field} must be a positive integer')
    return value


def validate_worker_config(config):
    settings = config.get('worker_experiment')
    if not isinstance(settings, dict):
        raise ValueError('worker_experiment configuration is required')
    _positive_integer(settings.get('snapshot_id'), 'worker_experiment.snapshot_id')
    count = settings.get('expected_workers')
    if type(count) is not int or count not in (1, 2, 4):
        raise ValueError('worker_experiment.expected_workers must be 1, 2 or 4')
    if config['spark'].get('executor_instances') != count:
        raise ValueError('Expected worker count must match configured executor_instances')
    if settings.get('query_id') != QUERY_ID:
        raise ValueError('worker_experiment.query_id does not identify the supported query')
    source = settings.get('source_table')
    if not isinstance(source, str) or len(source.split('.')) != 2:
        raise ValueError('worker_experiment.source_table requires namespace.table')
    for part in [config['iceberg']['catalog_name'], *source.split('.')]:
        sql_identifier(part)
    expected_digest = settings.get('expected_result_digest')
    if expected_digest is not None and (not isinstance(expected_digest, str)
                                        or not _DIGEST.fullmatch(expected_digest)):
        raise ValueError('expected_result_digest must be a SHA-256 digest or null')
    evidence = settings.get('evidence_dir')
    if not isinstance(evidence, str) or not evidence.strip():
        raise ValueError('worker_experiment.evidence_dir is required')
    fixture = settings.get('fixture_mode', False)
    if type(fixture) is not bool:
        raise ValueError('worker_experiment.fixture_mode must be boolean')
    aws = config.get('deployment', {}).get('mode') == 'aws'
    if not aws and not fixture:
        raise ValueError('Local worker experiments require explicit fixture_mode=true')
    if aws and fixture:
        raise ValueError('AWS worker measurements cannot be labelled local fixtures')
    if not config['spark']['master'].startswith('spark://'):
        raise ValueError('Worker measurements require Spark Standalone, including local fixtures')
    archive_hour = settings.get("archive_hour")
    if archive_hour is not None:
        parse_hour(archive_hour)
        if aws and config["deployment"].get("warehouse_scope") != "demo":
            raise ValueError("Single-archive worker measurements on AWS require the demo warehouse")
    return settings



class ExecutorPlacementError(ValueError):
    """The active executors do not yet match the required worker placement."""


def wait_for_executor_inventory(spark, *, expected_workers, timeout_seconds=0,
                                monotonic=time.monotonic, sleep=time.sleep):
    """Wait for replacement executors without including the wait in query timing."""
    if (isinstance(timeout_seconds, bool) or not isinstance(timeout_seconds, (int, float))
            or not math.isfinite(timeout_seconds) or timeout_seconds < 0):
        raise ValueError('Executor recovery timeout must be finite and non-negative')
    deadline = monotonic() + timeout_seconds
    while True:
        try:
            return executor_inventory(_fetch_spark_ui_json(spark, 'executors'),
                                      expected_workers=expected_workers)
        except ExecutorPlacementError:
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise
            sleep(min(1.0, remaining))


def executor_inventory(payload, *, expected_workers):
    """Require one active executor per distinct worker host; never infer missing counts."""
    if not isinstance(payload, list):
        raise ValueError('Spark UI executor inventory is unavailable')
    executors = []
    for item in payload:
        if item.get('id') == 'driver' or item.get('isActive') is not True:
            continue
        identifier = item.get('id')
        address = item.get('hostPort')
        if (not isinstance(identifier, str) or not identifier
                or not isinstance(address, str) or ':' not in address):
            raise ValueError('Spark UI executor identity or host is missing')
        cores = _positive_integer(item.get('totalCores'), 'executor totalCores')
        tasks = item.get('totalTasks')
        if tasks is not None and (type(tasks) is not int or tasks < 0):
            raise ValueError('Invalid executor totalTasks counter')
        executors.append({'id': identifier, 'host': address.rsplit(':', 1)[0],
                          'host_port': address, 'total_cores': cores, 'total_tasks': tasks})
    hosts = {item['host'] for item in executors}
    identifiers = {item['id'] for item in executors}
    if len(executors) != expected_workers or len(hosts) != expected_workers or len(identifiers) != expected_workers:
        raise ExecutorPlacementError('Actual Spark executor/worker placement differs from expected_workers')
    return {'worker_count': len(hosts), 'total_cores': sum(item['total_cores'] for item in executors),
            'executors': sorted(executors, key=lambda item: item['id'])}


def result_digest(rows):
    """Canonical row multiset; floating aggregates use twelve significant digits.

    This tolerates insignificant reduction-order rounding across worker counts.
    Integers remain exact and duplicates remain present in the digest.
    """
    def normalize(value):
        if hasattr(value, 'asDict'):
            return normalize(value.asDict(recursive=True))
        if isinstance(value, dict):
            return {key: normalize(item) for key, item in sorted(value.items())}
        if isinstance(value, (list, tuple)):
            return [normalize(item) for item in value]
        if isinstance(value, float):
            if not math.isfinite(value):
                raise ValueError('Non-finite analytical result')
            return {'float12': format(value, '.12g')}
        if isinstance(value, (date, datetime)):
            return value.isoformat()
        if value is None or isinstance(value, (str, int, bool)):
            return value
        raise ValueError('Unsupported analytical result type')

    canonical = sorted(json.dumps(normalize(row), sort_keys=True, separators=(',', ':')) for row in rows)
    return hashlib.sha256(json.dumps(canonical, separators=(',', ':')).encode()).hexdigest()


def _available_resources():
    """Record driver-visible resources without metadata APIs or secret environment access."""
    result = {'scope': 'driver_visible', 'logical_cpus': os.cpu_count(),
              'affinity_cpus': None, 'memory_available_bytes': None,
              'cgroup_memory_limit_bytes': None, 'cgroup_cpu_max': None}
    if hasattr(os, 'sched_getaffinity'):
        result['affinity_cpus'] = len(os.sched_getaffinity(0))
    try:
        fields = dict(line.split(':', 1) for line in Path('/proc/meminfo').read_text().splitlines())
        result['memory_available_bytes'] = int(fields['MemAvailable'].split()[0]) * 1024
    except (OSError, KeyError, ValueError):
        pass
    try:
        maximum = Path('/sys/fs/cgroup/memory.max').read_text().strip()
        if maximum != 'max':
            limit = int(maximum)
            used = int(Path('/sys/fs/cgroup/memory.current').read_text().strip())
            result['cgroup_memory_limit_bytes'] = limit
            available = max(0, limit - used)
            result['memory_available_bytes'] = min(result['memory_available_bytes'], available) \
                if result['memory_available_bytes'] is not None else available
    except (OSError, ValueError):
        pass
    try:
        result['cgroup_cpu_max'] = Path('/sys/fs/cgroup/cpu.max').read_text().strip()
    except OSError:
        pass
    return result


def _source_table(config):
    return config['iceberg']['catalog_name'] + '.' + config['worker_experiment']['source_table']


def run_worker_benchmark(config, *, spark=None):
    """Run one aggregation. Counts/metadata collection are outside the query timer."""
    settings = validate_worker_config(config)
    owns_session = spark is None
    spark = create_spark(config, app_name='gh-exp-025') if owns_session else spark
    table = _source_table(config)
    quoted = '.'.join(sql_identifier(part) for part in table.split('.'))
    snapshot = settings['snapshot_id']
    try:
        known = spark.sql(f'SELECT snapshot_id FROM {quoted}.snapshots WHERE snapshot_id = {snapshot}').collect()
        if len(known) != 1 or int(known[0].snapshot_id) != snapshot:
            raise ValueError('Pinned Iceberg snapshot does not exist')
        source = spark.read.format('iceberg').option('snapshot-id', str(snapshot)).load(table)
        archive_hour = settings.get("archive_hour")
        if archive_hour is not None:
            expected_source = f"{config['source']['base_url'].rstrip('/')}/{archive_hour}.json.gz"
            sources = source.select("source_file").distinct().limit(2).collect()
            if [row.source_file for row in sources] != [expected_source]:
                raise ValueError("Pinned snapshot must contain exactly the requested GH Archive hour")
        files = spark.read.format('iceberg').option('snapshot-id', str(snapshot)).load(table + '.files')
        input_rows = int(source.count())
        if input_rows <= 0:
            raise ValueError('Pinned input snapshot has no rows')
        input_bytes = sum(int(row.file_size_in_bytes) for row in files.select('file_size_in_bytes').collect())
        if input_bytes <= 0:
            raise ValueError('Pinned snapshot file bytes are unavailable')
        before = executor_inventory(_fetch_spark_ui_json(spark, 'executors'),
                                    expected_workers=settings['expected_workers'])
        query = build_scale_query_df(source)
        app_id = spark.sparkContext.applicationId
        print(f'WORKER_QUERY_STARTED={app_id}', flush=True)
        started = time.perf_counter()
        rows = query.collect()
        elapsed = time.perf_counter() - started
        print(f'WORKER_QUERY_FINISHED={app_id}', flush=True)
        after = wait_for_executor_inventory(
            spark, expected_workers=settings['expected_workers'],
            timeout_seconds=settings.get('recovery_timeout_seconds', 0))
        digest = result_digest(rows)
        expected = settings.get('expected_result_digest')
        if expected is not None and digest != expected:
            raise ValueError('Analytical result digest differs from the expected baseline')
        prior = {item['id']: item['total_tasks'] for item in before['executors']}
        participating = None
        if all(item['total_tasks'] is not None and prior.get(item['id']) is not None
               for item in after['executors']):
            participating = sum(item['total_tasks'] > prior[item['id']] for item in after['executors'])
        return {
            'status': 'success', 'run_id': str(uuid.uuid4()), 'recorded_at': utc_now(),
            'query_id': QUERY_ID, 'query_sha256': query_sha256(), 'source_table': table,
            'snapshot_id': snapshot, 'input_rows': input_rows, 'input_bytes': input_bytes,
            'archive_hour': archive_hour,
            'input_bytes_kind': 'pinned_snapshot_file_bytes_not_measured_scan_bytes',
            'elapsed_seconds': elapsed, 'timer': 'query_collect_only_excludes_count_metadata_and_startup',
            'cache_condition': 'uncontrolled_filesystem_cache_after_input_count_no_dataframe_cache',
            'rows_returned': len(rows), 'result_digest': digest,
            'digest_kind': 'row_multiset_sha256_float_12_significant_digits',
            'correctness': 'matches_expected_digest' if expected is not None else 'observed_digest',
            'expected_result_digest': expected, 'workers': after, 'workers_before': before,
            'participating_workers': participating, 'fixture_mode': settings.get('fixture_mode', False),
            'resources': _available_resources(),
            'settings': {key: config['spark'].get(key) for key in (
                'master', 'executor_instances', 'executor_cores', 'executor_memory', 'driver_memory',
                'driver_memory_overhead', 'shuffle_partitions', 'profile_config')},
            'limitation': 'Logical workers share one physical host; machine-level recovery is not tested.',
        }
    finally:
        if owns_session:
            spark.stop()


def validate_payload(config, payload):
    settings = validate_worker_config(config)
    if payload.get("archive_hour") != settings.get("archive_hour"):
        raise ValueError("Worker evidence does not match the requested archive hour")
    if (payload.get('status') != 'success' or payload.get('snapshot_id') != settings['snapshot_id']
            or payload.get('query_id') != QUERY_ID or payload.get('query_sha256') != query_sha256()
            or payload.get('source_table') != _source_table(config)):
        raise ValueError('Worker benchmark payload identity differs from the requested workload')
    if payload.get('fixture_mode') is not settings.get('fixture_mode', False):
        raise ValueError('Worker benchmark evidence classification differs from the requested workload')
    _positive_integer(payload.get('input_rows'), 'input_rows')
    _positive_integer(payload.get('input_bytes'), 'input_bytes')
    elapsed = payload.get('elapsed_seconds')
    if isinstance(elapsed, bool) or not isinstance(elapsed, (float, int)) or not math.isfinite(elapsed) or elapsed < 0:
        raise ValueError('elapsed_seconds must be a measured finite nonnegative number')
    if not isinstance(payload.get('result_digest'), str) or not _DIGEST.fullmatch(payload['result_digest']):
        raise ValueError('Worker benchmark result digest is missing')
    returned = payload.get('rows_returned')
    if type(returned) is not int or not 1 <= returned <= 50:
        raise ValueError('Worker benchmark rows_returned must be between 1 and 50')
    participating = payload.get('participating_workers')
    if participating is not None and (type(participating) is not int or not 0 <= participating <= settings['expected_workers']):
        raise ValueError('Invalid participating_workers count')
    expected_correctness = 'matches_expected_digest' if settings.get('expected_result_digest') is not None else 'observed_digest'
    if payload.get('correctness') != expected_correctness:
        raise ValueError('Worker benchmark correctness classification is inconsistent')
    if settings.get('expected_result_digest') is not None and payload['result_digest'] != settings['expected_result_digest']:
        raise ValueError('Worker benchmark result differs from the expected baseline digest')
    observed = payload.get('workers', {})
    normalized = executor_inventory([
        {'id': item['id'], 'isActive': True, 'hostPort': item['host_port'],
         'totalCores': item['total_cores'], 'totalTasks': item.get('total_tasks')}
        for item in observed.get('executors', [])
    ], expected_workers=settings['expected_workers'])
    if normalized != observed:
        raise ValueError('Worker benchmark actual resource inventory is inconsistent')
    try:
        if str(uuid.UUID(payload['run_id'])) != payload['run_id']:
            raise ValueError('Noncanonical run ID')
    except (KeyError, ValueError, AttributeError):
        raise ValueError('Worker benchmark run_id must be a canonical UUID') from None
    try:
        recorded = datetime.fromisoformat(payload['recorded_at'].replace('Z', '+00:00'))
        if recorded.tzinfo is None or recorded.utcoffset() != timedelta(0):
            raise ValueError('Not UTC')
    except (KeyError, ValueError, TypeError, AttributeError):
        raise ValueError('Worker benchmark recorded_at must be an ISO-8601 UTC timestamp') from None
    return payload


def publish_evidence(config, payload):
    validate_payload(config, payload)
    from gh_ecosystem.spark_submit import host_path
    directory = host_path(config['worker_experiment']['evidence_dir'])
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / (payload['run_id'] + '.json')
    # Exclusive creation makes retries unable to overwrite an existing run.
    content = json.dumps(payload, sort_keys=True, indent=2, allow_nan=False) + '\n'
    with path.open('x', encoding='utf-8') as stream:
        stream.write(content)
    return path


def payload_to_result(payload, source_file):
    from gh_ecosystem.experiments import ExperimentResult, Measurement
    measurements = [
        Measurement('exp025.wall_seconds', payload['elapsed_seconds'], 'seconds'),
        Measurement('exp025.input_rows', payload['input_rows'], 'events'),
        Measurement('exp025.input_bytes', payload['input_bytes'], 'bytes'),
        Measurement('exp025.worker_count', payload['workers']['worker_count'], 'workers'),
        Measurement('exp025.total_cores', payload['workers']['total_cores'], 'cores'),
        Measurement('exp025.rows_returned', payload['rows_returned'], 'rows'),
        Measurement('exp025.correctness_checked', int(payload['correctness'] == 'matches_expected_digest'), 'boolean'),
    ]
    if payload.get('participating_workers') is not None:
        measurements.append(Measurement('exp025.participating_workers', payload['participating_workers'], 'workers'))
    return ExperimentResult(source_file=Path(source_file).as_posix(), measurements=tuple(measurements),
                            run_id=payload['run_id'], recorded_at=payload['recorded_at'],
                            summary=f"{payload['query_id']}; snapshot={payload['snapshot_id']}; {payload['correctness']}")


def run_worker_experiment(config, config_path):
    from gh_ecosystem import spark_submit
    validate_worker_config(config)
    if config['spark']['master'].startswith('local['):
        env, names = spark_submit.local_environment(config)
        payload = spark_submit.docker_submit(config, config_path, None, env, names, job='exp-025')
    else:
        payload = spark_submit.cluster_submit(config, None, job='exp-025')
    validate_payload(config, payload)
    path = publish_evidence(config, payload)
    return payload_to_result(payload, path)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', type=Path, required=True)
    args = parser.parse_args(argv)
    payload = run_worker_benchmark(load_config(args.config))
    print('EXP_025_RESULT=' + json.dumps(payload, sort_keys=True, allow_nan=False))


if __name__ == '__main__':
    main()
