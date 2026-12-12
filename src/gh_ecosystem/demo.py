"""Fixed demo warehouse with catalog-only reset; raw and S3 files are retained."""

import argparse
import copy
import json
from pathlib import Path
from urllib.parse import urlsplit

from gh_ecosystem import spark_submit
from gh_ecosystem.deployment import profile_admission_lock, resolve_target
from gh_ecosystem.ingest import load_config
from gh_ecosystem.raw_store import S3RawStore
from gh_ecosystem.spark_runtime import create_spark, iceberg_warehouse, sql_identifier


def validate_demo_config(config):
    target = resolve_target(config)
    if (target.mode != 'aws' or config['deployment'].get('warehouse_scope') != 'demo'
            or target.namespace != 'gh-demo' or target.trino_catalog != 'iceberg_demo'):
        raise ValueError('Demo requires AWS demo scope, gh-demo and iceberg_demo')
    warehouse = iceberg_warehouse(config)
    if config['iceberg'].get('catalog_type') != 'jdbc':
        raise ValueError('Demo requires the JDBC Iceberg catalog implementation')
    uri = config['iceberg']['jdbc_uri']
    if (not uri.startswith('jdbc:postgresql://')
            or urlsplit(uri[5:]).path != '/gh_demo_catalog'
            or urlsplit(uri[5:]).query or urlsplit(uri[5:]).fragment):
        raise ValueError('Demo requires the separate gh_demo_catalog JDBC database')
    if (config['storage'].get('backend') != 'aws_s3'
            or config['storage'].get('raw_input') != 'pre_staged'):
        raise ValueError('Demo must share immutable pre_staged raw through aws_s3')
    raw = S3RawStore.from_config(config)
    curated = urlsplit(warehouse)
    if raw.bucket == curated.netloc:
        left, right = raw.prefix.strip('/'), curated.path.strip('/')
        if not left or left == right or left.startswith(right + '/') or right.startswith(left + '/'):
            raise ValueError('Demo warehouse and immutable raw prefixes must not overlap')
    sql_identifier(config['iceberg']['catalog_name'])
    return warehouse


def reset_tables(spark, config, *, apply=False):
    """Validate all locations first, then unregister tables without PURGE.

    Iceberg DROP TABLE without PURGE removes catalog pointers only. Retained
    files make interrupted reset safe to repeat and prevent S3 cleanup mistakes.
    """
    warehouse = validate_demo_config(config)
    catalog = config['iceberg']['catalog_name']
    tables = []
    for namespace in ('bronze', 'silver', 'gold'):
        schema = '.'.join(sql_identifier(p) for p in (catalog, namespace))
        if not spark.catalog.databaseExists(f'{catalog}.{namespace}'):
            continue
        for table in spark.catalog.listTables(f'{catalog}.{namespace}'):
            if table.isTemporary:
                raise ValueError('Temporary tables are not valid demo reset targets')
            qualified = schema + '.' + sql_identifier(table.name)
            rows = spark.sql('DESCRIBE TABLE EXTENDED ' + qualified).collect()
            locations = [row.data_type for row in rows if row.col_name.strip() == 'Location']
            if len(locations) != 1 or not locations[0].startswith(warehouse + '/'):
                raise ValueError('Demo table location is outside the demo warehouse')
            # Reject traversal even though reset never deletes physical data.
            if any(part in ('.', '..') for part in urlsplit(locations[0]).path.split('/')):
                raise ValueError('Demo table location contains traversal')
            tables.append((f'{catalog}.{namespace}.{table.name}', qualified))
    if apply:
        for _, qualified in tables:
            spark.sql('DROP TABLE IF EXISTS ' + qualified)
    return {'status': 'success', 'warehouse': warehouse, 'tables': [t[0] for t in tables],
            'applied': apply, 'files_deleted': False}


def reset_demo(config_path, *, apply=False):
    config = load_config(config_path)
    validate_demo_config(config)
    target = resolve_target(config)
    target.require_active_context()
    config = copy.deepcopy(config)
    config['demo'] = {'reset_apply': apply}
    from gh_ecosystem.platform import check_profile_switch
    with profile_admission_lock(config):
        jobs = json.loads(spark_submit.kube('get', 'jobs', '-A', '-o', 'json',
                                          target=target, capture=True).stdout)['items']
        check_profile_switch(target, jobs, [])
        script = ("import urllib.request; "
                  "print(urllib.request.urlopen('http://127.0.0.1:8080/json/', timeout=5).read().decode())")
        master = json.loads(spark_submit.kube('exec', 'deploy/spark-master', '--', 'python3', '-c',
                                             script, target=target, capture=True).stdout)
        if master.get('activeapps') != []:
            raise ValueError('Demo reset requires no active Spark applications')
        return spark_submit._run_cluster_job(config, target, None, 'demo-reset')


def reset_job_main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', type=Path, required=True)
    args = parser.parse_args(argv)
    config = load_config(args.config)
    validate_demo_config(config)
    spark = create_spark(config, 'gh-demo-reset')
    try:
        result = reset_tables(spark, config, apply=config.get('demo', {}).get('reset_apply') is True)
        print('DEMO_RESET_RESULT=' + json.dumps(result, sort_keys=True))
    finally:
        spark.stop()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', type=Path, required=True)
    parser.add_argument('--apply', action='store_true')
    args = parser.parse_args(argv)
    print(json.dumps(reset_demo(args.config, apply=args.apply), sort_keys=True))


if __name__ == '__main__':
    main()
