import copy
import unittest
from contextlib import nullcontext
from unittest.mock import patch
from gh_ecosystem import aws_bootstrap as boot
from gh_ecosystem.ingest import load_config
from gh_ecosystem.platform import ROOT

def config():
    c=load_config(ROOT/'config/aws-pipeline.example.yml')
    c['iceberg']['warehouse']='s3://fixture-bucket/main/warehouse'
    c['storage']['spark_raw_dir']='s3a://fixture-bucket/raw'
    c['deployment']['image_pins']={k:'fixture/'+k+'@sha256:'+'a'*64 for k in ('spark','superset','k3s')}
    c['deployment']['ami_id']='ami-'+'a'*17
    c['bootstrap']={'images':{k:'fixture/'+k+'@sha256:'+'b'*64 for k in ('postgres','trino')},
        'warehouses':{'main':'s3://fixture-bucket/main/warehouse','demo':'s3://fixture-bucket/demo/warehouse'},
        'reader_role_arns':{k:'arn:aws:iam::123456789012:role/'+k for k in ('main','demo')},
        'source_revision':'a'*40,'filesystem_uuids':{'state':'a-b','scratch':'c-d'}}
    return c

class BootstrapTests(unittest.TestCase):
    def test_apply_first_start_is_bounded_and_never_deletes(self):
        c=config();commands=[]
        def execute(args,**kwargs):
            commands.append(args)
            if args[:3]==['git','branch','--show-current']:return 'aws-deployment'
            if args[:3]==['git','rev-parse','HEAD']:return c['bootstrap']['source_revision']
            if args[0]=='findmnt':return c['bootstrap']['filesystem_uuids']['state' if args[2].endswith('state') else 'scratch']
            if 'jobs' in args:return '{"items":[]}'
            if args[:3]==['k3d','cluster','list']:return '[{"name":"gh-aws"}]'
            if args[-1].startswith('go-template='):
                return '2099-01-01T00:00:00Z\n10' if 'expires-at' in args[-1] else 'true'
            if args[-1].startswith('jsonpath='):return '10'
            return ''
        with patch.object(boot,'require_ec2'),patch.object(boot.os,'geteuid',return_value=0,create=True), \
             patch.object(boot,'profile_admission_lock',return_value=nullcontext()), \
             patch('gh_ecosystem.deployment.DeploymentTarget.require_active_context'), \
             patch('gh_ecosystem.spark_submit.require_aws_catalog_credentials',return_value='10'), \
             patch('gh_ecosystem.aws_hardening.trusted_checkout'), patch('gh_ecosystem.aws_hardening.import_image'), patch.object(boot,'run',side_effect=execute):
            result=boot.apply(c)
        self.assertEqual(result['status'],'bootstrapped')
        self.assertFalse(any('delete' in cmd for cmd in commands))
        self.assertTrue(any('rollout' in cmd and 'deployment/superset' in cmd for cmd in commands))
        self.assertTrue(all("-n" not in cmd for cmd in commands if "apply" in cmd))
    def test_template_never_formats_or_selects_volumes_by_size(self):
        text=(ROOT/'infra/aws/template.yml').read_text()
        self.assertNotIn('mkfs',text)
        self.assertNotIn('mount_volume 20',text)

    def test_secret_placeholder_rejected(self):
        with self.assertRaises(ValueError):boot.validate_secrets({'kind':'List','items':[]})

    def test_render_has_retained_bound_volumes_scoped_catalogs_and_idle_demo(self):
        objects=boot.manifests(config())
        by={(x['kind'],x['metadata'].get('namespace'),x['metadata']['name']):x for x in objects}
        for name in ('postgres-data','superset-data'):
            pv=by['PersistentVolume',None,'gh-aws-'+name]
            self.assertEqual(pv['spec']['persistentVolumeReclaimPolicy'],'Retain')
            self.assertEqual(by['PersistentVolumeClaim','gh',name]['spec']['volumeName'],pv['metadata']['name'])
        self.assertEqual(by['Deployment','gh','spark-worker']['spec']['replicas'],2)
        self.assertEqual(by['Deployment','gh-demo','spark-worker']['spec']['replicas'],0)
        text=str(objects)
        self.assertNotIn('minio-credentials',text)
        self.assertNotIn('http://minio',text)
        self.assertIn('iceberg_demo.properties',text)
        self.assertIn('gh_demo_catalog',text)
        self.assertIn('superset_config.py',text)

    def test_invalid_scope_pin_or_volume_fails_without_commands(self):
        for change in (lambda c:c['deployment'].update(warehouse_scope='demo'),
                       lambda c:c['bootstrap']['images'].update(trino='latest'),
                       lambda c:c['bootstrap']['warehouses'].update(demo=c['bootstrap']['warehouses']['main'])):
            c=config();change(c)
            with self.assertRaises(ValueError),patch.object(boot,'run') as run:boot.manifests(c)
            run.assert_not_called()

    def test_local_host_cannot_apply(self):
        with patch.object(boot,'require_ec2',side_effect=ValueError('EC2')),patch.object(boot,'run') as run:
            with self.assertRaisesRegex(ValueError,'EC2'):boot.apply(config())
        run.assert_not_called()

    def test_secret_blueprint_contains_no_values_and_explicit_scopes(self):
        specs=boot.secret_requirements()
        self.assertIn(('gh-demo','gh-demo-s3-writer'),[(s['namespace'],s['name']) for s in specs])
        self.assertTrue(all('data' not in s and 'stringData' not in s for s in specs))

    def test_rotating_profiles_mount_only_the_expected_scope_without_session_env(self):
        from gh_ecosystem.aws_credentials import SESSION_KEYS, profile_mount
        from gh_ecosystem.spark_submit import cluster_job

        settings = config()
        settings["deployment"]["credential_mode"] = "rotating-profile"
        objects = boot.manifests(settings)
        pods = [(obj["metadata"]["namespace"], obj["metadata"]["name"], obj["spec"]["template"]["spec"])
                for obj in objects if obj["kind"] == "Deployment"]
        job = cluster_job(settings, "gold-test", job="gold")
        pods.append(("gh", "gold", job["spec"]["template"]["spec"]))
        for namespace, name, pod in pods:
            if name not in {"spark-worker", "trino", "gold"}:
                continue
            scope = "trino" if name == "trino" else ("demo" if namespace == "gh-demo" else "main")
            volume, mount = profile_mount(scope)
            self.assertIn(volume, pod["volumes"])
            self.assertIn(mount, pod["containers"][0]["volumeMounts"])
            self.assertFalse(set(SESSION_KEYS) & {env["name"] for env in pod["containers"][0]["env"]})
