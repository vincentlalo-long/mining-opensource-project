"""Offline AWS stack rendering and guarded, explicit EC2 bootstrap execution."""
from __future__ import annotations
import argparse
import copy
import json
import os
import re
import subprocess
import sys
from pathlib import Path
from urllib.parse import urlsplit
from gh_ecosystem.aws_credentials import profile_mount, profile_pod_environment, require_profile_ready, rotating_profile
from gh_ecosystem.ingest import load_config
from gh_ecosystem.deployment import resolve_target, profile_admission_lock, S3_SECRET_VERSION_ANNOTATION
from gh_ecosystem import platform
from gh_ecosystem.spark_runtime import AWS_SESSION_ENV

ROOT=platform.ROOT

def run(command, *, data=None):
    print('Bootstrap stage: '+command[0]+' '+(' '.join(command[1:3]) if command[0] not in ('bash','kubectl') else '(scoped operation)'),file=sys.stderr,flush=True)
    try:
        result=subprocess.run(command,input=data,text=True,capture_output=True,timeout=600)
    except subprocess.TimeoutExpired:
        raise RuntimeError('Bootstrap stage timed out after 600 seconds: '+command[0]) from None
    if result.returncode:
        raise RuntimeError('Bootstrap command failed: '+command[0]+' exit='+str(result.returncode)+'; inspect service events/logs through the pinned context (Secret output suppressed)')
    return result.stdout

def require_ec2():
    if sys.platform!='linux' or Path('/sys/class/dmi/id/sys_vendor').read_text().strip()!='Amazon EC2':
        raise ValueError('Bootstrap apply is allowed only on the target EC2')

def validate(config):
    target=resolve_target(config)
    if target.mode!='aws' or target.namespace!='gh' or config['deployment'].get('warehouse_scope')!='main':
        raise ValueError('Bootstrap requires the main AWS gh deployment')
    plan=platform.infrastructure_plan(config)
    if not plan['image_pins'] or not plan['ami_id']:raise ValueError('Explicit image and AMI pins required')
    settings=config['bootstrap']
    for image in settings['images'].values():
        if not isinstance(image,str) or not re.fullmatch(r'[^\s@]+@sha256:[0-9a-f]{64}',image):
            raise ValueError('Bootstrap service images require digests')
    if set(settings['images'])!={'postgres','trino'}:raise ValueError('Require postgres and trino images')
    if not re.fullmatch('[0-9a-f]{40}',settings.get('source_revision','')):raise ValueError('Pin source_revision')
    roots=settings['warehouses']
    if config['iceberg']['warehouse']!=roots['main']:raise ValueError('Main warehouse configuration differs')
    for scope in ('main','demo'):
        c=copy.deepcopy(config);c['deployment']['warehouse_scope']=scope;c['iceberg']['warehouse']=roots[scope]
        from gh_ecosystem.spark_runtime import iceberg_warehouse
        iceberg_warehouse(c)
        raw=urlsplit(config['storage']['spark_raw_dir']);curated=urlsplit(roots[scope])
        if raw.netloc==curated.netloc:
            a,b=raw.path.strip('/'),curated.path.strip('/')
            if not a or a==b or a.startswith(b+'/') or b.startswith(a+'/'):raise ValueError('Raw/warehouse overlap')
    if roots['main']==roots['demo']:raise ValueError('Warehouses must be separate')
    for arn in settings['reader_role_arns'].values():
        if not re.fullmatch(r'arn:aws:iam::[0-9]{12}:role/[A-Za-z0-9+=,.@_/-]+',arn):raise ValueError('Reader role ARN required')
    return target,plan

def secret_requirements(config=None):
    specs=[{'namespace':'gh','name':'postgres-credentials','keys':['POSTGRES_USER','POSTGRES_PASSWORD']},
           {'namespace':'gh','name':'gh-catalog-passwords','keys':['GH_'+s+'_JDBC_'+r+'_PASSWORD' for s in ('MAIN','DEMO') for r in ('WRITER','READER')]},
           {'namespace':'gh','name':'gh-trino-credentials','keys':['AWS_ACCESS_KEY_ID','AWS_SECRET_ACCESS_KEY','AWS_SESSION_TOKEN','GH_MAIN_JDBC_READER_PASSWORD','GH_DEMO_JDBC_READER_PASSWORD'],'annotations':['gh-ecosystem/expires-at']},
           {'namespace':'gh','name':'superset-secret','keys':['SUPERSET_SECRET_KEY','SUPERSET_ADMIN_PASSWORD']}]
    for scope,ns in [('main','gh'),('demo','gh-demo')]:
        specs.extend([{'namespace':ns,'name':f'gh-{scope}-jdbc-writer','keys':['POSTGRES_USER','POSTGRES_PASSWORD'],'warehouse_scope':scope},
                      {'namespace':ns,'name':f'gh-{scope}-s3-writer','keys':list(AWS_SESSION_ENV),'warehouse_scope':scope,'annotations':['gh-ecosystem/expires-at']}])
    if config is not None and rotating_profile(config):
        specs = [spec for spec in specs if not spec["name"].endswith("-s3-writer")]
        trino = next(spec for spec in specs if spec["name"] == "gh-trino-credentials")
        trino["keys"] = [key for key in trino["keys"] if key not in AWS_SESSION_ENV]
        trino.pop("annotations")
    return specs

def meta(kind,name,ns=None,**fields):
    result={'apiVersion':'v1' if kind in ('Namespace','Service','ConfigMap','PersistentVolume','PersistentVolumeClaim') else 'apps/v1',
            'kind':kind,'metadata':{'name':name,**({'namespace':ns} if ns else {})}}
    result.update(fields);return result

def envsecret(name,keys):
    return [{'name':k,'valueFrom':{'secretKeyRef':{'name':name,'key':k}}} for k in keys]

def service(name,ns,ports):
    return meta('Service',name,ns,spec={'selector':{'app':name},'ports':[{'name':n,'port':p,'targetPort':p} for n,p in ports]})

def deployment(name,ns,image,ports,*,env=None,command=None,volumes=None,mounts=None,memory='512Mi',cpu='1'):
    c={'name':name,'image':image,'ports':[{'containerPort':p} for p in ports],
       'env':env or [],'resources':{'requests':{'cpu':'100m','memory':memory},'limits':{'cpu':cpu,'memory':memory}},
       'volumeMounts':mounts or [],'readinessProbe':{'tcpSocket':{'port':ports[0]},'initialDelaySeconds':10}}
    if command:c['command']=command
    return meta('Deployment',name,ns,spec={'replicas':1,'strategy':{'type':'Recreate'},'selector':{'matchLabels':{'app':name}},
        'template':{'metadata':{'labels':{'app':name}},'spec':{'enableServiceLinks':False,'automountServiceAccountToken':False,
        'containers':[c],'volumes':volumes or []}}})

def _configmap_yaml(path):
    # Existing small ConfigMaps use literal YAML blocks; no YAML dependency added.
    lines=(ROOT/path).read_text().splitlines();data={};key=None
    for line in lines:
        match=re.fullmatch(r'  ([A-Za-z0-9_.-]+): \|',line)
        if match:key=match[1];data[key]=''
        elif key and line.startswith('    '):data[key]+=line[4:]+'\n'
        elif key and not line.strip():data[key]+='\n'
        elif key:raise ValueError('Unsupported ConfigMap block layout')
    return data

def manifests(config):
    target,plan=validate(config);b=config['bootstrap'];pins=plan['image_pins'];images=b['images'];objects=[]
    for ns in ('gh','gh-demo'):objects.append(meta('Namespace',ns))
    objects.append(plan['storage_class'])
    # k3d containers on a single EC2 share the EBS bind; pin static PVs to the server.
    node='k3d-'+target.cluster_name+'-server-0'
    for name,size,folder in [('postgres-data','4Gi','postgres'),('superset-data','2Gi','superset')]:
        volume='gh-aws-'+name
        objects.append(meta('PersistentVolume',volume,spec={'capacity':{'storage':size},'accessModes':['ReadWriteOnce'],
            'persistentVolumeReclaimPolicy':'Retain','storageClassName':'gh-aws-state',
            'claimRef':{'namespace':'gh','name':name},'local':{'path':'/srv/gh/state/'+folder},
            'nodeAffinity':{'required':{'nodeSelectorTerms':[{'matchExpressions':[{'key':'kubernetes.io/hostname','operator':'In','values':[node]}]}]}}}))
        objects.append(meta('PersistentVolumeClaim',name,'gh',spec={'accessModes':['ReadWriteOnce'],'storageClassName':'gh-aws-state',
            'volumeName':volume,'resources':{'requests':{'storage':size}}}))
    pg=deployment('postgres','gh',images['postgres'],[5432],env=envsecret('postgres-credentials',['POSTGRES_USER','POSTGRES_PASSWORD'])+
        [{'name':'POSTGRES_DB','value':'postgres'},{'name':'PGDATA','value':'/var/lib/postgresql/data/pgdata'}],
        volumes=[{'name':'data','persistentVolumeClaim':{'claimName':'postgres-data'}}],mounts=[{'name':'data','mountPath':'/var/lib/postgresql/data'}])
    pg['spec']['template']['spec']['securityContext']={'fsGroup':70};objects+=[pg,service('postgres','gh',[('sql',5432)])]
    objects.append(meta('ConfigMap','gh-aws-postgres-init','gh',data=_configmap_yaml(Path('k8s/aws/postgres-init.yaml'))))
    init=meta('Job','gh-aws-postgres-init','gh',spec={'backoffLimit':0,'activeDeadlineSeconds':300,'template':{'spec':{
        'restartPolicy':'Never','automountServiceAccountToken':False,'containers':[{'name':'init','image':images['postgres'],
        'workingDir':'/init','command':['psql','-h','postgres','-d','postgres','-v','ON_ERROR_STOP=1','-f','/init/init-catalogs.sql'],
        'env':envsecret('gh-catalog-passwords',secret_requirements()[1]['keys'])+[
        {'name':'PGUSER','valueFrom':{'secretKeyRef':{'name':'postgres-credentials','key':'POSTGRES_USER'}}},
        {'name':'PGPASSWORD','valueFrom':{'secretKeyRef':{'name':'postgres-credentials','key':'POSTGRES_PASSWORD'}}}],
        'volumeMounts':[{'name':'init','mountPath':'/init','readOnly':True}]}],
        'volumes':[{'name':'init','configMap':{'name':'gh-aws-postgres-init'}}]}}})
    init['apiVersion']='batch/v1';objects.append(init)
    for scope,ns in [('main','gh'),('demo','gh-demo')]:
        objects += [deployment('spark-master',ns,pins['spark'],[7077,8080],command=['/opt/spark/bin/spark-class',
            'org.apache.spark.deploy.master.Master','--port','7077','--webui-port','8080']),service('spark-master',ns,[('rpc',7077),('ui',8080)])]
        c=copy.deepcopy(config);c['deployment'].update(namespace=ns,warehouse_scope=scope)
        c['iceberg']['warehouse']=b['warehouses'][scope];c['spark']['master']=f'spark://spark-master.{ns}.svc.cluster.local:7077'
        _,_,worker=platform.worker_profile_plan(c)
        worker['spec']['replicas']=2 if scope=='main' else 0
        objects.append(worker)
    catalogs=_configmap_yaml(Path('k8s/aws/trino-catalogs.yaml'))
    objects.append(meta('ConfigMap','gh-aws-trino-catalogs','gh',data=catalogs))
    settings={'config.properties':'coordinator=true\nnode-scheduler.include-coordinator=true\nhttp-server.http.port=8080\ndiscovery.uri=http://trino:8080\nquery.max-memory=2GB\nquery.max-memory-per-node=2GB\n',
        'jvm.config':'-server\n-Xmx8G\n-XX:+UseG1GC\n','node.properties':'node.environment=aws\nnode.id=trino-1\nnode.data-dir=/tmp/trino\n',
        'resource-groups.properties':'resource-groups.configuration-manager=file\nresource-groups.config-file=/etc/trino/resource-groups.json\n',
        'resource-groups.json':json.dumps({'rootGroups':[{'name':'dashboard','softMemoryLimit':'70%',
            'hardConcurrencyLimit':2,'maxQueued':100,'schedulingPolicy':'fair'}],
            'selectors':[{'group':'dashboard'}]})}
    objects.append(meta('ConfigMap','trino-config','gh',data=settings))
    env = envsecret("gh-trino-credentials", secret_requirements(config)[2]["keys"])
    env.append({"name": "AWS_REGION", "value": config["storage"]["s3_region"]})
    if rotating_profile(config):
        env.extend(profile_pod_environment())
    else:
        env.append({"name": "AWS_EC2_METADATA_DISABLED", "value": "true"})
    for scope in ('main','demo'):
        env += [{'name':f'GH_{scope.upper()}_JDBC_URL','value':f'jdbc:postgresql://postgres:5432/gh_{scope}_catalog'},
                {'name':f'GH_{scope.upper()}_JDBC_READER','value':f'gh_{scope}_reader'},
                {'name':f'GH_{scope.upper()}_WAREHOUSE','value':b['warehouses'][scope]},
                {'name':f'GH_{scope.upper()}_S3_READER_ROLE','value':b['reader_role_arns'][scope]}]
    objects += [deployment('trino','gh',images['trino'],[8080],env=env,memory='10Gi',cpu='2',
        volumes=[{'name':'config','configMap':{'name':'trino-config'}},{'name':'catalogs','configMap':{'name':'gh-aws-trino-catalogs'}}],
        mounts=[{'name':'config','mountPath':'/etc/trino/'+key,'subPath':key} for key in settings]+
               [{'name':'catalogs','mountPath':'/etc/trino/catalog','readOnly':True}]),service('trino','gh',[('http',8080)])]
    if rotating_profile(config):
        volume, mount = profile_mount("trino")
        pod = objects[-2]["spec"]["template"]["spec"]
        pod["volumes"].append(volume)
        pod["containers"][0]["volumeMounts"].append(mount)
    superset={'superset_config.py':"import os\nSECRET_KEY = os.environ['SUPERSET_SECRET_KEY']\nSQLALCHEMY_DATABASE_URI = 'sqlite:////app/superset_home/superset.db'\nWTF_CSRF_ENABLED = True\n"}
    objects.append(meta('ConfigMap','superset-config','gh',data=superset))
    supenv=envsecret('superset-secret',['SUPERSET_SECRET_KEY','SUPERSET_ADMIN_PASSWORD'])+[
        {'name':'SUPERSET_CONFIG_PATH','value':'/app/pythonpath/superset_config.py'},{'name':'SUPERSET_HOME','value':'/app/superset_home'}]
    sup=deployment('superset','gh',pins['superset'],[8088],env=supenv,memory='1Gi',volumes=[
        {'name':'data','persistentVolumeClaim':{'claimName':'superset-data'}},{'name':'config','configMap':{'name':'superset-config'}}],mounts=[
        {'name':'data','mountPath':'/app/superset_home'},{'name':'config','mountPath':'/app/pythonpath/superset_config.py','subPath':'superset_config.py'}])
    pod=sup['spec']['template']['spec'];pod['securityContext']={'fsGroup':1000}
    container=copy.deepcopy(pod['containers'][0]);container['name']='init';container.pop('ports');container.pop('readinessProbe')
    container['command']=['/bin/bash','-ec',"superset db upgrade\nif ! superset fab list-users | grep -q 'username:admin'; then superset fab create-admin --username admin --firstname Admin --lastname User --email admin@example.com --password \"$SUPERSET_ADMIN_PASSWORD\"; fi\nsuperset init"]
    pod['initContainers']=[container];objects += [sup,service('superset','gh',[('http',8088)])]
    # Block pod access to link-local metadata; service egress remains within reviewed host firewall.
    for ns in ('gh','gh-demo'):
        objects.append({'apiVersion':'networking.k8s.io/v1','kind':'NetworkPolicy','metadata':{'name':'deny-imds','namespace':ns},
            'spec':{'podSelector':{},'policyTypes':['Egress'],'egress':[{'to':[{'ipBlock':{'cidr':'0.0.0.0/0','except':['169.254.169.254/32']}}]}]}})
    return objects

def _kube(target, *args, data=None):
    # Apply lists can contain main, demo and cluster-scoped resources.
    namespaced = args[0] != "apply" and "-A" not in args
    return run(target.kubectl("--request-timeout=30s", *args, namespaced=namespaced), data=data)

def apply(config, secret_file=None):
    require_ec2();target,plan=validate(config)
    if os.geteuid()!=0:raise ValueError('Bootstrap apply requires a root-owned checkout and root shell')
    if run(['git','branch','--show-current']).strip()!='aws-deployment':raise ValueError('Require aws-deployment branch')
    if run(['git','rev-parse','HEAD']).strip()!=config['bootstrap']['source_revision']:raise ValueError('Source revision differs')
    # Require actual mounted filesystems and exact owner-pinned UUIDs, never format devices.
    for scope,path in config['deployment']['mounts'].items():
        actual=run(['findmnt','--mountpoint',path,'--noheadings','--output','UUID']).strip()
        if actual!=config['bootstrap']['filesystem_uuids'][scope]:raise ValueError('EBS UUID/mount mismatch')
    from gh_ecosystem.aws_hardening import trusted_checkout
    trusted_checkout(ROOT)
    if run(['git','status','--porcelain','--untracked-files=no']).strip():raise ValueError('Tracked checkout is dirty')
    state=config['deployment']['mounts']['state']
    run(['install','-d','-m','0700','-o','70','-g','70',state+'/postgres'])
    run(['install','-d','-m','0700','-o','1000','-g','1000',state+'/superset'])
    run(['chmod','1777',config['deployment']['mounts']['scratch']])
    secret_objects=None
    if secret_file is not None:
        path=Path(secret_file)
        if path.stat().st_mode & 0o077:raise ValueError('Secret file must be private mode 0600')
        secret_objects=load_config(path)
        validate_secrets(secret_objects, config)
    with profile_admission_lock(config):
        clusters=json.loads(run(['k3d','cluster','list','-o','json']))
        if not any(c['name']==target.cluster_name for c in clusters):
            run(['k3d','cluster','create','--config','-'],data=json.dumps(plan['k3d']))
        target.require_active_context()
        # Refresh must not rotate worker credentials beneath an active/pending driver.
        pending=json.loads(_kube(target,'get','jobs','-A','-o','json'))['items']
        platform.check_profile_switch(target,pending,[])
        objects=manifests(config)
        namespaces=[o for o in objects if o['kind']=='Namespace']
        _kube(target,'apply','-f','-',data=json.dumps({'apiVersion':'v1','kind':'List','items':namespaces}))
        if secret_objects is not None:_kube(target,'apply','-f','-',data=json.dumps(secret_objects))
        # Secrets are configured separately by the owner; inspect key presence, never values.
        for item in secret_requirements(config):
            template='{{if and '+ ' '.join('(index .data "'+key+'")' for key in item['keys'])+'}}true{{else}}false{{end}}'
            command=['kubectl','--context',target.kube_context,'-n',item['namespace'],'get','secret',item['name'],'-o','go-template='+template]
            if run(command).strip()!='true':raise ValueError('Required scoped Secret is missing or incomplete')
        from datetime import datetime,timezone,timedelta
        if rotating_profile(config):
            require_profile_ready(target, "trino", config["deployment"].get("credential_margin_seconds", 300))
            revision = _kube(target, "get", "secret", "gh-trino-credentials", "-o",
                             "jsonpath={.metadata.resourceVersion}").strip()
        else:
            state_text=_kube(target,'get','secret','gh-trino-credentials','-o',
                'go-template={{index .metadata.annotations "gh-ecosystem/expires-at"}}{{"\\n"}}{{.metadata.resourceVersion}}')
            expiry,revision=state_text.strip().splitlines()
            if datetime.fromisoformat(expiry.replace('Z','+00:00'))<=datetime.now(timezone.utc)+timedelta(seconds=config['spark']['job_timeout_seconds']+300):
                raise ValueError('Trino base session expires too soon')
        for obj in objects:
            if obj['kind']=='Deployment' and obj['metadata']['name']=='trino':
                obj['spec']['template']['metadata']['annotations']={'gh-ecosystem/trino-secret-version':revision}
        # Preserve existing data; no delete/reset operation is performed by bootstrap.
        for kind in ('Namespace','StorageClass','PersistentVolume','PersistentVolumeClaim','ConfigMap','NetworkPolicy'):
            selected=[o for o in objects if o['kind']==kind]
            if selected:_kube(target,'apply','-f','-',data=json.dumps({'apiVersion':'v1','kind':'List','items':selected}))
        for image in [plan['image_pins']['spark'],plan['image_pins']['superset'],*config['bootstrap']['images'].values()]:
            from gh_ecosystem.aws_hardening import import_image
            import_image(image,target.cluster_name,run)
        pg=[o for o in objects if o['metadata']['name']=='postgres']
        _kube(target,'apply','-f','-',data=json.dumps({'apiVersion':'v1','kind':'List','items':pg}))
        _kube(target,'rollout','status','deployment/postgres','--timeout=300s')
        # Content-addressed Jobs permit retry after fixed init inputs without deleting an old Job.
        import hashlib
        job=next(o for o in objects if o['kind']=='Job')
        catalog_revision=_kube(target,'get','secret','gh-catalog-passwords','-o','jsonpath={.metadata.resourceVersion}')
        sql=next(o['data'] for o in objects if o['kind']=='ConfigMap' and o['metadata']['name']=='gh-aws-postgres-init')
        identity=json.dumps([job,sql,catalog_revision],sort_keys=True)
        job['metadata']['name']+='-'+hashlib.sha256(identity.encode()).hexdigest()[:8]
        _kube(target,'apply','-f','-',data=json.dumps(job));_kube(target,'wait','--for=condition=complete','job/'+job['metadata']['name'],'--timeout=300s')
        for scope,ns in [('main','gh'),('demo','gh-demo')]:
            c=copy.deepcopy(config);c['deployment'].update(namespace=ns,warehouse_scope=scope)
            c['iceberg']['warehouse'] = config['bootstrap']['warehouses'][scope]
            version=__import__('gh_ecosystem.spark_submit',fromlist=['require_aws_catalog_credentials']).require_aws_catalog_credentials(c,resolve_target(c))
            for o in objects:
                if o['kind']=='Deployment' and o['metadata']['name']=='spark-worker' and o['metadata']['namespace']==ns:
                    o['spec']['template']['metadata'].setdefault('annotations',{})[S3_SECRET_VERSION_ANNOTATION]=version
        remaining=[o for o in objects if o['kind'] in ('Deployment','Service') and o['metadata']['name']!='postgres']
        _kube(target,'apply','-f','-',data=json.dumps({'apiVersion':'v1','kind':'List','items':remaining}))
        for name in ('spark-master','spark-worker','trino','superset'):_kube(target,'rollout','status','deployment/'+name,'--timeout=300s')
    return {'status':'bootstrapped','cloud_smoke':'pending'}

def validate_secrets(document, config=None):
    if document.get('kind')!='List':raise ValueError('Secret input must be a Kubernetes List')
    specs={(s['namespace'],s['name']):s for s in secret_requirements(config)}
    seen=set()
    for obj in document.get('items',[]):
        m=obj.get('metadata',{});key=(m.get('namespace'),m.get('name'))
        if obj.get('kind')!='Secret' or key not in specs or key in seen:raise ValueError('Unexpected/duplicate Secret')
        seen.add(key);spec=specs[key];values=obj.get('stringData',{})
        if set(values)!=set(spec['keys']) or not all(isinstance(v,str) and v.strip() for v in values.values()):
            raise ValueError('Secret values are incomplete')
        if 'warehouse_scope' in spec and m.get('annotations',{}).get('gh-ecosystem/warehouse-scope')!=spec['warehouse_scope']:
            raise ValueError('Secret scope annotation mismatch')
        for annotation in spec.get('annotations',[]):
            if not m.get('annotations',{}).get(annotation):raise ValueError('Secret expiry annotation missing')
    if seen!=set(specs):raise ValueError('Missing required Secrets')
    by_name={o['metadata']['name']:o['stringData'] for o in document['items']}
    passwords=by_name['gh-catalog-passwords']
    for scope in ('main','demo'):
        writer=by_name[f'gh-{scope}-jdbc-writer']
        if writer['POSTGRES_USER']!=f'gh_{scope}_writer' or writer['POSTGRES_PASSWORD']!=passwords[f'GH_{scope.upper()}_JDBC_WRITER_PASSWORD']:
            raise ValueError('JDBC writer identity/password mismatch')
        if by_name['gh-trino-credentials'][f'GH_{scope.upper()}_JDBC_READER_PASSWORD']!=passwords[f'GH_{scope.upper()}_JDBC_READER_PASSWORD']:
            raise ValueError('JDBC reader password mismatch')

def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--config',required=True,type=Path)
    p.add_argument('--secret-file',type=Path)
    p.add_argument('command',choices=['render','apply','secrets','host','host-apply','iam']);args=p.parse_args(argv);c=load_config(args.config)
    if args.command=='secrets':result=secret_requirements(c)
    elif args.command=='render':result={'apiVersion':'v1','kind':'List','items':manifests(c)}
    elif args.command=='apply':result=apply(c,args.secret_file)
    else:
        from gh_ecosystem.aws_host import host_script,iam_policies
        if args.command=='host':print(host_script(c));return
        if args.command=='host-apply':
            require_ec2();run(['bash','-s'],data=host_script(c));print('Host bootstrap completed');return
        result=iam_policies(c)
    print(json.dumps(result,indent=2))

if __name__=='__main__':main()
