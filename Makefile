# Single entrypoint for the GH Archive pipeline.
#
# Every step of the project is run through a target below. If a step has no code
# yet, the target fails with the exact file it expects, so that "add a script
# somewhere" is never mistaken for progress. Add new work as a new target here,
# not as a standalone script.

SHELL := /bin/bash
.DEFAULT_GOAL := help

.PHONY: test-release release-check

CONFIG  ?= config/dev.yml
HOUR    ?= 2024-01-01-0
SCOPE_HOUR ?=
RESUME  ?= 0
FROM    ?= 2024-01-01-0
TO      ?= 2024-01-01-23
EXP     ?= EXP-001
SMOKE_HOUR ?= 2024-01-01-0
PY      ?= python3
SPARK   ?= spark-submit
KUBECTL ?= kubectl

export PYTHONPATH := src$(if $(SPARK_HOME),:$(SPARK_HOME)/python:$(wildcard $(SPARK_HOME)/python/lib/py4j*.zip),)

# Usage: $(call require,path/to/file)  -> fails fast when the file does not exist
define require
	@[ -e $(1) ] || { printf 'not implemented yet: %s\n' '$(1)'; exit 1; }
endef

.PHONY: help status check test inspect contract-check test-contracts measure-source capacity-check test-capacity ingest test-ingest test-status test-bronze test-bronze-spark test-spark-runtime test-deployment test-silver test-silver-spark test-gold test-gold-spark test-serving test-pipeline test-pipeline-spark test-aws-platform test-raw-store test-experiments test-partition test-partition-spark test-scale test-scale-spark test-fault bronze silver gold serve all exp fault doctor up down aws-preflight aws-plan aws-apply aws-start aws-stop aws-cleanup spark-profile

help: ## list targets
	@printf 'targets (CONFIG=%s):\n' '$(CONFIG)'
	@grep -hE '^[a-z][a-z-]*:.*## ' $(MAKEFILE_LIST) | sed -E 's/:.*## /\t- /'

status: ## show S0-S5 artifact status (JSON=1 for JSON)
	$(PY) -m gh_ecosystem.status $(if $(filter 1,$(JSON)),--json,)

check: ## markdown allowlist, no data files and results header
	@git ls-files --cached --others --exclude-standard '*.md' \
	| grep -vxE '(README|AGENTS)\.md|docs/(decisions|report)\.md|docs/aws/(aws-deployment-and-experiment-report|aws-implementation-plan)\.md' \
	&& { printf 'FAIL: markdown outside the allowlist (see AGENTS.md)\n'; exit 1; } \
	|| printf 'OK: markdown allowlist\n'
	@git ls-files --cached | grep -E '\.(json\.gz|parquet|avro|orc|zip)$$' \
	&& { printf 'FAIL: data file staged/tracked - see .gitignore\n'; exit 1; } \
	|| printf 'OK: no data files tracked\n'
	@git ls-files --others | grep -vE '^(data|\.local)/' | grep -E '\.(json\.gz|parquet|avro|orc|zip)$$' \
	&& { printf 'FAIL: data file outside data/ is untracked - see .gitignore\n'; exit 1; } \
	|| printf 'OK: no untracked data files outside data/\n'
	@$(PY) -m gh_ecosystem.status --check-results

test: test-contracts test-capacity test-ingest test-status test-bronze test-spark-runtime test-deployment test-silver test-gold test-serving test-pipeline test-aws-platform test-raw-store test-experiments test-partition test-scale test-fault test-demo test-workers ## run all network-free tests

inspect: ## inspect one GH Archive hour and record its schema
	$(call require,src/gh_ecosystem/inspect.py)
	$(PY) -m gh_ecosystem.inspect --hour $(HOUR) --config $(CONFIG)

contract-check: ## validate the data contracts against the inspected hour
	$(call require,src/gh_ecosystem/contracts.py)
	$(PY) -m gh_ecosystem.contracts --config $(CONFIG)

test-contracts: ## run isolated contract and inspection checks without network access
	$(PY) -m unittest discover -s tests -p 'test_contracts.py' -v

measure-source: ## measure exactly 24 consecutive GH Archive hours and plan capacity
	$(call require,src/gh_ecosystem/capacity.py)
	$(PY) -m gh_ecosystem.capacity --from $(FROM) --to $(TO) --config $(CONFIG)

capacity-check: ## verify the measured sample files, CSV totals and capacity assumptions
	$(call require,src/gh_ecosystem/capacity.py)
	$(PY) -m gh_ecosystem.capacity --check --config $(CONFIG)

test-capacity: ## check source measurement and capacity assumptions without network access
	$(PY) -m unittest discover -s tests -p 'test_capacity.py' -v

ingest: ## ingest one raw hour, or recheck/resume manifest hours with RESUME=1
	$(call require,src/gh_ecosystem/ingest.py)
	$(PY) -m gh_ecosystem.ingest $(if $(filter 1,$(RESUME)),--resume,--hour $(HOUR)) --config $(CONFIG)

test-ingest: ## exercise ingestion, retries and resume without a network dependency
	$(PY) -m unittest discover -s tests -p 'test_ingest.py' -v

test-status: ## exercise the status table and results-header check
	$(PY) -m unittest discover -s tests -p 'test_status.py' -v

test-bronze: ## exercise bronze projection, partitioning and payload retention
	$(PY) -m unittest discover -s tests -p 'test_bronze.py' -v

test-spark-runtime: ## validate shared Spark/Iceberg runtime settings without a cluster
	$(PY) -m unittest discover -s tests -p 'test_spark_runtime.py' -v
	$(PY) -m unittest discover -s tests -p 'test_spark_submit.py' -v

test-deployment: ## verify Kubernetes target guards without accessing a cluster
	$(PY) -m unittest discover -s tests -p 'test_deployment.py' -v

test-bronze-spark: ## run real Spark/Iceberg regression tests (requires the Spark runtime)
	BRONZE_SPARK_TEST=1 $(PY) -m unittest discover -s tests -p 'test_bronze.py' -v

test-silver: ## exercise silver deduplication and typed PushEvent extraction
	$(PY) -m unittest discover -s tests -p 'test_silver.py' -v

test-silver-spark: ## run real Spark/Iceberg silver regression tests (requires the Spark runtime)
	SILVER_SPARK_TEST=1 $(PY) -m unittest discover -s tests -p 'test_silver.py' -v

test-gold: ## exercise gold daily volume aggregation and metrics
	$(PY) -m unittest discover -s tests -p 'test_gold.py' -v
	$(PY) -m unittest discover -s tests -p 'test_community.py' -v
	$(PY) -m unittest discover -s tests -p 'test_metrics.py' -v

test-gold-spark: ## run real Spark/Iceberg gold regression tests (requires the Spark runtime)
	GOLD_SPARK_TEST=1 $(PY) -m unittest discover -s tests -p 'test_gold.py' -v

test-serving: ## exercise Trino/Superset serving orchestration without cluster access
	$(PY) -m unittest discover -s tests -p 'test_serving.py' -v

test-pipeline: ## exercise the range pipeline without downloading data or starting Spark
	$(PY) -m unittest discover -s tests -p 'test_pipeline.py' -v

test-pipeline-spark: ## run real Spark/Iceberg cold-warm pipeline profile parity
	PIPELINE_SPARK_TEST=1 $(PY) -m unittest discover -s tests -p 'test_pipeline_profile_spark.py' -v

test-aws-platform: ## exercise the single-EC2 AWS lifecycle wrapper with a fake AWS CLI
	$(PY) -m unittest discover -s tests -p 'test_aws_platform.py' -v

test-raw-store: ## verify immutable raw staging against a mocked object store
	$(PY) -m unittest discover -s tests -p 'test_raw_store.py' -v

test-experiments: ## exercise experiment harness append, header compatibility and validation
	$(PY) -m unittest discover -s tests -p 'test_experiments.py' -v
	$(PY) -m unittest discover -s tests -p 'test_bench_storage_scan.py' -v

test-partition: ## exercise EXP-022 partition layout A/B summary, target selection and harness wiring
	$(PY) -m unittest discover -s tests -p 'test_partition_experiment.py' -v

test-partition-spark: ## run real Spark/Iceberg EXP-022 layout A/B and compaction tests
	PARTITION_SPARK_TEST=1 $(PY) -m unittest discover -s tests -p 'test_partition_experiment.py' -v

test-scale: ## exercise EXP-023 scale slice selection, skew/cost analysis and harness wiring
	$(PY) -m unittest discover -s tests -p 'test_scale_experiment.py' -v

test-scale-spark: ## run real Spark/Iceberg EXP-023 multi-scale benchmark and plan tests
	SCALE_SPARK_TEST=1 $(PY) -m unittest discover -s tests -p 'test_scale_experiment.py' -v

test-fault: ## exercise fault injection config checks, log parsing, idempotency and harness wiring
	$(PY) -m unittest discover -s tests -p 'test_fault.py' -v
	$(PY) -m unittest discover -s tests -p 'test_worker_fault.py' -v

test-release: ## validate offline release configuration and deployment safety
	$(PY) -m unittest discover -s tests -p 'test_release_config.py' -v

release-check: check test test-release ## run the essential offline release gate

bronze: ## raw .json.gz -> bronze.events; SCOPE_HOUR=... for one UTC hour
	$(call require,jobs/build_bronze.py)
	$(PY) -m gh_ecosystem.spark_submit --job bronze --config $(CONFIG) $(if $(SCOPE_HOUR),--hour $(SCOPE_HOUR),)

silver: ## bronze -> silver Iceberg tables, always deduplicated globally
	$(call require,jobs/build_silver.py)
	$(PY) -m gh_ecosystem.spark_submit --job silver --config $(CONFIG)

gold: ## silver -> gold Iceberg metric tables (volume, activity, contributors and community)
	$(call require,jobs/build_gold.py)
	$(PY) -m gh_ecosystem.spark_submit --job gold --config $(CONFIG)

serve: ## verify all gold tables in Trino and provision the Superset dashboard
	$(call require,src/gh_ecosystem/serving.py)
	$(PY) -m gh_ecosystem.serving --config $(CONFIG) --hour $(SMOKE_HOUR)

DASHBOARD_MODE ?= local
DASHBOARD_PORT ?= 8088
.PHONY: dashboard dashboard-host dashboard-recover dashboard-boot-enable
dashboard: ## forward Superset to the laptop via local k3d or an AWS SSM session
	$(PY) -m gh_ecosystem.dashboard_access "$(DASHBOARD_MODE)" --config "$(CONFIG)" --port "$(DASHBOARD_PORT)" --instance-id "$(INSTANCE_ID)" --region "$(AWS_REGION)" --profile "$(AWS_PROFILE)"

dashboard-host: ## start the restartable Superset forwarder on EC2
	$(PY) -m gh_ecosystem.dashboard_access host --config "$(CONFIG)"

dashboard-recover: ## refresh stale k3d node TLS certs after EC2 reboot and start Superset forwarder
	$(PY) -m gh_ecosystem.dashboard_access recover --config "$(CONFIG)"

dashboard-boot-enable: ## install and enable the EC2 systemd boot recovery unit
	$(PY) -m gh_ecosystem.dashboard_access enable-boot --config "$(CONFIG)"

all: ## run ingest -> bronze -> silver -> gold for the FROM..TO hour range
	$(call require,src/gh_ecosystem/pipeline.py)
	$(PY) -m gh_ecosystem.pipeline --from "$(FROM)" --to "$(TO)" --config "$(CONFIG)"

exp: ## run one experiment and append rows to results/experiments.csv
	$(call require,src/gh_ecosystem/experiments.py)
	$(PY) -m gh_ecosystem.experiments --id $(EXP) --config $(CONFIG)

fault: ## kill one worker during processing, record recovery time
	$(call require,src/gh_ecosystem/fault.py)
	$(PY) -m gh_ecosystem.fault --config $(CONFIG)

doctor: ## check docker, k3d, kubectl, ports, disk, memory and config parity
	$(PY) -m gh_ecosystem.platform --config $(CONFIG) doctor

spark-profile: ## render a worker profile; explicit APPLY=1 enables an admitted AWS-only switch
	$(PY) -m gh_ecosystem.platform --config $(CONFIG) spark-profile $(if $(PROFILE),--profile $(PROFILE),) $(if $(WORKERS),--workers $(WORKERS),) $(if $(filter 1,$(APPLY)),--apply,) $(if $(filter 1,$(DRAIN)),--drain,)

up: ## create k3d and run MinIO/Spark/Trino/Superset smoke checks
	$(PY) -m gh_ecosystem.platform --config $(CONFIG) up --hour $(SMOKE_HOUR) $(if $(filter 1,$(INFRASTRUCTURE_PLAN)),--render,)

down: ## delete the local k3d cluster
	$(PY) -m gh_ecosystem.platform --config $(CONFIG) down

aws-preflight: ## validate the pinned AWS account, identity, region and template
	$(PY) -m gh_ecosystem.aws_platform --config $(CONFIG) preflight

aws-plan: ## create a CloudFormation review change set without applying it
	$(PY) -m gh_ecosystem.aws_platform --config $(CONFIG) plan

aws-apply: ## execute a reviewed change set; requires CHANGE_SET=<stack>-review
	$(PY) -m gh_ecosystem.aws_platform --config $(CONFIG) apply --change-set $(CHANGE_SET)

aws-start: ## start the pinned AWS instance without replacing it
	$(PY) -m gh_ecosystem.aws_platform --config $(CONFIG) start

aws-stop: ## stop the pinned AWS instance and retain state
	$(PY) -m gh_ecosystem.aws_platform --config $(CONFIG) stop

aws-cleanup: ## dry-run a scoped cleanup; APPLY=1 STACK=<name> deletes only that stack
	$(PY) -m gh_ecosystem.aws_platform --config $(CONFIG) cleanup $(if $(filter 1,$(APPLY)),--apply --confirm-stack $(STACK),)

test-demo: ## verify demo scope and non-destructive reset
	$(PY) -m unittest discover -s tests -p 'test_demo.py' -v

test-workers: ## validate the pinned-snapshot worker experiment without a cluster
	$(PY) -m unittest discover -s tests -p 'test_worker_experiment.py' -v

.PHONY: test-demo test-workers demo-run demo-reset
demo-run: ## rebuild demo from shared immutable raw (use the scoped demo config)
	$(PY) -c "from gh_ecosystem.demo import validate_demo_config; from gh_ecosystem.ingest import load_config; validate_demo_config(load_config('$(CONFIG)'))"
	$(MAKE) all CONFIG=$(CONFIG) FROM=$(FROM) TO=$(TO) PY=$(PY)

demo-reset: ## preview demo catalog reset; APPLY=1 unregisters tables and retains S3 files
	$(PY) -m gh_ecosystem.demo --config $(CONFIG) $(if $(filter 1,$(APPLY)),--apply,)

.PHONY: test-demo-spark
test-demo-spark: ## verify catalog-only reset with a tiny isolated Spark fixture
	DEMO_SPARK_TEST=1 $(PY) -m unittest discover -s tests -p 'test_demo_spark.py' -v

.PHONY: test-workers-spark
test-workers-spark: ## verify pinned Iceberg reads and query digest with mocked worker topology
	WORKER_SPARK_TEST=1 $(PY) -m unittest discover -s tests -p 'test_worker_experiment_spark.py' -v

test-bootstrap: ## verify AWS bootstrap offline
	$(PY) -m unittest discover -s tests -p 'test_aws_bootstrap.py' -v
	$(PY) -m unittest discover -s tests -p 'test_aws_host.py' -v

.PHONY: test-bootstrap aws-bootstrap aws-host aws-host-script aws-iam-policies aws-secret-requirements
aws-bootstrap: ## render stack; APPLY=1 deploys only on verified EC2, SECRET_FILE is private
	@$(PY) -m gh_ecosystem.aws_bootstrap --config $(CONFIG) $(if $(SECRET_FILE),--secret-file $(SECRET_FILE),) $(if $(filter 1,$(APPLY)),apply,render)

aws-host: ## render host installer; APPLY=1 executes only on EC2
	@$(PY) -m gh_ecosystem.aws_bootstrap --config $(CONFIG) $(if $(filter 1,$(APPLY)),host-apply,host)

aws-host-script: ## render the pinned EC2 host installer; does not execute it
	@$(PY) -m gh_ecosystem.aws_bootstrap --config $(CONFIG) host

aws-iam-policies: ## render scoped IAM policy/trust documents without AWS access
	@$(PY) -m gh_ecosystem.aws_bootstrap --config $(CONFIG) iam

aws-secret-requirements: ## list required Secret keys and scope annotations; no secret values
	@$(PY) -m gh_ecosystem.aws_bootstrap --config $(CONFIG) secrets

test-hardening:
	$(PY) -m unittest discover -s tests -p 'test_aws_hardening.py' -v

.PHONY: test-hardening backfill aws-cache
backfill: ## bounded AWS hour batches; resumes verified checkpoint, stops on expired credentials
	$(PY) -m gh_ecosystem.aws_hardening --config $(CONFIG) --from $(FROM) --to $(TO)

aws-cache: ## copy verified raw cache and manifest to the pinned scratch volume
	$(PY) -m gh_ecosystem.aws_hardening cache --source-config "$(SOURCE_CONFIG)" --config "$(CONFIG)"

.PHONY: test-aws-security
test-aws-security:
	$(PY) -m unittest discover -s tests -p 'test_aws_credentials.py' -v
	$(PY) -m unittest discover -s tests -p 'test_deployment_security.py' -v
	$(PY) -m unittest discover -s tests -p 'test_aws_refresh.py' -v

.PHONY: aws-security-plan aws-runner-install aws-owner-security
aws-security-plan: ## render IAM and restricted SSM proposal offline; OUTPUT must be a new private directory
	$(PY) -m gh_ecosystem.deployment_security render --config "$(CONFIG)" --output "$(OUTPUT)"

aws-runner-install: ## owner-only EC2 installation; root checkout/config required, never invoked automatically
	$(PY) -m gh_ecosystem.deployment_security install --config "$(CONFIG)"

aws-owner-security: ## owner-only explicit phase and approval gate; never invokes through Codex automatically
	powershell.exe -NoProfile -File src/gh_ecosystem/setup_deployment_identity.ps1 -Phase "$(PHASE)" -Runtime "$(CONFIG)" -Plan "$(PLAN)" $(if $(APPROVE),-Approve "$(APPROVE)",) $(if $(BASE_SECRETS),-BaseSecrets "$(BASE_SECRETS)",) $(if $(CERTIFICATE),-Certificate "$(CERTIFICATE)",) $(if $(CERT_SHA256),-CertificateSha256 "$(CERT_SHA256)",) $(if $(COMMAND_ID),-CommandId "$(COMMAND_ID)",)

.PHONY: aws-refresh-policy aws-refresh aws-refresh-install
aws-refresh-policy: ## render IAM changes for scoped AWS credential refresh
	@$(PY) -m gh_ecosystem.aws_refresh --config "$(CONFIG)" policy

aws-refresh: ## renew scoped sessions on the pinned EC2 host
	@$(PY) -m gh_ecosystem.aws_refresh --config "$(CONFIG)" refresh

aws-refresh-install: ## install and verify the owner-approved session refresh timer on EC2
	@$(PY) -m gh_ecosystem.aws_refresh --config "$(CONFIG)" install
