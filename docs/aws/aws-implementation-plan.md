# AWS implementation and release plan

## Frozen AWS-014 execution security and owner setup

The implementation below is the fixed project-specific path to bootstrap and the one-hour smoke. Do not add security mechanisms or repeat a comprehensive audit; revisit only actual runtime blockers or critical vulnerabilities. Cloud execution still requires owner approval and credentials. No AWS operation is performed by preparing these files.

AWS raw entrypoints (`make ingest`, `make all`, pre-staged HEAD, PUT/retry) require all three temporary environment credentials and an explicit ingest expiration (`GH_INGEST_EXPIRES_AT` or `backfill.ingest_expires_at`). Every S3 request strips profile/web/container providers, disables IMDS and uses null config/credentials files. Local MinIO behavior is unchanged. This verifies session presence/expiry metadata, not the STS identity without a live request; the owner issues the correct scoped ingest session.

Credential delivery reuses the existing S3 bucket and OpenSSL CMS. The owner encrypts the workload bundle to the EC2 delivery certificate, then uploads only ciphertext to `deployment/credentials/workloads.cms`. The instance role intentionally retains **only GetObject on this exact ciphertext key** after its broad S3 removal gate, in addition to SSM managed permissions. The root-only EC2 private key decrypts the bundle in memory; validated Kubernetes Secrets are stored root-only, and the ingest session is passed only through process environment. No plaintext credentials are placed in SSM parameters, S3 or logs. The owner alone publishes the bundle. A new session bundle plus the same fixed command provides refresh; bootstrap refuses pending drivers before changing Secrets. Preserve original DB/Superset secrets between publications; this is not a password rotation feature.

The Codex policy permits SendCommand only against the existing instance and parameter-free customer document. Polling needs `ssm:GetCommandInvocation` with `Resource: "*"` (region limited), because that API lacks instance-level resource scoping. There is no command-list permission. **Known command IDs for other invocations in this account/region may still be queried by a direct client.** The owner must accept this API limitation or keep polling owner-side. The supplied Poll phase prints only fixed phase/status values and never raw stdout/stderr. Fixed runner output is sanitized at its source. IAM resource scoping does not sandbox root execution: runner, source checkout, pin and runtime configuration must remain root-owned/non-writable by the agent.

Owner execution sequence (all AWS calls below are deferred until explicitly approved):

1. Review/transfer the verified code to a clean root-owned `aws-deployment` checkout at `/opt/gh-ecosystem`. Keep the complete runtime JSON root-owned mode 0600 at `/etc/gh/runtime.yml` and update its source revision. Do not expose gh-owner files to the agent. Use a separate non-admin agent account/environment; profile names alone are not credential isolation.
2. On EC2 as owner/root, install the fixed runner and generate its delivery key/certificate once:

```bash
cd /opt/gh-ecosystem
sudo make aws-runner-install CONFIG=/etc/gh/runtime.yml
sudo sha256sum /etc/gh/delivery.crt
```

Transfer **only** `/etc/gh/delivery.crt` to the owner's Windows machine using the existing owner SSM session, preserving bytes. Compare its SHA256 with the EC2 value; never transfer `delivery.key`. No additional transport service is required. Back up existing root-owned runtime/Secrets before a refresh or reinstall; never log their contents. Keep the key and certificate unchanged across refreshes.

3. On Windows, prepare a private full runtime file and base Secret List from the existing examples (owner-only ACLs). Supply stable PostgreSQL/JDBC/Superset values; the script replaces only temporary AWS session fields. Render the plan to a NEW directory offline:

```bash
make aws-security-plan CONFIG=.local/aws-runtime.yml OUTPUT=.local/security-ready
```

4. Owner script phases consolidate target/identity preflight, trust backups/constraints, IAM and document setup, workload-session issuance, encryption/publication, fixed command invocation and sanitized polling:

```bash
make aws-owner-security PHASE=Setup CONFIG=.local/aws-runtime.yml PLAN=.local/security-ready APPROVE=CREATE_RESTRICTED_IDENTITY
make aws-owner-security PHASE=Publish CONFIG=.local/aws-runtime.yml PLAN=.local/security-ready APPROVE=PUBLISH_ENCRYPTED_WORKLOADS BASE_SECRETS=.local/aws-secrets.yml CERTIFICATE=.local/delivery.crt CERT_SHA256=OWNER_VERIFIED_SHA256
make aws-owner-security PHASE=Run CONFIG=.local/aws-runtime.yml PLAN=.local/security-ready APPROVE=BOOTSTRAP_AND_ONE_HOUR_SMOKE
make aws-owner-security PHASE=Poll CONFIG=.local/aws-runtime.yml PLAN=.local/security-ready COMMAND_ID=RETURNED_COMMAND_ID
```

Setup/Publish use the owner's `gh-owner` profile only in the owner's separate process. Run/Poll require `gh-codex` containing only owner-issued restricted temporary credentials and verify its account/role. Setup resumes existing roles, policies and document version 1 only when they match the reviewed plan. It validates all existing objects before mutations, preserves backups, skips completed steps and creates only missing pieces. Unexpected trust, extra policies, permission boundaries or changed content cause a stop without overwrite. Do not use source_profile=gh-owner or owner credential_process in the agent account. Owner issues the deployment session separately with `sts assume-role --role-arn arn:aws:iam::ACCOUNT:role/gh-ecosystem-codex-deploy --role-session-name codex-deployment --duration-seconds 3600 --profile gh-owner --region ap-southeast-2`; handle the response only in an ACL-protected handoff, never chat or logs.

All role-chain requests use at most 3600 seconds. Publish obtains fresh main/demo writer, Trino-base and ingest sessions without printing them; each returned Expiration is propagated. The fixed command runs bootstrap, `make all` for `2024-01-01-0` only, then `make serve` for that hour. It returns only phase/status. Stop on expiry/failure, reconcile pending driver Jobs, Publish a fresh bundle and rerun the fixed command; input replay remains idempotent. Never start a full-month run through this document. AWS-015 is the later pilot.

Rollback is owner-only and non-destructive: stop issuing commands; retain instance/volumes/data and the saved IAM trust/inline-policy backups in `security-ready/owner-backup-*`. Restore each original `Role.AssumeRolePolicyDocument` with `aws iam update-assume-role-policy`; restore the backed-up instance `PolicyDocument` with `aws iam put-role-policy` if a separately approved broad-policy removal broke a dependency. Do not delete roles/documents or data automatically. For failed credential refresh, reuse the original DB/Superset values with freshly issued sessions, not expired session backups. Reinstall only the previously reviewed runner/source/config pin after owner review. Setup deliberately leaves the original broad instance bucket policy in place until actual data-path and SSM tests pass; its later removal needs separate approval and IaC reconciliation, preserving the narrow ciphertext GetObject grant and SSM managed policy.

Deferred runtime checks: owner setup under real IAM, delivery certificate/ACL handling, encrypted upload/decrypt, Kubernetes rollout and node images, actual S3/Trino identities, session rollover, denied cross-scope access, command polling and the one-hour end-to-end result. These are AWS-014 cloud validation, not another local security project.

## AWS-014 hardening reconciliation (Sydney)

The approved deployed region is `ap-southeast-2`. Do not migrate or recreate the existing stack in Singapore. AWS-014 remains partially complete until cloud runtime validation; AWS-015 remains the pilot. No automatic push, AWS call, infrastructure update or bootstrap apply is authorized by local implementation work.

Use a reviewed, clean **root-owned** checkout without group/world write permission for privileged bootstrap. Do not add `safe.directory=*`. The existing ssm-user-owned checkout is not suitable for root execution. Have the owner transfer/push the reviewed revision, create a separate trusted root checkout, verify its commit and set `bootstrap.source_revision` accordingly. Keep private configuration/Secrets mode 0600 and preserve existing database/Superset values.

The host installer verifies UUID mounts before runtime installation/start. It configures Docker and containerd on scratch with mount dependencies, refuses conflicting configuration or nonempty legacy runtime data, and never migrates/deletes data. Existing manually configured EC2 storage should be inspected rather than re-running host apply blindly. AWS CLI installation permissions are made readable/executable independently of Secret permissions.

Image resolution checks the exact local repository digest first, pulls only if absent, imports that immutable reference and verifies resolution through CRI on every eligible node. An ID, tag or mismatched digest fails. If the local build/import cannot preserve the digest, stop and review a publication/import solution with the owner; no registry service or mutable fallback is introduced automatically.

CloudFormation now includes the reported raw deletion/conditional-create protections, endpoint multipart actions and budget tags for pipeline/state/scratch. Root mapping remains Ubuntu `/dev/sda1`. Missing `budget_email` explicitly disables email notifications while keeping the budget; the owner must monitor spending separately. Budgets are alerts, not hard spending caps. These definitions have **not** been applied; review drift, IAM/data-path effects, budget tag activation and replacement behavior before any authorized change set.

Review-only commands (after filling private runtime values):

```bash
make aws-host CONFIG=.local/aws-runtime.yml
make aws-bootstrap CONFIG=.local/aws-runtime.yml
make aws-iam-policies CONFIG=.local/aws-runtime.yml
make aws-secret-requirements CONFIG=.local/aws-runtime.yml
```

After separate execution approval, on the trusted EC2 checkout, verify existing mounts/runtime and use `make aws-bootstrap CONFIG=.local/aws-runtime.yml SECRET_FILE=.local/aws-secrets.yml APPLY=1` from the root shell. Do not rerun host apply or CloudFormation apply simply to reconcile code. First complete one-hour `make all` and `make serve` smoke, actual scoped IAM/S3 denial, pinned-node images and persistent service checks.

For later authorized backfill, add `backfill.batch_hours` (default example: one hour, maximum 24), `backfill.checkpoint_path` and UTC `backfill.ingest_expires_at` to the private runtime file. The checkpoint binds configuration/range; refreshing ingest expiry alone does not invalidate it. Use explicit scoped temporary ingest environment credentials; metadata-role fallback is disabled. Never paste or log their values.

```bash
make backfill CONFIG=.local/aws-runtime.yml FROM=2024-01-01-0 TO=2024-01-31-23
```

Each batch checks writer/ingest/Trino expiry and pending driver Jobs, runs the existing pipeline and checkpoints only successful hours. Spark submissions still enforce TTL/revision checks per stage. On expiry/failure/timeout, stop; refresh scoped sessions, update ingest expiry, perform the existing drain/profile rollout for changed worker Secrets and roll out Trino after its base Secret changes. Reconcile any surviving Jobs before repeating the same command. No STS renewal or assumption that the first session lasts the backfill is built in. Partial failed batches replay through existing pipeline idempotency; do not delete source data/checkpoints to force success.

Private deployment history and the earlier ZIP review bundle are preserved under ignored `.local/`. They are not public release evidence. Local tests do not validate actual image import, IAM/endpoint behavior, host installation, mount/reboot persistence or cloud deployment; these remain explicit owner-authorized AWS-014 checks.

This plan defines the approved scope. Repository code and recorded test/experiment evidence determine implementation status. The private execution ledger preserves completed issue history; it is never transferred or committed.

## Architecture and fixed defaults

Run exactly one EC2 with k3d and Spark Standalone, two Spark workers by default, PostgreSQL JDBC Iceberg catalog, Trino and Superset. GH Archive raw remains original compressed hourly JSON on S3. Bronze, Silver and Gold are Iceberg tables with Parquet files. Preserve local MinIO, existing daily Bronze processing, sequential ingestion and full Silver/Gold batch semantics.

Reuse existing credential isolation, temporary credential expiry/revision checks, scoped S3 locations, image pinning, resource admission and deployment guards. No additional cloud services, dependencies, separate repository or CI/CD infrastructure are part of this plan. See the [deployment design](aws-deployment-and-experiment-report.md) and [decisions](../decisions.md).

## Local scope and execution order

AWS-001 through AWS-005 and AWS-012 retain their completed implementations. AWS-006 and AWS-007 remain closed with the retained defaults; no future optimization gate blocks release. AWS-009 is SKIPPED/SCOPE_REMOVED: concurrent main SQL/dashboard availability during demo processing is outside scope. Existing basic service health and resource safety remain.

The remaining local order is AWS-008 -> AWS-010 -> AWS-011 -> AWS-013. Stop after AWS-013 with a release handoff. Do not repeat completed issues or execute AWS-014 onward without explicit owner authorization.

### AWS-008 - Minimal demo isolation

Reuse the scoped demo JDBC catalog and separate writable S3 warehouse. Share only immutable raw with main. Reuse the existing pipeline; no generation manager is required. A repeatable reset validates exact context, namespace, catalog and warehouse before mutation, defaults to a dry run, and requires explicit apply. Unregister only verified demo tables without purging data files. Never delete raw, main data or main catalog state. Demonstrate reset safety with isolated fixture inventories or mocks; real IAM denial is a cloud check.

### AWS-010 - Minimal worker experiment

Reuse worker profiles and the existing experiment harness. EXP-025 runs the same representative aggregation against a pinned Iceberg snapshot. The operator selects different admitted worker counts; a complete A/B matrix is optional. Record workload/query identity, actual workers/executors, input events/bytes, elapsed time, result digest/correctness, settings and available resource information. Save reusable JSON evidence and append numeric measurements to results/experiments.csv. Avoid a second benchmark orchestration framework.

After authorized cloud bootstrap, copy the full experiment example to a private runtime config. Select an existing snapshot of the demo `silver.events`, retain that snapshot, and set `worker_experiment.snapshot_id`. Render the selected profile, copy its `spark` settings into the complete runtime config, and set `expected_workers` to match. After the first verified baseline, copy its JSON `result_digest` to `expected_result_digest` for comparisons. The initial `observed_digest` flag alone is not a correctness comparison. Keep snapshot, query hash, input row/file-byte counts, cache condition and digest equivalent when comparing runs.

```bash
# Offline render is safe locally; APPLY and measurements below belong on authorized EC2.
make spark-profile CONFIG=config/aws-experiment.yml PROFILE=A WORKERS=2
make spark-profile CONFIG=config/aws-experiment.yml PROFILE=A WORKERS=2 APPLY=1
make exp CONFIG=config/aws-experiment.yml EXP=EXP-025
# For another worker count, drain first, render, update the private full config,
# apply the matching profile, and rerun the same pinned workload.
```

### AWS-011 - Native worker failure and recovery

Use two workers and a sufficiently expensive aggregation. Run a clean baseline, then the same pinned query/input with a worker failure. Verify an active task belongs to the selected worker and application immediately before deletion. Validate pod namespace, labels, owner and UID and use a UID deletion precondition. Never terminate Spark Master, Driver or EC2.

Observe executor loss and task retries, allow Kubernetes to replace the worker, verify registration with Spark Master and successful application completion with equal result digest. Record baseline/fault times and available loss/retry/recovery evidence. Missing signals remain explicitly unavailable or invalid; do not substitute readiness for retry proof. Spark provides recovery; no custom recovery algorithm is needed. Recovery is at logical worker level on one physical host.

Use the same full experiment config with the demo scope and two workers for `make fault CONFIG=config/aws-experiment.yml`. The workload must last long enough to observe an active task and replacement; a too-short run is invalid evidence and must not trigger a speculative worker deletion. Check Master and Application UI during the live rehearsal. The local MinIO `make fault` path remains separate and retains its existing behavior.

### AWS-013 - Essential local release gate

Run relevant unit/regression suites, offline configuration/infrastructure validation and small isolated integration fixtures where resources permit. Check deployment instruction/config completeness and existing safety controls. Use mocks for AWS; they do not prove cloud deployment success. No production resource profile, full-month input or 100M-event workload runs on the workstation.

Inspect CPU/RAM, Docker limits/current workloads and relevant filesystem free space before integration. Run one tiny synthetic Spark application at a time, preserve unrelated resources and stop on instability/OOM. Explicitly record any deferred Linux, live Spark/MinIO or cloud checks and their resume commands.

```bash
make check PY=python
make test PY=python
# Run the relevant tiny integration targets serially only after resource preflight.
# Optional integration targets already provided by Makefile include:
make test-bronze-spark CONFIG=config/local.yml
make test-silver-spark CONFIG=config/local.yml
make test-gold-spark CONFIG=config/local.yml
```

The release handoff includes summary, verified issue commits, complete working-tree status, test results/deferrals and the deployment checklist below. Preserve initial user changes and local main history; never stage credentials, tokens, real Kubernetes Secrets or private .local files. Stop for explicit owner authorization.

## Git release strategy

The owner creates and pushes a dedicated aws-deployment branch from the verified local HEAD. Agents do not create branches/worktrees, push, change remote repositories or rewrite history autonomously. EC2 must deploy from aws-deployment and verify the expected commit, rather than using remote main. Deployment fixes remain on aws-deployment during cloud testing. Merge into main only after AWS-014 and AWS-015 pass and the owner approves.

## AWS-014 - Deployment checklist after authorization

- Review the release commit, unresolved/deferred checks, current quote, budget, account, region, quota, one-instance template, EBS retention and scoped credentials before spending.
- Owner creates/pushes aws-deployment; transfer or clone that branch on EC2 and verify its exact commit. Exclude private .local files and all secrets from source transfer.
- Use the existing reviewed CloudFormation change-set flow for exactly one EC2 with EBS and S3. Keep retained state/raw/evidence protected.
- Confirm EBS state/scratch mounts, Docker/k3d/kubectl runtime versions and image digests. Build or pull the existing Spark/Superset images and import them into k3d as required by the platform entrypoint.
- Complete private runtime configuration from the examples: real bucket/warehouse locations, account/region/AMI pins, image pins, mounts and scoped catalog locations. Keep local MinIO configuration separate.
- Supply JDBC/bootstrap and short-lived scoped S3 credentials through private Kubernetes Secrets. Verify annotations, expiry, worker rollout revision, least privilege and denied main writes from demo identities. Do not commit real Secrets.
- Complete the missing AWS bootstrap implementation on the owner-created deployment branch before provisioning: host tools, cluster creation, static EBS PV/PVC bindings, PostgreSQL init Job, scoped Secrets/IAM, AWS Trino catalog/environment mounts, Spark Master/demo services and Superset wiring. Existing AWS manifests are partial building blocks. Keep Make as the supported operator entrypoint.
- Start PostgreSQL, Spark Master/two workers, Trino and Superset only after that bootstrap is reviewed. Verify basic health, S3A raw reads, Iceberg S3FileIO writes, JDBC catalog pointers and Trino read-only access.
- Run a small isolated end-to-end cloud smoke twice, verify counts/digests/raw checksums, basic dashboard SQL and restore/restart state. Record actual evidence; local mocks do not replace these checks.

```bash
# These AWS operations require explicit owner authorization.
make aws-preflight CONFIG=config/aws.yml
make aws-plan CONFIG=config/aws.yml
make aws-apply CONFIG=config/aws.yml CHANGE_SET=<stack>-review
make aws-start CONFIG=config/aws.yml
# Current AWS up only renders; this command does not create services.
make up CONFIG=config/aws.yml INFRASTRUCTURE_PLAN=1
# doctor currently checks local configuration, not AWS readiness.
# AWS-014 must provide and verify the Make bootstrap before the smoke below.
make all FROM=2024-01-01-0 TO=2024-01-01-0 CONFIG=config/aws-smoke.yml
make serve CONFIG=config/aws-smoke.yml SMOKE_HOUR=2024-01-01-0
```

Runtime files are private, environment-specific deliverables. Example configs deliberately contain unresolved values and must pass existing admission/identity controls before application. A command list is not evidence that a deployment has succeeded.

`load_config` reads one complete JSON-compatible YAML file and does not merge overlays. `config/aws.example.yml` is an infrastructure/reference fragment. Use the complete pipeline/demo/experiment examples as the shape of private runtime files. Set the S3 endpoint to null for AWS, set real raw/scoped warehouse URIs, choose matching worker/profile settings and supply image/AMI pins. The infrastructure template currently provisions one bucket and a host role; scoped writer/reader roles, immutable raw and denied cross-scope permissions still need AWS-014 provisioning and real verification. Inbound is closed by default, with optional explicit AdminCidr access.

The AWS-014 local bootstrap implementation below supersedes the earlier render-only limitation. Cloud acceptance remains pending; offline rendering and mocks do not establish actual deployment success.

### AWS-014 minimum bootstrap implementation and owner procedure

The implementation uses `make aws-host`, `make aws-iam-policies` and `make aws-bootstrap`. Existing `make up` remains the legacy infrastructure renderer; use the explicit bootstrap target for AWS services. Do not run these apply commands until provisioning/spend is separately authorized. No resources were provisioned during implementation.

Prepare a root-owned checkout of `aws-deployment` at the reviewed commit on Ubuntu 22.04/24.04 x86_64 EC2. Copy `config/aws-bootstrap.example.yml` to a private complete config, and `config/aws-secrets.example.yml` to a private mode-0600 file outside Git. Examples contain nulls, never real credentials. `load_config` does not merge files. Required values:

- Account, region, bucket, reviewed AMI, exact source_revision, all deployment mounts and image digest pins (Spark, Superset, k3s, PostgreSQL and Trino).
- Raw S3 prefix, distinct main/demo warehouse roots, main pipeline warehouse, approved operator role, dedicated Trino base role and separate main/demo reader role ARNs. Provision the generated policies/trust and bucket policy under owner review. The Trino base role must have only reader-role assumption, no direct S3/writer permissions; never supply host/writer credentials to Trino. Existing host role is broad and must not be used for pod sessions.
- Pinned Ubuntu docker.io package version; approved versioned download URLs and SHA-256 values for k3d, kubectl and AWS CLI v2. Owner must verify package/artifact availability; no downloads were performed locally.
- Exact state/scratch filesystem UUIDs. CloudFormation no longer selects or formats attached devices by size. Owner must inspect the returned EBS volume IDs and NVMe identities, explicitly initialize only newly created blank volumes when approved, and record their ext4 UUIDs. The installer refuses unknown, nonempty or mismatched mounts and never formats data.
- PostgreSQL administrator credentials; distinct main/demo writer and reader passwords; stable Superset key/admin password; short-lived scoped S3 writer sessions and a reader-only Trino base session. Fill all required Secret keys/scope/expiry annotations. Writer usernames must be gh_main_writer/gh_demo_writer and passwords must match catalog initialization; reader passwords must match Trino. Session TTL must exceed job timeout plus margin. Never commit these files or emit their values.

Offline review (valid, completed config required; no AWS calls):

```bash
make aws-host CONFIG=.local/aws-runtime.yml > .local/aws-host.sh
make aws-iam-policies CONFIG=.local/aws-runtime.yml > .local/aws-iam.json
make aws-secret-requirements CONFIG=.local/aws-runtime.yml
make aws-bootstrap CONFIG=.local/aws-runtime.yml > .local/aws-stack.json
make test-bootstrap PY=python
make check PY=python
```

After separate authorization, provisioning and explicit filesystem preparation, run from that root-owned checkout/root shell on EC2:

```bash
make aws-host CONFIG=.local/aws-runtime.yml APPLY=1
make aws-bootstrap CONFIG=.local/aws-runtime.yml SECRET_FILE=.local/aws-secrets.yml APPLY=1
make all CONFIG=.local/aws-runtime.yml FROM=2024-01-01-0 TO=2024-01-01-0
make serve CONFIG=.local/aws-runtime.yml SMOKE_HOUR=2024-01-01-0
# Repeat the same smoke, check raw checksum and Bronze/Silver/Gold counts/digests.
```

Bootstrap verifies branch/commit, EBS UUID mounts and Secret completeness, initializes retained PostgreSQL and catalog grants, starts the main Master/two workers, creates an idle demo pool, connects both read-only Trino catalogs and persistent Superset, and waits for service rollouts. Main/demo pools must not run simultaneously; use the existing admitted profile switch after drain for demo. No real Secrets are included in render output. Credential rotation requires updating the private Secret file and reapplying; Trino/worker revisions trigger new pods. Restart, restore, denied cross-scope writes, actual IAM policy acceptance, worker registration, dashboard health and end-to-end cloud smoke remain mandatory AWS-014 acceptance. Do not mark it DONE until those pass. On failure preserve EBS/S3/catalog state, inspect only the scoped resources, and stop the verified EC2 under the existing owner-approved lifecycle procedure.

## AWS-015 - Basic cloud pilot

Measure pipeline correctness, CPU/RAM/EBS use, S3 connectivity/storage and basic stage times on a bounded representative workload. Record observations in the experiment ledger, estimate full-workload feasibility/cost from the pilot and current approved quote, and reauthorize if the approved budget/scope cannot fit. Keep the two-worker default, daily Bronze and sequential ingestion. No optimization competition, profiling matrix or automatic P/P-small selection is mandatory.

## AWS-016 - Complete dataset and analytics

After the pilot passes and spending is authorized, process all 744 January 2024 UTC GH Archive objects, including the final day. Verify source-hour completeness, checksums, per-layer counts, duplicates/conflicts, event-time coverage and analytical outputs. Retain required Gold analytics, Trino SQL and Superset dashboards. A one-hour smoke is not full-month acceptance.

```bash
make all FROM=2024-01-01-0 TO=2024-01-31-23 CONFIG=config/aws.yml
make serve CONFIG=config/aws.yml SMOKE_HOUR=2024-01-31-23
```

## AWS-017 - Mandatory academic experiment evidence

| Requirement | Existing implementation / remaining evidence |
|---|---|
| Raw JSON versus Parquet/Iceberg storage size, scan throughput and analytical query latency | EXP-001; same input, compression and cache conditions |
| Representative query on actual 10M, 50M and 100M+ events where infrastructure/budget permit | EXP-023; measured counts/times and explicit infrastructure limitations |
| At least two partition layouts; pruning, small files and data imbalance | EXP-022 |
| Expensive aggregation at different worker counts | EXP-025; actual CPU/RAM and limits of multiple logical workers on one EC2 |
| Normal aggregation versus the same workload with worker failure | AWS-011 / make fault; correct output and loss/retry/replacement evidence |
| An expensive Spark execution plan and dominant cost | EXP-023 / EXP-025; identify shuffle, skew or another observed cost |

Reuse existing runners and save reproducible evidence before the presentation. No mandatory complete A/B worker matrix or fixed repeat count is imposed. Report uncertainty and cache conditions honestly. All report/slide numbers trace to results/experiments.csv; never invent or extrapolate a benchmark value.

## AWS-018 - Minimal classroom rehearsal

Rehearse Spark Master/Application UI, two active workers, an active analytical workload, worker termination, observable retries/recovery, worker restart/registration and successful result verification. Select a suitable workload based on measured behavior. Dashboard and Trino demonstrations may run separately. No concurrent load test, dual 24h/1h rehearsal or strict ten-minute gate is required. Keep an identified prior evidence replay if a live run is unavailable.

## AWS-019 - Safe closeout

Stop the verified EC2 when idle; retain required S3 data, PostgreSQL catalog state, Superset state and experimental evidence. Export manifests and safe configuration/evidence references and verify restore before approved destructive cleanup. Keep scoped cleanup dry-run by default, check identity/tags and retention, and preserve data on mismatch. Track remaining EBS/S3/snapshot/IP costs against the existing approved budget controls.

```bash
make aws-stop CONFIG=config/aws.yml
make aws-cleanup CONFIG=config/aws.yml
# Destructive cleanup is a separate owner-approved operation.
make aws-cleanup CONFIG=config/aws.yml APPLY=1 STACK=<stack>
```


## Updating the deployed revision and running isolated acceptance

Back up the current private runtime and any changed experiment evidence on the state volume. Verify the backup checksums. Fetch the reviewed `aws-deployment` commit in the trusted EC2 checkout and verify the checkout matches the merged SHA. Keep the previous revision, image digests, and runtime as a rollback set. Build and pin a replacement image when its build context changes. The Spark driver packages repository Python and job scripts with each submission, so repository code changes alone can use the previously pinned runtime image.

The rotating runtime sets `deployment.credential_mode` to `rotating-profile` and pins the host role ARN and kubeconfig. Review the output of `make aws-refresh-policy CONFIG=<runtime>`, then add the scoped host policy and merge the trust principal into the existing workload roles. On the existing cluster, run `make aws-refresh-install CONFIG=<runtime>`, then `make aws-bootstrap CONFIG=<runtime> APPLY=1`. The runtime keeps the JDBC and Superset passwords already configured. Compare the renewal timer status and the restricted Secret expiry annotations. Check that the deployed Spark and Trino workloads keep S3 access through an actual session rotation.

To copy the existing raw files, set the new runtime's raw and manifest paths beneath its scratch mount and run `make aws-cache SOURCE_CONFIG=<previous-runtime> CONFIG=<runtime>` before activating those paths. Check the new manifest and cache checksums. The prior cache is retained for rollback.

Run smoke with `make demo-run FROM=2024-01-01-0 TO=2024-01-01-0 CONFIG=<demo-runtime>` on the existing demo namespace and catalog. Use the main worker drain and demo profile switch through `make spark-profile` with explicit `APPLY=1`. Keep demo's result paths separate from main and leave the main Superset dashboard on the main catalog. Record worker comparisons using `make exp EXP=EXP-025 CONFIG=<demo-worker-runtime>`, with the same `worker_experiment.snapshot_id` and `archive_hour` for both profiles. Restore the main worker pool after demo acceptance.

For rollback, drain the active worker pool, restore the saved runtime and image pins, and synchronize the trusted checkout to the previous reviewed SHA. Reapply bootstrap and verify the previous worker profile and Trino read path. Use a valid scoped session if reverting to the explicit-session mode.
