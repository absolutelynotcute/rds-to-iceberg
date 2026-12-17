# Short-lived AWS integration test

This runner is for an explicitly approved, isolated commercial AWS account.
See the [managed results](../../AWS_TEST_RESULTS.md). Never point it at existing databases.
It creates named IAM roles and runs SSM commands on a newly created host.
A managed sandbox run remains unverified until its manifest records both
source passes, test_pass and verified_clean.

## No AWS account required

Run from the repository root with Linux, uv, Docker, JDK 25, curl, tar and
sha256sum. The price plan reads public AWS regional catalogs over HTTPS
without AWS credentials. The EC2 catalog can be large. All other commands
in this section work without AWS APIs.

```sh
scripts/aws-sandbox.sh plan --region us-east-1
scripts/cloud-check.sh
docker build -t ice1-cloud:local -f cloud/Dockerfile .
docker build -t ice1-capture:embedded deploy/capture
uv run --project cloud --frozen python cloud/container_check.py
uv run --project cloud --frozen python deploy/sandbox/test_run.py
uv run --project cloud --frozen python deploy/sandbox/validate.py
uv run --project cloud --frozen python deploy/sandbox/rehearse.py
```

The rehearsal uses disposable local fixtures with a PostgreSQL journal.
It exercises two actual DB engines, two tables, a concurrent snapshot write,
a process exit between commits, replay, key reuse during downtime and
nullable-column evolution. It uses a SQL catalog and simulated S3 with a
DuckDB oracle. It cannot validate IAM, Glue optimistic locking, Athena,
RDS privileges, managed TLS or the watchdog's AWS permissions.

## Authorization and preflight

Confirm the precise profile, AWS account ID, region, owner, time window,
total USD ceiling and permission to provision and delete only this run's
resources including a temporary IPv4 address with no public ingress.
The example price worksheet is a planning estimate. No free-tier credits
are assumed. Current primary rates are downloaded again before an apply.
Ancillary costs are allowances. The runner compares the upper estimate
with 70 percent of the approved budget, reserving the rest for cleanup.
AWS charges cannot be hard-capped by this process. Check actual billing
after cost data arrives. Do not issue another apply to retry a paid run
without deducting its spend and elapsed time from the existing approval.

Use a named profile with credentials valid for the window plus cleanup.
Do not export access keys or endpoint overrides. The caller must be allowed
to describe and create/delete the resources in host.yaml, source.yaml,
../aws/storage.yaml and the generated watch.py stack, including IAM role
creation and passing, SSM Run Command, CloudFormation events, S3 version
cleanup, Glue table writes, Athena queries and inventory. The account must
allow a VPC, two AZs, a public compute subnet, two private database subnets,
one IPv4 address and Amazon Linux 2023 with SSM. Check account quotas,
organizational restrictions and Lake Formation settings first. Do not
grant broad rights to work around a denied operation. Run on x86-64 Linux.
Use an approved deployment identity only in a dedicated sandbox.

## Execute once after approval

Set PROFILE, ACCOUNT, REGION, OWNER, BUDGET and MINUTES to approved values.
Set STATE to an unused private absolute manifest path outside the checkout.
Keep this path for recovery. Use a stable network connection for the image
upload. The runner refuses to overwrite an existing run.

```sh
scripts/aws-sandbox.sh test --profile "$PROFILE" --account "$ACCOUNT" \
  --region "$REGION" --owner "$OWNER" --budget "$BUDGET" --minutes "$MINUTES" \
  --manifest "$STATE" --approve-disposable-ipv4
```

DuckDB reads exact Iceberg metadata locations using the named AWS profile.
Install its aws, httpfs and iceberg extensions locally before running.
Use `--reader athena` only for Athena compatibility testing. The default
skips workgroup creation and query execution. Both modes use Glue for
optimistic commits and check for residual resources at teardown.

Both test and apply run the complete experiment and tear it down. Neither
is a provision-and-leave-running mode. The defaults are USD 5 and 120
minutes. The final 30 minutes are reserved for cleanup. The runner
declines a source phase with under 20 minutes of test time left.
The time window starts just before creating the first stack.

1. Build and pin local image IDs, verify STS, check orderable versions
   and obtain the current Amazon Linux AMI. The runner selects MySQL 8.4
   and Aurora PostgreSQL 17. It refuses unsupported engine families.
2. Create a CloudFormation-managed EventBridge rule and Lambda. The
   scheduled function must remove the canary stack before any database
   can start. It checks the run ID and starts independent cleanup at
   expiry. The canary proves invocation and canary deletion only.
3. Test Glue conditional commits, duplicate delivery and independent
   DuckDB or Athena reads before creating the compute host. No ECR is needed.
   A versioned S3 bucket holds images, test files and query results.
4. Load verified images onto the disposable t3.medium instance and run
   the source phases serially with separate PostgreSQL journal volumes.
   JDBC and journal traffic stay on host loopback. Database connections
   to the managed writers use verified TLS. Temporary credentials are
   generated privately. The sandbox assumes trusted images and host.
5. Compare source counts and canonical digests with DuckDB or paginated Athena
   readback. The optional Athena workgroup limits each query to 100 MiB and the runner
   reserves that amount against 1 GiB before each submission. Each phase
   verifies the publication sequence. The sandbox-only fault wrapper
   exits after a successful table commit, before publication returns.
   While the worker is down the reader must see updated orders and the old
   ledger. The recovery clock starts after this deliberate observation.
   The next outage stops both workers and kills the journal container,
   commits source writes and restarts the journal from its volume.
   The backlog phase checks rollback and integer boundaries, repeat changes
   to one row, key reuse, transient rows, savepoints, bulk updates and a
   primary key move. Capture is then killed. Two rejected writes and 13
   committed transactions run while capture is offline. The last transaction
   changes 1,004 rows. The harness requires both tables to converge at
   sequence 27. Four SQL sessions then transfer units between the same
   two rows, committing twelve transactions and rolling back four. The
   runner records write and catch-up time, checks balances, compares all
   rows at sequence 39 and audits the receipt history for duplicate replay.
   No managed failover or promotion is requested.
6. Stop and delete test resources. The normal cleanup and independent
   watchdog use stack ownership tags, exact names and verified bucket
   ownership. The guard stack is last. The stack canary cannot guarantee
   deletion in the face of AWS outages or missing permissions.

## Interruption and cleanup

Use the same target and the original manifest, even if creation failed.
The inventory is read-only in AWS. It records findings locally. Do not
run another writer against the same manifest while the controller is live.

```sh
scripts/aws-sandbox.sh inventory --profile "$PROFILE" --account "$ACCOUNT" --region "$REGION" --manifest "$STATE"
scripts/aws-sandbox.sh destroy --profile "$PROFILE" --account "$ACCOUNT" --region "$REGION" --manifest "$STATE"
scripts/aws-sandbox.sh verify-clean --profile "$PROFILE" --account "$ACCOUNT" --region "$REGION" --manifest "$STATE"
```

A failure or pending deletion needs immediate investigation. Check
CloudFormation stack events by the exact ARNs in the manifest. Check RDS
writers, clusters, retained backups, snapshots, volumes, network interfaces,
SSM command status, secrets, IAM roles and S3 versions. Re-run destroy
after fixing the specific blocker, then verify-clean. Never remove
another team's resource because its name looks similar. Do not wait for
billing to terminate resources. Reconcile the private manifest against
the account's delayed cost data and update AWS_TEST_RESULTS.md with
redacted evidence. Do not commit the manifest.

## Faster repeat runs (proposed, opt-in)

The first run sent a 2.5 GiB docker save archive. The runner now compresses it with gzip on every run.
That archive contains the Python writer, Java capture adapter and PostgreSQL
journal image. It is independent of the size of the source fixtures.

For repeated runs use a separate, explicitly approved private ECR registry
in the test region. Keep three repositories in a long-lived stack outside
the sandbox deletion role. Push each image only when its inputs change.
Mirror the pinned PostgreSQL image once. Keep dependencies in earlier
Docker layers so a source edit only changes the final application layers.

* Record all three immutable repository digests in the run manifest.
  Grant the worker pull access only to these repositories and obtain a
  short-lived login on the worker. Pull by digest and tag locally with the
  names expected by remote.sh. Abort before database creation on mismatch.
* Continue sending the small fixture scripts with checksums per run.
  Never bake credentials, offsets, source data or journal state into images.
* Preview lifecycle policies, then retain the five latest builds per
  repository and expire untagged layers via untagged image expiry after
  seven days. Budget for storage separately and provide explicit removal.
* Keep the current disposable archive path for first-time users. Measure
  upload, pull and database startup separately before retaining anything
  else. Use the local rehearsal for most iterations. Batch multiple cloud
  tests within one bounded run using fresh schemas, slots and generations.

See [ECR pricing](https://aws.amazon.com/ecr/pricing/) and
[lifecycle policies](https://docs.aws.amazon.com/AmazonECR/latest/userguide/LifecyclePolicies.html).

## Check a running test from another terminal

From the repository root, run `python3 scripts/aws-status.py`. It reads the
highest-numbered run in ~/.local/state/ice1-goal2 without contacting AWS.
To pin a run, pass its private JSON manifest path as the only argument.
The adjacent .log file contains the controller output when redirected there.
Use the same user and machine over SSH. A fresh Codex session can read
these files without rerunning the tests. A stale timestamp alone cannot
distinguish a slow operation from an interrupted controller.

A completed standard run records test_pass and verified_clean independently.
If the controller died, the AWS watchdog can still clean up but cannot update
the local manifest. Run verify-clean as documented above after expiry.
Do not provision another sandbox to check an existing one. The time window
accepts 31 to 240 minutes including a 30-minute reserve. Default 120 minutes.

### Timing a grouped publication

The native writer stages every participant before its first catalog
update. The history audit reports Iceberg metadata preparation intervals
and gaps. They cannot measure the interval between visible catalog commits.
Use the contention drain measurement for the whole burst and the forced
interruption check for partial visibility and pinned-reader recovery.
Earlier AWS reports used a writer that prepared one table at a time.
