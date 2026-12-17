"""Create and remove one private, single-use AWS test environment."""

import argparse
import datetime
import hashlib
import json
import math
import os
import re
import secrets
import shlex
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import boto3
import expiry
import prices
import watch
from botocore.config import Config
from botocore.exceptions import ClientError
from exercise import digest

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT / "cloud"))
PARTS = ("guard", "canary", "storage", "host", "mysql", "aurora")
GIB = 1024**3
MAX_QUERY = 100 * 1024**2
IMAGES = ["ice1-cloud:local", "ice1-capture:embedded", "postgres:17-bookworm"]


def require(condition, reason):
    if not condition:
        raise RuntimeError(reason)


def now():
    return datetime.datetime.now(datetime.UTC).isoformat()


def guard_cost(manifest, clock, extra=0):
    elapsed = clock - manifest["start"]
    sheet = manifest["prices"]
    limit = manifest["budget"]
    require(math.isfinite(limit) and 0 < limit <= 5, "invalid approved ceiling")
    require(
        0 <= elapsed < manifest["minutes"] * 60 - 1800, "cleanup time reserve reached"
    )
    bound = sheet["planning_upper_usd"] + extra
    require(0 < bound <= limit * 0.7, "budget or cleanup reserve exceeded")
    return round(bound, 4)


def check_identity(session, account, region):
    require(
        re.fullmatch(r"[0-9]{12}", account)
        and session.region_name == region
        and re.fullmatch(r"[a-z]{2}-[a-z]+-\d", region),
        "invalid target",
    )
    actual = session.client("sts").get_caller_identity()
    require(actual["Account"] == account, "profile does not match approved sandbox")
    return actual["Arn"]


def file_hash(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def save(path, data):
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as f:
        json.dump(data, f, indent=2)
        f.flush()
        os.fsync(f.fileno())
    os.replace(f.name, path)
    fd = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def version(rds, engine, size, major):
    pages = rds.get_paginator("describe_orderable_db_instance_options").paginate(
        Engine=engine, DBInstanceClass=size, Vpc=True
    )
    versions = {
        r["EngineVersion"]
        for p in pages
        for r in p["OrderableDBInstanceOptions"]
        if r["EngineVersion"].startswith(major + ".")
        and r.get("SupportsStorageEncryption")
    }
    for v in sorted(
        versions, key=lambda x: tuple(map(int, re.findall(r"\d+", x))), reverse=True
    ):
        info = rds.describe_db_engine_versions(Engine=engine, EngineVersion=v)[
            "DBEngineVersions"
        ]
        if (
            info
            and info[0]["Status"] == "available"
            and info[0]["DBParameterGroupFamily"] == engine + major
        ):
            return v
    raise RuntimeError("no supported " + engine + " " + size + " in selected region")


def final_source_rows(result):
    # DDL emits a pre-DML digest followed by the committed post-DML rows.
    return next(row for row in reversed(result) if "orders" in row)


def storage_template(bucket, athena=True):
    body = (HERE.parent / "aws/storage.yaml").read_text()
    require(body.count("      BucketEncryption:") == 1, "storage template changed")
    if not athena:
        body = (
            body.split("  Workgroup:", 1)[0] + "Outputs:" + body.split("Outputs:", 1)[1]
        )
    return body.replace(
        "      BucketEncryption:",
        "      BucketName: " + bucket + "\n      BucketEncryption:",
    )


class Run:
    def __init__(self, path, m, session):
        self.path = path
        self.m = m
        self.session = session
        self.name = m["run"]
        require(re.fullmatch("ice1-[a-f0-9]{16}", self.name), "unexpected run id")
        self.db = self.name.replace("-", "_")
        self.bucket = self.name + "-" + m["account"]
        self.clients = {}
        self.cf = self.client("cloudformation")
        self.last = 0

    def client(self, service):
        if service in self.clients:
            return self.clients[service]
        self.clients[service] = self.session.client(
            service,
            config=Config(
                connect_timeout=5, read_timeout=20, retries={"total_max_attempts": 3}
            ),
        )

        return self.clients[service]

    def note(self, event, **kwargs):
        entry = {"at": now(), "event": event, **kwargs}
        self.m["events"].append(entry)
        save(self.path, self.m)
        print(json.dumps(entry), flush=True)

    def tick(self, phase=False):
        bound = guard_cost(self.m, time.time())
        if phase or time.time() - self.last >= 50:
            self.last = time.time()
            present = []
            for part in self.m["stacks"]:
                s = expiry.lookup(self.cf, self.name, part)
                if s:
                    present.append(part)
            require(
                not ("mysql" in present and "aurora" in present), "overlapping sources"
            )
            self.note(
                "budget",
                elapsed_seconds=int(time.time() - self.m["start"]),
                accrued_estimate_upper=round(
                    self.m["prices"]["upper_hourly"]
                    * max(1, (time.time() - self.m["start"]) / 3600)
                    + sum(self.m["prices"]["variable_charge_allowances_usd"].values()),
                    3,
                ),
                planning_upper=bound,
                remaining_after_upper=round(self.m["budget"] - bound, 3),
                present=present,
            )

    def create(self, part, body, **params):
        self.tick(True)
        require(
            part in PARTS and part not in self.m["stacks"], "duplicate stack operation"
        )
        name = self.name + "-" + part
        self.m["stacks"][part] = {"name": name}
        self.note("create_intent", stack=name)
        tags = {
            "Project": "ice1",
            "Ice1Run": self.name,
            "Owner": self.m["owner"],
            "Expiry": str(self.m["expiry"]),
        }
        request = {
            "StackName": name,
            "TemplateBody": body,
            "Parameters": [
                {"ParameterKey": k, "ParameterValue": v} for k, v in params.items()
            ],
            "Tags": [{"Key": k, "Value": v} for k, v in tags.items()],
            "Capabilities": ["CAPABILITY_NAMED_IAM"],
            "OnFailure": "DELETE",
            "TimeoutInMinutes": 25,
            "ClientRequestToken": name,
        }
        try:
            response = self.cf.create_stack(**request)
        except Exception:
            # Reconcile uncertain creates by exact name plus ownership, never by prefix.
            stack = expiry.lookup(self.cf, self.name, part)
            if not stack:
                raise
            response = {"StackId": stack["StackId"]}
            self.note("create_response_lost", part=part)
        self.m["stacks"][part]["arn"] = response["StackId"]
        self.note("create_submitted", stack=name)
        while True:
            self.tick()
            st = expiry.lookup(self.cf, self.name, part)
            require(st, "stack disappeared " + name)
            status = st["StackStatus"]
            if status == "CREATE_COMPLETE":
                break
            require(
                status == "CREATE_IN_PROGRESS", "stack failed " + name + " " + status
            )
            time.sleep(6)
        resources = self.cf.list_stack_resources(StackName=st["StackId"])[
            "StackResourceSummaries"
        ]
        self.m["stacks"][part]["resources"] = {
            r["LogicalResourceId"]: r.get("PhysicalResourceId") for r in resources
        }
        self.note("ready", part=part)
        return {o["OutputKey"]: o["OutputValue"] for o in st.get("Outputs", [])}

    def arm(self):
        self.create(
            "guard",
            json.dumps(
                watch.template(
                    self.name, self.m["account"], self.m["region"], self.m["expiry"]
                )
            ),
        )
        self.create(
            "canary",
            json.dumps(
                {
                    "Resources": {
                        "Proof": {
                            "Type": "AWS::S3::Bucket",
                            "Properties": {
                                "BucketName": self.name + "-canary-" + self.m["account"]
                            },
                        }
                    }
                }
            ),
        )
        deadline = time.time() + 240
        while expiry.lookup(self.cf, self.name, "canary"):
            require(time.time() < deadline, "expiry canary timed out")
            self.tick()
            time.sleep(5)
        probe = self.cf.describe_stacks(StackName=self.m["stacks"]["canary"]["arn"])[
            "Stacks"
        ][0]
        require(
            probe["StackStatus"] == "DELETE_COMPLETE", "canary delete not confirmed"
        )
        self.note("expiry_canary_removed")

    def query(self, sql):
        require(self.m["reserved_bytes"] + MAX_QUERY <= GIB, "Athena cumulative limit")
        self.m["reserved_bytes"] += MAX_QUERY
        token = secrets.token_hex(20)
        self.note("query_intent", token=token)
        athena = self.client("athena")
        q = athena.start_query_execution(
            QueryString=sql, WorkGroup=self.db, ClientRequestToken=token
        )["QueryExecutionId"]
        self.note("query", id=q)
        done = False
        try:
            for _ in range(90):
                self.tick()
                status = athena.get_query_execution(QueryExecutionId=q)[
                    "QueryExecution"
                ]
                state = status["Status"]["State"]
                if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
                    done = True
                    scanned = status["Statistics"].get("DataScannedInBytes", MAX_QUERY)
                    self.m["reserved_bytes"] += scanned - MAX_QUERY
                    self.note("scanned", id=q, bytes=scanned, state=state)
                    require(
                        state == "SUCCEEDED" and self.m["reserved_bytes"] <= GIB,
                        "Athena query failed or scan budget exceeded",
                    )
                    pages = athena.get_paginator("get_query_results").paginate(
                        QueryExecutionId=q
                    )
                    rows = [
                        [v.get("VarCharValue") for v in row["Data"]]
                        for p in pages
                        for row in p["ResultSet"]["Rows"]
                    ]
                    return rows[1:]
                time.sleep(2)
            raise TimeoutError("Athena query timed out")
        finally:
            if not done:
                athena.stop_query_execution(QueryExecutionId=q)

    def read_rows(self, table, columns):
        if self.m.get("reader", "athena") == "athena":
            return self.query(
                f'SELECT {columns} FROM "{self.db}"."{table}" ORDER BY id'
            )
        import duckdb
        import publisher

        location = (
            publisher.catalog().load_table(self.db + "." + table).metadata_location
        )
        require(
            location.startswith(f"s3://{self.bucket}/tables/"),
            "unexpected metadata path",
        )
        with duckdb.connect() as reader:
            reader.execute("LOAD aws")
            reader.execute("LOAD iceberg")
            reader.execute(
                f"CREATE SECRET (TYPE s3, PROVIDER credential_chain, REGION '{self.m['region']}', SCOPE 's3://{self.bucket}/')"
            )
            return reader.execute(
                f"SELECT {columns} FROM iceberg_scan(?) ORDER BY id", [location]
            ).fetchall()

    def probe(self):
        import publisher
        from pyiceberg.exceptions import CommitFailedException

        self.create(
            "storage",
            storage_template(self.bucket, self.m["reader"] == "athena"),
            DatabaseName=self.db,
        )
        os.environ["ICE1_WAREHOUSE"] = "s3://" + self.bucket + "/tables"
        cat = publisher.catalog()
        name = self.db + ".probe"
        publisher.initialize(cat, name, "probe", "a")
        batch = {
            "generation": "probe",
            "sequence": 1,
            "events": [{"op": "r", "after": {"id": 1, "amount": 42}}],
        }
        publisher.publish(cat.load_table(name), "a", batch)
        stale = cat.load_table(name)
        require(
            not publisher.publish(cat.load_table(name), "a", batch), "ambiguous retry"
        )
        publisher.takeover(cat.load_table(name), "probe", "a", "b")
        try:
            publisher.publish(
                stale,
                "a",
                dict(batch, sequence=2, events=[{"op": "d", "before": {"id": 1}}]),
            )
        except CommitFailedException:
            pass
        else:
            raise RuntimeError("Glue accepted stale commit")
        require(
            self.read_rows("probe", "id,amount") in ([["1", "42"]], [(1, 42)]),
            "readback probe failed",
        )
        self.note("storage_pass")

    def command(self, cmd, timeout=540):
        self.tick()
        ssm = self.client("ssm")
        instance = self.host["Instance"]
        response = ssm.send_command(
            InstanceIds=[instance],
            DocumentName="AWS-RunShellScript",
            Parameters={
                "commands": ["set -eu", cmd],
                "executionTimeout": [str(timeout)],
            },
            TimeoutSeconds=timeout,
        )
        token = response["Command"]["CommandId"]
        self.note("remote", id=token)
        until = time.time() + timeout
        while time.time() < until:
            self.tick()
            try:
                state = ssm.get_command_invocation(CommandId=token, InstanceId=instance)
            except ssm.exceptions.InvocationDoesNotExist:
                time.sleep(2)
                continue
            if state["Status"] == "Success":
                return [
                    json.loads(line)
                    for line in state["StandardOutputContent"].splitlines()
                    if line.startswith("{")
                ]
            require(
                state["Status"] in ("Pending", "InProgress", "Delayed"),
                "SSM failure, inspect redacted diagnostics for " + token,
            )
            time.sleep(4)
        raise TimeoutError("SSM deadline")

    def prepare_host(self, archive):
        self.host = self.create(
            "host",
            (HERE / "host.yaml").read_text(),
            Name=self.name,
            Bucket=self.bucket,
            Database=self.db,
            Image=self.m["ami"],
        )
        s3 = self.client("s3")
        checks = []
        for file in (
            archive,
            HERE / "exercise.py",
            HERE / "fault.py",
            HERE / "remote.sh",
            HERE.parent / "aws/capture.properties.example",
        ):
            self.tick()
            checks.append(
                file_hash(file)
                + "  "
                + ("/var/tmp/images.tar.gz" if file == archive else file.name)
            )
            s3.upload_file(
                str(file),
                self.bucket,
                "input/" + file.name,
                Callback=lambda _: self.tick(),
            )
        for _ in range(60):
            self.tick()
            if self.client("ssm").describe_instance_information(
                Filters=[{"Key": "InstanceIds", "Values": [self.host["Instance"]]}]
            )["InstanceInformationList"]:
                break
            time.sleep(5)
        else:
            raise TimeoutError("SSM registration")
        region = self.m["region"]
        checksum_list = "\n".join(checks)
        self.command(f"""cloud-init status --wait >/dev/null
install -d -m 700 -o 65532 /run/ice
cd /run/ice
aws s3 cp --only-show-errors --recursive s3://{self.bucket}/input/ . --exclude images.tar.gz
aws s3 cp --only-show-errors s3://{self.bucket}/input/images.tar.gz /var/tmp/images.tar.gz
echo '{checksum_list}' | sha256sum -c -
docker load -i /var/tmp/images.tar.gz >/dev/null
unlink /var/tmp/images.tar.gz
mv capture.properties.example template
chmod 644 exercise.py fault.py template
printf '%s\\n' 'export AWS_DEFAULT_REGION={region} ICE1_WAREHOUSE=s3://{self.bucket}/tables' > settings
chmod 600 settings
docker info >/dev/null""")

    def compare(self, gen, phase, expected):
        require(set(expected) == {"orders", "ledger"}, "missing source evidence")
        extra = ",extra" if phase in ("ddl", "edges", "contention") else ""
        for table in ("orders", "ledger"):
            cols = "id,amount" + (extra if table == "orders" else "")
            data = self.read_rows(gen + "_" + table, cols)
            actual = [
                len(data),
                digest(
                    [
                        [None if cell is None else int(cell) for cell in row]
                        for row in data
                    ]
                ),
            ]
            self.note(
                "reconcile",
                generation=gen,
                phase=phase,
                table=table,
                source=expected[table],
                reader=self.m.get("reader", "athena"),
                actual=actual,
            )
            require(actual == expected[table], "independent readback mismatch")

    def source(self, part):
        require(self.m["expiry"] - time.time() > 1200, "insufficient source window")
        cfg = self.m["engines"][part]
        endpoint = self.create(
            part,
            (HERE / "source.yaml").read_text(),
            Name=self.name + "-" + part,
            SubnetGroup=self.host["SubnetGroup"],
            Group=self.host["Group"],
            Secret=self.host["Secret"],
            **cfg,
        )
        self.exercise(part, endpoint)
        while expiry.drop(self.cf, self.name, part):
            self.tick()
            time.sleep(12)
        require(not self.database_ids(), "previous source still exists")
        self.note("source_pass", source=part)

    def exercise(
        self,
        part,
        endpoint,
        phases=("setup", "mixed", "offline", "ddl", "backlog", "finish"),
    ):
        gen = self.db + "_" + part
        previous = {}
        for phase in phases:
            self.tick(True)
            args = [phase]
            if phase == "setup":
                args.extend([part, endpoint["Host"], self.db, gen, self.host["Secret"]])
            began = time.monotonic()
            result = self.command("bash /run/ice/remote.sh " + shlex.join(args))
            if phase == "mixed":
                after = final_source_rows(result)
                self.compare(
                    gen,
                    "paused",
                    {"orders": after["orders"], "ledger": previous["ledger"]},
                )
                self.note("partial_visibility", source=part, orders=4, ledger=3)
                began = time.monotonic()
                result.extend(self.command("bash /run/ice/remote.sh recover"))
            if phase == "backlog":
                edges = [row for row in result if "edge" in row]
                require(len(edges) == 8, "missing edge evidence")
                self.note("edges", source=part, checks=edges)
                require(
                    any(row.get("sequences") == ["27", "27"] for row in result),
                    "backlog replay mismatch",
                )
                self.compare(
                    gen, "edges", next(row for row in result if "orders" in row)
                )
                continue
            if phase == "finish":
                self.note(
                    "contention",
                    source=part,
                    **next(r["contention"] for r in result if "contention" in r),
                )
                require(
                    any(r.get("sequences") == ["39", "39"] for r in result),
                    "contention sequence mismatch",
                )
                self.compare(gen, "contention", final_source_rows(result))
                import audit
                import publisher

                self.note(
                    "history",
                    source=part,
                    **audit.audit(publisher.catalog(), self.db, gen, 39),
                )
            if phase != "finish":
                expected = final_source_rows(result)
                previous = expected
                progress = next(row for row in result if "sequences" in row)
                target = {"setup": "3", "mixed": "4", "offline": "5", "ddl": "6"}[phase]
                require(
                    progress["sequences"] == [target, target],
                    "unexpected publication count",
                )
                self.note(
                    "published",
                    source=part,
                    phase=phase,
                    seconds=round(time.monotonic() - began, 2),
                    **progress,
                )
                self.compare(gen, phase, expected)

    def database_ids(self):
        out = []
        rds = self.client("rds")
        for operation, group, key in [
            ("describe_db_instances", "DBInstances", "DBInstanceIdentifier"),
            ("describe_db_clusters", "DBClusters", "DBClusterIdentifier"),
        ]:
            for page in rds.get_paginator(operation).paginate():
                out.extend(
                    item[key]
                    for item in page[group]
                    if item[key]
                    in {
                        self.name + "-mysql",
                        self.name + "-aurora",
                        self.name + "-aurora-writer",
                    }
                )
        return out

    def inventory(self):
        active = {}
        for part in PARTS:
            stack = expiry.lookup(self.cf, self.name, part)
            if stack:
                active[part] = stack["StackStatus"]
        residual = self.database_ids()
        for bucket in (self.bucket, self.name + "-canary-" + self.m["account"]):
            try:
                self.client("s3").head_bucket(
                    Bucket=bucket, ExpectedBucketOwner=self.m["account"]
                )
            except ClientError as e:
                if not expiry.missing(e, "404", "NoSuchBucket"):
                    raise
            else:
                residual.append(bucket)
        ec2 = self.client("ec2")
        filters = [{"Name": "tag:Ice1Run", "Values": [self.name]}]
        for method, group, key in [
            ("describe_volumes", "Volumes", "VolumeId"),
            ("describe_vpcs", "Vpcs", "VpcId"),
            ("describe_network_interfaces", "NetworkInterfaces", "NetworkInterfaceId"),
            ("describe_addresses", "Addresses", "PublicIp"),
        ]:
            for item in getattr(ec2, method)(Filters=filters)[group]:
                residual.append(item[key])
        for page in (
            self.client("rds").get_paginator("describe_db_snapshots").paginate()
        ):
            residual.extend(
                s["DBSnapshotIdentifier"]
                for s in page["DBSnapshots"]
                if s["DBInstanceIdentifier"].startswith(self.name + "-")
            )
        for page in (
            self.client("rds").get_paginator("describe_db_cluster_snapshots").paginate()
        ):
            residual.extend(
                s["DBClusterSnapshotIdentifier"]
                for s in page["DBClusterSnapshots"]
                if s["DBClusterIdentifier"] == self.name + "-aurora"
            )
        for svc, method, kwargs, missing in [
            (
                "events",
                "describe_rule",
                {"Name": self.name + "-expiry"},
                "ResourceNotFoundException",
            ),
            (
                "lambda",
                "get_function",
                {"FunctionName": self.name + "-expiry"},
                "ResourceNotFoundException",
            ),
            ("glue", "get_database", {"Name": self.db}, "EntityNotFoundException"),
            (
                "secretsmanager",
                "describe_secret",
                {"SecretId": self.name + "-bootstrap"},
                "ResourceNotFoundException",
            ),
            ("iam", "get_role", {"RoleName": self.name + "-host"}, "NoSuchEntity"),
            ("iam", "get_role", {"RoleName": self.name + "-watch"}, "NoSuchEntity"),
        ]:
            try:
                getattr(self.client(svc), method)(**kwargs)
            except ClientError as e:
                if not expiry.missing(e, missing):
                    raise
            else:
                residual.append(svc + ":" + str(kwargs))
        args = {}
        while True:
            page = self.client("athena").list_work_groups(**args)
            if any(w["Name"] == self.db for w in page["WorkGroups"]):
                residual.append("Athena " + self.db)
            if not page.get("NextToken"):
                break
            args = {"NextToken": page["NextToken"]}
        for operation, key, identifier in [
            (
                "describe_db_instance_automated_backups",
                "DBInstanceAutomatedBackups",
                "DBInstanceIdentifier",
            ),
            (
                "describe_db_cluster_automated_backups",
                "DBClusterAutomatedBackups",
                "DBClusterIdentifier",
            ),
        ]:
            rds = self.client("rds")
            args = {}
            while True:
                page = getattr(rds, operation)(**args)
                residual.extend(
                    item[identifier]
                    for item in page.get(key, [])
                    if item.get(identifier, "").startswith(self.name + "-")
                )
                if not page.get("Marker"):
                    break
                args = {"Marker": page["Marker"]}
        self.note("inventory", stacks=active, residual=residual)
        return not active and not residual

    def destroy(self):
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        deadline = time.time() + 1800
        last = None
        if self.m["stacks"].get("host", {}).get("resources", {}).get("Machine"):
            instance = self.m["stacks"]["host"]["resources"]["Machine"]
            machines = self.client("ec2").describe_instances(
                Filters=[
                    {"Name": "instance-id", "Values": [instance]},
                    {"Name": "tag:Ice1Run", "Values": [self.name]},
                    {"Name": "instance-state-name", "Values": ["running", "pending"]},
                ]
            )["Reservations"]
            if machines:
                self.client("ec2").terminate_instances(InstanceIds=[instance])
                self.note("stop_worker", instance=instance)
        while time.time() < deadline:
            stage = expiry.cleanup(self.client, self.name, self.m["account"], 0, True)
            if stage != last:
                self.note("destroy", stage=stage)
            last = stage
            if stage == "clean" and self.inventory():
                self.note(
                    "verified_clean", elapsed_seconds=int(time.time() - self.m["start"])
                )
                return
            time.sleep(12)
        raise TimeoutError("cleanup incomplete, rerun destroy and inventory")


def preflight(session, region):
    rds = session.client("rds")
    engines = {}
    for label, engine, size, major in [
        ("mysql", "mysql", "db.t4g.micro", "8.4"),
        ("aurora", "aurora-postgresql", "db.t4g.medium", "17"),
    ]:
        try:
            v = version(rds, engine, size, major)
        except RuntimeError:
            if label != "aurora":
                raise
            size = "db.serverless"
            v = version(rds, engine, size, major)
        engines[label] = {"Engine": engine, "Size": size, "Version": v}
    ami = session.client("ssm").get_parameter(
        Name="/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64"
    )["Parameter"]["Value"]
    require(
        session.client("ec2").describe_images(ImageIds=[ami], Owners=["amazon"])[
            "Images"
        ],
        "unexpected image owner",
    )
    return engines, ami


def build(directory):
    for image, folder in zip(IMAGES[:2], ["cloud", "deploy/capture"], strict=True):
        context = ["-f", "cloud/Dockerfile", "."] if folder == "cloud" else [folder]
        subprocess.run(["docker", "build", "-t", image, *context], cwd=ROOT, check=True)
    pg = "postgres@sha256:639ab7ceb90e13123085b741fb31ef493fba25463002f6da665352e7b534b652"

    def image_id(image):
        return subprocess.check_output(
            ["docker", "image", "inspect", image, "--format", "{{.Id}}"], text=True
        ).strip()

    require(
        image_id(IMAGES[2]) == image_id(pg),
        "expected digest-pinned local PostgreSQL 17 fixture",
    )
    archive = directory / "images.tar.gz"
    import gzip
    import shutil

    with (
        subprocess.Popen(["docker", "save", *IMAGES], stdout=subprocess.PIPE) as proc,
        gzip.open(archive, "wb", compresslevel=1) as out,
    ):
        shutil.copyfileobj(proc.stdout, out, 1024**2)
        require(proc.wait() == 0, "docker save failed")
    require(archive.stat().st_size < 4 * GIB, "oversized fixture")
    return archive, {image: image_id(image) for image in IMAGES}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "operation",
        nargs="?",
        default="plan",
        choices=["plan", "apply", "test", "inventory", "destroy", "verify-clean"],
    )
    parser.add_argument("--reader", choices=["duckdb", "athena"], default="duckdb")
    parser.add_argument("--profile")
    parser.add_argument("--account")
    parser.add_argument("--region", default="us-east-1")
    parser.add_argument("--budget", type=float, default=5)
    parser.add_argument("--minutes", type=int, default=120)
    parser.add_argument("--manifest", type=Path)
    parser.add_argument("--approve-disposable-ipv4", action="store_true")
    parser.add_argument("--owner", default="ice1-test")
    args = parser.parse_args()
    os.umask(0o077)
    require(
        re.fullmatch("[a-z]{2}-[a-z]+-[0-9]", args.region), "expected commercial region"
    )
    require(
        30 < args.minutes <= 240 and 0 < args.budget <= 5,
        "choose 31-240 minutes and at most USD 5",
    )
    if args.operation == "plan":
        sheet = prices.worksheet(
            args.region, prices.rates(args.region), args.minutes / 60
        )
        print(json.dumps(sheet, indent=2))
        guard_cost(
            {
                "prices": sheet,
                "budget": args.budget,
                "minutes": args.minutes,
                "start": 0,
            },
            0,
        )
        return
    require(
        args.profile and args.account and args.manifest,
        "specify profile, account and manifest",
    )
    require(
        not any(
            k.startswith(("AWS_ENDPOINT_URL", "PYICEBERG_"))
            or k
            in (
                "ICE1_SQL_URI",
                "AWS_ACCESS_KEY_ID",
                "AWS_SECRET_ACCESS_KEY",
                "AWS_SESSION_TOKEN",
            )
            for k in os.environ
        ),
        "use a clean named profile without credential or endpoint overrides",
    )
    os.environ.update(
        AWS_PROFILE=args.profile,
        AWS_DEFAULT_REGION=args.region,
        AWS_REGION=args.region,
        AWS_IGNORE_CONFIGURED_ENDPOINT_URLS="true",
    )
    session = boto3.Session(profile_name=args.profile, region_name=args.region)
    actor = check_identity(session, args.account, args.region)
    if args.operation in ("inventory", "destroy", "verify-clean"):
        m = json.loads(args.manifest.read_text())
        require(
            (m["account"], m["region"]) == (args.account, args.region),
            "manifest target mismatch",
        )
        job = Run(args.manifest, m, session)
        if args.operation == "destroy":
            job.destroy()
        else:
            require(
                job.inventory() or args.operation == "inventory", "residual resources"
            )
        return
    require(
        args.approve_disposable_ipv4 and not args.manifest.exists(),
        "explicit approval and new manifest path required",
    )
    require(re.fullmatch(r"[a-zA-Z0-9_-]{1,40}", args.owner), "invalid owner")
    sheet = prices.worksheet(args.region, prices.rates(args.region), args.minutes / 60)
    engines, ami = preflight(session, args.region)
    m = {
        "run": "ice1-" + secrets.token_hex(8),
        "account": args.account,
        "region": args.region,
        "actor": actor,
        "reader": args.reader,
        "owner": args.owner,
        "minutes": args.minutes,
        "budget": args.budget,
        "prices": sheet,
        "engines": engines,
        "ami": ami,
        "reserved_bytes": 0,
        "events": [],
        "stacks": {},
        "start": 0,
    }
    guard_cost(m, 0)
    with tempfile.TemporaryDirectory() as tmp:
        archive, m["images"] = build(Path(tmp))
        m["start"] = time.time()
        m["expiry"] = int(m["start"] + args.minutes * 60 - 1800)
        job = Run(args.manifest, m, session)
        args.manifest.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
        args.manifest.touch(mode=0o600, exist_ok=False)
        job.note(
            "start",
            run=job.name,
            expires=m["expiry"],
            upper=sheet["planning_upper_usd"],
        )

        def interrupted(*_):
            raise KeyboardInterrupt

        signal.signal(signal.SIGTERM, interrupted)
        try:
            job.arm()
            job.probe()
            job.prepare_host(archive)
            for engine in ("mysql", "aurora"):
                job.source(engine)
            job.note("test_pass")
        finally:
            job.destroy()


if __name__ == "__main__":
    main()
