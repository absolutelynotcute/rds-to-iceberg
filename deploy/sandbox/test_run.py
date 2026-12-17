"""Offline sandbox contract tests. No profile or network access required."""

import json
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

import boto3
import exercise
import expiry
import run
import watch
from botocore.exceptions import ClientError
from moto import mock_aws

NAME = "ice1-0123456789abcdef"
ACCOUNT = "0" * 12
REGION = "us-east-1"


def manifest():
    return {
        "start": time.time(),
        "expiry": int(time.time()) + 5400,
        "run": NAME,
        "events": [],
        "account": ACCOUNT,
        "owner": "fixture",
        "stacks": {},
        "region": REGION,
        "minutes": 120,
        "budget": 5,
        "reserved_bytes": 0,
        "prices": {
            "planning_upper_usd": 2.5,
            "upper_hourly": 0.2,
            "variable_charge_allowances_usd": {"services": 2.1},
        },
    }


def missing():
    return ClientError(
        {"Error": {"Code": "ValidationError", "Message": "Stack does not exist"}},
        "DescribeStacks",
    )


class FakeCF:
    def __init__(self):
        self.stacks = {}
        self.deleted = []

    def create_stack(self, StackName, Tags, **kwargs):
        self.stacks[StackName] = {
            "StackId": StackName,
            "StackStatus": "CREATE_COMPLETE",
            "Tags": Tags,
        }
        raise TimeoutError("AWS committed then dropped the reply")

    def describe_stacks(self, StackName):
        if StackName not in self.stacks:
            raise missing()
        return {"Stacks": [self.stacks[StackName]]}

    def list_stack_resources(self, **kwargs):
        return {"StackResourceSummaries": []}

    def delete_stack(self, StackName):
        self.deleted.append(StackName)
        del self.stacks[StackName]


class Checks(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "state.json"
        self.session = MagicMock()
        self.cf = FakeCF()
        self.s3 = MagicMock()
        self.s3.get_bucket_tagging.side_effect = ClientError(
            {"Error": {"Code": "NoSuchBucket", "Message": "gone"}}, "GetBucketTagging"
        )
        self.ec2 = MagicMock()
        self.ec2.describe_instances.return_value = {"Reservations": []}
        self.session.client.side_effect = lambda service, **kwargs: {
            "cloudformation": self.cf,
            "s3": self.s3,
            "ec2": self.ec2,
        }[service]
        self.job = run.Run(self.path, manifest(), self.session)

    def test_target(self):
        mock = MagicMock(region_name=REGION)
        mock.client.return_value.get_caller_identity.return_value = {
            "Account": "9" * 12
        }
        with self.assertRaises(RuntimeError):
            run.check_identity(mock, ACCOUNT, REGION)
        with self.assertRaises(RuntimeError):
            run.check_identity(mock, ACCOUNT, "us-west-2")

    def test_deadline(self):
        m = manifest()
        run.guard_cost(m, m["start"] + 5399)
        with self.assertRaises(RuntimeError):
            run.guard_cost(m, m["start"] + 5400)

    def test_cost_refusal(self):
        for limit in (0, 2.6, 6, float("nan")):
            self.job.m["budget"] = limit
            with self.assertRaises(RuntimeError):
                self.job.create("guard", "{}")
        self.assertFalse(self.cf.stacks)

    def test_partial_and_repeated_cleanup(self):
        for part in ("guard", "storage", "host", "mysql"):
            self.job.create(part, "{}")
        self.assertEqual(
            json.loads(self.path.read_text())["stacks"]["host"]["arn"], NAME + "-host"
        )
        self.assertEqual(self.path.stat().st_mode & 0o777, 0o600)
        for _ in range(6):
            expiry.cleanup(self.job.client, NAME, ACCOUNT, 0)
        self.assertEqual(
            self.cf.deleted,
            [NAME + "-" + s for s in ("mysql", "host", "storage", "guard")],
        )

    def test_guard_canary(self):
        self.job.create("guard", "{}")
        self.job.create("canary", "{}")
        self.assertEqual(
            expiry.cleanup(self.job.client, NAME, ACCOUNT, time.time() + 60), "canary"
        )
        self.assertEqual(
            expiry.cleanup(self.job.client, NAME, ACCOUNT, time.time() + 60), "armed"
        )
        self.assertIn(NAME + "-guard", self.cf.stacks)

    def test_watchdog_stops_only_owned_worker(self):
        self.job.create("host", "{}")
        self.ec2.describe_instances.return_value = {
            "Reservations": [
                {
                    "Instances": [
                        {
                            "InstanceId": "i-ours",
                            "Tags": [
                                {
                                    "Key": "aws:cloudformation:stack-name",
                                    "Value": NAME + "-host",
                                }
                            ],
                        },
                        {"InstanceId": "i-other", "Tags": []},
                    ]
                }
            ]
        }
        self.assertEqual(expiry.cleanup(self.job.client, NAME, ACCOUNT, 0), "host")
        self.ec2.terminate_instances.assert_called_once_with(InstanceIds=["i-ours"])

    def test_empty_mysql_suffix(self):
        begin = {"status": "BEGIN", "id": "a"}
        end = {"status": "END", "id": "a", "event_count": 0}
        self.assertTrue(exercise.empty_suffix([begin, end]))
        for bad in (
            dict(end, id="b"),
            dict(end, event_count=1),
            dict(end, event_count=False),
        ):
            self.assertFalse(exercise.empty_suffix([begin, bad]))
        self.assertFalse(exercise.empty_suffix([begin]))

    def test_interrupted_read_precedes_recovery(self):
        self.job.tick = MagicMock()
        self.job.host = {"Secret": "test"}
        self.job.compare = MagicMock()
        before = {"orders": "old", "ledger": "old"}
        after = {"orders": "new", "ledger": "new"}
        self.job.command = MagicMock(
            side_effect=[
                [before, {"sequences": ["3", "3"]}],
                [after],
                [{"sequences": ["4", "4"]}],
            ]
        )
        self.job.exercise("mysql", {"Host": "test"}, ("setup", "mixed"))
        self.assertEqual(
            [call.args[2] for call in self.job.compare.call_args_list],
            [before, {"orders": "new", "ledger": "old"}, after],
        )
        self.job.command.assert_called_with("bash /run/ice/remote.sh recover")

    def test_post_ddl_digest(self):
        before, after = {"orders": [1, "old"]}, {"orders": [1, "new"]}
        self.assertEqual(run.final_source_rows([before, after, {"cursor": 6}]), after)

    def test_duckdb_skips_workgroup(self):
        self.assertNotIn("AWS::Athena", run.storage_template("fixture", False))
        self.assertIn("AWS::Glue", run.storage_template("fixture", False))
        self.assertIn("AWS::Athena", run.storage_template("fixture", True))

    def test_compare_rejects_missing_keys(self):
        self.job.query = lambda sql: [["1", "123"]]
        with self.assertRaises(RuntimeError):
            self.job.compare(
                "fixture",
                "during",
                {"orders": [1, exercise.digest([(2, 123)])], "ledger": []},
            )

    def test_athena_counts_pages(self):
        client = MagicMock()
        self.job.clients["athena"] = client
        client.start_query_execution.return_value = {"QueryExecutionId": "probe"}
        client.get_query_execution.return_value = {
            "QueryExecution": {
                "Status": {"State": "SUCCEEDED"},
                "Statistics": {"DataScannedInBytes": 1024},
            }
        }

        def page(*values):
            return {
                "ResultSet": {
                    "Rows": [{"Data": [{"VarCharValue": v}, {}]} for v in values]
                }
            }

        client.get_paginator.return_value.paginate.return_value = [
            page("header", "1"),
            page("2"),
        ]
        self.assertEqual(self.job.query("SELECT 1"), [["1", None], ["2", None]])
        self.assertEqual(self.job.m["reserved_bytes"], 1024)

    def test_foreign_stack(self):
        self.job.create("host", "{}")
        self.cf.stacks[NAME + "-host"]["Tags"] = []
        with self.assertRaises(ValueError):
            expiry.drop(self.cf, NAME, "host")
        self.assertFalse(self.cf.deleted)

    @mock_aws
    def test_versions_and_upload(self):
        s3 = boto3.client("s3", region_name=REGION)
        bucket = NAME + "-" + ACCOUNT
        s3.create_bucket(Bucket=bucket)
        s3.put_bucket_versioning(
            Bucket=bucket, VersioningConfiguration={"Status": "Enabled"}
        )
        s3.put_object(Bucket=bucket, Key="key", Body=b"test")
        s3.delete_object(Bucket=bucket, Key="key")
        s3.create_multipart_upload(Bucket=bucket, Key="open")
        for tag in ("foreign", NAME):
            s3.put_bucket_tagging(
                Bucket=bucket, Tagging={"TagSet": [{"Key": "Ice1Run", "Value": tag}]}
            )
            if tag == "foreign":
                with self.assertRaises(ValueError):
                    expiry.empty(s3, bucket, NAME, ACCOUNT)
            else:
                expiry.empty(s3, bucket, NAME, ACCOUNT)
        self.assertEqual(s3.list_buckets()["Buckets"], [])

    def test_query_limit(self):
        self.job.m["reserved_bytes"] = run.GIB - run.MAX_QUERY + 1
        with self.assertRaises(RuntimeError):
            self.job.query("SELECT 1")

    def test_query_failure_stops(self):
        athena = MagicMock()
        self.job.clients["athena"] = athena
        athena.start_query_execution.return_value = {"QueryExecutionId": "one"}
        athena.get_query_execution.side_effect = TimeoutError
        with self.assertRaises(TimeoutError):
            self.job.query("SELECT 1")
        athena.stop_query_execution.assert_called_once_with(QueryExecutionId="one")

    def test_watchdog(self):
        template = watch.template(NAME, ACCOUNT, REGION, 10)
        code = template["Resources"]["Timer"]["Properties"]["Code"]["ZipFile"]
        compile(code, "index.py", "exec")
        self.assertIn(NAME + "-expiry", json.dumps(template))

    def test_config(self):
        template = (run.HERE.parent / "aws/capture.properties.example").read_text()
        for pg in [True, False]:
            body = exercise.props(
                template, pg, "db.test", "test", "p", "j", "ice1_fixture", "test-server"
            )
            self.assertIn("ice1.server=test-server", body)
            self.assertEqual(body.count("connector.class="), 1)
            self.assertIn("127.0.0.1:55432/ice", body)
            self.assertIn("[.](orders|ledger)", body)
            self.assertNotIn("GENERATION", body)
            self.assertIn("verify-full" if pg else "verify_identity", body)

    def test_lost_create(self):
        self.job.create("host", "{}")
        self.assertEqual(
            [e["event"] for e in self.job.m["events"]].count("create_response_lost"), 1
        )
        with self.assertRaises(RuntimeError):
            self.job.create("host", "{}")

    def test_intent_persisted_before_network(self):
        with (
            patch.object(self.cf, "create_stack", side_effect=KeyboardInterrupt),
            self.assertRaises(KeyboardInterrupt),
        ):
            self.job.create("mysql", "{}")
        self.assertIn("mysql", json.loads(self.path.read_text())["stacks"])


if __name__ == "__main__":
    unittest.main()
