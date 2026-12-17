"""Physical reclamation in a versioned, disposable Moto bucket."""

import json
import os
import subprocess
import sys
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

from moto.s3.models import utcnow

from check import fixture, pub


def run():
    with fixture() as (s3, cat, reader):
        bucket = "ice1-test"
        s3.put_bucket_versioning(
            Bucket=bucket, VersioningConfiguration={"Status": "Enabled"}
        )
        cat.create_namespace("cdc")
        name = "cdc.cleanup"

        def plan(table, token=None):
            return pub.v3.reclaim(table, "test", "owner", token)

        def write(key):
            s3.put_object(Bucket=bucket, Key=key, Body=b"test")

        def versions():
            reply = s3.list_object_versions(Bucket=bucket)
            assert not reply.get("DeleteMarkers")
            return {v["Key"] for v in reply["Versions"]}

        def change(n):
            return {
                "generation": "test",
                "sequence": n,
                "events": [
                    {"op": "c" if n == 1 else "u", "after": {"id": 1, "amount": n}}
                ],
            }

        with patch("moto.s3.models.utcnow", return_value=utcnow() - timedelta(days=31)):
            pub.initialize(cat, name, "test", "owner")
            table = cat.load_table(name)
            prefix = table.location().split("/", 3)[3]
            for seq in range(1, 5):
                if seq == 3:
                    pub.v3.commit(table, {"write.metadata.compression-codec": "gzip"})
                    table = cat.load_table(name)
                    assert table.metadata_location.endswith(".gz.metadata.json")
                pub.publish(table, "owner", change(seq))
            old = table.metadata_location
            assert pub.expire_metadata(table, "test", "owner", 2, 2**62) == 2
            orphan = f"{prefix}/data/{uuid4()}.parquet"
            write(orphan)
            write(f"{prefix}/data/unrelated.parquet")
            write(f"tables/other/data/{uuid4()}.parquet")
        write(f"{prefix}/data/{uuid4()}.parquet")

        def cli(*args):
            env = dict(
                os.environ,
                ICE1_OWNER="owner",
                ICE1_GENERATION="test",
                ICE1_SERVER_ID="test",
                ICE1_CONNECTOR="mysql",
                ICE1_JOURNAL_URI=os.environ["ICE1_SQL_URI"],
                ICE1_ROUTES=json.dumps({"orders": name}),
            )
            return json.loads(
                subprocess.check_output(
                    [
                        sys.executable,
                        str(Path(__file__).with_name("service.py")),
                        "reclaim",
                        "--source",
                        "orders",
                        *args,
                    ],
                    env=env,
                    timeout=30,
                )
            )

        before = versions()
        preview = cli()
        assert preview == plan(table)
        assert [r[0] for r in preview["candidates"]] == [orphan], preview
        assert preview["deleted"] == 0 and versions() == before
        pub.publish(table, "owner", change(5))
        try:
            plan(table, preview["plan"])
        except ValueError:
            pass
        else:
            raise AssertionError("accepted stale plan")
        before = versions()
        result = cli("--apply-plan", plan(table)["plan"])
        assert result["deleted"] == 1 and versions() == before - {orphan}
        assert plan(table)["candidates"] == []
        for path, n in ((old, 4), (cat.load_table(name).metadata_location, 5)):
            assert reader.execute(
                "SELECT * FROM iceberg_scan(?)", [path]
            ).fetchall() == [(1, n)]
        # Move old snapshots out of the advertised history. A current
        # manifest can still mention a deleted row file, which stays protected.
        pub.v3.commit(table, {"write.metadata.previous-versions-max": "1"})
        keep = table.metadata.metadata_log[-1].metadata_file
        preview = plan(table)
        keys = {r[0] for r in preview["candidates"]}
        assert any(k.endswith(".parquet") for k in keys), keys
        assert any(k.endswith(".avro") for k in keys), keys
        assert any(k.endswith(".gz.metadata.json") for k in keys), keys
        assert any(
            k.endswith(".metadata.json") and not k.endswith(".gz.metadata.json")
            for k in keys
        ), keys
        before = versions()
        report = plan(table, preview["plan"])
        assert report["deleted"] == len(keys) and versions() == before - keys
        for path in (keep, cat.load_table(name).metadata_location):
            for snapshot in table.metadata.snapshots:
                assert reader.execute(
                    "SELECT * FROM iceberg_scan(?,snapshot_from_id=?)",
                    [path, snapshot.snapshot_id],
                ).fetchall() == [(1, snapshot.sequence_number)]
        with patch("moto.s3.models.utcnow", return_value=utcnow() - timedelta(days=31)):
            ambiguous = f"{prefix}/data/{uuid4()}.parquet"
            write(f"{prefix}/data/{uuid4()}.parquet")
            write(ambiguous)
            write(ambiguous)
        before = versions()
        try:
            plan(table, plan(table)["plan"])
        except ValueError:
            assert versions() == before
            assert (
                len(
                    s3.list_object_versions(Bucket=bucket, Prefix=ambiguous)["Versions"]
                )
                == 2
            )
        else:
            raise AssertionError("ambiguous versions accepted")
        print(
            "PASS reclaimed",
            len(keys),
            "expired objects,",
            report["bytes"],
            "bytes. All retained snapshots readable and ambiguous versions rejected",
        )
        print(
            "PASS dry run, stale plan, exact version deletion, retained history and live readback"
        )


if __name__ == "__main__":
    run()
