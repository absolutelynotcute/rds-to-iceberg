"""Exercise native S3 failure handling and the Glue wire protocol on loopback."""

import os
from unittest.mock import patch

from moto.glue.exceptions import GlueClientError
from moto.glue.responses import GlueResponse
from moto.s3.responses import S3Response
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import CommitFailedException

from check import fixture, pub


def sparse_groups(cat, reader):
    for name in ("idle", "active"):
        pub.initialize(cat, "cdc." + name, "sparse", "owner")

    def load():
        return {name: cat.load_table("cdc." + name) for name in ("idle", "active")}

    def group(seq, target="active"):
        return {
            "generation": "sparse",
            "sequence": seq,
            "cursor": seq * 10,
            "events": [
                {
                    "source": {"table": target},
                    "op": "u" if seq == 2 else "c",
                    "after": {"id": 1, "amount": seq},
                }
            ],
        }

    tables = load()
    pub.publish_group(tables, "owner", group(1))
    sid = tables["idle"].current_snapshot().snapshot_id
    assert pub.consistent_scans(load(), "sparse")[1]["idle"].to_arrow().num_rows == 0
    put = S3Response.put_object
    writes = []

    def observe(request):
        writes.append(request.parse_key_name())
        return put(request)

    original = pub.v3.accept

    def interrupt(*args, **kwargs):
        original(*args, **kwargs)
        raise InterruptedError

    with patch.object(S3Response, "put_object", observe):
        # Valid first participant, duplicate key in the second. Neither can write.
        bad = group(2)
        bad["events"][0]["op"] = "c"
        bad["events"].insert(0, group(3, "idle")["events"][0])
        try:
            pub.publish_group(tables, "owner", bad)
        except ValueError:
            assert not writes
            assert all(t.properties["ice1.sequence"] == "1" for t in load().values())
        else:
            raise AssertionError("invalid second participant advanced first table")
        with patch.object(pub.v3, "accept", interrupt):
            try:
                pub.publish_group(tables, "owner", group(2))
            except InterruptedError:
                pass
            else:
                raise AssertionError("missed interruption")
        assert len(writes) == 1 and writes[0].endswith(".metadata.json"), writes
        tables = load()
        assert tables["idle"].current_snapshot().snapshot_id == sid
        assert tables["idle"].properties["ice1.cursor"] == "20"
        frontier, scans = pub.consistent_scans(tables, "sparse")
        assert frontier == 1 and scans["active"].to_arrow()["amount"].to_pylist() == [1]
        pub.publish_group(tables, "owner", group(2))
    assert len(writes) == 5, writes
    tables = load()
    assert pub.consistent_scans(tables, "sparse")[0] == 2
    pub.publish_group(tables, "owner", group(3, "idle"))
    tables = load()
    frontier, scans = pub.consistent_scans(tables, "sparse")
    assert frontier == 3
    for name, amount in (("idle", 3), ("active", 2)):
        assert reader.execute(
            "SELECT amount FROM iceberg_scan(?,snapshot_from_id=?)",
            [tables[name].metadata_location, scans[name].snapshot_id],
        ).fetchall() == [(amount,)]
    # Advance only the second metadata pointer after loading both targets.
    # A stale CAS must preserve the first receipt and allow a pinned read.
    fresh = load()
    pub.v3.commit(fresh["active"], {"fixture.revision": "new"})
    next_group = group(4)
    next_group["events"][0]["op"] = "u"
    try:
        pub.publish_group(tables, "owner", next_group)
    except CommitFailedException:
        pass
    else:
        raise AssertionError("stale second participant committed")
    tables = load()
    receipt = tables["idle"].metadata_location
    assert [t.properties["ice1.sequence"] for t in tables.values()] == ["4", "3"]
    frontier, scans = pub.consistent_scans(tables, "sparse")
    assert frontier == 3 and scans["active"].to_arrow()["amount"].to_pylist() == [2]
    pub.publish_group(tables, "owner", next_group)
    tables = load()
    assert tables["idle"].metadata_location == receipt
    assert tables["active"].properties["fixture.revision"] == "new"
    frontier, scans = pub.consistent_scans(tables, "sparse")
    assert frontier == 4 and scans["active"].to_arrow()["amount"].to_pylist() == [4]
    print(
        "PASS invalid second participant wrote nothing, stale second CAS recovered without recommitting the first"
    )
    print(
        "PASS idle participant uses one PUT, five total across crash and replay, both pinned reads verified"
    )


def run():
    with fixture() as (_, sql, reader):
        sql.create_namespace("cdc")
        sparse_groups(sql, reader)
        name = "cdc.objects"
        pub.initialize(sql, name, "test", "owner")
        table = sql.load_table(name)
        batch = {
            "generation": "test",
            "sequence": 1,
            "events": [{"op": "c", "after": {"id": 1, "amount": 42}}],
        }
        put = S3Response.put_object
        denied = []

        def interrupt(request):
            if request.parse_key_name().endswith(".parquet"):
                denied.append(request.parse_key_name())
                return 403, {}, b"<Error><Code>AccessDenied</Code></Error>"
            return put(request)

        with patch.object(S3Response, "put_object", interrupt):
            try:
                pub.publish(table, "owner", batch)
            except (ValueError, RuntimeError):
                assert denied
            else:
                raise AssertionError("published with missing data")
        assert sql.load_table(name).metadata_location == table.metadata_location
        assert pub.publish(table, "owner", batch)

        # Check the wire independently of the writer's own counters.
        reads = []
        writes = []
        get_object = S3Response.get_object

        def observe_get(request):
            reads.append(request.parse_key_name())
            return get_object(request)

        def observe_put(request):
            writes.append(request.headers.get("If-None-Match"))
            return put(request)

        with (
            patch.object(S3Response, "get_object", observe_get),
            patch.object(S3Response, "put_object", observe_put),
        ):
            assert pub.publish(
                table,
                "owner",
                dict(
                    batch,
                    sequence=2,
                    events=[{"op": "u", "after": {"id": 1, "amount": 43}}],
                ),
            )
        assert reads == [] and writes == ["*"] * 4, (reads, writes)

        endpoint = os.environ["ICE1_S3_ENDPOINT"]
        cat = load_catalog(
            "ice1",
            type="glue",
            warehouse=os.environ["ICE1_WAREHOUSE"],
            **{
                "glue.endpoint": endpoint,
                "s3.endpoint": endpoint,
                "s3.region": "us-east-1",
            },
        )
        # Moto lacks Glue version enforcement. Inspect the actual SDK request.
        get = GlueResponse.get_table
        update = GlueResponse.update_table
        versions = []

        def versioned(request):
            response = get(request)
            response.result["Table"]["VersionId"] = "17"
            return response

        def record(request):
            versions.append(
                (request._get_param("VersionId"), request._get_param("SkipArchive"))
            )
            return update(request)

        with (
            patch.dict(os.environ),
            patch.object(GlueResponse, "get_table", versioned),
            patch.object(GlueResponse, "update_table", record),
        ):
            del os.environ["ICE1_SQL_URI"]
            cat.create_namespace("gluetest")
            name = "gluetest.native"
            pub.initialize(cat, name, "test", "owner")
            pub.initialize(
                cat,
                "gluetest.typed",
                "test",
                "owner",
                {
                    "id": "uint64",
                    "t": "utc",
                    "b": "bytes",
                    "v": "text",
                    "d": "date",
                    "flag": "boolean",
                    "money": "decimal(10,2)",
                },
            )
            columns = cat._get_glue_table(database_name="gluetest", table_name="typed")[
                "StorageDescriptor"
            ]["Columns"]
            assert [c["Type"].replace(" ", "") for c in columns] == [
                "decimal(20,0)",
                "timestamp",
                "binary",
                "string",
                "date",
                "boolean",
                "decimal(10,2)",
            ]
            table = cat.load_table(name)
            stale = cat.load_table(name)
            assert pub.publish(table, "owner", batch)
            try:
                pub.publish(stale, "owner", batch)
            except CommitFailedException:
                pass
            else:
                raise AssertionError("stale Glue update")
            assert versions == [("17", True)], versions

            def raced(request):
                raise GlueClientError(
                    "ConcurrentModificationException", "version changed"
                )

            with patch.object(GlueResponse, "update_table", raced):
                try:
                    pub.takeover(table, "test", "owner", "next")
                except CommitFailedException:
                    pass
                else:
                    raise AssertionError("concurrent update succeeded")
            current = cat.load_table(name)
            assert current.metadata_location == table.metadata_location
            assert reader.execute(
                "select * from iceberg_scan(?)", [current.metadata_location]
            ).fetchall() == [(1, 42)]

            # Lose the worker after the catalog swap but before the SDK receipt.
            def lose_reply(request):
                result = update(request)
                cat._ice1_writer.child.kill()
                return result

            second = dict(
                batch,
                sequence=2,
                events=[{"op": "u", "after": {"id": 1, "amount": 99}}],
            )
            with patch.object(GlueResponse, "update_table", lose_reply):
                try:
                    pub.publish(current, "owner", second)
                except RuntimeError:
                    pass
                else:
                    raise AssertionError("worker returned after being killed")
            recovered = cat.load_table(name)
            assert not pub.publish(recovered, "owner", second)
            assert recovered.metadata.last_sequence_number == 2
            assert reader.execute(
                "select * from iceberg_scan(?)", [recovered.metadata_location]
            ).fetchall() == [(1, 99)]
        print(
            "PASS S3 upload failure, retry, Glue version, conflict, lost receipt and DuckDB readback"
        )


if __name__ == "__main__":
    run()
