"""Read actual v3 lineage from Avro and Parquet, independent of the writer."""

import fastavro
import pyarrow.parquet as pq

from check import fixture, pub


def lineage(table):
    def read(path):
        with table.io.new_input(path).open() as src:
            return list(fastavro.reader(src))

    rows = {}
    assert table.metadata.format_version == 3
    for manifest in read(table.current_snapshot().manifest_list):
        added_offset = 0
        for entry in read(manifest["manifest_path"]):
            if entry["status"] == 2:
                continue
            data = entry["data_file"]
            if data.get("first_row_id") is not None:
                base_rid = data["first_row_id"]
            else:
                base_rid = manifest["first_row_id"] + added_offset
                added_offset += data["record_count"]
            with table.io.new_input(data["file_path"]).open() as src:
                pf = pq.ParquetFile(src)
                for name, field_id in [
                    ("_row_id", 2147483540),
                    ("_last_updated_sequence_number", 2147483539),
                ]:
                    assert (
                        pf.schema_arrow.field(name).metadata[b"PARQUET:field_id"]
                        == str(field_id).encode()
                    )
                for i, row in enumerate(pf.read().to_pylist()):
                    rid = row["_row_id"]
                    seq = row["_last_updated_sequence_number"]
                    rows[row["id"]] = (
                        base_rid + i if rid is None else rid,
                        (
                            entry["sequence_number"]
                            if entry["sequence_number"] is not None
                            else manifest["sequence_number"]
                        )
                        if seq is None
                        else seq,
                    )
    return rows


def run():
    with fixture() as (_, cat, reader):
        cat.create_namespace("cdc")
        pub.initialize(cat, "cdc.orders", "test", "a")
        table = cat.load_table("cdc.orders")

        def publish(seq, events):
            pub.publish(
                table, "a", {"generation": "test", "sequence": seq, "events": events}
            )

        def event(op, i, value):
            return {"op": op, "after": {"id": i, "amount": value}}

        publish(1, [event("r", 1, 10), event("r", 2, 20), event("r", 3, 30)])
        assert lineage(table) == {1: (0, 1), 2: (1, 1), 3: (2, 1)}
        prior_ids = {f.name: f.field_id for f in table.schema().fields}
        prior_last = table.metadata.last_column_id
        pub.add_column(table, "test", "a", "extra", "int")
        new_ids = {f.name: f.field_id for f in table.schema().fields}
        assert all(new_ids[k] == v for k, v in prior_ids.items())
        assert new_ids["extra"] == prior_last + 1
        change = event("u", 1, 11)
        change["after"]["extra"] = 5
        new = event("c", 3, 33)
        new["after"]["extra"] = None
        publish(2, [change, {"op": "d", "before": {"id": 3}}, new])
        result = lineage(table)
        assert (
            result[1] == (0, 2)
            and result[2] == (1, 1)
            and result[3][0] >= 3
            and result[3][1] == 2
        ), result
        assert reader.execute(
            "SELECT * FROM iceberg_scan(?) ORDER BY id", [table.metadata_location]
        ).fetchall() == [(1, 11, 5), (2, 20, None), (3, 33, None)]
        # Add fragmented files across multiple commits, then compact into a
        # single multi-file manifest and verify sparse update + lineage.
        for seq_num, key in [(3, 10), (4, 20), (5, 30), (6, 40)]:
            ev = event("c", key, key * 10)
            ev["after"]["extra"] = key
            publish(seq_num, [ev])
        before_compact = lineage(table)
        expected_rows = reader.execute(
            "SELECT * FROM iceberg_scan(?) ORDER BY id", [table.metadata_location]
        ).fetchall()
        assert pub.compact(table, "test", "a", target_rows=2)
        with table.io.new_input(table.current_snapshot().manifest_list).open() as src:
            manifests = list(fastavro.reader(src))
        assert len(manifests) == 1 and manifests[0]["added_files_count"] == 4, manifests
        assert lineage(table) == before_compact
        assert (
            reader.execute(
                "SELECT * FROM iceberg_scan(?) ORDER BY id", [table.metadata_location]
            ).fetchall()
            == expected_rows
        )
        # Cold restart and sparse update on a single file inside the multi-file manifest.
        pub.v3.native(cat).close()
        upd = event("u", 20, 201)
        upd["after"]["extra"] = 200
        publish(7, [upd])
        assert pub.v3.native(cat).parquet_reads == 1, pub.v3.native(cat).parquet_reads
        after_sparse = lineage(table)
        assert after_sparse[20][0] == before_compact[20][0]
        assert after_sparse[20][1] > before_compact[20][1]
        for k in (1, 2, 3, 10, 30, 40):
            assert after_sparse[k] == before_compact[k], (k, after_sparse[k], before_compact[k])
        assert reader.execute(
            "SELECT id, amount, extra FROM iceberg_scan(?) WHERE id = 20",
            [table.metadata_location],
        ).fetchall() == [(20, 201, 200)]
        print(
            "PASS Rust v3 inherited IDs, update, untouched row, key reuse, additive DDL, compaction and multi-file manifests"
        )


if __name__ == "__main__":
    run()
