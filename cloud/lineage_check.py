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
        for entry in read(manifest["manifest_path"]):
            if entry["status"] == 2:
                continue
            data = entry["data_file"]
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
                        manifest["first_row_id"] + i if rid is None else rid,
                        manifest["sequence_number"] if seq is None else seq,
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
        pub.add_column(table, "test", "a", "extra", "int")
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
        print(
            "PASS Rust v3 inherited IDs, update, untouched row, key reuse and additive DDL"
        )


if __name__ == "__main__":
    run()
