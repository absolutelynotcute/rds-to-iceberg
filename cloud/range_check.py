"""Exercise the copy-on-write cutover and preserve unrelated keys."""

from check import fixture, pub
from lineage_check import lineage


def check_sizing(cat, reader):
    name = "cdc.adaptive"
    pub.initialize(cat, name, "sizing", "a", adaptive_sizing=True)
    table = cat.load_table(name)

    def publish(seq, keys, op="u"):
        events = [
            {"source": {"table": "items"}, "op": op, "after": {"id": k, "amount": seq}}
            for k in keys
        ]
        return pub.publish_group(
            {"items": table},
            "a",
            {"generation": "sizing", "sequence": seq, "events": events},
        )

    publish(1, range(2048), "r")
    publish(2, range(3000, 3100), "r")
    initial = lineage(table)
    assert publish(3, [7])["hot_splits"] == 0
    assert publish(4, [7])["hot_splits"] == 0
    cat._ice1_writer.close()
    table = cat.load_table(name)
    split = publish(5, [7])
    assert split["hot_splits"] == 1 and split["parquet_files_written"] == 2
    pinned = table.current_snapshot().snapshot_id
    cat._ice1_writer.close()
    for seq in range(6, 40):
        metrics = publish(seq, [7])
        # The hot 1,024-row half splits once more, then stops at 512.
        assert metrics["hot_splits"] == int(seq == 8)
        assert metrics["cold_merges"] == 0
        if seq == 6:
            assert cat._ice1_writer.parquet_reads == 1
    merged = publish(40, [7])
    assert merged["cold_merges"] == 1 and merged["parquet_files_written"] == 2
    initial[7] = (initial[7][0], 40)
    assert lineage(cat.load_table(name)) == initial
    for sid, amount in ((pinned, 5), (table.current_snapshot().snapshot_id, 40)):
        actual = reader.execute(
            "select id, amount from iceberg_scan(?, snapshot_from_id=?) order by id",
            [table.metadata_location, sid],
        ).fetchall()
        assert actual == [(k, amount if k == 7 else 1) for k in range(2048)] + [
            (k, 2) for k in range(3000, 3100)
        ]
    # A large delete is dense even though it produces no replacement images.
    publish(41, range(4000, 6048), "c")
    publish(42, [4000])
    publish(43, [4000])
    deleted = pub.publish_group(
        {"items": table},
        "a",
        {
            "generation": "sizing",
            "sequence": 44,
            "events": [
                {"source": {"table": "items"}, "op": "d", "before": {"id": k}}
                for k in range(4000, 5000)
            ],
        },
    )
    assert deleted["hot_splits"] == 0 and deleted["parquet_files_written"] == 1
    print(
        "PASS adaptive split after restart, cold merge, dense delete, lineage and pinned snapshots"
    )


def run():
    with fixture() as (_, cat, reader):
        cat.create_namespace("cdc")
        dest = "cdc.large"
        pub.initialize(cat, dest, "large", "a")
        for seq in range(1, 23):
            rows = [
                {"op": "r", "after": {"id": i, "amount": i * 2}}
                for i in range((seq - 1) * 1000, seq * 1000)
            ]
            pub.publish(
                cat.load_table(dest),
                "a",
                {"generation": "large", "sequence": seq, "events": rows},
            )
        batch = {
            "generation": "large",
            "sequence": 23,
            "events": [
                {"op": "u", "before": {"id": 1}, "after": {"id": 30000, "amount": 12}},
                {"op": "d", "before": {"id": 21000}},
            ],
        }
        # Restart before the sparse change. Count actual cache misses so that
        # a full scan or a warm-only success cannot pass this check.
        cat._ice1_writer.close()
        table = cat.load_table(dest)
        pub.publish(table, "a", batch)
        assert cat._ice1_writer.parquet_reads == 2
        assert not pub.publish(cat.load_table(dest), "a", batch)
        path = cat.load_table(dest).metadata_location
        result = reader.execute(
            "select * from iceberg_scan(?) order by id", [path]
        ).fetchall()
        assert result == [(i, i * 2) for i in range(22000) if i not in (1, 21000)] + [
            (30000, 12)
        ]
        expected = dict(result)

        def update(seq, keys):
            cat._ice1_writer.close()
            events = []
            for key in keys:
                expected[key] += 1
                events.append(
                    {"op": "u", "after": {"id": key, "amount": expected[key]}}
                )
            pub.publish(
                cat.load_table(dest),
                "a",
                {
                    "generation": "large",
                    "sequence": seq,
                    "events": events,
                },
            )
            return cat._ice1_writer.parquet_reads

        # Neither a key move nor a sparse rewrite may span the untouched middle.
        assert update(24, [10500]) == 1
        assert update(25, [2, 21999, 2]) == 2
        assert update(26, [10500]) == 1
        # A single group spans 21,998 stored rows, beyond the old aggregate cap.
        assert update(27, range(500, 22000, 1000)) == 22
        path = cat.load_table(dest).metadata_location
        assert reader.execute(
            "select * from iceberg_scan(?) order by id", [path]
        ).fetchall() == sorted(expected.items())
        print("PASS sparse ranges, bounded multi-file rewrite and DuckDB readback")
        check_sizing(cat, reader)


if __name__ == "__main__":
    run()
