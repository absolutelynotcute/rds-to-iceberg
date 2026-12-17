"""Exercise the copy-on-write cutover and preserve unrelated keys."""

from check import fixture, pub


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
        print(
            "PASS 22000 rows, 2 of 22 data files fetched after restart, DuckDB readback"
        )


if __name__ == "__main__":
    run()
