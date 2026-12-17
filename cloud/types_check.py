"""Check the explicit scalar contract against DuckDB."""

from decimal import Decimal

from check import fixture, pub


def run():
    with fixture() as (_, cat, reader):
        cat.create_namespace("cdc")
        name = "cdc.scalar_types"
        fields = {
            "tenant": "text",
            "id": "uint64",
            "amount": "decimal(38,4)",
            "instant": "utc",
            "payload": "json",
            "blob_value": "bytes",
            "active": "boolean",
            "note": "text",
            "day_value": "date",
        }
        pub.initialize(cat, name, "types", "a", fields, ["tenant", "id"])
        row = {
            "tenant": "north",
            "id": str(2**64 - 1),
            "amount": "1234567890123456789012345678901234.1234",
            "instant": "2026-12-16T12:30:22.123456+11:00",
            "payload": '{"a":1}',
            "blob_value": "AAE=",
            "active": True,
            "note": None,
            "day_value": 1,
        }

        def publish(seq, events):
            pub.publish(
                cat.load_table(name),
                "a",
                {"generation": "types", "sequence": seq, "events": events},
            )

        publish(1, [{"op": "r", "after": row}])
        location = cat.load_table(name).metadata_location
        actual = reader.execute(
            """SELECT tenant,id,amount,epoch_us(instant),payload,blob_value,active,note,CAST(day_value AS VARCHAR) FROM iceberg_scan(?)""",
            [location],
        ).fetchall()
        micros = reader.execute(
            "SELECT epoch_us(TIMESTAMPTZ '2026-12-16 01:30:22.123456+00')"
        ).fetchone()[0]
        assert actual == [
            (
                "north",
                2**64 - 1,
                Decimal(row["amount"]),
                micros,
                '{"a":1}',
                bytes([0, 1]),
                True,
                None,
                "1970-01-02",
            )
        ], actual
        changed = dict(row, tenant="south")
        publish(
            2, [{"op": "u", "before": row, "after": changed}, {"op": "c", "after": row}]
        )
        publish(3, [{"op": "d", "before": row}])
        location = cat.load_table(name).metadata_location
        assert reader.execute(
            "select tenant from iceberg_scan(?)", [location]
        ).fetchall() == [("south",)]
        for invalid in (
            dict(changed, unexpected=0),
            dict(changed, note="__debezium_unavailable_value"),
            {"id": "0"},
            dict(changed, id=str(2**64)),
            dict(changed, id="-0"),
            dict(changed, amount="123.45678"),
            dict(changed, instant="2026-01-01T00:00:00"),
            dict(changed, payload="NaN"),
            dict(changed, blob_value="AA!="),
            dict(changed, active=1),
            dict(changed, day_value=2**31),
        ):
            try:
                publish(4, [{"op": "u", "before": changed, "after": invalid}])
            except ValueError:
                assert cat.load_table(name).metadata_location == location
            else:
                raise AssertionError("accepted incomplete or changed schema")
        print(
            "PASS typed Iceberg readback, composite key move, reuse, delete and rejection"
        )


if __name__ == "__main__":
    run()
