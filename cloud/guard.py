"""Conservative source lineage and retained history checks."""

from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url


def require(condition, problem):
    if not condition:
        raise RuntimeError(problem)


class Guard:
    def __init__(self, uri, connector, server_id, slot="debezium", local=False):
        url = make_url(uri)
        self.pg = connector == "postgresql"
        require(
            url.get_backend_name() == connector and server_id, "invalid source identity"
        )
        if local:
            require(url.host == "127.0.0.1", "fixture must use loopback")
        elif self.pg:
            require(
                url.query.get("sslmode") == "verify-full",
                "require verified database TLS",
            )
        else:
            require(
                url.query.get("ssl_ca")
                and url.query.get("ssl_check_hostname") == "true",
                "require verified database TLS",
            )
        self.engine = create_engine(
            uri,
            connect_args={"connect_timeout": 8},
            pool_pre_ping=True,
            hide_parameters=True,
        )
        self.server_id = server_id
        self.slot = slot

    def check(self, journal):
        with journal.engine.connect() as db:
            last = db.execute(
                text("""SELECT body->'source' FROM ice1_fragments
                WHERE generation=:g AND body ? 'source' ORDER BY seq DESC LIMIT 1"""),
                {"g": journal.generation},
            ).scalar()
        with self.engine.connect() as db:
            if self.pg:
                identity, writer, level = db.execute(
                    text(
                        "SELECT system_identifier,NOT pg_is_in_recovery(),current_setting('wal_level') FROM pg_control_system()"
                    )
                ).one()
                require(
                    str(identity) == self.server_id and writer and level == "logical",
                    "unexpected PostgreSQL writer or WAL settings",
                )
                if last:
                    slot = db.execute(
                        text("""SELECT wal_status,pg_wal_lsn_diff(pg_current_wal_lsn(),restart_lsn),
                    pg_wal_lsn_diff(pg_current_wal_lsn(),'0/0') FROM pg_replication_slots
                    WHERE database=current_database() AND slot_name=:s AND plugin='pgoutput'"""),
                        {"s": self.slot},
                    ).first()
                    require(
                        slot
                        and slot[0] in ("reserved", "extended")
                        and slot[1] is not None
                        and (last.get("lsn") is None or slot[2] >= last["lsn"]),
                        "slot unavailable or writer behind received position",
                    )
                    return {"retained_wal_bytes": int(slot[1])}
            else:
                identity, enabled, fmt, image, readonly = db.execute(
                    text(
                        "SELECT @@server_uuid,@@log_bin,@@binlog_format,@@binlog_row_image,@@read_only"
                    )
                ).one()
                require(
                    identity == self.server_id
                    and enabled
                    and fmt == "ROW"
                    and image == "FULL"
                    and not readonly,
                    "unexpected MySQL identity, role or row settings",
                )
                if last:
                    files = {
                        row[0]: row[1] for row in db.execute(text("SHOW BINARY LOGS"))
                    }
                    require(
                        4 <= last["pos"] <= files.get(last["file"], 0),
                        "binlog no longer available",
                    )
                    return {"binlogs_before_position": list(files).index(last["file"])}
        return {"initial": True}
