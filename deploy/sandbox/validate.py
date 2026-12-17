"""Offline lint of all templates, including those generated at runtime."""

import json
import subprocess
import sys
import tempfile
from pathlib import Path

import run
import watch


def main():
    name = "ice1-0123456789abcdef"
    account = "0" * 12
    with tempfile.TemporaryDirectory() as tmp:
        directory = Path(tmp)
        guard = directory / "guard.json"
        guard.write_text(
            json.dumps(watch.template(name, account, "us-east-1", 1900000000))
        )
        storage = directory / "storage.yaml"
        storage.write_text(run.storage_template(name + "-" + account))
        duckdb = directory / "duckdb.yaml"
        duckdb.write_text(run.storage_template(name + "-" + account, False))
        subprocess.run(
            [
                str(Path(sys.executable).with_name("cfn-lint")),
                guard,
                storage,
                duckdb,
                *run.HERE.glob("*.yaml"),
                *(run.HERE.parent / "aws").glob("*.yaml"),
            ],
            check=True,
        )
    subprocess.run(["bash", "-n", run.HERE / "remote.sh"], check=True)
    subprocess.run(["sh", "-n", run.ROOT / "scripts" / "aws-sandbox.sh"], check=True)


if __name__ == "__main__":
    main()
