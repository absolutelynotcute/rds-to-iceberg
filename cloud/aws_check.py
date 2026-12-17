"""Explicit opt-in AWS storage test against a dedicated storage.yaml stack."""

import argparse
import os
import re
import time
import uuid

import boto3

import publisher


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--account", required=True)
    parser.add_argument("--stack", required=True)
    parser.add_argument("--region", required=True)
    parser.add_argument("--sandbox-write", required=True, action="store_true")
    args = parser.parse_args()
    os.environ["AWS_DEFAULT_REGION"] = args.region
    if (
        os.getenv("ICE1_SQL_URI")
        or boto3.client("sts").get_caller_identity()["Account"] != args.account
    ):
        parser.error("expected the specified AWS account and Glue backend")
    stack = boto3.client("cloudformation").describe_stacks(StackName=args.stack)[
        "Stacks"
    ][0]
    values = {o["OutputKey"]: o["OutputValue"] for o in stack["Outputs"]}
    db = values["Database"]
    if not re.fullmatch("ice1_[a-z0-9_]{4,48}", db) or not values[
        "Warehouse"
    ].startswith("s3://"):
        parser.error("expected a dedicated ice1 validation stack")
    os.environ["ICE1_WAREHOUSE"] = values["Warehouse"]
    cat = publisher.catalog()
    token = uuid.uuid4().hex
    name = "probe_" + token
    dest = db + "." + name
    publisher.initialize(cat, dest, token, "a")
    print("Created", dest, flush=True)
    batch = {
        "generation": token,
        "sequence": 1,
        "events": [{"op": "r", "after": {"id": 1, "amount": 42}}],
    }
    publisher.publish(cat.load_table(dest), "a", batch)
    if publisher.publish(cat.load_table(dest), "a", batch):
        raise RuntimeError("replay advanced the table")
    athena = boto3.client("athena")
    query = athena.start_query_execution(
        QueryString=f'SELECT id, amount FROM "{db}"."{name}"', WorkGroup=db
    )["QueryExecutionId"]
    for _ in range(90):
        state = athena.get_query_execution(QueryExecutionId=query)["QueryExecution"][
            "Status"
        ]["State"]
        if state == "SUCCEEDED":
            rows = athena.get_query_results(QueryExecutionId=query)["ResultSet"]["Rows"]
            if len(rows) != 2 or [d["VarCharValue"] for d in rows[1]["Data"]] != [
                "1",
                "42",
            ]:
                raise RuntimeError("Athena result mismatch")
            print("PASS Glue replay and Athena readback", query)
            return
        if state in ("FAILED", "CANCELLED"):
            raise RuntimeError(f"{query} {state}")
        time.sleep(2)
    athena.stop_query_execution(QueryExecutionId=query)
    raise TimeoutError(query)


if __name__ == "__main__":
    main()
