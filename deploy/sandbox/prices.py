"""Public AWS regional on-demand compute rates. No credentials needed."""

import csv
import datetime
import io
import math
import urllib.request
from contextlib import contextmanager

BASE = "https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/{}/current/{}/index.csv"


@contextmanager
def rows(service, region, needles):
    url = BASE.format(service, region)
    with urllib.request.urlopen(url, timeout=30) as stream:
        lines = (
            x
            for x in io.TextIOWrapper(stream, encoding="utf-8-sig")
            if x.startswith('"SKU"') or any(n in x for n in needles)
        )
        yield csv.DictReader(lines)


def rates(region):
    found = {}

    def record(key, row):
        price = float(row["PricePerUnit"])
        if price <= 0 or row["Currency"] != "USD" or not math.isfinite(price):
            raise ValueError("unusable AWS rate")
        if key in found and price != found[key]:
            raise ValueError("ambiguous rate " + key)
        found[key] = price

    with rows(
        "AmazonRDS",
        region,
        ["db.t4g.micro", "db.t4g.medium", "ServerlessV2Usage", "GP3-Storage"],
    ) as data:
        for row in data:
            if row["TermType"] != "OnDemand":
                continue
            engine = row["Database Engine"]
            usage = row["usageType"]
            if engine == "Aurora PostgreSQL" and usage.endswith(
                "Aurora:ServerlessV2Usage"
            ):
                record("acu", row)
            if row["Deployment Option"] != "Single-AZ":
                continue
            if engine == "MySQL" and usage.endswith("RDS:GP3-Storage"):
                record("rds_gb", row)
            if usage.endswith("InstanceUsage:db.t4g.micro") and engine in (
                "MySQL",
                "PostgreSQL",
            ):
                record("mysql" if engine == "MySQL" else "journal", row)
            if (
                usage.endswith("InstanceUsage:db.t4g.medium")
                and engine == "Aurora PostgreSQL"
            ):
                record("aurora", row)
    with rows("AmazonEC2", region, ["BoxUsage:t3.medium", "VolumeUsage.gp3"]) as data:
        for row in data:
            if row["TermType"] != "OnDemand":
                continue
            if (
                row["usageType"].endswith("BoxUsage:t3.medium")
                and row["operation"] == "RunInstances"
                and row["CapacityStatus"] == "Used"
                and row["Tenancy"] == "Shared"
            ):
                record("host", row)
            if row["usageType"].endswith("VolumeUsage.gp3"):
                record("ebs_gb", row)
    for service, fields in [
        (
            "AmazonECS",
            {"Fargate-vCPU-Hours:perCPU": "cpu", "Fargate-GB-Hours": "memory"},
        ),
        ("AmazonVPC", {"PublicIPv4:InUseAddress": "ipv4"}),
    ]:
        with rows(service, region, fields) as data:
            for row in data:
                if row["TermType"] == "OnDemand":
                    for suffix, key in fields.items():
                        if (
                            suffix in row["usageType"]
                            and "Windows" not in row["usageType"]
                        ):
                            record(key, row)
    return found


def worksheet(region, r, hours):
    host = r["host"] + r["ipv4"] + 20 * r["ebs_gb"] / 720
    fargate = (
        r["cpu"] + 4 * r["memory"] + r["ipv4"] + r["journal"] + 20 * r["rds_gb"] / 720
    )
    mysql = r["mysql"] + 20 * r["rds_gb"] / 720
    aurora = max(r["aurora"], r["acu"])
    # Assume simultaneous full runtime for both DBs even though runs are serial.
    # Reserve additional time for destructive operations and rounding.
    bound = host + mysql + aurora
    allowances = {
        "Aurora 10 GB storage and 1M IO": 0.40,
        "S3 up to 5 GB, 20000 writes and 100000 reads": 0.40,
        "Glue requests and catalog storage, Athena up to 1 GiB": 0.15,
        "secret, logs, timer and control plane": 0.25,
        "inter-AZ, transfer and backups": 0.35,
        "retry and deletion, CPU credits and rounding": 0.50,
    }
    return {
        "region": region,
        "at": datetime.datetime.now(datetime.UTC).isoformat(),
        "rates": r,
        "public_price_lists": [
            BASE.format(s, region)
            for s in ["AmazonRDS", "AmazonEC2", "AmazonECS", "AmazonVPC"]
        ],
        "usd_hour_host_including_volume_and_ipv4": host,
        "usd_hour_fargate_plus_rds_journal": fargate,
        "variable_charge_allowances_usd": allowances,
        "upper_hourly": bound,
        "likely_usd": round(host * hours + (mysql + r["aurora"]) * hours / 2 + 0.45, 3),
        "planning_upper_usd": round(
            bound * max(hours, 1) + sum(allowances.values()), 3
        ),
        "assumptions": "No credits. Minimum one hour modeled per instance including 10-minute minima. One source each, no snapshots, no ECR, no paid endpoints or NAT. Variable charges are allowances, not a hard billing cap.",
    }
