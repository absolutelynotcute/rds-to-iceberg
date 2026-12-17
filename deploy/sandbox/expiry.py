"""Shared cleanup routine, also embedded verbatim in the run's watchdog."""

import os
import time

import boto3
from botocore.exceptions import ClientError


def missing(err, *codes):
    return err.response["Error"]["Code"] in codes


def lookup(cf, run, part):
    try:
        stack = cf.describe_stacks(StackName=run + "-" + part)["Stacks"][0]
    except ClientError as error:
        if (
            missing(error, "ValidationError")
            and "does not exist" in error.response["Error"]["Message"]
        ):
            return None
        raise
    tags = {t["Key"]: t["Value"] for t in stack.get("Tags", [])}
    if tags.get("Ice1Run") != run or tags.get("Project") != "ice1":
        raise ValueError("unowned stack")
    return stack


def drop(cf, run, part):
    stack = lookup(cf, run, part)
    if not stack:
        return False
    status = stack["StackStatus"]
    if status not in (
        "DELETE_IN_PROGRESS",
        "ROLLBACK_IN_PROGRESS",
        "UPDATE_ROLLBACK_IN_PROGRESS",
    ):
        cf.delete_stack(StackName=stack["StackId"])
    return True


def empty(s3, bucket, run, account):
    args = {"Bucket": bucket, "ExpectedBucketOwner": account}
    try:
        tags = s3.get_bucket_tagging(**args)["TagSet"]
    except ClientError as e:
        if missing(e, "NoSuchBucket"):
            return
        raise
    if bucket != run + "-" + account or not any(
        t["Key"] == "Ice1Run" and t["Value"] == run for t in tags
    ):
        raise ValueError("unowned bucket")
    while True:
        uploads = s3.list_multipart_uploads(**args).get("Uploads", [])
        if not uploads:
            break
        for item in uploads:
            s3.abort_multipart_upload(
                **args, Key=item["Key"], UploadId=item["UploadId"]
            )
    while True:
        page = s3.list_object_versions(**args)
        objects = [
            {"Key": v["Key"], "VersionId": v["VersionId"]}
            for group in ("Versions", "DeleteMarkers")
            for v in page.get(group, [])
        ]
        if not objects:
            break
        if s3.delete_objects(**args, Delete={"Objects": objects, "Quiet": True}).get(
            "Errors"
        ):
            raise RuntimeError("failed to remove object versions")
    s3.delete_bucket(**args)


def cleanup(client, run, account, expiry, force=False):
    cf = client("cloudformation")
    if not force:
        canary = lookup(cf, run, "canary")
        if (
            canary
            and canary["StackStatus"] == "CREATE_IN_PROGRESS"
            and time.time() < expiry
        ):
            return "waiting"
    if drop(cf, run, "canary"):
        return "canary"
    if not force and time.time() < expiry:
        return "armed"
    if not force and lookup(cf, run, "host"):
        ec2 = client("ec2")
        machines = ec2.describe_instances(
            Filters=[
                {"Name": "tag:Ice1Run", "Values": [run]},
                {"Name": "instance-state-name", "Values": ["running", "pending"]},
            ]
        )["Reservations"]
        for reservation in machines:
            for item in reservation["Instances"]:
                if any(
                    tag["Key"] == "aws:cloudformation:stack-name"
                    and tag["Value"] == run + "-host"
                    for tag in item.get("Tags", [])
                ):
                    ec2.terminate_instances(InstanceIds=[item["InstanceId"]])
    for part in ("mysql", "aurora", "host", "storage"):
        if drop(cf, run, part):
            return part
    empty(client("s3"), run + "-" + account, run, account)
    if drop(cf, run, "guard"):
        return "guard"
    return "clean"


def handler(event, context):
    return cleanup(
        boto3.client,
        os.environ["RUN"],
        os.environ["ACCOUNT"],
        float(os.environ["EXPIRY"]),
    )
