"""Generate a run-specific watchdog with a scheduled canary and scoped cleanup."""

from pathlib import Path


def template(run, account, region, expiry):
    def arn(service, resource, global_service=False):
        return (
            f"arn:aws:{service}:{'' if global_service else region}:{account}:{resource}"
        )

    def allow(actions, resources, condition=None):
        policy = {"Effect": "Allow", "Action": actions.split(), "Resource": resources}
        if condition:
            policy["Condition"] = condition
        return policy

    bucket = "arn:aws:s3:::" + run + "-" + account
    db = run.replace("-", "_")
    policies = [
        allow(
            "cloudformation:DeleteStack cloudformation:DescribeStacks",
            arn("cloudformation", "stack/" + run + "-*/*"),
        ),
        allow(
            "s3:GetBucketTagging s3:ListBucketVersions s3:ListBucket s3:ListBucketMultipartUploads s3:DeleteBucket",
            [bucket, "arn:aws:s3:::" + run + "-canary-" + account],
        ),
        allow(
            "s3:AbortMultipartUpload s3:DeleteObjectVersion s3:DeleteObject s3:DeleteBucketPolicy s3:GetBucketPolicy",
            [bucket, bucket + "/*"],
        ),
        allow("rds:Describe* ec2:Describe* logs:DescribeLogGroups", "*"),
        allow(
            "rds:DeleteDBInstance rds:DeleteDBCluster rds:DeleteDBParameterGroup rds:DeleteDBClusterParameterGroup rds:DeleteDBSubnetGroup rds:ListTagsForResource",
            [
                arn("rds", prefix + ":" + run + "*")
                for prefix in ("db", "cluster", "pg", "cluster-pg", "subgrp")
            ],
        ),
        allow(
            "ec2:TerminateInstances ec2:DeleteSecurityGroup ec2:DeleteSubnet ec2:DeleteRouteTable ec2:DeleteVpc ec2:DeleteInternetGateway ec2:DeleteRoute ec2:DetachInternetGateway ec2:DisassociateRouteTable",
            arn("ec2", "*"),
            {"StringEquals": {"aws:ResourceTag/Ice1Run": run}},
        ),
        allow(
            "athena:GetWorkGroup athena:DeleteWorkGroup",
            arn("athena", "workgroup/" + db),
        ),
        allow(
            "glue:GetDatabase glue:DeleteDatabase glue:GetTables glue:DeleteTable",
            [
                arn("glue", "catalog"),
                arn("glue", "database/" + db),
                arn("glue", "table/" + db + "/*"),
            ],
        ),
        allow(
            "secretsmanager:DescribeSecret secretsmanager:DeleteSecret",
            arn("secretsmanager", "secret:" + run + "-bootstrap-*"),
        ),
        allow(
            "iam:GetRole iam:DeleteRole iam:GetRolePolicy iam:DeleteRolePolicy iam:GetInstanceProfile iam:DeleteInstanceProfile iam:RemoveRoleFromInstanceProfile iam:ListRolePolicies iam:ListAttachedRolePolicies",
            [
                arn("iam", kind + "/" + run + "-*", True)
                for kind in ("role", "instance-profile")
            ],
        ),
        allow(
            "events:RemoveTargets events:DeleteRule events:DescribeRule events:ListTargetsByRule",
            arn("events", "rule/" + run + "-expiry"),
        ),
        allow(
            "lambda:DeleteFunction lambda:GetFunction lambda:GetPolicy lambda:RemovePermission",
            arn("lambda", "function:" + run + "-expiry"),
        ),
    ]
    return {
        "Resources": {
            "Role": {
                "Type": "AWS::IAM::Role",
                "Properties": {
                    "RoleName": run + "-watch",
                    "AssumeRolePolicyDocument": {
                        "Version": "2012-10-17",
                        "Statement": [
                            {
                                "Effect": "Allow",
                                "Principal": {"Service": "lambda.amazonaws.com"},
                                "Action": "sts:AssumeRole",
                            }
                        ],
                    },
                    "Policies": [
                        {
                            "PolicyName": "Clean",
                            "PolicyDocument": {
                                "Version": "2012-10-17",
                                "Statement": policies,
                            },
                        }
                    ],
                },
            },
            "Timer": {
                "Type": "AWS::Lambda::Function",
                "Properties": {
                    "FunctionName": run + "-expiry",
                    "Runtime": "python3.13",
                    "Timeout": 55,
                    "Handler": "index.handler",
                    "Role": {"Fn::GetAtt": ["Role", "Arn"]},
                    "Code": {
                        "ZipFile": Path(__file__).with_name("expiry.py").read_text()
                    },
                    "Environment": {
                        "Variables": {
                            "EXPIRY": str(expiry),
                            "RUN": run,
                            "ACCOUNT": account,
                        }
                    },
                },
            },
            "Schedule": {
                "Type": "AWS::Events::Rule",
                "Properties": {
                    "Name": run + "-expiry",
                    "ScheduleExpression": "rate(1 minute)",
                    "State": "ENABLED",
                    "Targets": [
                        {"Arn": {"Fn::GetAtt": ["Timer", "Arn"]}, "Id": "cleanup"}
                    ],
                },
            },
            "Permit": {
                "Type": "AWS::Lambda::Permission",
                "Properties": {
                    "Action": "lambda:InvokeFunction",
                    "FunctionName": {"Ref": "Timer"},
                    "Principal": "events.amazonaws.com",
                    "SourceArn": {"Fn::GetAtt": ["Schedule", "Arn"]},
                },
            },
        }
    }
