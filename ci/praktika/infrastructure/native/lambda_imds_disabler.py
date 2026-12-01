import os
from datetime import datetime, timedelta, timezone

import boto3


def lambda_handler(event, context):
    ec2 = boto3.client("ec2")
    cutoff = datetime.now(timezone.utc) - timedelta(
        minutes=int(os.environ["MIN_AGE_MINUTES"])
    )
    disabled = []
    pages = ec2.get_paginator("describe_instances").paginate(
        Filters=[
            {"Name": "tag-key", "Values": [os.environ["RUNNER_TAG_KEY"]]},
            {"Name": "instance-state-name", "Values": ["running"]},
            {"Name": "metadata-options.http-endpoint", "Values": ["enabled"]},
        ]
    )
    for page in pages:
        for reservation in page["Reservations"]:
            for instance in reservation["Instances"]:
                if instance["LaunchTime"] < cutoff:
                    ec2.modify_instance_metadata_options(
                        InstanceId=instance["InstanceId"], HttpEndpoint="disabled"
                    )
                    disabled.append(instance["InstanceId"])
    print(f"disabled the metadata endpoint on {disabled}")
    return {"disabled": disabled}
