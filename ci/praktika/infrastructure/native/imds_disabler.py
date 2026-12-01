import os
from dataclasses import dataclass, field
from typing import Any, Dict

from praktika.infrastructure.iam_role import IAMRole
from praktika.infrastructure.lambda_function import Lambda


@dataclass
class ImdsDisabler:
    """Native component that deploys a scheduled Lambda which disables the instance metadata endpoint.

    The Lambda picks the instances itself: running instances that carry `runner_tag_key`
    and are older than `min_age_minutes`. Hosts hold no EC2 permission and cannot choose a target.
    """

    runner_tag_key: str
    min_age_minutes: int = 10
    name: str = "imds-disabler"
    role_name: str = "imds-disabler-role"
    region: str = ""
    ext: Dict[str, Any] = field(default_factory=dict)

    lambda_role: IAMRole.Config = field(init=False)
    lambda_config: Lambda.Config = field(init=False)

    def __post_init__(self):
        assert self.runner_tag_key, "ImdsDisabler.runner_tag_key must be set"
        self.lambda_role = IAMRole.Config(
            name=self.role_name,
            trust_service="lambda.amazonaws.com",
            policy_arns=[
                "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
            ],
            inline_policies={
                "ImdsDisablerAccess": {
                    "Version": "2012-10-17",
                    "Statement": [
                        {
                            "Effect": "Allow",
                            "Action": ["ec2:DescribeInstances"],
                            "Resource": "*",
                        },
                        {
                            "Effect": "Allow",
                            "Action": ["ec2:ModifyInstanceMetadataOptions"],
                            "Resource": "arn:aws:ec2:*:*:instance/*",
                            "Condition": {
                                "Null": {
                                    f"aws:ResourceTag/{self.runner_tag_key}": "false"
                                },
                            },
                        },
                    ],
                }
            },
        )
        self.lambda_config = Lambda.Config(
            name=self.name,
            path=os.path.join(os.path.dirname(__file__), "lambda_imds_disabler.py"),
            handler="lambda_imds_disabler.lambda_handler",
            region=self.region,
            role_name=self.role_name,
            environments={
                "RUNNER_TAG_KEY": self.runner_tag_key,
                "MIN_AGE_MINUTES": str(self.min_age_minutes),
            },
            timeout_ms=60 * 1000,
            memory_size_mb=128,
            schedule_expression="rate(1 minute)",
        )
