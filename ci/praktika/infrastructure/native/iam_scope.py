"""Helpers that build project-namespaced IAM resource ARNs.

All Praktika AWS resources for a project share the ``{project-slug}-``
name prefix (queues, ASGs, roles, the artifact bucket, and—by
convention—the project's secrets and SSM parameters). These helpers
turn that prefix into resource ARNs so instance and Lambda roles can be
scoped to the project's own resources instead of the whole account.

Account and region are intentionally wildcarded (``*:*``): instance-role
credentials only work within their own account, so the resource-*name*
prefix is the meaningful tenant boundary, and wildcarding survives
account/region moves without re-pinning policies. ``PROJECT_SLUG`` is
required: rather than silently widening a scoped policy back to the whole
account, a missing slug fails the deploy with an actionable error.
"""

from typing import List

from praktika.settings import Settings


def project_slug() -> str:
    """Project namespace prefix used for all of this project's resources.

    Required: IAM scoping is built from this slug, so an empty value would
    silently widen every scoped policy back to the whole account. Fail the
    deploy loudly instead, and tell the operator how to fix it.
    """
    slug = (getattr(Settings, "PROJECT_SLUG", "") or "").strip()
    if not slug:
        raise ValueError(
            "Settings.PROJECT_SLUG is required to scope IAM policies to this "
            "project's resources. Set PROJECT_SLUG in ci/settings/settings.py "
            "(it should match the project/repo name, e.g. PROJECT_SLUG = "
            '"my-project").'
        )
    return slug


def _name_prefixes() -> List[str]:
    """Name-prefix forms that count as "starts with the project slug".

    Covers both the dash convention Praktika uses for its own resources
    (``slug-name``) and the path convention often used for user-created
    secrets/parameters (``slug/name``).
    """
    slug = project_slug()
    return [f"{slug}-", f"{slug}/"]


def sqs_queue_arns() -> List[str]:
    # SQS queue names cannot contain "/", so only the dash form applies.
    return [f"arn:aws:sqs:*:*:{project_slug()}-*"]


def autoscaling_group_arns() -> List[str]:
    slug = project_slug()
    return [f"arn:aws:autoscaling:*:*:autoScalingGroup:*:autoScalingGroupName/{slug}-*"]


def secret_arns() -> List[str]:
    return [f"arn:aws:secretsmanager:*:*:secret:{p}*" for p in _name_prefixes()]


def ssm_parameter_arns() -> List[str]:
    return [f"arn:aws:ssm:*:*:parameter/{p}*" for p in _name_prefixes()]


# Log groups every baked Praktika instance (runner / orchestrator) ships to —
# see the CloudWatch agent config in the project's ci/infrastructure/image_builder.py,
# scaffolded from praktika/_templates/project_image_builder.py.tmpl. Security-
# sensitive groups written by *other* roles — notably the S3 proxy's /term audit
# trail under /{slug}/praktika-s3-proxy — are deliberately NOT in this set, so a
# role scoped to it (e.g. an untrusted PR runner) cannot forge entries into, or
# shorten the retention of, another component's audit group.
INSTANCE_LOG_GROUPS = ("praktika-controller", "praktika-system")


def cloudwatch_log_group_arns(names=None) -> List[str]:
    """ARNs for this project's CloudWatch log groups, with log-stream sub-resources.

    ``names`` are the short group names under ``/{slug}/``; it defaults to the
    baked instance groups (:data:`INSTANCE_LOG_GROUPS`). Pass an explicit list to
    scope a role to its own group (e.g. the S3 proxy to its audit group), or the
    single sentinel ``["*"]`` to widen to every ``/{slug}/`` group. The ``":*"``
    variant of each ARN covers the log-stream sub-resources.
    """
    slug = project_slug()
    names = INSTANCE_LOG_GROUPS if names is None else names
    arns: List[str] = []
    for name in names:
        name = str(name).strip().strip("/")
        if not name:
            continue
        base = f"arn:aws:logs:*:*:log-group:/{slug}/{name}"
        arns.append(base)
        arns.append(f"{base}:*")
    return list(dict.fromkeys(arns))


def cloudwatch_agent_statements(names=None) -> List[dict]:
    """Inline-policy replacement for the AWS-managed ``CloudWatchAgentServerPolicy``.

    That managed policy grants the log-write actions on ``Resource: "*"``, so
    every role carrying it can write to — or shorten the retention of — *any*
    log group in the account, including another component's audit trail. These
    statements grant the same CloudWatch-agent capabilities but scope the log
    writes to this project's own groups (``names``, default the baked instance
    groups), closing that cross-component forge path. ``cloudwatch:PutMetricData``
    and ``ec2:DescribeTags`` have no resource-level form, so they stay on ``*``
    (metrics, not an audit trail).

    The managed policy's ``ssm:GetParameter`` on ``AmazonCloudWatch-*`` is
    preserved: the macOS runner bootstrap fetches the agent config from the
    ``AmazonCloudWatch-github-runners`` SSM parameter (ci/infrastructure/scripts/
    user_data_macos.txt + runner/runner-init.py), so dropping it would
    ``AccessDenied`` and abort macOS provisioning. Scoped to the same
    ``AmazonCloudWatch-*`` prefix the managed policy used (the Linux image writes
    its config to a local file and does not exercise this grant).
    """
    return [
        {
            "Sid": "CloudWatchAgentLogsScoped",
            "Effect": "Allow",
            "Action": [
                "logs:CreateLogGroup",
                "logs:CreateLogStream",
                "logs:PutLogEvents",
                "logs:PutRetentionPolicy",
                "logs:DescribeLogStreams",
            ],
            "Resource": cloudwatch_log_group_arns(names),
        },
        {
            "Sid": "CloudWatchAgentMetrics",
            "Effect": "Allow",
            "Action": ["cloudwatch:PutMetricData", "ec2:DescribeTags"],
            "Resource": "*",
        },
        {
            # macOS bootstrap reads the agent config from Parameter Store; same
            # AmazonCloudWatch-* scope the managed CloudWatchAgentServerPolicy had.
            "Sid": "CloudWatchAgentConfigParam",
            "Effect": "Allow",
            "Action": ["ssm:GetParameter"],
            "Resource": "arn:aws:ssm:*:*:parameter/AmazonCloudWatch-*",
        },
    ]


def project_bucket_arns() -> List[str]:
    artifact_bucket = (getattr(Settings, "S3_ARTIFACT_BUCKET", "") or "").strip()
    if not artifact_bucket:
        raise ValueError(
            "Settings.S3_ARTIFACT_BUCKET is required to scope S3 IAM policies "
            "to this project's bucket. Set it in ci/settings/settings.py."
        )
    report_bucket = (getattr(Settings, "S3_REPORT_BUCKET", "") or "").strip()
    arns: List[str] = []
    for bucket in (artifact_bucket, report_bucket):
        name = bucket.split("/")[0]
        if not name:
            continue
        bucket_arn = f"arn:aws:s3:::{name}"
        arns.append(bucket_arn)
        arns.append(f"{bucket_arn}/*")
    return list(dict.fromkeys(arns))
