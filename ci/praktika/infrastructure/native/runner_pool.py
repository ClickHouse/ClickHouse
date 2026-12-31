from dataclasses import dataclass, field
from typing import Any, Dict, List

from praktika.infrastructure.image_builder import ImageBuilder
from praktika.infrastructure.autoscaling_group import AutoScalingGroup
from praktika.infrastructure.iam_instance_profile import IAMInstanceProfile
from praktika.infrastructure.iam_role import IAMRole
from praktika.infrastructure.launch_template import LaunchTemplate
from praktika.infrastructure.sqs_queue import SQSQueue
from praktika.settings import Settings

from . import iam_scope

# S3 key prefix (under the project artifact bucket) where the pool autoscaler
# publishes each ASG's target AMI; runners read it at the idle boundary to decide
# AMI-drift self-recycle. Must match AMI_TARGET_S3_PREFIX in the autoscaler and
# the controller consumer (bootstrap/.../common.py).
AMI_TARGET_S3_PREFIX = "ami-targets"

# Lets the local SSM Agent register and report this EC2 instance as a managed
# instance. This intentionally omits Parameter Store read actions from AWS's
# AmazonSSMManagedInstanceCore managed policy; runner access to secrets/params
# must come through allowed_ssm_parameters or allow_all_ssm_parameters.
#
# Security note: job code using the instance role can still call these APIs.
# They do not grant Run Command, Session Manager, or parameter reads, but they
# do allow writing SSM inventory/compliance/association status metadata and
# reading SSM documents. For public/untrusted jobs, prefer a dedicated runner
# pool with the minimum required role surface and no sensitive SSM documents.
_SSM_MANAGED_INSTANCE_CORE_STATEMENT = {
    "Sid": "SSMManagedInstanceCore",
    "Effect": "Allow",
    "Action": [
        "ssm:DescribeAssociation",
        "ssm:GetDeployablePatchSnapshotForInstance",
        "ssm:GetDocument",
        "ssm:DescribeDocument",
        "ssm:GetManifest",
        "ssm:ListAssociations",
        "ssm:ListInstanceAssociations",
        "ssm:PutInventory",
        "ssm:PutComplianceItems",
        "ssm:PutConfigurePackageResult",
        "ssm:UpdateAssociationStatus",
        "ssm:UpdateInstanceAssociationStatus",
        "ssm:UpdateInstanceInformation",
    ],
    "Resource": "*",
}

# Lets SSM Agent maintain Session Manager / Run Command control and data
# channels after another principal with the right permissions starts an SSM
# operation. This role still cannot start sessions or send commands by itself.
#
# Security note: untrusted code with instance-role credentials could attempt to
# interfere with the local agent channels, so this is operationally useful but
# not a hard isolation boundary.
_SSM_MESSAGES_STATEMENT = {
    "Sid": "SSMMessages",
    "Effect": "Allow",
    "Action": [
        "ssmmessages:CreateControlChannel",
        "ssmmessages:CreateDataChannel",
        "ssmmessages:OpenControlChannel",
        "ssmmessages:OpenDataChannel",
    ],
    "Resource": "*",
}

# Legacy SSM Agent message delivery APIs used to poll and acknowledge work for
# this managed instance. These are needed for compatibility with SSM Agent
# control-plane behavior on EC2.
#
# Security note: this does not expose Parameter Store or Secrets Manager, but
# untrusted code with instance-role credentials could still call these instance
# messaging APIs. Avoid attaching this statement to OSS pools if SSM management
# of those instances is not required.
_EC2_MESSAGES_STATEMENT = {
    "Sid": "EC2Messages",
    "Effect": "Allow",
    "Action": [
        "ec2messages:AcknowledgeMessage",
        "ec2messages:DeleteMessage",
        "ec2messages:FailMessage",
        "ec2messages:GetEndpoint",
        "ec2messages:GetMessages",
        "ec2messages:SendReply",
    ],
    "Resource": "*",
}

_DEFAULT_PRAKTIKA_CONTROLLER_USER_DATA = "\n".join(
    [
        "#!/usr/bin/env bash",
        "set -xeuo pipefail",
        "",
        "# Add any host customization you need above this line.",
        "/usr/local/bin/praktika-configure-cloudwatch-agent",
        "/opt/aws/amazon-cloudwatch-agent/bin/amazon-cloudwatch-agent-ctl -a fetch-config -m ec2 -c file:/etc/praktika/amazon-cloudwatch-agent.json -s",
        "systemctl enable --now praktika-controller",
        "",
    ]
)


def _ssm_parameter_resource(name_or_arn: str) -> str:
    value = name_or_arn.strip()
    if value.startswith("arn:"):
        return value
    return f"arn:aws:ssm:*:*:parameter/{value.lstrip('/')}"


def _secrets_manager_resource(name_or_arn: str) -> str:
    value = name_or_arn.strip()
    if value.startswith("arn:"):
        return value
    return f"arn:aws:secretsmanager:*:*:secret:{value}*"


def _dedup_preserve_order(items):
    seen = set()
    result = []
    for item in items:
        if item in seen:
            continue
        seen.add(item)
        result.append(item)
    return result


def _unique(values: List[str]) -> List[str]:
    result = []
    for value in values:
        if value not in result:
            result.append(value)
    return result


def _s3_grants(prefixes: List[str]):
    """Split S3 prefixes into object-level resources and per-bucket list grants.

    Returns ``(object_resources, bucket_conditions)`` where ``object_resources``
    is the list of object ARNs (``bucket/key``) for object-level actions, and
    ``bucket_conditions`` maps a bucket ARN to the set of ``s3:prefix`` values
    that scope ``s3:ListBucket`` — or ``None`` when listing the whole bucket is
    intended (a bucket-only allowance or an explicit bucket ARN).

    ``s3:ListBucket`` is a bucket-level action: granting it on the bucket ARN
    without an ``s3:prefix`` condition lets a pool scoped to ``bucket/PRs``
    enumerate every key in the bucket (``REFs``, ``ccache``, ...). Deriving the
    condition from the allowed key prefixes keeps listings prefix-scoped.
    """
    object_resources: List[str] = []
    bucket_conditions: Dict[str, Any] = {}  # bucket ARN -> set of prefixes, or None

    def _mark_unconstrained(bucket_arn):
        bucket_conditions[bucket_arn] = None

    def _add_prefix(bucket_arn, prefix):
        existing = bucket_conditions.get(bucket_arn, set())
        if existing is None:
            return  # a bucket-wide grant already supersedes any prefix scope
        existing = set(existing)
        existing.update({prefix, f"{prefix}/*"})
        bucket_conditions[bucket_arn] = existing

    for raw in prefixes:
        if not raw or not raw.strip():
            continue
        value = raw.strip()
        if value.startswith("arn:"):
            body = value.split(":::", 1)[1] if ":::" in value else ""
            bucket, sep, key = body.partition("/")
            if not bucket:
                continue
            bucket_arn = f"arn:aws:s3:::{bucket}"
            if sep and key:
                # Explicit object ARN: object access only, no bucket listing.
                object_resources.append(value)
            else:
                # Explicit bucket ARN: full object access + unconstrained listing.
                object_resources.append(f"{bucket_arn}/*")
                _mark_unconstrained(bucket_arn)
            continue
        v = value.removeprefix("s3://").lstrip("/")
        bucket, _, prefix = v.partition("/")
        if not bucket:
            continue
        bucket_arn = f"arn:aws:s3:::{bucket}"
        prefix = prefix.strip("/")
        if not prefix:
            object_resources.append(f"{bucket_arn}/*")
            _mark_unconstrained(bucket_arn)
        else:
            object_resources.append(f"{bucket_arn}/{prefix}")
            object_resources.append(f"{bucket_arn}/{prefix}/*")
            _add_prefix(bucket_arn, prefix)
    return _unique(object_resources), bucket_conditions


# The only bucket-level S3 actions that carry an `s3:prefix` request context key
# and can therefore be constrained by a StringLike s3:prefix condition. Any other
# bucket action under that condition is silently denied.
_S3_PREFIX_AWARE_ACTIONS = frozenset({"s3:ListBucket"})


def _s3_statements(prefixes, sid_base, object_actions, list_actions):
    """Build split object-level and bucket-level (list) S3 policy statements.

    Object actions are scoped to object ARNs; ``s3:ListBucket`` and the other
    bucket-level actions are granted per bucket with an ``s3:prefix`` condition
    when the allowance is prefix-scoped, so listings cannot escape the prefix.
    """
    object_resources, bucket_conditions = _s3_grants(prefixes)
    statements = []
    if object_resources:
        statements.append(
            {
                "Sid": f"{sid_base}Objects",
                "Effect": "Allow",
                "Action": object_actions,
                "Resource": object_resources,
            }
        )
    for i, bucket_arn in enumerate(sorted(bucket_conditions)):
        prefixes_cond = bucket_conditions[bucket_arn]
        if prefixes_cond is None:
            # Whole-bucket grant: no prefix condition, so every list action is
            # granted unconditionally.
            statements.append(
                {
                    "Sid": f"{sid_base}List{i}",
                    "Effect": "Allow",
                    "Action": list_actions,
                    "Resource": bucket_arn,
                }
            )
            continue
        # Prefix-scoped grant: only actions that send an `s3:prefix` request
        # context key can carry the condition. Bucket-level actions like
        # GetBucketLocation / ListBucketMultipartUploads don't, so under a
        # StringLike s3:prefix condition they evaluate false and are silently
        # denied. Split them into an unconditional bucket-resource statement.
        prefix_aware = [a for a in list_actions if a in _S3_PREFIX_AWARE_ACTIONS]
        unconditional = [a for a in list_actions if a not in _S3_PREFIX_AWARE_ACTIONS]
        if prefix_aware:
            statements.append(
                {
                    "Sid": f"{sid_base}List{i}",
                    "Effect": "Allow",
                    "Action": prefix_aware,
                    "Resource": bucket_arn,
                    "Condition": {"StringLike": {"s3:prefix": sorted(prefixes_cond)}},
                }
            )
        if unconditional:
            statements.append(
                {
                    "Sid": f"{sid_base}Bucket{i}",
                    "Effect": "Allow",
                    "Action": unconditional,
                    "Resource": bucket_arn,
                }
            )
    return statements


@dataclass
class RunnerPool:
    """A self-contained CI runner pool: one LaunchTemplate, AutoScalingGroup,
    and SQSQueue that together form a single runner type.

    The ASG always starts with min_size=0; `size` sets the desired capacity
    and `max_size` caps the pool. When auto-scaled, `capacity_reserve` keeps
    that many extra idle instances above the queue demand. The queue name
    matches the `runs_on` label 1:1 so praktika routes jobs without extra
    configuration.

    The pool assumes the selected AMI already contains the Praktika runner
    runtime and systemd unit. By default it enables `praktika-controller` at
    boot; `user_data` can override that when extra instance boot customization
    is required.

    Runtime SSM Parameter Store, Secrets Manager, and S3 access are opt-in
    through `allowed_ssm_parameters`, `allowed_secrets`, and
    `allowed_s3_prefixes` (read+write); `allowed_s3_prefixes_readonly` grants
    read-only S3 access (GetObject/ListBucket, no writes). Bare names are
    project namespaced by CloudInfrastructure.Config; full ARNs are preserved
    as-is.

    Each resource type also has an `allow_all_*` flag. Despite the name, it
    does NOT grant the whole account: it grants everything under the project
    namespace (the "{slug}-"/"{slug}/" name prefix). The `allowed_*` lists are
    ADDITIVE on top of `allow_all_*` — they are how you reach resources that
    are NOT praktika-managed / live outside the project namespace (e.g. a
    shared, pre-existing SSM parameter or secret): pass its full ARN there.
    So `allow_all_ssm_parameters=True` + `allowed_ssm_parameters=["<full-arn>"]`
    means "all of this project's parameters, plus that one external parameter".

    SSM debugging is opt-in through `allow_ssm_debug`. When enabled, the
    runner instance role gets only the instance-side SSM Agent permissions
    needed to register, receive commands/sessions, and reply. It still cannot
    issue SSM commands or start sessions against any runner.

    `ext["system_logs"]` (truthy) tags instances so the baked
    praktika-system-logs streamer runs at boot, shipping kernel/OOM/systemd-kill
    evidence to the `/{slug}/praktika-system` CloudWatch log group. Off by
    default; see praktika/docs/logging.md.

    `ext["host_metrics"]` (truthy) tags instances so the baked CloudWatch agent
    also ships CPU/memory/disk to the `CWAgent` namespace (dimensioned by
    instance + pool), making a dead runner's resource curve queryable next to
    its log stream. Off by default: custom metrics are billed per metric and the
    per-instance dimensions multiply across a churning fleet.

    `ext["runtime_source"]` (str) makes this pool install Praktika at runtime
    instead of using the version baked into the AMI. It is surfaced as the
    `praktika_runtime_source` instance tag; on every task the controller
    reinstalls `<source>` into an overlay of the prebaked base venv, so the pool
    always runs the current checkout. The value is a filesystem path: an absolute
    path on the instance, or a path relative to the cloned repo (e.g. `.`
    installs Praktika from the checkout). Off by default (AMI base venv is used
    as-is).

    `ext["iam_statements"]` (list of IAM policy statement dicts) are appended to
    the runner instance role's RunnerAccess inline policy, so a project can grant
    pool-specific permissions (e.g. a code-review pool's `bedrock:InvokeModel`)
    without editing this shared class. Applied only when the role is created here
    (not when a custom `ec2_role` is supplied).

    All three AWS components are created at construction time and registered
    into CloudInfrastructure.Config automatically via its runner_pools list.

    Example::

        pool = RunnerPool(
            name="arm-small",
            instance_type="m8g.2xlarge",
            ami_id="ami-...",
            security_group_ids=["sg-..."],
            vpc_name="ci-cd",
            scaling=RunnerPool.Scaling.Disabled,
            size=1,
            max_size=2,
            volume_size_gb=100,
        )
    """

    class Scaling:
        Disabled = "disabled"
        Auto = "auto"

    name: str
    instance_type: str
    scaling: str
    size: int
    max_size: int
    vpc_name: str = ""
    ami_id: str = ""  # resolved at deploy time via SSM if empty
    image_builder: ImageBuilder.Config | None = None
    user_data: str = ""
    ec2_role: IAMRole.Config | None = None
    instance_profile: IAMInstanceProfile.Config | None = None
    # Additive extra grants on top of the corresponding `allow_all_*` flag.
    # Use these to reach non-praktika-managed resources that live outside the
    # project namespace (pass their full ARNs; bare names get namespaced).
    allowed_ssm_parameters: List[str] = field(default_factory=list)
    allowed_secrets: List[str] = field(default_factory=list)
    allowed_s3_prefixes: List[str] = field(default_factory=list)
    # Read-only S3 prefixes: GetObject/ListBucket only, no writes. Same
    # bare-name/ARN handling as `allowed_s3_prefixes`.
    allowed_s3_prefixes_readonly: List[str] = field(default_factory=list)
    # `allow_all_*` grants everything in the PROJECT NAMESPACE (the
    # "{slug}-"/"{slug}/" prefix), not the whole account. For resources
    # outside the namespace, add them to the `allowed_*` lists above.
    allow_all_ssm_parameters: bool = False
    allow_all_secrets: bool = False
    allow_all_s3_prefixes: bool = False
    allow_ssm_debug: bool = False
    security_group_ids: List[str] = field(default_factory=list)
    security_group_names: List[str] = field(default_factory=list)
    volume_size_gb: int = 30
    # Provisioned EBS IO for the runner root volume. 0 keeps the gp3 baseline
    # (3000 IOPS / 125 MiB/s); raise for IO-bound pools. gp3 accepts 3000-16000
    # IOPS and 125-1000 MiB/s (AWS caps throughput at IOPS/4).
    volume_iops: int = 0
    volume_throughput: int = 0
    capacity_reserve: int = 0
    # Scale-up pacing for auto-scaled pools (ignored when scaling is Disabled):
    # the fraction (0, 1] of the outstanding demand gap the autoscaler closes each
    # iteration. 1.0 (default) covers the whole backlog at once (lowest queue wait,
    # higher chance of transient over-provisioning); 0.8 closes most of the gap each
    # iteration; 0.3 is a gentler ramp. The iteration period is the autoscaler
    # schedule (pool_autoscaler_interval_seconds, default 60s), which is global
    # across pools.
    scale_coefficient: float = 1.0
    ext: Dict[str, Any] = field(default_factory=dict)

    launch_template: LaunchTemplate.Config = field(init=False)
    autoscaling_group: AutoScalingGroup.Config = field(init=False)
    queue: SQSQueue.Config = field(init=False)

    def __post_init__(self):
        if not self.user_data:
            self.user_data = _DEFAULT_PRAKTIKA_CONTROLLER_USER_DATA
        if (
            self.vpc_name
            and not self.security_group_ids
            and not self.security_group_names
        ):
            self.security_group_names = [f"{self.vpc_name}-sg"]
        assert self.scaling in (self.Scaling.Disabled, self.Scaling.Auto), (
            f"RunnerPool scaling={self.scaling!r} is not supported; "
            f"use Scaling.Disabled or Scaling.Auto"
        )
        assert 0.0 < self.scale_coefficient <= 1.0, (
            f"RunnerPool scale_coefficient={self.scale_coefficient!r} is invalid; "
            f"must be in (0, 1]"
        )
        min_size = 0 if self.scaling == self.Scaling.Auto else 1
        assert self.size >= min_size, (
            f"size={self.size} is invalid for scaling={self.scaling!r}; "
            f"must be >= {min_size}"
        )
        assert (
            self.max_size >= self.size
        ), f"max_size={self.max_size} must be >= size={self.size}"
        assert (
            self.capacity_reserve >= 0
        ), f"capacity_reserve={self.capacity_reserve} must be >= 0"
        assert (
            self.max_size >= self.capacity_reserve
        ), f"max_size={self.max_size} must be >= capacity_reserve={self.capacity_reserve}"

        queue_name = self.name
        asg_name = self.name
        launch_template_name = f"{self.name}-lt"

        if self.ec2_role is None:
            # allow_all_* grants every resource in the project's namespace (the
            # "{slug}-"/"{slug}/" name prefix), not the whole account. The
            # allowed_* lists are ADDITIVE on top of that: they are how you
            # reach resources outside the namespace (e.g. a shared, pre-existing
            # parameter/secret) — list their exact ARNs there. So allow_all_* +
            # allowed_* == the namespace plus those explicit extras.
            allowed_ssm_parameter_resources = [
                _ssm_parameter_resource(name)
                for name in self.allowed_ssm_parameters
                if name and name.strip()
            ]
            if self.allow_all_ssm_parameters:
                allowed_ssm_parameter_resources = _dedup_preserve_order(
                    iam_scope.ssm_parameter_arns() + allowed_ssm_parameter_resources
                )
            allowed_secret_resources = [
                _secrets_manager_resource(name)
                for name in self.allowed_secrets
                if name and name.strip()
            ]
            if self.allow_all_secrets:
                allowed_secret_resources = _dedup_preserve_order(
                    iam_scope.secret_arns() + allowed_secret_resources
                )
            s3_readwrite_prefixes = list(self.allowed_s3_prefixes)
            if self.allow_all_s3_prefixes:
                s3_readwrite_prefixes = _dedup_preserve_order(
                    iam_scope.project_bucket_arns() + s3_readwrite_prefixes
                )
            s3_readonly_prefixes = list(self.allowed_s3_prefixes_readonly)
            runner_statements = [
                {
                    "Sid": "SQSReceiveDelete",
                    "Effect": "Allow",
                    # No sqs:SendMessage: runners only consume their queue (jobs
                    # report completion via S3, the orchestrator is the only
                    # dispatcher). Granting it would let a job with instance-role
                    # credentials inject synthetic job_task messages or flood the
                    # queue, bypassing orchestrator scheduling.
                    "Action": [
                        "sqs:ReceiveMessage",
                        "sqs:DeleteMessage",
                        "sqs:ChangeMessageVisibility",
                        "sqs:GetQueueUrl",
                        "sqs:GetQueueAttributes",
                    ],
                    "Resource": f"arn:aws:sqs:*:*:{queue_name}",
                },
                {
                    # Scale-in is self-termination via the ASG (performed by
                    # the controller on the instance). No ec2:TerminateInstances
                    # — direct instance termination is not needed.
                    "Sid": "AutoScalingSelfTerminate",
                    "Effect": "Allow",
                    "Action": [
                        "autoscaling:TerminateInstanceInAutoScalingGroup",
                    ],
                    "Resource": iam_scope.autoscaling_group_arns(),
                },
            ]
            # At the idle boundary the controller compares its own AMI to the
            # ASG's target AMI and recycles itself when the image was rebaked (see
            # common.should_recycle_for_ami). The target is read from a tiny S3
            # object the pool autoscaler publishes — runners NO LONGER describe the
            # ASG / launch template themselves, which caused account-wide
            # DescribeAutoScalingGroups throttling when thousands crossed the idle
            # boundary together. Grant read on just that object prefix.
            ami_target_bucket = (
                (getattr(Settings, "S3_ARTIFACT_BUCKET", "") or "").strip().split("/")[0]
            )
            if ami_target_bucket:
                runner_statements.append(
                    {
                        "Sid": "AmiDriftTargetRead",
                        "Effect": "Allow",
                        "Action": ["s3:GetObject"],
                        "Resource": (
                            f"arn:aws:s3:::{ami_target_bucket}/{AMI_TARGET_S3_PREFIX}/*"
                        ),
                    }
                )
            if self.allow_ssm_debug:
                runner_statements = [
                    _SSM_MANAGED_INSTANCE_CORE_STATEMENT,
                    _SSM_MESSAGES_STATEMENT,
                    _EC2_MESSAGES_STATEMENT,
                ] + runner_statements
            runner_statements.extend(
                _s3_statements(
                    s3_readwrite_prefixes,
                    "AllowedS3ReadWrite",
                    object_actions=[
                        "s3:GetObject",
                        "s3:GetObjectTagging",
                        "s3:PutObject",
                        "s3:PutObjectTagging",
                        "s3:AbortMultipartUpload",
                        "s3:ListMultipartUploadParts",
                    ],
                    list_actions=[
                        "s3:ListBucket",
                        "s3:ListBucketMultipartUploads",
                        "s3:GetBucketLocation",
                    ],
                )
            )
            runner_statements.extend(
                _s3_statements(
                    s3_readonly_prefixes,
                    "AllowedS3ReadOnly",
                    object_actions=[
                        "s3:GetObject",
                        "s3:GetObjectTagging",
                    ],
                    list_actions=[
                        "s3:ListBucket",
                        "s3:GetBucketLocation",
                    ],
                )
            )
            if allowed_ssm_parameter_resources:
                runner_statements.append(
                    {
                        "Sid": "AllowedSSMParametersRead",
                        "Effect": "Allow",
                        "Action": [
                            "ssm:GetParameter",
                            "ssm:GetParameters",
                        ],
                        "Resource": allowed_ssm_parameter_resources,
                    }
                )
            if allowed_secret_resources:
                runner_statements.append(
                    {
                        "Sid": "AllowedSecretsManagerSecretsRead",
                        "Effect": "Allow",
                        "Action": [
                            "secretsmanager:DescribeSecret",
                            "secretsmanager:GetSecretValue",
                        ],
                        "Resource": allowed_secret_resources,
                    }
                )
            # Extra IAM policy statements appended to RunnerAccess, so a project
            # can grant pool-specific permissions (e.g. a code-review pool's
            # Bedrock access) from its config without editing this shared class.
            extra_iam_statements = self.ext.get("iam_statements", [])
            assert isinstance(extra_iam_statements, list) and all(
                isinstance(stmt, dict) for stmt in extra_iam_statements
            ), "ext['iam_statements'] must be a list of IAM policy statement dicts"
            runner_statements.extend(extra_iam_statements)
            # Log export (opt-in via ext["log_export"] = True / "s3_parquet" /
            # "cidb"): add the destination's IAM via LogExport so it matches the
            # proxy's exactly. The on-box unit is baked into the AMI and
            # tag-activated; this only adds the IAM.
            if self.ext.get("log_export"):
                from .log_export import LogExport, normalize_destinations

                s3_bucket = (
                    (getattr(Settings, "S3_ARTIFACT_BUCKET", "") or "")
                    .strip()
                    .split("/")[0]
                )
                cidb_secret = (
                    getattr(Settings, "SECRET_CI_DB_CONNECTION", "") or ""
                ).strip()
                for dest in normalize_destinations(self.ext.get("log_export")):
                    runner_statements.extend(
                        LogExport(
                            destination=dest,
                            deploy_mode="baked",
                            component=self.name,
                            files=["/var/log/praktika-controller.log"],
                            s3_bucket=s3_bucket,
                            cidb_secret=cidb_secret,
                        ).iam_statements()
                    )
            # CloudWatch agent: scoped inline logs policy instead of the managed
            # CloudWatchAgentServerPolicy (logs:* on Resource "*"). A PR runner
            # executes untrusted code, so it must not be able to forge or truncate
            # another component's log group — notably the S3 proxy's /term audit
            # trail. Scoped to this instance's own groups (controller/system),
            # which excludes the proxy's group.
            runner_statements.extend(iam_scope.cloudwatch_agent_statements())
            self.ec2_role = IAMRole.Config(
                name=f"{self.name}-role",
                trust_service="ec2.amazonaws.com",
                policy_arns=[],
                inline_policies={
                    "RunnerAccess": {
                        "Version": "2012-10-17",
                        "Statement": runner_statements,
                    }
                },
            )
        if self.instance_profile is None:
            self.instance_profile = IAMInstanceProfile.Config(
                name=f"{self.name}-profile",
                role_name=self.ec2_role.name,
            )
        runtime_tags = {
            "praktika_pool": self.name,
            "praktika_role": "job_runner",
            "praktika_queue": queue_name,
            "praktika_asg": asg_name,
            "praktika_scaling": self.scaling,
            "praktika_capacity_reserve": str(self.capacity_reserve),
        }
        ami_target_bucket = (
            (getattr(Settings, "S3_ARTIFACT_BUCKET", "") or "").strip().split("/")[0]
        )
        if ami_target_bucket:
            # Lets the controller read {bucket}/ami-targets/{asg}.json for the
            # AMI-drift self-recycle check without a repo clone (no clone exists at
            # the idle boundary of a reserved, never-worked instance).
            runtime_tags["praktika_artifact_bucket"] = ami_target_bucket
        if self.ext.get("system_logs"):
            # Activates the baked praktika-system-logs streamer at boot so
            # kernel/OOM/systemd-kill evidence is shipped to CloudWatch.
            runtime_tags["praktika_system_logs"] = "1"
        if self.ext.get("host_metrics"):
            # Ships CPU/mem/disk to the CWAgent namespace (dimensioned by
            # instance + pool) so a dead runner's resource curve is queryable
            # next to its log stream. Opt-in: custom metrics are billed per
            # metric and the per-instance dimensions multiply across the fleet.
            runtime_tags["praktika_host_metrics"] = "1"
        if self.ext.get("log_export"):
            # Activates the baked praktika-log-exporter at boot. The tag value is a
            # comma-separated list of destinations ("s3_parquet", "cidb", or both),
            # exported grep-able by instance_id alongside the CloudWatch streams.
            from .log_export import normalize_destinations

            dests = normalize_destinations(self.ext.get("log_export"))
            runtime_tags["praktika_log_export"] = ",".join(dests)
            if "cidb" in dests:
                secret = (
                    getattr(Settings, "SECRET_CI_DB_CONNECTION", "") or ""
                ).strip()
                if secret:
                    runtime_tags["praktika_log_export_cidb_secret"] = secret
        runtime_source = str(self.ext.get("runtime_source", "") or "").strip()
        if runtime_source:
            # Install Praktika at runtime from this path instead of using the
            # version baked into the AMI (see praktika_controller.venv_manager).
            # The pool always runs whatever the source currently points at.
            runtime_tags["praktika_runtime_source"] = runtime_source
        self.launch_template = LaunchTemplate.Config(
            name=launch_template_name,
            image_id=self.ami_id,
            image_builder=self.image_builder,
            instance_type=self.instance_type,
            security_group_ids=self.security_group_ids,
            security_group_names=self.security_group_names,
            vpc_name=self.vpc_name,
            iam_instance_profile_name=self.instance_profile.name,
            set_default_version_to_latest=True,
            user_data=self.user_data,
            root_volume_size_gb=self.volume_size_gb,
            root_volume_type="gp3",
            root_volume_iops=self.volume_iops,
            root_volume_throughput=self.volume_throughput,
            tags=runtime_tags,
            praktika_resource_tag="runner",
        )
        if self.image_builder:
            self.image_builder.launch_templates.append(self.launch_template)
        self.autoscaling_group = AutoScalingGroup.Config(
            name=asg_name,
            vpc_name=self.vpc_name,
            availability_zones=[],
            min_size=0,
            max_size=self.max_size,
            desired_capacity=self.size,
            launch_template_name=launch_template_name,
            launch_template_version="$Default" if self.image_builder else "$Latest",
            tags=runtime_tags,
            praktika_resource_tag="runner",
        )
        # Held below HEARTBEAT_TIMEOUT_S (minus a re-run's startup-to-first-
        # heartbeat cost) so a job whose runner died mid-job is redelivered and
        # re-heartbeats before the orchestrator declares it dead. A live job
        # stays hidden regardless of this base value because the runner's
        # VisibilityHeartbeat re-arms it while the controller lives.
        self.queue = SQSQueue.Config(
            name=queue_name,
            visibility_timeout=600,
            message_retention=86400,
        )
