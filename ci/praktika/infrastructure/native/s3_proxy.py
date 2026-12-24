from dataclasses import dataclass, field
from typing import Any, Dict, List

from praktika.infrastructure.autoscaling_group import AutoScalingGroup
from praktika.infrastructure.iam_instance_profile import IAMInstanceProfile
from praktika.infrastructure.iam_role import IAMRole
from praktika.infrastructure.launch_template import LaunchTemplate

from .configs import S3_PROXY_INSTANCE_PROFILE_NAME, S3_PROXY_ROLE_NAME
from .log_export import CLOUDWATCH, LogExport
from .user_data import s3_proxy_user_data

# Break-glass: Session Manager must reach the box even when the tailnet-facing
# cert/hostname — the proxy's only other ingress — is the thing that's broken.
# Every other praktika EC2 role (orchestrator, runner, cidb) carries this; the
# proxy was the outlier and had it hand-attached during an incident. Codify it.
_SSM_CORE_POLICY = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"


def _ssm_parameter_arn(name: str) -> str:
    value = name.strip()
    if value.startswith("arn:"):
        return value
    return f"arn:aws:ssm:*:*:parameter/{value.lstrip('/')}"


def _bucket_read_arns(buckets: List[str]) -> List[str]:
    arns: List[str] = []
    for bucket in buckets:
        bucket = (bucket or "").strip()
        if not bucket:
            continue
        arns.append(f"arn:aws:s3:::{bucket}")
        arns.append(f"arn:aws:s3:::{bucket}/*")
    return arns


@dataclass
class ProxiedCIDB:
    """One ClickHouse DB to serve read-only over the tailnet via the S3 proxy.

    Served at ``/{path}/`` (query endpoint) and ``/{path}/play`` (ClickHouse play
    UI). The proxy reads ``secret`` (an SSM blob ``{"url","user","password"}``) at
    boot to find the host, and injects a read user on every request:

    - ``user`` set  -> inject that user with no password (e.g. the internal
      ``reader``, which is passwordless by VPC position).
    - ``user`` empty -> inject the blob's own ``user`` + ``password`` (for an
      external DB whose read identity lives in the blob).

    Read vs write is decided by the injected user's ClickHouse grants, not the
    proxy: keep read endpoints on read-only users. A blob whose user has INSERT
    grants turns the endpoint into a passwordless *write* surface over the
    tailnet — opt in deliberately (e.g. a dedicated external writer).
    """

    path: str
    secret: str
    user: str = ""
    # False: served on the tailnet (tailscale serve :443) — for read endpoints.
    # True: served ONLY on the VPC-internal listener (bound to the private IP,
    # SG-restricted to the shared VPC SG), never via tailscale — for a write
    # endpoint, so only in-VPC runners can reach it, not tailnet users.
    internal: bool = False


@dataclass
class S3Proxy:
    # Expose the endpoint config as Components.S3Proxy.CIDB(...) for projects.
    CIDB = ProxiedCIDB

    """A self-healing Tailscale reverse proxy that serves the project's PRIVATE
    S3 report buckets to tailnet users, read-only.

    Shape: a single-instance AutoScalingGroup (min=max=desired=1) so a dead node
    is replaced automatically, plus the LaunchTemplate, IAM role, and instance
    profile it needs. All are created at construction time and registered into
    CloudInfrastructure.Config automatically via its ``s3_proxy`` field.

    Data path (see s3_proxy_user_data.sh)::

        Tailscale user --[tailnet]--> Caddy (:443 TLS, :8080 HTTP, GET/HEAD only)
                                        --> signer.py (SigV4, EC2 instance role)
                                        --> S3 (buckets stay fully private)

    The buckets keep ``public=False``: the proxy reads them with the EC2
    instance role (SigV4-signed by a local signing sidecar), so no anonymous
    access or bucket-policy change is required. The instance role is granted
    read-only S3 on exactly ``proxied_buckets`` — when left empty,
    CloudInfrastructure fills it with every project ``Storage`` bucket.

    Tailnet join is credential-free at rest: the node mints an ephemeral,
    tagged auth key at boot from a Tailscale OAuth client stored in SSM
    (``tailscale_oauth_client_id_ssm`` / ``tailscale_oauth_client_secret_ssm``,
    created out of band). The node registers under ``hostname``, so its report
    URL is the stable ``https://{hostname}.<tailnet>.ts.net/{bucket}/{key}``.

    Example::

        s3_proxy = S3Proxy(
            hostname="my-project-ci-reports",
            tailscale_tag="tag:ci-s3-proxy",
        )
    """

    name: str = "s3-proxy"
    instance_type: str = "t4g.micro"
    vpc_name: str = ""
    ami_id: str = ""  # resolved at deploy time via SSM if empty
    # Tailscale node hostname; defaults to `name`. Must be unique on the
    # tailnet, so project scaffolding sets it to "{slug}-ci-reports".
    hostname: str = ""
    # Tailnet DNS suffix (e.g. "tail983ac.ts.net"), fixed per Tailscale org.
    # Combined with `hostname` it yields the stable report FQDN
    # `{hostname}.{tailnet}`. Optional for deploy (the node discovers its own
    # FQDN at boot), but required by `--verify` to smoke-test the served URL.
    tailnet: str = ""
    tailscale_tag: str = "tag:ci-s3-proxy"
    tailscale_oauth_client_id_ssm: str = "/praktika/tailscale/oauth-client-id"
    tailscale_oauth_client_secret_ssm: str = "/praktika/tailscale/oauth-client-secret"
    # Buckets to serve. Empty => filled with every project Storage bucket by
    # CloudInfrastructure (after project namespacing) via set_proxied_buckets().
    proxied_buckets: List[str] = field(default_factory=list)
    # Key prefixes the proxy will allow a ListObjectsV2 over (object GET/HEAD is
    # always served; listing is otherwise refused). Defaults to the component-logs
    # and ci-results datalakes so the tailnet can glob them with clickhouse-local
    # / chDB, no AWS login — while reports/, PRs/ and the rest of each private
    # bucket stay unlistable. Set to [] to keep the proxy object-only.
    # (ci-results/ is where the result_export `s3_parquet` backend drops rows.)
    list_prefixes: List[str] = field(
        default_factory=lambda: ["component-logs/", "ci-results/"]
    )
    # Global cap on concurrent live-debug shell sessions the jump host (ttyd)
    # will serve at once, across all runners/users. The N+1th browser connection
    # is refused. 0 == unlimited.
    max_debug_sessions: int = 5
    # ClickHouse DBs to serve over the tailnet (see ProxiedCIDB). Each becomes a
    # /{path}/ query endpoint + /{path}/play UI, no AWS/ClickHouse login. Entries
    # with internal=True are served only on the VPC-internal listener below.
    proxied_cidbs: List[ProxiedCIDB] = field(default_factory=list)
    # TCP port of the VPC-internal Caddy listener (bound to the instance's private
    # IP, SG-restricted) that serves the internal=True CIDB routes. Only used when
    # at least one proxied CIDB is internal.
    internal_cidb_port: int = 9009
    # What the node pip-installs at boot so the signer and the live-debug wrapper
    # can run as modules (no inlining). Passed verbatim to `pip install`, so it
    # accepts any install spec:
    #   - an https wheel URL (default below): the version-less "head" S3 alias
    #     that every merge publishes, so the proxy tracks main like the runners
    #     do; swap for the "latest" release alias or a pinned
    #     ".../praktika-<ver>-py3-none-any.whl" URL for reproducibility;
    #   - a PyPI requirement, e.g. "praktika==1.2.3" (or "praktika" for latest),
    #     once praktika is published to PyPI.
    praktika_wheel: str = (
        "https://praktika-artifacts-eu-north-1.s3.amazonaws.com"
        "/packages/head/praktika-0.0.0-py3-none-any.whl"
    )
    # Where the Caddy access log (the per-user /term audit trail) ships, via a
    # pluggable LogExport (see log_export.py). The default destination `s3_parquet`
    # parses it with chDB and writes Parquet into the project artifact bucket, so
    # it is SQL-queryable with the same engine as the CI DB / PNA. Set
    # `log_destination="cloudwatch"` (or set `cloudwatch_log_group` directly) to keep
    # the durable CloudWatch audit trail instead. One of "", s3_parquet,
    # cloudwatch, none; "" => auto (cloudwatch iff cloudwatch_log_group is set,
    # else s3_parquet).
    log_destination: str = ""
    # CloudWatch log group for the `cloudwatch` destination. Left empty with
    # log_destination="cloudwatch": CloudInfrastructure derives
    # "/{project}/praktika-s3-proxy" during namespacing (mirroring the
    # controller's "/{project}/praktika-controller").
    cloudwatch_log_group: str = ""
    # Artifact bucket + key prefix the datalake destination writes Parquet to. Empty
    # bucket => CloudInfrastructure fills it with the project's primary storage
    # during namespacing (the proxy already reads it).
    s3_bucket: str = ""
    s3_prefix: str = "component-logs"
    security_group_ids: List[str] = field(default_factory=list)
    security_group_names: List[str] = field(default_factory=list)
    volume_size_gb: int = 20
    region: str = ""
    ext: Dict[str, Any] = field(default_factory=dict)

    ec2_role: IAMRole.Config = field(init=False)
    instance_profile: IAMInstanceProfile.Config = field(init=False)
    launch_template: LaunchTemplate.Config = field(init=False)
    autoscaling_group: AutoScalingGroup.Config = field(init=False)
    log_export: LogExport = field(init=False)

    def __post_init__(self):
        if not self.hostname:
            self.hostname = self.name
        if (
            self.vpc_name
            and not self.security_group_ids
            and not self.security_group_names
        ):
            self.security_group_names = [f"{self.vpc_name}-sg"]

        # Managed-policy ARNs are set in _refresh(): AmazonSSMManagedInstanceCore
        # (break-glass, always) plus whatever the log sink needs (e.g.
        # CloudWatchAgentServerPolicy only when the cloudwatch destination is in
        # use); the datalake destination needs no managed policy, just the inline
        # s3:PutObject statement _refresh() adds.
        self.ec2_role = IAMRole.Config(
            name=S3_PROXY_ROLE_NAME,
            trust_service="ec2.amazonaws.com",
            policy_arns=[],
            inline_policies={},
        )
        self.instance_profile = IAMInstanceProfile.Config(
            name=S3_PROXY_INSTANCE_PROFILE_NAME,
            role_name=self.ec2_role.name,
        )
        self.launch_template = LaunchTemplate.Config(
            name=f"{self.name}-lt",
            image_id=self.ami_id,
            instance_type=self.instance_type,
            security_group_ids=self.security_group_ids,
            security_group_names=self.security_group_names,
            vpc_name=self.vpc_name,
            iam_instance_profile_name=self.instance_profile.name,
            set_default_version_to_latest=True,
            user_data="",  # rendered by _refresh() below
            root_volume_size_gb=self.volume_size_gb,
            root_volume_type="gp3",
            tags={"praktika_role": "s3_proxy"},
            praktika_resource_tag="s3-proxy",
        )
        self.autoscaling_group = AutoScalingGroup.Config(
            name=self.name,
            vpc_name=self.vpc_name,
            availability_zones=[],
            min_size=1,
            max_size=1,
            desired_capacity=1,
            launch_template_name=self.launch_template.name,
            launch_template_version="$Latest",
            tags={"praktika_role": "s3_proxy"},
            praktika_resource_tag="s3-proxy",
        )
        self._refresh()

    def _refresh(self):
        """(Re)derive the S3 IAM statement and user_data from the current
        hostname + proxied_buckets. Called at construction and again by
        CloudInfrastructure after project namespacing resolves both."""
        statements = [
            {
                "Sid": "ReadTailscaleOAuthClient",
                "Effect": "Allow",
                "Action": ["ssm:GetParameter", "ssm:GetParameters"],
                "Resource": [
                    _ssm_parameter_arn(self.tailscale_oauth_client_id_ssm),
                    _ssm_parameter_arn(self.tailscale_oauth_client_secret_ssm),
                ],
            }
        ]
        cidb_secret_arns = [
            _ssm_parameter_arn(c.secret) for c in self.proxied_cidbs if c.secret
        ]
        if cidb_secret_arns:
            # Read each proxied CIDB's connection blob at boot to resolve the
            # /{path} route's upstream host (and, for external DBs, the read
            # identity to inject).
            statements.append(
                {
                    "Sid": "ReadCIDBConnections",
                    "Effect": "Allow",
                    "Action": ["ssm:GetParameter"],
                    "Resource": cidb_secret_arns,
                }
            )
        bucket_arns = _bucket_read_arns(self.proxied_buckets)
        if bucket_arns:
            statements.append(
                {
                    "Sid": "ReadProxiedBuckets",
                    "Effect": "Allow",
                    "Action": [
                        "s3:GetObject",
                        "s3:GetObjectTagging",
                        "s3:ListBucket",
                        "s3:GetBucketLocation",
                    ],
                    "Resource": bucket_arns,
                }
            )
        # Live job debug (jump host): the proxy describes a target instance to
        # verify it is a running job runner, then pushes an ephemeral SSH key to
        # it via EC2 Instance Connect. SendSSHPublicKey is tag-scoped so the
        # proxy cannot key itself, the CIDB, or any non-runner instance.
        statements.append(
            {
                "Sid": "DescribeRunnerInstances",
                "Effect": "Allow",
                "Action": ["ec2:DescribeInstances"],  # only supports Resource "*"
                "Resource": "*",
            }
        )
        statements.append(
            {
                "Sid": "SendSSHKeyToRunners",
                "Effect": "Allow",
                "Action": ["ec2-instance-connect:SendSSHPublicKey"],
                "Resource": "arn:aws:ec2:*:*:instance/*",
                "Condition": {
                    "StringEquals": {"ec2:ResourceTag/praktika_role": "job_runner"}
                },
            }
        )
        # Log shipping: the sink contributes its own IAM (managed policy for the
        # cloudwatch destination, inline s3:PutObject for the datalake destination) and
        # the boot block that installs + starts the shipper.
        self.log_export = self._build_log_export()
        statements.extend(self.log_export.iam_statements())
        # SSM break-glass is always attached; the log sink's managed policies
        # (e.g. CloudWatchAgentServerPolicy for the cloudwatch destination) are
        # added on top, de-duplicated so the cloudwatch path doesn't double it.
        self.ec2_role.policy_arns = [_SSM_CORE_POLICY] + [
            arn
            for arn in self.log_export.managed_policy_arns()
            if arn != _SSM_CORE_POLICY
        ]
        self.ec2_role.inline_policies = {
            "S3ProxyAccess": {
                "Version": "2012-10-17",
                "Statement": statements,
            }
        }
        log_export_block = (
            self.log_export.user_data_block(python_bin="/usr/bin/python3.13")
            if self.log_export.is_ready()
            else ""
        )
        self.launch_template.user_data = s3_proxy_user_data(
            hostname=self.hostname,
            tailscale_tag=self.tailscale_tag,
            oauth_client_id_ssm=self.tailscale_oauth_client_id_ssm,
            oauth_client_secret_ssm=self.tailscale_oauth_client_secret_ssm,
            proxied_buckets=self.proxied_buckets,
            praktika_wheel=self.praktika_wheel,
            log_export_block=log_export_block,
            list_prefixes=self.list_prefixes,
            max_debug_sessions=self.max_debug_sessions,
            proxied_cidbs=[
                (c.path, c.secret, c.user, c.internal) for c in self.proxied_cidbs
            ],
            internal_cidb_port=self.internal_cidb_port,
        )

    def _build_log_export(self) -> LogExport:
        """Resolve the LogExport from the component's logging config. Backend
        selection: explicit `log_destination` wins; otherwise `cloudwatch` by default
        (the proxy's Caddy access log carries Tailscale user identity + the URIs
        they hit, so it stays on the durable, private CloudWatch trail unless a
        project explicitly opts into `s3_parquet` with a `s3_bucket` —
        ideally a private one, since the artifact bucket may be public-read)."""
        if self.log_destination:
            destination = self.log_destination
        else:
            destination = CLOUDWATCH
        return LogExport(
            destination=destination,
            component="s3-proxy",
            # The per-user /term audit trail Caddy writes (see Caddyfile).
            files=["/var/log/caddy/access.log"],
            s3_bucket=self.s3_bucket,
            s3_prefix=self.s3_prefix,
            s3_region=self.region,
            cloudwatch_log_group=self.cloudwatch_log_group,
        )

    def set_proxied_buckets(self, buckets: List[str]):
        """Set the served buckets (post-namespacing) and re-derive the IAM
        policy + user_data. No-op if the caller passes an empty list."""
        cleaned = [b for b in (buckets or []) if b and b.strip()]
        if not cleaned:
            return
        self.proxied_buckets = cleaned
        self._refresh()

    def report_fqdn(self) -> str:
        """The stable tailnet FQDN reports are served at, or "" if `tailnet`
        is not configured. Reports live at ``https://{report_fqdn}/{bucket}/{key}``."""
        if not self.hostname or not self.tailnet:
            return ""
        return f"{self.hostname}.{self.tailnet.strip().lstrip('.')}"

    def deploy(self):
        """Authorize proxy -> runner SSH on tcp/22. The IAM role/profile, launch
        template and ASG deploy through the standard CloudInfrastructure passes;
        this owns the one thing specific to the live-debug jump host that those
        passes don't cover: an ingress rule letting the proxy reach runners on
        port 22 over the shared VPC.

        Minimal-change approach (mirrors DockerProxy.deploy): a self-referencing
        rule on the shared ``{vpc}-sg`` (source = same SG). It works because the
        proxy and the runners share that SG; it slightly over-grants (also allows
        runner<->runner:22 inside the CI VPC). A dedicated proxy SG would be
        tighter but churns more infra. Idempotent."""
        from .._utils import aws_client
        from ..vpc import VPC

        if not self.region:
            raise ValueError("S3Proxy.region is not set")

        lookup = VPC.Lookup(name=self.vpc_name, region=self.region)
        sg_ids = list(self.security_group_ids)
        sg_ids.extend(lookup.resolve_security_group_ids(self.security_group_names))
        if not sg_ids:
            raise ValueError("S3Proxy has no resolvable security groups")

        # tcp/22 for the proxy->runner SSH jump; the internal CIDB write port
        # (when any internal CIDB is configured) so in-VPC runners can reach the
        # VPC-internal listener. Both are self-referencing on the shared SG, so
        # they never open anything to the tailnet.
        ports = [22]
        if any(c.internal for c in self.proxied_cidbs):
            ports.append(self.internal_cidb_port)
        ec2 = aws_client("ec2", self.region, "s3-proxy")
        for sg_id in sg_ids:
            for port in ports:
                try:
                    ec2.authorize_security_group_ingress(
                        GroupId=sg_id,
                        IpPermissions=[
                            {
                                "IpProtocol": "tcp",
                                "FromPort": port,
                                "ToPort": port,
                                "UserIdGroupPairs": [{"GroupId": sg_id}],
                            }
                        ],
                    )
                    print(f"Authorized tcp/{port} on {sg_id} from {sg_id}")
                except ec2.exceptions.ClientError as e:
                    if "InvalidPermission.Duplicate" in str(e):
                        print(f"Ingress tcp/{port} on {sg_id} already present")
                    else:
                        raise
