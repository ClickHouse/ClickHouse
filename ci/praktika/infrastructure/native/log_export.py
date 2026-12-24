"""Pluggable log shipping for native infrastructure components.

A ``LogExport`` is the single seam every native component (``S3Proxy``,
``DockerProxy``, ...) embeds to get its logs off the box. The component is
destination-agnostic: at user_data-render time it asks the sink for three things —

  * ``managed_policy_arns()`` — AWS-managed policies the destination needs on the
    EC2 role (e.g. ``CloudWatchAgentServerPolicy``),
  * ``iam_statements()``     — inline policy fragments (e.g. ``s3:PutObject`` on
    the datalake prefix),
  * ``user_data_block()``    — the bash spliced into the boot script that
    installs + starts whatever ships the logs,

and the ``destination`` field selects *which tool* does the shipping. Swapping the
tool (chDB datalake <-> CloudWatch agent) is a one-field change that never
touches the component.

Backends:

  * ``s3_parquet`` (default) — an on-box shipper (``log_exporter`` module, run
    from the same praktika wheel the component already installs) parses log
    lines with chDB and writes partitioned Parquet into the project artifact
    bucket, so component logs become SQL-queryable with the same engine PNA uses
    (``docs/proposals/native-analytics.md``) and joinable with the CI DB.
  * ``cloudwatch`` — the ``amazon-cloudwatch-agent`` file tailer. Durable, zero
    new runtime code, and the SSM break-glass companion the S3-proxy hardening
    notes recommend. This is the behavior S3Proxy shipped before the sink.
  * ``none`` — ship nothing.

Known limitations (documented rather than coded around):
  * The datalake shipper is best-effort (per-source byte offset): a retry re-ships
    a window (duplicates), and the offset can drop a little around log rotation.
    Fine for logs — dedupe/accept gaps at query time. The terminating-instance
    window (a short-lived box's last run never ships because it self-terminates
    between timer ticks) is closed from two sides: praktika-controller runs a
    synchronous flush on its teardown path (``common.flush_component_logs``), and a
    baked shutdown-ordered unit (below / in the image recipe) ships one more window
    on OS shutdown. The controller flush is the authoritative path (it runs while
    everything is live); the shutdown unit is a deliberately simple best-effort
    backstop — it is NOT ordered against each log producer's own teardown, so an
    external OS shutdown can still miss records a producer writes while it is
    gracefully stopping, and a hard kill with no OS shutdown loses the whole
    window. Ordering the backstop against every producer would couple it to
    per-pool unit names for a drain-tail on a path that is best-effort by design;
    CloudWatch / console output remain the break-glass for both cases.
  * One Parquet object per source per flush => small-file growth. Fine for glob
    reads for months; raise ``flush_interval_sec`` or add a compaction timer
    later if the object count becomes a problem.
  * The ``cloudwatch`` destination tails ``files`` only (what the proxies emit);
    ``journald_units`` is supported by the ``s3_parquet`` destination only.
  * The datalake lands in the project artifact bucket, which may be public-read;
    the grant is scoped to each component's own ``component=<c>/`` prefix, and
    keys are unguessable, but logs are world-retrievable by exact key there. Point
    ``s3_bucket`` at a private bucket if a project needs them closed.
"""

from dataclasses import dataclass, field
from typing import List

# Backend identifiers. Keep these as plain strings (not an enum) so a project
# config can set `destination="cloudwatch"` without importing this module.
S3_PARQUET = "s3_parquet"
CLOUDWATCH = "cloudwatch"
CIDB = "cidb"
NONE = "none"

_DESTINATIONS = (S3_PARQUET, CLOUDWATCH, CIDB, NONE)


def _ssm_parameter_arn(name: str) -> str:
    value = (name or "").strip()
    if value.startswith("arn:"):
        return value
    return f"arn:aws:ssm:*:*:parameter/{value.lstrip('/')}"


def normalize_destinations(value) -> List[str]:
    """Normalize an ``ext["log_export"]`` value to a list of destination strings.
    Accepts ``True`` (-> ["s3_parquet"]), a string ("cidb"), or a list
    (["s3_parquet", "cidb"] to export to both)."""
    if not value:
        return []
    items = value if isinstance(value, (list, tuple)) else [value]
    return [S3_PARQUET if i is True else str(i) for i in items if i]

def _sh_single_quote(value: str) -> str:
    """Single-quote a value for safe interpolation into the bash we emit."""
    return "'" + str(value).replace("'", "'\"'\"'") + "'"


def _datalake_write_arns(bucket: str, prefix: str, component: str) -> List[str]:
    bucket = (bucket or "").strip()
    if not bucket:
        return []
    # Scope the grant to this component's own partition
    # (component-logs/component=<c>/*), so an untrusted pool can only write its
    # own namespace — not forge records under another component/trust tier.
    segs = [s for s in [(prefix or "").strip("/"), f"component={component}" if component else ""] if s]
    key_glob = "/".join(segs + ["*"])
    return [f"arn:aws:s3:::{bucket}/{key_glob}"]


@dataclass
class LogExport:
    # Which tool ships the logs. One of _DESTINATIONS.
    destination: str = S3_PARQUET
    # Logical component name -> parquet partition / CW stream suffix / S3 key seg.
    component: str = ""

    # What to collect.
    files: List[str] = field(default_factory=list)            # log file paths
    journald_units: List[str] = field(default_factory=list)   # systemd unit names

    # --- s3_parquet destination ---
    # Artifact bucket the Parquet/gzip objects land in. Left empty: filled by
    # CloudInfrastructure during namespacing from the project's primary storage.
    s3_bucket: str = ""
    s3_prefix: str = "component-logs"
    # S3 region of s3_bucket. Empty => the shipper uses the instance region.
    s3_region: str = ""
    # systemd timer cadence for the shipper.
    flush_interval_sec: int = 60
    # Runtime writer tool inside the shipper (chdb today; the seam leaves room
    # for a pyarrow/duckdb writer without changing the provisioning side).
    writer: str = "chdb"
    # How the shipper reaches the box:
    #   "boot_install" (default) — the component pip-installs the wheel + chdb at
    #     boot and user_data_block() renders the full install+unit block. Right for
    #     single pip-at-boot components like S3Proxy/DockerProxy.
    #   "baked" — the shipper + chdb are already in the AMI (base venv) and a baked
    #     systemd unit is tag-activated at boot. user_data_block() renders nothing;
    #     the component only contributes iam_statements(). Right for the runner
    #     fleet, where per-boot pip-installing chdb across churn would be wasteful.
    deploy_mode: str = "boot_install"

    # --- cloudwatch destination ---
    # Log group the files ship to. The role's scoped inline logs policy (see
    # iam_statements) creates the group/stream on first write.
    cloudwatch_log_group: str = ""
    retention_in_days: int = 90

    # --- cidb destination ---
    # SSM parameter name holding the CIDB ClickHouse connection blob
    # ({"url": "http://ip:8123", "user": .., "password": ..}); the exporter reads
    # it and HTTP-inserts JSONEachRow rows into cidb_table. Logs land next to the
    # `checks` table in the same ClickHouse. Runners already have this secret
    # granted + SG access to the cluster.
    cidb_secret: str = ""
    cidb_database: str = "default"
    cidb_table: str = "component_logs"

    def validate(self) -> None:
        if self.destination not in _DESTINATIONS:
            raise ValueError(
                f"LogExport.destination={self.destination!r} is not one of {_DESTINATIONS}"
            )
        if self.destination == NONE:
            return
        if not self.component:
            raise ValueError("LogExport.component is required for an active sink")
        if not self.files and not self.journald_units:
            raise ValueError(
                "LogExport has nothing to collect (set files and/or journald_units)"
            )
        if self.destination == CLOUDWATCH and self.journald_units:
            raise ValueError(
                "LogExport.cloudwatch destination tails files only; "
                "journald_units needs the s3_parquet destination"
            )
        if self.destination == CLOUDWATCH and not self.cloudwatch_log_group:
            raise ValueError("LogExport.cloudwatch destination needs cloudwatch_log_group")
        if self.destination == S3_PARQUET and not self.s3_bucket:
            raise ValueError("LogExport.s3_parquet destination needs s3_bucket")
        if self.destination == CIDB and not self.cidb_secret:
            raise ValueError("LogExport.cidb destination needs cidb_secret")

    def is_active(self) -> bool:
        return self.destination not in ("", NONE)

    def is_ready(self) -> bool:
        """True once the sink has everything it needs to render (its destination
        is resolved). Components call this to defer rendering until namespacing
        fills the datalake bucket / log group, mirroring proxied_buckets."""
        if not self.is_active():
            return False
        if self.destination == CLOUDWATCH:
            return bool(self.cloudwatch_log_group)
        if self.destination == S3_PARQUET:
            return bool(self.s3_bucket)
        if self.destination == CIDB:
            return bool(self.cidb_secret)
        return True

    # --- what the component asks for ---------------------------------------

    def managed_policy_arns(self) -> List[str]:
        # No managed CloudWatchAgentServerPolicy: it grants logs:* on Resource
        # "*", letting this role write (or shorten the retention of) any log
        # group in the account. The cloudwatch destination instead carries a
        # scoped inline logs policy (see iam_statements) limited to its own
        # group, so a component's audit trail stays write-isolated.
        return []

    def _cloudwatch_log_group_arns(self) -> List[str]:
        # Use the configured name verbatim — it is interpolated as-is into the
        # agent's log_group_name (see _cloudwatch_block), so the policy ARN must
        # match it exactly. Stripping a trailing "/" (valid in a group name)
        # would deny writes to an otherwise-working group.
        group = self.cloudwatch_log_group or ""
        if not group.strip():
            return []
        base = f"arn:aws:logs:*:*:log-group:{group}"
        return [base, f"{base}:*"]

    def iam_statements(self) -> List[dict]:
        if self.destination == CLOUDWATCH:
            arns = self._cloudwatch_log_group_arns()
            if arns:
                return [
                    {
                        "Sid": "ExportComponentLogsCloudWatch",
                        "Effect": "Allow",
                        "Action": [
                            "logs:CreateLogGroup",
                            "logs:CreateLogStream",
                            "logs:PutLogEvents",
                            "logs:PutRetentionPolicy",
                            "logs:DescribeLogStreams",
                        ],
                        "Resource": arns,
                    }
                ]
        if self.destination == S3_PARQUET:
            arns = _datalake_write_arns(
                self.s3_bucket, self.s3_prefix, self.component
            )
            if arns:
                return [
                    {
                        "Sid": "ExportComponentLogs",
                        "Effect": "Allow",
                        "Action": ["s3:PutObject"],
                        "Resource": arns,
                    }
                ]
        if self.destination == CIDB and self.cidb_secret:
            return [
                {
                    "Sid": "ExportComponentLogsCIDBSecret",
                    "Effect": "Allow",
                    "Action": ["ssm:GetParameter"],
                    "Resource": [_ssm_parameter_arn(self.cidb_secret)],
                }
            ]
        return []

    def user_data_block(self, python_bin: str = "/usr/bin/python3", region_var: str = "$REGION") -> str:
        """Bash spliced into the component boot script. ``python_bin`` is the
        interpreter the component already installed the praktika wheel into;
        ``region_var`` is the shell variable the script resolved the instance
        region into (expanded at boot, not here)."""
        self.validate()
        # Baked deploy: the unit + chdb live in the AMI and are tag-activated at
        # boot by the image's configure script, so there is nothing to splice into
        # user_data. The component still contributes iam_statements().
        if self.deploy_mode == "baked":
            return ""
        if self.destination == CLOUDWATCH:
            return self._cloudwatch_block(region_var)
        if self.destination == S3_PARQUET:
            return self._chdb_block(python_bin, region_var)
        if self.destination == CIDB:
            return self._cidb_block(python_bin, region_var)
        return ""

    # --- destination renderers --------------------------------------------------

    def _cloudwatch_block(self, region_var: str) -> str:
        collect = ",\n".join(
            "\t\t\t\t\t\t{\n"
            f'\t\t\t\t\t\t\t"file_path": "{path}",\n'
            f'\t\t\t\t\t\t\t"log_group_name": "{self.cloudwatch_log_group}",\n'
            '\t\t\t\t\t\t\t"log_stream_name": "{instance_id}",\n'
            f'\t\t\t\t\t\t\t"retention_in_days": {int(self.retention_in_days)}\n'
            "\t\t\t\t\t\t}"
            for path in self.files
        )
        return (
            "# --- Ship logs to CloudWatch via the instance role "
            "(scoped inline logs policy; see LogExport.iam_statements) ---\n"
            "dnf install -y amazon-cloudwatch-agent\n"
            "cat > /etc/praktika-cw-agent.json <<CWCFG\n"
            "{\n"
            f'\t"agent": {{ "region": "{region_var}" }},\n'
            '\t"logs": {\n'
            '\t\t"logs_collected": {\n'
            '\t\t\t"files": {\n'
            '\t\t\t\t"collect_list": [\n'
            f"{collect}\n"
            "\t\t\t\t]\n"
            "\t\t\t}\n"
            "\t\t}\n"
            "\t}\n"
            "}\n"
            "CWCFG\n"
            "/opt/aws/amazon-cloudwatch-agent/bin/amazon-cloudwatch-agent-ctl "
            "-a fetch-config -m ec2 -c file:/etc/praktika-cw-agent.json -s\n"
        )

    def _shipper_source_args(self) -> str:
        parts = []
        for path in self.files:
            parts.append(f"--file {_sh_single_quote(path)}")
        for unit in self.journald_units:
            parts.append(f"--unit {_sh_single_quote(unit)}")
        return " ".join(parts)

    def _shutdown_flush_unit(self, exec_start: str, region_var: str) -> str:
        """Render a systemd unit that ships one final log window at shutdown.

        The timer-driven oneshot leaves a gap: a box that terminates between
        ticks loses its last (<= ``flush_interval_sec``) window, which for a short
        run is the whole run plus any closing traceback. The praktika-controller's
        own teardown flushes synchronously for the normal run -> self-terminate
        path; this unit is the backstop for a box that goes down WITHOUT running
        that path (crash-exit, external scale-in, a spot interruption that still
        runs an OS shutdown). It stays "active" after boot (``RemainAfterExit``)
        and runs the shipper on its ``ExecStop`` during the shutdown transition,
        ordered before the network is torn down. Best-effort: a hard kill with no
        OS shutdown still loses the window -- CloudWatch / console output remain
        the break-glass there.

        ``exec_start`` is the shipper command the timer service already runs; the
        shutdown unit reuses it verbatim (same ``--state-dir`` byte offsets, so it
        ships only the bytes the last tick missed).
        """
        return (
            "cat > /etc/systemd/system/praktika-log-exporter-shutdown.service "
            "<<UNIT\n"
            "[Unit]\n"
            "Description=praktika component log shipper (final flush at shutdown)\n"
            "DefaultDependencies=no\n"
            "After=network-online.target\n"
            "Wants=network-online.target\n"
            "Before=shutdown.target\n"
            "Conflicts=shutdown.target\n"
            "[Service]\n"
            "Type=oneshot\n"
            "RemainAfterExit=yes\n"
            f"Environment=AWS_DEFAULT_REGION={region_var}\n"
            "ExecStart=/bin/true\n"
            f"ExecStop={exec_start}\n"
            "TimeoutStopSec=25s\n"
            "[Install]\n"
            "WantedBy=multi-user.target\n"
            "UNIT\n"
        )

    def _chdb_block(self, python_bin: str, region_var: str) -> str:
        region_arg = (
            f"--region {_sh_single_quote(self.s3_region)} "
            if self.s3_region
            else ""
        )
        n = int(self.flush_interval_sec)
        exec_start = (
            f"{python_bin} -m praktika.infrastructure.native.log_exporter "
            f"--component {_sh_single_quote(self.component)} "
            f"--bucket {_sh_single_quote(self.s3_bucket)} "
            f"--prefix {_sh_single_quote(self.s3_prefix)} "
            f"{region_arg}"
            f"--writer {_sh_single_quote(self.writer)} "
            "--state-dir /var/lib/praktika-log-exporter "
            f"{self._shipper_source_args()}"
        )
        # Unquoted heredocs so ${REGION} (region_var) expands at boot. The unit
        # bodies contain no other '$', so nothing else is at risk of expansion.
        return (
            "# --- Component log shipping: parse with chDB, write Parquet to the "
            "datalake (S3) ---\n"
            "# Runs the log_exporter module from the same praktika wheel as the "
            "signer, on a timer.\n"
            f"{python_bin} -m pip install --quiet {_sh_single_quote(self.writer)}\n"
            "install -d /var/lib/praktika-log-exporter\n"
            "cat > /etc/systemd/system/praktika-log-exporter.service <<UNIT\n"
            "[Unit]\n"
            "Description=praktika component log shipper (chDB -> datalake Parquet on S3)\n"
            "After=network-online.target\n"
            "Wants=network-online.target\n"
            "[Service]\n"
            "Type=oneshot\n"
            f"Environment=AWS_DEFAULT_REGION={region_var}\n"
            f"ExecStart={exec_start}\n"
            "UNIT\n"
            "cat > /etc/systemd/system/praktika-log-exporter.timer <<UNIT\n"
            "[Unit]\n"
            f"Description=run praktika log shipper every {n}s\n"
            "[Timer]\n"
            f"OnBootSec={n}s\n"
            f"OnUnitActiveSec={n}s\n"
            "AccuracySec=5s\n"
            "[Install]\n"
            "WantedBy=timers.target\n"
            "UNIT\n"
            + self._shutdown_flush_unit(exec_start, region_var)
            + "systemctl daemon-reload\n"
            "systemctl enable --now praktika-log-exporter.timer\n"
            "systemctl enable --now praktika-log-exporter-shutdown.service\n"
        )

    def _cidb_block(self, python_bin: str, region_var: str) -> str:
        # Insert into the CIDB ClickHouse cluster over HTTP (no chDB needed; the
        # exporter uses urllib + boto3 from the installed wheel).
        region_arg = (
            f"--region {_sh_single_quote(self.s3_region)} " if self.s3_region else ""
        )
        n = int(self.flush_interval_sec)
        exec_start = (
            f"{python_bin} -m praktika.infrastructure.native.log_exporter "
            f"--component {_sh_single_quote(self.component)} "
            "--destinations cidb "
            f"--cidb-secret {_sh_single_quote(self.cidb_secret)} "
            f"--cidb-database {_sh_single_quote(self.cidb_database)} "
            f"--cidb-table {_sh_single_quote(self.cidb_table)} "
            f"{region_arg}"
            "--state-dir /var/lib/praktika-log-exporter "
            f"{self._shipper_source_args()}"
        )
        return (
            "# --- Component log export: insert into the CIDB ClickHouse cluster ---\n"
            "install -d /var/lib/praktika-log-exporter\n"
            "cat > /etc/systemd/system/praktika-log-exporter.service <<UNIT\n"
            "[Unit]\n"
            "Description=praktika component log exporter (-> CIDB ClickHouse)\n"
            "After=network-online.target\n"
            "Wants=network-online.target\n"
            "[Service]\n"
            "Type=oneshot\n"
            f"Environment=AWS_DEFAULT_REGION={region_var}\n"
            f"ExecStart={exec_start}\n"
            "UNIT\n"
            "cat > /etc/systemd/system/praktika-log-exporter.timer <<UNIT\n"
            "[Unit]\n"
            f"Description=run praktika log exporter every {n}s\n"
            "[Timer]\n"
            f"OnBootSec={n}s\n"
            f"OnUnitActiveSec={n}s\n"
            "AccuracySec=5s\n"
            "[Install]\n"
            "WantedBy=timers.target\n"
            "UNIT\n"
            + self._shutdown_flush_unit(exec_start, region_var)
            + "systemctl daemon-reload\n"
            "systemctl enable --now praktika-log-exporter.timer\n"
            "systemctl enable --now praktika-log-exporter-shutdown.service\n"
        )
