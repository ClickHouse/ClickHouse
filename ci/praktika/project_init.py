from __future__ import annotations

import dataclasses
import configparser
import os
import re
import subprocess
import sys
import textwrap
from pathlib import Path
from typing import Dict, List, Optional, Set

from .interactive import UserPrompt
from .version import current_praktika_version, release_version


PRAKTIKA_MARKERS = {
    "settings": Path("ci/settings/settings.py"),
    "workflows": Path("ci/workflows"),
    "infrastructure": Path("ci/infrastructure/projects.py"),
}

# The runner-image recipe (OS packages, controller runtime + systemd service,
# image tests) is scaffolded into the project as this module -- project-owned,
# not hidden inside praktika -- from the static template resource below.
IMAGE_BUILDER_MODULE = Path("ci/infrastructure/image_builder.py")
_IMAGE_BUILDER_TEMPLATE = (
    Path(__file__).parent / "_templates" / "project_image_builder.py.tmpl"
)


@dataclasses.dataclass
class InitAnswers:
    project_name: str
    main_branch: str
    aws_region: str
    availability_zone: str
    aws_account_id: str
    aws_profile: str
    is_oss: bool = False
    image_base: str = "awslinux"
    enable_ai_capabilities: bool = False
    enable_s3_proxy: bool = False

    @property
    def project_slug(self) -> str:
        # The slug prefixes every AWS resource name ("{slug}-...") and is used
        # to discover a project's resources by prefix. If the slug itself could
        # contain "-", one project's prefix would match another's (e.g.
        # "clickhouse-" would match the "clickhouse-private" project's
        # resources). Strip every separator so the slug is purely alphanumeric
        # and "{slug}-" is an unambiguous boundary.
        slug = re.sub(r"[^a-z0-9]+", "", self.project_name.strip().lower())
        if not slug:
            raise ValueError("Project name must normalize to a non-empty slug")
        return slug

    @property
    def artifact_bucket(self) -> str:
        return f"{self.project_slug}-{self.artifact_storage_name}"

    @property
    def artifact_storage_name(self) -> str:
        # S3 bucket names are globally unique across all AWS accounts, so the
        # artifact bucket always carries a region suffix (giving
        # "{slug}-artifacts-{region}") regardless of public/private — a bare
        # "{slug}-artifacts" is very likely already taken by another account.
        return f"artifacts-{self.aws_region}"

    @property
    def image_builder_factory(self) -> str:
        # Builder from the scaffolded ci/infrastructure/image_builder.py module.
        if self.image_base == "ubuntu":
            return "build_ubuntu_image"
        return "build_awslinux_image"

    @property
    def gh_auth_lambda_name(self) -> str:
        return f"{self.project_slug}-gh-token"

    @property
    def gh_app_secret_name(self) -> str:
        return f"{self.project_slug}-gh-app"

    @property
    def vpc_name(self) -> str:
        return f"{self.project_slug}-ci"


def find_git_repo_root(start: Optional[Path] = None) -> Optional[Path]:
    cwd = Path(start or Path.cwd()).resolve()
    result = subprocess.run(
        ["git", "rev-parse", "--show-toplevel"],
        cwd=str(cwd),
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        return None
    return Path(result.stdout.strip()).resolve()


def detect_default_branch(start: Optional[Path] = None) -> str:
    cwd = Path(start or Path.cwd()).resolve()
    commands = [
        ["git", "symbolic-ref", "--short", "refs/remotes/origin/HEAD"],
        ["git", "rev-parse", "--abbrev-ref", "HEAD"],
    ]
    for command in commands:
        result = subprocess.run(
            command,
            cwd=str(cwd),
            capture_output=True,
            text=True,
            check=False,
        )
        if result.returncode != 0:
            continue
        branch = result.stdout.strip()
        if not branch or branch == "HEAD":
            continue
        if branch.startswith("origin/"):
            branch = branch.removeprefix("origin/")
        if branch:
            return branch
    return "main"


def is_git_repo_root(path: Optional[Path] = None) -> bool:
    cwd = Path(path or Path.cwd()).resolve()
    root = find_git_repo_root(cwd)
    return root is not None and root == cwd


def has_nested_git_repositories(path: Optional[Path] = None) -> bool:
    root = Path(path or Path.cwd()).resolve()
    try:
        for child in root.iterdir():
            if not child.is_dir():
                continue
            if child.name.startswith("."):
                continue
            if (child / ".git").exists():
                return True
    except OSError:
        return False
    return False


def detect_praktika_paths(root: Optional[Path] = None) -> Dict[str, bool]:
    repo_root = Path(root or Path.cwd()).resolve()
    return {
        name: (repo_root / rel_path).exists()
        for name, rel_path in PRAKTIKA_MARKERS.items()
    }


def has_praktika_project_files(root: Optional[Path] = None) -> bool:
    return any(detect_praktika_paths(root).values())


def _validate_project_name(value: str) -> bool:
    return bool(value.strip())


def _validate_aws_region(value: str) -> bool:
    return bool(re.fullmatch(r"[a-z]{2}-[a-z]+-\d", value.strip()))


def _validate_availability_zone(value: str) -> bool:
    return bool(re.fullmatch(r"[a-z]{2}-[a-z]+-\d[a-z]", value.strip()))


def _validate_aws_account_id(value: str) -> bool:
    return bool(re.fullmatch(r"\d{12}", value.strip()))


def _validate_bucket_name(value: str) -> bool:
    return bool(
        re.fullmatch(r"[a-z0-9](?:[a-z0-9.-]{1,61}[a-z0-9])?", value.strip())
    )


def _normalize_image_base(value: str) -> str:
    normalized = value.strip().lower().replace("_", "-").replace(" ", "-")
    aliases = {
        "ubuntu": "ubuntu",
        "awslinux": "awslinux",
        "aws-linux": "awslinux",
        "amazonlinux": "awslinux",
        "amazon-linux": "awslinux",
    }
    return aliases.get(normalized, "")


def _validate_image_base(value: str) -> bool:
    return bool(_normalize_image_base(value))


def _prompt_image_base() -> str:
    image_base = UserPrompt.get_string(
        "Image base for CI runners (ubuntu or awslinux)",
        validator=_validate_image_base,
        default="awslinux",
    )
    normalized = _normalize_image_base(image_base)
    if not normalized:
        raise ValueError(f"Invalid image base [{image_base}]")
    return normalized


def detect_aws_profiles() -> Set[str]:
    files = [
        Path(os.environ.get("AWS_CONFIG_FILE", Path.home() / ".aws/config")),
        Path(
            os.environ.get(
                "AWS_SHARED_CREDENTIALS_FILE", Path.home() / ".aws/credentials"
            )
        ),
    ]
    profiles: Set[str] = set()
    parser = configparser.RawConfigParser()

    for file_path in files:
        if not file_path.is_file():
            continue
        parser.read(file_path, encoding="utf8")
        for section in parser.sections():
            if section == "default":
                profiles.add("default")
            elif section.startswith("profile "):
                profiles.add(section.removeprefix("profile ").strip())
            else:
                profiles.add(section.strip())
        parser.clear()

    return {profile for profile in profiles if profile}


def detect_aws_account_ids() -> Set[str]:
    files = [
        Path(os.environ.get("AWS_CONFIG_FILE", Path.home() / ".aws/config")),
        Path(
            os.environ.get(
                "AWS_SHARED_CREDENTIALS_FILE", Path.home() / ".aws/credentials"
            )
        ),
    ]
    account_ids: Set[str] = set()
    parser = configparser.RawConfigParser()

    for file_path in files:
        if not file_path.is_file():
            continue
        parser.read(file_path, encoding="utf8")
        for section in parser.sections():
            for _, raw_value in parser.items(section):
                value = (raw_value or "").strip()
                if re.fullmatch(r"\d{12}", value):
                    account_ids.add(value)
        parser.clear()

    return account_ids


def detect_aws_profile_account_ids() -> Dict[str, Set[str]]:
    files = [
        Path(os.environ.get("AWS_CONFIG_FILE", Path.home() / ".aws/config")),
        Path(
            os.environ.get(
                "AWS_SHARED_CREDENTIALS_FILE", Path.home() / ".aws/credentials"
            )
        ),
    ]
    profile_account_ids: Dict[str, Set[str]] = {}
    parser = configparser.RawConfigParser()

    for file_path in files:
        if not file_path.is_file():
            continue
        parser.read(file_path, encoding="utf8")
        for section in parser.sections():
            if section == "default":
                profile = "default"
            elif section.startswith("profile "):
                profile = section.removeprefix("profile ").strip()
            else:
                profile = section.strip()
            if not profile:
                continue
            for _, raw_value in parser.items(section):
                value = (raw_value or "").strip()
                if re.fullmatch(r"\d{12}", value):
                    profile_account_ids.setdefault(profile, set()).add(value)
        parser.clear()

    return profile_account_ids


def _validate_aws_profile(value: str) -> bool:
    profile = value.strip()
    if not profile:
        return False
    profiles = detect_aws_profiles()
    if not profiles:
        return True
    return profile in profiles


def _prompt_aws_profile(default: str = "default") -> str:
    profiles = sorted(detect_aws_profiles())
    prompt = "\nAWS profile name"
    if profiles:
        prompt += f" (options: {', '.join(profiles)}"
        if default:
            prompt += f"; default: {default}"
        prompt += ")"
    if default:
        if not profiles:
            prompt += f" (default: {default})"
    prompt += ": "

    while True:
        choice = UserPrompt._safe_input(prompt).strip()
        if not choice and default:
            choice = default
        if _validate_aws_profile(choice):
            return choice

        if profiles:
            print(
                "ERROR: Unknown AWS profile "
                f"[{choice}]. Available profiles: {', '.join(profiles)}"
            )
        else:
            print("ERROR: Invalid AWS profile name.")


def _prompt_aws_account_id(profile: str = "") -> str:
    profile_account_ids = detect_aws_profile_account_ids()
    account_ids = sorted(profile_account_ids.get(profile, set()))
    if len(account_ids) == 1:
        print(
            f"Using AWS account ID [{account_ids[0]}] from local config for profile [{profile}]"
        )
        return account_ids[0]
    if not account_ids:
        account_ids = sorted(detect_aws_account_ids())
    default = account_ids[0] if len(account_ids) == 1 else ""
    prompt = "\nAWS account ID"
    if account_ids:
        prompt += f" (options: {', '.join(account_ids)}"
        if default:
            prompt += f"; default: {default}"
        prompt += ")"
    prompt += ": "

    while True:
        choice = UserPrompt._safe_input(prompt).strip()
        if not choice and default:
            choice = default
        if _validate_aws_account_id(choice):
            return choice

        if account_ids:
            print(
                "ERROR: Invalid AWS account ID "
                f"[{choice}]. Available account IDs: {', '.join(account_ids)}"
            )
        else:
            print("ERROR: Invalid AWS account ID.")


def _prompt_for_answers(
    root: Path, components: Optional[List[str]] = None
) -> InitAnswers:
    selected_components = set(
        components
        if components is not None
        else ("settings", "workflows", "infrastructure")
    )
    repo_name = root.name
    default_branch = detect_default_branch(root)
    project_name = repo_name
    main_branch = UserPrompt.get_string(
        "Default branch name",
        validator=_validate_project_name,
        default=default_branch,
    ).strip()
    aws_region = UserPrompt.get_string(
        "AWS region (for example us-east-1)",
        validator=_validate_aws_region,
    ).strip()
    availability_zone = UserPrompt.get_string(
        "Primary availability zone",
        validator=_validate_availability_zone,
        default=f"{aws_region}a",
    ).strip()
    aws_profile = _prompt_aws_profile(default="default")
    aws_account_id = _prompt_aws_account_id(profile=aws_profile)
    is_oss = False
    if selected_components & {"settings", "infrastructure"}:
        is_oss = UserPrompt.confirm(
            "Is this an OSS project that should use public artifact storage?"
        )
    image_base = "awslinux"
    if "infrastructure" in selected_components:
        image_base = _prompt_image_base()
    enable_ai_capabilities = False
    if "workflows" in selected_components:
        enable_ai_capabilities = UserPrompt.confirm(
            "Enable AI capabilities for the pull request workflow?"
        )
    enable_s3_proxy = False
    if "infrastructure" in selected_components and not is_oss:
        enable_s3_proxy = UserPrompt.confirm(
            "Add a Tailscale S3 report proxy to serve private CI reports to "
            "tailnet users? (requires a Tailscale OAuth client stored in SSM)"
        )
    return InitAnswers(
        project_name=project_name,
        main_branch=main_branch,
        aws_region=aws_region,
        availability_zone=availability_zone,
        aws_account_id=aws_account_id,
        aws_profile=aws_profile,
        is_oss=is_oss,
        image_base=image_base,
        enable_ai_capabilities=enable_ai_capabilities,
        enable_s3_proxy=enable_s3_proxy,
    )


def _settings_template(answers: InitAnswers) -> str:
    # Always region-suffixed: S3 bucket names are globally unique, so a bare
    # "{slug}-artifacts" is likely taken by another account (403 on HeadBucket).
    artifact_bucket_expr = 'f"{PROJECT_SLUG}-artifacts-{AWS_REGION}"'
    if answers.enable_s3_proxy:
        # Report links are served through the Tailscale S3 proxy instead of
        # s3.amazonaws.com, so they resolve only for tailnet users.
        s3_endpoint_block = textwrap.indent(
            textwrap.dedent(
                '''\
                # Report links go through the Tailscale S3 proxy (ci/infrastructure).
                # Fill in your tailnet DNS suffix from the Tailscale admin console
                # (e.g. "tailXXXX.ts.net"); the hostname matches the S3Proxy config.
                TAILSCALE_TAILNET = "<your-tailnet>.ts.net"
                S3_REPORT_PROXY_FQDN = f"{PROJECT_SLUG}-ci-reports.{TAILSCALE_TAILNET}"
                S3_BUCKET_TO_HTTP_ENDPOINT = {
                    S3_REPORT_BUCKET: f"{S3_REPORT_PROXY_FQDN}/{S3_REPORT_BUCKET}",
                }'''
            ),
            " " * 8,
        )
    else:
        s3_endpoint_block = textwrap.indent(
            textwrap.dedent(
                '''\
                S3_BUCKET_TO_HTTP_ENDPOINT = {
                    S3_REPORT_BUCKET: f"{S3_REPORT_BUCKET}.s3.amazonaws.com",
                }'''
            ),
            " " * 8,
        )
    return textwrap.dedent(
        f"""\
        class RunnerLabels:
            ARM_2CPU_4G = "arm_2cpu_4g"
            AMD_2CPU_4G = "amd_2cpu_4g"


        PROJECT_NAME = "{answers.project_name}"
        PROJECT_SLUG = "{answers.project_slug}"
        MAIN_BRANCH = "{answers.main_branch}"

        CI_CONFIG_RUNS_ON = [RunnerLabels.ARM_2CPU_4G]

        AWS_REGION = "{answers.aws_region}"
        AWS_PROFILE = "{answers.aws_profile}"

        S3_ARTIFACT_BUCKET = {artifact_bucket_expr}
        S3_REPORT_BUCKET = S3_ARTIFACT_BUCKET
        CACHE_S3_PATH = f"{{S3_ARTIFACT_BUCKET}}/ci_cache"
        ENABLE_SUBMODULE_CACHE = True

        # Snapshot the repo to S3 once (Config Workflow) so downstream jobs restore instead
        # of cloning; for PRs, snapshot the ephemeral merge of head into the target tip.
        ENABLE_S3_REPO_SNAPSHOT = False
        ENABLE_PR_EPHEMERAL_MERGE_COMMIT = False
{s3_endpoint_block}

        GH_AUTH_LAMBDA_NAME = f"{{PROJECT_SLUG}}-gh-token"
        GH_AUTH_LAMBDA_REGION = AWS_REGION
        # Host-install (no-venv) mode: Praktika is baked into host python by the
        # image builder (see infrastructure/projects.py), so no base venv. Empty =>
        # the controller runs `python3 -m praktika` from host python. Set a name
        # here only if the project needs multiple Praktika versions on one runner.
        PRAKTIKA_BASE_VENV = ""

        # GitHub Checks API rate-limit tuning — raise these on very large CI
        # (many concurrent PRs sharing one GitHub App installation's rate-limit
        # bucket). See docs/gh-app-rate-limits.md.
        #   Minimum seconds between top-level workflow-check PATCHes (the check
        #   is also only PATCHed when its body actually changed):
        TOP_CHECK_MIN_PATCH_INTERVAL_S = 20
        #   Per-job check-runs: "verbose" posts one per job through its full
        #   lifecycle; "minimal" posts a check-run only for jobs that fail.
        JOB_CHECKS_MODE = "verbose"

        """
    )


def _pull_request_workflow_template(answers: InitAnswers) -> str:
    command = 'python3 -c \'print("hello from praktika")\''
    ai_assist = ""
    if answers.enable_ai_capabilities:
        ai_assist = textwrap.indent(
            textwrap.dedent(
                """\
                ai_assist=Workflow.AIAssist.Config(
                    enabled=True,
                    provider="bedrock-anthropic",
                    model="global.anthropic.claude-sonnet-5",
                ),
                """
            ),
            "        ",
        )
    return textwrap.dedent(
        f"""\
        from praktika import Job, Workflow
        from ci.settings.settings import RunnerLabels


        WORKFLOWS = [
            Workflow.Config(
                name="Pull Request CI",
                event=Workflow.Event.PULL_REQUEST,
                base_branches=["{answers.main_branch}"],
{ai_assist if ai_assist else ""}
                jobs=[
                    Job.Config(
                        name="Smoke Test",
                        runs_on=[RunnerLabels.ARM_2CPU_4G],
                        command={command!r},
                    ),
                ],
                enable_cache=True,
                enable_report=True,
                enable_gh_summary_comment=True,
                enable_exit_code_result=True,
            )
        ]
        """
    )


def _main_ci_workflow_template(answers: InitAnswers) -> str:
    command = 'python3 -c \'print("hello from main ci")\''
    return textwrap.dedent(
        f"""\
        from praktika import Job, Workflow
        from ci.settings.settings import RunnerLabels


        WORKFLOWS = [
            Workflow.Config(
                name="Main CI",
                event=Workflow.Event.PUSH,
                branches=["{answers.main_branch}"],
                jobs=[
                    Job.Config(
                        name="Smoke Test",
                        runs_on=[RunnerLabels.ARM_2CPU_4G],
                        command={command!r},
                    ),
                ],
                enable_cache=True,
                enable_report=True,
                enable_exit_code_result=True,
            )
        ]
        """
    )


def _infrastructure_template(answers: InitAnswers) -> str:
    optional_ai_package = ""
    optional_ai_permissions = ""
    # The orchestrator's webhook Lambda only triggers Main CI for push branches
    # and PR base (target) branches listed here, so scaffold the project's default
    # branch explicitly instead of relying on the library default (which would
    # silently be "main").
    ext_entries = [
        f'"allowed_push_branches": [{answers.main_branch!r}]',
        f'"allowed_pr_base_branches": [{answers.main_branch!r}]',
        # Opt-in observability, scaffolded off (both cost CloudWatch money when
        # on). system_logs ships kernel/OOM/systemd-kill evidence; host_metrics
        # ships CPU/mem/disk so a dead box's resource curve is queryable. Flip to
        # True per pool as needed. See the RunnerPool/OrchestratorPool docstrings.
        '"system_logs": False',
        '"host_metrics": False',
    ]
    if answers.enable_ai_capabilities:
        optional_ai_package = '                "anthropic[bedrock]",\n'
        optional_ai_permissions = """\
        _ORCHESTRATOR_BEDROCK_IAM_STATEMENT = {
            "Sid": "BedrockRuntimeInference",
            "Effect": "Allow",
            "Action": ["bedrock:InvokeModel"],
            "Resource": "*",
        }
"""
        ext_entries.append('"iam_statements": [_ORCHESTRATOR_BEDROCK_IAM_STATEMENT]')
    orchestrator_ext = "\n                    ext={" + ", ".join(ext_entries) + "},"
    optional_s3_proxy = ""
    if answers.enable_s3_proxy:
        optional_s3_proxy = "\n" + textwrap.indent(
            textwrap.dedent(
                '''\
                s3_proxy=Components.S3Proxy(
                    # Report URL: https://{Settings.PROJECT_SLUG}-ci-reports.<tailnet>.ts.net/<bucket>/<key>
                    hostname=f"{Settings.PROJECT_SLUG}-ci-reports",
                    # Single-instance ASG (min=max=desired=1); a dead node is replaced.
                    instance_type="t4g.micro",
                    # Tailscale ACL tag applied to the proxy node and its auth key.
                    tailscale_tag="tag:ci-s3-proxy",
                    # SSM parameters holding a Tailscale OAuth client (create out of
                    # band, namespaced per project). The node mints an ephemeral,
                    # tagged auth key from these at boot; no Tailscale or S3
                    # credentials live on the instance.
                    tailscale_oauth_client_id_ssm=f"/{Settings.PROJECT_SLUG}/tailscale/oauth-client-id",
                    tailscale_oauth_client_secret_ssm=f"/{Settings.PROJECT_SLUG}/tailscale/oauth-client-secret",
                    # proxied_buckets defaults to every project Storage bucket.
                ),'''
            ),
            " " * 16,
        )
    return textwrap.dedent(
        f"""\
        from ci.infrastructure import image_builder
        from praktika.infrastructure import (
            CloudInfrastructure,
            Components,
            Storage,
            VPC,
        )
        from praktika.settings import Settings


        # S3 prefixes the runner instance roles are scoped to. Both the artifact
        # and the report bucket are granted (they are often the same bucket, in
        # which case the duplicate collapses away).
        #
        # Runners get read+write on the bucket's DATA prefixes ONLY. The trusted
        # run-control plane (runs/<run_id>/: state.json, cancel, cancel-request,
        # rerun-request/, resume.lock) belongs to the workflow-orchestrator role +
        # the webhook lambda and is granted READ-ONLY below — a job runner must not
        # be able to overwrite another run's state.json, which the partial-rerun
        # handler trusts for PR authorization (event_type + repo_snapshot_key gate
        # the live-head / fork checks). Per-job output nests under the run's tier
        # (PRs/|REFs//job-data/, see praktika.orchestrator.state.JOB_DATA_S3_PREFIX),
        # so it rides the PRs//REFs/ grants and is partitioned by the same per-pool
        # trust Deny. Enumerated (not whole-bucket, and allow_all_s3_prefixes stays
        # False) so the trust boundary is visible here. Add a prefix if your jobs
        # write a new top-level area. See praktika/docs/s3-layout.md.
        _RUNNER_DATA_PREFIXES = ("PRs", "REFs", "ci_cache")
        _PROJECT_S3_PREFIXES = list(
            dict.fromkeys(
                f"{{bucket}}/{{prefix}}/*"
                for bucket in (Settings.S3_ARTIFACT_BUCKET, Settings.S3_REPORT_BUCKET)
                for prefix in _RUNNER_DATA_PREFIXES
            )
        )
        # Trusted control plane — runners poll state.json; read-only, never write.
        _PROJECT_S3_PREFIXES_READONLY = [f"{{Settings.S3_ARTIFACT_BUCKET}}/runs/*"]


        # praktika and praktika-controller both install from PyPI and are
        # versioned in lockstep, so one pinned version drives both. When this was
        # generated from a head/dev praktika (X.Y.Z.devN+gsha) the pin is the
        # release it targets (X.Y.Z), which must be published before it resolves.
        _PRAKTIKA_VERSION = "{release_version(current_praktika_version())}"
        _PRAKTIKA_PACKAGE = f"praktika[infrastructure]=={{_PRAKTIKA_VERSION}}"
        _PRAKTIKA_CONTROLLER_WHL = f"praktika-controller=={{_PRAKTIKA_VERSION}}"


        def _image_builders():
            image_recipe_version = "1.0.0"
            # Host-install (no-venv) mode: Praktika (host_praktika_package) and the
            # project's own job deps (host_packages) are baked straight into host
            # python, and the controller runs `python3 -m praktika` directly
            # (PRAKTIKA_BASE_VENV="" in settings). The `infrastructure` extra on
            # _PRAKTIKA_PACKAGE pulls Praktika's runtime deps automatically; pytest
            # is listed explicitly. If you need multiple Praktika versions on one
            # runner, set a base-venv name in settings and pass
            # prebuilt_venvs=[ImageBuilder.PrebuiltVenv(...)] instead of host_*.
            host_packages = [
                "pytest>=7.0.0",
                "pytest-reportlog>=0.4.0",
{optional_ai_package}            ]
            custom_image_tests = [
                image_builder.create_image_test_component(
                    name="project-image-test",
                    commands=[
                        "test -d /opt/praktika/work",
                        "test -w /opt/praktika/work",
                    ],
                ),
            ]
            return [
                image_builder.{answers.image_builder_factory}(
                    name="ci-arm64-image",
                    version=image_recipe_version,
                    controller_package=_PRAKTIKA_CONTROLLER_WHL,
                    host_praktika_package=_PRAKTIKA_PACKAGE,
                    host_packages=host_packages,
                    components=custom_image_tests,
                    instance_types=["c8g.large"],
                ),
                image_builder.{answers.image_builder_factory}(
                    name="ci-x86_64-image",
                    version=image_recipe_version,
                    controller_package=_PRAKTIKA_CONTROLLER_WHL,
                    host_praktika_package=_PRAKTIKA_PACKAGE,
                    host_packages=host_packages,
                    components=custom_image_tests,
                    instance_types=["c7a.large"],
                ),
            ]


        _GH_TOKEN_MINTER = Components.GitHubTokenMinter(
            permissions={{
                "checks": "write",
                "contents": "write",
                "issues": "write",
                "metadata": "read",
                "pages": "write",
                "pull_requests": "write",
                "statuses": "write",
            }},
            repositories=[Settings.PROJECT_NAME],
        )
        _IMAGE_BUILDERS = _image_builders()
        _IMAGE_BUILDERS_BY_NAME = {{builder.name: builder for builder in _IMAGE_BUILDERS}}
{optional_ai_permissions}

        PROJECTS = [
            CloudInfrastructure.Config(
                name=Settings.PROJECT_NAME,
                min_praktika_version="{release_version(current_praktika_version())}",
                vpcs=[
                    VPC.Config(
                        subnets=[
                            VPC.Subnet(availability_zone="{answers.availability_zone}"),
                        ],
                    )
                ],
                storages=[
                    Storage.Config(
                        name="{answers.artifact_storage_name}",
                        retention_days=30,
                        public={answers.is_oss},
                    ),
                ],
                report_pages=[Components.report_page_config],
                image_builders=_IMAGE_BUILDERS,
                github_token_minters=[_GH_TOKEN_MINTER],{optional_s3_proxy}
                # Warm clone (optional, SSM-tunable): set ci_config["repo"] =
                # "owner/name" and ci_config["warm_branches"] = ["{answers.main_branch}"]
                # so an idle reserved orchestrator pre-fetches those branches and the
                # per-task clone only applies the PR delta (no full head fetch, no
                # unshallow). See praktika/docs/ci-config.md.
                orchestrator_pool=Components.OrchestratorPool(
                    instance_type="t4g.small",
                    scaling=Components.OrchestratorPool.Scaling.Auto,
                    size=0,
                    max_size=50,
                    volume_size_gb=30,
                    # Warm orchestrator kept ready on top of whatever runs request,
                    # so the first queued run skips cold-start boot time.
                    capacity_reserve=1,
                    image_builder=_IMAGE_BUILDERS_BY_NAME["ci-arm64-image"],{orchestrator_ext}
                ),
                runner_pools=[
                    Components.RunnerPool(
                        name="arm_2cpu_4g",
                        instance_type="c8g.large",
                        scaling=Components.RunnerPool.Scaling.Auto,
                        size=0,
                        max_size=50,
                        volume_size_gb=60,
                        # Warm runner kept ready on top of whatever jobs request,
                        # so the first queued job skips cold-start boot time.
                        capacity_reserve=1,
                        image_builder=_IMAGE_BUILDERS_BY_NAME["ci-arm64-image"],
                        allowed_ssm_parameters=[],
                        allowed_secrets=[],
                        allowed_s3_prefixes=_PROJECT_S3_PREFIXES,
                        allowed_s3_prefixes_readonly=_PROJECT_S3_PREFIXES_READONLY,
                        allow_all_ssm_parameters={not answers.is_oss},
                        allow_all_secrets={not answers.is_oss},
                        # runs/ (trusted control plane) is read-only above, so
                        # runners never get bucket-wide write even on a private
                        # project — see _PROJECT_S3_PREFIXES.
                        allow_all_s3_prefixes=False,
                        allow_ssm_debug=False,
                        # Opt-in CloudWatch observability, off by default (both
                        # cost money when on): system_logs = kernel/OOM/systemd
                        # evidence; host_metrics = CPU/mem/disk curve for a dead
                        # runner. See the RunnerPool docstring.
                        ext={{"system_logs": False, "host_metrics": False}},
                    ),
                    Components.RunnerPool(
                        name="amd_2cpu_4g",
                        instance_type="c7a.large",
                        scaling=Components.RunnerPool.Scaling.Auto,
                        size=0,
                        max_size=50,
                        volume_size_gb=60,
                        # Warm runner kept ready on top of whatever jobs request,
                        # so the first queued job skips cold-start boot time.
                        capacity_reserve=1,
                        image_builder=_IMAGE_BUILDERS_BY_NAME["ci-x86_64-image"],
                        allowed_ssm_parameters=[],
                        allowed_secrets=[],
                        allowed_s3_prefixes=_PROJECT_S3_PREFIXES,
                        allowed_s3_prefixes_readonly=_PROJECT_S3_PREFIXES_READONLY,
                        allow_all_ssm_parameters={not answers.is_oss},
                        allow_all_secrets={not answers.is_oss},
                        # runs/ (trusted control plane) is read-only above, so
                        # runners never get bucket-wide write even on a private
                        # project — see _PROJECT_S3_PREFIXES.
                        allow_all_s3_prefixes=False,
                        allow_ssm_debug=False,
                        # Opt-in CloudWatch observability, off by default (both
                        # cost money when on): system_logs = kernel/OOM/systemd
                        # evidence; host_metrics = CPU/mem/disk curve for a dead
                        # runner. See the RunnerPool docstring.
                        ext={{"system_logs": False, "host_metrics": False}},
                    ),
                ],
            )
        ]
        """
    ).lstrip()


def _image_builder_module_template(answers: InitAnswers) -> str:
    # Static resource copied verbatim into the project (no interpolation): it is
    # the project's own, editable copy of the runner-image recipe.
    return _IMAGE_BUILDER_TEMPLATE.read_text(encoding="utf-8")


def _render_files(answers: InitAnswers) -> Dict[str, Dict[Path, str] | str]:
    return {
        "settings": _settings_template(answers),
        "workflows": {
            PRAKTIKA_MARKERS["workflows"] / "pull_request.py": _pull_request_workflow_template(answers),
            PRAKTIKA_MARKERS["workflows"] / "main_ci.py": _main_ci_workflow_template(answers),
        },
        "infrastructure": {
            PRAKTIKA_MARKERS["infrastructure"]: _infrastructure_template(answers),
            IMAGE_BUILDER_MODULE: _image_builder_module_template(answers),
        },
    }


def _component_file_targets() -> Dict[str, List[Path]]:
    return {
        "settings": [PRAKTIKA_MARKERS["settings"]],
        "workflows": [
            PRAKTIKA_MARKERS["workflows"] / "pull_request.py",
            PRAKTIKA_MARKERS["workflows"] / "main_ci.py",
        ],
        "infrastructure": [
            PRAKTIKA_MARKERS["infrastructure"],
            IMAGE_BUILDER_MODULE,
        ],
    }


def _pick_components(root: Path) -> List[str]:
    existing = detect_praktika_paths(root)
    selected = []
    labels = {
        "settings": "ci/settings/settings.py",
        "workflows": "ci/workflows/",
        "infrastructure": "ci/infrastructure/projects.py",
    }
    descriptions = {
        "settings": (
            "Defines runner labels, AWS settings, and Praktika project defaults."
        ),
        "workflows": (
            "Creates starter pull request and push workflow configs."
        ),
        "infrastructure": (
            "Required only for standalone Praktika CI (not GitHub Actions), and only if this repo should manage the infrastructure."
        ),
    }
    for component in ("settings", "workflows", "infrastructure"):
        if component in {"settings", "workflows"} and not existing[component]:
            selected.append(component)
            continue
        if existing[component]:
            question = (
                f"Remove existing {labels[component]} and regenerate it? "
                f"{descriptions[component]}"
            )
        else:
            question = f"Create {labels[component]}? {descriptions[component]}"
        if UserPrompt.confirm(question):
            selected.append(component)
    return selected


def scaffold_project(root: Path, answers: InitAnswers, components: List[str]) -> List[Path]:
    artifact_bucket = answers.artifact_bucket
    if not _validate_bucket_name(artifact_bucket):
        raise ValueError(
            f"Generated S3 artifact bucket name [{artifact_bucket}] is invalid"
        )
    written = []
    rendered = _render_files(answers)
    targets = _component_file_targets()
    for component in components:
        component_targets = targets[component]
        component_rendered = rendered[component]
        if isinstance(component_rendered, dict):
            for rel_path in component_targets:
                target = root / rel_path
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(component_rendered[rel_path], encoding="utf8")
                written.append(target)
            continue

        for rel_path in component_targets:
            target = root / rel_path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(component_rendered, encoding="utf8")
            written.append(target)
    return written


def print_scaffold_summary(
    written_files: List[Path], root: Path, answers: InitAnswers
) -> None:
    if not written_files:
        print("No files were created.")
        return

    print("\nInitialized Praktika project with:")
    for path in written_files:
        print(f"  - {path.relative_to(root)}")

    print(
        textwrap.dedent(
            """

            Next steps:
              1. Create the GitHub App secret `"""
            + answers.gh_app_secret_name
            + """` in AWS Secrets Manager with keys `app-id`, `app-key`, and `app-installation-id`.
              2. Review ci/settings/settings.py and ci/infrastructure/projects.py for your AWS naming and sizing choices.
              3. Deploy the infrastructure with `python3 -m praktika infrastructure --deploy`.
            """
        ).rstrip()
    )


def run_init_interactive(root: Optional[Path] = None) -> List[Path]:
    repo_root = Path(root or Path.cwd()).resolve()
    components = _pick_components(repo_root)
    if not components:
        print("Initialization cancelled: no project files selected.")
        return []
    answers = _prompt_for_answers(repo_root, components)
    written = scaffold_project(repo_root, answers, components)
    print_scaffold_summary(written, repo_root, answers)
    return written


def prompt_init_from_repo_root(root: Optional[Path] = None) -> bool:
    repo_root = Path(root or Path.cwd()).resolve()
    print(
        "No Praktika project files were found in this git repository root.\n"
        "Praktika expects ci/settings/settings.py, ci/workflows/, and ci/infrastructure/projects.py."
    )

    if not sys.stdin.isatty() or not sys.stdout.isatty():
        print("Run `praktika init` to scaffold a starter project.")
        return False

    if not UserPrompt.confirm("Initialize a new Praktika project here?"):
        return False

    run_init_interactive(repo_root)
    return True
