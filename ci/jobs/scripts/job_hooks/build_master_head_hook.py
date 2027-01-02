import traceback

from ci.defs.defs import (
    BASE_BRANCH,
    S3_BUCKET_NAME,
    BuildTypes,
    is_official_build_branch,
)
from ci.praktika.info import Info
from ci.praktika.result import Result
from ci.praktika.s3 import S3
from ci.praktika.utils import Shell

BUILD_TYPE_TO_STATIC_LOCATION = {
    # The static binary runs on glibc and musl systems alike. It is also published under the
    # `amd64musl` path of the former musl build, which the installer still selects on musl systems
    # because release branches built before the switch publish a glibc binary under `amd64`.
    BuildTypes.AMD_RELEASE: ("amd64", "amd64musl"),
    BuildTypes.ARM_RELEASE: ("aarch64",),
    BuildTypes.AMD_DARWIN: ("macos",),
    BuildTypes.ARM_DARWIN: ("macos-aarch64",),
    BuildTypes.ARM_V80COMPAT: ("aarch64v80compat",),
    BuildTypes.AMD_FREEBSD: ("freebsd",),
    BuildTypes.AMD_ILLUMOS: ("illumos",),
    BuildTypes.PPC64LE: ("powerpc64le",),
    BuildTypes.AMD_COMPAT: ("amd64compat",),
    BuildTypes.RISCV64: ("riscv64",),
    BuildTypes.S390X: ("s390x",),
    BuildTypes.LOONGARCH64: ("loongarch64",),
    BuildTypes.AMD_WINDOWS: ("windows",),
}

# The files under `./ci/tmp/build/programs` to publish, with the names they get in the static
# location.
SELF_EXTRACTING_FILES = (
    ("self-extracting/clickhouse", "clickhouse-full"),
    ("self-extracting/clickhouse-stripped", "clickhouse"),
)
BUILD_TYPE_TO_FILES = {
    # The Windows build has no stripped variant, and its files have the `.exe` suffix: only the
    # self-extracting `clickhouse.exe` is published.
    BuildTypes.AMD_WINDOWS: (("self-extracting/clickhouse.exe", "clickhouse.exe"),),
}

# The platforms of the CI runners. Publish the agent once per platform, at the first location.
METRICS_AGENT_BUILDS = (BuildTypes.AMD_RELEASE, BuildTypes.ARM_RELEASE, BuildTypes.ARM_DARWIN)


def check():
    info = Info()
    Shell.check("find ./ci/tmp/build/programs -type f", verbose=True)
    if (
        not info.pr_number
        and not info.is_merge_queue_event
        and info.repo_name == "ClickHouse/ClickHouse"
        and is_official_build_branch(info.git_branch)
    ):
        for build_type, locations in BUILD_TYPE_TO_STATIC_LOCATION.items():
            if f"({build_type})" in info.job_name:
                print("Upload builds to static location")
                try:
                    files = BUILD_TYPE_TO_FILES.get(build_type, SELF_EXTRACTING_FILES)
                    for location in locations:
                        for local_name, static_name in files:
                            S3.copy_file_to_s3(
                                local_path=f"./ci/tmp/build/programs/{local_name}",
                                s3_path=f"{S3_BUCKET_NAME}/{info.git_branch}/{location}/{static_name}",
                                with_rename=True,
                            )
                except AssertionError:
                    raise
                except Exception:
                    traceback.print_exc()
                # Post hooks also run after a failed build or smoke test.
                if (
                    info.git_branch == BASE_BRANCH
                    and build_type in METRICS_AGENT_BUILDS
                    and Result.from_fs(info.job_name).is_success()
                ):
                    S3.copy_file_to_s3(
                        local_path="./ci/tmp/build/programs/clickhouse-metrics-agent-stripped",
                        s3_path=f"{S3_BUCKET_NAME}/{info.git_branch}/{locations[0]}/clickhouse-metrics-agent",
                        with_rename=True,
                    )
                return
        print(f"Not applicable for [{info.job_name}]")
    else:
        print("Not applicable")
    return True


if __name__ == "__main__":
    check()
