from praktika import Job, Secret, Workflow

from ci.defs.defs import (
    BASE_BRANCH,
    DOCKERS,
    SECRETS,
    ArtifactConfigs,
    ArtifactNames,
    BuildTypes,
    with_long_retention_tags,
)
from ci.defs.job_configs import JobConfigs

# SQLancer, SQLancer++, the Ephyra property-based tests (`tests/ephyra`) and the data lake fuzzer
# (`tests/datalake_fuzzer`) run against two builds,
# and the SQLLogic and SQLStorm suites against the release one:
#   * arm_release      - the wrong-result hunt. A sanitizer binary executes SQL
#                        2-3x slower, so a release build explores several times
#                        more generated SQL per hour. It is the same build the
#                        libFuzzer job takes for its dictionary.
#   * arm_asan_ubsan   - memory errors and UB reached through generated SQL.
asan_ubsan_build_job = Job.Config.get_job(
    JobConfigs.build_jobs, f"Build ({BuildTypes.ARM_ASAN_UBSAN})"
).set_provides(ArtifactNames.CH_ARM_ASAN_UBSAN, reset=True)

workflow = Workflow.Config(
    name="NightlyFuzzers",
    event=Workflow.Event.SCHEDULE,
    branches=[BASE_BRANCH],
    engine=Workflow.Engine.GH_ACTIONS,
    jobs=[
        *[
            j.set_provides([ArtifactNames.ARM_FUZZERS, ArtifactNames.FUZZERS_CORPUS])
            for j in JobConfigs.special_build_jobs
            if "fuzzers" in j.name
        ],
        # The libFuzzer test job generates the fuzzer dictionary from the release
        # binary, so this workflow needs to provide it. It must be the binary for the
        # arch the fuzzers run on. Take the same job variant MasterCI takes, so the
        # digest matches and the same commit's build is a cache hit here instead of
        # being built a second time.
        *[
            j
            for j in JobConfigs.release_build_jobs
            if "arm_release" in j.name
        ],
        *JobConfigs.libfuzzer_jobs,
        asan_ubsan_build_job,
        *JobConfigs.sqlancer_master_jobs,
        *JobConfigs.sqlancer_pp_jobs,
        *JobConfigs.ephyra_nightly_jobs,
        *JobConfigs.datalake_fuzzer_jobs,
        # Fixed third-party SQL suites on the release build. They ran in every PR until
        # 2026-11: over 30 days 1 of 5169 PR commits failed `SQLLogic test` and none failed
        # `SQLStorm test`, while `SQLLogic test` took 92 minutes and ended the PR run in a
        # quarter of the runs.
        JobConfigs.sqllogic_test_master_job,
        JobConfigs.sqlstorm_test_job,
    ],
    dockers=DOCKERS,
    # `SLACK_WEBHOOK_CORE_QA` (#core-team-qa-alerts, the same webhook as NightlySchemaReplay
    # in clickhouse-private) is used by ci/jobs/scripts/libfuzzer_notify.py and
    # ci/jobs/scripts/sqlancer_notify.py (also for Ephyra) to alert about failures that were not reported
    # before, and about a libFuzzer shard that fuzzed nothing. The jobs run fine without
    # it - the notifiers just print what they would have sent.
    secrets=[
        *SECRETS,
        Secret.Config(
            name="SLACK_WEBHOOK_CORE_QA",
            type=Secret.Type.GH_SECRET,
        ),
    ],
    artifacts=[
        ArtifactConfigs.fuzzers,
        ArtifactConfigs.fuzzers_corpus,
        *with_long_retention_tags(ArtifactConfigs.clickhouse_binaries),
        *ArtifactConfigs.clickhouse_debians,
        *ArtifactConfigs.clickhouse_rpms,
        *ArtifactConfigs.clickhouse_tgzs,
    ],
    # Mangle appends the docker job names to every job's run_after, and run_after
    # is part of the job digest, so a workflow whose docker graph differs from
    # MasterCI's cannot hit its cache entry for the shared release build.
    enable_dockers_manifest_merge=True,
    # The merge job's own digest does not cover this flag, so the two workflows
    # would share a cache entry while tagging `latest` differently.
    set_latest_for_docker_merged_manifest=True,
    enable_cache=True,
    enable_report=True,
    enable_cidb=True,
    cron_schedules=["13 3 * * *"],
    pre_hooks=["python3 ./ci/jobs/scripts/workflow_hooks/store_data.py"],
)

WORKFLOWS = [
    workflow,
]
