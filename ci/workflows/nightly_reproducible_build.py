from praktika import Artifact, Job, Workflow

from ci.defs.defs import BASE_BRANCH, DOCKERS, SECRETS, TEMP_DIR, RunnerLabels
from ci.defs.job_configs import BINARY_DOCKER_COMMAND

# The nightly check that the build is reproducible: two builds of the same commit, the second one in another Linux
# distribution, at another path, at another time and so on, must give byte-identical binaries. See
# ci/jobs/reproducible_build.py.

REFERENCE_ARTIFACT = "REPRODUCIBLE_BUILD_REFERENCE"
VARIED_ARTIFACT = "REPRODUCIBLE_BUILD_VARIED"

COMMAND = "python3 ./ci/jobs/reproducible_build.py --variant"

reference_build_job = Job.Config(
    name="Reproducible build (reference)",
    runs_on=RunnerLabels.ARM_LARGE,
    command=f"{COMMAND} reference",
    run_in_docker=BINARY_DOCKER_COMMAND,
    timeout=5 * 3600,
    needs_submodules=True,
    provides=[REFERENCE_ARTIFACT],
)

# Runs directly on the runner: it builds the image of the other distribution and runs the build in it with its own
# `docker run` (the path of the checkout, the user, the time, the network).
varied_build_job = Job.Config(
    name="Reproducible build (varied)",
    runs_on=RunnerLabels.ARM_LARGE,
    command=f"{COMMAND} varied",
    timeout=5 * 3600,
    # Praktika removes the containers of the jobs that run in Docker on timeout, but this job starts its container
    # itself: remove it by the name given in ci/jobs/reproducible_build.py, so that the build does not keep running.
    timeout_shell_cleanup="docker rm -f reproducible-build-varied",
    needs_submodules=True,
    provides=[VARIED_ARTIFACT],
)

compare_job = Job.Config(
    name="Compare reproducible builds",
    runs_on=RunnerLabels.ARM_SMALL,
    command=f"{COMMAND} compare",
    run_in_docker="clickhouse/style-test",
    requires=[REFERENCE_ARTIFACT, VARIED_ARTIFACT],
)

workflow = Workflow.Config(
    name="NightlyReproducibleBuild",
    engine=Workflow.Engine.GH_ACTIONS,
    event=Workflow.Event.SCHEDULE,
    branches=[BASE_BRANCH],
    jobs=[
        reference_build_job,
        varied_build_job,
        compare_job,
    ],
    artifacts=[
        Artifact.Config(
            name=REFERENCE_ARTIFACT,
            type=Artifact.Type.S3,
            path=f"{TEMP_DIR}/reproducible_build_reference.tar",
        ),
        Artifact.Config(
            name=VARIED_ARTIFACT,
            type=Artifact.Type.S3,
            path=f"{TEMP_DIR}/reproducible_build_varied.tar",
        ),
    ],
    dockers=DOCKERS,
    secrets=SECRETS,
    enable_report=True,
    enable_cidb=True,
    cron_schedules=["17 1 * * *"],  # off-peak, distinct from the other nightlies
)

WORKFLOWS = [
    workflow,
]
