"""
Regression tests for MasterTests reusing MasterCI's builds.

MasterCI builds every push to master; MasterTests runs the test
jobs hourly on the newest head and lists the builds those tests need, so that its
Config Workflow finds the cache records MasterCI pushed for the same commit and
the tests download MasterCI's artifacts. That only works if every shared build
has the same cache key in both workflows: the same job name and the same digest
from `Digest.calc_job_digest` (file contents, docker digest, the job config
without requires/enable_commit_status/allow_failure/force_success/digest_config,
and the configs of the artifacts the job provides, including retention tags).

The digests are computed post-mangle, as praktika does at runtime: mangle
appends the native and docker jobs to every job's run_after, and run_after is
hashed. They are also computed after `WorkflowConfigParser.parse`, which derives
per-workflow data (who requires which artifact) from the job graph, and the two
workflows have different consumers of the same builds, so that data must not
reach the key.
"""

import dataclasses
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))
# `ci/defs/defs.py` does `from praktika import ...`, so `ci/` itself must be on
# the path for `import praktika` to resolve to `ci/praktika`.
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from ci.jobs.scripts.workflow_hooks import master_tests_gate  # noqa: E402
from ci.praktika.digest import Digest  # noqa: E402
from ci.praktika.parser import WorkflowConfigParser  # noqa: E402
from ci.workflows.master import master_test_build_jobs  # noqa: E402

_MASTER = "MasterCI"
_TESTS = "MasterTests"
_SHARED_BUILDS = [
    "Build (amd_debug)",
    "Build (amd_asan_ubsan)",
    "Build (amd_tsan)",
    "Build (amd_msan)",
    "Build (arm_asan_ubsan)",
    "Build (arm_debug)",
    "Build (arm_tsan)",
    "Build (arm_msan)",
    "Build (amd_release)",
    "Build (arm_release)",
]


def _mangled(name, parse=True):
    """The workflow as praktika runs it: mangled, and optionally parsed as the
    YAML generator and the runtime parse it."""
    from ci.praktika.mangle import _get_workflows

    workflow = _get_workflows(name=name)[0]
    if parse:
        WorkflowConfigParser(workflow).parse()
    return workflow


def _job(workflow, name):
    for job in workflow.jobs:
        if job.name == name:
            return job
    raise AssertionError(f"{workflow.name} has no job {name!r}")


def _digest(workflow, job_name):
    """The job's cache digest as `CacheRunnerHooks.configure` computes it.

    Docker digests are pinned to one fake value per image: both workflows
    declare the same images, and the real values only depend on the tree.
    """
    artifact_configs = {a.name: a for a in workflow.artifacts}
    docker_digests = {d.name: "docker" for d in workflow.dockers}
    return Digest().calc_job_digest(
        _job(workflow, job_name), docker_digests, artifact_configs
    )


@pytest.fixture(scope="module")
def workflows():
    return _mangled(_MASTER), _mangled(_TESTS)


class TestBuildsAreSharedWithMasterCI:
    @pytest.mark.parametrize("build", _SHARED_BUILDS)
    def test_digest_matches_master(self, workflows, build):
        master, tests = workflows
        assert _digest(tests, build) == _digest(master, build)

    def test_parsing_does_not_change_the_digest(self, workflows):
        # The two workflows have different consumers of the shared builds; the
        # parsed job graph must not leak into the key.
        master, tests = workflows
        unparsed = _mangled(_TESTS, parse=False)
        for build in _SHARED_BUILDS:
            assert _digest(unparsed, build) == _digest(tests, build), build

    def test_the_shared_builds_are_the_ones_the_tests_need(self, workflows):
        _, tests = workflows
        builds = [j.name for j in tests.jobs if j.name.startswith("Build")]
        assert sorted(builds) == sorted(_SHARED_BUILDS)
        assert sorted(j.name for j in master_test_build_jobs) == sorted(_SHARED_BUILDS)
        provided = {a for j in tests.jobs for a in j.provides} | {j.name for j in tests.jobs}
        for job in tests.jobs:
            assert set(job.requires) <= provided, job.name

    def test_master_runs_no_test_jobs(self, workflows):
        master, tests = workflows
        prefixes = ("Unit tests", "Integration tests", "Stateless tests", "Stress test")
        assert not [j.name for j in master.jobs if j.name.startswith(prefixes)]
        assert [j.name for j in tests.jobs if j.name.startswith(prefixes)]

    def test_master_does_not_filter_builds_by_changed_files(self, workflows):
        # The gate accepts a skipped MasterCI build as done. That is only right if
        # a skip means a cache hit for the current digest, never "not affected".
        master, _ = workflows
        assert not master.enable_job_filtering_by_changes

    def test_an_untagged_artifact_would_not_match(self, workflows):
        # Mutation arm: the equality above must depend on the artifact configs,
        # so dropping the retention tags on this side alone breaks it.
        master, tests = workflows
        build = "Build (amd_release)"
        untagged = dataclasses.replace(
            tests,
            artifacts=[
                dataclasses.replace(
                    a, ext={k: v for k, v in a.ext.items() if k != "tags"}
                )
                for a in tests.artifacts
            ],
        )
        assert any(a.ext.get("tags") for a in tests.artifacts)
        assert _digest(untagged, build) != _digest(master, build)


class TestGateWaitsForTheSharedBuilds:
    def test_gate_waits_for_every_shared_build(self):
        # A shared build the gate does not wait for could still be running in
        # MasterCI at cache lookup time and be built a second time here.
        assert sorted(
            j.name for j in master_tests_gate.master_test_build_jobs
        ) == sorted(_SHARED_BUILDS)

    def test_config_job_outlives_the_wait(self, workflows):
        _, tests = workflows
        config_job = _job(tests, "Config Workflow")
        assert config_job.timeout > master_tests_gate.WAIT_TIMEOUT_SEC


def _patch_wait(
    monkeypatch, *, polls=0, absent_polls=0, missing_poll=None, failed_refreshes=0
):
    """Put the wait loop on a simulated clock and return its (call log, state).

    `_master_run` reports no run for the first `absent_polls` polls and a run
    after that, whose builds report done once `_run_jobs` has been polled more
    than `polls` times. `None` for either never ends that wait. `missing_poll`
    makes that one poll report no run whatever `absent_polls` says, which is how
    a run that is seen and then momentarily unlisted is expressed. The first
    `failed_refreshes` authentications report failure. `state["now"]` is the
    simulated elapsed time and `state["polls"]` the `_run_jobs` poll count.
    """
    gate = master_tests_gate
    log = []
    state = {"now": 0.0, "polls": 0, "run_polls": 0, "auths": 0}

    class _FakeTime:
        @staticmethod
        def monotonic():
            return state["now"]

        @staticmethod
        def sleep(seconds):
            # Logged: it is the only iteration boundary the log has.
            log.append(("sleep", seconds))
            state["now"] += seconds

    class _Env:
        REPOSITORY = "ClickHouse/ClickHouse"
        SHA = "0" * 40
        BRANCH = gate.BASE_BRANCH
        EVENT_TYPE = "dispatch"
        RUN_ID = "1"
        JOB_KV_DATA = {}

        @classmethod
        def get(cls):
            return cls

        @classmethod
        def dump(cls):
            pass

    class _GHAuth:
        @staticmethod
        def auth(workflow=None, force=False, no_strict=False):
            log.append(("auth", workflow, force, no_strict))
            state["auths"] += 1
            return state["auths"] > failed_refreshes

    def _master_run(repo, sha):
        log.append(("gh", "master_run"))
        state["run_polls"] += 1
        if state["run_polls"] == missing_poll:
            return None
        if absent_polls is None or state["run_polls"] <= absent_polls:
            return None
        return "42", "in_progress"

    def _run_jobs(repo, run_id):
        log.append(("gh", "run_jobs"))
        state["polls"] += 1
        pending = polls is None or state["polls"] <= polls
        status = ("in_progress", "") if pending else ("completed", "success")
        names = [gate.CONFIG_JOB_NAME, *[j.name for j in master_test_build_jobs]]
        return {name: status for name in names}

    monkeypatch.setattr(gate, "time", _FakeTime)
    monkeypatch.setattr(gate, "_Environment", _Env)
    monkeypatch.setattr(gate, "GHAuth", _GHAuth)
    monkeypatch.setattr(gate, "_master_run", _master_run)
    monkeypatch.setattr(gate, "_run_jobs", _run_jobs)
    monkeypatch.setattr(gate, "_tests_runs", lambda repo: [])
    monkeypatch.setattr(gate, "_set_batch_authors", lambda env, runs: None)
    return log, state


class TestTheWaitFailsFastOnAnAbsentMasterRun:
    # GitHub dropped the push event of 47576593b538 on 2026-11-22, so MasterCI
    # never got a run on it and never would. The gate read that as a run still
    # to come, polled for 302 minutes, and timed out run 45081243175.

    def test_a_permanently_absent_run_fails_before_the_build_timeout(self, monkeypatch):
        gate = master_tests_gate
        _, state = _patch_wait(monkeypatch, absent_polls=None)
        # `TimeoutError` is an `OSError`, so this does not catch the build wait.
        with pytest.raises(RuntimeError, match="no MasterCI run"):
            gate.wait_for_master_builds()
        # The loop polls, tests `now > deadline`, then sleeps, so a raise lands
        # in `(deadline, deadline + poll]`. Bracketing it against the absent
        # budget is what rules out this path firing off the build deadline.
        assert gate.RUN_ABSENT_TIMEOUT_SEC < state["now"]
        assert state["now"] <= gate.RUN_ABSENT_TIMEOUT_SEC + gate.POLL_INTERVAL_SEC
        assert state["polls"] == 0, "it waited on builds of a run that does not exist"

    def test_the_build_timeout_is_what_fires_without_the_absent_budget(
        self, monkeypatch
    ):
        # Anti-vacuity: with the absent budget out of reach the loop behaves as
        # it did before it existed, so the arm above tests the new branch and
        # not merely that an absent run raises something.
        gate = master_tests_gate
        monkeypatch.setattr(gate, "RUN_ABSENT_TIMEOUT_SEC", gate.WAIT_TIMEOUT_SEC * 2)
        _, state = _patch_wait(monkeypatch, absent_polls=None)
        with pytest.raises(TimeoutError, match=r"\['MasterCI run'\]"):
            gate.wait_for_master_builds()
        # Bracketed off the build wait, the deadline that fires here: the absent
        # budget is patched out of reach above and so bounds nothing.
        assert gate.WAIT_TIMEOUT_SEC < state["now"]
        # Upper bound: it waited out that deadline and no more, so the absent
        # budget contributed nothing once it was moved past the build wait.
        assert state["now"] <= gate.WAIT_TIMEOUT_SEC + gate.POLL_INTERVAL_SEC

    @pytest.mark.parametrize("absent_polls", [1, 5])
    def test_a_slow_dispatch_is_still_waited_for(self, monkeypatch, absent_polls):
        # The run of a commit whose dispatch lagged must not be given up on.
        gate = master_tests_gate
        _, state = _patch_wait(monkeypatch, absent_polls=absent_polls, polls=1)
        assert gate.wait_for_master_builds()
        assert state["now"] < gate.RUN_ABSENT_TIMEOUT_SEC

    def test_an_unfinished_run_still_waits_out_the_build_timeout(self, monkeypatch):
        # The queue-lag path: the run exists, so the short budget must not
        # cannibalise the hours the builds are allowed to take.
        gate = master_tests_gate
        _, state = _patch_wait(monkeypatch, polls=None)
        with pytest.raises(TimeoutError, match=r"Build \("):
            gate.wait_for_master_builds()
        assert gate.WAIT_TIMEOUT_SEC < state["now"]
        assert state["now"] <= gate.WAIT_TIMEOUT_SEC + gate.POLL_INTERVAL_SEC

    @pytest.mark.parametrize("missing_poll", [11, 60, 299])
    def test_a_run_seen_then_missing_keeps_the_build_budget(
        self, monkeypatch, missing_poll
    ):
        # An empty `workflow_runs` array is an HTTP 200, so `strict=True` does
        # not raise on it and one such read reaches the absent branch. The
        # pending list must still name a build, not the run.
        gate = master_tests_gate
        _, state = _patch_wait(monkeypatch, polls=None, missing_poll=missing_poll)
        with pytest.raises(TimeoutError, match=r"Build \("):
            gate.wait_for_master_builds()
        assert gate.WAIT_TIMEOUT_SEC < state["now"]
        assert state["now"] <= gate.WAIT_TIMEOUT_SEC + gate.POLL_INTERVAL_SEC

    def test_the_absent_budget_is_shorter_than_the_build_wait(self):
        gate = master_tests_gate
        assert gate.POLL_INTERVAL_SEC < gate.RUN_ABSENT_TIMEOUT_SEC
        assert gate.RUN_ABSENT_TIMEOUT_SEC < gate.WAIT_TIMEOUT_SEC


class TestTheWaitRefreshesTheGHToken:
    # The Config Workflow mints one installation token before the pre-hooks and
    # those expire in about an hour, so a wait this long has to re-mint or every
    # `gh api` in the loop fails with "Bad credentials (HTTP 401)".

    @staticmethod
    def _drive(monkeypatch, polls, failed_refreshes=0):
        """Run the wait loop until MasterCI reports the builds done after
        `polls` polls, and return what it called in order."""
        log, state = _patch_wait(
            monkeypatch, polls=polls, failed_refreshes=failed_refreshes
        )
        assert master_tests_gate.wait_for_master_builds()
        assert state["polls"] == polls + 1
        return log, state["now"]

    # A GitHub App installation token lives about an hour and the minting lambda
    # may hand back one cached for ten minutes
    # (tests/ci/mint_token_trusted_lambda/app.py), so the usable floor is 50
    # minutes; a failed mint retries one poll later and must still land inside it.
    _TOKEN_LIFETIME_SEC = 3600
    _MINTER_CACHE_TTL_SEC = 10 * 60
    # The fake clock advances only in `sleep`, so an iteration's two blocking
    # `gh api` calls are free here while a real one pays for them.
    _LOOP_WORK_MARGIN_SEC = 120

    def test_the_refresh_interval_is_under_the_token_lifetime(self):
        gate = master_tests_gate
        assert (
            gate.GH_AUTH_REFRESH_SEC
            + gate.POLL_INTERVAL_SEC
            + self._LOOP_WORK_MARGIN_SEC
            <= self._TOKEN_LIFETIME_SEC - self._MINTER_CACHE_TTL_SEC
        )
        assert gate.GH_AUTH_REFRESH_SEC < gate.WAIT_TIMEOUT_SEC

    def test_the_refresh_is_forced_and_not_per_iteration(self, monkeypatch):
        # `GHAuth.auth` mints at most once per process, so a refresh that does
        # not force is a no-op and the fix would be inert.
        gate = master_tests_gate
        polls = 95
        log, elapsed = self._drive(monkeypatch, polls)
        auths = [entry for entry in log if entry[0] == "auth"]
        assert auths, "the wait made no gh authentication"
        for _, workflow, force, no_strict in auths:
            assert force is True
            assert no_strict is True
            # Resolving a workflow here re-mangles the shared jobs and changes
            # their cache keys, so the refresh must pass none.
            assert workflow is None
        assert len(auths) == int(elapsed // gate.GH_AUTH_REFRESH_SEC)
        assert len(auths) < polls

    def test_a_failed_refresh_is_retried_on_the_next_poll(self, monkeypatch):
        # `GHAuth.auth(no_strict=True)` reports failure by returning False
        # instead of raising. A failure that consumed the interval would defer
        # the next attempt by half an hour, past the token's expiry.
        log, _ = self._drive(monkeypatch, 95, failed_refreshes=1)
        polls_before_auth = []
        polls = 0
        for kind, *rest in log:
            if kind == "auth":
                polls_before_auth.append(polls)
            elif rest == ["run_jobs"]:
                polls += 1
        assert len(polls_before_auth) >= 2, log
        assert polls_before_auth[1] - polls_before_auth[0] == 1

    def test_the_refresh_precedes_the_api_calls_of_its_iteration(self, monkeypatch):
        # An expired token is refreshed before it is used, not after the first
        # `gh api` of the iteration has already failed.
        log, _ = self._drive(monkeypatch, 95)
        assert any(
            entry[0] == "auth" for entry in log
        ), "the wait made no gh authentication"
        for index, entry in enumerate(log):
            if entry[0] == "auth":
                assert log[index + 1] == ("gh", "master_run"), log[index : index + 2]
                # Not after the calls of its own iteration: an `auth` either
                # opens the log or follows a `sleep` boundary.
                assert index == 0 or log[index - 1][0] == "sleep", log[
                    index - 1 : index + 1
                ]

    def test_the_refresh_lambda_is_the_global_one(self, workflows):
        # The refresh passes no workflow, so the global setting is what selects
        # the lambda that mints the token.
        from praktika.settings import Settings

        _, tests = workflows
        assert not tests.gh_auth_lambda_name
        assert Settings.GH_AUTH_LAMBDA_NAME


class TestDigestDoesNotDependOnTheHost:
    # Each workflow computes the digests in its own Config Workflow, on whatever
    # runner it gets. On 2026-10-11 two `t3.large` runners of the private repository
    # reported these memory sizes (2 pages apart), and the shared builds got
    # different digests in MasterCI and PrivateMasterTests.
    _OBSERVED_MEMORY = (8200642560, 8200650752)

    @staticmethod
    def _docker_command(memory, monkeypatch):
        import importlib

        import ci.defs.job_configs as job_configs

        # Patch the `Utils` the module itself imported (through the bare `praktika`
        # package, a different module object than `ci.praktika`).
        monkeypatch.setattr(
            job_configs.Utils, "physical_memory", staticmethod(lambda: memory)
        )
        try:
            return importlib.reload(job_configs).BINARY_DOCKER_COMMAND
        finally:
            monkeypatch.undo()
            importlib.reload(job_configs)

    def test_build_docker_command_is_the_same_on_both_runners(self, monkeypatch):
        commands = {
            self._docker_command(memory, monkeypatch)
            for memory in self._OBSERVED_MEMORY
        }
        assert len(commands) == 1, commands

    def test_shared_builds_use_the_build_docker_command(self, workflows):
        from ci.defs.job_configs import BINARY_DOCKER_COMMAND

        for workflow in workflows:
            for build in _SHARED_BUILDS:
                assert _job(workflow, build).run_in_docker == BINARY_DOCKER_COMMAND, (
                    workflow.name,
                    build,
                )


class TestStartMasterTests:
    # A run's Config Workflow resets the report of its commit before any hook runs, so a
    # run on an already tested head must never be started: deciding to skip inside the run
    # would replace the head's failing report with a green one.
    _HEAD = "h" * 40

    @staticmethod
    def _decide(monkeypatch, runs, config_ok=()):
        monkeypatch.setattr(
            master_tests_gate, "_config_succeeded", lambda repo, run_id: run_id in config_ok
        )
        return master_tests_gate.master_tests_run_needed("repo", TestStartMasterTests._HEAD, runs)

    def test_a_new_head_is_started(self, monkeypatch):
        needed, _ = self._decide(monkeypatch, [(2, "o" * 40, "completed")], config_ok={2})
        assert needed

    def test_a_tested_head_is_not_started_again(self, monkeypatch):
        needed, reason = self._decide(monkeypatch, [(2, self._HEAD, "completed")], config_ok={2})
        assert not needed
        assert "already tested" in reason

    @pytest.mark.parametrize("status", ["queued", "in_progress", "waiting"])
    def test_a_head_with_an_unfinished_run_is_not_started_again(self, monkeypatch, status):
        needed, _ = self._decide(monkeypatch, [(2, self._HEAD, status)])
        assert not needed

    def test_a_head_whose_runs_tested_nothing_is_started(self, monkeypatch):
        # Config Workflow failed (a MasterCI build failed, or the wait timed out).
        needed, _ = self._decide(monkeypatch, [(3, self._HEAD, "completed"), (2, self._HEAD, "completed")])
        assert needed

    def test_master_tests_only_runs_when_dispatched(self, workflows):
        _, tests = workflows
        assert tests.event == "dispatch"
        assert not tests.cron_schedules
        assert not tests.workflow_filter_hooks

    def test_hourly_starts_master_tests(self):
        from ci.workflows.hourly import workflow as hourly

        assert hourly.cron_schedules == ["0 * * * *"]
        job = _job(hourly, "Start MasterTests")
        assert "master_tests_gate.py" in job.command
        assert [s.name for s in job.secrets] == [master_tests_gate.ROBOT_TOKEN_SECRET_NAME]
        assert master_tests_gate.ROBOT_TOKEN_SECRET_NAME in [s.name for s in hourly.secrets]
