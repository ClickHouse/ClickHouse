"""ClickHouse new-release-branch pipeline job.

Cuts a new release branch off the master tip: pushes the master version bump
on the cut, then the release tag and the branch, then bumps the branch version
and opens the release PR. Run by the `CreateReleaseBranch` workflow; the patch
release is the separate `release_job.py` / `CreateRelease` workflow. Each flow
is a single linear step sequence in its own file.

INVARIANT: every run starts in a clean, empty GitHub Actions `_work` directory -
the runner is ephemeral and the workspace is a fresh `actions/checkout` (a depth-1
shallow clone). There is NO state carried over from a previous run. So do not add
"in case a previous run left X on a reused runner" defenses here: there is no
reuse. The repo is always shallow at the start (hence the unconditional
`--unshallow`), and no leftover files/branches/credentials can exist.
"""

import os
from pathlib import Path

from ci.praktika.gh import GH
from ci.praktika.git import Git
from ci.praktika.info import Info
from ci.praktika.result import Result
from ci.praktika.utils import Shell, Utils
from ci.jobs.scripts.create_release import GIT_PREFIX, GITHUB_REPOSITORY

REPO_PATH = Utils.cwd()

RELEASE_INFO_FILE = "/tmp/release_info.json"
TEST_BRANCH = "master_test"
TYPO_FILE = "docs/changelogs/archive/v21.6.1.6891-prestable.md"


def _push_typo_fix(dry_run: bool):
    token_user = GH.api(
        "graphql",
        method="POST",
        fields={"query": "{viewer{login}}"},
        jq=".data.viewer.login",
        strict=True,
    )
    print(f"gh session of [{token_user}]")
    Shell.check(
        f"{GIT_PREFIX} fetch --quiet origin {TEST_BRANCH}"
        f" && {GIT_PREFIX} checkout --detach FETCH_HEAD",
        strict=True,
        verbose=True,
    )
    typo_file = Path(REPO_PATH, TYPO_FILE)
    text = typo_file.read_text()
    assert "enviroment" in text, f"no `enviroment` in {TYPO_FILE} on {TEST_BRANCH}"
    if not dry_run:
        typo_file.write_text(text.replace("enviroment", "environment"))
    Shell.check(
        f"{GIT_PREFIX} commit '{TYPO_FILE}' -m 'Typo fix, testing a push'",
        strict=True,
        dry_run=dry_run,
        verbose=True,
    )
    Git.push(
        GITHUB_REPOSITORY,
        f"HEAD:refs/heads/{TEST_BRANCH}",
        dry_run=dry_run,
        strict=True,
        retries=3,
        git_prefix=GIT_PREFIX,
    )


def main():
    stopwatch = Utils.Stopwatch()

    # Parameters come from the workflow inputs (workflow_dispatch / workflow_call),
    # read via praktika Info - there is no CLI.
    def _wi(name: str) -> str:
        value = Info.get_workflow_input_value(name)
        return "" if value is None else str(value)

    dry_run = _wi("dry-run").lower() == "true"
    dry_run_flag = "--dry-run" if dry_run else ""

    # Drop a release-info file left by a previous release; "Prepare Release Info"
    # writes a fresh stub, so from here it exists only if that step ran this attempt.
    if os.path.exists(RELEASE_INFO_FILE):
        os.remove(RELEASE_INFO_FILE)

    original_branch = Shell.get_output("git rev-parse --abbrev-ref HEAD", strict=True)

    results = []
    ok = True

    def step(**kwargs):
        nonlocal ok
        if not ok:
            return
        results.append(Result.from_commands_run(**kwargs))
        if results[-1].status != Result.Status.OK:
            ok = False

    step(
        name="Fetch Repository History (treeless)",
        command=[
            # The default refspec of `origin` is every branch: restrict the history and the tags to master.
            "git fetch --quiet --filter=tree:0 --unshallow --no-recurse-submodules origin '+refs/heads/master:refs/remotes/origin/master'",
            "git fetch --quiet --tags --no-recurse-submodules origin '+refs/heads/master:refs/remotes/origin/master'",
        ],
        workdir=REPO_PATH,
    )

    step(
        name="Configure Git Auth for Release Pushes",
        command=[
            # Release pushes must use the robot token (not the checkout's
            # GITHUB_TOKEN extraheader) to carry the right permissions and trigger
            # ReleaseBranchCI.
            "git config --unset-all http.https://github.com/.extraheader || true",
            "gh auth setup-git",
        ],
        workdir=REPO_PATH,
    )

    step(
        name="Push a typo fix",
        command=lambda: _push_typo_fix(dry_run),
        workdir=REPO_PATH,
    )

    # Always restore git state (Result.from_commands_run, not step(), so it runs
    # after a failure too).
    results.append(
        Result.from_commands_run(
            name="Checkout Back",
            command=[f"git checkout {original_branch}"],
            workdir=REPO_PATH,
        )
    )
    if results[-1].status != Result.Status.OK:
        ok = False

    # Post status only when prepare ran this attempt (else RELEASE_INFO_FILE is
    # absent and --post-status would raise FileNotFoundError).
    if os.path.exists(RELEASE_INFO_FILE):
        results.append(
            Result.from_commands_run(
                name="Post Slack Message",
                command=[
                    f"python3 ./ci/jobs/scripts/create_release.py --post-status"
                    f" {dry_run_flag}".strip()
                ],
                workdir=REPO_PATH,
            )
        )

    # Remove the env script holding the write-scoped release PAT so it does not
    # persist in ci/tmp for a later job on a reused runner.
    def cleanup_credentials():
        Path(REPO_PATH, "ci/tmp/praktika_setup_env.sh").unlink(missing_ok=True)

    results.append(
        Result.from_commands_run(
            name="Clean Up Credentials",
            command=cleanup_credentials,
            workdir=REPO_PATH,
        )
    )

    log_files = [RELEASE_INFO_FILE] if os.path.isfile(RELEASE_INFO_FILE) else []
    Result.create_from(
        results=results, stopwatch=stopwatch, files=log_files
    ).complete_job()


if __name__ == "__main__":
    main()
