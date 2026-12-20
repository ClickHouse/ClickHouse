"""Pushes the changelogs of the new releases to master, as one commit.

The release job (`ci/jobs/release_job.py`) makes a release and leaves master alone.
This job runs once a day and makes one commit for every release that has no changelog
on master yet, see `ci/jobs/scripts/release_changelog.py` for the commit and for why it
is not pushed after each release.

The setup is the one of the release job: a fresh checkout on an ephemeral runner, the
whole commit history and the tags, and the robot token for the push.
"""

import argparse
import os
from pathlib import Path

from ci.jobs.scripts.create_release import GITHUB_REPOSITORY
from ci.jobs.scripts.release_changelog import (
    pending_release_tags,
    push_changelogs_to_master,
)
from ci.praktika.info import Info
from ci.praktika.result import Result
from ci.praktika.secret import Secret
from ci.praktika.utils import Utils

# The token of the release job: master takes a direct push only from it.
_GH_TOKEN_SECRET = Secret.Config(
    name="/github-tokens/robot-1",
    type=Secret.Type.AWS_SSM_PARAMETER,
)

REPO_PATH = Utils.cwd()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
        description="Pushes the changelogs of the new releases to master",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Generate the changelogs, do not commit and do not push",
    )
    args = parser.parse_args()
    if not args.dry_run:
        # workflow_dispatch passes strings, workflow_call native types
        value = Info.get_workflow_input_value("dry-run")
        args.dry_run = str(value or "").lower() == "true"
    return args


def main():
    stopwatch = Utils.Stopwatch()
    args = parse_args()

    # Exported once for the whole job, so that the commands refer to `$GH_TOKEN` and
    # the value never gets into the log (see the release job).
    os.environ["GH_TOKEN"] = _GH_TOKEN_SECRET.get_value()

    results = []

    def step(**kwargs):
        if results and results[-1].status != Result.Status.OK:
            return
        results.append(Result.from_commands_run(**kwargs))

    step(
        name="Fetch Repository History (treeless)",
        command=[
            # The changelog needs every commit between two release tags, not the
            # files of that history, see the same step of the release job.
            "git fetch --quiet --filter=tree:0 --unshallow --no-recurse-submodules origin",
            # All the heads, not only master: `changelog.py` searches GitHub for the
            # pull requests of a patch release by its release branch, and only if it
            # finds the branch here. Without it the search is not limited to the
            # branch and returns the pull requests of the whole repository for
            # these days (see `require_release_branches`).
            "git fetch --quiet --no-recurse-submodules origin '+refs/heads/*:refs/remotes/origin/*'",
            "git fetch --quiet --tags --no-recurse-submodules origin",
        ],
        workdir=REPO_PATH,
    )

    step(
        name="Configure Git Auth for the Push",
        command=[
            # The checkout authenticates `origin` with the default GITHUB_TOKEN through
            # an http extraheader. The push to master must use the robot token.
            "git config --unset-all http.https://github.com/.extraheader || true",
            "gh auth setup-git",
        ],
        workdir=REPO_PATH,
    )

    def push_changelogs():
        release_tags = pending_release_tags()
        if not release_tags:
            print("Every release has its changelog on master - nothing to do")
            return
        print(f"Releases without a changelog on master: {release_tags}")
        push_changelogs_to_master(
            release_tags,
            repo=GITHUB_REPOSITORY,
            repo_path=REPO_PATH,
            dry_run=args.dry_run,
        )

    # A private repository releases during an embargo; the changelog goes to public master after it.
    if GITHUB_REPOSITORY == "ClickHouse/ClickHouse":
        step(
            name="Bump Changelogs and Push to master",
            command=push_changelogs,
            workdir=REPO_PATH,
        )

    # Always: the env script holds the robot token, and it must not stay in `ci/tmp`.
    results.append(
        Result.from_commands_run(
            name="Clean Up Credentials",
            command=lambda: Path(REPO_PATH, "ci/tmp/praktika_setup_env.sh").unlink(
                missing_ok=True
            ),
            workdir=REPO_PATH,
        )
    )

    Result.create_from(results=results, stopwatch=stopwatch).complete_job()


if __name__ == "__main__":
    main()
