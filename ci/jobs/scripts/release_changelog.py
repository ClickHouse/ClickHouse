"""The commit that follows releases on master: the list of versions
(`utils/list-versions/version_date.tsv`), the changelog of every new release
(`docs/changelogs/<tag>.md`), `SECURITY.md` and the version in the Dockerfiles.

It is pushed to master directly, past the merge queue. Every such push moves the base of
the queue, and the queue throws away all the merge groups it is building: each release
job used to push its own commit, four in a row on an afternoon, about 50 minutes apart,
and over 2026-12-17 to 2026-12-20 thirteen of these pushes discarded 163 workflow
runs in flight. So the release job does not push it any more. One job
(`ci/jobs/release_changelogs_job.py`) pushes one commit for all the releases that are
not on master yet, at the hour when the queue is the least busy.
"""

import os
import shlex
import shutil
import tempfile
import time
from typing import List, Optional

from ci.praktika.git import Git
from ci.praktika.utils import Shell

# As in `utils/list-versions/list-versions.sh`.
RELEASE_TAG_PATTERNS = ("v*-lts", "v*-stable")
# How far back to look for releases without a changelog on master. Enough for the job
# to be broken for two weeks without losing a release; not everything, because many
# releases before 2026-11 have no changelog there and are not going to get one.
PENDING_RELEASE_DAYS = 14

CHANGELOGS_DIR = "docs/changelogs"
# The files the generation touches besides the changelogs.
GENERATED_FILES = (
    "utils/list-versions/version_date.tsv",
    "SECURITY.md",
    "docker/keeper/Dockerfile",
    "docker/keeper/Dockerfile.scratch",
    "docker/server/Dockerfile.alpine",
    "docker/server/Dockerfile.scratch",
    "docker/server/Dockerfile.ubuntu",
)


def changelog_path(release_tag: str) -> str:
    return f"{CHANGELOGS_DIR}/{release_tag}.md"


def select_pending_release_tags(
    tags_with_dates: List[tuple], changelogs_on_master: set, now: float
) -> List[str]:
    """`tags_with_dates` are `(creation time, tag)` of the release tags,
    `changelogs_on_master` the paths under `docs/changelogs` on master. Returns the
    tags of the last `PENDING_RELEASE_DAYS` days that have no changelog there, the
    oldest first."""
    cutoff = now - PENDING_RELEASE_DAYS * 24 * 3600
    return [
        tag
        for created, tag in sorted(tags_with_dates)
        if created >= cutoff and changelog_path(tag) not in changelogs_on_master
    ]


def pending_release_tags(now: Optional[float] = None) -> List[str]:
    """The releases whose changelog is not on `origin/master` yet. Needs the tags and
    `origin/master` to be fetched."""
    patterns = " ".join(shlex.quote(p) for p in RELEASE_TAG_PATTERNS)
    tags_with_dates = []
    for line in Shell.get_output(
        f"git tag --list {patterns} --format='%(creatordate:unix) %(refname:short)'",
        strict=True,
    ).splitlines():
        created, tag = line.split(" ", 1)
        tags_with_dates.append((int(created), tag))
    assert tags_with_dates, "no release tags: the tags are not fetched"
    changelogs_on_master = set(
        Shell.get_output(
            f"git ls-tree --name-only origin/master {CHANGELOGS_DIR}/", strict=True
        ).splitlines()
    )
    assert changelogs_on_master, f"no [{CHANGELOGS_DIR}] on origin/master"
    return select_pending_release_tags(
        tags_with_dates, changelogs_on_master, time.time() if now is None else now
    )


def release_branch_and_patch(release_tag: str) -> tuple:
    """`("26.8", 71)` of `v26.8.71.3-lts`, as `get_branch_and_patch_by_tag` of
    `ci/tools/changelog.py`."""
    major, minor, patch = release_tag.removeprefix("v").split(".")[:3]
    return f"{int(major)}.{int(minor)}", int(patch)


def require_release_branches(release_tags: List[str]) -> None:
    """`changelog.py` limits its search of pull requests on GitHub to the release
    branch of a patch release (`base:<branch>`) only if `git show-ref` finds the
    branch. If it does not, the tool says so in its log and goes on with the search
    over the whole repository: 1353 pull requests instead of 39 for one patch release
    of 2026-12, each of them one more request, which is how a changelog that takes
    40 seconds becomes one that waits for the rate limit of the token. Fail instead:
    the branches are there after a fetch of all the heads."""
    missing = sorted(
        {
            branch
            for branch, patch in map(release_branch_and_patch, release_tags)
            if patch > 1 and not Shell.check(f"git show-ref --quiet {branch}")
        }
    )
    assert not missing, (
        f"the release branches {missing} are not fetched: changelog.py would search "
        f"the pull requests of the whole repository"
    )


def commit_message(release_tags: List[str]) -> str:
    return "Update version_date.tsv and changelogs after " + ", ".join(release_tags)


def push_changelogs_to_master(
    release_tags: List[str], repo: str, repo_path: str, dry_run: bool
) -> None:
    """Generate the changelogs of `release_tags` and the files derived from the list of
    versions, and push them to master of `repo` as one commit. A dry run generates
    everything and publishes nothing."""
    assert release_tags, "no releases to make the changelogs of"
    require_release_branches(release_tags)
    uid = os.getuid()
    gid = os.getgid()
    # Most pull requests of a release already have an entry in `CHANGELOG.md` on master, and `changelog.py` copies it. Requesting each of them from GitHub exhausts the hourly rate limit of the token: the script then sleeps until the limit is reset, and the job runs out of its time.
    changelog_on_master = "./ci/tmp/changelog_on_master.md"
    commands = [
        "echo 'List versions'",
        "./utils/list-versions/list-versions.sh"
        " > ./utils/list-versions/version_date.tsv",
        "echo 'Update docker version'",
        "./utils/list-versions/update-docker-version.sh",
        "echo 'Generate ChangeLog'",
        "docker pull clickhouse/style-test:latest",
        f"git show origin/master:CHANGELOG.md > {changelog_on_master}",
    ]
    for release_tag in release_tags:
        tag = shlex.quote(release_tag)
        commands += [
            # changelog.py runs in the container (no host gh session): the robot token goes in via -e GH_TOKEN / --gh-user-or-token, and the string carries $GH_TOKEN, not its value.
            f"CI=1 docker run -u {uid}:{gid} -e PYTHONUNBUFFERED=1 -e CI=1"
            f" -e GH_TOKEN --network=host --volume='{repo_path}:/wd' --workdir=/wd"
            f" clickhouse/style-test:latest"
            f" ./ci/tools/changelog.py -v --debug-helpers"
            f' --gh-user-or-token "$GH_TOKEN"'
            f" --jobs=5"
            # An entry of an AI agent says who merged the pull request, which takes a token that can read the private membership of the organization. Whether the robot token can is not known here, and a release must not fail over a citation: without it these entries are written as before, and changelog.py logs an error.
            f" --allow-missing-merged-by"
            f" --reuse-entries-from={changelog_on_master}"
            f" --output=./{CHANGELOGS_DIR}/{tag}.md {tag}",
            f"git add ./{CHANGELOGS_DIR}/{tag}.md",
        ]
    commands += [
        "echo 'Generate Security'",
        "python3 ./utils/security-generator/generate_security.py > SECURITY.md",
        "git diff HEAD",
    ]
    for cmd in commands:
        Shell.check(cmd, strict=True, verbose=True)

    # A dry run generates the changelogs but publishes nothing.
    if dry_run:
        return

    Shell.check(
        "git config user.email robot-clickhouse@users.noreply.github.com"
        " && git config user.name robot-clickhouse",
        strict=True,
    )
    # The exact files the generation above touches; scanned vs HEAD + untracked.
    pathspec = " ".join(
        shlex.quote(f)
        for f in list(GENERATED_FILES) + [changelog_path(tag) for tag in release_tags]
    )
    changed = Shell.get_output(f"git diff --name-only HEAD -- {pathspec}", strict=True)
    untracked = Shell.get_output(
        f"git ls-files --others --exclude-standard -- {pathspec}", strict=True
    )
    artifact_files = sorted(
        {f for f in changed.splitlines() + untracked.splitlines() if f.strip()}
    )
    assert artifact_files, "no changelog artifacts were generated"
    # Back up the generated files; the checkout below discards the worktree.
    backup_dir = tempfile.mkdtemp(prefix="changelog-artifacts-")
    for f in artifact_files:
        dst = os.path.join(backup_dir, f)
        os.makedirs(os.path.dirname(dst) or ".", exist_ok=True)
        shutil.copy2(f, dst)
    try:
        Shell.check(
            "git fetch --quiet origin master && git checkout -f FETCH_HEAD",
            strict=True,
        )
        for f in artifact_files:
            os.makedirs(os.path.dirname(f) or ".", exist_ok=True)
            shutil.copy2(os.path.join(backup_dir, f), f)
        Shell.check(
            "git add -- " + " ".join(shlex.quote(f) for f in artifact_files),
            strict=True,
        )
        # Already on master (rerun) — nothing to push.
        if Shell.check("git diff --cached --quiet"):
            print("ChangeLogs already on master — nothing to push")
            return
        Shell.check(
            f"git commit -m {shlex.quote(commit_message(release_tags))}", strict=True
        )
        Git.push(
            repo,
            "HEAD:refs/heads/master",
            strict=True,
            retries=3,
            rebase_retries=5,
        )
    finally:
        shutil.rmtree(backup_dir, ignore_errors=True)
