"""The change that follows a release on master: the list of versions
(`utils/list-versions/version_date.tsv`), the changelog of the release
(`docs/changelogs/<tag>.md`), `SECURITY.md` and the version in the Dockerfiles.

The release job used to push it to master directly, past the merge queue. Every push
to master moves the base of the queue, and the queue throws away all the merge groups
it is building: the releases of a day come one after another on an afternoon, about
50 minutes apart, and over 2026-12-17 to 2026-12-20 thirteen of these pushes
discarded 163 workflow runs in flight.

Now the change goes through the merge queue as a pull request, which disturbs nobody:
it is appended to the queue and merged when its turn comes. The release job makes the
commit on top of master, pushes it to the branch `auto/<tag>`, opens the pull request
and adds it to the queue at once.

At once, because the job does not wait for the checks of the pull request. GitHub
takes a pull request into the queue only when `Mergeable Check` and `CH Inc sync` are
green on its head, and waiting for them is what this job did until 2026-08: the
pull request was added about an hour after it was opened, or not at all when
`CH Inc sync` was late, and then a person had to do it. So the job posts the two
statuses itself, only on the commit it has just made. What they stand for is checked
where it matters: the merge group of the pull request runs the checks of the queue,
which a direct push never got. The pull request has the `do not test` label, so its
own workflow runs the style check and nothing else.

It converges by the state, not by the run: every run looks at all the releases of the
last `PENDING_RELEASE_DAYS` days. A release whose changelog is on master is done. One
whose pull request is in the queue is on its way. Anything else (no pull request, one
that the queue removed, one that conflicts with master) is generated again on top of
the current master and added to the queue again. So a release job that failed here is
completed by the next one.
"""

import os
import re
import shlex
import tempfile
import time
import traceback
from typing import Dict, List, Optional

from ci.praktika.gh import GH
from ci.praktika.git import Git
from ci.praktika.settings import Settings
from ci.praktika.utils import Shell

# As in `utils/list-versions/list-versions.sh`.
RELEASE_TAG_PATTERNS = ("v*-lts", "v*-stable")
# How far back to look for releases without a changelog on master. Enough for the job
# to be broken for two weeks without losing a release; not everything, because many
# releases before 2026-11 have no changelog there and are not going to get one.
PENDING_RELEASE_DAYS = 14

CHANGELOGS_DIR = "docs/changelogs"
# What the generation touches besides the changelog. The Dockerfiles by their
# directories, as `utils/list-versions/update-docker-version.sh` finds them: a list of
# their names here would have to follow every new or renamed image.
GENERATED_PATHS = (
    "utils/list-versions/version_date.tsv",
    "SECURITY.md",
    "docker/keeper",
    "docker/server",
)

# The statuses GitHub requires on the head of a pull request to take it into the merge
# queue (the ruleset of master), see the module description. The second one is `SYNC`
# of `ci/defs/defs.py`, which cannot be imported here: the release job runs without
# `./ci` in its `PYTHONPATH`.
REQUIRED_STATUSES = (Settings.READY_FOR_MERGE_CUSTOM_STATUS_NAME, "CH Inc sync")
REQUIRED_STATUS_DESCRIPTION = "Release changelog: checked in the merge queue"
# GitHub computes whether a new pull request can be merged for some seconds, and
# refuses to add it to the queue until then.
ENQUEUE_ATTEMPTS = 10
ENQUEUE_DELAY_S = 30

_PULL_REQUESTS_QUERY = """
query($owner: String!, $name: String!, $branch: String!) {
  repository(owner: $owner, name: $name) {
    pullRequests(headRefName: $branch, baseRefName: "master", states: OPEN, first: 20) {
      nodes { number headRefOid isInMergeQueue isCrossRepository }
    }
  }
}
"""


def changelog_path(release_tag: str) -> str:
    return f"{CHANGELOGS_DIR}/{release_tag}.md"


def changelog_branch(release_tag: str) -> str:
    return f"auto/{release_tag}"


def commit_message(release_tag: str) -> str:
    return f"Update version_date.tsv and changelogs after {release_tag}"


def pull_request_title(release_tag: str) -> str:
    return f"Update version_date.tsv and changelog after {release_tag}"


def pull_request_body(release_tag: str) -> str:
    return (
        f"{commit_message(release_tag)}\n\n"
        "### Changelog category (leave one):\n"
        "- Not for changelog (changelog entry is not required)\n"
    )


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


def require_release_branch(release_tag: str) -> None:
    """`changelog.py` limits its search of pull requests on GitHub to the release
    branch of a patch release (`base:<branch>`) only if `git show-ref` finds the
    branch. If it does not, the tool says so in its log and goes on with the search
    over the whole repository: 1353 pull requests instead of 39 for one patch release
    of 2026-12, each of them one more request. With the filter the changelog of a
    patch release takes about 40 seconds; the one release of that month whose search
    has no filter by design, the first of its version, took 888. Fail instead: the
    branches are there after a fetch of all the heads."""
    branch, patch = release_branch_and_patch(release_tag)
    assert patch == 1 or Shell.check(f"git show-ref --quiet {branch}"), (
        f"the release branch [{branch}] of [{release_tag}] is not fetched: "
        f"changelog.py would search the pull requests of the whole repository"
    )


def find_pull_request(release_tag: str, repo: str) -> Optional[Dict]:
    """The open pull request of `auto/<tag>` into master, from this repository: a
    branch of a fork with this name is nobody's changelog."""
    owner, name = repo.split("/", 1)
    data = GH._gh_graphql_json(
        _PULL_REQUESTS_QUERY,
        {"owner": owner, "name": name, "branch": changelog_branch(release_tag)},
    )
    own = [
        node
        for node in data["data"]["repository"]["pullRequests"]["nodes"]
        if not node["isCrossRepository"]
    ]
    assert len(own) <= 1, f"several open pull requests of one branch: {own}"
    if not own:
        return None
    return {
        "number": own[0]["number"],
        "head_sha": own[0]["headRefOid"],
        "in_queue": own[0]["isInMergeQueue"],
    }


def generate(release_tag: str, repo_path: str) -> None:
    """Generate the changelog of the release and the files derived from the list of
    versions, in the working tree, on top of the current master, and stage them."""
    require_release_branch(release_tag)
    # On top of the current master, not of the commit the job was started from an
    # hour ago: the Dockerfiles are rewritten in place, and a copy made on an older
    # commit would take back what master changed in them since.
    Shell.check("git checkout --quiet -f origin/master", strict=True, verbose=True)
    uid = os.getuid()
    gid = os.getgid()
    tag = shlex.quote(release_tag)
    # Most pull requests of a release already have an entry in `CHANGELOG.md` on master, and `changelog.py` copies it. Requesting each of them from GitHub exhausts the hourly rate limit of the token: the script then sleeps until the limit is reset, and the job runs out of its time.
    changelog_on_master = "./ci/tmp/changelog_on_master.md"
    for cmd in [
        "echo 'List versions'",
        "./utils/list-versions/list-versions.sh"
        " > ./utils/list-versions/version_date.tsv",
        "echo 'Update docker version'",
        "./utils/list-versions/update-docker-version.sh",
        "echo 'Generate ChangeLog'",
        "docker pull clickhouse/style-test:latest",
        f"git show origin/master:CHANGELOG.md > {changelog_on_master}",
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
        "echo 'Generate Security'",
        "python3 ./utils/security-generator/generate_security.py > SECURITY.md",
        # What the generation touches, and nothing else of the tree.
        "git add -- "
        + " ".join(
            shlex.quote(f) for f in (changelog_path(release_tag),) + GENERATED_PATHS
        ),
        "git diff --cached",
    ]:
        Shell.check(cmd, strict=True, verbose=True)


def post_required_statuses(sha: str, repo: str) -> None:
    for name in REQUIRED_STATUSES:
        assert GH.post_commit_status(
            name=name,
            status="success",
            description=REQUIRED_STATUS_DESCRIPTION,
            url="",
            sha=sha,
            repo=repo,
        ), f"failed to post the status [{name}] on [{sha}]"


def create_pull_request(release_tag: str, repo: str) -> int:
    """Open the pull request of `auto/<tag>` and return its number."""
    with tempfile.NamedTemporaryFile(
        mode="w", suffix=".md", encoding="utf-8", delete=False
    ) as body_file:
        body_file.write(pull_request_body(release_tag))
    try:
        # Prints the URL of the pull request.
        output = GH.get_output_with_retries(
            f"gh pr create --repo {shlex.quote(repo)} --base master"
            f" --head {shlex.quote(changelog_branch(release_tag))}"
            f" --title {shlex.quote(pull_request_title(release_tag))}"
            f" --body-file {shlex.quote(body_file.name)}"
            # Its own workflow then runs the style check only, see the module description.
            f" --label 'do not test'",
            strict=True,
        )
    finally:
        os.unlink(body_file.name)
    number = re.search(r"/pull/(\d+)\s*$", output)
    assert number, f"no pull request number in the output of `gh pr create`: [{output}]"
    return int(number.group(1))


def add_changelog_to_merge_queue(
    release_tag: str, repo: str, repo_path: str, dry_run: bool
) -> str:
    """Make sure that the changelog of the release is on its way to master: returns
    what it found or did. A dry run generates the changelog and publishes nothing."""
    pull_request = None if dry_run else find_pull_request(release_tag, repo)
    if pull_request and pull_request["in_queue"]:
        return f"PR #{pull_request['number']} is in the merge queue"

    # No pull request, or one that is not in the queue: the queue removed it, or it
    # conflicts with master, or nobody added it. Its head is not looked at, it is
    # replaced: the statuses below go only on a commit made here.
    generate(release_tag, repo_path)
    if dry_run:
        return "generated (dry run)"
    if Shell.check("git diff --cached --quiet"):
        return "nothing to commit: the changelog is on master"
    Shell.check(
        "git -c user.email=robot-clickhouse@users.noreply.github.com"
        " -c user.name=robot-clickhouse"
        f" commit --quiet -m {shlex.quote(commit_message(release_tag))}",
        strict=True,
        verbose=True,
    )
    sha = Shell.get_output("git rev-parse HEAD", strict=True).strip()
    # Forced: the branch can exist from the pull request that is being replaced.
    Git.push(
        repo,
        f"HEAD:refs/heads/{changelog_branch(release_tag)}",
        force=True,
        strict=True,
        retries=3,
    )
    post_required_statuses(sha, repo)
    if pull_request:
        number = pull_request["number"]
    else:
        number = create_pull_request(release_tag, repo)
    assert Git.enqueue_pull_request(
        number, repo, retries=ENQUEUE_ATTEMPTS, delay=ENQUEUE_DELAY_S
    ), f"failed to add PR #{number} of [{release_tag}] to the merge queue"
    return f"PR #{number} with [{sha}] is added to the merge queue"


def add_changelogs_to_merge_queue(
    repo: str, repo_path: str, dry_run: bool, release_tag: str = ""
) -> None:
    """`add_changelog_to_merge_queue` for `release_tag` and for every other release
    of the last days whose changelog is not on master. Needs the commit history, all
    the heads and the tags to be fetched. Leaves the checkout as it was."""
    original = Shell.get_output("git rev-parse --abbrev-ref HEAD", strict=True).strip()
    if original == "HEAD":
        original = Shell.get_output("git rev-parse HEAD", strict=True).strip()
    Shell.check(
        "git fetch --quiet --no-recurse-submodules origin"
        " '+refs/heads/master:refs/remotes/origin/master'",
        strict=True,
        verbose=True,
    )
    release_tags = pending_release_tags()
    # The release of this job first of all, whatever the date of its tag says.
    if release_tag and release_tag not in release_tags:
        on_master = Shell.get_output(
            f"git ls-tree --name-only origin/master -- "
            f"{shlex.quote(changelog_path(release_tag))}"
        ).strip()
        if not on_master:
            release_tags.append(release_tag)
    if not release_tags:
        print("Every release has its changelog on master - nothing to do")
        return
    print(f"Releases without a changelog on master: {release_tags}")
    failed = []
    try:
        for tag in release_tags:
            # One release must not keep the others from the queue.
            try:
                outcome = add_changelog_to_merge_queue(tag, repo, repo_path, dry_run)
                print(f"Changelog of [{tag}]: {outcome}")
            except Exception as e:
                traceback.print_exc()
                print(f"ERROR: changelog of [{tag}]: {e}")
                failed.append(tag)
    finally:
        Shell.check(
            f"git checkout --quiet -f {shlex.quote(original)}", verbose=True
        )
    assert not failed, f"the changelogs of {failed} are not in the merge queue"
