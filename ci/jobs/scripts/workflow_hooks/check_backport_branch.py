import sys

from ci.praktika.info import Info
from ci.praktika.utils import Shell

if __name__ == "__main__":
    info = Info()
    if info.workflow_name == "BackportPR":
        assert info.base_branch

        if info.fork_name != info.repo_name:
            print(
                f"ERROR: Backport PR comes from a fork [{info.fork_name}]. "
                f"Only internal contributions are allowed for release branches."
            )
            sys.exit(-1)

        # Ensure base branch is fetched.
        # We use treeless fetch (--filter=tree:0) and no-tags to minimize data transfer.
        Shell.check(
            f"git fetch --no-tags --prune --no-recurse-submodules --filter=tree:0 origin +{info.base_branch}:{info.base_branch}",
            verbose=True,
            strict=True,
            retries=5,
        )
        num_commits = int(
            Shell.get_output_or_raise(
                f"git rev-list --count {info.base_branch}..{info.sha}"
            )
        )
        if num_commits == 0:
            print(f"ERROR: No commits found between {info.base_branch} and {info.sha}")
            sys.exit(-1)

        if num_commits > 50:
            print(
                f"ERROR: Number of commits between {info.sha} and {info.base_branch} is {num_commits}. "
                f"Backport PR should have between 1 and 50 commits."
            )
            sys.exit(-1)

        if not info.get_changed_files():
            print("ERROR: No Files changed in the Backport PR.")
            sys.exit(-1)
    else:
        assert False, f"Unsupported workflow name [{info.workflow_name}]"
