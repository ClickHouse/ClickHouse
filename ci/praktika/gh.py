import base64
import dataclasses
import html
import json
import os
import re
import shutil
import shlex
import sys
import tempfile
import time
import traceback
from pathlib import Path, PurePosixPath
from typing import Dict, List, Optional, Union

from praktika._environment import _Environment
from praktika.info import Info
from praktika.result import Result
from praktika.settings import Settings
from praktika.utils import Shell

# `out` and `err` are API- or user-controlled and unbounded, while the fields identifying the
# failure (command, exit code, attempt count) are short. Cap the unbounded ones so a caller
# that bounds the whole message, or a log reader, still sees the cause.
_GH_DIAGNOSTIC_FIELD_LIMIT = 300

# Retry policy for direct HTTP reads of the GitHub API (GH.api_get). Separate from
# Settings.MAX_RETRIES_GH, which bounds `gh` CLI invocations: the CLI needs a token even
# for a public read, so the two paths have different failure classes and budgets.
API_GET_RETRIES_COUNT = 5
API_GET_RETRY_SLEEP = 3
# Cap the growth so that raising the retry count extends the total window rather than
# exploding a single sleep.
API_GET_RETRY_MAX_BACKOFF = 60
# Statuses transient by definition. Everything else keeps the flat per-attempt sleep:
# telling a transient 403 from a terminal one needs a body match this cannot do.
API_GET_RETRYABLE_STATUSES = frozenset({429})
# How many times an `on_http_error` callback may restart the attempt budget. Bounds the
# reset path, which skips the sleep, so a callback that always accepts cannot spin.
API_GET_MAX_BUDGET_RESETS = 1


def _elide(text, limit=_GH_DIAGNOSTIC_FIELD_LIMIT):
    """`text` capped at `limit`, with an explicit marker so a reader can tell it was cut."""
    if len(text) <= limit:
        return text
    return f"{text[:limit]}...(+{len(text) - limit} chars elided)"


def _issue_search_query(terms):
    """Build an ANDed GitHub search query: each multi-part name becomes a phrase of its parts."""
    parts_list = []
    for term in terms:
        parts = [p for p in re.split(r"[^0-9A-Za-z]+", term) if p]
        if len(parts) == 1:
            parts_list.append(parts[0])
        elif parts:
            parts_list.append('"' + " ".join(parts) + '"')
    if not parts_list:
        raise ValueError(f"No searchable word in terms: {terms}")
    return " ".join(parts_list)


class GH:
    _changed_file_statuses_cache: Dict[str, Dict[str, str]] = {}

    class FileStatus:
        ADDED = "added"
        COPIED = "copied"
        MODIFIED = "modified"
        REMOVED = "removed"
        RENAMED = "renamed"
        RENAMED_FROM = "renamed_from"

    @dataclasses.dataclass
    class GHIssue:
        title: str
        body: str
        labels: List[str]
        author: str
        url: str
        updated_at: str
        created_at: str
        number: int
        is_closed: bool = False

        @property
        def html_url(self):
            """Alias for url field for compatibility"""
            return self.url

        @property
        def state(self):
            """Backwards compatibility property for state field"""
            return "closed" if self.is_closed else "open"

        @classmethod
        def from_gh_json(cls, json_data):
            state_str = json_data.get("state", "open").lower()
            return cls(
                title=json_data["title"],
                body=json_data["body"],
                labels=[label["name"] for label in json_data["labels"]],
                author=json_data["author"]["login"],
                url=json_data["url"],
                updated_at=json_data["updatedAt"],
                created_at=json_data["createdAt"],
                number=json_data["number"],
                is_closed=(state_str == "closed"),
            )

    @dataclasses.dataclass
    class CommitStatus:
        state: str
        description: str
        url: str
        context: str

    PUSH_MAX_COMMITS = 50  # bound of the push walk; the merge queue merges at most 5 entries at once
    COMMIT_FILES_LIMIT = 3000  # GitHub lists at most 3000 files of a commit, over all pages

    @classmethod
    def get_changed_file_statuses(cls, strict=False) -> Optional[Dict[str, str]]:
        """Changed path -> status, fetched once from GitHub file metadata.

        Current file paths keep GitHub's own status values. For renames, the old
        path is also included as ``renamed_from`` so callers that only consume
        ``changed_files`` still see both sides of the rename.
        """
        info = Info()
        res = None

        if not info.is_local_run:
            repo_name = info.repo_name
            sha = info.sha
        else:
            repo_url = Shell.get_output("git config --get remote.origin.url", strict=True)
            repo_name = cls._repo_name_from_git_remote_url(repo_url)
            if not repo_name:
                raise RuntimeError(
                    f"Failed to extract repository name from remote URL [{repo_url}]"
                )
            sha = Shell.get_output("git rev-parse HEAD", strict=True)

        assert repo_name
        print(repo_name)

        # In a merge-queue run PR_NUMBER is 0, but the queue entry is built for
        # exactly one PR (parsed from the merge group head ref). Use that PR's
        # paginated files list: the merge group SHA is a merge commit, and the
        # commits API caps a commit's file list at 300 entries.
        pr_number = info.pr_number
        if pr_number <= 0 and info.is_merge_queue_event:
            pr_number = info.linked_pr_number
            if pr_number <= 0 and strict:
                # The linked PR number could not be parsed from the merge group
                # head ref. Falling back to `repos/{repo}/commits/{sha}` would
                # reintroduce the 300-entry cap this branch exists to avoid, so a
                # large PR could silently lose changed test files and turn the
                # merge-queue targeted checks into a false green. Fail closed instead:
                # a merge-queue run always corresponds to exactly one PR, so a
                # missing linked PR number is a real fault, not a skip condition.
                raise RuntimeError(
                    "Merge-queue run has no linked PR number (could not parse it "
                    "from the merge group head ref); refusing to fall back to the "
                    "capped commits API for changed-file detection."
                )

        before = info.env.PUSH_BEFORE_SHA if info.is_push_event and pr_number <= 0 else ""
        if pr_number > 0:
            command = f"gh api repos/{repo_name}/pulls/{pr_number}/files --paginate"
            cache_key = f"pr:{repo_name}:{pr_number}"
        else:
            command = f"gh api repos/{repo_name}/commits/{sha}"
            if before:
                cache_key = f"commit:{repo_name}:{before}..{sha}"
            else:
                cache_key = f"commit:{repo_name}:{sha}"

        if cache_key in cls._changed_file_statuses_cache:
            return dict(cls._changed_file_statuses_cache[cache_key])

        if before:
            res = cls._get_push_file_statuses(repo_name, sha, before)
            if res is None and strict:
                raise RuntimeError(
                    f"Failed to get the changed files of the push {before}..{sha}"
                )
            if res is not None:
                cls._changed_file_statuses_cache[cache_key] = dict(res)
            return res

        # The GitHub API call is an idempotent read that occasionally fails with
        # a transient error (rate limiting, a 5xx, or a GraphQL "Something went
        # wrong" hiccup). Retry a few times with a small backoff so a momentary
        # blip does not take down the whole workflow. Every non-zero exit code
        # is treated as retryable: this is a read, so a spurious retry is cheap
        # and we cannot reliably tell transient from permanent errors apart by
        # the exit code alone.
        attempts = 5
        last_exit_code = 0
        last_err = ""
        last_out = ""
        for attempt in range(attempts):
            exit_code, out, err = Shell.get_res_stdout_stderr(command)
            if exit_code == 0:
                try:
                    res = cls._parse_changed_file_statuses(
                        out, is_pull_request=pr_number > 0
                    )
                    cls._changed_file_statuses_cache[cache_key] = dict(res)
                    break
                except (KeyError, TypeError, json.JSONDecodeError) as ex:
                    err = f"Failed to parse changed file metadata: {ex}"

            last_exit_code, last_err, last_out = exit_code, err, out
            print(
                f"Failed to get changed file metadata, attempt [{attempt + 1}/{attempts}], "
                f"exit code [{exit_code}], stderr [{err}]"
            )
            if attempt + 1 < attempts:
                time.sleep(attempt + 1)

        if res is None:
            # Surface the actual command, exit code and stderr so the failure is
            # diagnosable directly from the report, instead of resurfacing later
            # as a confusing "NoneType is not iterable" in a downstream consumer
            # that read the (never stored) changed files from the KV data.
            message = (
                f"Failed to retrieve changed file metadata after {attempts} attempts.\n"
                f"  command:   {command}\n"
                f"  exit code: {last_exit_code}\n"
                f"  stderr:    {last_err}\n"
                f"  stdout:    {last_out}"
            )
            print(message)
            if strict:
                raise RuntimeError(message)

        return res

    @classmethod
    def _get_push_file_statuses(cls, repo_name, sha, before) -> Optional[Dict[str, str]]:
        """The changed files of a push are those of every commit it added (the merge queue
        fast-forwards the branch over several merges at once): walk first parents from `sha`
        down to `before`, reading all pages of each commit's files. `None` when they cannot
        all be known, since a partial list would filter out jobs the missing files affect."""
        if not re.fullmatch(r"[0-9a-f]{40}", before) or not before.strip("0"):
            # an all-zero `before` is a created branch: all of it is new
            print(f"WARNING: the push has no previous head [{before}], the changed files are unknown")
            return None
        # Record each path's newest and oldest per-commit status so the net status
        # over `before..sha` has range semantics: existence at `sha` comes from the
        # newest commit that touched the path, and the added-vs-modified distinction
        # from the oldest (i.e. whether the path already existed at `before`). A
        # plain tip-only status would, for a file added early and modified later,
        # report "modified" and hide it from get_added_files.
        newest = {}
        oldest = {}
        commit = sha
        for _ in range(cls.PUSH_MAX_COMMITS):
            output = cls.get_output_with_retries(
                f"gh api repos/{repo_name}/commits/{commit} --paginate"
            )
            try:
                pages = cls._json_loads_paginated(output)
                files = [file_obj for page in pages for file_obj in page["files"]]
                parent = pages[0]["parents"][0]["sha"]
                commit_statuses = cls._statuses_from_files(files)
            except (KeyError, IndexError, TypeError, ValueError):
                break
            if len(files) >= cls.COMMIT_FILES_LIMIT:
                break
            for path, status in commit_statuses.items():
                newest.setdefault(path, status)  # first seen == newest commit
                oldest[path] = status  # last seen == oldest commit
            if parent == before:
                return cls._net_push_statuses(newest, oldest)
            commit = parent
        print(f"WARNING: failed to read all files of the push {before}..{sha}, the changed files are unknown")
        return None

    @classmethod
    def _net_push_statuses(cls, newest, oldest) -> Dict[str, str]:
        """Collapse per-path newest/oldest per-commit statuses into the net status
        over the pushed range. The newest commit decides whether the path still
        exists at `sha`; the oldest decides whether it existed at `before`."""
        S = cls.FileStatus
        result = {}
        for path, newest_status in newest.items():
            if newest_status in (S.REMOVED, S.RENAMED_FROM):
                result[path] = S.REMOVED
            elif oldest[path] in (S.ADDED, S.COPIED):
                result[path] = S.ADDED
            elif oldest[path] == S.RENAMED:
                result[path] = S.RENAMED
            else:
                result[path] = S.MODIFIED
        return result

    @classmethod
    def get_changed_files(cls, strict=False) -> Optional[List[str]]:
        statuses = cls.get_changed_file_statuses(strict=strict)
        return cls.changed_files_from_statuses(statuses)

    @classmethod
    def get_added_files(cls, strict=False) -> Optional[List[str]]:
        info = Info()
        if info.pr_number <= 0 and not info.is_merge_queue_event:
            return []

        statuses = cls.get_changed_file_statuses(strict=strict)
        return cls.added_files_from_statuses(statuses)

    @staticmethod
    def changed_files_from_statuses(
        statuses: Optional[Dict[str, str]]
    ) -> Optional[List[str]]:
        if statuses is None:
            return None
        return list(statuses)

    @classmethod
    def added_files_from_statuses(
        cls, statuses: Optional[Dict[str, str]]
    ) -> Optional[List[str]]:
        if statuses is None:
            return None
        added_statuses = (
            cls.FileStatus.ADDED,
            cls.FileStatus.COPIED,
            cls.FileStatus.RENAMED,
        )
        return [
            path
            for path, status in statuses.items()
            if status in added_statuses
        ]

    @classmethod
    def _parse_changed_file_statuses(cls, output, is_pull_request) -> Dict[str, str]:
        if is_pull_request:
            files = cls._json_loads_paginated(output)
        else:
            files = json.loads(output).get("files", [])
        return cls._statuses_from_files(files)

    @classmethod
    def _statuses_from_files(cls, files) -> Dict[str, str]:
        statuses = {}
        rename_sources = []
        for file_obj in files:
            filename = file_obj["filename"]
            status = file_obj["status"]
            statuses[filename] = status
            previous_filename = file_obj.get("previous_filename")
            if status == cls.FileStatus.RENAMED and previous_filename:
                rename_sources.append(previous_filename)
        # Apply rename sources only where no current path claims them, so a
        # file that is both a rename source and a real current path (e.g. `a`
        # renamed to `b` while a new `a` is added) keeps its actual status.
        for previous_filename in rename_sources:
            statuses.setdefault(previous_filename, cls.FileStatus.RENAMED_FROM)
        return statuses

    @staticmethod
    def _repo_name_from_git_remote_url(repo_url: str) -> str:
        match = re.match(
            r"^(?:https?://[^/]+/|git@[^:]+:|ssh://git@[^/]+/)([^/\s]+/[^/\s]+?)(?:\.git)?/?$",
            repo_url,
        )
        return match.group(1) if match else ""

    @staticmethod
    def _normalize_gh_pages_destination(destination_dir: str) -> str:
        destination_dir = (destination_dir or "").strip().strip("/")
        if not destination_dir:
            return ""

        parts = PurePosixPath(destination_dir).parts
        if any(part in ("", ".", "..") for part in parts):
            raise ValueError(f"Invalid GitHub Pages destination [{destination_dir}]")

        return PurePosixPath(*parts).as_posix()

    @staticmethod
    def _git_env_with_token(temp_root: Path, token: str) -> Dict[str, str]:
        if not token:
            raise RuntimeError("GitHub Pages publish requires a GitHub token")

        token_file = temp_root / "github-token"
        askpass_file = temp_root / "git-askpass.sh"
        token_file.write_text(token, encoding="utf-8")
        os.chmod(token_file, 0o600)
        askpass_file.write_text(
            "#!/bin/sh\n"
            'case "$1" in\n'
            "  *Username*) printf '%s\\n' 'x-access-token' ;;\n"
            f"  *) cat {shlex.quote(str(token_file))} ;;\n"
            "esac\n",
            encoding="utf-8",
        )
        os.chmod(askpass_file, 0o700)

        env = os.environ.copy()
        env["GIT_ASKPASS"] = str(askpass_file)
        env["GIT_TERMINAL_PROMPT"] = "0"
        return env

    @classmethod
    def gh_pages_url(cls, repo="", destination_dir="") -> str:
        repo = repo or _Environment.get().REPOSITORY
        if not repo:
            repo_url = Shell.get_output(
                "git config --get remote.origin.url", strict=True
            )
            repo = cls._repo_name_from_git_remote_url(repo_url)
        if not repo:
            raise RuntimeError("Failed to resolve repository name for GitHub Pages")

        owner, name = repo.split("/", 1)
        destination_dir = cls._normalize_gh_pages_destination(destination_dir)
        suffix = f"/{destination_dir}" if destination_dir else ""
        return f"https://{owner.lower()}.github.io/{name}{suffix}/"

    @classmethod
    def _write_gh_pages_index(cls, worktree: Path):
        entries = []
        for item in sorted(worktree.iterdir(), key=lambda path: path.name.lower()):
            if item.name in {".git", ".nojekyll", "index.html"}:
                continue
            if item.name.startswith("."):
                continue
            href = f"{item.name}/" if item.is_dir() else item.name
            label = f"{item.name}/" if item.is_dir() else item.name
            entries.append((href, label))

        list_items = "\n".join(
            f'  <li><a href="{html.escape(href, quote=True)}">'
            f"{html.escape(label)}</a></li>"
            for href, label in entries
        )
        worktree.joinpath("index.html").write_text(
            "\n".join(
                [
                    "<!doctype html>",
                    '<html lang="en">',
                    "<head>",
                    '<meta charset="utf-8">',
                    '<meta name="viewport" content="width=device-width, initial-scale=1">',
                    "<title>Pages index</title>",
                    "</head>",
                    "<body>",
                    "<h1>Pages index</h1>",
                    "<ul>",
                    list_items,
                    "</ul>",
                    "</body>",
                    "</html>",
                    "",
                ]
            ),
            encoding="utf-8",
        )

    @classmethod
    def publish_gh_pages(
        cls,
        source_dir: str,
        destination_dir: str = "",
        branch: str = "gh-pages",
        commit_message: str = "",
        repo: str = "",
        no_jekyll: bool = True,
        github_token: str = "",
        git_user_name: str = "praktika[bot]",
        git_user_email: str = "praktika[bot]@users.noreply.github.com",
        verbose: bool = True,
        clean_destination: bool = True,
        update_root_index: bool = True,
    ) -> str:
        """Publish a local directory to a path on the repository's Pages branch.

        Publishes through Praktika's GitHub App token. Praktika jobs that call
        this should use ``Job.Config.enable_gh_auth=True`` so runner-side auth
        setup and token-minting permissions are available.
        """

        source = Path(source_dir).resolve()
        if not source.is_dir():
            raise FileNotFoundError(f"GitHub Pages source dir not found [{source}]")

        destination_dir = cls._normalize_gh_pages_destination(destination_dir)
        repo = repo or _Environment.get().REPOSITORY
        if not repo:
            repo_url = Shell.get_output(
                "git config --get remote.origin.url", strict=True
            )
            repo = cls._repo_name_from_git_remote_url(repo_url)
        if not repo:
            raise RuntimeError("Failed to resolve repository name for GitHub Pages")

        temp_root = tempfile.mkdtemp(prefix="praktika-gh-pages-")
        worktree = Path(temp_root) / "worktree"
        remote_name = f"praktika-gh-pages-{os.getpid()}"
        safe_branch = shlex.quote(branch)
        safe_remote_name = shlex.quote(remote_name)
        git_env = None
        remote_added = False
        try:
            if not github_token:
                from praktika.gh_auth import GHAuth

                github_token = GHAuth.get_installation_token(
                    required_permissions={"contents": "write"}
                )
            git_env = cls._git_env_with_token(Path(temp_root), github_token)
            remote_url = f"https://github.com/{repo}.git"
            Shell.check(
                f"git remote add {safe_remote_name} {shlex.quote(remote_url)}",
                strict=True,
                verbose=verbose,
            )
            remote_added = True
            branch_exists = (
                Shell.run(
                    f"git ls-remote --exit-code --heads {safe_remote_name} {safe_branch}",
                    verbose=verbose,
                    env=git_env,
                )
                == 0
            )
            if branch_exists:
                remote_branch_ref = shlex.quote(f"{remote_name}/{branch}")
                fetch_refspec = shlex.quote(
                    f"+refs/heads/{branch}:refs/remotes/{remote_name}/{branch}"
                )
                Shell.check(
                    f"git fetch --depth=1 {safe_remote_name} {fetch_refspec}",
                    strict=True,
                    verbose=verbose,
                    env=git_env,
                )
                Shell.check(
                    "git worktree add --detach "
                    f"{shlex.quote(str(worktree))} {remote_branch_ref}",
                    strict=True,
                    verbose=verbose,
                )
            else:
                Shell.check(
                    f"git worktree add --detach {shlex.quote(str(worktree))}",
                    strict=True,
                    verbose=verbose,
                )
                Shell.check(
                    f"git -C {shlex.quote(str(worktree))} checkout --orphan {safe_branch}",
                    strict=True,
                    verbose=verbose,
                )
                Shell.check(
                    f"git -C {shlex.quote(str(worktree))} rm -rf --ignore-unmatch .",
                    strict=True,
                    verbose=verbose,
                )

            target = worktree / destination_dir if destination_dir else worktree
            if target.exists() and clean_destination:
                if target == worktree:
                    # Publishing to the Pages root: clear the contents but keep
                    # the worktree's own .git link, else it stops being a git
                    # working tree and every later git command fails.
                    for item in worktree.iterdir():
                        if item.name == ".git":
                            continue
                        if item.is_dir():
                            shutil.rmtree(item)
                        else:
                            item.unlink()
                elif target.is_dir():
                    shutil.rmtree(target)
                else:
                    target.unlink()
            elif target.exists() and not target.is_dir():
                raise RuntimeError(
                    f"GitHub Pages destination is not a directory [{target}]"
                )
            target.mkdir(parents=True, exist_ok=True)

            for item in source.iterdir():
                destination = target / item.name
                if item.is_dir():
                    shutil.copytree(
                        item, destination, dirs_exist_ok=not clean_destination
                    )
                else:
                    shutil.copy2(item, destination)
            if not any(target.iterdir()):
                raise RuntimeError(
                    f"No GitHub Pages files copied from [{source}] to [{target}]"
                )

            if no_jekyll:
                (worktree / ".nojekyll").touch()
            if update_root_index and destination_dir:
                cls._write_gh_pages_index(worktree)

            Shell.check(
                "git -C "
                f"{shlex.quote(str(worktree))} config user.name "
                f"{shlex.quote(git_user_name)}",
                strict=True,
                verbose=verbose,
            )
            Shell.check(
                "git -C "
                f"{shlex.quote(str(worktree))} config user.email "
                f"{shlex.quote(git_user_email)}",
                strict=True,
                verbose=verbose,
            )
            Shell.check(
                f"git -C {shlex.quote(str(worktree))} add -A",
                strict=True,
                verbose=verbose,
            )
            force_add_path = "." if target == worktree else str(target.relative_to(worktree))
            Shell.check(
                f"git -C {shlex.quote(str(worktree))} add -f -A -- {shlex.quote(force_add_path)}",
                strict=True,
                verbose=verbose,
            )
            if (
                Shell.run(
                    f"git -C {shlex.quote(str(worktree))} diff --cached --quiet",
                    verbose=verbose,
                )
                == 0
            ):
                print("No GitHub Pages changes to publish")
                return cls.gh_pages_url(repo=repo, destination_dir=destination_dir)

            commit_message = (
                commit_message or f"Publish GitHub Pages from {source.name}"
            )
            Shell.check(
                f"git -C {shlex.quote(str(worktree))} commit -m {shlex.quote(commit_message)}",
                strict=True,
                verbose=verbose,
            )
            Shell.check(
                f"git -C {shlex.quote(str(worktree))} push {safe_remote_name} HEAD:{safe_branch}",
                strict=True,
                verbose=verbose,
                env=git_env,
            )
            url = cls.gh_pages_url(repo=repo, destination_dir=destination_dir)
            print(f"Published GitHub Pages: {url}")
            return url
        finally:
            if worktree.exists():
                Shell.run(
                    f"git worktree remove --force {shlex.quote(str(worktree))}",
                    verbose=verbose,
                )
            if remote_added:
                Shell.run(
                    f"git remote remove {safe_remote_name}",
                    verbose=verbose,
                    env=git_env,
                )
            shutil.rmtree(temp_root, ignore_errors=True)

    @classmethod
    def api_get(
        cls,
        url,
        retries=API_GET_RETRIES_COUNT,
        sleep=API_GET_RETRY_SLEEP,
        timeout=30,
        on_http_error=None,
        **kwargs,
    ):
        """GET a GitHub API url over HTTP, retrying transient failures.

        Transport errors and the statuses in ``API_GET_RETRYABLE_STATUSES`` (plus every
        5xx) grow the delay as ``sleep * 2 ** (attempt - 1)``, capped at
        ``API_GET_RETRY_MAX_BACKOFF``; any other status keeps a flat ``sleep``, so a
        terminal 4xx is not turned into a long wait. The growth base is the caller's
        ``sleep``, so a caller passing 0 still gets no sleep at all.

        Raises ``RuntimeError`` once the budget is spent. It never returns a falsy
        response, which a caller could not tell apart from an empty result.

        ``on_http_error(exc)`` returning True restarts the attempt budget without
        sleeping, so a caller can retry under different credentials. It is honoured at
        most ``API_GET_MAX_BUDGET_RESETS`` times; past that the status is handled as an
        ordinary error. It is not forwarded to ``requests.get``.
        """
        # Imported here so that `GH` and `Runner` can be imported without `requests`.
        import requests

        exc = None
        attempt = 0
        resets = 0
        while attempt < retries:
            attempt += 1
            # A transport failure carries no status; a response status downgrades this.
            grow_backoff = True
            try:
                response = requests.get(url, timeout=timeout, **kwargs)
                response.raise_for_status()
                return response
            except requests.HTTPError as e:
                exc = e
                if (
                    on_http_error is not None
                    and resets < API_GET_MAX_BUDGET_RESETS
                    and on_http_error(e)
                ):
                    resets += 1
                    attempt = 0
                    continue
                grow_backoff = (
                    e.response.status_code >= 500
                    or e.response.status_code in API_GET_RETRYABLE_STATUSES
                )
            except Exception as e:  # pylint: disable=broad-except
                exc = e

            if attempt < retries:
                delay = (
                    min(sleep * (2 ** (attempt - 1)), API_GET_RETRY_MAX_BACKOFF)
                    if grow_backoff
                    else sleep
                )
                # Callers parse this function's stdout (a release tag is read out of it),
                # so diagnostics belong on stderr.
                print(
                    f"WARNING: Exception [{_elide(str(exc))}] while getting [{url}], "
                    f"attempt {attempt} of {retries}, retrying in {delay} seconds",
                    file=sys.stderr,
                )
                time.sleep(delay)

        raise RuntimeError(f"Unable to request data from GH API: {url}") from exc

    @classmethod
    def do_command_with_retries(cls, command, verbose=False, strict=False):
        res = False
        retry_count = 0
        out, err = "", ""

        while retry_count < Settings.MAX_RETRIES_GH and not res:
            ret_code, out, err = Shell.get_res_stdout_stderr(command, verbose=verbose)
            res = ret_code == 0
            if not res and "Validation Failed" in err:
                print(f"ERROR: GH command validation error {[err]}")
                break
            if not res and "Bad credentials" in err:
                print("ERROR: GH credentials/auth failure")
                break
            if not res and "Resource not accessible" in err:
                print("ERROR: GH permissions failure")
                break
            if not res:
                retry_count += 1
                delay = min(2 ** (retry_count + 1), 60)
                time.sleep(delay)

        if not res:
            # Field order matters: this message can reach a public report page, so the
            # fields naming the cause come before the API-controlled output.
            message = (
                f"Failed to execute gh command [{command}] "
                f"after [{retry_count}] attempts err:[{_elide(err)}] out:[{_elide(out)}]"
            )
            print(f"ERROR: {message}")
            if strict:
                raise RuntimeError(message)
        return res

    @classmethod
    def get_output_with_retries(cls, command, verbose=False, strict=False, retries=None):
        """Run a read-style ``gh`` command and return its stdout.

        Mirrors :meth:`do_command_with_retries` but returns the captured
        stdout instead of a boolean. Use this for any GitHub API read
        (``gh api ...``, ``gh pr view ...``, ``gh pr diff ...``) that
        previously used :meth:`Shell.get_output` without retries — those
        calls would silently return an empty string on a transient 5xx
        and propagate as ``json.loads('')`` errors or empty-result bugs.

        Returns the trimmed stdout on success; an empty string if the
        command keeps failing after ``MAX_RETRIES_GH`` attempts.
        ``strict=True`` raises instead, so a caller can report why the
        read failed rather than be handed an empty string that is
        indistinguishable from an empty result.

        ``command`` may be a string or an argv list; a list is joined with
        ``shlex.join`` (the command runs through the shell).
        """
        if not isinstance(command, str):
            command = shlex.join(command)
        limit = Settings.MAX_RETRIES_GH if retries is None else retries
        retry_count = 0
        # Counted where the subprocess is invoked, so a non-retryable class that breaks out
        # of the loop still reports the attempt it made. retry_count counts retries taken.
        attempts = 0
        out, err, ret_code = "", "", -1
        while retry_count < limit:
            attempts += 1
            ret_code, out, err = Shell.get_res_stdout_stderr(command, verbose=verbose)
            if ret_code == 0:
                return out
            if "Validation Failed" in err:
                print(f"ERROR: GH command validation error {[err]}")
                break
            if "Bad credentials" in err:
                print("ERROR: GH credentials/auth failure")
                break
            if "Resource not accessible" in err:
                print("ERROR: GH permissions failure")
                break
            retry_count += 1
            delay = min(2 ** (retry_count + 1), 60)
            time.sleep(delay)

        # Field order matters: a caller may bound this message (it can reach a public report
        # page), so the fields naming the cause come before the API-controlled output.
        message = (
            f"Failed to execute gh command [{command}] exit_code:[{ret_code}] "
            f"after [{attempts}] attempts err:[{_elide(err)}] out:[{_elide(out)}]"
        )
        print(f"ERROR: {message}")
        if strict:
            raise RuntimeError(message)
        return ""

    @classmethod
    def api(
        cls,
        endpoint,
        method="GET",
        fields=None,
        jq=None,
        paginate=False,
        strict=False,
        retries=None,
        verbose=False,
        payload=None,
    ):
        """Run a REST ``gh api`` call with retries and return its stdout.

        ``method`` is always passed as ``-X`` so ``fields`` stay query params on a
        ``GET`` (``gh api`` switches to ``POST`` as soon as a field is present).
        ``fields`` are sent as ``-f`` string params (no typed or ``@file`` forms).
        Returns trimmed stdout ("" for a no-body response such as DELETE);
        ``strict=True`` raises on persistent failure instead of returning "".
        ``retries=1`` disables retrying, e.g. for a best-effort call whose
        expected failure (a 404) is not transient. ``payload`` (a dict) is sent
        as the JSON request body.
        """
        argv = ["gh", "api", "-X", method, endpoint]
        for key, value in (fields or {}).items():
            argv += ["-f", f"{key}={value}"]
        if jq:
            argv += ["--jq", jq]
        if paginate:
            argv.append("--paginate")
        if payload is None:
            return cls.get_output_with_retries(
                argv, verbose=verbose, strict=strict, retries=retries
            )
        # A JSON body (nested objects, nulls, booleans) cannot be expressed with -f fields.
        with tempfile.NamedTemporaryFile("w", suffix=".json", encoding="utf-8") as f:
            json.dump(payload, f)
            f.flush()
            return cls.get_output_with_retries(
                argv + ["--input", f.name], verbose=verbose, strict=strict, retries=retries
            )

    @classmethod
    def api_json(cls, endpoint, paginate=False, **kwargs):
        """``api`` that returns the parsed JSON response (None for an empty body) and
        raises on persistent failure. With ``paginate``, the pages are joined into one list."""
        out = cls.api(endpoint, paginate=paginate, strict=True, **kwargs)
        if not out:
            return None
        return cls._json_loads_paginated(out) if paginate else json.loads(out)

    @classmethod
    def _json_loads_paginated(cls, output):
        """Parse the output of a ``gh api --paginate`` call into a single list.

        ``gh api --paginate`` prints one JSON document per page, so on a
        resource with more than one page the output is a concatenation of
        several documents and ``json.loads`` fails with ``Extra data``. Decode
        the documents one after another and concatenate them, which also
        handles the single-page case unchanged.
        """
        decoder = json.JSONDecoder()
        result = []
        position = 0
        while position < len(output):
            if output[position].isspace():
                position += 1
                continue
            page, position = decoder.raw_decode(output, position)
            if isinstance(page, list):
                result.extend(page)
            else:
                result.append(page)
        return result

    @classmethod
    def _gh_graphql_json(cls, query, variables, verbose=False):
        """Run a GraphQL query via ``gh api graphql`` and return parsed JSON."""
        parts = [f"gh api graphql -f query={shlex.quote(query)}"]
        for k, v in variables.items():
            if isinstance(v, bool):
                parts.append(f"-F {k}={'true' if v else 'false'}")
            elif isinstance(v, int):
                parts.append(f"-F {k}={int(v)}")
            else:
                parts.append(f"-f {k}={shlex.quote(str(v))}")
        cmd = " ".join(parts)
        out = cls.get_output_with_retries(cmd, verbose=verbose)
        if not out:
            raise RuntimeError(f"gh api graphql failed (no output) for cmd [{cmd}]")
        try:
            data = json.loads(out)
        except json.JSONDecodeError as e:
            raise RuntimeError(
                f"gh api graphql returned non-JSON output [{out[:200]}]: {e}"
            )
        if "errors" in data and data["errors"]:
            raise RuntimeError(f"gh api graphql returned errors: {data['errors']}")
        return data

    @classmethod
    def list_pr_review_threads(cls, pr=None, repo=None, verbose=False):
        """Return all review threads on a PR via GraphQL.

        Each thread carries its node ``id``, ``isResolved``, ``isOutdated``,
        ``resolvedBy`` (``{login}`` or ``null``), ``path``, ``line``, and the
        full list of comments under it. Both the thread list and each thread's
        comments are paginated.
        """
        if not repo:
            repo = _Environment.get().REPOSITORY
        if not pr:
            pr = _Environment.get().PR_NUMBER
        owner, name = repo.split("/", 1)

        thread_query = (
            "query($owner:String!,$name:String!,$pr:Int!,$after:String){"
            "repository(owner:$owner,name:$name){"
            "pullRequest(number:$pr){"
            "reviewThreads(first:100,after:$after){"
            "pageInfo{hasNextPage endCursor}"
            "nodes{id isResolved isOutdated resolvedBy{login} path line "
            "comments(first:50){"
            "pageInfo{hasNextPage endCursor}"
            "nodes{databaseId createdAt author{login} viewerDidAuthor body path line originalLine}"
            "}}}}}}"
        )
        comments_query = (
            "query($id:ID!,$after:String!){"
            "node(id:$id){... on PullRequestReviewThread{"
            "comments(first:50,after:$after){"
            "pageInfo{hasNextPage endCursor}"
            "nodes{databaseId createdAt author{login} viewerDidAuthor body path line originalLine}"
            "}}}}"
        )

        threads = []
        thread_cursor = None
        while True:
            variables = {"owner": owner, "name": name, "pr": int(pr)}
            if thread_cursor is not None:
                variables["after"] = thread_cursor
            data = cls._gh_graphql_json(thread_query, variables, verbose=verbose)
            page = data["data"]["repository"]["pullRequest"]["reviewThreads"]
            for thread in page["nodes"]:
                comments = thread["comments"]
                while comments["pageInfo"]["hasNextPage"]:
                    sub = cls._gh_graphql_json(
                        comments_query,
                        {"id": thread["id"], "after": comments["pageInfo"]["endCursor"]},
                        verbose=verbose,
                    )
                    next_page = sub["data"]["node"]["comments"]
                    comments["nodes"].extend(next_page["nodes"])
                    comments["pageInfo"] = next_page["pageInfo"]
                threads.append(thread)
            if not page["pageInfo"]["hasNextPage"]:
                break
            thread_cursor = page["pageInfo"]["endCursor"]
        return threads

    @classmethod
    def search_issues(cls, terms, repos=None, verbose=False):
        """Search issues, open and closed, matching all terms.

        ANDs the terms and turns each multi-part name into a phrase of its parts, because GitHub
        search splits names on punctuation and `gh search issues` turns a quoted string into one
        exact phrase.
        """
        query = _issue_search_query(terms)
        if not repos:
            repos = [_Environment.get().REPOSITORY]
        issues = {}
        for repo in repos:
            argv = [
                "gh", "api", "-X", "GET", "search/issues",
                "-f", f"q={query} repo:{repo} type:issue",
                "-f", "per_page=100",
            ]  # fmt: skip
            output = cls.get_output_with_retries(argv, verbose=verbose, strict=True)
            result = json.loads(output)
            # A partial result could omit the issue that tracks the defect.
            if result["incomplete_results"]:
                raise RuntimeError(f"Search for [{query}] in [{repo}] timed out with incomplete results")
            if result["total_count"] > len(result["items"]):
                raise RuntimeError(
                    f"Search for [{query}] in [{repo}] matched {result['total_count']} issues, "
                    f"more than the {len(result['items'])} returned; add a more specific --term"
                )
            for item in result["items"]:
                issues.setdefault(
                    item["html_url"],
                    {
                        "number": item["number"],
                        "title": item["title"],
                        "url": item["html_url"],
                        "state": item["state"],
                        "state_reason": item.get("state_reason"),
                        "created_at": item["created_at"],
                        "author": (item.get("user") or {}).get("login"),
                        "repo": repo,
                    },
                )
        return list(issues.values())

    @classmethod
    def list_pr_referencing_issues(cls, pr=None, repo=None, verbose=False):
        """Return the issues, open and closed, whose body or comments link to a PR.

        Reads the cross-reference events of the PR timeline, which GitHub records when the issue
        is created, so unlike the search API it also returns issues created seconds ago.
        """
        if not repo:
            repo = _Environment.get().REPOSITORY
        if not pr:
            pr = _Environment.get().PR_NUMBER
        owner, name = repo.split("/", 1)

        query = (
            "query($owner:String!,$name:String!,$pr:Int!,$after:String){"
            "repository(owner:$owner,name:$name){"
            "pullRequest(number:$pr){"
            "timelineItems(first:100,after:$after,itemTypes:[CROSS_REFERENCED_EVENT]){"
            "pageInfo{hasNextPage endCursor}"
            "nodes{... on CrossReferencedEvent{source{__typename "
            "... on Issue{number title url state stateReason createdAt author{login}}"
            "}}}}}}}"
        )

        issues = {}
        cursor = None
        while True:
            variables = {"owner": owner, "name": name, "pr": int(pr)}
            if cursor is not None:
                variables["after"] = cursor
            data = cls._gh_graphql_json(query, variables, verbose=verbose)
            page = data["data"]["repository"]["pullRequest"]["timelineItems"]
            for node in page["nodes"]:
                source = node.get("source") or {}
                if source.get("__typename") == "Issue":
                    source.pop("__typename")
                    issues[source["url"]] = source
            if not page["pageInfo"]["hasNextPage"]:
                break
            cursor = page["pageInfo"]["endCursor"]
        return list(issues.values())

    @classmethod
    def post_pr_line_comment(
        cls,
        body_file,
        commit_id=None,
        path=None,
        line=None,
        side="RIGHT",
        in_reply_to=None,
        pr=None,
        repo=None,
    ):
        """Post an inline review comment on a specific line of a PR diff,
        or a reply on an existing inline thread.

        When ``in_reply_to`` is set, the comment is posted as a reply on
        the thread whose parent comment has that database id, and
        ``commit_id``/``path``/``line``/``side`` are ignored. Otherwise a
        new top-level inline comment is created at the given location and
        all four are required.

        The body is read from ``body_file`` and passed via ``-F body=@<file>``,
        which avoids two classes of bugs we have hit before:
          1) Newlines collapsing to literal `\\n` when the body is inlined.
          2) The body being posted as the literal `@<file>` string when a
             caller mistakenly uses `-f` (raw field) instead of `-F` (typed
             field with `@file` expansion).
        """
        if not repo:
            repo = _Environment.get().REPOSITORY
        if not pr:
            pr = _Environment.get().PR_NUMBER

        if not os.path.exists(body_file):
            raise FileNotFoundError(f"Body file [{body_file}] not found")
        if os.path.getsize(body_file) == 0:
            raise ValueError(f"Body file [{body_file}] is empty")

        if in_reply_to is not None:
            cmd = (
                f"gh api -X POST "
                f'-H "Accept: application/vnd.github.v3+json" '
                f'"/repos/{repo}/pulls/{pr}/comments/{int(in_reply_to)}/replies" '
                f"-F body=@{shlex.quote(body_file)}"
            )
        else:
            if commit_id is None or path is None or line is None:
                raise ValueError(
                    "post_pr_line_comment requires commit_id, path, and line "
                    "when in_reply_to is not set"
                )
            cmd = (
                f"gh api -X POST "
                f'-H "Accept: application/vnd.github.v3+json" '
                f'"/repos/{repo}/pulls/{pr}/comments" '
                f"-F body=@{shlex.quote(body_file)} "
                f"-f commit_id={shlex.quote(commit_id)} "
                f"-f path={shlex.quote(path)} "
                f"-F line={int(line)} "
                f"-f side={shlex.quote(side)}"
            )
        return cls.do_command_with_retries(cmd)

    @classmethod
    def post_pr_review(
        cls,
        commit_id,
        comments,
        body="",
        pr=None,
        repo=None,
    ):
        """Post all inline findings as a single ``COMMENT`` PR review (one
        review event, one notification) instead of many standalone inline
        comments.

        Only the ``COMMENT`` event is supported; this helper never approves or
        requests changes, so an empty review is always a no-op rather than a
        meaningful action.

        ``comments`` is a list of dicts, each describing one inline comment::

            {"path": <file>, "line": <int>, "side": "RIGHT"|"LEFT",
             "start_line": <int> (optional), "start_side": <str> (optional),
             "body_file": <path>}

        Each comment body is read from its ``body_file`` and the whole payload
        is assembled with ``json.dumps``, so multi-line Markdown is escaped
        correctly. This avoids the ``-f`` vs ``-F`` / literal ``@<file>`` and
        literal ``\\n`` footguns that standalone ``gh api`` calls have hit.

        GitHub rejects a ``COMMENT`` review with neither a body nor any
        comments, so when ``comments`` is empty and ``body`` is empty the call
        is skipped and True is returned.
        """
        if not repo:
            repo = _Environment.get().REPOSITORY
        if not pr:
            pr = _Environment.get().PR_NUMBER

        payload_comments = []
        for c in comments:
            body_file = c["body_file"]
            if not os.path.exists(body_file):
                raise FileNotFoundError(f"Body file [{body_file}] not found")
            if os.path.getsize(body_file) == 0:
                raise ValueError(f"Body file [{body_file}] is empty")
            with open(body_file, "r", encoding="utf-8") as f:
                comment = {"path": c["path"], "body": f.read()}
            if c.get("start_line") is not None:
                comment["start_line"] = int(c["start_line"])
                comment["start_side"] = c.get("start_side", c.get("side", "RIGHT"))
            comment["line"] = int(c["line"])
            comment["side"] = c.get("side", "RIGHT")
            payload_comments.append(comment)

        if not payload_comments and not body:
            print("No review body and no inline comments; skipping review post")
            return True

        payload = {"event": "COMMENT", "comments": payload_comments}
        if commit_id:
            payload["commit_id"] = commit_id
        if body:
            payload["body"] = body

        with tempfile.NamedTemporaryFile(
            mode="w", suffix=".json", delete=False, encoding="utf-8"
        ) as f:
            json.dump(payload, f)
            payload_file = f.name
        try:
            cmd = (
                f"gh api -X POST "
                f'-H "Accept: application/vnd.github.v3+json" '
                f'"/repos/{repo}/pulls/{pr}/reviews" '
                f"--input {shlex.quote(payload_file)}"
            )
            return cls.do_command_with_retries(cmd)
        finally:
            os.unlink(payload_file)

    @classmethod
    def approve_pr(cls, body="", commit_id=None, pr=None, repo=None):
        """Submit an ``APPROVE`` PR review. Unlike :meth:`post_pr_review`, this
        is a deliberate approval event and carries no inline comments; the body
        is optional (GitHub allows an empty-body APPROVE). Returns True on
        success, False on API failure (does not raise)."""
        if not repo:
            repo = _Environment.get().REPOSITORY
        if not pr:
            pr = _Environment.get().PR_NUMBER

        payload = {"event": "APPROVE"}
        if commit_id:
            payload["commit_id"] = commit_id
        if body:
            payload["body"] = body

        with tempfile.NamedTemporaryFile(
            mode="w", suffix=".json", delete=False, encoding="utf-8"
        ) as f:
            json.dump(payload, f)
            payload_file = f.name
        try:
            cmd = (
                f"gh api -X POST "
                f'-H "Accept: application/vnd.github.v3+json" '
                f'"/repos/{repo}/pulls/{pr}/reviews" '
                f"--input {shlex.quote(payload_file)}"
            )
            return cls.do_command_with_retries(cmd)
        finally:
            os.unlink(payload_file)

    @classmethod
    def request_changes_pr(cls, body, commit_id=None, pr=None, repo=None):
        """Submit a ``REQUEST_CHANGES`` PR review. GitHub requires a non-empty
        body for this event, so ``body`` is mandatory (unlike :meth:`approve_pr`).
        The pending review holds the merge under branch protection until a later
        APPROVE from the same identity dismisses it. Returns True on success,
        False on API failure (does not raise)."""
        if not body:
            raise ValueError("request_changes_pr requires a non-empty body")
        if not repo:
            repo = _Environment.get().REPOSITORY
        if not pr:
            pr = _Environment.get().PR_NUMBER

        payload = {"event": "REQUEST_CHANGES", "body": body}
        if commit_id:
            payload["commit_id"] = commit_id

        with tempfile.NamedTemporaryFile(
            mode="w", suffix=".json", delete=False, encoding="utf-8"
        ) as f:
            json.dump(payload, f)
            payload_file = f.name
        try:
            cmd = (
                f"gh api -X POST "
                f'-H "Accept: application/vnd.github.v3+json" '
                f'"/repos/{repo}/pulls/{pr}/reviews" '
                f"--input {shlex.quote(payload_file)}"
            )
            return cls.do_command_with_retries(cmd)
        finally:
            os.unlink(payload_file)

    @classmethod
    def _set_review_thread_resolution(cls, thread_id, resolve, verbose=False):
        mutation_name = "resolveReviewThread" if resolve else "unresolveReviewThread"
        query = (
            f"mutation($threadId:ID!){{"
            f"{mutation_name}(input:{{threadId:$threadId}}){{thread{{isResolved}}}}"
            f"}}"
        )
        cmd = (
            f"gh api graphql "
            f"-f query={shlex.quote(query)} "
            f"-f threadId={shlex.quote(thread_id)}"
        )
        return cls.do_command_with_retries(cmd, verbose=verbose)

    @classmethod
    def resolve_pr_review_thread(cls, thread_id, verbose=False):
        """Mark a PR review thread as resolved (GraphQL ``resolveReviewThread``).

        ``thread_id`` is the GraphQL node id from
        :meth:`list_pr_review_threads`, not the REST comment id.
        """
        return cls._set_review_thread_resolution(thread_id, resolve=True, verbose=verbose)

    @classmethod
    def unresolve_pr_review_thread(cls, thread_id, verbose=False):
        """Re-open a previously resolved PR review thread
        (GraphQL ``unresolveReviewThread``)."""
        return cls._set_review_thread_resolution(thread_id, resolve=False, verbose=verbose)

    @classmethod
    def post_pr_comment(
        cls, comment_body, or_update_comment_with_substring="", pr=None, repo=None
    ):
        if not repo:
            repo = _Environment.get().REPOSITORY
        if not pr:
            pr = _Environment.get().PR_NUMBER

        temp_file_path = None
        try:
            if or_update_comment_with_substring:
                print(f"check comment [{comment_body}] created")
                cmd_check_created = (
                    f'gh api -H "Accept: application/vnd.github.v3+json" '
                    f'"/repos/{repo}/issues/{pr}/comments" '
                    f"--jq '.[] | {{id: .id, body: .body}}'"
                )
                # No `| grep`: on no match grep exits 1, which get_output_with_retries
                # treats as a failed gh call and retries 3x with backoff before the
                # normal create-new-comment path. Fetch the comments and match the
                # substring in Python so retries cover only real gh failures.
                output = cls.get_output_with_retries(cmd_check_created)
                comment_ids = []
                for item in (output or "").split("\n"):
                    item = item.strip()
                    if not item:
                        continue
                    try:
                        comment = json.loads(item)
                    except Exception as ex:
                        print(f"Failed to parse PR comment with [{ex}]")
                        continue
                    if or_update_comment_with_substring in comment.get("body", ""):
                        comment_ids.append(comment["id"])
                if comment_ids:
                    with tempfile.NamedTemporaryFile(
                        mode="w", delete=False, suffix=".txt", encoding="utf-8"
                    ) as temp_file:
                        temp_file.write(comment_body)
                        temp_file_path = temp_file.name
                    for id in comment_ids:
                        cmd = f'gh api \
                           -X PATCH \
                              -H "Accept: application/vnd.github.v3+json" \
                                 "/repos/{repo}/issues/comments/{id}" \
                                 -F body=@{temp_file_path}'
                        print(f"Update existing comments [{id}]")
                        return cls.do_command_with_retries(cmd)

            # default: create a new comment using a temporary file to avoid shell escaping/injection
            with tempfile.NamedTemporaryFile(
                mode="w", delete=False, suffix=".txt", encoding="utf-8"
            ) as temp_file:
                temp_file.write(comment_body)
                temp_file_path = temp_file.name

            # Pass --repo so gh does not probe git remotes (Docker-mounted
            # checkouts can hit "detected dubious ownership") to autodetect it.
            cmd = f"gh pr comment {pr} --repo {repo} --body-file {temp_file_path}"
            return cls.do_command_with_retries(cmd)
        finally:
            if temp_file_path and os.path.exists(temp_file_path):
                try:
                    os.unlink(temp_file_path)
                except Exception:
                    pass

    '''
    TODO: @maxknv
    The fact that a comment can get lost is also an issue for other CI automated comments. 
    I think it makes sense to make this the default behavior for post_updateable_comment() and avoid introducing another method.
    '''
    @classmethod
    def post_fresh_comment(
        cls,
        tag: str,
        body: str,
        pr=None,
        repo=None,
        verbose=True,
    ):
        """Delete any existing comment with the given tag and post a new one at the bottom.

        Unlike post_updateable_comment, this always creates a fresh comment so it
        appears as the most recent comment (next to the merge button).
        """
        if not repo:
            repo = _Environment.get().REPOSITORY
        if not pr:
            pr = _Environment.get().PR_NUMBER

        TAG_START = f"<!-- CI automatic comment start :{tag}: -->"
        TAG_END = f"<!-- CI automatic comment end :{tag}: -->"

        # Fetch all comments and delete those carrying our tag.
        cmd_list = (
            f'gh api -H "Accept: application/vnd.github.v3+json" '
            f'"/repos/{repo}/issues/{pr}/comments" '
            f"--jq '[.[] | {{id: .id, body: .body}}]' --paginate"
        )
        # Idempotent read on the maintenance path: retry transient GitHub
        # failures so a flake does not skip the delete step and post a duplicate
        # tagged comment.
        output = cls.get_output_with_retries(cmd_list, verbose=verbose)
        if output:
            try:
                for comment in cls._json_loads_paginated(output):
                    if TAG_START in comment["body"] and TAG_END in comment["body"]:
                        comment_id = comment["id"]
                        if verbose:
                            print(f"Deleting old coverage comment [{comment_id}]")
                        Shell.run(
                            f'gh api -X DELETE '
                            f'-H "Accept: application/vnd.github.v3+json" '
                            f'"/repos/{repo}/issues/comments/{comment_id}"',
                            verbose=verbose,
                        )
            except Exception as e:
                print(f"WARNING: Failed to delete old comment: {e}")

        # Post a new comment at the bottom.
        full_body = f"{TAG_START}\n{body}\n{TAG_END}\n"
        temp_file_path = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w", delete=False, suffix=".txt", encoding="utf-8"
            ) as temp_file:
                temp_file.write(full_body)
                temp_file_path = temp_file.name
            # Pass --repo so gh does not probe git remotes (Docker-mounted
            # checkouts can hit "detected dubious ownership") to autodetect it.
            cmd = f"gh pr comment {pr} --repo {repo} --body-file {temp_file_path}"
            return cls.do_command_with_retries(cmd)
        finally:
            if temp_file_path and os.path.exists(temp_file_path):
                try:
                    os.unlink(temp_file_path)
                except Exception:
                    pass

    @classmethod
    def post_updateable_comment(
        cls,
        comment_tags_and_bodies: Dict[str, str],
        pr=None,
        repo=None,
        only_update=False,
        verbose=True,
    ):
        if not repo:
            repo = _Environment.get().REPOSITORY
        if not pr:
            pr = _Environment.get().PR_NUMBER

        if not pr or not str(pr).isdigit() or int(pr) <= 0:
            print(
                f"WARNING: post_updateable_comment called without a valid PR number "
                f"(got {pr!r}); skipping comment update"
            )
            return False

        TAG_COMMENT_START = "<!-- CI automatic comment start :{TAG}: -->"
        TAG_COMMENT_END = "<!-- CI automatic comment end :{TAG}: -->"
        cmd_check_created = f'gh api -H "Accept: application/vnd.github.v3+json" \
            "/repos/{repo}/issues/{pr}/comments" \
            --jq \'[.[] | {{id: .id, body: .body}}]\' --paginate'
        # Idempotent read: retry transient GitHub failures so a flake does not
        # give up and leave a stale review/status comment in place.
        output = cls.get_output_with_retries(cmd_check_created, verbose=verbose)

        if not output or not output.strip():
            print(
                "WARNING: gh api returned no output when listing PR comments — "
                "skipping comment update (likely unauthenticated or rate-limited)"
            )
            return False
        try:
            comments = cls._json_loads_paginated(output)
        except json.JSONDecodeError as e:
            print(
                f"WARNING: failed to parse gh api response as JSON ({e}); "
                f"output starts with: {output[:200]!r}"
            )
            return False

        comment_to_update = None
        id_to_update = None
        for tag, body in comment_tags_and_bodies.items():
            start_tag = TAG_COMMENT_START.format(TAG=tag)
            end_tag = TAG_COMMENT_END.format(TAG=tag)
            if not comment_to_update:
                for comment in comments:
                    if start_tag in comment["body"] and end_tag in comment["body"]:
                        comment_to_update = comment
                        id_to_update = comment["id"]
                        if verbose:
                            print(f"Found comment to update [{id_to_update}]")
                        break
            else:
                if (
                    start_tag not in comment_to_update["body"]
                    or end_tag not in comment_to_update["body"]
                ):
                    print(
                        f"WARNING: Comment [{id_to_update}] has no tag [{tag}] - will append"
                    )

        body = "" if not comment_to_update else comment_to_update["body"]
        for tag, tag_body in comment_tags_and_bodies.items():
            start_tag = TAG_COMMENT_START.format(TAG=tag)
            end_tag = TAG_COMMENT_END.format(TAG=tag)
            # A body of None reserves the section without touching it: an existing one is
            # kept as-is, a missing one is created empty. Used to keep a section (e.g.
            # the AI review) that another job owns, instead of wiping it on each update.
            if comment_to_update and tag_body is None and start_tag in body and end_tag in body:
                continue
            section = "" if tag_body is None else tag_body
            if not comment_to_update:
                body += f"{start_tag}\n{section}\n{end_tag}\n"
            else:
                if start_tag in body and end_tag in body:
                    rex = re.compile(
                        f"{re.escape(start_tag)}.*{re.escape(end_tag)}", re.DOTALL
                    )
                    replacement = f"{start_tag}\n{section}\n{end_tag}"
                    body, _ = rex.subn(lambda _: replacement, body)
                    if verbose:
                        print(
                            f"Updated existing comment [{id_to_update}] tag [{tag}] with [{section}], new [{body}]"
                        )
                else:
                    body = body.removesuffix("\n") + "\n"
                    body += f"{start_tag}\n{section}\n{end_tag}\n"
                    if verbose:
                        print(
                            f"Appended existing comment [{id_to_update}] tag [{tag}] with [{section}], new [{body}]"
                        )

        # Create temp file for body to avoid shell escaping issues
        with tempfile.NamedTemporaryFile(
            mode="w", delete=False, suffix=".txt", encoding="utf-8"
        ) as temp_file:
            temp_file.write(body)
            temp_file_path = temp_file.name

        res = None
        if id_to_update:
            cmd = f'gh api -X PATCH \
                    -H "Accept: application/vnd.github.v3+json" \
                    "/repos/{repo}/issues/comments/{id_to_update}" \
                    -F body=@{temp_file_path}'
            if verbose:
                print(f"Update existing comments [{id_to_update}]")
            res = cls.do_command_with_retries(cmd)
        else:
            if not only_update:
                # Pass --repo so gh does not probe git remotes (Docker-mounted
                # checkouts can hit "detected dubious ownership") to autodetect it.
                cmd = f"gh pr comment {pr} --repo {repo} --body-file {temp_file_path}"
                print("Create new comment")
                res = cls.do_command_with_retries(cmd)
            else:
                print(
                    f"WARNING: comment to update not found, tags [{[k for k in comment_tags_and_bodies.keys()]}]"
                )

        # Clean up temp file
        os.unlink(temp_file_path)

        return res

    @classmethod
    def _submit_review_requests(cls, reviewers, team_slugs, pr, repo):
        assert reviewers or team_slugs

        payload = {"reviewers": reviewers, "team_reviewers": team_slugs}
        with tempfile.NamedTemporaryFile(
            mode="w", suffix=".json", delete=False, encoding="utf-8"
        ) as temp_file:
            json.dump(payload, temp_file)
            temp_file_path = temp_file.name

        try:
            cmd = (
                "gh api -X POST "
                f'-H "Accept: application/vnd.github.v3+json" '
                f'"/repos/{repo}/pulls/{pr}/requested_reviewers" '
                f"--input {shlex.quote(temp_file_path)}"
            )
            if not cls.do_command_with_retries(cmd):
                raise RuntimeError(
                    f"Failed to request reviews for pull request [{pr}]"
                )
        finally:
            os.unlink(temp_file_path)

    @classmethod
    def _submit_team_review_requests(cls, team_slugs, pr, repo):
        cls._submit_review_requests([], team_slugs, pr, repo)

    @classmethod
    def _get_requested_team_reviews(cls, pr, repo):
        cmd = (
            f'gh api -H "Accept: application/vnd.github.v3+json" '
            f'"/repos/{repo}/pulls/{pr}/requested_reviewers" '
            "--jq '[.teams[].slug]'"
        )
        output = cls.get_output_with_retries(cmd)
        if not output:
            raise RuntimeError(
                f"Failed to retrieve team review requests for pull request [{pr}]"
            )

        try:
            requested_teams = json.loads(output)
        except json.JSONDecodeError as e:
            raise RuntimeError(
                f"Failed to parse team review requests for pull request [{pr}]: {e}"
            ) from e
        if not isinstance(requested_teams, list) or not all(
            isinstance(team, str) for team in requested_teams
        ):
            raise RuntimeError(
                f"Unexpected team review request response for pull request [{pr}]"
            )

        return set(requested_teams)

    @classmethod
    def _submit_user_review_requests(cls, reviewers, pr, repo):
        cls._submit_review_requests(reviewers, [], pr, repo)

    @classmethod
    def _get_requested_user_reviews(cls, pr, repo):
        cmd = (
            f'gh api -H "Accept: application/vnd.github.v3+json" '
            f'"/repos/{repo}/pulls/{pr}/requested_reviewers" '
            "--jq '[.users[].login]'"
        )
        output = cls.get_output_with_retries(cmd)
        if not output:
            raise RuntimeError(
                f"Failed to retrieve user review requests for pull request [{pr}]"
            )

        try:
            requested_users = json.loads(output)
        except json.JSONDecodeError as e:
            raise RuntimeError(
                f"Failed to parse user review requests for pull request [{pr}]: {e}"
            ) from e
        if not isinstance(requested_users, list) or not all(
            isinstance(user, str) for user in requested_users
        ):
            raise RuntimeError(
                f"Unexpected user review request response for pull request [{pr}]"
            )

        return set(requested_users)

    @classmethod
    def request_user_reviews(cls, reviewers, pr=None, repo=None):
        requested = set(reviewers)
        if not requested:
            return True

        if not repo:
            repo = _Environment.get().REPOSITORY
        if not pr:
            pr = _Environment.get().PR_NUMBER

        users_to_request = sorted(
            requested - cls._get_requested_user_reviews(pr, repo)
        )
        if users_to_request:
            cls._submit_user_review_requests(users_to_request, pr, repo)
            missing_users = set(users_to_request) - cls._get_requested_user_reviews(
                pr, repo
            )
            if missing_users:
                raise RuntimeError(
                    "Failed to verify user review requests for pull request "
                    f"[{pr}], missing users [{', '.join(sorted(missing_users))}]"
                )

        return True

    @classmethod
    def request_team_reviews(cls, team_slugs, pr=None, repo=None):
        requested = set(team_slugs)
        if not requested:
            return True

        if not repo:
            repo = _Environment.get().REPOSITORY
        if not pr:
            pr = _Environment.get().PR_NUMBER

        teams_to_request = sorted(
            requested - cls._get_requested_team_reviews(pr, repo)
        )
        if teams_to_request:
            cls._submit_team_review_requests(teams_to_request, pr, repo)
            missing_teams = set(teams_to_request) - cls._get_requested_team_reviews(
                pr, repo
            )
            if missing_teams:
                raise RuntimeError(
                    "Failed to verify team review requests for pull request "
                    f"[{pr}], missing teams [{', '.join(sorted(missing_teams))}]"
                )

        return True

    @classmethod
    def get_pr_contributors(cls, pr=None, repo=None):
        if not repo:
            repo = _Environment.get().REPOSITORY
        if not pr:
            pr = _Environment.get().PR_NUMBER

        cmd = f"gh pr view {pr} --repo {repo} --json commits --jq '[.commits[].authors[].login]'"
        contributors_str = Shell.get_output(cmd, verbose=True)
        res = []
        if contributors_str:
            try:
                res = json.loads(contributors_str)
            except Exception:
                print(
                    f"ERROR: Failed to fetch contributors list for PR [{pr}], repo [{repo}]"
                )
                traceback.print_exc()
        return res

    @classmethod
    def get_pr_labels(cls, pr=None, repo=None):
        if not repo:
            repo = _Environment.get().REPOSITORY
        if not pr:
            pr = _Environment.get().PR_NUMBER

        cmd = f"gh pr view {pr} --repo {repo} --json labels --jq '.labels[].name'"
        output = Shell.get_output(cmd, verbose=True)
        res = []
        if output:
            res = output.splitlines()
        return list(set(res))

    @classmethod
    def get_pr_title_body_labels(cls, pr=None, repo=None):
        if not repo:
            repo = _Environment.get().REPOSITORY
        if not pr:
            pr = _Environment.get().PR_NUMBER

        cmd = f"gh pr view {pr} --json title,body,labels,isDraft --repo {repo}"
        output = Shell.get_output(cmd, verbose=True)
        try:
            pr_data = json.loads(output)
            title = pr_data["title"]
            body = pr_data["body"]
            labels = [label["name"] for label in pr_data["labels"]]
            is_draft = bool(pr_data["isDraft"])
        except Exception:
            print("ERROR: Failed to get PR data")
            traceback.print_exc()
            Info().store_traceback()
            return "", "", [], False
        return title, body, labels, is_draft

    @classmethod
    def get_pr_label_assigner(cls, label, pr=None, repo=None):
        if not repo:
            repo = _Environment.get().REPOSITORY
        if not pr:
            pr = _Environment.get().PR_NUMBER

        cmd = f'gh api repos/{repo}/issues/{pr}/events --jq \'.[] | select(.event=="labeled" and .label.name=="{label}") | .actor.login\''
        return Shell.get_output(cmd, verbose=True)

    @classmethod
    def get_pr_diff(cls, pr=None, repo=None):
        if not repo:
            repo = _Environment.get().REPOSITORY
        if not pr:
            pr = _Environment.get().PR_NUMBER

        cmd = f"gh pr diff {pr} --repo {repo}"
        return Shell.get_output(cmd, verbose=True)

    @classmethod
    def get_change_diff(cls, pr, head_sha="", repo=None, base_sha="") -> Dict[str, str]:
        """The change of pull request `pr` up to `head_sha`, as GitHub compares it with
        the base branch. An empty `head_sha` is the current head of the pull request.
        A non-empty `base_sha` replaces the base branch commit of the pull request,
        e.g. the queue base of a merge-group commit.

        Returns the unified diff as `diff` and the commits it is between: `head_sha`,
        `base_sha` (the base branch commit of the pull request) and `merge_base_sha`
        (the commit the diff starts from). Raises if GitHub does not return them.
        """
        if not repo:
            repo = _Environment.get().REPOSITORY
        if not base_sha or not head_sha:
            metadata = json.loads(
                cls.get_output_with_retries(
                    f"gh api repos/{repo}/pulls/{pr}", strict=True
                )
            )
            base_sha = base_sha or metadata["base"]["sha"]
            head_sha = head_sha or metadata["head"]["sha"]
        compare = f"gh api repos/{repo}/compare/{base_sha}...{head_sha}"
        merge_base_sha = cls.get_output_with_retries(
            f"{compare} --jq .merge_base_commit.sha", strict=True
        )
        # A diff can contain terminal escape sequences (e.g. in the reference files of
        # tests of terminal output), which a recent `gh` refuses to output without
        # `--allow-escape-sequences`. An older `gh` has no such check and rejects the flag.
        allow_escape_sequences = ""
        if Shell.check("gh api --allow-escape-sequences --help > /dev/null 2>&1"):
            allow_escape_sequences = " --allow-escape-sequences"
        with tempfile.TemporaryDirectory() as tmp_dir:
            # Written to a file, so that the diff is not stripped as the output is.
            diff_path = Path(tmp_dir) / "change.diff"
            # GitHub generates a large diff in the background for a later request.
            cls.get_output_with_retries(
                f"{compare}{allow_escape_sequences} -H 'Accept: application/vnd.github.diff' > {shlex.quote(str(diff_path))}",
                strict=True,
                retries=6,
            )
            diff = diff_path.read_text(encoding="utf8", errors="replace")
        return {
            "head_sha": head_sha,
            "base_sha": base_sha,
            "merge_base_sha": merge_base_sha,
            "diff": diff,
        }

    @classmethod
    def update_pr_body(cls, new_body=None, body_file=None, pr=None, repo=None):
        if not repo:
            repo = _Environment.get().REPOSITORY
        if not pr:
            pr = _Environment.get().PR_NUMBER

        assert new_body or body_file, "Either new_body or body_file must be provided"
        assert not (
            new_body and body_file
        ), "Cannot provide both new_body and body_file"

        if body_file:
            # Use file for body to avoid shell escaping issues
            cmd = f'gh api -X PATCH \
                -H "Accept: application/vnd.github.v3+json" \
                "/repos/{repo}/pulls/{pr}" \
                -F body=@{body_file}'
        else:
            # Use inline body (original behavior)
            escaped_body = new_body.replace("'", "'\"'\"'")
            cmd = f'gh api -X PATCH \
                -H "Accept: application/vnd.github.v3+json" \
                "/repos/{repo}/pulls/{pr}" \
                -f body=\'{escaped_body}\''

        return cls.do_command_with_retries(cmd)

    @classmethod
    def commit_files_to_branch(cls, repo, base_branch, branch, files, message, base_sha=None, gitlinks=None):
        """Overlay `files` (path -> bytes, or None to delete) and submodule pointers
        `gitlinks` (path -> commit sha) onto a base commit as a
        single commit on `branch` (created, or force-moved if it exists) in `repo`, via
        the Git Data API - no clone. The base is `base_sha` when given, else the tip of
        `base_branch`. Returns True when the new tree differs from the base (the branch
        was written), False when every file already matches (no branch)."""
        if base_sha is None:
            base_sha = cls.api(f"/repos/{repo}/git/ref/heads/{base_branch}", jq=".object.sha", strict=True)
        base_tree = cls.api(f"/repos/{repo}/git/commits/{base_sha}", jq=".tree.sha", strict=True)
        tree = [{"path": path, "mode": "160000", "type": "commit", "sha": sha} for path, sha in (gitlinks or {}).items()]
        for path, content in files.items():
            if content is None:  # the Git Data API deletes a path given a null sha
                tree.append({"path": path, "mode": "100644", "type": "blob", "sha": None})
                continue
            blob_sha = cls.api(
                f"/repos/{repo}/git/blobs",
                method="POST",
                payload={"content": base64.b64encode(content).decode(), "encoding": "base64"},
                jq=".sha",
                strict=True,
            )
            tree.append({"path": path, "mode": "100644", "type": "blob", "sha": blob_sha})
        new_tree = cls.api(
            f"/repos/{repo}/git/trees",
            method="POST",
            payload={"base_tree": base_tree, "tree": tree},
            jq=".sha",
            strict=True,
        )
        if new_tree == base_tree:
            return False
        tip = cls.api(f"/repos/{repo}/git/ref/heads/{branch}", jq=".object.sha", retries=1)
        if tip and cls.api(f"/repos/{repo}/git/commits/{tip}", jq=".tree.sha", strict=True) == new_tree:
            return True
        commit_sha = cls.api(
            f"/repos/{repo}/git/commits",
            method="POST",
            payload={"message": message, "tree": new_tree, "parents": [base_sha]},
            jq=".sha",
            strict=True,
        )
        if tip:
            cls.api(
                f"/repos/{repo}/git/refs/heads/{branch}",
                method="PATCH",
                payload={"sha": commit_sha, "force": True},
                strict=True,
            )
        else:
            cls.api(
                f"/repos/{repo}/git/refs",
                method="POST",
                payload={"ref": f"refs/heads/{branch}", "sha": commit_sha},
                strict=True,
            )
        return True

    @classmethod
    def find_open_pr(cls, head, repo=None):
        """Return {'number','html_url'} of the open PR whose head branch is
        `head`, or None if there is none."""
        if not repo:
            repo = _Environment.get().REPOSITORY
        owner = repo.split("/")[0]
        found = cls.api_json(f"/repos/{repo}/pulls", fields={"head": f"{owner}:{head}", "state": "open"})
        if found:
            return {"number": found[0]["number"], "html_url": found[0]["html_url"]}
        return None

    @classmethod
    def create_pull_request(cls, head, base, title, body, repo=None, draft=False):
        """Open a PR from `head` into `base`, or return the existing open one from
        `head`. Returns {'number','html_url'}."""
        if not repo:
            repo = _Environment.get().REPOSITORY
        existing = cls.find_open_pr(head, repo=repo)
        if existing:
            return existing
        pr = cls.api_json(
            f"/repos/{repo}/pulls",
            method="POST",
            payload={"title": title, "head": head, "base": base, "body": body, "draft": bool(draft)},
        )
        return {"number": pr["number"], "html_url": pr["html_url"]}

    @classmethod
    def post_commit_status(cls, name, status, description, url, sha="", repo=""):
        """
        Sets GH commit status
        :param name: commit status name
        :param status:
        :param description:
        :param url:
        :param sha: commit SHA (defaults to current environment SHA)
        :param repo: repository in format owner/repo (defaults to current environment repo)
        :return: True or False in case of error
        """
        description_max_size = 80  # GH limits to 140, but 80 is reasonable
        description = description[:description_max_size]
        status = cls.convert_to_gh_status(status)
        repo = repo or _Environment.get().REPOSITORY
        sha = sha or _Environment.get().SHA

        safe_state = shlex.quote(str(status))
        safe_target = shlex.quote(str(url))
        safe_description = shlex.quote(str(description))
        safe_context = shlex.quote(str(name))

        command = (
            f"gh api -X POST -H 'Accept: application/vnd.github.v3+json' "
            f"/repos/{repo}/statuses/{sha} "
            f"-f state={safe_state} -f target_url={safe_target} "
            f"-f description={safe_description} -f context={safe_context}"
        )
        return cls.do_command_with_retries(command)

    @classmethod
    def get_commit_statuses(
        cls, sha="", repo=""
    ) -> Optional[Dict[str, "GH.CommitStatus"]]:
        """
        Fetch commit statuses for the given commit SHA and return the latest
        status for each context. Returns ``None`` if the status list cannot be
        retrieved or parsed.
        """
        repo = repo or _Environment.get().REPOSITORY
        sha = sha or _Environment.get().SHA

        output = cls.get_output_with_retries(
            f"gh api repos/{repo}/commits/{sha}/statuses --paginate"
        )
        if not output:
            print("ERROR: Failed to fetch commit statuses")
            return None
        try:
            statuses_list = cls._json_loads_paginated(output)
        except json.JSONDecodeError as ex:
            print(f"ERROR: Failed to parse commit statuses: {ex}")
            return None
        status_map: Dict[str, GH.CommitStatus] = {}

        for status in statuses_list:
            context = status["context"]
            if context not in status_map:
                status_map[context] = GH.CommitStatus(
                    state=status["state"],
                    description=status.get("description", ""),
                    url=status.get("target_url", ""),
                    context=context,
                )

        return status_map

    @classmethod
    def post_foreign_commit_status(
        cls, name, status, description, url, repo, commit_sha
    ):
        """
        Sets GH commit status in foreign repo or commit
        :param name: commit status name
        :param status:
        :param description:
        :param url:
        :param repo: Foreign repo
        :param commit_sha: Commit in a foreign repo
        :return: True or False in case of error
        """
        description_max_size = 80  # GH limits to 140, but 80 is reasonable
        description = description[:description_max_size]
        status = cls.convert_to_gh_status(status)

        safe_state = shlex.quote(str(status))
        safe_target = shlex.quote(str(url))
        safe_description = shlex.quote(str(description))
        safe_context = shlex.quote(str(name))

        command = (
            f"gh api -X POST -H 'Accept: application/vnd.github.v3+json' "
            f"/repos/{repo}/statuses/{commit_sha} "
            f"-f state={safe_state} -f target_url={safe_target} "
            f"-f description={safe_description} -f context={safe_context}"
        )
        return cls.do_command_with_retries(command)

    @classmethod
    def merge_pr(cls, pr=None, repo=None, squash=False, keep_branch=False, admin=False):
        """Merge PR #`pr`. With `admin`, merge right away with administrator
        privileges: required checks are not awaited and the merge queue on the
        base branch is bypassed. Only for automation that has already decided
        the change must land immediately, such as reverting a broken merge.

        `admin` never asks `gh` to delete the branch, whatever `keep_branch`
        says, because `gh` refuses the two together -- see the comment below."""
        if not repo:
            repo = _Environment.get().REPOSITORY
        if not pr:
            pr = _Environment.get().PR_NUMBER

        extra_args = ""
        # `gh` rejects `--delete-branch` outright whenever the base branch has a
        # merge queue enabled -- "Cannot use `-d` or `--delete-branch` when merge
        # queue enabled" -- and it rejects it even next to `--admin`, which is the
        # flag that bypasses that very queue: the check looks at the branch setting
        # and not at what the merge is about to do. Asking for both fails the merge
        # itself, so an `admin` merge does not ask. Nothing is lost by that: the
        # merge is immediate rather than queued, and GitHub removes the head branch
        # on its own wherever the repository has `delete_branch_on_merge` set, which
        # is where this is used.
        if not keep_branch and not admin:
            extra_args += " --delete-branch"
        if squash:
            extra_args += " --squash"
        else:
            extra_args += " --merge"
        if admin:
            extra_args += " --admin"

        cmd = f"gh pr merge {pr} --repo {repo} {extra_args}"
        return cls.do_command_with_retries(cmd)

    @staticmethod
    def pr_has_conflicts(pr=None, repo=None, verbose=False):
        if not repo:
            repo = _Environment.get().REPOSITORY
        if not pr:
            pr = _Environment.get().PR_NUMBER

        cmd = f"gh pr view {pr} --repo {repo} --json mergeable --jq .mergeable"
        output = Shell.get_output(cmd, verbose=verbose)
        return output == "CONFLICTING"

    @classmethod
    def create_issue(
        cls,
        title,
        body,
        labels: List[str] = None,
        repo="",
        verbose=False,
        no_strict=False,
        assignee="",
    ) -> Optional[str]:
        """
        Create a GitHub issue and return its URL.

        `gh issue create --assignee` creates no issue when the login cannot be assigned, so the
        assignee is set afterwards, and a failure to set it is not an error.

        Returns:
            Issue URL string on success, None on failure
        """
        if not repo:
            repo = _Environment.get().REPOSITORY
        if labels is None:
            labels = []

        # GitHub API limit for issue body is 65536 characters
        max_body_length = 65536
        if len(body) > max_body_length:
            truncation_note = "\n\n... (truncated due to GitHub body size limit)"
            body = body[: max_body_length - len(truncation_note)] + truncation_note

        temp_file_path = None
        try:
            # Create temp file for body to avoid shell escaping issues
            with tempfile.NamedTemporaryFile(
                mode="w", delete=False, suffix=".txt", encoding="utf-8"
            ) as temp_file:
                temp_file.write(body)
                temp_file_path = temp_file.name

            safe_repo = shlex.quote(repo)
            safe_title = shlex.quote(title)
            safe_body_file = shlex.quote(temp_file_path)
            label_cmd = "".join(f" --label {shlex.quote(label)}" for label in labels)
            cmd = (
                f"gh issue create --repo {safe_repo} --title {safe_title} "
                f"--body-file {safe_body_file}{label_cmd}"
            )
            issue_url = Shell.get_output_or_raise(cmd, verbose=verbose)
            assert issue_url, "Failed to create issue"
            if assignee:
                cls.do_command_with_retries(
                    f"gh issue edit {shlex.quote(issue_url)} --add-assignee {shlex.quote(assignee)}",
                    verbose=verbose,
                )
            return issue_url
        except Exception:
            if verbose:
                print("ERROR: Failed to create issue")
                traceback.print_exc()
            if not no_strict:
                assert False, "Failed to create issue"
        finally:
            if temp_file_path and os.path.exists(temp_file_path):
                os.unlink(temp_file_path)
        return None

    @classmethod
    def get_pr_url_by_branch(cls, branch, repo=None):
        """URL of the PR whose head is `branch`, or '' if there genuinely is none.

        On the rerun-safety path (changelog / version-bump PR reuse), a transient
        `gh pr list` failure must NOT be mistaken for "no PR exists" — that would
        create a duplicate PR or let merge_prs run with an empty URL after the
        release is already published. So the lookup is retried and raises on a
        persistent failure. A successful `gh pr list --json` always prints at
        least `[]`, so an empty result from the retried read means the command
        itself failed; genuinely no PR is an empty JSON array.
        """
        if not repo:
            repo = _Environment.get().REPOSITORY
        safe_repo = shlex.quote(repo)
        safe_branch = shlex.quote(branch)
        for state in ("open", "merged"):
            cmd = (
                f"gh pr list --repo {safe_repo} --head {safe_branch}"
                f" --state {state} --json url"
            )
            raw = cls.get_output_with_retries(cmd)
            if not raw:
                raise RuntimeError(
                    f"gh pr list failed for branch [{branch}] in repo [{repo}] "
                    f"(state {state}) after retries; refusing to treat a failed "
                    f"lookup as 'no PR'"
                )
            prs = json.loads(raw)
            if prs:
                return prs[0]["url"]
            print(f"No {state} PR found for branch [{branch}]")
        return ""

    @classmethod
    def get_pr_state_by_branch(cls, branch, repo=None):
        """'MERGED' / 'OPEN' / '' for the PR whose head is `branch`.

        Merged takes priority: an already-merged PR means the change is in master,
        so the caller should stop even if a stray open PR also exists. (This is
        the opposite order from `get_pr_url_by_branch`, which checks open first;
        they agree unless one branch has both an open and a merged PR - which the
        release flow's "never recreate once present" invariant prevents for the
        `auto/<tag>` / `bump_version_<version>` branches this is used with.) Same
        retry / fail-close semantics as `get_pr_url_by_branch` - a failed lookup
        raises rather than being mistaken for 'no PR' (which would recreate a PR
        or skip a needed merge after the release is already published).
        """
        if not repo:
            repo = _Environment.get().REPOSITORY
        safe_repo = shlex.quote(repo)
        safe_branch = shlex.quote(branch)
        for state in ("merged", "open"):
            cmd = (
                f"gh pr list --repo {safe_repo} --head {safe_branch}"
                f" --state {state} --json url"
            )
            raw = cls.get_output_with_retries(cmd)
            if not raw:
                raise RuntimeError(
                    f"gh pr list failed for branch [{branch}] in repo [{repo}] "
                    f"(state {state}) after retries; refusing to treat a failed "
                    f"lookup as 'no PR'"
                )
            if json.loads(raw):
                return state.upper()
        return ""

    _STATUS_TO_GH = {
        Result.Status.OK: Result.GHStatus.SUCCESS,
        Result.Status.FAIL: Result.GHStatus.FAILURE,
        Result.Status.ERROR: Result.GHStatus.ERROR,
        Result.Status.SKIPPED: Result.GHStatus.SUCCESS,
        Result.Status.PENDING: Result.GHStatus.PENDING,
        Result.Status.RUNNING: Result.GHStatus.PENDING,
        Result.Status.DROPPED: Result.GHStatus.ERROR,
        Result.Status.UNKNOWN: Result.GHStatus.FAILURE,
        Result.Status.XFAIL: Result.GHStatus.SUCCESS,
        Result.Status.XPASS: Result.GHStatus.FAILURE,
    }

    @classmethod
    def convert_to_gh_status(cls, status):
        """Map Result.Status value to GitHub commit status API string."""
        gh = cls._STATUS_TO_GH.get(status)
        if gh is not None:
            return gh
        # Already a GH status string — pass through for idempotency
        _GH_VALUES = set(cls._STATUS_TO_GH.values())
        assert status in _GH_VALUES, f"Invalid status [{status}] for GH commit status"
        return status

    @classmethod
    def print_log_in_group(cls, group_name: str, lines: Union[str, List[str]]):
        if not isinstance(lines, (list, tuple, set)):
            lines = [lines]

        print(f"::group::{group_name}")
        for line in lines:
            print(line)
        print("::endgroup::")

    @classmethod
    def print_actions_debug_info(cls):
        # Outside GitHub Actions GITHUB_EVENT_PATH is empty, which would turn
        # `cat $GITHUB_EVENT_PATH` into a bare `cat` that hangs reading from
        # the controlling TTY. Skip the whole dump in that case — it's GHA
        # debug info and useless without the real env.
        if not os.getenv("GITHUB_ACTIONS"):
            return
        cls.print_log_in_group("GITHUB_ENVS", Shell.get_output("env | grep ^GITHUB_"))
        cls.print_log_in_group(
            "GITHUB_EVENT", Shell.get_output("cat $GITHUB_EVENT_PATH")
        )

    @dataclasses.dataclass
    class ResultSummaryForGH:
        name: str
        status: Result.Status
        sha: str = ""
        start_time: Optional[float] = None
        duration: Optional[float] = None
        failed_results: List["GH.ResultSummaryForGH"] = dataclasses.field(
            default_factory=list
        )
        info: str = ""
        comment: str = ""
        extra_links: List[tuple] = dataclasses.field(default_factory=list)

        @classmethod
        def from_result(cls, result: Result, sha=""):
            MAX_TEST_CASES_PER_JOB = 10
            MAX_JOBS_PER_SUMMARY = 10

            def flatten_results(results):
                for r in results:
                    if not r.results:
                        yield r
                    else:
                        yield from flatten_results(r.results)

            def extract_label_links_md(res: Result) -> str:
                """Render labels with links as markdown ``[name](link)`` chips.
                Reads the unified ``ext['labels']`` and falls back to legacy
                ``ext['hlabels']`` for results stored before the unification.
                """
                try:
                    if not (hasattr(res, "ext") and isinstance(res.ext, dict)):
                        return ""
                    links = []
                    for item in res.ext.get("labels", []) or []:
                        if isinstance(item, dict) and item.get("name") and item.get("link"):
                            links.append(f"[{item['name']}]({item['link']})")
                    for item in res.ext.get("hlabels", []) or []:
                        if isinstance(item, (list, tuple)) and len(item) >= 2:
                            text, href = item[0], item[1]
                            if text and href:
                                links.append(f"[{text}]({href})")
                    return ", ".join(links)
                except Exception:
                    return ""

            def has_label_links(res: Result) -> bool:
                if not (hasattr(res, "ext") and isinstance(res.ext, dict)):
                    return False
                if any(
                    isinstance(it, dict) and it.get("link")
                    for it in res.ext.get("labels", []) or []
                ):
                    return True
                return bool(res.ext.get("hlabels"))

            summary = cls(
                name=result.name,
                status=result.status,
                sha=sha or Info().sha,
                start_time=result.start_time,
                duration=result.duration,
                failed_results=[],
                info=extract_label_links_md(result),
                comment=result.ext.get("comment", ""),
            )

            # Filter and sort failed/error subresults by priority
            # Priority: FAIL (0) > ERROR (1) > others (2)
            def get_status_priority(r):
                if r.status == Result.Status.FAIL:
                    return 0
                elif r.status == Result.Status.ERROR:
                    return 1
                else:
                    return 2

            # A skipped job that explains itself in a comment is listed too, so
            # that a job skipped for a transient reason is not silently green.
            subresults = [
                r
                for r in result.results
                if r.is_completed()
                and (not r.is_ok() or (r.is_skipped() and r.ext.get("comment")))
            ]
            subresults = sorted(subresults, key=get_status_priority)

            for sub_result in subresults:
                failed_result = cls(
                    name=sub_result.name,
                    status=sub_result.status,
                    info=extract_label_links_md(sub_result),
                    comment=sub_result.ext.get("comment", ""),
                )
                failed_result.failed_results = [
                    cls(
                        name=r.name,
                        status=r.status,
                        info=extract_label_links_md(r),
                        comment=r.ext.get("comment", ""),
                    )
                    for r in flatten_results(sub_result.results)
                    if r.is_completed() and not r.is_ok()
                ]
                if len(failed_result.failed_results) > MAX_TEST_CASES_PER_JOB:
                    remaining = (
                        len(failed_result.failed_results) - MAX_TEST_CASES_PER_JOB
                    )
                    note = f"{remaining} more test cases not shown"
                    failed_result.failed_results = failed_result.failed_results[
                        :MAX_TEST_CASES_PER_JOB
                    ]
                    failed_result.failed_results.append(cls(name=note, status=""))
                summary.failed_results.append(failed_result)
            if len(summary.failed_results) > MAX_JOBS_PER_SUMMARY:
                remaining = len(summary.failed_results) - MAX_JOBS_PER_SUMMARY
                summary.failed_results = summary.failed_results[:MAX_JOBS_PER_SUMMARY]
                print(f"NOTE: {remaining} more jobs not shown in PR comment")
            def _shared_job_label(names):
                if len(names) == 1:
                    return names[0]
                common = os.path.commonprefix(names)
                for sep in (" (", ", ", "("):
                    idx = common.rfind(sep)
                    if idx > 0:
                        common = common[:idx]
                        break
                common = common.rstrip(" ,(-")
                return common or f"{names[0]} (+{len(names) - 1} more)"

            def _url_key(res):
                urls = []
                for item in (getattr(res, "ext", {}) or {}).get("labels", []) or []:
                    if isinstance(item, dict) and item.get("link"):
                        urls.append(item["link"])
                for item in (getattr(res, "ext", {}) or {}).get("hlabels", []) or []:
                    if isinstance(item, (list, tuple)) and len(item) >= 2 and item[1]:
                        urls.append(item[1])
                return tuple(sorted(urls))

            groups = {}
            group_order = []
            for job_result in getattr(result, "results", []) or []:
                if not has_label_links(job_result):
                    continue
                links_md = extract_label_links_md(job_result)
                if not links_md:
                    continue
                key = _url_key(job_result)
                if key not in groups:
                    groups[key] = {"names": [], "links_md": links_md}
                    group_order.append(key)
                groups[key]["names"].append(job_result.name)
            for key in group_order:
                group = groups[key]
                summary.extra_links.append(
                    (_shared_job_label(group["names"]), group["links_md"])
                )
            return summary

        def to_markdown(self, pr_number=0, sha="", workflow_name="", branch=""):
            def escape_pipes(text):
                """Escape special markdown characters for table cells"""
                return str(text).replace("|", "\\|").replace("#", "\\#")

            if self.status == Result.Status.OK:
                symbol = "✅"  # Green check mark
            elif self.status == Result.Status.FAIL:
                symbol = "❌"  # Red cross mark
            else:
                symbol = "⏳"  # Hourglass (in progress)

            body = f"**Summary:** {symbol}\n"
            # Render each extra_links group as a plain bullet under the Summary
            # line. Keeping the (un-bolded) job-name prefix tells the reader
            # which job(s) the labels came from without adding extra weight.
            for job_name, links_md in self.extra_links:
                body += f"- {job_name}: {links_md}\n"
            if self.failed_results:
                # Blank line so the failure section isn't parsed as continuation
                # of the Summary paragraph or the preceding bullet list.
                body += "\n"
                if len(self.failed_results) > 15:
                    # Unindented + terminated with a blank line, otherwise the
                    # 4-space indent turns this into an indented code block that
                    # swallows the table that follows.
                    body += f"*15 failures out of {len(self.failed_results)} shown*:\n\n"
                    self.failed_results = self.failed_results[:15]
                body += "|job_name|test_name|status|info|comment|\n"
                body += "|:--|:--|:-:|:--|:--|\n"
                if not ((pr_number or branch) and sha and workflow_name):
                    info = Info()
                    pr_number = info.pr_number
                    sha = info.sha
                    workflow_name = info.workflow_name
                    branch = info.git_branch
                for failed_result in self.failed_results:
                    job_report_url = Info.get_specific_report_url_static(
                        pr_number,
                        branch,
                        sha,
                        failed_result.name,
                        workflow_name,
                    )
                    body += "|[{}]({})|{}|{}|{}|{}|\n".format(
                        failed_result.name,
                        job_report_url,
                        "",
                        failed_result.status,
                        failed_result.info or "",
                        failed_result.comment or "",
                    )
                    if failed_result.failed_results:
                        for sub_failed_result in failed_result.failed_results:
                            body += "|{}|{}|{}|{}|{}|\n".format(
                                "",
                                escape_pipes(sub_failed_result.name),
                                sub_failed_result.status,
                                escape_pipes(sub_failed_result.info or ""),
                                escape_pipes(sub_failed_result.comment or ""),
                            )
            return body


class PR:
    """A GitHub pull request, to grow into a full PR object as callers need more of it."""

    def __init__(self, number, repo=None):
        self.number = int(number)
        self.repo = repo or _Environment.get().REPOSITORY
        self.url = f"https://github.com/{self.repo}/pull/{self.number}"

    @classmethod
    def latest_merged(cls, head, repo=None):
        """The newest merged PR from branch `head` (among its last 100 closed ones), or None."""
        repo = repo or _Environment.get().REPOSITORY
        prs = GH.api_json(
            f"/repos/{repo}/pulls",
            fields={"head": f"{repo.split('/')[0]}:{head}", "state": "closed",
                    "sort": "created", "direction": "desc", "per_page": "100"},
        )
        return next((cls(pr["number"], repo) for pr in prs if pr["merged_at"]), None)

    def close(self, delete_branch=False, strict=False):
        """Close the PR, and delete its head branch when `delete_branch`. Returns whether it
        succeeded; with `strict`, raises instead."""
        out = GH.api(f"/repos/{self.repo}/pulls/{self.number}", method="PATCH", payload={"state": "closed"}, strict=strict)
        if not out:
            return False
        if not delete_branch:
            return True
        head = json.loads(out)["head"]["ref"]
        return GH.do_command_with_retries(f"gh api -X DELETE /repos/{self.repo}/git/refs/heads/{head}", strict=strict)

    def get_changed_files(self):
        """File paths the PR changes, as GitHub computes its diff."""
        files = GH.api_json(f"/repos/{self.repo}/pulls/{self.number}/files", paginate=True)
        return [f["filename"] for f in files]


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="GitHub PR comment helper")
    subparsers = parser.add_subparsers(dest="command")

    post_parser = subparsers.add_parser(
        "post-or-update",
        help="Post a new PR comment or update an existing one with the given tag",
    )
    post_parser.add_argument(
        "--tag",
        required=True,
        help="Tag identifying the comment section (e.g. 'review')",
    )
    post_parser.add_argument(
        "--file",
        required=True,
        dest="body_file",
        help="Path to file containing the comment body",
    )
    post_parser.add_argument("--pr", type=int, default=None, help="PR number")
    post_parser.add_argument(
        "--repo", default=None, help="Repository in owner/repo format"
    )
    post_parser.add_argument(
        "--only-update",
        action="store_true",
        help="Only update an existing comment; do not create a new one",
    )

    line_parser = subparsers.add_parser(
        "post-pr-line-comment",
        help="Post an inline review comment on a specific line of a PR diff",
    )
    line_parser.add_argument(
        "--file",
        required=True,
        dest="body_file",
        help="Path to file containing the comment body (read via -F body=@<file>)",
    )
    line_parser.add_argument(
        "--commit",
        default=None,
        help="Commit SHA the comment refers to (required unless --reply-to is set)",
    )
    line_parser.add_argument(
        "--path",
        default=None,
        help="Path of the file to comment on (required unless --reply-to is set)",
    )
    line_parser.add_argument(
        "--line",
        type=int,
        default=None,
        help="Line number in the PR diff (required unless --reply-to is set)",
    )
    line_parser.add_argument(
        "--side", default="RIGHT", choices=["RIGHT", "LEFT"], help="Diff side"
    )
    line_parser.add_argument(
        "--reply-to",
        type=int,
        default=None,
        dest="reply_to",
        help="databaseId of the parent comment to reply to. "
        "When set, the comment is posted as a reply on the existing thread "
        "and --commit/--path/--line are ignored.",
    )
    line_parser.add_argument("--pr", type=int, default=None, help="PR number")
    line_parser.add_argument(
        "--repo", default=None, help="Repository in owner/repo format"
    )

    review_parser = subparsers.add_parser(
        "post-pr-review",
        help="Post all inline findings as a single batched PR review",
    )
    review_parser.add_argument(
        "--comments-file",
        required=True,
        dest="comments_file",
        help="Path to a JSON file with a list of "
        '{"path", "line", "side", "start_line"?, "start_side"?, "body_file"} '
        "objects; each body_file holds that comment's Markdown body",
    )
    review_parser.add_argument(
        "--body-file",
        default=None,
        dest="body_file",
        help="Optional file with the top-level review body",
    )
    review_parser.add_argument(
        "--commit",
        default=None,
        help="Commit SHA the review refers to",
    )
    review_parser.add_argument("--pr", type=int, default=None, help="PR number")
    review_parser.add_argument(
        "--repo", default=None, help="Repository in owner/repo format"
    )

    threads_parser = subparsers.add_parser(
        "list-pr-review-threads",
        help="List PR review threads via GraphQL (prints JSON to stdout)",
    )
    threads_parser.add_argument("--pr", type=int, default=None, help="PR number")
    threads_parser.add_argument(
        "--repo", default=None, help="Repository in owner/repo format"
    )

    resolve_parser = subparsers.add_parser(
        "resolve-pr-review-thread",
        help="Resolve a PR review thread via GraphQL",
    )
    resolve_parser.add_argument(
        "--thread-id",
        required=True,
        dest="thread_id",
        help="GraphQL node id of the review thread (from list-pr-review-threads)",
    )

    unresolve_parser = subparsers.add_parser(
        "unresolve-pr-review-thread",
        help="Re-open (unresolve) a PR review thread via GraphQL",
    )
    unresolve_parser.add_argument(
        "--thread-id",
        required=True,
        dest="thread_id",
        help="GraphQL node id of the review thread (from list-pr-review-threads)",
    )

    referencing_parser = subparsers.add_parser(
        "list-pr-referencing-issues",
        help="List issues, open and closed, that link to a PR (prints JSON to stdout)",
    )
    referencing_parser.add_argument("--pr", type=int, default=None, help="PR number")
    referencing_parser.add_argument(
        "--repo", default=None, help="Repository in owner/repo format"
    )

    search_parser = subparsers.add_parser(
        "search-issues",
        help="Search open and closed issues for names, ANDed (prints JSON to stdout)",
    )
    search_parser.add_argument(
        "--term",
        action="append",
        required=True,
        dest="terms",
        help="Name or word to search for, may be repeated; all must match",
    )
    search_parser.add_argument(
        "--repo",
        action="append",
        default=None,
        dest="repos",
        help="Repository in owner/repo format, may be repeated",
    )

    issue_parser = subparsers.add_parser(
        "create-issue",
        help="Create an issue with the title and body read from files (prints its URL)",
    )
    issue_parser.add_argument(
        "--title-file", required=True, dest="title_file", help="File with the issue title"
    )
    issue_parser.add_argument(
        "--body-file", required=True, dest="body_file", help="File with the Markdown body"
    )
    issue_parser.add_argument(
        "--label", action="append", default=[], dest="labels", help="Label, may be repeated"
    )
    issue_parser.add_argument(
        "--assignee", default="", help="Login that gets the issue assigned (best effort)"
    )
    issue_parser.add_argument(
        "--related",
        default=None,
        help="URL to add as a `Related:` line unless the body already contains it",
    )
    issue_parser.add_argument(
        "--repo", default=None, help="Repository in owner/repo format"
    )

    args = parser.parse_args()

    if args.command == "post-or-update":
        with open(args.body_file, "r", encoding="utf-8") as f:
            body = f.read()
        kwargs = dict(
            comment_tags_and_bodies={args.tag: body},
            only_update=args.only_update,
        )
        if args.pr is not None:
            kwargs["pr"] = args.pr
        if args.repo is not None:
            kwargs["repo"] = args.repo
        ok = GH.post_updateable_comment(**kwargs)
        sys.exit(0 if ok else 1)
    elif args.command == "post-pr-line-comment":
        kwargs = dict(
            body_file=args.body_file,
            commit_id=args.commit,
            path=args.path,
            line=args.line,
            side=args.side,
            in_reply_to=args.reply_to,
        )
        if args.pr is not None:
            kwargs["pr"] = args.pr
        if args.repo is not None:
            kwargs["repo"] = args.repo
        ok = GH.post_pr_line_comment(**kwargs)
        sys.exit(0 if ok else 1)
    elif args.command == "post-pr-review":
        with open(args.comments_file, "r", encoding="utf-8") as f:
            comments = json.load(f)
        body = ""
        if args.body_file is not None:
            with open(args.body_file, "r", encoding="utf-8") as f:
                body = f.read()
        kwargs = dict(
            commit_id=args.commit,
            comments=comments,
            body=body,
        )
        if args.pr is not None:
            kwargs["pr"] = args.pr
        if args.repo is not None:
            kwargs["repo"] = args.repo
        ok = GH.post_pr_review(**kwargs)
        sys.exit(0 if ok else 1)
    elif args.command == "list-pr-review-threads":
        kwargs = {}
        if args.pr is not None:
            kwargs["pr"] = args.pr
        if args.repo is not None:
            kwargs["repo"] = args.repo
        threads = GH.list_pr_review_threads(**kwargs)
        print(json.dumps(threads, indent=2))
        sys.exit(0)
    elif args.command == "resolve-pr-review-thread":
        ok = GH.resolve_pr_review_thread(args.thread_id)
        sys.exit(0 if ok else 1)
    elif args.command == "unresolve-pr-review-thread":
        ok = GH.unresolve_pr_review_thread(args.thread_id)
        sys.exit(0 if ok else 1)
    elif args.command == "list-pr-referencing-issues":
        kwargs = {}
        if args.pr is not None:
            kwargs["pr"] = args.pr
        if args.repo is not None:
            kwargs["repo"] = args.repo
        print(json.dumps(GH.list_pr_referencing_issues(**kwargs), indent=2))
        sys.exit(0)
    elif args.command == "search-issues":
        try:
            issues = GH.search_issues(args.terms, args.repos)
        except RuntimeError as e:
            print(f"ERROR: {e}")
            sys.exit(1)
        print(json.dumps(issues, indent=2))
        sys.exit(0)
    elif args.command == "create-issue":
        with open(args.title_file, "r", encoding="utf-8") as f:
            title = " ".join(f.read().split())
        with open(args.body_file, "r", encoding="utf-8") as f:
            body = f.read()
        if not title:
            print(f"ERROR: Empty title in {args.title_file}")
            sys.exit(1)
        # Move the link to a line of its own at the end: GitHub does not link a URL in code or a comment.
        if args.related:
            related_line = r"^Related: " + re.escape(args.related) + r"[ \t]*$\n?"
            body = re.sub(related_line, "", body, flags=re.MULTILINE)
            body = body.rstrip() + f"\n\nRelated: {args.related}\n"
        # `create_issue` truncates a longer body, which can cut the `Related:` line.
        if len(body) > 65536:
            print(f"ERROR: The body is {len(body)} characters long, GitHub allows 65536")
            sys.exit(1)
        url = GH.create_issue(
            title=title,
            body=body,
            labels=args.labels,
            repo=args.repo or "",
            verbose=True,
            assignee=args.assignee,
        )
        print(url)
        sys.exit(0)
    else:
        parser.print_help()
        sys.exit(1)
