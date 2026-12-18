"""The check `clickhouse-ast-owning-field` on the lines a pull request changes.

The check (`utils/clang-tidy-plugin`) reports a field of a class derived from
`DB::IAST` that holds an owning pointer to an AST node. The tree has about two
hundred such fields, so the check cannot be a part of the full clang-tidy
check: it is a requirement for new code. This module reports a finding only
when the change touches the lines of its declaration.

The job is configured like the full tidy build, and selects and prepares the
translation units like the limited clang-tidy check: the helpers of
`clang_tidy_changed_files.py` are used as they are. The differences from that
check:

- The module of checks is built here and loaded into clang-tidy, and this
  check runs in place of those `.clang-tidy` enables.
- A finding is reported by the lines of the change instead of by its files. The
  lines come from `git diff` of the merge commit that is checked out, not from
  the list of changed files the workflow stores.
- Nothing is analyzed for a change of the clang-tidy configuration or of an
  input of a generated header: no canaries, no consumers of generated headers.
"""

import glob
import os
import re
import shlex
import subprocess
from concurrent.futures import ThreadPoolExecutor
from typing import NamedTuple

from ci.jobs.scripts import clang_tidy_changed_files as limited_check
from ci.praktika.result import Result
from ci.praktika.utils import Shell, Utils

# Name of the result this module reports inside the job.
RESULT_NAME = "AST ownership"

CHECK = "clickhouse-ast-owning-field"
PLUGIN_DIR = "utils/clang-tidy-plugin"
PLUGIN_LIBRARY = "libclickhouse_clang_tidy_plugin.so"

# The fixtures of the check are compiled by themselves, without the compilation
# database of the build.
FIXTURE_COMPILE_ARGS = ("--", "-std=c++23")

# Wall-clock bound for fetching one commit of the base branch.
FETCH_TIMEOUT = 600

# git ends the name of a file with a tab when the name has a space.
_FILE_HEADER_RE = re.compile(r"^\+\+\+ (?:b/(?P<path>[^\t]+)\t?|/dev/null)$")
_BLOCK_HEADER_RE = re.compile(
    r"^@@ -\d+(?:,(?P<old_count>\d+))? \+(?P<start>\d+)(?:,(?P<count>\d+))? @@"
)
_LINE_RE = re.compile(r"^[^:]+:(?P<line>\d+):")
_SPAN_NOTE_RE = re.compile(r": note: this finding spans (?P<span>\d+) lines$")
_MARKER_RE = re.compile(r"// EXPECT(?P<records>\(FollowRecords\))?: field (?P<span>\d+)")


class Change(NamedTuple):
    """What a change did to a file, in the line numbers of its new version."""

    # Added or modified lines.
    lines: frozenset
    # `p` when lines were deleted between the lines `p` and `p + 1`.
    deletion_points: frozenset


class Finding(NamedTuple):
    file: str
    line: int
    # The lines from `line` to the line of the name of the field.
    span: int
    text: str


def parse_changed_lines(diff):
    """The `Change` of every file a `git diff -U0` has blocks of changes for, by its new name.

    A deleted file has no new name, and a file renamed without a change has no blocks.
    """
    lines = {}
    points = {}
    path = None
    old_left = new_left = 0
    # Not `splitlines`: it also splits at a form feed and at other separators
    # that a changed line can hold.
    for row in diff.split("\n"):
        if old_left or new_left:
            # The lines of a block are counted, so that a line of a file that
            # looks like a header of the diff is not taken for one.
            if row.startswith("-") and old_left:
                old_left -= 1
            elif row.startswith("+") and new_left:
                new_left -= 1
            elif not row.startswith("\\"):
                raise RuntimeError(f"A block of the diff has not the lines its header counts: {row!r}")
            continue
        if row.startswith("diff --git "):
            path = None
        elif row.startswith("+++ "):
            header = _FILE_HEADER_RE.match(row)
            if header is None:
                raise RuntimeError(f"Cannot tell the file from the header of the diff: {row!r}")
            path = header.group("path")
        elif row.startswith("@@"):
            header = _BLOCK_HEADER_RE.match(row)
            if header is None:
                raise RuntimeError(f"Cannot read the header of a block of the diff: {row!r}")
            old_left = int(header.group("old_count") or 1)
            new_left = int(header.group("count") or 1)
            start = int(header.group("start"))
            if path is None:
                continue
            if new_left:
                lines.setdefault(path, set()).update(range(start, start + new_left))
            else:
                points.setdefault(path, set()).add(start)
    return {
        name: Change(frozenset(lines.get(name, ())), frozenset(points.get(name, ())))
        for name in lines.keys() | points.keys()
    }


def git(repo_dir, *arguments):
    # A diff carries the content of every changed file, and not every text file
    # of the tree is UTF-8 (`utils/query-latency-analyzer/vendor/sorttable.js`).
    # Only the names of the files and the first character of a line are read.
    # The output is decoded here: the text mode of `subprocess` would turn a
    # carriage return inside a line into a line feed.
    output = subprocess.run(
        ["git", "-C", repo_dir, *arguments], capture_output=True, check=True
    ).stdout
    return output.decode("utf-8", errors="replace")


def base_of_merge_commit(repo_dir, head_sha):
    """The commit the pull request is merged into, for the checkout of its merge commit.

    The PR workflow checks out the merge commit of the pull request with its
    base branch, and that is the tree clang-tidy analyzes. So the lines of the
    change are those that differ from the first parent of that commit: the diff
    GitHub has for the pull request numbers the lines as they are in its head,
    and they shift when the base branch has changed the same file since.
    """
    parents = []
    for row in git(repo_dir, "cat-file", "commit", "HEAD").splitlines():
        if not row:
            break
        if row.startswith("parent "):
            parents.append(row.split()[1])
    if len(parents) != 2 or parents[1] != head_sha:
        raise RuntimeError(
            f"The checkout is not the merge commit of the pull request head {head_sha}: "
            f"the parents of HEAD are {parents}"
        )
    return parents[0]


def changed_lines_from_ci(info, repo_dir):
    """The `Change` of every file the pull request changes, in the tree that is checked out."""
    base = base_of_merge_commit(repo_dir, info.sha)
    # The checkout is shallow: the parents of the merge commit are not there.
    Shell.check(
        f"git -C {shlex.quote(repo_dir)} fetch --depth=1 --no-tags --no-recurse-submodules origin {base}",
        strict=True,
        verbose=True,
        retries=3,
        timeout=FETCH_TIMEOUT,
    )
    return parse_changed_lines(
        git(
            repo_dir,
            "-c",
            "core.quotePath=false",
            "diff",
            "-U0",
            "--find-renames",
            "--no-ext-diff",
            base,
            "HEAD",
            "--",
            *limited_check.ANALYZED_ROOTS,
        )
    )


def touches(change, finding):
    """True when the change touches the lines of the declaration the finding is about."""
    first, last = finding.line, finding.line + finding.span - 1
    return any(first <= line <= last for line in change.lines) or any(
        first <= point < last for point in change.deletion_points
    )


def check_config(follow_records):
    """The clang-tidy configuration that leaves the check alone enabled.

    Given with `--config`, it would replace the `.clang-tidy` files of the
    tree. `InheritParentConfig` applies it on top of them instead, which keeps
    their `ExtraArgs`, so a translation unit is compiled with the options the
    full check compiles it with. The tidy build has `-Werror`, and a compiler
    warning that these options silence would fail the translation unit.
    """
    return (
        f"{{InheritParentConfig: true, Checks: '-*,{CHECK}', "
        f"CheckOptions: {{{CHECK}.FollowRecords: {str(follow_records).lower()}}}}}"
    )


def findings_of(output):
    """The findings of the check in the output of clang-tidy."""
    findings = []
    for diagnostic in limited_check.parse_diagnostics(output):
        if diagnostic["level"] != "warning" or not diagnostic["message"].endswith(f"[{CHECK}]"):
            continue
        rows = diagnostic["text"].splitlines()
        spans = [match.group("span") for match in map(_SPAN_NOTE_RE.search, rows) if match]
        if len(spans) != 1:
            raise RuntimeError(f"A finding of {CHECK} has not exactly one note with its span: {rows[0]}")
        findings.append(
            Finding(
                file=os.path.realpath(diagnostic["file"]),
                line=int(_LINE_RE.match(rows[0]).group("line")),
                span=int(spans[0]),
                text=diagnostic["text"],
            )
        )
    return findings


def not_analyzed_reason(output, returncode):
    """Why the output of clang-tidy says nothing about the check, or an empty string."""
    error = limited_check.infrastructure_error(output, returncode)
    if error:
        return error
    errors = [
        diagnostic["text"]
        for diagnostic in limited_check.parse_diagnostics(output)
        if diagnostic["level"] in limited_check.ERROR_LEVELS
    ]
    if errors:
        return "The translation unit does not compile:\n" + "\n".join(errors)
    return ""


def run_clang_tidy(tidy, plugin, arguments):
    """Run clang-tidy with the module of checks, return `(command, output, returncode)`.

    The return code is `None` when clang-tidy did not finish in time.
    """
    # `.clang-tidy` turns every warning into an error. A finding is told from
    # a compile error by its level, as in the limited clang-tidy check.
    command = [
        tidy,
        f"--load={plugin}",
        "--quiet",
        limited_check.NO_WARNINGS_AS_ERRORS,
        *arguments,
    ]
    try:
        completed = subprocess.run(
            command,
            capture_output=True,
            text=True,
            timeout=limited_check.TIDY_TIMEOUT,
            check=False,
        )
    except subprocess.TimeoutExpired as timeout:
        return command, limited_check.timeout_output(timeout), None
    return command, completed.stdout + completed.stderr, completed.returncode


def build_plugin(tidy, cxx_compiler, repo_dir, temp_dir):
    """Build the module of checks, return `(result, path of the module)`.

    It is built against the LLVM installation of the clang-tidy binary that
    loads it: the two must be of the same release.
    """
    llvm_prefix = os.path.dirname(os.path.dirname(os.path.realpath(tidy)))
    build_dir = f"{temp_dir}/clang_tidy_plugin"
    result = Result.from_commands_run(
        name="Build the check",
        command=[
            f"cmake -S {shlex.quote(f'{repo_dir}/{PLUGIN_DIR}')} -B {shlex.quote(build_dir)} -G Ninja "
            f"-DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_COMPILER={shlex.quote(cxx_compiler)} "
            f"-DClang_DIR={shlex.quote(f'{llvm_prefix}/lib/cmake/clang')}",
            f"ninja -C {shlex.quote(build_dir)}",
        ],
        with_log=True,
    )
    return result, f"{build_dir}/{PLUGIN_LIBRARY}"


def expected_in_fixture(path, follow_records):
    """The `(line, span)` of every finding the markers of a fixture expect."""
    expected = []
    with open(path, "r", encoding="utf-8") as fixture:
        for number, row in enumerate(fixture, start=1):
            for marker in _MARKER_RE.finditer(row):
                if follow_records or not marker.group("records"):
                    expected.append((number, int(marker.group("span"))))
    return sorted(expected)


def check_on_fixtures(tidy, plugin, repo_dir, log_dir):
    """Run the check on its fixtures and compare the findings with their markers.

    A module that is loaded and reports nothing looks like a clean change. So
    the fixtures are checked in every run, with the clang-tidy binary and the
    module the run uses.
    """
    stop_watch = Utils.Stopwatch()
    fixtures = sorted(glob.glob(f"{repo_dir}/{PLUGIN_DIR}/tests/*.cpp"))
    if not fixtures:
        raise RuntimeError(f"The check has no fixtures in {repo_dir}/{PLUGIN_DIR}/tests")
    log_file = f"{log_dir}/fixtures.log"
    differences = []
    with open(log_file, "w", encoding="utf-8") as log:
        for follow_records in (True, False):
            for path in fixtures:
                name = f"{os.path.basename(path)}, FollowRecords: {follow_records}"
                command, output, returncode = run_clang_tidy(
                    tidy,
                    plugin,
                    [f"--config={check_config(follow_records)}", path, *FIXTURE_COMPILE_ARGS],
                )
                log.write(f"{' '.join(command)}\n\n{output}\n")
                if returncode is None:
                    differences.append(f"{name}: clang-tidy did not finish in time")
                    continue
                reason = not_analyzed_reason(output, returncode)
                if reason:
                    differences.append(f"{name}: {reason}")
                    continue
                expected = expected_in_fixture(path, follow_records)
                found = sorted((finding.line, finding.span) for finding in findings_of(output))
                if found != expected:
                    differences.append(
                        f"{name}: expected (line, span) {sorted(set(expected) - set(found))} are not reported, "
                        f"reported {sorted(set(found) - set(expected))} are not expected; "
                        f"{len(found)} reported, {len(expected)} expected"
                    )
    return Result(
        name="Test the check",
        status=Result.Status.FAIL if differences else Result.Status.OK,
        start_time=stop_watch.start_time,
        duration=stop_watch.duration,
        info="\n".join(differences),
        files=[log_file],
    )


def analyze(translation_unit, tidy, plugin, db_dir, filter_regex, log_dir, changes, repo_dir):
    """Analyze one translation unit and turn the outcome into a `Result`.

    `changes` is the `Change` of every changed file by its resolved path.
    """
    stop_watch = Utils.Stopwatch()
    name = os.path.relpath(translation_unit, repo_dir)
    log_file = f"{log_dir}/{Utils.normalize_string(name)}.log"
    print(f"> clang-tidy {name}")
    command, output, returncode = run_clang_tidy(
        tidy,
        plugin,
        [
            "-p",
            db_dir,
            f"--config={check_config(follow_records=True)}",
            f"--header-filter={filter_regex}",
            translation_unit,
        ],
    )
    with open(log_file, "w", encoding="utf-8") as log:
        log.write(" ".join(command) + "\n\n" + output)

    if returncode is None:
        status = Result.Status.ERROR
        info = f"clang-tidy did not finish within {limited_check.TIDY_TIMEOUT} seconds"
    elif reason := not_analyzed_reason(output, returncode):
        status, info = Result.Status.ERROR, reason
    else:
        touched = [
            finding
            for finding in findings_of(output)
            if finding.file in changes and touches(changes[finding.file], finding)
        ]
        status = Result.Status.FAIL if touched else Result.Status.OK
        info = "\n".join(finding.text for finding in touched)

    return Result(
        name=name,
        status=status,
        start_time=stop_watch.start_time,
        duration=stop_watch.duration,
        info=info,
        files=[log_file],
    )


def run(changes, repo_dir, build_dir, temp_dir):
    """Run the check on the lines of `changes` and report it as a single `Result`.

    `changes` is the `Change` of every changed file by its path in the repository.
    """
    stop_watch = Utils.Stopwatch()
    changed = limited_check.analyzable_changed_files(changes, repo_dir)
    print(f"Changed files the check analyzes: {changed}")
    if not changed:
        return Result.create_from(
            name=RESULT_NAME,
            status=Result.Status.SKIPPED,
            stopwatch=stop_watch,
            info="The change touches no C or C++ file that clang-tidy analyzes",
        )

    log_dir = f"{temp_dir}/clang_tidy_ast_ownership_logs"
    os.makedirs(log_dir, exist_ok=True)
    tidy = limited_check.clang_tidy_binary(build_dir)
    cxx_compiler = limited_check.read_cmake_cache_value(build_dir, "CMAKE_CXX_COMPILER")
    if not cxx_compiler:
        raise RuntimeError(f"CMAKE_CXX_COMPILER is not set in {build_dir}/CMakeCache.txt")
    build, plugin = build_plugin(tidy, cxx_compiler, repo_dir, temp_dir)
    results = [build]
    if build.is_ok():
        results.append(check_on_fixtures(tidy, plugin, repo_dir, log_dir))
    if not results[-1].is_ok():
        return Result.create_from(name=RESULT_NAME, results=results, stopwatch=stop_watch)

    compile_commands = limited_check.load_compile_commands(build_dir, repo_dir)
    translation_units, notes = limited_check.select_translation_units(
        changed, repo_dir, compile_commands
    )
    if notes:
        # The notes are worded for the limited clang-tidy check, which leaves
        # what it does not analyze to the full one. The full check does not run
        # this check.
        notes.insert(
            0,
            "Some changed files are not analyzed. The notes below are those of the limited "
            "clang-tidy check: where they leave a file to the full clang-tidy check, that "
            "does not hold for this check, which nothing else runs.",
        )
    for note in notes:
        print(f"NOTE: {note}")
    if not translation_units:
        return Result.create_from(
            name=RESULT_NAME, results=results, stopwatch=stop_watch, info=notes
        )

    entries = [compile_commands[unit] for unit in translation_units]
    database_dir = limited_check.write_compile_commands_subset(
        entries, f"{temp_dir}/clang_tidy_ast_ownership_db"
    )
    prerequisites = limited_check.generated_prerequisites(entries, build_dir)
    # `ninja` without targets builds everything, so it is not run when the units
    # need nothing generated.
    if prerequisites:
        limited_check.assert_no_clang_tidy(prerequisites, build_dir)
        results.append(
            Result.from_commands_run(
                name="Generate sources",
                command="ninja " + " ".join(shlex.quote(target) for target in prerequisites),
                workdir=build_dir,
                with_log=True,
            )
        )
        if not results[-1].is_ok():
            return Result.create_from(
                name=RESULT_NAME, results=results, stopwatch=stop_watch, info=notes
            )

    filter_regex = limited_check.header_filter_regex(
        [path for path in changed if path.endswith(limited_check.HEADER_SUFFIXES)]
    )
    changes_by_real_path = {
        os.path.realpath(f"{repo_dir}/{path}"): changes[path] for path in changed
    }
    workers = limited_check.max_workers(len(translation_units))
    print(
        f"Running [{tidy}] on {len(translation_units)} translation unit(s) "
        f"with {workers} worker(s), --header-filter={filter_regex}"
    )
    with ThreadPoolExecutor(max_workers=workers) as pool:
        results.extend(
            pool.map(
                lambda unit: analyze(
                    unit,
                    tidy,
                    plugin,
                    database_dir,
                    filter_regex,
                    log_dir,
                    changes_by_real_path,
                    repo_dir,
                ),
                translation_units,
            )
        )

    return Result.create_from(
        name=RESULT_NAME, results=results, stopwatch=stop_watch, info=notes
    )
