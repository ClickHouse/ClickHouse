"""Check headers for unused includes with the `misc-include-cleaner` check of clang-tidy.

The tidy build cannot do this: clang-tidy reports the findings of this check only for
the file it is given, and the tidy build gives it source files. So `.clang-tidy` keeps
the check disabled, and this script runs clang-tidy on every header alone, with only
this check enabled. Missing includes are not reported.

It is the step `Unused includes in headers` of every `Build (arm_tidy, i/N)` job, on
the `i`-th of `N` parts of the headers. To run it locally, from the repository root,
with a configured build directory:

    # every header
    python3 -m ci.jobs.scripts.clang_tidy_unused_includes_in_headers --build-dir <build directory>
    # the headers changed on the current branch, committed or not
    python3 -m ci.jobs.scripts.clang_tidy_unused_includes_in_headers --build-dir <build directory> --changed-since origin/master
    # the named headers
    python3 -m ci.jobs.scripts.clang_tidy_unused_includes_in_headers --build-dir <build directory> src/Core/Field.h

A header has no compile command of its own, so it gets the compile command of a source
file that uses it, with the name of the file replaced, see `donor_source_file`.

A header that does not compile alone, because it relies on the includes of its users,
cannot be checked: after a compiler error the check reports includes that are used as
unused. Such a header is listed and does not fail the check. The fix is to add the
include or the forward declaration it is missing.

To fix a finding, remove the include. If the include is needed although the check does
not see it (it is used only by a macro that the header defines, or the header exists
to provide it to its users), keep it with `// IWYU pragma: keep` or
`// IWYU pragma: export`. An include that is used only under a condition belongs under
the `#if` of that condition.
"""

import argparse
import json
import os
import shlex
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor

from ci.jobs.scripts import clang_tidy_changed_files as tidy

REPO_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.realpath(__file__)))))

# Own code. The other directories of `base` are bundled third-party libraries.
CHECKED_DIRS = ("src", "programs", "base/base")

# The whole clang-tidy configuration of this check.
TIDY_CONFIG = "{Checks: '-*,misc-include-cleaner', CheckOptions: {misc-include-cleaner.MissingIncludes: false}}"

# A header is parsed as a C++ source file. Without an error limit the compiler gives up
# on a header with many warnings, for example about unused macros.
TIDY_ARGUMENTS = (
    "--extra-arg-before=-xc++",
    "--extra-arg=-Wno-pragma-once-outside-header",
    "--extra-arg=-ferror-limit=0",
)

FINDING = "[misc-include-cleaner]"
# Only this stops the compiler from seeing the whole header. A warning that `-Werror`
# turns into an error keeps the name of its warning option and does not.
COMPILER_ERROR = "[clang-diagnostic-error]"


def is_checked_header(path, repo_dir):
    return (
        path.endswith(tidy.HEADER_SUFFIXES)
        and tidy.is_under_any(path, CHECKED_DIRS)
        and not tidy.is_tidy_disabled_path(path, repo_dir)
    )


def all_headers(repo_dir):
    headers = []
    for checked_dir in CHECKED_DIRS:
        for directory, _, names in os.walk(os.path.join(repo_dir, checked_dir)):
            for name in names:
                path = os.path.relpath(os.path.join(directory, name), repo_dir)
                if is_checked_header(path, repo_dir):
                    headers.append(path)
    return sorted(headers)


def changed_headers(repo_dir, revision):
    """The checked headers that differ from the merge base of `revision` and `HEAD`, including uncommitted changes."""

    def git(*arguments):
        return subprocess.run(
            ["git", *arguments], cwd=repo_dir, check=True, capture_output=True, text=True
        ).stdout

    base = git("merge-base", revision, "HEAD").strip()
    paths = git("diff", "--name-only", "--diff-filter=d", base).splitlines()
    paths += git("ls-files", "--others", "--exclude-standard").splitlines()
    return sorted({path for path in paths if is_checked_header(path, repo_dir)})


def donor_source_file(header, repo_dir, compile_commands):
    """The source file whose compile command the header is parsed with.

    It is a source file that includes the header directly, the one with the same name
    if there is one. A header that no source file includes directly gets the first
    source file of its directory, or of the nearest directory above it that has one.
    """

    def is_built(path):
        return os.path.join(repo_dir, path) in compile_commands

    includers = [path for path in tidy.direct_includers(header, repo_dir) if is_built(path)]
    same_name = os.path.splitext(header)[0] + ".cpp"
    if same_name in includers:
        return same_name
    if includers:
        return includers[0]
    directory = os.path.dirname(header)
    while True:
        prefix = os.path.join(repo_dir, directory, "")
        below = sorted(path for path in compile_commands if path.startswith(prefix))
        if below:
            return os.path.relpath(below[0], repo_dir)
        if not directory:
            raise RuntimeError(
                f"No source file of {repo_dir} has a compile command in the build directory. "
                "The repository path must be the one the build was configured with."
            )
        directory = os.path.dirname(directory)


def header_compile_command(header_path, donor):
    """The compile command of the source file `donor`, for the header instead of the source file."""
    arguments = [header_path if a == donor["file"] else a for a in shlex.split(donor["command"])]
    return {"directory": donor["directory"], "file": header_path, "command": shlex.join(arguments)}


def check_header(clang_tidy, database_dir, header_path):
    """Run clang-tidy on one header.

    Returns `(findings, compiler_error, failure)`: the unused includes as `(line, message)`,
    the first compiler error if the header does not compile alone, and the reason if
    clang-tidy did not give a verdict at all.
    """
    command = [clang_tidy, "-p", database_dir, f"--config={TIDY_CONFIG}", "--quiet", *TIDY_ARGUMENTS, header_path]
    try:
        completed = subprocess.run(command, capture_output=True, text=True, timeout=tidy.TIDY_TIMEOUT, check=False)
    except subprocess.TimeoutExpired:
        return [], None, f"clang-tidy did not finish within {tidy.TIDY_TIMEOUT} seconds"
    output = completed.stdout + completed.stderr
    failure = tidy.infrastructure_error(output, completed.returncode)
    if failure:
        return [], None, failure
    diagnostics = tidy.parse_diagnostics(output)
    for diagnostic in diagnostics:
        if COMPILER_ERROR in diagnostic["message"]:
            return [], diagnostic["message"].replace(COMPILER_ERROR, "").strip(), None
    findings = sorted(
        {
            (int(diagnostic["text"].split(":")[1]), diagnostic["message"].replace(FINDING, "").strip())
            for diagnostic in diagnostics
            if FINDING in diagnostic["message"] and os.path.normpath(diagnostic["file"]) == header_path
        }
    )
    return findings, None, None


def run(build_dir, clang_tidy, headers=None, shard=None, repo_dir=REPO_DIR):
    """Check the headers and print the report.

    `headers` are repository-relative paths, all checked headers by default. `shard` is
    `(i, N)`: check the `i`-th of `N` parts of them. Returns True when no header has an
    unused include and clang-tidy gave a verdict for every header.
    """
    build_dir = os.path.realpath(build_dir)
    compile_commands = tidy.load_compile_commands(build_dir, repo_dir)
    if headers is None:
        headers = all_headers(repo_dir)
    if shard:
        index, count = shard
        headers = headers[index - 1 :: count]

    with tempfile.TemporaryDirectory() as database_dir:
        entries = []
        for header in headers:
            donor = donor_source_file(header, repo_dir, compile_commands)
            entries.append(
                header_compile_command(os.path.join(repo_dir, header), compile_commands[os.path.join(repo_dir, donor)])
            )
        with open(f"{database_dir}/compile_commands.json", "w", encoding="utf-8") as database:
            json.dump(entries, database)

        workers = tidy.max_workers(len(headers))
        print(f"Checking {len(headers)} headers for unused includes, {workers} at a time", flush=True)
        with ThreadPoolExecutor(max_workers=workers) as pool:
            results = list(
                pool.map(lambda header: check_header(clang_tidy, database_dir, os.path.join(repo_dir, header)), headers)
            )

    failures = [(header, failure) for header, (_, _, failure) in zip(headers, results) if failure]
    not_compiled = [(header, error) for header, (_, error, _) in zip(headers, results) if error]
    findings = [(header, *finding) for header, (found, _, _) in zip(headers, results) for finding in found]

    if not_compiled:
        print(f"\n{len(not_compiled)} headers do not compile alone and were not checked:")
        for header, error in not_compiled:
            print(f"  {header}: {error}")
    if failures:
        print(f"\nclang-tidy gave no verdict for {len(failures)} headers:")
        for header, failure in failures:
            print(f"  {header}: {failure}")
    if findings:
        print(f"\n{len(findings)} unused includes in {len({header for header, _, _ in findings})} headers:")
        for header, line, message in findings:
            print(f"{header}:{line}: {message} {FINDING}")
        print(
            "\nRemove the include. If it is needed although the check does not see it, "
            "see ci/jobs/scripts/clang_tidy_unused_includes_in_headers.py."
        )
    elif not failures:
        print("\nNo unused includes found")
    return not findings and not failures


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("--build-dir", required=True, help="Configured build directory with `compile_commands.json`")
    parser.add_argument("--clang-tidy", default="clang-tidy", help="The clang-tidy binary (default: clang-tidy)")
    parser.add_argument(
        "--changed-since",
        metavar="REVISION",
        help="Check the headers changed since the merge base with this revision, for example `origin/master`",
    )
    parser.add_argument("headers", nargs="*", help="Headers to check (default: all)")
    args = parser.parse_args()

    headers = None
    if args.changed_since:
        if args.headers:
            parser.error("give either --changed-since or headers, not both")
        headers = changed_headers(REPO_DIR, args.changed_since)
    elif args.headers:
        headers = [os.path.relpath(os.path.realpath(header), REPO_DIR) for header in args.headers]
        for header in headers:
            if not is_checked_header(header, REPO_DIR) or not os.path.isfile(os.path.join(REPO_DIR, header)):
                parser.error(f"{header} is not a header of {', '.join(CHECKED_DIRS)}")

    sys.exit(0 if run(args.build_dir, args.clang_tidy, headers) else 1)


if __name__ == "__main__":
    main()
