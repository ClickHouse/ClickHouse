import argparse
import json
import math
import multiprocessing
import os
import pathlib
import re
import shlex
import subprocess
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

from praktika.info import Info
from praktika.result import Result
from praktika.utils import Shell, Utils
from ci.jobs.scripts.settings_history import (
    SETTINGS_DECLARATION_FILES,
    current_version as settings_current_version,
    violation_message as settings_violation_message,
    violations as settings_history_violations,
)
from ci.jobs.scripts.check_style.check_broken_links import check_pr as check_pr_links
from ci.jobs.scripts.check_style.commented_code import check_commented_code
from ci.jobs.scripts.check_style.clickhouse_spelling import (
    CLICKHOUSE_ANY_SPELLING,
    CLICKHOUSE_CORRECT_SPELLINGS,
    clickhouse_misspellings,
)

NPROC = multiprocessing.cpu_count()


def chunk_list(data, n):
    """Split the data list into n nearly equal-sized chunks."""
    chunk_size = math.ceil(len(data) / n)
    for i in range(0, len(data), chunk_size):
        yield data[i : i + chunk_size]


def run_check_concurrent(check_name, check_function, files, nproc=NPROC):
    stop_watch = Utils.Stopwatch()

    if not files:
        print(f"File list is empty [{files}]")
        raise

    file_chunks = list(chunk_list(files, nproc))
    results = []

    # Run check_function concurrently on each chunk
    with ProcessPoolExecutor(max_workers=NPROC) as executor:
        futures = [executor.submit(check_function, chunk) for chunk in file_chunks]
        # Wait for results and process them (optional)
        for future in futures:
            try:
                res = future.result()
                if res and res not in results:
                    results.append(res)
            except Exception as e:
                results.append(f"Exception in {check_name}: {e}")

    result = Result(
        name=check_name,
        status=Result.Status.OK if not results else Result.Status.FAIL,
        start_time=stop_watch.start_time,
        duration=stop_watch.duration,
        info="\n".join(results) if results else "",
    )
    return result


def check_duplicate_includes(file_path):
    includes = []
    with open(file_path, "r", encoding="utf-8", errors="ignore") as f:
        for line in f:
            if re.match(r"^#include ", line):
                includes.append(line.strip())

    include_counts = {line: includes.count(line) for line in includes}
    duplicates = {line: count for line, count in include_counts.items() if count > 1}

    if duplicates:
        return f"{file_path}: {duplicates}"
    return ""


def _embedded_doc_lines(lines):
    """Return the set of 0-based indices of lines covered by R"DOCS_MD( ... )DOCS_MD"
    raw-string literals (verbatim Markdown documentation embedded into source files)."""
    exempt = set()
    in_raw = False
    for i, line in enumerate(lines):
        if not in_raw:
            idx = line.find('R"DOCS_MD(')
            if idx != -1:
                exempt.add(i)
                if ')DOCS_MD"' not in line[idx + len('R"DOCS_MD(') :]:
                    in_raw = True
        else:
            exempt.add(i)
            if ')DOCS_MD"' in line:
                in_raw = False
    return exempt


def check_whitespaces(files) -> str:
    """
    Returns True if all files pass (no ugly double spaces after comma
    outside of alignment/exception cases). Prints each offending line
    as: "<file>:<line_number><original line>".
    """
    # Exceptions: lines matching any of these patterns are skipped
    EXCEPTIONS = [
        re.compile(r'^\s*"SELECT splitByWhitespace\(\'[^\']*\'\);",$'),
    ]

    # Detect ",  " or ",   " followed by a non-space and not a slash
    DOUBLE_WS_AFTER_COMMA = re.compile(r",( {2,3})[^ /]")

    # Exempt lines that look like number tables, e.g. "{ 10, -1,  2 }"
    NUM_TABLE_RE = re.compile(r"(?:-?\d+\w*,\s+){3,}")

    # Alignment check on neighboring lines at the same column
    ALIGN_RE = re.compile(r"^[ -][^ ]$")

    violations = []

    for file in files:
        try:
            with open(file, "r", encoding="utf-8", errors="replace") as fh:
                lines = fh.readlines()
        except OSError as e:
            print(f"{file}: could not read file: {e}")
            violations.append(f"{file}: could not read file: {e}")
            continue

        # Skip the verbatim Markdown documentation embedded as R"DOCS_MD( ... )DOCS_MD"
        # raw-string literals in the format source files: it contains aligned Markdown
        # tables that legitimately have double spaces.
        embedded_doc = _embedded_doc_lines(lines)

        # Need previous and next line for alignment checks, so skip first/last
        for i in range(1, len(lines) - 1):
            line = lines[i]

            # Skip lines inside embedded documentation raw strings
            if i in embedded_doc:
                continue

            # Skip exception lines entirely
            if any(p.search(line) for p in EXCEPTIONS):
                continue

            m = DOUBLE_WS_AFTER_COMMA.search(line)
            if not m:
                continue

            # Column right before the end of the matched spaces (Perl $+[1] - 1)
            pos = m.end(1) - 1

            prev_slice = lines[i - 1][pos : pos + 2] if pos < len(lines[i - 1]) else ""
            next_slice = lines[i + 1][pos : pos + 2] if pos < len(lines[i + 1]) else ""

            # If either neighbor looks like alignment at that column, skip
            if ALIGN_RE.match(prev_slice) or ALIGN_RE.match(next_slice):
                continue

            # Skip numeric table-like lines
            if NUM_TABLE_RE.search(line):
                continue
            # Violation
            print(f"{file}:{i + 1}{line}")
            violations.append(f"{file}:{i + 1}{line}")

    return "\n".join(violations)


def check_yamllint(file_paths):
    file_paths = " ".join([f"'{file}'" for file in file_paths])
    exit_code, out, err = Shell.get_res_stdout_stderr(
        f"yamllint --config-file=./.yamllint {file_paths}", verbose=False
    )
    return out or err


def check_xmllint(file_paths):
    if not isinstance(file_paths, list):
        file_paths = [file_paths]
    # Pass the files as separate arguments, without a shell. A `sh -c` command line is a
    # single argument, limited to 128 KiB by the kernel (`MAX_ARG_STRLEN`), and the names
    # of all XML files under `tests/` and `programs/` are about 260 KB, so with two CPUs
    # (two chunks) it failed with `[Errno 7] Argument list too long: '/bin/sh'`.
    proc = subprocess.run(
        ["xmllint", "--noout", "--nonet", *file_paths],
        capture_output=True,
        text=True,
        check=False,
    )
    return proc.stdout.strip() or proc.stderr.strip()


# A test runs for at most 10 minutes: looking further back in a system log only reads more rows.
LOG_WINDOW_RE = re.compile(
    r"\bevent_time\s*>=?\s*now\(\)\s*-\s*"
    r"(?:interval\s*'?(\d+)'?\s*(second|minute|hour|day|week|month)s?\b|(\d+)\b(?!\s*[*/]))",
    re.IGNORECASE,
)
LOG_WINDOW_UNIT_SECONDS = {"second": 1, "minute": 60, "hour": 3600, "day": 86400, "week": 604800, "month": 2592000}
MAX_LOG_WINDOW_SECONDS = 600


def check_functional_test_cases(files):
    """
    Queries with event_date should have yesterday() not today()
    Queries with event_time should not look back more than 10 minutes
    NOTE: it is not that accurate, but at least something.
    """

    patterns = [
        re.compile(
            r"(?i)where.*?\bevent_date\s*(=|>=)\s*today\(\)(?!\s*-\s*1)",
            re.IGNORECASE | re.DOTALL,
        )
    ]

    errors = []
    for test_case in files:
        try:
            with open(test_case, "r", encoding="utf-8", errors="replace") as f:
                file_content = " ".join(
                    f.read().splitlines()
                )  # Combine lines into a single string

            # Check if any pattern matches in the concatenated string
            if any(pattern.search(file_content) for pattern in patterns):
                errors.append(
                    f"event_date should be filtered using >=yesterday() in {test_case} (to avoid flakiness)"
                )

            for match in LOG_WINDOW_RE.finditer(file_content):
                amount, unit, seconds = match.groups()
                window = int(seconds) if seconds else int(amount) * LOG_WINDOW_UNIT_SECONDS[unit.lower()]
                if window > MAX_LOG_WINDOW_SECONDS:
                    errors.append(
                        f"{test_case} filters event_time over more than 10 minutes ('{match.group(0)}'): tests take at most 10 minutes"
                    )

            if "0_stateless" in test_case:
                name = os.path.basename(test_case)
                has_streaming_queries_in_name = "_streaming_queries_" in name
                has_streaming_in_content = (
                    re.search(
                        r"enable_streaming_queries\s*=?\s*(0|1|true|false)\b",
                        file_content,
                    )
                    or "streaming.lib" in file_content
                )

                if has_streaming_in_content and not has_streaming_queries_in_name:
                    errors.append(
                        f"{test_case} uses enable_streaming_queries or streaming.lib but has no _streaming_queries_ in its name"
                    )

                if has_streaming_queries_in_name and not has_streaming_in_content:
                    errors.append(
                        f"{test_case} has _streaming_queries_ in its name but uses neither enable_streaming_queries nor streaming.lib"
                    )

        except Exception as e:
            errors.append(f"Error checking {test_case}: {e}")

    for test_case in files:
        if "fail" in test_case:
            errors.append(f"test case {test_case} includes 'fail' in its name")

    return " ".join(errors)


# A `SELECT` star projection can include optional `DISTINCT` / `ALL` and a table alias.
# It still materializes the server-side path column in the shell.
STAR_PROJECTION_RE = (
    r"\bselect\s+(?:(?:distinct|all)\s+)?"
    r"(?:[^\"`|;]*?,\s*)?(?:[A-Za-z_]\w*\.)?\*"
)

# A query that pulls a server-side filesystem path out of a system table into the shell.
# Single quotes are allowed inside the window so that a derived expression such as
# `concat(path, '/data.bin')` is still recognized; double quotes, backticks, pipes, and
# semicolons still bound the match to one query.
SYSTEM_PATH_TABLE_RE = (
    r"`?(?:parts|detached_parts|projection_parts|tables|disks|databases|detached_tables|"
    r"distribution_queue|remote_data_paths|filesystem_cache_settings)`?(?=[\s;])"
)
FETCHES_SERVER_PATH_RE = re.compile(
    r"(?i)(?:[`\"]?\b(?:path|data_path|data_paths|metadata_path|cache_paths|local_path)\b[`\"]?[^\"`|;]{0,300}?"
    rf"\bfrom\s+system\.{SYSTEM_PATH_TABLE_RE}"
    rf"|{STAR_PROJECTION_RE}[^\"`|;]{{0,300}}?\bfrom\s+system\.{SYSTEM_PATH_TABLE_RE})"
)
# The server data root fetched as `SELECT value` or a star projection from
# `system.server_settings` where `name = 'path'` or `name IN ('path')`. The `value` token (or `*`) is required
# so that queries that merely inspect the setting without materializing the path (e.g.
# `SELECT count()`) are not classified as a path fetch.
FETCHES_SERVER_ROOT_RE = re.compile(
    rf"(?i)(?:[`\"]?\bvalue\b[`\"]?|{STAR_PROJECTION_RE})[^\"`|;]{{0,100}}?\bfrom\s+system\.`?server_settings`?(?=[\s;])"
    r"[^\"`|;]{0,100}?(?:`?name`?\s*=\s*'path'|'path'\s*=\s*`?name`?|`?name`?\s+in\s*\([^)]*'path'[^)]*\))"
)
# Wrapper commands that can precede the actual mutation verb without changing what it does,
# their options and numeric arguments (`sudo -n rm ...`, `timeout 60 rm ...`), options that
# consume a following value (`sudo -u nobody rm ...`, `env -u HOME rm ...`,
# `timeout -s KILL 60 rm ...`), and leading variable assignments (`FOO=1 rm ...`). All of
# these must be skipped over, otherwise the mutation verb is not recognized and the check is
# trivially bypassed. An option's value may not start with `-`, and the regex engine
# backtracks when the value would swallow the mutation verb itself (`sudo -n rm ...`).
MUTATION_CMD_WRAPPER = (
    r"(?:sudo|command|builtin|exec|env|time|nice|ionice|nohup|stdbuf|timeout|xargs)"
)
MUTATION_CMD_WRAPPER_ARG = r"(?:-{1,2}[\w-]+(?:=[^\s;|&<>`]+|\s+[^-\s;|&<>`][^\s;|&<>`]*)?|[0-9]+(?:\.[0-9]+)?[smhd]?)"
MUTATION_CMD_ASSIGNMENT_VALUE = r"(?:'[^']*'|\"(?:\\.|[^\"\\])*\"|[^\s;|&<>`]+)"
MUTATION_CMD_PREFIX = (
    rf"(?:[A-Za-z_]\w*={MUTATION_CMD_ASSIGNMENT_VALUE}\s+"
    rf"|{MUTATION_CMD_WRAPPER}\s+(?:{MUTATION_CMD_WRAPPER_ARG}\s+)*)*"
)
FILE_MUTATION_VERBS = r"rm|cp|mv|dd|truncate|ln|chmod|touch|mkdir|tar|install|shred|tee"
# Shell commands that create, modify, or delete files, at the start of a line or after
# anything that can precede a command: a pipe / & / ; / subshell / group / backtick /
# `case` branch delimiter, or a shell keyword (`if true; then rm ...; fi` compressed onto
# one line must not slip through), optionally behind benign wrappers and assignments.
FILE_MUTATION_CMD_RE = re.compile(
    r"(?:^|[!|&;(){)`]|\b(?:if|then|elif|else|do|while|until)\b)\s*"
    + MUTATION_CMD_PREFIX
    + rf"(?:{FILE_MUTATION_VERBS})\s"
)
SED_IN_PLACE_RE = re.compile(
    r"\bsed\s+(?:(?:--?[\w-]+)(?:=[^\s]+)?\s+)*(?:-\w*i\w*|--in-place(?:=[^\s]+)?)(?:\s|$)"
)
# Redirection into a path built from a shell variable, except well-known test scratch areas.
REDIRECT_TO_VAR_RE = re.compile(
    r"(?<!-)>(?:>|\|)?\s*\"?\$\{?(?!CLICKHOUSE_TMP|CUR_DIR|CURDIR|USER_FILES_PATH"
    r"|CLICKHOUSE_USER_FILES|CLICKHOUSE_SCHEMA_FILES|CLICKHOUSE_LOG|\()"
)
# Redirection into a path built from command substitution. A `$(mktemp)` scratch path is
# fine, but any other substitution is suspicious once the file fetches a server path. This
# includes helpers that conceal the system-table query from the redirection line.
REDIRECT_TO_COMMAND_SUBSTITUTION_RE = re.compile(r"(?<!-)>(?:>|\|)?\s*\"?(?:\$\(|`)")
# Exempt only a redirect whose complete target is the default `mktemp` scratch path.
# Arguments can select a server-owned directory, so they must be treated as suspicious.
REDIRECT_TO_MKTEMP_RE = re.compile(
    r"(?<!-)>(?:>|\|)?\s*\"?\$\(\s*mktemp\s*\)\"?\s*(?:$|[;|&])"
)
# An `sh -c` / `bash -c` / `eval` payload is opaque: a quote in front of a mutation verb hides
# it from the command-position anchor of the patterns above.
SHELL_COMMAND_STRING_RE = re.compile(
    r"(?:^|[!|&;(){)`]|\b(?:if|then|elif|else|do|while|until)\b)\s*"
    r"(?P<executor>(?:sh|bash)\s+-c\b)|(?P<eval>\beval\s+)"
)
# ... except when the payload is provably a plain call of a shell function of the test itself:
# a literal command word that is not a mutation verb, followed only by plain arguments and
# simple variable expansions, with no way to reach a second command (no separator, redirection,
# or command substitution). Such a payload hides nothing - the function body lives in the same
# file, and every one of its lines is scanned by this check on its own - so it must not arm the
# check. This is the `bash -c insert_thread &` idiom that stress tests use to spawn background
# threads. Only the payload is exempted: the rest of the line is still matched by every pattern
# above, so a mutation or a redirection that follows it is still reported.
SHELL_COMMAND_STRING_PLAIN_CALL_RE = re.compile(
    rf"""(?x)
    (?:sh|bash)\s+-c\s+
    (?P<quote>["']?)
    (?!(?:{FILE_MUTATION_VERBS})\b)
    [A-Za-z_]\w*                                 # the function or command to call
    (?:\s+(?:\$\{{?\w+\}}?|[\w@%.,:=+/-]+))*     # plain arguments and simple variables
    (?P=quote)
    """
)
CLICKHOUSE_DISKS_WRITE_RE = re.compile(
    r"""(?x)
    \bclickhouse(?:-|\s+)disks\b
    [^|;&]*?
    (?:--query|(?<![\w-])-q)\s*(?:=\s*)?[\"']?\s*
    (?:write|w|remove|rm|delete|copy|cp|move|mv|mkdir|link|ln|touch|create|sed|packed-io|packed_io)\b
    """
)

# Do not add new entries: tests that modify the server's data on disk must be integration
# tests instead. The only acceptable additions are false positives - tests that only touch
# their own scratch files - and they must say so in a comment.
SERVER_DATA_MANIPULATION_EXCLUSIONS = {
    # False positive: truncates one part metadata file (`checksums.txt`) to zero bytes, which is
    # the exact state the fix has to survive, and does not copy or move anything - so the blob
    # reference-counting hazard this check guards against cannot arise. The test is already tagged
    # no-object-storage and no-shared-merge-tree, pins `part_storage_type = 'Full'`, asserts the
    # path is absolute, and detaches the table around the edit.
    "03599_empty_checksums_txt_not_fatal.sh",
    # False positive: writes only an mktemp scratch file under CLICKHOUSE_TMP.
    "04326_disks_app_read_checksums.sh",
    # False positive: no server is involved. The test runs `clickhouse-local` with `HOME` pointed
    # at a per-test directory under CLICKHOUSE_TMP, so the path it reads from `system.tables` is
    # inside that directory, and the files it corrupts are the ones `clickhouse-local` itself
    # wrote there a few lines earlier.
    "05227_broken_persisted_table_does_not_block_clickhouse_local.sh",
    # False positive: no server is involved. The test runs `clickhouse-local` with `--path` set to a
    # per-test directory under CLICKHOUSE_TMP, so the path it reads from `system.tables` is inside
    # that directory, and the files it corrupts are the ones `clickhouse-local` itself wrote there.
    "05407_clickhouse_local_buffer_flush_with_broken_table_load.sh",
}


def strip_shell_comment(line):
    """
    Cut a shell line at the first `#` that actually starts a comment: unquoted, not
    backslash-escaped, and at the start of a word. A naive `line.split("#")[0]` would also
    chop quoted payloads such as `echo '# broken' > "$path/data.bin"`, truncating the line
    before the redirection and bypassing the check.
    """
    quote = None
    i = 0
    while i < len(line):
        c = line[i]
        if quote == "'":
            if c == "'":
                quote = None
        elif quote == '"':
            if c == "\\":
                i += 1
            elif c == '"':
                quote = None
        elif c == "\\":
            i += 1
        elif c in "'\"":
            quote = c
        elif c == "#" and (i == 0 or line[i - 1] in " \t;|&(){}"):
            return line[:i]
        i += 1
    return line


SQL_BLOCK_COMMENT_RE = re.compile(r"/\*.*?\*/", re.DOTALL)


def strip_sql_comments(text):
    """
    Remove both comment forms of ClickHouse SQL from `text`: `/* ... */`, which may span lines, and
    `--` to the end of its line. Quoting is not tracked, so a `--` inside a string literal is cut
    as well; no check here reads such a literal.
    """
    text = SQL_BLOCK_COMMENT_RE.sub(" ", text)
    return "\n".join(line.split("--")[0] for line in text.splitlines())


# `clickhouse-local` is not the server: it runs against its own `--path`, so a filesystem
# path it reports from a system table points into the test's own scratch directory, and
# removing or rewriting a file there is not a manipulation of the server's data.
CLICKHOUSE_LOCAL_RE = re.compile(r"\$\{?CLICKHOUSE_LOCAL\}?|\bclickhouse(?:-|\s+)local\b")


def command_end(text, quote=None):
    """
    Where the command that `text` starts inside ends, as `(index, quote)`.

    `index` is the position of the first separator that is not inside a quoted string, or
    `None` when the command continues past the end of `text`; `quote` is then the quote
    character left open, so the scan can resume on the following line.
    """
    i = 0
    continued = False
    while i < len(text):
        c = text[i]
        if quote == "'":
            if c == "'":
                quote = None
        elif quote == '"':
            if c == "\\":
                i += 1
            elif c == '"':
                quote = None
        elif c == "\\":
            continued = i == len(text) - 1
            i += 1
        elif c in "'\"":
            quote = c
        elif c in ";|&)`":
            return i, None
        i += 1
    if quote is None and not continued:
        # A command ends with its line unless it is continued by a trailing backslash.
        return len(text), None
    return None, quote


def strip_clickhouse_local(code, pending=None):
    """
    Remove every `clickhouse-local` invocation from `code`, as `(remainder, pending)`.

    Only the invocation itself is removed, up to the end of its command - the text around it
    stays, so a server-side query that precedes or follows it on the same line is still seen.
    `pending` carries an invocation whose command continues on the following lines: `None`
    when there is none, the quote character left open by its query, or an empty string when
    it continues unquoted.
    """
    kept = []
    while True:
        if pending is not None:
            end, quote = command_end(code, pending or None)
            if end is None:
                return " ".join(kept), quote or ""
            pending = None
            code = code[end:]

        match = CLICKHOUSE_LOCAL_RE.search(code)
        if match is None:
            kept.append(code)
            return " ".join(kept), None

        kept.append(code[: match.start()])
        code = code[match.end() :]
        pending = ""


def executable_shell_content(lines):
    """
    Return the shell text that can execute a system-table query.

    `echo` and `printf` payloads are output, not commands, and quoted heredoc bodies are
    similarly inert. Omitting them avoids arming the file-level check on documentation or
    generated SQL text while retaining every executable command and unquoted heredoc.
    A `clickhouse-local` invocation is omitted as well: it queries its own `--path`, so the
    paths it reports are the test's own, not the server's.
    """
    result = []
    quoted_heredoc_end = None
    clickhouse_local_pending = None
    quoted_heredoc_re = re.compile(r"<<-?\s*(['\"])([A-Za-z_][A-Za-z0-9_]*)\1")
    output_command_re = re.compile(r"^\s*(?:echo|printf)\b")
    command_substitution_re = re.compile(r"`([^`]*)`|\$\(([^()]*)\)")

    for line in lines:
        if quoted_heredoc_end is not None:
            if line.strip() == quoted_heredoc_end:
                quoted_heredoc_end = None
            continue

        code = strip_shell_comment(line)
        heredoc_match = quoted_heredoc_re.search(code)
        if heredoc_match:
            quoted_heredoc_end = heredoc_match.group(2)

        # Drop every `clickhouse-local` invocation, including one whose query started on an
        # earlier line, but keep the text around it: a server-side query before or after the
        # invocation - even on the line where its multiline query closes - still counts.
        code, clickhouse_local_pending = strip_clickhouse_local(code, clickhouse_local_pending)

        if output_command_re.match(code):
            # An output command can still execute a query in command substitution, e.g.
            # `echo > `clickhouse-client -q "SELECT path ..."``. Keep that executable
            # fragment while discarding the ordinary payload text.
            # An empty substitution (``` in a `grep -qF` pattern, `$()`) matches with the
            # captured group empty or `None`; contribute an empty string, never `None`,
            # otherwise the final `join` raises.
            result.extend(
                match.group(1) or match.group(2) or ""
                for match in command_substitution_re.finditer(code)
            )
            continue
        result.append(code)

    return " ".join(result)


def has_opaque_shell_command_string(code):
    """
    Whether the line runs a shell command string whose payload could hide a file mutation.
    Every `sh -c` / `bash -c` / `eval` on the line counts, except a `-c` payload that just calls
    a shell function of the test itself - see `SHELL_COMMAND_STRING_PLAIN_CALL_RE`. Checking the
    occurrences one by one, rather than the line as a whole, keeps an exempt call from covering
    for a second, opaque executor on the same line.
    """
    for match in SHELL_COMMAND_STRING_RE.finditer(code):
        if match.group("eval"):
            return True
        if not SHELL_COMMAND_STRING_PLAIN_CALL_RE.match(code, match.start("executor")):
            return True
    return False


def check_no_server_data_manipulation(files):
    """
    Stateless tests must not modify the server's on-disk data: part directories, detached
    parts, table metadata, or anything else under the server path. The stateless suite runs
    against arbitrary server configurations - object storage, shared MergeTree, encrypted
    disks - where the local part layout either does not exist or does not mean what the
    test assumes, and modifying it corrupts shared state (on a remote disk, a plain `cp` of
    a part directory duplicates metadata files without incrementing blob reference counts,
    and the later removal deletes blobs still referenced by the live part - see
    https://github.com/ClickHouse/ClickHouse/pull/113978). Such scenarios belong in
    integration tests, where the environment is fully controlled.

    Heuristic: the test fetches a server-side filesystem path from a system table and also
    runs file-modifying shell commands.
    """

    errors = []
    for test_case in files:
        if "0_stateless" not in test_case or not test_case.endswith(".sh"):
            continue
        if os.path.basename(test_case) in SERVER_DATA_MANIPULATION_EXCLUSIONS:
            continue
        try:
            with open(test_case, "r", encoding="utf-8", errors="replace") as f:
                file_content = f.read()
        except Exception as e:
            errors.append(f"Error checking {test_case}: {e}")
            continue

        # Use the same comment handling as the mutation scan below. Otherwise a commented
        # query could arm the file-level check but could not itself produce a violation.
        joined_content = executable_shell_content(file_content.splitlines())
        if not FETCHES_SERVER_PATH_RE.search(
            joined_content
        ) and not FETCHES_SERVER_ROOT_RE.search(joined_content):
            continue

        for line_number, line in enumerate(file_content.splitlines(), 1):
            code = strip_shell_comment(line)
            if (
                FILE_MUTATION_CMD_RE.search(code)
                or SED_IN_PLACE_RE.search(code)
                or REDIRECT_TO_VAR_RE.search(code)
                or (
                    REDIRECT_TO_COMMAND_SUBSTITUTION_RE.search(code)
                    and not REDIRECT_TO_MKTEMP_RE.search(code)
                )
                or has_opaque_shell_command_string(code)
                or CLICKHOUSE_DISKS_WRITE_RE.search(code)
            ):
                errors.append(
                    f"{test_case}:{line_number} fetches a server-side filesystem path from a system table "
                    f"and runs file-modifying commands: `{code.strip()}`. Modifying the server's data "
                    f"on disk is not allowed in stateless tests (they run against arbitrary server "
                    f"configurations: object storage, shared MergeTree, encrypted disks). "
                    f"Write an integration test instead."
                )
                break

    return "\n".join(errors)


FAILPOINT_STATEMENT_RE = re.compile(
    r"\bSYSTEM\s+(?:(?P<disable_all>DISABLE\s+ALL\s+FAILPOINTS)"
    r"|(?P<action>ENABLE|DISABLE)\s+FAILPOINT\s+(?P<name>[^\s;'\")]+))",
    re.IGNORECASE,
)

# A fail point name spelled through a shell variable cannot be resolved here, so a disable of one
# stands for a disable of any name - see `check_failpoints_are_disabled`.
FAILPOINT_LITERAL_NAME_RE = re.compile(r"^\w+$")

# Only a test that talks to the server can leave a fail point armed for the next one. A
# `clickhouse-local` invocation keeps its fail points in its own process, which exits with the test.
SERVER_CLIENT_RE = re.compile(
    r"\$\{?CLICKHOUSE_(?:CLIENT|CURL|BENCHMARK)|\bclickhouse(?:-|\s+)(?:client|benchmark)\b"
)

# Where the statement that surrounds a `SYSTEM ... FAILPOINT` match begins. Only the text of that
# statement is inspected, so a keyword from a neighbouring one cannot leak into the decision.
FAILPOINT_STATEMENT_SEPARATORS = ";\"'`"

# `SYSTEM DISABLE ALL FAILPOINTS` is server-wide in the other direction as well: it disarms the
# fail points a concurrently running test armed, so it stands in for the per-name disables only in
# a test that runs alone. `SYSTEM DROP` carries the same requirement, in `various_checks.sh`.
# The trailing `(?!-)` matters: in Python regex `-` counts as a word boundary, so a plain
# `\bno-parallel\b` also matches `no-parallel-replicas`, but clickhouse-test still runs such tests
# in the parallel pass (only `no-parallel`/`sequential` from the parsed tag set run sequentially).
NO_PARALLEL_TAG_RE = re.compile(r"(--|#)\s*[Tt]ags:.*\bno-parallel\b(?!-)")


def failpoint_statements(text):
    """
    Yield `(action, name)` for every `SYSTEM ENABLE|DISABLE FAILPOINT` statement in `text`, and
    `("disable_all", None)` for every `SYSTEM DISABLE ALL FAILPOINTS`, which takes no name.

    `EXPLAIN SYSTEM ENABLE FAILPOINT ...` is skipped: it prints the parsed statement and arms
    nothing, so it neither needs a disable nor stands in for one.
    """
    for match in FAILPOINT_STATEMENT_RE.finditer(text):
        statement_start = max(
            text.rfind(separator, 0, match.start())
            for separator in FAILPOINT_STATEMENT_SEPARATORS
        )
        if "explain" in text[statement_start + 1 : match.start()].lower():
            continue
        if match.group("disable_all"):
            yield "disable_all", None
        else:
            yield match.group("action").lower(), match.group("name")


def server_statements_content(test_case, file_content):
    """
    The text of a test with comments stripped, or `None` for a `.sh` test that never talks to the
    server.
    """
    if test_case.endswith(".sh"):
        # Drop comments, `echo` payloads and `clickhouse-local` invocations, so only the
        # statements that reach the server are left.
        content = executable_shell_content(file_content.splitlines())
        if not SERVER_CLIENT_RE.search(content):
            return None
        return content
    if test_case.endswith(".py"):
        return "\n".join(strip_shell_comment(line) for line in file_content.splitlines())
    return strip_sql_comments(file_content)


# The first `Tags:` comment line, parsed the same way as in `tests/clickhouse-test`.
TEST_TAGS_LINE_RE = re.compile(r"^(?:--|#)\s*Tags:(.*)$", re.MULTILINE)

# Tags every test that arms a fail point on the server must have.
FAILPOINT_TEST_REQUIRED_TAGS = ("no-parallel", "no-fasttest")


def check_failpoint_tests_are_isolated(files):
    """
    A test that arms a fail point on the server must be tagged `no-parallel` and `no-fasttest`.

    A fail point fires for every query on the server, not only for the test that armed it, so it
    must not run alongside other tests. Tests that run alone are expensive in the fast test, where
    they run one by one after the parallel ones, so they are left to the full stateless jobs.
    """

    errors = []
    for test_case in files:
        if "0_stateless" not in test_case:
            continue
        try:
            with open(test_case, "r", encoding="utf-8", errors="replace") as f:
                file_content = f.read()
        except Exception as e:
            errors.append(f"Error checking {test_case}: {e}")
            continue

        if "FAILPOINT" not in file_content.upper():
            continue

        content = server_statements_content(test_case, file_content)
        if content is None:
            continue

        enabled = [name for action, name in failpoint_statements(content) if action == "enable"]
        if not enabled:
            continue

        tags_line = TEST_TAGS_LINE_RE.search(file_content)
        tags = {tag.strip() for tag in tags_line.group(1).split(",")} if tags_line else set()
        missing = [tag for tag in FAILPOINT_TEST_REQUIRED_TAGS if tag not in tags]
        if not missing:
            continue

        line_number = next(
            (
                number
                for number, line in enumerate(file_content.splitlines(), 1)
                if re.search(r"ENABLE\s+FAILPOINT", line, re.IGNORECASE)
            ),
            1,
        )
        missing_str = ", ".join(f"`{tag}`" for tag in missing)
        errors.append(
            f"{test_case}:{line_number} enables the fail point `{enabled[0]}` but is not tagged "
            f"{missing_str}. A fail point is server-global state and fires in every concurrently "
            f"running query, so the test must run alone, and tests that run alone are kept out "
            f"of the fast test."
        )

    return "\n".join(errors)


def check_failpoints_are_disabled(files):
    """
    A test that arms a fail point must disarm it: every `SYSTEM ENABLE FAILPOINT <name>` needs a
    `SYSTEM DISABLE FAILPOINT <name>` in the same test.

    Fail point state lives in the server process, not in the connection or the session, so one that
    a test leaves armed goes on firing in whatever runs next. The stateless suite runs tests in
    parallel, so that is another test's query: it fails, or hangs on a pauseable fail point, for a
    reason that is nowhere in its own source, and the report blames the wrong change. Disarming on
    the way out keeps the damage inside the test that asked for it.

    The disable belongs on every path out of the test, not only the successful one - in a `.sh` test
    that means a `trap ... EXIT`, since an early `exit` or a failing command under `set -e` skips
    the rest of the file.

    `SYSTEM DISABLE ALL FAILPOINTS` disarms everything the test armed, so it stands in for the
    per-name disables - but only in a `no-parallel` test, because it disarms what the tests running
    alongside armed as well.
    """

    errors = []
    for test_case in files:
        if "0_stateless" not in test_case:
            continue
        try:
            with open(test_case, "r", encoding="utf-8", errors="replace") as f:
                file_content = f.read()
        except Exception as e:
            errors.append(f"Error checking {test_case}: {e}")
            continue

        if "FAILPOINT" not in file_content.upper():
            continue

        content = server_statements_content(test_case, file_content)
        if content is None:
            continue

        enabled = []
        disabled = set()
        disables_all = False
        for action, name in failpoint_statements(content):
            if action == "enable":
                enabled.append(name)
            elif action == "disable_all":
                disables_all = True
            else:
                disabled.add(name)

        if not enabled:
            continue

        if disables_all and NO_PARALLEL_TAG_RE.search(file_content):
            continue

        # A name that comes from a shell variable cannot be resolved by a text check, on either
        # side: a disable of an unresolvable name therefore stands for a disable of any name, and
        # an unresolvable enable is satisfied by any disable in the file. The test that needs this
        # - a helper function disabling the fail point its caller armed - is already correct.
        disables_unresolvable_name = any(
            not FAILPOINT_LITERAL_NAME_RE.match(name) for name in disabled
        )

        for name in dict.fromkeys(enabled):
            if name in disabled or disables_unresolvable_name:
                continue
            if disabled and not FAILPOINT_LITERAL_NAME_RE.match(name):
                continue
            line_number = next(
                (
                    number
                    for number, line in enumerate(file_content.splitlines(), 1)
                    if re.search(
                        r"ENABLE\s+FAILPOINT\s+" + re.escape(name), line, re.IGNORECASE
                    )
                ),
                1,
            )
            if disables_all:
                errors.append(
                    f"{test_case}:{line_number} enables the fail point `{name}` and clears it only "
                    f"with `SYSTEM DISABLE ALL FAILPOINTS`, in a test that has no `no-parallel` "
                    f"tag. That statement also disarms the fail points the tests running alongside "
                    f"armed. Either disable `{name}` by name, or tag the test `no-parallel`."
                )
                continue
            errors.append(
                f"{test_case}:{line_number} enables the fail point `{name}` and never disables it. "
                f"Add `SYSTEM DISABLE FAILPOINT {name}` on every path out of the test (in a `.sh` "
                f"test, from a `trap ... EXIT`). A fail point is server-global state: one left "
                f"armed fires in a concurrently running test and fails it for a reason that is not "
                f"in its own source."
            )

    return "\n".join(errors)


def check_gaps_in_tests_numbers(file_paths, gap_threshold=100):
    test_numbers = set()

    pattern = re.compile(r"(\d+)")

    for file in file_paths:
        file_name = os.path.basename(file)
        match = pattern.search(file_name)
        if match:
            test_numbers.add(int(match.group(1)))

    sorted_numbers = sorted(test_numbers)
    large_gaps = []
    for i in range(1, len(sorted_numbers)):
        prev_num = sorted_numbers[i - 1]
        next_num = sorted_numbers[i]
        diff = next_num - prev_num
        if diff >= gap_threshold:
            large_gaps.append(f"Gap ({prev_num}, {next_num}) > {gap_threshold}")

    return large_gaps


def check_broken_links(path, exclude_paths):
    broken_symlinks = []

    for path in Path(path).rglob("*"):
        if any(exclude_path in str(path) for exclude_path in exclude_paths):
            continue
        if path.is_symlink():
            if not path.exists():
                broken_symlinks.append(str(path))

    if broken_symlinks:
        for symlink in broken_symlinks:
            print(symlink)
        return f"Broken symlinks found: {broken_symlinks}"
    else:
        return ""


def check_cpp_code():
    res, out, err = Shell.get_res_stdout_stderr(
        "./ci/jobs/scripts/check_style/check_cpp.sh"
    )
    if err:
        out += err
    return out


def check_other():
    res, out, err = Shell.get_res_stdout_stderr(
        "./ci/jobs/scripts/check_style/various_checks.sh"
    )
    if err:
        out += err
    return out


def check_embedded_doc_snippets():
    # A shared `docs/snippets/*.mdx` is hand-embedded into the built-in help surfaces
    # (TerminalMarkdownRenderer.cpp and docs.html); fail if those copies drift from the source.
    res, out, err = Shell.get_res_stdout_stderr(
        "python3 ./ci/jobs/scripts/check_style/check_embedded_doc_snippets.py"
    )
    if err:
        out += err
    return out


def check_pylint():
    res, out, err = Shell.get_res_stdout_stderr(
        "./ci/jobs/scripts/check_style/check-pylint"
    )
    if err:
        out += err
    return out


def check_ruff():
    # Configuration lives under [tool.ruff] in pyproject.toml.
    # --quiet suppresses the "All checks passed!" success message so the result
    # framework (which treats a truthy return value as failure) sees an empty
    # string on success.
    res, out, err = Shell.get_res_stdout_stderr(
        "ruff check --output-format=concise --quiet"
    )
    if err:
        out += err
    return out


def _find_enclosing_function_lines(lines, catch_line_idx):
    """Return signature lines of the function enclosing the catch at *catch_line_idx*.

    Walks backwards from the catch, tracking brace depth.  When depth goes
    negative we have reached an enclosing scope's opening brace.  If that
    scope is a control-flow block (``if``/``else``/``for``/``while``/``try``
    /``switch``/``do``/``catch``) we reset and keep looking for the actual
    function scope.  Returns a list of up to 6 source lines around the
    opening brace (the signature area), or an empty list if nothing is found.
    """
    control_flow_re = re.compile(
        r"^\s*(if\b|else\b|for\b|while\b|try\b|switch\b|do\b|catch\b)"
    )
    depth = 0
    for i in range(catch_line_idx - 1, -1, -1):
        line = lines[i]
        stripped = line.strip()
        if stripped.startswith("//"):
            continue
        depth += line.count("}") - line.count("{")
        if depth < 0:
            # Crossed into an enclosing scope.  Determine its kind.
            is_control_flow = control_flow_re.match(stripped) is not None
            if not is_control_flow:
                for j in range(i - 1, max(i - 3, -1), -1):
                    prev = lines[j].strip()
                    if not prev or prev.startswith("//"):
                        continue
                    if control_flow_re.match(prev):
                        is_control_flow = True
                    break

            if is_control_flow:
                # Skip this control-flow scope and keep looking outward.
                depth = 0
                continue

            # Looks like a function (or class/namespace) scope.
            sig = []
            for j in range(i, max(i - 6, -1), -1):
                if j < i and (lines[j].strip() == "" or "}" in lines[j]):
                    break
                sig.append(lines[j])

            # If the signature has no parentheses, it is likely a
            # namespace/class scope rather than a function.  In that case
            # fall through to the function-try-block scan below.
            if any("(" in l for l in sig):
                return sig
            break

    # Handle function-try blocks: "Type func(...) try { ... } catch (...) { ... }"
    # In this pattern there is no separate function opening brace, so the loop
    # above never reaches depth < 0 within the function, or it reaches
    # a namespace/class scope.  Re-scan for a bare ``try`` at depth 0.
    depth = 0
    for i in range(catch_line_idx - 1, -1, -1):
        line = lines[i]
        stripped = line.strip()
        if stripped.startswith("//"):
            continue
        depth += line.count("}") - line.count("{")
        if depth < 0:
            break
        if depth == 0 and re.match(r"^\s*try\b", stripped):
            sig = []
            for j in range(i - 1, max(i - 7, -1), -1):
                s = lines[j].strip()
                if not s or s.startswith("//"):
                    continue
                if "}" in lines[j]:
                    break
                sig.append(lines[j])
            return sig
    return []


def _is_in_destructor(lines, catch_line_idx):
    """Check if the catch at the given line index is inside a destructor."""
    sig = _find_enclosing_function_lines(lines, catch_line_idx)
    return any(re.search(r"~\w+", l) for l in sig)


def _is_in_main_or_fuzzer(lines, catch_line_idx):
    """Check if the catch is inside ``main`` or ``LLVMFuzzerTestOneInput``."""
    sig = _find_enclosing_function_lines(lines, catch_line_idx)
    return any(re.search(r"\b(main|LLVMFuzzerTestOneInput)\b", l) for l in sig)


def _get_catch_block_lines(lines, catch_line_idx):
    """Return lines from the catch statement through the closing brace."""
    result = []
    depth = 0
    started = False
    for i in range(catch_line_idx, len(lines)):
        line = lines[i]
        result.append(line)
        for ch in line:
            if ch == "{":
                started = True
                depth += 1
            elif ch == "}":
                depth -= 1
                if started and depth == 0:
                    return result
    return result


def check_catch_all(files) -> str:
    """Find ``catch (...)`` blocks that silently swallow exceptions.

    Flags catch-all blocks that do none of the following:
    * rethrow (``throw;``),
    * throw a different exception (``throw ...``),
    * log the error (``tryLogCurrentException``, ``LOG_*``, ``std::cerr``),
    * terminate (``std::terminate``, ``abort``, ``exit``),
    * save the exception (``current_exception``),
    * have a comment containing the word 'Ok'.

    Also skips blocks inside destructors, ``main``/``LLVMFuzzerTestOneInput``,
    and poco.
    """
    violations = []
    catch_pattern = re.compile(r"\bcatch\s*\(\s*\.\.\.\s*\)")
    ok_pattern = re.compile(r"(//|/\*).*\bok\b", re.IGNORECASE)

    # Patterns that indicate the exception is handled somehow
    handled_patterns = [
        re.compile(r"\bthrow\b"),
        re.compile(r"\btryLogCurrentException\b"),
        re.compile(r"\bLOG_(ERROR|WARNING|FATAL)\b"),
        re.compile(r"\bgetLogger\b"),
        re.compile(r"\bstd::cerr\b"),
        re.compile(r"\bstd::terminate\b"),
        re.compile(r"\babort\s*\("),
        re.compile(r"\bexit\s*\("),
        re.compile(r"\bcurrent_exception\b"),
        re.compile(r"\bgetCurrentExceptionMessage\b"),
        re.compile(r"\bgetCurrentExceptionCode\b"),
        re.compile(r"\bgetCurrentExceptionMessageAndPattern\b"),
        re.compile(r"\bExecutionStatus::fromCurrentException\b"),
        re.compile(r"\bonBackgroundException\b"),
        re.compile(r"\bstoreException\b"),
        re.compile(r"\bSTDERR_FILENO\b"),
        re.compile(r"\bwriteRetry\b"),
        re.compile(r"\bhandle_exception\b"),
        re.compile(r"\bhandleException\b"),
        re.compile(r"\bfinishWithException\b"),
    ]

    for file_path in files:
        if "/poco/" in file_path:
            continue

        try:
            with open(file_path, "r", encoding="utf-8", errors="replace") as fh:
                lines = fh.readlines()
        except OSError:
            continue

        for i, line in enumerate(lines):
            catch_match = catch_pattern.search(line)
            if not catch_match:
                continue

            # Skip if the catch is inside a single-line comment
            comment_pos = line.find("//")
            if comment_pos >= 0 and comment_pos < catch_match.start():
                continue

            block_lines = _get_catch_block_lines(lines, i)
            body = "".join(block_lines)

            if any(p.search(body) for p in handled_patterns):
                continue

            if _is_in_destructor(lines, i):
                continue

            if _is_in_main_or_fuzzer(lines, i):
                continue

            # Check for an 'Ok' comment in the block and a few lines before
            context_start = max(0, i - 2)
            all_lines = lines[context_start:i] + block_lines
            if any(ok_pattern.search(cl) for cl in all_lines):
                continue

            violations.append(
                f"{file_path}:{i + 1}: "
                "catch (...) that silently swallows exceptions. "
                "Either handle the exception (log, rethrow, save) or add a comment containing 'Ok' to suppress this warning."
            )

    return "\n".join(violations)


# Third-party JavaScript and CSS loaded from other hosts. A compromised or hijacked host runs its code in
# the origin of the page - for the Web UI pages of the server that is the ClickHouse HTTP origin, which
# handles the credentials of the user.
#
# Three kinds of references are checked, on any host:
# - `<script src=...>` and `<link rel="stylesheet|preload|modulepreload" href=...>` tags;
# - ES modules imported by URL;
# - in code (not in Markdown), any other URL of a `.js`, `.mjs` or `.css` file, e.g. for a dynamically
#   created `<script>`, and any URL on a known CDN, which also serves files without an extension
#   (e.g. `https://unpkg.com/tippy.js@6`).
_CDN_HOSTS = (
    "jsdelivr.net",
    "unpkg.com",
    "cdnjs.cloudflare.com",
    "cdn.skypack.dev",
    "esm.sh",
    "jspm.io",
    "esm.run",
    "d3js.org",
    "bootstrapcdn.com",
    "code.jquery.com",
    "ajax.googleapis.com",
    "cdn.plot.ly",
    "cdn.tailwindcss.com",
    "rawgit.com",
    "githack.com",
    "statically.io",
)
_HOST = r"(?:[\w-]+\.)+[a-z]{2,}(?::\d+)?"
_URL_TAIL = r"""[^\s"'`)<>\]]*"""
_CDN_URL = re.compile(
    r"(?:https?:)?//(?:[\w-]+\.)*(?:" + "|".join(re.escape(h) for h in _CDN_HOSTS) + r")\b" + _URL_TAIL,
    re.IGNORECASE,
)
_ASSET_URL = re.compile(
    r"(?:https?:)?//" + _HOST + r"/" + r"""[^\s"'`)<>\]?#]*\.(?:m?js|css)(?=[?#\s"'`)<>\]]|$)""" + _URL_TAIL,
    re.IGNORECASE,
)
_EXTERNAL_URL = r"""["']?(?:https?:)?//[^\s"'>]+"""
_EXTERNAL_TAG = re.compile(
    r"<script\b[^>]*\bsrc\s*=\s*" + _EXTERNAL_URL + r"[^>]*>"
    r"|<link\b(?=[^>]*\brel\s*=\s*[\"']?[^\"'>]*\b(?:stylesheet|preload|modulepreload)\b)[^>]*\bhref\s*=\s*" + _EXTERNAL_URL + r"[^>]*>",
    re.IGNORECASE,
)
_SRI_HASH = re.compile(r"\bsha(?:256|384|512)-[A-Za-z0-9+/]{43,}={0,2}")
_INTEGRITY_ATTRIBUTE = re.compile(r"\bintegrity\s*=\s*[\"']sha(?:256|384|512)-", re.IGNORECASE)
# ES modules imported by URL: browsers cannot check their integrity, so they must be vendored.
_URL_IMPORT = re.compile(
    r"""\bimport\b(?:[^;'"`]*?\bfrom)?\s*\(?\s*["'`](?:https?:)?//[^"'`]+""", re.MULTILINE
)
# Hosts that may be referenced without an integrity hash, with the reasons.
_ALLOWED_WITHOUT_INTEGRITY = (
    # Google Fonts generates the CSS depending on the browser, so it cannot have an integrity hash.
    # The CSS only references font files.
    "fonts.googleapis.com",
    # Pages for humans, and raw files served as `text/plain` with `X-Content-Type-Options: nosniff`,
    # which browsers refuse to run as scripts or apply as stylesheets.
    "github.com",
    "raw.githubusercontent.com",
    # The Kapa AI assistant widget of the documentation website (`docs/_site/customizations/kapa-init.js`).
    # It cannot have an integrity hash: the host sends no CORS headers, the bundle is unversioned and
    # redeployed by Kapa, and it loads captcha scripts from other hosts by itself.
    "widget.kapa.ai",
)
# Copies of third-party libraries; they mention CDN URLs in their banners.
_VENDORED_PATHS = ("/vendor/", "./programs/server/js/", "./utils/trace-visualizer/js/", "./utils/trace-visualizer/css/")
_MARKDOWN_SUFFIXES = (".md", ".mdx")
# Generated regions of the documentation are checked at their source of truth.
_AUTOGENERATED_REGION = re.compile(r"AUTOGENERATED_START.*?AUTOGENERATED_END", re.DOTALL)


def _url_host(url):
    return url.split("//", 1)[1].split("/", 1)[0].split(":", 1)[0].lower()


def _is_allowed_without_integrity(url):
    host = _url_host(url)
    return any(host == h or host.endswith("." + h) for h in _ALLOWED_WITHOUT_INTEGRITY)


def check_external_web_assets(files) -> str:
    """JavaScript and CSS from third-party hosts must be vendored into the repository.

    Vendoring is preferred: copy the file next to the page (e.g. to a `vendor` directory) and load it by
    a relative URL. An external `<script>` or stylesheet that remains must have subresource integrity
    (an `integrity` attribute), and so must any other reference to an external JavaScript or CSS file
    (e.g. a dynamically created `<script>`, with the hash following the URL). ES modules imported by URL
    cannot be checked by the browser, so they are not allowed at all.
    """
    violations = []
    for file_path in files:
        if any(v in file_path for v in _VENDORED_PATHS):
            continue
        try:
            with open(file_path, "r", encoding="utf-8", errors="replace") as fh:
                text = fh.read()
        except OSError:
            continue
        if file_path.startswith("./docs/"):
            text = _AUTOGENERATED_REGION.sub(lambda m: re.sub(r"[^\n]", " ", m.group(0)), text)

        def line_of(pos):
            return text.count("\n", 0, pos) + 1

        allowed_spans = []
        for m in _EXTERNAL_TAG.finditer(text):
            tag = m.group(0)
            if _INTEGRITY_ATTRIBUTE.search(tag):
                allowed_spans.append((m.start(), m.end()))
            elif not _is_allowed_without_integrity(re.search(r"//[^\s\"'>]+", tag).group(0)):
                violations.append(
                    f"{file_path}:{line_of(m.start())}: external resource without subresource integrity: "
                    f"{' '.join(tag.split())[:200]}. Vendor the file into the repository "
                    "(preferred), or at least add an `integrity` attribute with its hash."
                )
                allowed_spans.append((m.start(), m.end()))  # Reported already.

        for m in _URL_IMPORT.finditer(text):
            violations.append(
                f"{file_path}:{line_of(m.start())}: ES module imported by URL: {m.group(0)[:200]}. "
                "Its integrity cannot be checked; vendor the module into the repository."
            )
            allowed_spans.append((m.start(), m.end()))

        # In Markdown, URLs of files are mostly links and command examples; only the tags and imports above load code.
        if file_path.endswith(_MARKDOWN_SUFFIXES):
            continue

        reported = set()
        for pattern in (_CDN_URL, _ASSET_URL):
            for m in pattern.finditer(text):
                if m.start() in reported or any(begin <= m.start() < end for begin, end in allowed_spans):
                    continue
                if _is_allowed_without_integrity(m.group(0)) or _SRI_HASH.search(text, m.end(), m.end() + 300):
                    continue
                reported.add(m.start())
                violations.append(
                    f"{file_path}:{line_of(m.start())}: external JavaScript or CSS without subresource integrity: "
                    f"{m.group(0)[:200]}. Vendor the file into the repository (preferred), "
                    "or at least check its integrity hash."
                )
    return "\n".join(violations)


# Storage classes whose tables can be deferred behind `StorageTableProxy`, which means a pointer
# taken from `DatabaseCatalog` may be the proxy rather than the engine. Keep in sync with the
# engines registered with `supports_deferred_load`.
DEFERRABLE_STORAGE_CLASSES = (
    "MergeTreeData",
    "StorageMergeTree",
    "StorageReplicatedMergeTree",
    "StorageSharedMergeTree",
    "StorageSetOrJoinBase",
    "StorageSet",
    "StorageJoin",
    "StorageSharedSet",
    "StorageSharedJoin",
    "StorageEmbeddedRocksDB",
    "IKeyValueEntity",
    "IStorageURLBase",
    "IBackgroundOperation",
    "StorageWithCommonVirtualColumns",
    "StorageLog",
    "StorageStripeLog",
    "StorageURL",
    "StorageObjectStorage",
    "StorageKeeperMap",
    "StorageMySQL",
    "StoragePostgreSQL",
    "StorageMongoDB",
    "StorageRedis",
    "StorageSQLite",
    "StorageXDBC",
    "StorageHive",
    "StorageArrowFlight",
    "StorageYTsaurus",
    "StorageBigQuery",
    "StorageKafka",
    "StorageKafka2",
    "StorageFileLog",
    "StorageRabbitMQ",
    "StorageNATS",
    "StorageObjectStorageQueue",
    "IStreamingStorage",
)

# Casts on an operand that cannot be a catalog pointer, so no proxy can be in the way.
_NOT_A_CATALOG_POINTER = re.compile(
    r"^(?:\*?this\b"
    r"|shared_from_this\(\)"
    r"|&?\w*(?:snapshot|storage_snapshot)->storage\b"
    r"|&?\w*reading->getMergeTreeData\(\)"
    r")"
)


def _without_comments(text):
    """Blanks out comments, keeping the line layout so offsets and line numbers still match."""
    return re.sub(
        r"//[^\n]*|/\*.*?\*/", lambda m: re.sub(r"[^\n]", " ", m.group(0)), text, flags=re.S
    )


def _cast_operand(text, open_paren):
    """The argument of a cast whose '(' is at `open_paren`, or None when unbalanced."""
    depth = 0
    for i in range(open_paren, min(open_paren + 2000, len(text))):
        depth += (text[i] == "(") - (text[i] == ")")
        if not depth:
            return " ".join(text[open_paren + 1 : i].split())
    return None


def check_storage_casts(files) -> str:
    """Require `castStorage` for casts to an engine that supports deferred loading.

    Such a table lives behind `StorageTableProxy` until its first access and the catalog keeps
    handing out that proxy afterwards, so a direct cast fails for the whole life of the table.
    """
    types = "|".join(DEFERRABLE_STORAGE_CLASSES)
    cast_head = re.compile(
        r"\b(?P<cast>dynamic_cast|typeid_cast|dynamic_pointer_cast|static_pointer_cast)\s*<\s*"
        r"(?:const\s+)?(?:" + types + r")\s*[*&]?\s*>\s*\("
    )
    # `IStorage::as<T>()` is a `typeid_cast` on the receiver, so the operand is what precedes it.
    as_cast = re.compile(
        r"(?P<operand>[\w.\[\]()]+)(?:->|\.)as\s*<\s*(?:const\s+)?(?:" + types + r")\s*>\s*\(\s*\)"
    )
    resolvers = ("castStorage", "resolveStorageProxy", "resolveStorageProxyLoading")

    violations = []
    for path in files:
        # The helpers and the proxy itself have to reach the nested storage directly.
        if not path.endswith((".cpp", ".h")) or path.endswith(
            ("StorageProxy.h", "StorageTableProxy.h", "StorageTableFunction.h")
        ):
            continue
        try:
            lines = pathlib.Path(path).read_text(errors="replace").splitlines()
        except OSError:
            continue

        text = _without_comments("\n".join(lines))
        casts = [(m, m.group("cast"), _cast_operand(text, m.end() - 1)) for m in cast_head.finditer(text)]
        casts += [(m, "as", m.group("operand")) for m in as_cast.finditer(text)]

        for match, cast, operand in casts:
            if not operand or _NOT_A_CATALOG_POINTER.match(operand) or any(r in operand for r in resolvers):
                continue
            line = text.count("\n", 0, match.start()) + 1
            # The marker goes on the cast or, when the line is long, the one above it.
            if any("NOLINT(storage-cast)" in lines[i] for i in (line - 1, line - 2) if i >= 0):
                continue
            violations.append(
                f"{path}:{line}: {cast} to a deferrable storage engine on `{operand[:60]}`. Such a table "
                "is reached through StorageTableProxy, so this cast fails for the whole life of the table "
                "and whatever it guards is silently skipped. Use castStorage<T>(ptr, "
                "DeferredTable::Load) when the query names this table, or DeferredTable::Skip "
                "when this walks every table and must not load one. If the pointer cannot come from "
                "DatabaseCatalog, say why in a `/// NOLINT(storage-cast)` comment."
            )
    return "\n".join(violations)


def _without_string_literals(text):
    """Blanks out string and character literals, keeping offsets, so that braces inside them do not count."""
    return re.sub(
        r'R"(?P<delim>[^(\s"]*)\(.*?\)(?P=delim)"|"(?:\\.|[^"\\\n])*"|\'(?:\\.|[^\'\\\n])+\'',
        lambda m: m.group(0)[0] + re.sub(r"[^\n]", " ", m.group(0)[1:-1]) + m.group(0)[-1],
        text,
        flags=re.S,
    )


def _matching_brace(text, open_brace):
    """The offset of the '}' closing the '{' at `open_brace`, or None when unbalanced."""
    depth = 0
    for i in range(open_brace, len(text)):
        depth += (text[i] == "{") - (text[i] == "}")
        if not depth:
            return i
    return None


def _function_bodies(text, name):
    """The bodies of the free functions or lambdas named `name` that are defined in `text`."""
    bodies = []
    # `StoragePtr name(args) {`, or `auto name = [](args) -> StoragePtr {`.
    definition = re.compile(
        r"(?:\b" + name + r"\s*\([^;{}]*\)(?:\s*->\s*[\w:<>]+)?|\b" + name
        + r"\s*=\s*\[[^\]]*\]\s*\([^;{}]*\)(?:\s*->\s*[\w:<>]+)?)\s*\{"
    )
    for match in definition.finditer(text):
        end = _matching_brace(text, match.end() - 1)
        if end is not None:
            bodies.append(text[match.end() : end])
    return bodies


def _created_storage_classes(text, body, depth=0):
    """The storage classes a creator body returns, following the helpers it returns through.

    Only what is returned counts, since the sinks, sources and configurations created along the
    way are not what the catalog hands out. None means the creator returns something else.
    """
    classes = set(re.findall(r"\breturn\s+std::make_shared<\s*(Storage\w+)\s*>", body))
    # `auto storage = std::make_shared<StorageX>(...); ...; return storage;`
    for var, cls in re.findall(r"\b(\w+)\s*=\s*std::make_shared<\s*(Storage\w+)\s*>", body):
        if re.search(r"\breturn\s+" + var + r"\s*;", body):
            classes.add(cls)
    helpers = set(re.findall(r"\breturn\s+(\w+)\s*(?:<[^<>;()]*>)?\s*\(", body)) - {"std", "make_shared"}
    for helper in helpers:
        if depth >= 3:
            break
        for helper_body in _function_bodies(text, helper):
            classes |= _created_storage_classes(text, helper_body, depth + 1) or set()
    return classes or None


def _storage_creators(text):
    """The bodies of the creators passed to `registerStorage` in `text`, with their line numbers."""
    creators = []
    for match in re.finditer(r"\bregisterStorage\s*\(", text):
        # The creator is the second argument.
        comma = re.compile(r"\s*(?:\"[^\"]*\"|[\w:.]+)\s*,\s*").match(text, match.end())
        if not comma:
            continue
        line = text.count("\n", 0, match.start()) + 1
        start = comma.end()
        lambda_head = re.compile(r"\[[^\]]*\]\s*\([^{}]*?\)[^{};]*\{", re.S).match(text, start)
        if lambda_head:
            end = _matching_brace(text, lambda_head.end() - 1)
            creators.append((line, text[lambda_head.end() : end] if end is not None else ""))
            continue
        name = re.compile(r"(\w+)\s*[,)]").match(text, start)
        if name:
            bodies = _function_bodies(text, name.group(1))
            creators.append((line, " ".join(bodies)))
    return creators


def check_deferrable_engines_are_audited(files) -> str:
    """An engine that sets `supports_deferred_load = true` must have the class it creates in
    `DEFERRABLE_STORAGE_CLASSES`, otherwise the casts to that class are never checked."""
    violations = []
    for path in files:
        if not path.endswith(".cpp"):
            continue
        try:
            text = _without_comments(pathlib.Path(path).read_text(errors="replace"))
        except OSError:
            continue
        if "supports_deferred_load = true" not in text:
            continue
        text = _without_string_literals(text)
        created = set()
        for line, body in _storage_creators(text):
            classes = _created_storage_classes(text, body)
            if classes is None:
                violations.append(
                    f"{path}:{line}: cannot tell which storage class this registration creates, so the engine that "
                    f"opts into deferred loading cannot be checked against DEFERRABLE_STORAGE_CLASSES in "
                    f"ci/jobs/check_style.py. Return `std::make_shared<StorageX>` from the creator or from a "
                    f"helper defined in the same file."
                )
                continue
            created |= classes
        for cls in sorted(created - set(DEFERRABLE_STORAGE_CLASSES)):
            violations.append(
                f"{path}: `{cls}` is created by an engine that opts into deferred loading, but it is not in "
                f"DEFERRABLE_STORAGE_CLASSES in ci/jobs/check_style.py, so casts to it are not checked. Add it "
                f"there, then run the storage_casts and storage_proxy_forwards checks."
            )
    return "\n".join(violations)


def check_storage_proxy_forwards(files) -> str:
    """`StorageProxy` must forward every virtual that a deferrable engine overrides.

    A virtual that the proxy does not forward answers for the proxy rather than for the table it
    wraps. That only matters where the engine overrides it, since otherwise both fall back to the
    same `IStorage` default. The exemptions are explicit so that overriding a new virtual in the
    MergeTree family forces a decision about the proxy.
    """
    proxy_path = "src/Storages/StorageProxy.h"
    if not pathlib.Path(proxy_path).exists():
        return ""

    # Not forwarded on purpose, with the reason.
    exempt = {
        # The proxy answers from the CREATE query while the table is not loaded.
        "getName",
        # Loading is the proxy's own job, or the call is about the proxy itself.
        "getNested", "tryGetNested", "isNestedInUse", "startup", "shutdown",
        "flushAndPrepareForShutdown", "drop", "read", "write", "renameInMemory",
        "getInMemoryMetadataPtr", "getStorageSnapshot", "getStorageSnapshotWithoutData",
        "getStoragePolicy", "storesDataOnDisk", "isView",
        # Answering must not turn an observer's listing into a load, so these report "unknown".
        "getColumnSizes", "getSecondaryIndexSizes", "totalRows", "totalBytes",
        "totalRowsByPartitionPredicate", "totalBytesUncompressed", "lifetimeRows", "lifetimeBytes",
        # A config reload sweeps every table, and an unloaded one picks up new disks when it loads.
        "initializeDiskOnConfigChange",
        # Nothing is locked in a table that was never started, so `StorageTableProxy` forwards it only once loaded.
        "onActionLockRemove",
        # Declared on the nested DataValidationTasksBase, not on IStorage itself.
        "size",
        # Called on the storage the factory just built, never on one from the catalog.
        "addInferredEngineArgsToCreateQuery",
        # A storage calls this on itself while reading, so it is already the nested one.
        "parallelizeOutputAfterReading",
        # `StorageTableProxy` answers it without loading a table that nothing has touched.
        "checkTableCanBeRenamedByDatabaseRename",
        # `QueryAnalyzer` resolves the proxy before asking, and skips a table that is not loaded.
        "getStorageForParallelReplicasRead",
    }

    # The header of every deferrable engine, found by its declaration, so a class added to the cast
    # check above joins this sweep as well.
    declaration = re.compile(r"^\s*class\s+(" + "|".join(DEFERRABLE_STORAGE_CLASSES) + r")\b[^;]*$", re.M)
    overrides = re.compile(r"\b(\w+)\s*\([^;{]*\)[^;{]*\boverride\b")
    overridden_by_engine = set()
    for path in pathlib.Path("src").rglob("*.h"):
        text = _without_comments(path.read_text(errors="replace"))
        if declaration.search(text):
            overridden_by_engine |= set(overrides.findall(text))

    istorage = _without_comments(pathlib.Path("src/Storages/IStorage.h").read_text(errors="replace"))
    istorage_virtuals = set(re.findall(r"\bvirtual\b[^;{]*?\b(\w+)\s*\(", istorage))

    forwarded = set(overrides.findall(_without_comments(pathlib.Path(proxy_path).read_text(errors="replace"))))

    missing = sorted((overridden_by_engine & istorage_virtuals) - forwarded - exempt)
    if not missing:
        return ""
    return (
        f"{proxy_path}: a deferrable engine overrides these, but StorageProxy does not forward them, "
        f"so a table in a database with `lazy_load_tables` answers them from the proxy instead of "
        f"from itself: {', '.join(missing)}. Forward each one to getNested(), or add it to `exempt` "
        "above with a comment saying why the proxy's own answer is the right one."
    )


def check_file_names(files):
    files_set = set()
    for file in files:
        file_ = file.lower()
        if file_ in files_set:
            return f"Non-uniq file name in lower case: {file}"
        files_set.add(file_)
    return ""


def check_compose_images(files) -> str:
    """Ensure every image referenced in docker compose files is served from Docker Hub.

    CI runners pull Docker Hub images through the dockerhub-proxy cache (see
    tests/ci/terraform/dockerhub-proxy.md). Images hosted on other registries
    (ghcr.io, mcr.microsoft.com, quay.io, ...) bypass that proxy and are pulled
    directly, exposing CI to those registries' anonymous rate limits. Mirror such
    images into the clickhouse/ Docker Hub namespace (see
    tests/integration/compose/mirror-images.sh) and reference the mirror instead.
    """
    image_re = re.compile(r"^\s*image:\s*(.+?)\s*$")
    # ${VAR:-default} -> default; used to resolve compose variable interpolation.
    var_default_re = re.compile(r"\$\{[^}:]+:-([^}]*)\}")
    hub_aliases = {"docker.io", "registry-1.docker.io", "index.docker.io"}

    violations = []
    for file in files:
        try:
            with open(file, "r", encoding="utf-8", errors="replace") as fh:
                lines = fh.readlines()
        except OSError as e:
            violations.append(f"{file}: could not read file: {e}")
            continue

        for i, line in enumerate(lines):
            m = image_re.match(line)
            if not m:
                continue

            # Strip trailing inline comment and surrounding quotes.
            value = re.sub(r"\s+#.*$", "", m.group(1)).strip().strip("'\"")
            # Resolve ${VAR:-default} interpolations to their default value.
            ref = var_default_re.sub(r"\1", value)
            # A bare ${VAR} without default leaves the registry undeterminable; skip.
            if "${" in ref:
                continue

            # Docker's rule: the first path component is a registry host only when
            # it contains a '.' or ':' or equals 'localhost'. Otherwise it is a
            # Docker Hub namespace/official image.
            first = ref.split("/", 1)[0] if "/" in ref else ""
            is_registry_host = first and (
                "." in first or ":" in first or first == "localhost"
            )
            if is_registry_host and first not in hub_aliases:
                violations.append(
                    f"{file}:{i + 1}: image '{ref}' is not from Docker Hub "
                    f"(registry '{first}'). Mirror it into the clickhouse/ namespace "
                    f"via tests/integration/compose/mirror-images.sh and reference the mirror."
                )

    return "\n".join(violations)


# Release notes are a record of what was published and are not edited afterwards. Matches the
# versioned files inside any `changelogs/` or `private-changelogs/` directory
# (`docs/changelogs/v25.9.2.1-stable.md`, `docs/resources/changelogs/cloud/release-notes/25_10.mdx`)
# and leaves the landing and status pages that live next to them enforced.
CHANGELOG_RECORD_RE = re.compile(r"(^|/)(?:private-)?changelogs/(.+/)?v?[0-9][^/]*$")

CLICKHOUSE_SPELLING_IGNORE_FILE = (
    "ci/jobs/scripts/check_style/clickhouse_spelling_ignore.txt"
)


def _clickhouse_spelling_ignore_list():
    """Parse the exception list. A line with a path alone exempts the whole file; a path followed
    by a literal exempts only the lines of that file containing that literal. Returns
    {path: set of literals}, where `None` in the set means the whole file."""
    ignore_list = {}
    with open(CLICKHOUSE_SPELLING_IGNORE_FILE, "r", encoding="utf-8") as f:
        for line in f:
            if not line.strip() or line.startswith("#"):
                continue
            parts = line.rstrip("\n").split(maxsplit=1)
            path = parts[0]
            literal = parts[1].strip() if len(parts) > 1 else None
            ignore_list.setdefault(path, set()).add(literal)
    return ignore_list


def _clickhouse_spelling_generated_locale_prefixes():
    """Path prefixes of the generated documentation translations. The English pages are the
    source, so a misspelling in a locale directory is fixed by fixing the English page and
    letting the translation workflow regenerate it (see docs/README.md)."""
    config = json.loads(Path("docs/gt.config.json").read_text(encoding="utf-8"))
    prefixes = []
    for locale in config["locales"]:
        if locale == config["defaultLocale"]:
            continue
        prefixes.append(f"docs/{locale}/")
        prefixes.append(f"docs/snippets/{locale}/")
    return prefixes


def _autogenerated_line_numbers(file_path):
    """1-based numbers of the lines between `AUTOGENERATED_START` and `AUTOGENERATED_END`
    markers, inclusive."""
    generated = set()
    inside = False
    with open(file_path, "r", encoding="utf-8", errors="replace") as f:
        for i, line in enumerate(f, 1):
            if "AUTOGENERATED_START" in line:
                inside = True
            if inside:
                generated.add(i)
            if "AUTOGENERATED_END" in line:
                inside = False
    return generated


def check_clickhouse_spelling():
    """The product name is written `ClickHouse` - one word, capital `C`, capital `H`. The
    checker also accepts the conventional token spellings `clickhouse` and `CLICKHOUSE`;
    `Clickhouse`, `clickHouse`,
    `click_house`, `CLICK_HOUSE`, `click-house` and `Click House` are misspellings.

    Every file tracked by git is checked, and so are the file names themselves, except:
    * `contrib` - third-party sources;
    * `src/Parsers/Prometheus/grammar/generated` - the PromQL parser generated by ANTLR, whose
      grammar is checked instead;
    * the generated locale directories of the documentation - a machine translation of the
      English pages, which are checked instead;
    * release notes - a record of what was published;
    * `docs/_specs` - API specifications pinned from their generator;
    * regions between `AUTOGENERATED_START` and `AUTOGENERATED_END` markers - their source of
      truth (a `FunctionDocumentation` string, for instance) is checked instead;
    * URLs, and the exceptions listed in `clickhouse_spelling_ignore.txt`.
    """
    ignore_list = _clickhouse_spelling_ignore_list()
    excluded_prefixes = _clickhouse_spelling_generated_locale_prefixes() + [
        # Pinned copies of API specifications, refreshed from their generator by
        # ci/jobs/cloud_api_docs_nightly.py.
        "docs/_specs/",
        # This check also runs on the private repository, on the synced tree, where this
        # directory holds nothing but release records, some of them named by release codename
        # without a version prefix, so CHANGELOG_RECORD_RE does not cover them.
        "docs/private-changelogs/",
    ]

    def is_excluded(path):
        return any(path.startswith(p) for p in excluded_prefixes) or bool(
            CHANGELOG_RECORD_RE.search(path)
        )

    def is_exempt(path, text):
        literals = ignore_list.get(path)
        if literals is None:
            return False
        return None in literals or any(l in text for l in literals if l is not None)

    # A superset of what is reported below - the same spellings, minus the correct ones - used
    # only to find the candidate lines quickly, without reading every file in Python.
    prefilter = "(?!{})(?:{})".format(
        "|".join(CLICKHOUSE_CORRECT_SPELLINGS), CLICKHOUSE_ANY_SPELLING
    )
    # `-I` skips the binary files, `-z` separates the file name and the line number with a NUL
    # so that a path holding a colon cannot be mistaken for one.
    exit_code, out, err = Shell.get_res_stdout_stderr(
        f"git grep -I -n -z -P {shlex.quote(prefilter)} -- . ':(exclude)contrib'"
        " ':(exclude)src/Parsers/Prometheus/grammar/generated'",
        verbose=False,
    )
    # 0 - matches found, 1 - none found, anything else is a failure of the search itself.
    if exit_code > 1:
        return f"Failed to search for misspellings of ClickHouse: {err}"

    violations = []
    generated_lines = {}
    for record in out.splitlines():
        path, line_number, line = record.split("\0", 2)
        if is_excluded(path) or is_exempt(path, line):
            continue
        misspellings = clickhouse_misspellings(line)
        if not misspellings:
            continue
        if path not in generated_lines:
            generated_lines[path] = _autogenerated_line_numbers(path)
        if int(line_number) in generated_lines[path]:
            continue
        for misspelling in sorted(set(misspellings)):
            violations.append(f"{path}:{line_number}: {misspelling}")

    # `-z` keeps the paths verbatim; without it git quotes the unusual ones.
    exit_code, out, err = Shell.get_res_stdout_stderr(
        "git ls-files -z -- . ':(exclude)contrib'"
        " ':(exclude)src/Parsers/Prometheus/grammar/generated'",
        verbose=False,
    )
    if exit_code != 0:
        return f"Failed to list the files of the repository: {err}"
    for path in out.split("\0"):
        if not path:
            continue
        if is_excluded(path) or is_exempt(path, path):
            continue
        for misspelling in sorted(set(clickhouse_misspellings(path))):
            violations.append(f"{path}: in the file name: {misspelling}")

    if violations:
        return (
            "The product name is spelled `ClickHouse`; `clickhouse` and `CLICKHOUSE` are the "
            "only accepted case variants. Fix the spellings below, or, if the text is not ours "
            f"to spell, add an exception to {CLICKHOUSE_SPELLING_IGNORE_FILE}:\n"
            + "\n".join(violations)
        )
    return ""


def check_settings_changes_history():
    """The settings-history rules of ci/jobs/scripts/settings_history.py, applied to the PR / merge-queue diff of
    the settings declaration files as parsed by the store_data.py workflow hook. The same check runs locally with
    `python3 -m ci.jobs.scripts.settings_history`. Returns "" on success or a non-empty error string on failure
    (consumed by Result.from_commands_run).

    Fail-close: if a declaration file changed but the hook could not fetch the diff (e.g. in the merge queue),
    fail rather than silently pass - a green here would defeat the purpose."""
    kv = Info().get_kv_data() or {}
    changed_files = kv.get("changed_files")

    if changed_files is None:
        # changed_files is stored fail-close by the store_data.py hook for every PR and
        # merge-queue run; its absence means the check cannot know whether the files changed.
        return (
            "Could not determine changed files (no 'changed_files' recorded by the "
            "store_data.py workflow hook); refusing to pass the settings-history check."
        )
    if not any(path in changed_files for path in SETTINGS_DECLARATION_FILES):
        return ""

    fetch_error = kv.get("settings_history_fetch_error")
    changes = kv.get("settings_declaration_changes")
    if fetch_error or changes is None:
        return (
            f"The settings declaration files changed but their diff could not be fetched to "
            f"validate the settings history (the check must not be skipped when they changed). "
            f"Error: {fetch_error or 'no data recorded by the store_data.py workflow hook'}."
        )

    version = settings_current_version()
    found = settings_history_violations(changes, version)
    return settings_violation_message(found, version) if found else ""


def check_broken_links_in_diff():
    """The links added by the PR must be reachable. Not run outside of PRs: the merge queue and
    master would only get flaky on unrelated sites going down, as every link was checked in its PR."""
    info = Info()
    if info.pr_number <= 0:
        return ""
    return check_pr_links(info.repo_name, info.pr_number)


def parse_args():
    parser = argparse.ArgumentParser(description="ClickHouse Style Check Job")
    parser.add_argument("--test", help="Sub check name", default="")
    return parser.parse_args()


if __name__ == "__main__":
    results = []
    args = parse_args()
    testpattern = args.test

    cpp_files = Utils.traverse_paths(
        include_paths=["./src", "./base", "./programs", "./utils"],
        exclude_paths=[
            "./base/glibc-compatibility",
            "./contrib/consistent-hashing",
            "./base/widechar_width",
            "./src/Parsers/Prometheus/grammar/generated",
        ],
        file_suffixes=[".h", ".cpp"],
    )

    yaml_workflow_files = Utils.traverse_paths(
        include_paths=["./.github"],
        exclude_paths=[],
        file_suffixes=[".yaml", ".yml"],
    )

    xml_files = Utils.traverse_paths(
        include_paths=["./tests", "./programs/"],
        exclude_paths=[],
        file_suffixes=[".xml"],
    )

    functional_test_files = Utils.traverse_paths(
        include_paths=["./tests/queries"],
        exclude_paths=[],
        file_suffixes=[".sql", ".sh", ".py", ".j2"],
    )

    compose_files = Utils.traverse_paths(
        include_paths=["./tests/integration/compose"],
        exclude_paths=[],
        file_suffixes=[".yml", ".yaml"],
    )

    # The translations of the documentation are generated from the English sources, which are checked.
    with open("./docs/gt.config.json", encoding="utf-8") as fh:
        docs_config = json.load(fh)
    docs_locales = [l for l in docs_config["locales"] if l != docs_config["defaultLocale"]]
    web_files = Utils.traverse_paths(
        include_paths=["./programs", "./src", "./utils", "./ci", "./tests", "./base", "./.claude", "./docs"],
        exclude_paths=[f"./docs/{l}/" for l in docs_locales] + [f"./docs/snippets/{l}/" for l in docs_locales],
        file_suffixes=[".html", ".htm", ".js", ".mjs", ".jsx", ".ts", ".tsx", ".css", ".vue", ".svelte", ".md", ".mdx"],
    )
    # Markdown is checked only in the documentation (elsewhere it does not load into a browser).
    web_files = [f for f in web_files if f.startswith("./docs/") or not f.endswith((".md", ".mdx"))]

    # Third-party code keeps its upstream form.
    commented_code_files = [f for f in cpp_files if not f.startswith("./base/poco/")] + [
        f
        for f in Utils.traverse_paths(
            include_paths=["./src", "./base", "./programs", "./utils", "./ci", "./tests", "./docker", "./.claude"],
            exclude_paths=["./base/poco", "./ci/docker/integration/hive_server"],
            file_suffixes=[".py", ".sh", ".js", ".mjs"],
        )
        if "/vendor/" not in f
    ]
    testname = "whitespace_check"
    if testpattern.lower() in testname.lower():
        results.append(
            run_check_concurrent(
                check_name=testname,
                check_function=check_whitespaces,
                files=cpp_files,
            )
        )
    testname = "yamllint"
    if testpattern.lower() in testname.lower():
        results.append(
            run_check_concurrent(
                check_name=testname,
                check_function=check_yamllint,
                files=yaml_workflow_files,
            )
        )
    testname = "xmllint"
    if testpattern.lower() in testname.lower():
        results.append(
            run_check_concurrent(
                check_name=testname,
                check_function=check_xmllint,
                files=xml_files,
            )
        )
    testname = "functional_tests_check"
    if testpattern.lower() in testname.lower():
        results.append(
            run_check_concurrent(
                check_name=testname,
                check_function=check_functional_test_cases,
                files=functional_test_files,
            )
        )
    testname = "server_data_manipulation_in_stateless_tests"
    if testpattern.lower() in testname.lower():
        results.append(
            run_check_concurrent(
                check_name=testname,
                check_function=check_no_server_data_manipulation,
                files=functional_test_files,
            )
        )
    testname = "failpoints_disabled_in_tests"
    if testpattern.lower() in testname.lower():
        results.append(
            run_check_concurrent(
                check_name=testname,
                check_function=check_failpoints_are_disabled,
                files=functional_test_files,
            )
        )
    testname = "failpoint_tests_are_isolated"
    if testpattern.lower() in testname.lower():
        results.append(
            run_check_concurrent(
                check_name=testname,
                check_function=check_failpoint_tests_are_isolated,
                files=functional_test_files,
            )
        )
    testname = "test_numbers_check"
    # Skip on release branches and backport PRs: backports cherry-pick a small
    # subset of test files, which legitimately leaves large gaps in the numbering.
    info = Info()
    release_branch_re = re.compile(r"^\d{2}\.\d+$")
    branch_to_check = (info.base_branch or info.git_branch or "").removeprefix(
        "release/"
    )
    is_release_branch = bool(release_branch_re.match(branch_to_check))
    if testpattern.lower() in testname.lower() and not is_release_branch:
        results.append(
            Result.from_commands_run(
                name=testname,
                command=check_gaps_in_tests_numbers,
                command_args=[functional_test_files],
            )
        )
    testname = "symlinks"
    if testpattern.lower() in testname.lower():
        results.append(
            Result.from_commands_run(
                name=testname,
                command=check_broken_links,
                command_kwargs={
                    "path": "./",
                    "exclude_paths": ["contrib/", "metadata/", "programs/server/data"],
                },
            )
        )
    testname = "catch_all"
    if testpattern.lower() in testname.lower():
        results.append(
            run_check_concurrent(
                check_name=testname,
                check_function=check_catch_all,
                files=cpp_files,
            )
        )
    testname = "storage_casts"
    if testpattern.lower() in testname.lower():
        results.append(
            run_check_concurrent(
                check_name=testname,
                check_function=check_storage_casts,
                files=cpp_files,
            )
        )
    testname = "storage_proxy_forwards"
    if testpattern.lower() in testname.lower():
        results.append(
            run_check_concurrent(
                check_name=testname,
                check_function=check_storage_proxy_forwards,
                files=cpp_files,
            )
        )
    testname = "storage_deferrable_engines_audited"
    if testpattern.lower() in testname.lower():
        results.append(
            run_check_concurrent(
                check_name=testname,
                check_function=check_deferrable_engines_are_audited,
                files=cpp_files,
            )
        )
    testname = "external_web_assets"
    if testpattern.lower() in testname.lower():
        results.append(
            run_check_concurrent(
                check_name=testname,
                check_function=check_external_web_assets,
                files=web_files,
            )
        )
    testname = "commented_out_code"
    if testpattern.lower() in testname.lower():
        results.append(
            run_check_concurrent(
                check_name=testname,
                check_function=check_commented_code,
                files=commented_code_files,
            )
        )
    testname = "compose_images_from_dockerhub"
    if testpattern.lower() in testname.lower():
        results.append(
            run_check_concurrent(
                check_name=testname,
                check_function=check_compose_images,
                files=compose_files,
            )
        )
    testname = "clickhouse_spelling"
    if testpattern.lower() in testname.lower():
        results.append(
            Result.from_commands_run(
                name=testname,
                command=check_clickhouse_spelling,
            )
        )
    testname = "settings_changes_history"
    if testpattern.lower() in testname.lower():
        results.append(
            Result.from_commands_run(
                name=testname,
                command=check_settings_changes_history,
            )
        )
    testname = "broken_links"
    if testpattern.lower() in testname.lower():
        results.append(
            Result.from_commands_run(
                name=testname,
                command=check_broken_links_in_diff,
            )
        )
    testname = "cpp"
    if testpattern.lower() in testname.lower():
        results.append(
            Result.from_commands_run(
                name=testname,
                command=check_cpp_code,
            )
        )
    testname = "various"
    if testpattern.lower() in testname.lower():
        results.append(
            Result.from_commands_run(
                name=testname,
                command=check_other,
            )
        )
    testname = "embedded_doc_snippets"
    if testpattern.lower() in testname.lower():
        results.append(
            Result.from_commands_run(
                name=testname,
                command=check_embedded_doc_snippets,
            )
        )
    testname = "ruff"
    if testpattern.lower() in testname.lower():
        results.append(
            Result.from_commands_run(
                name=testname,
                command=check_ruff,
            )
        )

    Result.create_from(results=results).complete_job()
