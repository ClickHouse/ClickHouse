#!/usr/bin/env python3
"""Style gate: every server setting must be explicitly classified for config-reload.

Background
----------
Whether a server setting takes effect on `SYSTEM RELOAD CONFIG` or needs a restart is not a
property of its `DECLARE` - it is decided by `collectChangeableServerSettings` in
`src/Core/ServerSettings.cpp`. A setting that is not registered there is silently reported as
`changeable_without_restart = No`. So a newly added setting defaults to "needs restart" with
nobody deciding whether it could reload and with no reason recorded for why it cannot.

This check turns that implicit default into an explicit, enforced classification. Every
non-obsolete server setting must appear in exactly one of three lists next to this script:

  server_settings_without_restart.txt   - can be changed without a restart (one name per line)
  server_settings_restart_required.txt  - needs a restart; "name<TAB>reason" per line
  server_settings_unclassified.txt      - FROZEN pre-existing backlog, to be adjudicated into one
                                          of the two lists above over time; do NOT add to it

A setting present in `ServerSettings.cpp` but in none of the three lists fails the check - this is
the gate for newly added settings. The author must either make it changeable without a restart
(wire it into the reload path and add it to the without-restart list) or add it to the
restart-required list with a reason.

This is a source-only, build-free check so it runs in the earliest (Style) CI stage.
"""

import os
import re
import sys

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
# Resolve the repository root from ci/jobs/scripts/check_style/ (four levels up).
REPO_ROOT = os.path.abspath(os.path.join(SCRIPT_DIR, "..", "..", "..", ".."))
SERVER_SETTINGS_CPP = os.path.join(REPO_ROOT, "src", "Core", "ServerSettings.cpp")

WITHOUT_RESTART_FILE = os.path.join(SCRIPT_DIR, "server_settings_without_restart.txt")
RESTART_REQUIRED_FILE = os.path.join(SCRIPT_DIR, "server_settings_restart_required.txt")
UNCLASSIFIED_FILE = os.path.join(SCRIPT_DIR, "server_settings_unclassified.txt")

LIST_MACRO_START_RE = re.compile(r"^\s*#define\s+LIST_OF_SERVER_SETTINGS")
# End of the settings macros: the traits instantiation that follows the last list.
LIST_MACRO_END_RE = re.compile(r"^\s*DECLARE_SETTINGS_TRAITS")
# Start of one declaration. Name (2nd macro arg) is captured after string literals are stripped
# and continuation lines are joined, so it is robust to the type and the name sitting on
# different physical lines.
DECLARE_HEAD_RE = re.compile(r"\bDECLARE(?:_WITH_ALIAS)?\s*\(\s*\w+\s*,\s*(\w+)\s*,")
DECLARE_TOKEN_RE = re.compile(r"\bDECLARE(?:_WITH_ALIAS)?\s*\(")
# Position of the tier/flags argument in DECLARE(Type, name, default, description, flags[, path]).
FLAGS_ARG_INDEX = 4


def _split_top_level_args(chunk):
    """Given a chunk that starts at a DECLARE token, return the top-level comma-separated arguments
    of its call, split with balanced parentheses (so commas inside default expressions or the
    description do not split an argument). Returns [] if the parenthesis cannot be matched."""
    open_paren = chunk.find("(")
    if open_paren == -1:
        return []
    args = []
    depth = 0
    cur = []
    for ch in chunk[open_paren:]:
        if ch == "(":
            depth += 1
            if depth == 1:
                continue  # skip the outermost '('
        elif ch == ")":
            depth -= 1
            if depth == 0:
                args.append("".join(cur))
                return args
        if depth == 1 and ch == ",":
            args.append("".join(cur))
            cur = []
        else:
            cur.append(ch)
    return []  # unbalanced


def _is_obsolete(chunk):
    """True iff the DECLARE's flags argument selects the OBSOLETE tier. Looks only at the flags
    argument (not the description/comments, already blanked) and treats it as a '|'-separated set of
    tier terms, so an OBSOLETE token appearing in a comparison or in prose is not misread."""
    args = _split_top_level_args(chunk)
    if len(args) <= FLAGS_ARG_INDEX:
        return False
    flags = args[FLAGS_ARG_INDEX]
    for term in flags.split("|"):
        term = re.sub(r"\s+", "", term)  # tolerate whitespace, e.g. `SettingsTierType :: OBSOLETE`
        if term == "SettingsTierType::OBSOLETE" or term.endswith("::OBSOLETE"):
            return True
    return False


# Matches the `#define NAME(params)` head so any macro body that starts on the same physical line
# is kept rather than discarded.
MACRO_DEFINE_HEAD_RE = re.compile(r"^\s*#define\s+LIST_OF_SERVER_SETTINGS\w*\s*\([^)]*\)")


def _extract_macro_regions(lines):
    """Return the concatenated text of the LIST_OF_SERVER_SETTINGS_* macro bodies."""
    regions = []
    in_macro = False
    buf = []
    for line in lines:
        if LIST_MACRO_START_RE.match(line):
            # A new macro begins; save the previous one (there are two: WITHOUT_PATH then WITH_PATH).
            if in_macro:
                regions.append("".join(buf))
            in_macro = True
            # Keep any macro body that follows the `#define NAME(params)` head on the same line.
            buf = [MACRO_DEFINE_HEAD_RE.sub("", line)]
            continue
        if in_macro and LIST_MACRO_END_RE.match(line):
            regions.append("".join(buf))
            in_macro = False
            buf = []
            continue
        if in_macro:
            buf.append(line)
    if in_macro:  # unterminated region
        regions.append("".join(buf))
    return regions


def _normalize_code(text):
    """Single-pass lexer: blank the *contents* of string literals and replace comments with spaces,
    so no token inside a description, a comment or a custom raw-string delimiter can be mistaken for
    the tier argument, and no stray quote inside a comment can swallow a declaration. Newlines and
    macro-continuation backslashes are preserved for later line joining.

    Handles: line comments, block comments, normal strings, and raw strings with an arbitrary
    delimiter (`R"delim(...)delim"`). A `'` is left as-is (it is a digit separator like 10'000 in
    this macro body, not a char-literal delimiter)."""
    out = []
    i, n = 0, len(text)
    while i < n:
        c = text[i]
        two = text[i : i + 2]
        if two == "//":
            while i < n and text[i] != "\n":
                i += 1
            out.append(" ")
            continue
        if two == "/*":
            i += 2
            while i < n and text[i : i + 2] != "*/":
                out.append("\n" if text[i] == "\n" else " ")
                i += 1
            i += 2  # skip '*/'
            out.append(" ")
            continue
        # Raw string: R" <delim> ( ... ) <delim> "
        if two == 'R"':
            j = i + 2
            delim = ""
            while j < n and text[j] != "(":
                delim += text[j]
                j += 1
            close = ")" + delim + '"'
            end = text.find(close, j)
            out.append('R"' + delim + "(")
            if end == -1:
                i = n  # unterminated; stop
            else:
                # Preserve newlines inside the raw string to keep line structure.
                out.append("\n" * text.count("\n", j, end))
                out.append(close)
                i = end + len(close)
            continue
        if c == '"':
            i += 1
            while i < n and text[i] != '"':
                i += 2 if text[i] == "\\" else 1
            i += 1  # skip closing quote
            out.append('""')
            continue
        # Note: `'` is NOT treated as a char-literal delimiter. In this macro body an apostrophe is a
        # digit separator (e.g. 10'000); there are no char literals to blank, and char-literal
        # handling would mis-span across digit separators.
        out.append(c)
        i += 1
    return "".join(out)


def parse_declared_settings(cpp_path):
    """Return (non_obsolete_names:set, obsolete_names:set) declared in the server-settings macros.

    Robust to: the type and name on different physical lines (continuations are joined), and to a
    description that contains the literal tier token (string literals are blanked first). Raises
    ValueError if a `DECLARE(` cannot be parsed, so a parser/layout drift fails loudly instead of
    silently dropping settings.
    """
    with open(cpp_path, encoding="utf-8") as f:
        text = f.read()

    # Normalize the WHOLE file first (blank string/comment contents, preserving newlines) so that a
    # region boundary token (e.g. a line starting with DECLARE_SETTINGS_TRAITS) appearing inside a
    # multiline description or a comment cannot prematurely terminate a macro region.
    lines = _normalize_code(text).splitlines(keepends=True)

    non_obsolete = set()
    obsolete = set()
    found_any = False

    for region in _extract_macro_regions(lines):
        # Join macro continuation lines into one logical stream (strings/comments already blanked).
        code = region.replace("\\\n", " ")

        starts = [m.start() for m in DECLARE_TOKEN_RE.finditer(code)]
        for i, start in enumerate(starts):
            end = starts[i + 1] if i + 1 < len(starts) else len(code)
            chunk = code[start:end]
            m = DECLARE_HEAD_RE.match(chunk)
            if not m:
                snippet = " ".join(chunk.split())[:120]
                raise ValueError(f"cannot parse DECLARE in {cpp_path}: [{snippet}]")
            found_any = True
            name = m.group(1)
            if _is_obsolete(chunk):
                obsolete.add(name)
            else:
                non_obsolete.add(name)

    if not found_any:
        raise ValueError(f"no DECLARE found in the server-settings macros of {cpp_path}")

    return non_obsolete, obsolete


def load_name_list(path):
    """One name per line; '#'-comments and blank lines ignored. Returns a list (keeps duplicates)."""
    names = []
    if not os.path.exists(path):
        return names
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.split("#", 1)[0].strip()
            if line:
                names.append(line)
    return names


def load_restart_required(path):
    """`name<TAB>reason` per line. Returns a list of (name, reason, lineno, had_tab) tuples."""
    entries = []
    if not os.path.exists(path):
        return entries
    with open(path, encoding="utf-8") as f:
        for lineno, raw in enumerate(f, 1):
            stripped = raw.split("#", 1)[0].rstrip("\n")
            if not stripped.strip():
                continue
            name, sep, reason = stripped.partition("\t")
            entries.append((name.strip(), reason.strip(), lineno, sep))
    return entries


def main():
    errors = []

    if not os.path.exists(SERVER_SETTINGS_CPP):
        print(f"Cannot find {SERVER_SETTINGS_CPP}", file=sys.stderr)
        return 1

    try:
        non_obsolete, obsolete = parse_declared_settings(SERVER_SETTINGS_CPP)
    except ValueError as e:
        print(f"Failed to parse server settings: {e}", file=sys.stderr)
        return 1
    if not non_obsolete:
        print(
            "Parsed zero server settings - the parser or the file layout changed; refusing to pass.",
            file=sys.stderr,
        )
        return 1

    without_restart = load_name_list(WITHOUT_RESTART_FILE)
    unclassified = load_name_list(UNCLASSIFIED_FILE)
    restart_entries = load_restart_required(RESTART_REQUIRED_FILE)

    without_restart_set = set(without_restart)
    unclassified_set = set(unclassified)
    restart_names = [name for (name, _reason, _ln, _sep) in restart_entries]
    restart_set = set(restart_names)

    # Duplicate keys inside a single list (a sequence is kept, so duplicates are detectable).
    for label, seq in (
        ("without_restart", without_restart),
        ("unclassified", unclassified),
        ("restart_required", restart_names),
    ):
        dups = sorted({n for n in seq if seq.count(n) > 1})
        if dups:
            errors.append(f"Duplicate entries in {label} list: {', '.join(dups)}")

    # restart_required rows must have a non-empty reason.
    for name, reason, lineno, sep in restart_entries:
        if not name:
            errors.append(f"{RESTART_REQUIRED_FILE}:{lineno}: empty setting name")
            continue
        if not sep or not reason:
            errors.append(
                f"{RESTART_REQUIRED_FILE}:{lineno}: '{name}' has no reason "
                "(use 'name<TAB>reason' with a non-empty reason)"
            )

    # A name must not be classified in more than one place.
    for name in sorted(without_restart_set | restart_set | unclassified_set):
        places = [
            label
            for label, s in (
                ("without_restart", without_restart_set),
                ("restart_required", restart_set),
                ("unclassified", unclassified_set),
            )
            if name in s
        ]
        if len(places) > 1:
            errors.append(f"'{name}' is classified in several lists: {', '.join(places)}")

    classified = without_restart_set | restart_set | unclassified_set

    # Stale entries: a classified name that is no longer a (non-obsolete) declared setting.
    for name in sorted(classified):
        if name in obsolete:
            errors.append(
                f"'{name}' is OBSOLETE and must not be classified; remove it from the lists"
            )
        elif name not in non_obsolete:
            errors.append(
                f"'{name}' is in a classification list but is not a declared server setting "
                "(renamed or removed?); update the list"
            )

    # The gate: every non-obsolete declared setting must be classified.
    missing = sorted(non_obsolete - classified)
    if missing:
        joined = "\n  ".join(missing)
        errors.append(
            "The following server setting(s) are not classified for config reload:\n  "
            + joined
            + "\n\nFor each one, decide and record its reload behaviour:\n"
            "  - If it can be changed without a restart: wire it into the config-reload path\n"
            "    (register it in `collectChangeableServerSettings` in src/Core/ServerSettings.cpp)\n"
            f"    and add its name to {os.path.relpath(WITHOUT_RESTART_FILE, REPO_ROOT)}.\n"
            "  - If it needs a restart: add a 'name<TAB>reason' line to\n"
            f"    {os.path.relpath(RESTART_REQUIRED_FILE, REPO_ROOT)} explaining why.\n"
            "  Do NOT add new settings to the unclassified list; it is a frozen backlog."
        )

    if errors:
        print("Server setting reloadability check failed:\n")
        for e in errors:
            print(f" * {e}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
