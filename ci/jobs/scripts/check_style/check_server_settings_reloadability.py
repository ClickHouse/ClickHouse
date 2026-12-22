#!/usr/bin/env python3
"""Style gate: a server setting newly added by a PR must be explicitly classified for config-reload.

Background
----------
Whether a server setting takes effect on `SYSTEM RELOAD CONFIG` or needs a restart is not a
property of its `DECLARE` - it is decided by `collectChangeableServerSettings` in
`src/Core/ServerSettings.cpp`. A setting that is not registered there is silently reported as
`changeable_without_restart = No`. So a newly added setting defaults to "needs restart" with
nobody deciding whether it could reload and with no reason recorded for why it cannot.

This check turns that implicit default into an explicit, enforced classification, in two lists
next to this script:

  server_settings_without_restart.txt   - can be changed without a restart (one name per line)
  server_settings_restart_required.txt  - needs a restart; "name<TAB>reason" per line

The gate is DIFF-AWARE: it compares `src/Core/ServerSettings.cpp` against the merge base with
origin/master and only requires the settings that THIS change ADDS to be classified. A setting that
already existed in the base is not this PR's concern, so an unclassified pre-existing setting (or one
that landed on master before this gate did) never fails an unrelated PR. The author of a new setting
must either make it changeable without a restart (wire it into the reload path and add it to the
without-restart list) or add it to the restart-required list with a reason.

This is a source-only, build-free check so it runs in the earliest (Style) CI stage. The set of
settings this change adds is computed by diffing the change against its merge base. In CI the
checkout is the synthetic PR merge commit and the container has no git history, so the added set is
precomputed by the `store_data.py` workflow hook (from the PR head and merge base, through the
GitHub API) and passed in via `--added-names-file`. Locally it is derived from the working tree and
the git merge base with origin/master (fetch it, or set BASE_SHA, if missing).

The gate prefers a MISS to a FALSE POSITIVE: it never blocks a PR on its own inability to compute
the added set. Whenever the added set cannot be determined confidently - a parse failure, an
unavailable base, an unreadable input, or a flags expression it cannot evaluate - it skips the
added-settings check (an omission is acceptable; wrongly failing a legitimate PR is not). The only
things that fail the check are a problem with the lists themselves (a duplicate, a restart entry
without a reason, a name in both lists, or a deleted mandatory list) and a confidently-computed,
unclassified addition. The settings are our own code and do not deliberately exercise odd C++
forms, so full theoretical parser coverage is not a goal.
"""

import os
import re
import subprocess
import sys

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
# Resolve the repository root from ci/jobs/scripts/check_style/ (four levels up).
REPO_ROOT = os.path.abspath(os.path.join(SCRIPT_DIR, "..", "..", "..", ".."))
SERVER_SETTINGS_CPP = os.path.join(REPO_ROOT, "src", "Core", "ServerSettings.cpp")

WITHOUT_RESTART_FILE = os.path.join(SCRIPT_DIR, "server_settings_without_restart.txt")
RESTART_REQUIRED_FILE = os.path.join(SCRIPT_DIR, "server_settings_restart_required.txt")

# Path of the source as git sees it (for `git show <base>:<path>`), relative to the repo root.
SERVER_SETTINGS_REL = "src/Core/ServerSettings.cpp"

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


# Mirrors `src/Core/BaseSettings.h` `Flags` and `src/Core/SettingsTierType.h`. The flags argument of
# a DECLARE is a bitwise-OR of these; the runtime tier is `flags & TIER` (see
# `BaseSettingsHelpers::getTier`), and a setting is obsolete iff that equals `OBSOLETE`.
FLAG_VALUES = {
    "IMPORTANT": 0x01,
    "CUSTOM": 0x02,
    "AFFECTS_CLIENT": 0x20,
    "DATABASE_AND_TABLE_SETTING": 0x40,
    "HOT_RELOAD": 0x80,
    "FEATURE_GATE": 0x100,
    "PRODUCTION": 0b00000,
    "OBSOLETE": 0b00100,
    "EXPERIMENTAL": 0b01000,
    "PRIVATE_PREVIEW": 0b10000,
    "BETA": 0b01100,
}
TIER_MASK = 0x1C
OBSOLETE_TIER = FLAG_VALUES["OBSOLETE"]
# A flag/tier constant, optionally qualified by its own enum. Only these qualifiers are accepted;
# an unknown one (e.g. `Other::OBSOLETE`) is a different constant and must not be read as a flag.
FLAG_TERM_RE = re.compile(r"(?:(?:SettingsTierType|Flags)::)?(\w+)\Z")


def _cpp_int_literal(token):
    """The integer value of a C++ integer literal `token` (decimal, hex, binary, or leading-zero
    octal, with an optional integer suffix), or None if it is not one. `int(token, 0)` is not used
    because Python rejects C++ octal like `010`."""
    t = re.sub(r"[uUlL]+\Z", "", token)
    if re.fullmatch(r"0[xX][0-9a-fA-F]+", t):
        return int(t, 16)
    if re.fullmatch(r"0[bB][01]+", t):
        return int(t, 2)
    if re.fullmatch(r"0[0-7]+", t):
        return int(t, 8)
    if re.fullmatch(r"\d+", t):
        return int(t, 10)
    return None


def _term_value(term):
    """The numeric value of a single flags '|'-term, or None if it is not a recognized flag constant
    or integer literal (so the caller must treat the whole expression conservatively)."""
    m = FLAG_TERM_RE.fullmatch(term)
    if m and m.group(1) in FLAG_VALUES:
        return FLAG_VALUES[m.group(1)]
    return _cpp_int_literal(term)


def _is_obsolete(chunk):
    """True iff the DECLARE's flags argument selects the OBSOLETE tier. When the flags argument is a
    plain bitwise-OR of recognized flag constants and integer literals, the tier is computed exactly
    as the runtime does (`(value & TIER) == OBSOLETE`, e.g. `EXPERIMENTAL | OBSOLETE` is the BETA
    tier, not OBSOLETE). Anything we cannot evaluate confidently - a missing flags argument, a
    logical-OR / conditional / comparison, an unknown qualifier or token - is treated as obsolete
    (exempt). This gate prefers to miss (not require classification) over a false positive (demand
    classification for a form we do not understand); the actual settings only ever use `0` or
    `SettingsTierType::OBSOLETE`, so this default is essentially never exercised."""
    args = _split_top_level_args(chunk)
    if len(args) <= FLAGS_ARG_INDEX:
        return True  # cannot locate the flags argument -> exempt rather than falsely require it
    flags = re.sub(r"\s+", "", args[FLAGS_ARG_INDEX])  # tolerate whitespace, e.g. `A :: OBSOLETE`
    value = 0
    for term in flags.split("|"):
        v = _term_value(term)
        if v is None:
            return True  # unknown token or a non-OR expression -> exempt (prefer a miss)
        value |= v
    return (value & TIER_MASK) == OBSOLETE_TIER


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


_HEX_DIGITS = frozenset("0123456789abcdefABCDEF")


def _normalize_code(text):
    """Single-pass lexer: blank the *contents* of string literals and replace comments with spaces,
    so no token inside a description, a comment or a custom raw-string delimiter can be mistaken for
    the tier argument, and no stray quote inside a comment can swallow a declaration. Newlines and
    macro-continuation backslashes are preserved for later line joining.

    Handles: line comments, block comments, normal strings, raw strings with an arbitrary delimiter
    (`R"delim(...)delim"`), and char literals. A `'` flanked by (hex) digits is a digit separator
    (e.g. 10'000) and kept; otherwise it opens a char literal whose contents are blanked."""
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
        # Raw string: R" <delim> ( ... ) <delim> ". Replace the WHOLE literal - delimiters included -
        # with an empty-string placeholder, so a delimiter that itself contains commas or parentheses
        # (e.g. R",4,(...),4,") cannot leak into the macro-argument splitting. Preserve the newline
        # count so later line-based region extraction is unaffected.
        if two == 'R"':
            j = i + 2
            delim = ""
            while j < n and text[j] != "(":
                delim += text[j]
                j += 1
            close = ")" + delim + '"'
            end = text.find(close, j)
            out.append('""')
            if end == -1:
                i = n  # unterminated; stop
            else:
                out.append("\n" * text.count("\n", i, end + len(close)))
                i = end + len(close)
            continue
        if c == '"':
            i += 1
            while i < n and text[i] != '"':
                i += 2 if text[i] == "\\" else 1
            i += 1  # skip closing quote
            out.append('""')
            continue
        if c == "'":
            # A `'` is either a digit separator (e.g. 10'000, 0x1F'5) or a char-literal delimiter. It
            # is a separator only when it sits between digits of a numeric literal: the
            # identifier/number run ending just before it must START with a decimal digit (so a
            # char-literal encoding prefix u8'/u'/U'/L', which starts with a letter, is not misread),
            # and the next char must be a (hex) digit. Otherwise it opens a char literal whose
            # contents are blanked - a char literal like '"' would otherwise have its inner
            # double-quote mistaken for the start of a string literal and swallow following code.
            k = i - 1
            while k >= 0 and (text[k].isalnum() or text[k] in "_.'"):
                k -= 1
            run = text[k + 1 : i]  # includes any earlier separators, e.g. 0xFF'FF before the 2nd '
            nxt = text[i + 1] if i + 1 < n else ""
            if run and run[0] in "0123456789" and nxt in _HEX_DIGITS:
                out.append("'")
                i += 1
                continue
            i += 1
            while i < n and text[i] != "'":
                i += 2 if text[i] == "\\" else 1
            i += 1  # skip closing quote
            out.append("'x'")  # neutral placeholder, no commas/parens/quotes
            continue
        out.append(c)
        i += 1
    return "".join(out)


def parse_settings_text(text, label):
    """Return (non_obsolete_names:set, obsolete_names:set) declared in the server-settings macros of
    `text` (`label` is used only in error messages).

    Robust to: the type and name on different physical lines (continuations are joined), and to a
    description that contains the literal tier token (string literals are blanked first). Raises
    ValueError if a `DECLARE(` cannot be parsed, so a parser/layout drift fails loudly instead of
    silently dropping settings.
    """
    # Normalize the WHOLE text first (blank string/comment contents, preserving newlines) so that a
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
                raise ValueError(f"cannot parse DECLARE in {label}: [{snippet}]")
            found_any = True
            name = m.group(1)
            if _is_obsolete(chunk):
                obsolete.add(name)
            else:
                non_obsolete.add(name)

    if not found_any:
        raise ValueError(f"no DECLARE found in the server-settings macros of {label}")

    return non_obsolete, obsolete


def parse_declared_settings(cpp_path):
    """`parse_settings_text` for a file on disk."""
    with open(cpp_path, encoding="utf-8") as f:
        return parse_settings_text(f.read(), cpp_path)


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


def _git(*args):
    try:
        r = subprocess.run(
            ["git", "-C", REPO_ROOT, *args], capture_output=True, text=True, timeout=30
        )
        return r.returncode, r.stdout
    except Exception:
        return 1, ""


def _resolve_base_ref():
    """A VERIFIED base revision to diff against, or None.

    Only an explicitly supplied base (BASE_SHA / BASE_REF) or the merge base with origin/master is
    accepted - never the raw origin/master tip, which may have diverged from the PR's merge base and
    would misreport settings added to or removed from master as changes of this PR."""
    env_base = os.environ.get("BASE_SHA") or os.environ.get("BASE_REF")
    if env_base:
        rc, _ = _git("rev-parse", "--verify", "--quiet", f"{env_base}^{{commit}}")
        if rc == 0:
            return env_base
    rc, out = _git("merge-base", "HEAD", "origin/master")
    if rc == 0 and out.strip():
        return out.strip()
    return None


def base_declared_names():
    """All setting names declared in `ServerSettings.cpp` at the base revision, computed from git.

    This is the LOCAL path only. In CI the Style container has no `.git` history (see `fetch_file_at`
    in the `store_data.py` workflow hook) and the checkout is the synthetic PR merge commit, so the
    added set is computed in the hook instead and supplied via `--added-names-file`.

    Returns (names:set, None) on success, or (None, reason) when the base cannot be read; the caller
    then fails open (skips the added-settings check) rather than blocking the PR."""
    base = _resolve_base_ref()
    if base is None:
        return None, (
            "cannot resolve a base revision to diff against (no verified BASE_SHA and no merge base "
            "with origin/master); fetch origin/master or set BASE_SHA to enable the local check"
        )
    rc, out = _git("show", f"{base}:{SERVER_SETTINGS_REL}")
    if rc != 0:
        return None, f"could not read {SERVER_SETTINGS_REL} at the base revision {base}"
    try:
        non_obsolete, obsolete = parse_settings_text(out, f"{base}:{SERVER_SETTINGS_REL}")
    except ValueError as e:
        return None, f"could not parse the base revision's {SERVER_SETTINGS_REL}: {e}"
    return non_obsolete | obsolete, None


def _list_wellformedness_errors():
    """Errors that depend only on the two lists (no source/base needed)."""
    errors = []
    # Both classification files are mandatory: a missing one is not an empty list but a deleted
    # registry, which would silently drop every existing classification - fail instead of pass.
    for path in (WITHOUT_RESTART_FILE, RESTART_REQUIRED_FILE):
        if not os.path.exists(path):
            errors.append(
                f"Missing mandatory classification list {os.path.relpath(path, REPO_ROOT)}"
            )
    without_restart = load_name_list(WITHOUT_RESTART_FILE)
    restart_entries = load_restart_required(RESTART_REQUIRED_FILE)
    without_restart_set = set(without_restart)
    restart_names = [name for (name, _reason, _ln, _sep) in restart_entries]
    restart_set = set(restart_names)

    for label, seq in (("without_restart", without_restart), ("restart_required", restart_names)):
        dups = sorted({n for n in seq if seq.count(n) > 1})
        if dups:
            errors.append(f"Duplicate entries in {label} list: {', '.join(dups)}")
    for name, reason, lineno, sep in restart_entries:
        if not name:
            errors.append(f"{RESTART_REQUIRED_FILE}:{lineno}: empty setting name")
        elif not sep or not reason:
            errors.append(
                f"{RESTART_REQUIRED_FILE}:{lineno}: '{name}' has no reason "
                "(use 'name<TAB>reason' with a non-empty reason)"
            )
    both = sorted(without_restart_set & restart_set)
    if both:
        errors.append(f"Classified in both lists: {', '.join(both)}")
    return errors, without_restart_set | restart_set


def _report(errors):
    if errors:
        print("Server setting reloadability check failed:\n")
        for e in errors:
            print(f" * {e}")
        return 1
    return 0


def _unclassified_added_message(added_unclassified):
    joined = "\n  ".join(added_unclassified)
    return (
        "This change adds the following server setting(s) without classifying their "
        "config-reload behaviour:\n  " + joined
        + "\n\nFor each one, decide and record it:\n"
        "  - If it can be changed without a restart: wire it into the config-reload path\n"
        "    (register it in `collectChangeableServerSettings` in src/Core/ServerSettings.cpp)\n"
        f"    and add its name to {os.path.relpath(WITHOUT_RESTART_FILE, REPO_ROOT)}.\n"
        "  - If it needs a restart: add a 'name<TAB>reason' line to\n"
        f"    {os.path.relpath(RESTART_REQUIRED_FILE, REPO_ROOT)} explaining why."
    )


def _added_names_from_workspace():
    """The LOCAL path: the names this working tree adds over its git merge base. Returns
    (added:set, None) on success, or (None, reason) when the added set cannot be determined - the
    caller then fails open (skips the added-settings check) rather than blocking a PR on our own
    inability to compute it."""
    if not os.path.exists(SERVER_SETTINGS_CPP):
        return None, f"cannot find {SERVER_SETTINGS_CPP}"
    try:
        non_obsolete, _obsolete = parse_declared_settings(SERVER_SETTINGS_CPP)
    except (OSError, ValueError) as e:  # unreadable file (OSError) or unparseable (ValueError)
        return None, f"could not read or parse server settings: {e}"
    if not non_obsolete:
        return None, "parsed zero server settings - the parser or the file layout changed"
    base_names, base_err = base_declared_names()
    if base_err is not None:
        return None, base_err
    return non_obsolete - base_names, None


def main(lists_only=False, added_names_file=None):
    # `lists_only` is set by the caller when it knows (from authoritative changed-file data) that
    # ServerSettings.cpp did not change in this PR: then there are no added settings to classify, so
    # only the list well-formedness is checked and no diff is needed.
    # `added_names_file`, when set, holds the names this change ADDS to ServerSettings.cpp (one per
    # line, possibly empty), precomputed by the workflow hook from the PR head and merge base. It is
    # used in CI, where the checkout is the synthetic merge commit and has no git history, so the
    # added set cannot be derived from the working tree here. When it is None (local runs), the added
    # set is derived from the working tree and the git merge base instead.
    #
    # Bias: the gate prefers a miss to a false positive. It fails open (skips the added-settings
    # check) whenever the added set cannot be confidently determined - a parse failure, an
    # unavailable base, or an unreadable input - so it never blocks a PR on its own inability to
    # compute. The only things that fail the check are a well-formedness problem with the lists
    # themselves (including a deleted mandatory list) and a confidently-computed, unclassified
    # addition.
    errors, classified = _list_wellformedness_errors()
    if lists_only:
        return _report(errors)

    added = set()
    if added_names_file is not None:
        try:
            with open(added_names_file, encoding="utf-8") as f:
                added = {line.strip() for line in f if line.strip()}
        except (OSError, UnicodeDecodeError) as e:  # unreadable or not valid UTF-8
            print(
                f"warning: could not read the added-names file {added_names_file}: {e}; "
                "skipping the added-settings check",
                file=sys.stderr,
            )
    else:
        computed, err = _added_names_from_workspace()
        if err is not None:
            print(
                f"warning: {err}; skipping the added-settings check",
                file=sys.stderr,
            )
        else:
            added = computed

    added_unclassified = sorted(n for n in added if n not in classified)
    if added_unclassified:
        errors.append(_unclassified_added_message(added_unclassified))
    return _report(errors)


def _parse_argv(argv):
    lists_only = "--lists-only" in argv
    added_names_file = None
    for i, arg in enumerate(argv):
        if arg == "--added-names-file" and i + 1 < len(argv):
            added_names_file = argv[i + 1]
        elif arg.startswith("--added-names-file="):
            added_names_file = arg.split("=", 1)[1]
    return lists_only, added_names_file


if __name__ == "__main__":
    _lists_only, _added_names_file = _parse_argv(sys.argv[1:])
    sys.exit(main(lists_only=_lists_only, added_names_file=_added_names_file))
