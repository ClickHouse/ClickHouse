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

The gate is DIFF-AWARE: it only requires the settings that THIS change ADDS to be classified. A
setting that already existed in the base is not this PR's concern, so an unclassified pre-existing
setting (or one that landed on master before this gate did) never fails an unrelated PR.

This is a source-only, build-free check so it runs in the earliest (Style) CI stage. In CI the
checkout is the synthetic PR merge commit and the container has no git history, so the added set is
precomputed by the `store_data.py` workflow hook (from the PR head and merge base, through the
GitHub API) and passed in via `--added-names-file`. Locally it is derived from the working tree and
the git merge base with origin/master (fetch it, or set BASE_SHA, if missing).

The gate prefers a MISS to a FALSE POSITIVE: it never blocks a PR on its own inability to compute
the added set, and it does not try to parse C++ exactly (the settings are our own code and do not
exercise odd forms). The only things that fail the check are a problem with the lists themselves (a
duplicate, a restart entry without a reason, a name in both lists, or a deleted mandatory list) and
a confidently-computed, unclassified addition.
"""

import os
import re
import subprocess
import sys

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
# Resolve the repository root from ci/jobs/scripts/check_style/ (four levels up).
REPO_ROOT = os.path.abspath(os.path.join(SCRIPT_DIR, "..", "..", "..", ".."))
SERVER_SETTINGS_CPP = os.path.join(REPO_ROOT, "src", "Core", "ServerSettings.cpp")
SERVER_SETTINGS_REL = "src/Core/ServerSettings.cpp"  # as git sees it, for `git show <base>:<path>`

WITHOUT_RESTART_FILE = os.path.join(SCRIPT_DIR, "server_settings_without_restart.txt")
RESTART_REQUIRED_FILE = os.path.join(SCRIPT_DIR, "server_settings_restart_required.txt")

# One server-setting declaration: `DECLARE(Type, name, ...`, anchored to the start of a line so a
# DECLARE-shaped token inside a description is not read as a setting. Intentionally loose: the gate
# prefers to miss a setting over flagging a bogus one, so it does not parse C++ beyond this.
DECLARE_RE = re.compile(r"(?m)^\s*DECLARE(?:_WITH_ALIAS)?\s*\(\s*\w+\s*,\s*(\w+)\s*,")
# A setting is obsolete - and therefore exempt - if its declaration mentions OBSOLETE. Matched
# loosely (any `OBSOLETE` word, whatever the qualifier or spacing): obsolete settings always carry
# it, and over-exempting on a stray mention is an acceptable miss, never a false failure.
OBSOLETE_RE = re.compile(r"\bOBSOLETE\b")
# The settings macros: `#define LIST_OF_SERVER_SETTINGS...` up to the traits instantiation.
MACRO_DEFINE = "#define LIST_OF_SERVER_SETTINGS"
MACRO_END = "DECLARE_SETTINGS_TRAITS"


def parse_settings_text(text):
    """Return (non_obsolete_names:set, obsolete_names:set) declared in `text`.

    Scoped to the settings macros with block comments removed, so a DECLARE elsewhere in the file or
    commented out is not read as a setting, and the last declaration's text does not run to end of
    file (which would pick up an unrelated OBSOLETE token)."""
    start = text.find(MACRO_DEFINE)
    end = text.find(MACRO_END, start if start != -1 else 0)
    region = text[(start if start != -1 else 0) : (end if end != -1 else len(text))]
    region = re.sub(r"/\*.*?\*/", "", region, flags=re.S)
    non_obsolete, obsolete = set(), set()
    matches = list(DECLARE_RE.finditer(region))
    for i, m in enumerate(matches):
        chunk_end = matches[i + 1].start() if i + 1 < len(matches) else len(region)
        bucket = obsolete if OBSOLETE_RE.search(region[m.start() : chunk_end]) else non_obsolete
        bucket.add(m.group(1))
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
    """All setting names declared in `ServerSettings.cpp` at the base revision (LOCAL path only; in
    CI the added set comes from the hook via `--added-names-file`).

    Returns (names:set, None) on success, or (None, reason) when the base cannot be read or parses to
    nothing; the caller then fails open (skips the added-settings check) rather than blocking a PR -
    in particular an empty base must not be treated as "the PR adds every current setting"."""
    base = _resolve_base_ref()
    if base is None:
        return None, (
            "cannot resolve a base revision to diff against (no verified BASE_SHA and no merge base "
            "with origin/master); fetch origin/master or set BASE_SHA to enable the local check"
        )
    rc, out = _git("show", f"{base}:{SERVER_SETTINGS_REL}")
    if rc != 0:
        return None, f"could not read {SERVER_SETTINGS_REL} at the base revision {base}"
    non_obsolete, obsolete = parse_settings_text(out)
    declared = non_obsolete | obsolete
    if not declared:
        return None, f"parsed zero server settings at the base revision {base}"
    return declared, None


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
    caller then fails open (skips the added-settings check) rather than blocking a PR."""
    try:
        with open(SERVER_SETTINGS_CPP, encoding="utf-8") as f:
            non_obsolete, _obsolete = parse_settings_text(f.read())
    except (OSError, UnicodeDecodeError) as e:
        return None, f"could not read {SERVER_SETTINGS_CPP}: {e}"
    if not non_obsolete:
        return None, "parsed zero server settings - the file layout changed"
    base_names, base_err = base_declared_names()
    if base_err is not None:
        return None, base_err
    return non_obsolete - base_names, None


def main(lists_only=False, added_names_file=None):
    # `lists_only` is set by the caller when there is no added set to check (ServerSettings.cpp
    # unchanged, a non-PR run, or the hook could not compute it): only the list well-formedness is
    # checked.
    # `added_names_file`, when set, holds the names this change ADDS (one per line, possibly empty),
    # precomputed by the workflow hook. When it is None (local runs) the added set is derived from
    # the working tree and the git merge base.
    #
    # Bias: the gate prefers a miss to a false positive. It fails open (skips the added-settings
    # check) whenever the added set cannot be determined - a read failure, an unavailable base, an
    # unreadable input - so it never blocks a PR on its own inability to compute. Only a list
    # well-formedness problem (including a deleted mandatory list) and a confidently-computed,
    # unclassified addition fail the check.
    errors, classified = _list_wellformedness_errors()
    if lists_only:
        return _report(errors)

    added = set()
    if added_names_file is not None:
        try:
            with open(added_names_file, encoding="utf-8") as f:
                added = {line.strip() for line in f if line.strip()}
        except (OSError, UnicodeDecodeError) as e:
            print(
                f"warning: could not read the added-names file {added_names_file}: {e}; "
                "skipping the added-settings check",
                file=sys.stderr,
            )
    else:
        computed, err = _added_names_from_workspace()
        if err is not None:
            print(f"warning: {err}; skipping the added-settings check", file=sys.stderr)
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
