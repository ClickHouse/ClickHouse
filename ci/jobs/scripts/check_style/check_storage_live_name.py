#!/usr/bin/env python3
"""Forbid `IStorage::getStorageID` on the query path, except where the current name is what is needed.

The current name of a storage changes on `RENAME TABLE` and `EXCHANGE TABLES`, also while a query uses the table,
so a decision by the name, e.g. a row policy, must use the name the query found the table by. The check is textual,
so it skips receivers named like table nodes and cannot see the type of any other receiver.
Run from the repository root: `rg` picks the files with such a call, the rest is done here.
"""

import re
import subprocess

# Directories where a query is analyzed and planned.
QUERY_PATH_DIRECTORIES = (
    "src/Analyzer",
    "src/Planner",
    "src/Processors/QueryPlan",
    "src/Functions",
    "src/TableFunctions",
)

# `x->getStorageID()` or `x.getStorageID()`, with the receiver.
GET_STORAGE_ID_CALL = re.compile(r"(?P<receiver>[\w\]\)]+)\s*(?:->|\.)\s*getStorageID\s*\(\s*\)")

# Receivers that are not storages, by the naming convention: a table node keeps the name the query found the table by,
# and a read step of the query plan returns the name it reads the table by.
TABLE_NODE_RECEIVER = re.compile(r"(?:node|Node|_table_function|read|reading|step)$")


def _without_comments(text):
    """Blanks out comments, keeping the line layout so offsets and line numbers still match."""
    return re.sub(
        r"//[^\n]*|/\*.*?\*/", lambda m: re.sub(r"[^\n]", " ", m.group(0)), text, flags=re.S
    )


def candidate_files():
    """Files with a `getStorageID` call, comments included: a superset of what is checked."""
    result = subprocess.run(
        ["rg", "-l", "-U", "--no-ignore", "-g", "*.{h,cpp}", "-g", "!**/tests/**",
         "-e", GET_STORAGE_ID_CALL.pattern, *QUERY_PATH_DIRECTORIES],
        capture_output=True, text=True,
    )
    # 1 means no match; anything else is an error that must not pass as "no violations".
    if result.returncode not in (0, 1):
        raise RuntimeError(result.stderr)
    return sorted(result.stdout.split())


def main():
    for path in candidate_files():
        with open(path, errors="replace") as f:
            lines = f.read().splitlines()
        text = _without_comments("\n".join(lines))

        for match in GET_STORAGE_ID_CALL.finditer(text):
            receiver = match.group("receiver")
            if TABLE_NODE_RECEIVER.search(receiver):
                continue
            line = text.count("\n", 0, match.start("receiver")) + 1
            # The marker goes on the call or, when the line is long, the one above it.
            if any("NOLINT(storage-live-name)" in lines[i] for i in (line - 1, line - 2) if i >= 0):
                continue
            print(
                f"{path}:{line}: `getStorageID` on `{receiver}` returns the current name of the table, which a "
                "concurrent RENAME TABLE or EXCHANGE TABLES can change while the query uses it. Use the name the query "
                "found the table by: of the table node, `SelectQueryInfo::storage_id`, or "
                "`ReadFromMergeTree::getResolvedStorageID`. If the current name is what is needed, say why in a "
                "`/// NOLINT(storage-live-name)` comment."
            )


if __name__ == "__main__":
    main()
