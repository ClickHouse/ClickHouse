#!/usr/bin/env python3
"""Require `castStorage` for casts to an engine that supports deferred loading.

Such a table lives behind `StorageTableProxy` until its first access and the catalog keeps
handing out that proxy afterwards, so a direct cast fails for the whole life of the table.
Run from the repository root: `rg` picks the few files with such a cast, the rest is done here.
"""

import re
import subprocess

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


TYPES = "|".join(DEFERRABLE_STORAGE_CLASSES)
CAST_HEAD = re.compile(
    r"\b(?P<cast>dynamic_cast|typeid_cast|dynamic_pointer_cast|static_pointer_cast)\s*<\s*"
    r"(?:const\s+)?(?:" + TYPES + r")\s*[*&]?\s*>\s*\("
)
# `IStorage::as<T>()` is a `typeid_cast` on the receiver, so the operand is what precedes it.
AS_CAST = re.compile(
    r"(?P<operand>[\w.\[\]()]+)(?:->|\.)as\s*<\s*(?:const\s+)?(?:" + TYPES + r")\s*>\s*\(\s*\)"
)
RESOLVERS = ("castStorage", "resolveStorageProxy", "resolveStorageProxyLoading")


def candidate_files():
    """Files with a cast to one of the classes, comments included: a superset of what is checked."""
    result = subprocess.run(
        ["rg", "-l", "-U", "--no-ignore", "-g", "*.{h,cpp}",
         # The helpers and the proxy itself have to reach the nested storage directly.
         "-g", "!StorageProxy.h", "-g", "!StorageTableProxy.h", "-g", "!StorageTableFunction.h",
         "-g", "!base/glibc-compatibility/**", "-g", "!base/widechar_width/**",
         "-g", "!src/Parsers/Prometheus/grammar/generated/**",
         "-e", CAST_HEAD.pattern, "-e", AS_CAST.pattern, "src", "base", "programs", "utils"],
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
        casts = [(m, m.group("cast"), _cast_operand(text, m.end() - 1)) for m in CAST_HEAD.finditer(text)]
        casts += [(m, "as", m.group("operand")) for m in AS_CAST.finditer(text)]

        for match, cast, operand in casts:
            if not operand or _NOT_A_CATALOG_POINTER.match(operand) or any(r in operand for r in RESOLVERS):
                continue
            line = text.count("\n", 0, match.start()) + 1
            # The marker goes on the cast or, when the line is long, the one above it.
            if any("NOLINT(storage-cast)" in lines[i] for i in (line - 1, line - 2) if i >= 0):
                continue
            print(
                f"{path}:{line}: {cast} to a deferrable storage engine on `{operand[:60]}`. Such a table "
                "is reached through StorageTableProxy, so this cast fails for the whole life of the table "
                "and whatever it guards is silently skipped. Use castStorage<T>(ptr, "
                "DeferredTable::Load) when the query names this table, or DeferredTable::Skip "
                "when this walks every table and must not load one. If the pointer cannot come from "
                "DatabaseCatalog, say why in a `/// NOLINT(storage-cast)` comment."
            )


if __name__ == "__main__":
    main()
