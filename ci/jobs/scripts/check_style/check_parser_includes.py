#!/usr/bin/env python3
"""Keep `src/Parsers` a library that builds a syntax tree and depends on nothing above it.

`clickhouse_parsers` links only `clickhouse_common_io` and `clickhouse_common_access`, and it is also
built on its own (`utils/wasm-parser`). A header of the interpreter, of storages or of data types
included here drags that layer into every user of the parser.

Each file of the library may include only headers of the directories and the single headers in
`ALLOWED`. The includes that break this today are listed one by one in `EXCEPTIONS`: an entry is
removed when its include is gone, and no entry is ever added. Only direct includes are checked,
and they are read as text: an include that is spelled through a macro is not seen.
Run from the repository root.
"""

import os
import posixpath
import re

PARSERS = "src/Parsers"

# Not part of the library: unit tests, examples and fuzzers link whatever they test against.
SKIPPED_DIRECTORIES = ("tests", "examples", "fuzzers")

# The generated PromQL parser includes only the ANTLR runtime.
SKIPPED_PATHS = ("src/Parsers/Prometheus/grammar/generated",)

# Directories (with a trailing slash) and single headers, as they are written in `#include`.
ALLOWED = (
    # The library itself and the two libraries it links.
    "Parsers/",
    "Common/",
    "IO/",
    "Access/Common/",
    "base/",
    # Value types that a syntax tree holds. They need no settings, contexts, columns or data types.
    "Core/DecimalFunctions.h",
    "Core/Defines.h",
    "Core/Field.h",
    "Core/Joins.h",
    "Core/MultiEnum.h",
    "Core/Names.h",
    "Core/QualifiedTableName.h",
    "Core/SettingsFieldsConversionHelpers.h",
    "Core/Streaming/CursorTree.h",
    "Core/Streaming/Settings.h",
    "Core/Types.h",
    "Core/Types_fwd.h",
    "Core/UUID.h",
    # The C library.
    "sys/",
    # Third-party libraries.
    "Poco/",
    "boost/",
    "fmt/",
    # The PromQL grammar, generated from `src/Parsers/Prometheus/grammar`.
    "antlr4_grammars/",
)

# Directories of a dialect library (`clickhouse_parsers_<dialect>`, see `src/Parsers/CMakeLists.txt`)
# that links a third-party library itself, and the headers of that library they may include in addition
# to `ALLOWED`. `clickhouse_parsers` does not link them, so the rest of `src/Parsers` may not include them.
DIALECT_ALLOWED = {
    # `clickhouse_parsers_mongo` links rapidjson: the Mongo commands are JSON documents.
    "src/Parsers/Mongo/": ("rapidjson/",),
}

# Do not add entries. To remove one, move the code that needs the header to the layer that owns it,
# or move the plain declaration it needs (an enum, a plain struct) to where the parser may see it.
# Groups are separated by an empty line so that two changes removing different groups do not conflict.
EXCEPTIONS = {
    ("src/Parsers/Kusto/KQLFunctions.cpp", "AggregateFunctions/AggregateFunctionFactory.h"),

    ("src/Parsers/ASTSetQuery.cpp", "Core/SettingsSecrets.h"),
    ("src/Parsers/Access/ASTSettingsProfileElement.cpp", "Core/SettingsSecrets.h"),

    ("src/Parsers/ASTAlterQuery.cpp", "Databases/DataLake/DataLakeConstants.h"),
    ("src/Parsers/ASTCreateIcebergWarehouseQuery.cpp", "Databases/DataLake/DataLakeConstants.h"),

    ("src/Parsers/ASTJSONHelpers.h", "Formats/FormatSettings.h"),
}

# A comment may stand between `include` and the header.
INCLUDE = re.compile(r'^\s*#\s*include\s*(?:/\*.*?\*/\s*)*[<"]([^>"]+)[>"]')


def library_files():
    for directory, subdirectories, names in os.walk(PARSERS):
        subdirectories[:] = sorted(
            d for d in subdirectories if d not in SKIPPED_DIRECTORIES and f"{directory}/{d}" not in SKIPPED_PATHS
        )
        # Every file, whatever its suffix: a source can include a fragment with any name.
        for name in sorted(names):
            yield f"{directory}/{name}"


def foreign_includes(path):
    """Yields (line number, header) for the includes of `path` that are outside of `ALLOWED`."""
    with open(path, encoding="utf-8", errors="replace") as file:
        for number, line in enumerate(file, 1):
            match = INCLUDE.match(line)
            if not match:
                continue
            # `Parsers/../Interpreters/Context.h` is a header of `Interpreters`.
            header = posixpath.normpath(match.group(1))
            # A header without a directory is a system header or the only header of a library.
            if "/" not in header:
                continue
            allowed = ALLOWED + tuple(
                h for directory, headers in DIALECT_ALLOWED.items() if path.startswith(directory) for h in headers
            )
            if not any(header == a or (a.endswith("/") and header.startswith(a)) for a in allowed):
                yield number, header


def main():
    found = set()
    for path in library_files():
        for number, header in foreign_includes(path):
            found.add((path, header))
            if (path, header) not in EXCEPTIONS:
                print(
                    f"{path}:{number}: includes <{header}>, which `src/Parsers` may not depend on. "
                    "A parser only builds a syntax tree: move the code that needs this header to the "
                    "layer that owns it, or move the plain declaration it needs to `src/Parsers`. "
                    "See ci/jobs/scripts/check_style/check_parser_includes.py"
                )

    for path, header in sorted(EXCEPTIONS - found):
        print(
            f"{path} does not include <{header}> anymore: remove this entry from `EXCEPTIONS` in "
            "ci/jobs/scripts/check_style/check_parser_includes.py"
        )


if __name__ == "__main__":
    main()
