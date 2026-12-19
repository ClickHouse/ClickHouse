#!/usr/bin/env python3
"""Keep `src/Parsers` a library that builds a syntax tree and depends on nothing above it.

`clickhouse_parsers` links only `clickhouse_common_io` and `clickhouse_common_access`, and it is also
built on its own (`utils/wasm-parser`). A header of the interpreter, of storages or of data types
included here drags that layer into every user of the parser.

Each file of the library may include only headers of the directories and the single headers in
`ALLOWED`. The includes that break this today are listed one by one in `EXCEPTIONS`: an entry is
removed when its include is gone, and no entry is ever added. Only direct includes are checked.
Run from the repository root.
"""

import os
import re

PARSERS = "src/Parsers"

# Not part of the library: unit tests, examples and fuzzers link whatever they test against,
# and the generated PromQL parser includes only the ANTLR runtime.
SKIPPED_DIRECTORIES = ("tests", "examples", "fuzzers", "generated")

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
    "Core/SettingsFieldsConversionHelpers.h",
    "Core/Types.h",
    "Core/Types_fwd.h",
    "Core/UUID.h",
    # Third-party libraries.
    "Poco/",
    "boost/",
    "fmt/",
    # The PromQL grammar, generated from `src/Parsers/Prometheus/grammar`.
    "antlr4_grammars/",
)

# Do not add entries. To remove one, move the code that needs the header to the layer that owns it,
# or move the plain declaration it needs (an enum, a plain struct) to where the parser may see it.
# Groups are separated by an empty line so that two changes removing different groups do not conflict.
EXCEPTIONS = {
    ("src/Parsers/Access/ParserCreateMaskingPolicyQuery.cpp", "Access/IAccessStorage.h"),
    ("src/Parsers/Access/ParserCreateQuotaQuery.cpp", "Access/IAccessStorage.h"),
    ("src/Parsers/Access/ParserCreateRoleQuery.cpp", "Access/IAccessStorage.h"),
    ("src/Parsers/Access/ParserCreateRowPolicyQuery.cpp", "Access/IAccessStorage.h"),
    ("src/Parsers/Access/ParserCreateSettingsProfileQuery.cpp", "Access/IAccessStorage.h"),
    ("src/Parsers/Access/ParserCreateUserQuery.cpp", "Access/IAccessStorage.h"),
    ("src/Parsers/Access/ParserDropAccessEntityQuery.cpp", "Access/IAccessStorage.h"),
    ("src/Parsers/Access/ParserMoveAccessEntityQuery.cpp", "Access/IAccessStorage.h"),

    ("src/Parsers/Access/ASTDropAccessEntityQuery.cpp", "Access/MaskingPolicy.h"),
    ("src/Parsers/Access/ParserDropAccessEntityQuery.cpp", "Access/MaskingPolicy.h"),

    ("src/Parsers/Kusto/KQLFunctions.cpp", "AggregateFunctions/AggregateFunctionFactory.h"),

    ("src/Parsers/FunctionParameterValuesVisitor.cpp", "Columns/IColumn.h"),

    ("src/Parsers/FunctionParameterValuesVisitor.cpp", "Core/ConstantValue.h"),
    ("src/Parsers/Prometheus/parseTimeSeriesTypes.cpp", "Core/ConstantValue.h"),

    ("src/Parsers/CreateQueryUUIDs.cpp", "Core/ServerSettings.h"),

    ("src/Parsers/ASTSetQuery.cpp", "Core/SettingsSecrets.h"),
    ("src/Parsers/Access/ASTSettingsProfileElement.cpp", "Core/SettingsSecrets.h"),

    ("src/Parsers/ASTStreamSettings.cpp", "Core/Streaming/CursorTree.h"),

    ("src/Parsers/ASTStreamSettings.h", "Core/Streaming/Settings.h"),

    ("src/Parsers/ASTCreateWasmFunctionQuery.cpp", "DataTypes/DataTypeFactory.h"),

    ("src/Parsers/Prometheus/parseTimeSeriesTypes.cpp", "DataTypes/DataTypeInterval.h"),

    ("src/Parsers/Prometheus/parseTimeSeriesTypes.cpp", "DataTypes/DataTypeLowCardinality.h"),

    ("src/Parsers/Prometheus/parseTimeSeriesTypes.cpp", "DataTypes/DataTypesDecimal.h"),

    ("src/Parsers/ASTCreateWasmFunctionQuery.h", "DataTypes/IDataType.h"),
    ("src/Parsers/FunctionParameterValuesVisitor.cpp", "DataTypes/IDataType.h"),

    ("src/Parsers/FunctionParameterValuesVisitor.cpp", "DataTypes/Serializations/ISerialization.h"),

    ("src/Parsers/parseFieldFromCastedLiteral.cpp", "DataTypes/Serializations/SerializationDecimal.h"),

    ("src/Parsers/ASTAlterQuery.cpp", "Databases/DataLake/DataLakeConstants.h"),
    ("src/Parsers/ASTCreateIcebergWarehouseQuery.cpp", "Databases/DataLake/DataLakeConstants.h"),

    ("src/Parsers/ASTJSONHelpers.h", "Formats/FormatSettings.h"),
    ("src/Parsers/FunctionParameterValuesVisitor.cpp", "Formats/FormatSettings.h"),
    ("src/Parsers/IAST.cpp", "Formats/FormatSettings.h"),

    ("src/Parsers/ASTCreateWasmFunctionQuery.cpp", "Functions/UserDefined/UserDefinedWebAssembly.h"),
    ("src/Parsers/ASTCreateWasmFunctionQuery.h", "Functions/UserDefined/UserDefinedWebAssembly.h"),

    ("src/Parsers/CreateQueryUUIDs.cpp", "Interpreters/Context.h"),

    ("src/Parsers/Access/ASTUserNameWithHost.cpp", "Interpreters/Context_fwd.h"),
    ("src/Parsers/FunctionParameterValuesVisitor.h", "Interpreters/Context_fwd.h"),

    ("src/Parsers/ASTIdentifier.cpp", "Interpreters/IdentifierSemantic.h"),

    ("src/Parsers/FieldFromAST.cpp", "Interpreters/InDepthNodeVisitor.h"),
    ("src/Parsers/InsertQuerySettingsPushDownVisitor.h", "Interpreters/InDepthNodeVisitor.h"),

    ("src/Parsers/ASTSystemQuery.cpp", "Interpreters/InstrumentationManager.h"),
    ("src/Parsers/ASTSystemQuery.h", "Interpreters/InstrumentationManager.h"),
    ("src/Parsers/ParserSystemQuery.cpp", "Interpreters/InstrumentationManager.h"),

    ("src/Parsers/ASTCopyQuery.h", "Interpreters/StorageID.h"),
    ("src/Parsers/ASTCreateQuery.cpp", "Interpreters/StorageID.h"),
    ("src/Parsers/ASTCreateQuery.h", "Interpreters/StorageID.h"),
    ("src/Parsers/ASTIdentifier.cpp", "Interpreters/StorageID.h"),
    ("src/Parsers/ASTInsertQuery.h", "Interpreters/StorageID.h"),
    ("src/Parsers/ASTProjectionSelectQuery.cpp", "Interpreters/StorageID.h"),
    ("src/Parsers/ASTSelectQuery.cpp", "Interpreters/StorageID.h"),
    ("src/Parsers/ASTViewTargets.h", "Interpreters/StorageID.h"),
    ("src/Parsers/ExpressionElementParsers.cpp", "Interpreters/StorageID.h"),
    ("src/Parsers/MySQL/ASTAlterCommand.cpp", "Interpreters/StorageID.h"),
    ("src/Parsers/MySQL/ASTAlterQuery.cpp", "Interpreters/StorageID.h"),
    ("src/Parsers/MySQL/ASTCreateQuery.cpp", "Interpreters/StorageID.h"),

    ("src/Parsers/ASTWindowDefinition.h", "Interpreters/WindowDescription.h"),

    ("src/Parsers/FunctionParameterValuesVisitor.cpp", "Interpreters/evaluateConstantExpression.h"),

    ("src/Parsers/ASTSystemQuery.h", "Server/ServerType.h"),

    ("src/Parsers/ASTColumnDeclaration.h", "Storages/ColumnDefault.h"),

    ("src/Parsers/ASTAlterQuery.cpp", "Storages/DataDestinationType.h"),
    ("src/Parsers/ASTTTLElement.h", "Storages/DataDestinationType.h"),

    ("src/Parsers/ASTTTLElement.h", "Storages/TTLMode.h"),

    ("src/Parsers/Prometheus/stepsInTimeSeriesRange.h", "Storages/TimeSeries/PrometheusQueryToSQL/ConverterDefs.h"),
}

INCLUDE = re.compile(r'^\s*#\s*include\s*[<"]([^>"]+)[>"]')


def library_files():
    for directory, subdirectories, names in os.walk(PARSERS):
        subdirectories[:] = sorted(d for d in subdirectories if d not in SKIPPED_DIRECTORIES)
        for name in sorted(names):
            if name.endswith((".h", ".cpp")):
                yield f"{directory}/{name}"


def foreign_includes(path):
    """Yields (line number, header) for the includes of `path` that are outside of `ALLOWED`."""
    with open(path, encoding="utf-8", errors="replace") as file:
        for number, line in enumerate(file, 1):
            match = INCLUDE.match(line)
            if not match:
                continue
            header = match.group(1)
            # A header without a directory is a system header or the only header of a library.
            if "/" not in header:
                continue
            if not any(header == a or (a.endswith("/") and header.startswith(a)) for a in ALLOWED):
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
