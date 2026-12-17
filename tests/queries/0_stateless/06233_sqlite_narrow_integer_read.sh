#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: requires the SQLite library, which is not built in the fast test.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Expected behaviour: docs/reference/engines/database-engines/sqlite.mdx, "Data types support".
# Schema inference maps every SQLite declared type whose name contains `INT` to `Int64`, so the narrow
# integer accessors of a table-backed read are reached only when the ClickHouse column is declared narrower
# than that. The same section lists every integer type as readable through an explicitly defined `SQLite`
# table engine, and a value that is exactly representable in the declared type must come back unchanged.
# The test asserts both ends of the range of `UInt16`, `UInt32`, `Int8` and `Int16`.
#
# The database file is written by ClickHouse's own `SQLite` output format: it declares these four types as
# `INTEGER` and stores their values as INTEGER cells, so the read sees a declared type and native cells.

DB=$(mktemp "$CLICKHOUSE_TMP/sqlite_narrow_integer_read_XXXXXX.sqlite")
trap 'rm -f "$DB"' EXIT

${CLICKHOUSE_LOCAL} --query "
    SELECT toUInt16(65535) AS u16, toUInt32(4294967295) AS u32, toInt8(-128) AS i8, toInt16(-32768) AS i16
    UNION ALL
    SELECT toUInt16(0), toUInt32(0), toInt8(127), toInt16(32767)
    FORMAT SQLite SETTINGS output_format_sqlite_table_name = 'narrow'" > "$DB"

echo "inferred types of the four INTEGER columns"
${CLICKHOUSE_LOCAL} --query "DESCRIBE TABLE sqlite('${DB}', 'narrow') FORMAT TSV" | cut -f 1,2

echo "declared narrow integer columns round-trip exactly"
${CLICKHOUSE_LOCAL} --query "
    CREATE TABLE narrow (u16 UInt16, u32 UInt32, i8 Int8, i16 Int16) ENGINE = SQLite('${DB}', 'narrow');
    SELECT u16, u32, i8, i16 FROM narrow ORDER BY u16 FORMAT TSV"
