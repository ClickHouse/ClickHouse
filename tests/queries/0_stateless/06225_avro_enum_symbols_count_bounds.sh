#!/usr/bin/env bash
# Tags: no-fasttest

# https://github.com/ClickHouse/ClickHouse/issues/142713
# Avro schema inference gives `Enum8` for up to 128 enum symbols and `Enum16` for up to 32768.

set -e

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TMP_DIR=$(mktemp -d)
trap 'rm -rf "$TMP_DIR"' EXIT

for n in 128 129 32768; do
    # The query writes one row of the last symbol in an enum with symbols v0 .. v(n - 1).
    ${CLICKHOUSE_LOCAL} -q "
        SELECT 'SELECT CAST(''v' || toString($n - 1) || ''', ''Enum16('
            || arrayStringConcat(arrayMap(i -> '''''v' || toString(i) || ''''' = ' || toString(i), range($n)), ', ')
            || ')'') AS e FORMAT Avro'
        FORMAT TSVRaw" > "$TMP_DIR/query.sql"
    ${CLICKHOUSE_LOCAL} --max_query_size 10000000 --queries-file "$TMP_DIR/query.sql" > "$TMP_DIR/enum.avro"
    ${CLICKHOUSE_LOCAL} --input-format Avro -q "SELECT e, splitByChar('(', toTypeName(e))[1] FROM table" < "$TMP_DIR/enum.avro"
done
