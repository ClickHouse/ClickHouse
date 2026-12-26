#!/usr/bin/env bash

# Several Map key types (also nested) in one BSONEachRow row: each column is written and read back with the
# serialization of its own key type.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

OUT="${CLICKHOUSE_TMP:-/tmp}/${CLICKHOUSE_TEST_UNIQUE_NAME}.bson"

${CLICKHOUSE_LOCAL} --query "
SELECT number AS id,
    map('a', number, 'b', number + 1) AS m_str,
    map(number, toString(number), number + 10, 'x') AS m_u64,
    map(toLowCardinality('k'), [number]) AS m_lc,
    map('outer', map(toInt32(number), 'inner')) AS m_nested,
    [map(toDate('2020-01-01') + number, number)] AS arr_m
FROM numbers(3) FORMAT BSONEachRow
" > "${OUT}"

${CLICKHOUSE_LOCAL} --query "
SELECT * FROM file('${OUT}', 'BSONEachRow',
    'id UInt64, m_str Map(String, UInt64), m_u64 Map(UInt64, String), m_lc Map(LowCardinality(String), Array(UInt64)),
     m_nested Map(String, Map(Int32, String)), arr_m Array(Map(Date, UInt64))')
ORDER BY id
FORMAT TSV
"

rm -f "${OUT}"
