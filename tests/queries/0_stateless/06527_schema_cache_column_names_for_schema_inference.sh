#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: MsgPack format is not supported in fast test

# https://github.com/ClickHouse/ClickHouse/issues/146018
# The formats below take the inferred column names from `column_names_for_schema_inference`,
# so the setting must be part of their schema cache key: otherwise a second query with other
# names gets the names of the first one.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

T="${CLICKHOUSE_TEST_UNIQUE_NAME}"

$CLICKHOUSE_LOCAL -q "SELECT 1::UInt32 AS x FORMAT MsgPack" > "${T}.msgpack"
printf '(1)\n' > "${T}.values"
printf '1\n' > "${T}.regexp"
printf 'INSERT INTO t VALUES (1);\n' > "${T}.sql"
# The schema cache drops an entry when the file is not older than the entry, in whole seconds.
touch -d '2000-01-01 00:00:00' "${T}".*

# Only the names are printed (the first column of `DESCRIBE`): the types depend on randomized settings.

echo "-- MsgPack: the names a, b, then a again"
$CLICKHOUSE_LOCAL -m -q "
    SET input_format_msgpack_number_of_columns = 1;
    SET column_names_for_schema_inference = 'a';
    DESCRIBE file('${T}.msgpack', MsgPack);
    SET column_names_for_schema_inference = 'b';
    DESCRIBE file('${T}.msgpack', MsgPack);
    SET column_names_for_schema_inference = 'a';
    DESCRIBE file('${T}.msgpack', MsgPack);
    SELECT 'entries ' || toString(count()) FROM system.schema_inference_cache WHERE source LIKE '%${T}.msgpack';
" | cut -f1

echo "-- MsgPack: the same names twice hit the cache"
$CLICKHOUSE_LOCAL -m -q "
    SET input_format_msgpack_number_of_columns = 1;
    SET column_names_for_schema_inference = 'a';
    DESCRIBE file('${T}.msgpack', MsgPack);
    SELECT 'hits ' || toString(ifNull((SELECT value FROM system.events WHERE event = 'SchemaInferenceCacheHits'), 0));
    DESCRIBE file('${T}.msgpack', MsgPack);
    SELECT 'hits ' || toString(ifNull((SELECT value FROM system.events WHERE event = 'SchemaInferenceCacheHits'), 0));
" | cut -f1

echo "-- MsgPack: SELECT of the new name after another query filled the cache"
$CLICKHOUSE_LOCAL -m -q "
    SET input_format_msgpack_number_of_columns = 1;
    SELECT * FROM file('${T}.msgpack', MsgPack) SETTINGS column_names_for_schema_inference = 'a';
    SELECT b FROM file('${T}.msgpack', MsgPack) SETTINGS column_names_for_schema_inference = 'b';
"

for f in "values Values" "regexp Regexp" "sql MySQLDump"; do
    read -r ext format <<< "$f"
    echo "-- $format: the names a, then b"
    $CLICKHOUSE_LOCAL -m -q "
        SET format_regexp = '(\\\\d+)';
        SET column_names_for_schema_inference = 'a';
        DESCRIBE file('${T}.${ext}', ${format});
        SET column_names_for_schema_inference = 'b';
        DESCRIBE file('${T}.${ext}', ${format});
    " | cut -f1
done

rm -f "${T}".*
