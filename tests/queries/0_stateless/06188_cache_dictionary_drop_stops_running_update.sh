#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Dropping a `cache` or `ssd_cache` dictionary stops its update that is in progress.
# The sources return one row per block, one row per 0.1 s, so a full read takes 30 s.
# The stress profile enables the server-side AST fuzzer, which must not get the slow sources, and skips some DROP queries.

files="$CLICKHOUSE_USER_FILES/${CLICKHOUSE_DATABASE}"
trap 'rm -f "${CLICKHOUSE_USER_FILES:?}/${CLICKHOUSE_DATABASE:?}"_*.bin' EXIT

$CLICKHOUSE_CLIENT -m -q "
    SET ast_fuzzer_runs = 0;
    CREATE VIEW src_simple AS SELECT number % 10 AS id, number AS value FROM numbers(300) WHERE sleepEachRow(0.1) = 0;
    CREATE VIEW src_complex AS SELECT toString(number % 10) AS key, number AS value FROM numbers(300) WHERE sleepEachRow(0.1) = 0;
    CREATE DICTIONARY d_simple (id UInt64, value UInt64 DEFAULT 0) PRIMARY KEY id
        SOURCE(CLICKHOUSE(TABLE 'src_simple')) LIFETIME(MIN 1000 MAX 2000)
        LAYOUT(CACHE(SIZE_IN_CELLS 16 QUERY_WAIT_TIMEOUT_MILLISECONDS 1000)) SETTINGS(max_block_size = 1);
    CREATE DICTIONARY d_complex (key String, value UInt64 DEFAULT 0) PRIMARY KEY key
        SOURCE(CLICKHOUSE(TABLE 'src_complex')) LIFETIME(MIN 1000 MAX 2000)
        LAYOUT(COMPLEX_KEY_SSD_CACHE(BLOCK_SIZE 4096 FILE_SIZE 65536 WRITE_BUFFER_SIZE 4096 PATH '${files}_complex'
            QUERY_WAIT_TIMEOUT_MILLISECONDS 1000)) SETTINGS(max_block_size = 1);
"

# The lookup gives up after one second, the update goes on reading its source, then the dictionary is dropped.
$CLICKHOUSE_CLIENT -m -q "SET ast_fuzzer_runs = 0; SELECT dictGet('d_simple', 'value', number) FROM numbers(10) FORMAT Null" 2>&1 | grep -o -m1 'TIMEOUT_EXCEEDED'
$CLICKHOUSE_CLIENT -m -q "SET ast_fuzzer_runs = 0, ignore_drop_queries_probability = 0; DROP DICTIONARY d_simple"
$CLICKHOUSE_CLIENT -m -q "SET ast_fuzzer_runs = 0; SELECT dictGet('d_complex', 'value', tuple(toString(number))) FROM numbers(10) FORMAT Null" 2>&1 | grep -o -m1 'TIMEOUT_EXCEEDED'
$CLICKHOUSE_CLIENT -m -q "SET ast_fuzzer_runs = 0, ignore_drop_queries_probability = 0; DROP DICTIONARY d_complex"

source_queries="
    event_date >= yesterday() AND has(databases, currentDatabase()) AND query_kind = 'Select' AND type != 'QueryStart'
    AND (has(tables, currentDatabase() || '.src_simple') OR has(tables, currentDatabase() || '.src_complex'))"

# A concurrent `system.dictionaries` query can hold a dropped dictionary, then its update stops when that query ends.
for _ in {1..120}; do
    finished=$($CLICKHOUSE_CLIENT -m -q "SET ast_fuzzer_runs = 0; SYSTEM FLUSH LOGS query_log; SELECT count() FROM system.query_log WHERE $source_queries")
    [[ "$finished" -ge 2 ]] && break
    sleep 0.5
done

# The source query of each update was stopped by the drop, before the source returned all its rows.
$CLICKHOUSE_CLIENT -m -q "
    SET ast_fuzzer_runs = 0;
    SELECT if(has(tables, currentDatabase() || '.src_simple'), 'simple', 'complex') AS dictionary, type, exception_code
    FROM system.query_log
    WHERE $source_queries
    ORDER BY dictionary DESC;
"
