#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# One flush of an async insert queue parses its entries one after another with the same `Values` format.
# The expression template of a column is kept from one entry to the next, and every entry must still be
# parsed as if it were the only one.

url="${CLICKHOUSE_URL}&async_insert=1&wait_for_async_insert=0&async_insert_use_adaptive_busy_timeout=0&async_insert_busy_timeout_min_ms=100000&async_insert_busy_timeout_max_ms=100000"

${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS t_values_template"
${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS t_values_template_inaccurate"
${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS t_values_template_types"
${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS t_values_template_tokens"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE t_values_template (a UInt64 DEFAULT 42, b UInt64) ENGINE = Memory"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE t_values_template_inaccurate (x UInt64) ENGINE = Memory"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE t_values_template_types (n UInt8, x Int128, s String, a String, f UInt64, e String) ENGINE = Memory"

# The template of `a` is deduced, matches the next entry, does not match `DEFAULT`, is deduced again,
# and is dropped after the entry whose `b` cannot be parsed.
for row in "(1 + 1, 1)" "(2 + 3, 2)" "(DEFAULT, 3)" "(4 + 5, 4)" "(6 + 7, 1 +)" "(8 + 9, 6)"; do
    ${CLICKHOUSE_CURL} -sS "${url}" --data-binary "INSERT INTO t_values_template VALUES ${row}"
done
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE t_values_template"
${CLICKHOUSE_CLIENT} -q "SELECT a, b FROM t_values_template ORDER BY b"

log_filter="event_date >= yesterday() AND database = currentDatabase() AND table = 't_values_template'"
for _ in $(seq 1 60); do
    ${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH LOGS asynchronous_insert_log"
    [ "$(${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.asynchronous_insert_log WHERE ${log_filter}")" -ge 6 ] && break
    sleep 0.5
done
${CLICKHOUSE_CLIENT} -q "
    SELECT countIf(status = 'Ok'), countIf(status = 'ParsingError'), uniqExact(flush_query_id)
    FROM system.asynchronous_insert_log WHERE ${log_filter}"

# Without accurate types of literals a template reads every literal into the type of the first input's literal,
# so it is not kept: the second value must not be read as Float64.
for row in "(0.5 + 1)" "(9007199254740993 + 0)"; do
    ${CLICKHOUSE_CURL} -sS "${url}&input_format_values_accurate_types_of_literals=0" \
        --data-binary "INSERT INTO t_values_template_inaccurate VALUES ${row}"
done
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE t_values_template_inaccurate"
${CLICKHOUSE_CLIENT} -q "SELECT x FROM t_values_template_inaccurate ORDER BY x"

# A kept template is not used for the first row of an entry where a fresh parse would deduce another one:
# `-0` is an unsigned literal, `NULL` and `[]` are not literals, and `[1, 2]` has no nullable elements.
for row in "(1, bitNot(-1), toTypeName(1), toTypeName([1, NULL]), ifNull(0.5, 9007199254740993), toTypeName(['x']))" \
           "(2, bitNot(-0), toTypeName(NULL), toTypeName([1, 2]), ifNull(NULL, 9007199254740993), toTypeName([]))"; do
    ${CLICKHOUSE_CURL} -sS "${url}&allow_lossy_numeric_supertype=1" --data-binary "INSERT INTO t_values_template_types VALUES ${row}"
done
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE t_values_template_types"
${CLICKHOUSE_CLIENT} -q "SELECT * FROM t_values_template_types ORDER BY n"

# Nor where a fresh parse reads other tokens: `--2` is a comment, `ASString` is one word, `nan(1)` is not a number.
# Entries 3 and 5 cannot be parsed.
${CLICKHOUSE_CLIENT} -q "CREATE TABLE t_values_template_tokens (n UInt8, x Int128, s String, f String) ENGINE = Memory"
for row in "(1, 10 - -1, CAST(1 AS String), toString(1.5 + 1))" $'(2, 20--2\n, CAST(2 AS String), toString(2.5 + 1))' \
           "(3, 30 - -3, CAST(3 AS String), toString(nan(1) + 1))" "(4, 40 - -4, CAST(4 AS String), toString(4.5 + 1))" \
           "(5, 50 - -5, CAST(5 ASString), toString(5.5 + 1))"; do
    ${CLICKHOUSE_CURL} -sS "${url}" --data-binary "INSERT INTO t_values_template_tokens VALUES ${row}"
done
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE t_values_template_tokens"
${CLICKHOUSE_CLIENT} -q "SELECT * FROM t_values_template_tokens ORDER BY n"

${CLICKHOUSE_CLIENT} -q "DROP TABLE t_values_template"
${CLICKHOUSE_CLIENT} -q "DROP TABLE t_values_template_inaccurate"
${CLICKHOUSE_CLIENT} -q "DROP TABLE t_values_template_types"
${CLICKHOUSE_CLIENT} -q "DROP TABLE t_values_template_tokens"
