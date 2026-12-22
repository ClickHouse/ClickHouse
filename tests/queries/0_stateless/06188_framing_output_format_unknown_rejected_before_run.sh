#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

${CLICKHOUSE_CLIENT} -q "CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x"

echo "An unknown framing format rejects the query before it runs:"
printf 'INSERT INTO t FORMAT TSV\n1\n' | ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&async_insert=1&wait_for_async_insert=1&framing_output_format=Bogus" --data-binary @- | grep -o -m1 -F 'UNKNOWN_FORMAT'
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&async_insert=1&wait_for_async_insert=0" --data-binary "INSERT INTO t SETTINGS framing_output_format = 'Bogus' VALUES (2)" | grep -o -m1 -F 'UNKNOWN_FORMAT'
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&framing_output_format=Bogus" -d "CREATE TABLE t_ddl (x UInt8) ENGINE = Memory" | grep -o -m1 -F 'UNKNOWN_FORMAT'
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&framing_output_format=Bogus" -d "ALTER TABLE t ADD COLUMN y UInt8" | grep -o -m1 -F 'UNKNOWN_FORMAT'

echo "A known framing format in any case, and a query that is not framed, still run:"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&async_insert=1&wait_for_async_insert=1&framing_output_format=jsoneachpacketstring" --data-binary "INSERT INTO t (x) VALUES (3)" > /dev/null
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&framing_output_format=Bogus" -d "SELECT 4 INTO OUTFILE 'not_written.tsv'"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&run_query_in_background=1&framing_output_format=Bogus" -d "CREATE TABLE t_background (x UInt8) ENGINE = Memory"
for _ in {1..600}; do [[ $(${CLICKHOUSE_CLIENT} -q "EXISTS TABLE t_background") == 1 ]] && break; sleep 0.1; done

${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE t"
${CLICKHOUSE_CLIENT} -q "SELECT groupArray(x) FROM (SELECT x FROM t ORDER BY x)"
${CLICKHOUSE_CLIENT} -q "EXISTS TABLE t_ddl; EXISTS TABLE t_background"
${CLICKHOUSE_CLIENT} -q "SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 't' ORDER BY name"

${CLICKHOUSE_CLIENT} -q "DROP TABLE t; DROP TABLE t_background; DROP TABLE IF EXISTS t_ddl"
