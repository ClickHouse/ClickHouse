#!/usr/bin/env bash

# `SYSTEM STOP MERGES` on an `Alias` to a materialized view stops the merges of its inner table with the grants
# on the alias and the view alone. The grant on the view must be enough for `SYSTEM START MERGES` on the view, or
# on another alias to it, to resume them.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

VIEW_USER="user_06071_view_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${VIEW_USER}"
${CLICKHOUSE_CLIENT} -q "CREATE MATERIALIZED VIEW mv (x UInt8) ENGINE = MergeTree ORDER BY x AS SELECT 1 AS x"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE a1 ENGINE = Alias('${CLICKHOUSE_DATABASE}', 'mv')"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE a2 ENGINE = Alias('${CLICKHOUSE_DATABASE}', 'mv')"

${CLICKHOUSE_CLIENT} -q "CREATE USER ${VIEW_USER} IDENTIFIED WITH no_password"
${CLICKHOUSE_CLIENT} -q "GRANT SYSTEM MERGES ON ${CLICKHOUSE_DATABASE}.mv TO ${VIEW_USER}"
${CLICKHOUSE_CLIENT} -q "GRANT SYSTEM MERGES ON ${CLICKHOUSE_DATABASE}.a1 TO ${VIEW_USER}"
${CLICKHOUSE_CLIENT} -q "GRANT SYSTEM MERGES ON ${CLICKHOUSE_DATABASE}.a2 TO ${VIEW_USER}"

for start_through in mv a2
do
    ${CLICKHOUSE_CLIENT} -q "INSERT INTO mv VALUES (1)"
    ${CLICKHOUSE_CLIENT} -q "INSERT INTO mv VALUES (2)"

    ${CLICKHOUSE_CLIENT} --user "${VIEW_USER}" -q "SYSTEM STOP MERGES ${CLICKHOUSE_DATABASE}.a1"
    echo "stopped through a1"
    ${CLICKHOUSE_CLIENT} -q "OPTIMIZE TABLE mv FINAL" 2>&1 | grep -o -m1 "ABORTED"

    echo "started through ${start_through}"
    ${CLICKHOUSE_CLIENT} --user "${VIEW_USER}" -q "SYSTEM START MERGES ${CLICKHOUSE_DATABASE}.${start_through}" && echo "OK"
    ${CLICKHOUSE_CLIENT} -q "OPTIMIZE TABLE mv FINAL" && echo "OK"
    ${CLICKHOUSE_CLIENT} -q "SELECT count() FROM mv"
    ${CLICKHOUSE_CLIENT} -q "TRUNCATE TABLE mv"
done

${CLICKHOUSE_CLIENT} -q "DROP USER ${VIEW_USER}"
${CLICKHOUSE_CLIENT} -q "DROP TABLE a1"
${CLICKHOUSE_CLIENT} -q "DROP TABLE a2"
${CLICKHOUSE_CLIENT} -q "DROP TABLE mv"
