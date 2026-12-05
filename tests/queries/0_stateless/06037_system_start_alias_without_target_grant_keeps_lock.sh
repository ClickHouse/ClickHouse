#!/usr/bin/env bash

# `SYSTEM STOP MERGES` through an `Alias` stops the merges of its target. A user granted `SYSTEM MERGES` only on
# the alias must not resume them with `SYSTEM START MERGES` on the alias: that would release a lock on a table
# the user has no grant on.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FULL_USER="user_06037_full_${CLICKHOUSE_DATABASE}"
ALIAS_USER="user_06037_alias_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${FULL_USER}, ${ALIAS_USER}"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE a ENGINE = Alias('${CLICKHOUSE_DATABASE}', 't')"
${CLICKHOUSE_CLIENT} -q "INSERT INTO t VALUES (1)"
${CLICKHOUSE_CLIENT} -q "INSERT INTO t VALUES (2)"

${CLICKHOUSE_CLIENT} -q "CREATE USER ${FULL_USER} IDENTIFIED WITH no_password"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${ALIAS_USER} IDENTIFIED WITH no_password"
${CLICKHOUSE_CLIENT} -q "GRANT SYSTEM MERGES ON ${CLICKHOUSE_DATABASE}.a TO ${FULL_USER}, ${ALIAS_USER}"
${CLICKHOUSE_CLIENT} -q "GRANT SYSTEM MERGES ON ${CLICKHOUSE_DATABASE}.t TO ${FULL_USER}"

${CLICKHOUSE_CLIENT} --user "${FULL_USER}" -q "SYSTEM STOP MERGES ${CLICKHOUSE_DATABASE}.a"

echo "stopped through the alias"
${CLICKHOUSE_CLIENT} -q "OPTIMIZE TABLE t FINAL" 2>&1 | grep -o -m1 "ABORTED"

echo "start by the user granted only the alias"
${CLICKHOUSE_CLIENT} --user "${ALIAS_USER}" -q "SYSTEM START MERGES ${CLICKHOUSE_DATABASE}.a" && echo "OK"
${CLICKHOUSE_CLIENT} -q "OPTIMIZE TABLE t FINAL" 2>&1 | grep -o -m1 "ABORTED"

echo "start by the user granted both"
${CLICKHOUSE_CLIENT} --user "${FULL_USER}" -q "SYSTEM START MERGES ${CLICKHOUSE_DATABASE}.a" && echo "OK"
${CLICKHOUSE_CLIENT} -q "OPTIMIZE TABLE t FINAL" && echo "OK"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active"

${CLICKHOUSE_CLIENT} -q "DROP USER ${FULL_USER}, ${ALIAS_USER}"
${CLICKHOUSE_CLIENT} -q "DROP TABLE a"
${CLICKHOUSE_CLIENT} -q "DROP TABLE t"
