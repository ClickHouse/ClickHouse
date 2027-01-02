#!/usr/bin/env bash
# Tags: no-parallel, no-replicated-database, no-fasttest
# no-parallel: the fail point is server-wide, and a `CREATE MATERIALIZED VIEW ... POPULATE` of another test would stop at it too.
# no-replicated-database: that configuration has no `memory` user directory, and its DDL log does not use the atomic population.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A statement holds the `<user>:definer` clone it stored until it ends: other statements cannot remove it meanwhile,
# and the last one removes it if one of them created it and no object refers to it.

db=${CLICKHOUSE_DATABASE}
memory_db="${CLICKHOUSE_DATABASE}_memory"
p="u_${CLICKHOUSE_TEST_UNIQUE_NAME}"
fp=atomic_populate_pause_before_source_guard
out=$(mktemp)
trap '${CLICKHOUSE_CLIENT} -q "SYSTEM DISABLE FAILPOINT $fp"; rm -f "$out"' EXIT

clones()
{
    ${CLICKHOUSE_CLIENT} -q "SELECT groupArray(replaceOne(name, '${p}_', '')) FROM (SELECT name FROM system.users WHERE startsWith(name, '${p}_') AND endsWith(name, ':definer') ORDER BY name)"
}

error()
{
    local code
    code=$(${CLICKHOUSE_CLIENT} -q "$1" 2>&1 | grep -o -m1 -E '\([A-Z_]+\)' | tr -d '()')
    echo "${code:-OK}"
}

# Starts a `CREATE MATERIALIZED VIEW ... POPULATE` of view $1 with definer ${p}_$2 that stops after it stored the clone.
start_paused()
{
    ${CLICKHOUSE_CLIENT} -q "SYSTEM ENABLE FAILPOINT $fp"
    # The setting is a client flag: a trailing SETTINGS clause would belong to the view's SELECT.
    (code=$(${CLICKHOUSE_CLIENT} --materialized_views_populate_atomically 1 -q "CREATE MATERIALIZED VIEW $db.$1 ENGINE = MergeTree ORDER BY x POPULATE DEFINER = ${p}_$2 SQL SECURITY DEFINER AS SELECT x FROM $db.src" 2>&1 | grep -o -m1 -E '\([A-Z_]+\)' | tr -d '()'); echo "${code:-OK}" > "$out") &
    paused_pid=$!
    ${CLICKHOUSE_CLIENT} -q "SYSTEM WAIT FAILPOINT $fp PAUSE"
}

resume()
{
    ${CLICKHOUSE_CLIENT} -q "SYSTEM DISABLE FAILPOINT $fp"
    wait $paused_pid
    cat "$out"
}

for u in b c d e f; do
    ${CLICKHOUSE_CLIENT} -q "CREATE USER ${p}_$u IN memory"
done
${CLICKHOUSE_CLIENT} -q "GRANT SELECT, INSERT ON $db.* TO ${p}_c"
${CLICKHOUSE_CLIENT} -q "CREATE DATABASE $memory_db ENGINE = Memory"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE $db.src (x Int32) ENGINE = MergeTree ORDER BY x"
${CLICKHOUSE_CLIENT} -q "INSERT INTO $db.src VALUES (1)"

echo "-- two failing statements of one user"
start_paused mv_b b
error "CREATE VIEW $db.f_b DEFINER = ${p}_b SQL SECURITY DEFINER AS SELECT * FROM $db.missing"
clones
${CLICKHOUSE_CLIENT} -q "CREATE TABLE $db.mv_b (x Int32) ENGINE = Memory"
resume
clones

echo "-- a DROP of the last object while a statement holds the clone"
${CLICKHOUSE_CLIENT} -q "CREATE VIEW $db.o DEFINER = ${p}_c SQL SECURITY DEFINER AS SELECT 1 AS x"
start_paused mv_c c
${CLICKHOUSE_CLIENT} -q "DROP TABLE $db.o"
resume
${CLICKHOUSE_CLIENT} -q "INSERT INTO $db.src VALUES (2)"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM $db.mv_c"
clones

echo "-- the same DROP while a failing statement holds the clone"
${CLICKHOUSE_CLIENT} -q "CREATE VIEW $db.o DEFINER = ${p}_f SQL SECURITY DEFINER AS SELECT 1 AS x"
start_paused mv_f f
${CLICKHOUSE_CLIENT} -q "DROP TABLE $db.o"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE $db.mv_f (x Int32) ENGINE = Memory"
resume
clones

echo "-- an object that names the clone while a failing statement holds it"
start_paused mv_d d
${CLICKHOUSE_CLIENT} -q "CREATE VIEW $db.w DEFINER = \`${p}_d:definer\` SQL SECURITY DEFINER AS SELECT 3 AS x"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE $db.mv_d (x Int32) ENGINE = Memory"
resume
${CLICKHOUSE_CLIENT} -q "SELECT x FROM $db.w"
clones

echo "-- a view without a UUID while a failing statement holds the clone"
start_paused mv_e e
${CLICKHOUSE_CLIENT} -q "CREATE VIEW $memory_db.w DEFINER = ${p}_e SQL SECURITY DEFINER AS SELECT 4 AS x"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE $db.mv_e (x Int32) ENGINE = Memory"
resume
${CLICKHOUSE_CLIENT} -q "SELECT x FROM $memory_db.w"
clones

${CLICKHOUSE_CLIENT} -q "DROP TABLE $db.mv_c, $db.w, $db.mv_b, $db.mv_d, $db.mv_e, $db.mv_f, $db.src"
${CLICKHOUSE_CLIENT} -q "DROP DATABASE $memory_db"
for u in b c d e f; do
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${p}_$u, \`${p}_$u:definer\`"
done
