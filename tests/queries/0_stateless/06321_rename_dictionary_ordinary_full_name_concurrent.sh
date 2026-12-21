#!/usr/bin/env bash

# Creation of a database with the Ordinary engine emits a warning.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# In an `Ordinary` database a dictionary is registered in the loader by its full name, so a dictionary `c` in
# the database `r.b` and a dictionary `b.c` in the database `r` have the same name there. The check that the name
# is free and the registration under it must be one step, also when the statements run concurrently, and also
# for a move between databases that keeps the full name (`r`.`b.c` to `r.b`.`c`).

ordinary="${CLICKHOUSE_DATABASE}_r"
ordinary_dot="${CLICKHOUSE_DATABASE}_r.b"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "
        DROP DATABASE IF EXISTS \`${ordinary}\` SYNC;
        DROP DATABASE IF EXISTS \`${ordinary_dot}\` SYNC;
        DROP TABLE IF EXISTS t;
    "
}

trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} --allow_deprecated_database_ordinary 1 --query "
    CREATE DATABASE \`${ordinary}\` ENGINE = Ordinary;
    CREATE DATABASE \`${ordinary_dot}\` ENGINE = Ordinary;
"

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE t (id UInt64, v String) ENGINE = MergeTree ORDER BY id;
    INSERT INTO t VALUES (1, 'value');
"

definition="(id UInt64, v String) PRIMARY KEY id SOURCE(CLICKHOUSE(DB '${CLICKHOUSE_DATABASE}' TABLE 't')) LAYOUT(FLAT()) LIFETIME(0)"

# Runs a statement, prints 1 if it succeeded and 0 otherwise.
run()
{
    ${CLICKHOUSE_CLIENT} --query "$1" >/dev/null 2>&1 && echo 1 || echo 0
}

count_dictionaries()
{
    ${CLICKHOUSE_CLIENT} --query "SELECT count() FROM system.tables WHERE (database = '${ordinary}' AND name = 'b.c') OR (database = '${ordinary_dot}' AND name = 'c')"
}

drop_dictionaries()
{
    ${CLICKHOUSE_CLIENT} --query "
        DROP DICTIONARY IF EXISTS \`${ordinary}\`.\`b.c\`;
        DROP DICTIONARY IF EXISTS \`${ordinary}\`.x;
        DROP DICTIONARY IF EXISTS \`${ordinary_dot}\`.c;
    "
}

iterations=10

# Two concurrent `CREATE DICTIONARY` with the same full name: exactly one succeeds.
failures=0
for _ in $(seq 1 $iterations); do
    run "CREATE DICTIONARY \`${ordinary}\`.\`b.c\` ${definition}" > "${CLICKHOUSE_TMP}/first" &
    run "CREATE DICTIONARY \`${ordinary_dot}\`.c ${definition}" > "${CLICKHOUSE_TMP}/second" &
    wait
    succeeded=$(( $(cat "${CLICKHOUSE_TMP}/first") + $(cat "${CLICKHOUSE_TMP}/second") ))
    [ "$succeeded" = 1 ] && [ "$(count_dictionaries)" = 1 ] || failures=$((failures + 1))
    drop_dictionaries
done
echo "concurrent create: failures $failures"

# A concurrent `RENAME DICTIONARY` and `CREATE DICTIONARY` to the same full name: exactly one succeeds.
failures=0
for _ in $(seq 1 $iterations); do
    ${CLICKHOUSE_CLIENT} --query "CREATE DICTIONARY \`${ordinary}\`.x ${definition}"
    run "RENAME DICTIONARY \`${ordinary}\`.x TO \`${ordinary}\`.\`b.c\`" > "${CLICKHOUSE_TMP}/first" &
    run "CREATE DICTIONARY \`${ordinary_dot}\`.c ${definition}" > "${CLICKHOUSE_TMP}/second" &
    wait
    succeeded=$(( $(cat "${CLICKHOUSE_TMP}/first") + $(cat "${CLICKHOUSE_TMP}/second") ))
    [ "$succeeded" = 1 ] && [ "$(count_dictionaries)" = 1 ] || failures=$((failures + 1))
    drop_dictionaries
done
echo "concurrent rename and create: failures $failures"

# A move between databases that keeps the full name, concurrently with `CREATE DICTIONARY` of the name it leaves:
# the move succeeds and the creation fails, because the full name is taken all the time.
failures=0
for _ in $(seq 1 $iterations); do
    ${CLICKHOUSE_CLIENT} --query "CREATE DICTIONARY \`${ordinary}\`.\`b.c\` ${definition}"
    run "RENAME DICTIONARY \`${ordinary}\`.\`b.c\` TO \`${ordinary_dot}\`.c" > "${CLICKHOUSE_TMP}/first" &
    run "CREATE DICTIONARY \`${ordinary}\`.\`b.c\` ${definition}" > "${CLICKHOUSE_TMP}/second" &
    wait
    [ "$(cat "${CLICKHOUSE_TMP}/first")" = 1 ] && [ "$(cat "${CLICKHOUSE_TMP}/second")" = 0 ] && [ "$(count_dictionaries)" = 1 ] || failures=$((failures + 1))
    drop_dictionaries
done
echo "name-preserving move and create: failures $failures"

# The moved dictionary works.
${CLICKHOUSE_CLIENT} --query "CREATE DICTIONARY \`${ordinary}\`.\`b.c\` ${definition}"
${CLICKHOUSE_CLIENT} --query "RENAME DICTIONARY \`${ordinary}\`.\`b.c\` TO \`${ordinary_dot}\`.c"
${CLICKHOUSE_CLIENT} --query "SELECT * FROM \`${ordinary_dot}\`.c"
${CLICKHOUSE_CLIENT} --query "SELECT dictGet('${ordinary_dot}.c', 'v', toUInt64(1))"
drop_dictionaries
