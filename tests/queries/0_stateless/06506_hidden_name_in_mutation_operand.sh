#!/usr/bin/env bash

# `x IN t.arr` in a mutation can mean the column `arr` of the mutated table `t` or the table `arr` of the database `t`.
# A user without any right on the table `t.arr` is not told whether it exists, and it does not get in the way of the column.
# https://github.com/ClickHouse/ClickHouse/issues/137026

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The name of the mutated table and of a database.
t="${CLICKHOUSE_DATABASE}_t"
absent_db="${CLICKHOUSE_DATABASE}_nodb"
user="u_${CLICKHOUSE_TEST_UNIQUE_NAME}"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} -mq "
        DROP TABLE IF EXISTS $t;
        DROP DATABASE IF EXISTS $t;
        DROP USER IF EXISTS $user;
    "
}
cleanup
trap cleanup EXIT

${CLICKHOUSE_CLIENT} -mq "
    CREATE DATABASE $t;
    CREATE TABLE $t.hidden (x UInt8) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE $t.hidden_set (x UInt8) ENGINE = Set;
    CREATE TABLE $t (id UInt8, x UInt8, v UInt8, arr Array(UInt8)) ENGINE = MergeTree ORDER BY id
        SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    INSERT INTO $t SELECT number, number, 0, [1, 2, 3, 4, 5] FROM numbers(6);
    CREATE USER $user IDENTIFIED WITH no_password;
    GRANT SELECT, ALTER UPDATE, ALTER DELETE ON $t TO $user;
"

function run()
{
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=$user&mutations_sync=2&lightweight_deletes_sync=2" -d "$1" \
        | grep -o -E 'the grant .*\(ACCESS_DENIED\)|\([A-Z_]+\) ' | sed "s/$absent_db/{db}/g; s/$t/{db}/g; s/^the grant //"
}

echo "-- An array column"
for step in 1 2
do
    run "ALTER TABLE $t UPDATE v = v + 1 WHERE x IN ($t.arr)"
    run "UPDATE $t SET v = v + 1 WHERE x IN ($t.arr)"
    run "ALTER TABLE $t DELETE WHERE x IN ($t.arr) AND id = $step"
    run "DELETE FROM $t WHERE x IN ($t.arr) AND id = $step + 2"
    ${CLICKHOUSE_CLIENT} -q "SELECT id, v FROM $t ORDER BY id"
    if [[ $step == 1 ]]
    then
        echo "-- The same when there is a table with this name"
        ${CLICKHOUSE_CLIENT} -q "CREATE TABLE $t.arr (x UInt8) ENGINE = Set"
    fi
done

echo "-- A table: hidden, missing, in a missing database"
for template in \
    "ALTER TABLE $t UPDATE v = 0 WHERE x IN (%N)" \
    "UPDATE $t SET v = 0 WHERE x IN (%N)" \
    "ALTER TABLE $t DELETE WHERE x IN (%N)" \
    "DELETE FROM $t WHERE x IN (%N)" \
    "ALTER TABLE $t UPDATE v = 0 WHERE x IN (SELECT x FROM %N)"
do
    echo "${template//$t/\{t\}}"
    for name in "$t.hidden" "$t.hidden_set" "$t.absent" "$absent_db.hidden"
    do
        run "${template//%N/$name}" | sed "s/${name#*.}/{table}/"
    done | sort | uniq -c | sed 's/^ *//'
done
