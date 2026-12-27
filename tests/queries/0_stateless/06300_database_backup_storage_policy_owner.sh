#!/usr/bin/env bash
# Tags: no-encrypted-storage, no-shared-merge-tree
# Tag no-encrypted-storage: a Backup database cannot read the parts of a table on an encrypted disk.
# Tag no-shared-merge-tree: custom disk.

# The storage policy of a `Backup` database reads its backup, so only the tables of that database may use it. A table of
# an `Ordinary` database named like the database inside the backup would otherwise read the backed-up parts.

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}"
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
table_definition="(x UInt64) ENGINE = MergeTree ORDER BY x"

${CLICKHOUSE_CLIENT} -m -q "
DROP USER IF EXISTS ${user};
CREATE USER ${user} IDENTIFIED WITH no_password;
GRANT TABLE ENGINE ON *.* TO ${user};
"

# Backs up the table `t` with the row 42 of the database `${db}_src_$1`, opens the backup as the `Backup` database
# `${db}_view_$1`, drops the source database and lets the user create it again. Prints the storage policy of the backup.
function setup()
{
    local src="${db}_src_$1"
    ${CLICKHOUSE_CLIENT} -m -q "
    CREATE DATABASE ${src};
    CREATE TABLE ${src}.t ${table_definition};
    INSERT INTO ${src}.t VALUES (42);
    BACKUP TABLE ${src}.t TO File('${CLICKHOUSE_TEST_UNIQUE_NAME}/$1') FORMAT Null;
    CREATE DATABASE ${db}_view_$1 ENGINE = Backup('${src}', File('${CLICKHOUSE_TEST_UNIQUE_NAME}/$1'));
    DROP DATABASE ${src} SYNC;
    GRANT CREATE DATABASE, CREATE TABLE, DROP TABLE, SELECT ON ${src}.* TO ${user};
    "
    ${CLICKHOUSE_CLIENT} -q "SELECT storage_policy FROM system.tables WHERE database = '${db}_view_$1' AND name = 't'"
}

# Runs the query `$2` as the user `$1` and prints its result, `ok` for an empty one, or the name of its error.
function run()
{
    local output
    output=$(${CLICKHOUSE_CLIENT} --user "$1" --allow_deprecated_database_ordinary 1 -q "$2" 2>&1)
    if grep -q -E '^Code: [0-9]+' <<< "${output}"; then
        grep -m1 -E '^Code: [0-9]+' <<< "${output}" | grep -o -E '\([A-Z_]+\)$' | tr -d '()'
    else
        echo "${output:-ok}"
    fi
}

function exists() { ${CLICKHOUSE_CLIENT} -q "EXISTS TABLE $1"; }

echo '--- the user cannot read the Backup database'
policy_1=$(setup 1)
run "${user}" "SELECT count() FROM ${db}_view_1.t"

echo '--- CREATE TABLE with its storage policy in a database named like the database inside the backup'
policy=$(setup 2)
run "${user}" "CREATE DATABASE ${db}_src_2 ENGINE = Ordinary"
run "${user}" "CREATE TABLE ${db}_src_2.t ${table_definition} SETTINGS storage_policy = '${policy}'"
exists "${db}_src_2.t"

echo '--- a Distributed table with its storage policy'
run default "CREATE TABLE ${db}_src_2.d (x UInt64) ENGINE = Distributed(test_shard_localhost, '${db}_src_2', 't', rand(), '${policy}')"
exists "${db}_src_2.d"

echo '--- ATTACH TABLE with its storage policy'
policy=$(setup 3)
run "${user}" "CREATE DATABASE ${db}_src_3 ENGINE = Ordinary"
run "${user}" "ATTACH TABLE ${db}_src_3.t ${table_definition} SETTINGS storage_policy = '${policy}'"
exists "${db}_src_3.t"

echo '--- a custom disk with the name of its storage policy'
policy=$(setup 4)
run default "CREATE DATABASE ${db}_src_4 ENGINE = Ordinary"
run default "CREATE TABLE ${db}_src_4.t ${table_definition}
    SETTINGS disk = disk(name = '${policy#__}', type = local, path = '${CLICKHOUSE_DISKS_FILES}/${CLICKHOUSE_TEST_UNIQUE_NAME}/')"
exists "${db}_src_4.t"

echo '--- the Backup database reads its backup, also after it is attached again'
run default "SELECT groupArray(x) FROM ${db}_view_1.t"
run default "DETACH DATABASE ${db}_view_1"
run default "ATTACH DATABASE ${db}_view_1"
run default "SELECT groupArray(x) FROM ${db}_view_1.t"

echo '--- the storage policy outlives the Backup database, a database created again with its name cannot use it'
run default "DROP DATABASE ${db}_view_1 SYNC"
run default "CREATE DATABASE ${db}_view_1 ENGINE = Ordinary"
run default "ATTACH TABLE ${db}_view_1.t ${table_definition} SETTINGS storage_policy = '${policy_1}'"
exists "${db}_view_1.t"

for i in 1 2 3 4; do
    ${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS ${db}_view_$i" 2>/dev/null
    ${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS ${db}_src_$i" 2>/dev/null
done
${CLICKHOUSE_CLIENT} -q "DROP USER ${user}"
