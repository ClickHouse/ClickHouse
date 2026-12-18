#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: the MySQL integration is not available in the fast test build.

# The replicas of a `Replicated` database create the objects of a `RESTORE` without the user, with the rights on the named
# collections derived from their definitions. So `RESTORE` into a `Replicated` database requires these rights, as
# `RESTORE ... ON CLUSTER` does: an override of the keys of a collection requires `SHOW NAMED COLLECTIONS SECRETS` on it.
# The dictionaries are lazy and never loaded, and the tables are never read.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="${CLICKHOUSE_TEST_UNIQUE_NAME}_user"
nc="${CLICKHOUSE_TEST_UNIQUE_NAME}_nc"
replicated_db="${CLICKHOUSE_DATABASE}_replicated"
# A `Replicated` database that the restore creates from the backup.
replicated_new_db="${CLICKHOUSE_DATABASE}_replicated_new"
# The test database can be `Replicated` itself (a CI job runs every test so), so the backups are made from an `Atomic` one.
local_db="${CLICKHOUSE_DATABASE}_atomic"

function cleanup()
{
    $CLICKHOUSE_CLIENT --multiquery --query "
        DROP DATABASE IF EXISTS ${replicated_db} SYNC;
        DROP DATABASE IF EXISTS ${replicated_new_db} SYNC;
        DROP DATABASE IF EXISTS ${local_db} SYNC;
        DROP USER IF EXISTS $user;
        DROP NAMED COLLECTION IF EXISTS $nc;"
}
trap cleanup EXIT
cleanup

$CLICKHOUSE_CLIENT --multiquery --query "
    CREATE NAMED COLLECTION $nc AS host = '127.0.0.1', port = 1, user = 'u', password = 'p', db = 'd', table = 't';
    CREATE DATABASE ${replicated_db} ENGINE = Replicated('/clickhouse/{database}/${replicated_db}', 'shard_1', 'replica_1');
    CREATE DATABASE ${local_db} ENGINE = Atomic;
    CREATE USER $user;
    GRANT CREATE DICTIONARY, CREATE TABLE ON ${replicated_db}.* TO $user;
    GRANT CREATE DATABASE, CREATE DICTIONARY ON ${replicated_new_db}.* TO $user;
    GRANT TABLE ENGINE ON * TO $user;
    GRANT MYSQL ON *.* TO $user;
    GRANT READ ON DISK TO $user;
    GRANT NAMED COLLECTION ON $nc TO $user;"

# The test configuration sets `table_engines_require_grant`, which also covers the engine of the database the restore
# creates. `TABLE ENGINE ON Replicated` cannot be granted by name (https://github.com/ClickHouse/ClickHouse/issues/141137), hence
# `TABLE ENGINE ON *` above.
# The backups are made once, by `default`: a dictionary and a table that override a key of the collection, a dictionary
# that only names it, and a `Replicated` database with a dictionary that overrides a key.
backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"
backup_database="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_database')"
$CLICKHOUSE_CLIENT --distributed_ddl_output_mode=none --multiquery --query "
    CREATE DICTIONARY ${local_db}.d_override (id UInt64, value String) PRIMARY KEY id
        SOURCE(MYSQL(NAME $nc HOST 'other.example')) LAYOUT(FLAT()) LIFETIME(0) SETTINGS(dictionary_lazy_load = 1);
    CREATE DICTIONARY ${local_db}.d_name (id UInt64, value String) PRIMARY KEY id
        SOURCE(MYSQL(NAME $nc)) LAYOUT(FLAT()) LIFETIME(0) SETTINGS(dictionary_lazy_load = 1);
    CREATE TABLE ${local_db}.t_override (id UInt64) ENGINE = MySQL($nc, host = 'other.example');
    BACKUP DATABASE ${local_db} TO ${backup} FORMAT Null;
    CREATE DATABASE ${replicated_new_db} ENGINE = Replicated('/clickhouse/{database}/${replicated_new_db}', 'shard_1', 'replica_1');
    CREATE DICTIONARY ${replicated_new_db}.d_override (id UInt64, value String) PRIMARY KEY id
        SOURCE(MYSQL(NAME $nc HOST 'other.example')) LAYOUT(FLAT()) LIFETIME(0) SETTINGS(dictionary_lazy_load = 1);
    BACKUP DATABASE ${replicated_new_db} TO ${backup_database} FORMAT Null;
    DROP DATABASE ${replicated_new_db} SYNC;"

# Restores the object of the local database into the `Replicated` one as the user. Prints whether it was denied for
# `SHOW NAMED COLLECTIONS SECRETS`, and whether the object exists, then drops it.
function restore_as_user()
{
    local kind="$1"
    local name="$2"
    $CLICKHOUSE_CLIENT --user "$user" --query "RESTORE ${kind} ${local_db}.${name} AS ${replicated_db}.${name} FROM ${backup} FORMAT Null" 2>&1 \
        | grep -qE "necessary to have the grant SHOW NAMED COLLECTIONS SECRETS[A-Z, ]* ON \`?${nc}\`?\." && echo 1 || echo 0
    $CLICKHOUSE_CLIENT --distributed_ddl_output_mode=none --multiquery --query "
        SELECT count() FROM system.tables WHERE database = '${replicated_db}' AND name = '${name}';
        DROP ${kind} IF EXISTS ${replicated_db}.${name} SYNC;"
}

# Restores the `Replicated` database with its dictionary as the user, which creates the database from the backup. Prints
# whether it was denied for `SHOW NAMED COLLECTIONS SECRETS`, and whether the database exists, then drops it.
function restore_database_as_user()
{
    $CLICKHOUSE_CLIENT --user "$user" --query "RESTORE DATABASE ${replicated_new_db} FROM ${backup_database} FORMAT Null" 2>&1 \
        | grep -qE "necessary to have the grant SHOW NAMED COLLECTIONS SECRETS[A-Z, ]* ON \`?${nc}\`?\." && echo 1 || echo 0
    $CLICKHOUSE_CLIENT --multiquery --query "
        SELECT count() FROM system.databases WHERE name = '${replicated_new_db}';
        DROP DATABASE IF EXISTS ${replicated_new_db} SYNC;"
}

echo '--- Without SHOW NAMED COLLECTIONS SECRETS'
echo 'Dictionary with an override: denied, not restored'
restore_as_user DICTIONARY d_override
echo 'Table with an override: denied, not restored'
restore_as_user TABLE t_override
echo 'Dictionary that only names the collection: restored'
restore_as_user DICTIONARY d_name
echo 'Replicated database created from the backup, with a dictionary with an override: denied, not restored'
restore_database_as_user

$CLICKHOUSE_CLIENT --query "GRANT SHOW NAMED COLLECTIONS SECRETS ON $nc TO $user"

echo '--- With SHOW NAMED COLLECTIONS SECRETS'
echo 'Dictionary with an override: restored'
restore_as_user DICTIONARY d_override
echo 'Table with an override: restored'
restore_as_user TABLE t_override
echo 'Replicated database created from the backup, with a dictionary with an override: restored'
restore_database_as_user
