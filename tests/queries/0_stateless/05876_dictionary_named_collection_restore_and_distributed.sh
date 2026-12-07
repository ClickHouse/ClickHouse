#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: the MySQL integration is not available in the fast test build.

# A dictionary that is created on other hosts (`ON CLUSTER`, a `Replicated` database, `RESTORE ON CLUSTER`) is built there
# with full access, and the collection there can store other keys, so any key that the source sets besides `name` requires
# `SHOW NAMED COLLECTIONS SECRETS` on the collection.
# The dictionaries are lazy and never loaded.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="${CLICKHOUSE_TEST_UNIQUE_NAME}_user"
nc="${CLICKHOUSE_TEST_UNIQUE_NAME}_nc"
replicated_db="${CLICKHOUSE_DATABASE}_replicated"
# The test database can be `Replicated` itself (a CI job runs every test so), which would make every case distributed.
local_db="${CLICKHOUSE_DATABASE}_atomic"

function cleanup()
{
    $CLICKHOUSE_CLIENT --multiquery --query "
        DROP DATABASE IF EXISTS ${replicated_db} SYNC;
        DROP DATABASE IF EXISTS ${local_db} SYNC;
        DROP USER IF EXISTS $user;
        DROP NAMED COLLECTION IF EXISTS $nc;"
}
trap cleanup EXIT
cleanup

$CLICKHOUSE_CLIENT --multiquery --query "
    CREATE NAMED COLLECTION $nc AS host = '127.0.0.1', port = 1, user = 'u', password = 'p', db = 'd';
    CREATE DATABASE ${replicated_db} ENGINE = Replicated('/clickhouse/{database}/${replicated_db}', 'shard_1', 'replica_1');
    CREATE DATABASE ${local_db} ENGINE = Atomic;
    CREATE USER $user;
    GRANT CREATE DICTIONARY, DROP DICTIONARY ON ${local_db}.* TO $user;
    GRANT CREATE DICTIONARY, DROP DICTIONARY ON ${replicated_db}.* TO $user;
    GRANT CLUSTER ON *.* TO $user;
    GRANT READ ON DISK TO $user;
    GRANT NAMED COLLECTION ON $nc TO $user;"

# Prints whether the query of the user was denied for the grant (a regular expression), and the number of dictionaries `d`
# in the database, then drops it.
function run_as_user()
{
    local database="$1"
    local grant="$2"
    local query="$3"
    $CLICKHOUSE_CLIENT --user "$user" --distributed_ddl_output_mode=none --query "$query" 2>&1 \
        | grep -qE "necessary to have the grant ${grant}" && echo 1 || echo 0
    $CLICKHOUSE_CLIENT --distributed_ddl_output_mode=none --multiquery --query "
        SELECT count() FROM system.tables WHERE database = '${database}' AND name = 'd';
        DROP DICTIONARY IF EXISTS ${database}.d SYNC;"
}

function create_query()
{
    local database="$1"
    local on_cluster="$2"
    local source="$3"
    echo "CREATE DICTIONARY ${database}.d ${on_cluster} (id UInt64, value String) PRIMARY KEY id
        SOURCE(MYSQL(${source})) LAYOUT(FLAT()) LIFETIME(0) SETTINGS(dictionary_lazy_load = 1)"
}

# The backup is made once, by `default`, with an override.
backup_override="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_override')"
$CLICKHOUSE_CLIENT --multiquery --query "
    $(create_query "${local_db}" "" "NAME $nc HOST 'other.example'");
    BACKUP DICTIONARY ${local_db}.d TO ${backup_override} FORMAT Null;
    DROP DICTIONARY ${local_db}.d;"

SECRETS_GRANT="SHOW NAMED COLLECTIONS SECRETS[A-Z, ]* ON \`?${nc}\`?\."

echo '--- Keys of the collection on other hosts require SHOW NAMED COLLECTIONS SECRETS'
echo 'ON CLUSTER, only the name: created'
run_as_user "${local_db}" "$SECRETS_GRANT" "$(create_query "${local_db}" "ON CLUSTER test_shard_localhost" "NAME $nc")"
echo 'ON CLUSTER, a key that the collection does not store: denied, not created'
run_as_user "${local_db}" "$SECRETS_GRANT" "$(create_query "${local_db}" "ON CLUSTER test_shard_localhost" "NAME $nc TABLE 't'")"
echo 'Replicated database, a stored key: denied, not created'
run_as_user "${replicated_db}" "$SECRETS_GRANT" "$(create_query "${replicated_db}" "" "NAME $nc HOST 'other.example'")"
echo 'Local, a key that the collection does not store: created'
run_as_user "${local_db}" "$SECRETS_GRANT" "$(create_query "${local_db}" "" "NAME $nc TABLE 't'")"
echo 'RESTORE ON CLUSTER with an override: denied, not restored'
run_as_user "${local_db}" "$SECRETS_GRANT" "RESTORE DICTIONARY ${local_db}.d ON CLUSTER test_shard_localhost FROM ${backup_override} FORMAT Null"
echo 'RESTORE into a Replicated database with an override: denied, not restored'
run_as_user "${replicated_db}" "$SECRETS_GRANT" "RESTORE DICTIONARY ${local_db}.d AS ${replicated_db}.d FROM ${backup_override} FORMAT Null"
$CLICKHOUSE_CLIENT --query "GRANT SHOW NAMED COLLECTIONS SECRETS ON $nc TO $user"
echo 'With the grant, ON CLUSTER: created'
run_as_user "${local_db}" "$SECRETS_GRANT" "$(create_query "${local_db}" "ON CLUSTER test_shard_localhost" "NAME $nc TABLE 't'")"
echo 'With the grant, Replicated database: created'
run_as_user "${replicated_db}" "$SECRETS_GRANT" "$(create_query "${replicated_db}" "" "NAME $nc HOST 'other.example'")"
echo 'With the grant, RESTORE ON CLUSTER: restored'
run_as_user "${local_db}" "$SECRETS_GRANT" "RESTORE DICTIONARY ${local_db}.d ON CLUSTER test_shard_localhost FROM ${backup_override} FORMAT Null"
