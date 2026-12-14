#!/usr/bin/env bash
# Tags: zookeeper

# `CREATE` and `RESTORE` of a `Replicated` database with the `collection_name` setting need the `NAMED COLLECTION` grant.
# The database sends queries to its cluster as the account stored in the collection.

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=none

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

RDB="rdb_${CLICKHOUSE_TEST_UNIQUE_NAME}"
RESTORED="rdb_restored_${CLICKHOUSE_TEST_UNIQUE_NAME}"
COLL="coll_${CLICKHOUSE_TEST_UNIQUE_NAME}"
WORKER="worker_${CLICKHOUSE_TEST_UNIQUE_NAME}"
ZK_PATH="/test/${CLICKHOUSE_TEST_UNIQUE_NAME}/rdb"
BACKUP="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"
CREATE_RDB="CREATE DATABASE $RDB ENGINE = Replicated('$ZK_PATH', 's1', 'r1') SETTINGS collection_name = '$COLL'"
RESTORE_RDB="RESTORE DATABASE $RDB AS $RESTORED FROM $BACKUP FORMAT Null"

# The database is dropped after the backup, so the worker can create it again.
$CLICKHOUSE_CLIENT -q "
    DROP DATABASE IF EXISTS $RDB SYNC;
    DROP DATABASE IF EXISTS $RESTORED SYNC;
    DROP USER IF EXISTS $WORKER;
    CREATE USER $WORKER;

    CREATE NAMED COLLECTION IF NOT EXISTS $COLL AS cluster_username = 'default', cluster_password = '';
    $CREATE_RDB;
    BACKUP DATABASE $RDB TO $BACKUP FORMAT Null;
    DROP DATABASE $RDB SYNC;

    GRANT CREATE DATABASE ON $RDB.* TO $WORKER;
    GRANT CREATE DATABASE ON $RESTORED.* TO $WORKER;
    GRANT TABLE ENGINE ON * TO $WORKER;
    GRANT READ ON DISK TO $WORKER;
"

# Print whether a query of the worker passes or is denied, and whether the database exists after it.
check() {
    local label="$1" database="$2" query="$3" out
    if out=$($CLICKHOUSE_CLIENT --user "$WORKER" -q "$query" 2>&1); then
        echo "$label: ok"
    else
        echo "$label: $(printf '%s' "$out" | grep -o 'ACCESS_DENIED' | head -1)"
    fi
    $CLICKHOUSE_CLIENT -q "SELECT 'database exists', count() FROM system.databases WHERE name = '$database'"
}

check "create without grant" "$RDB" "$CREATE_RDB"
check "restore without grant" "$RESTORED" "$RESTORE_RDB"

$CLICKHOUSE_CLIENT -q "GRANT NAMED COLLECTION ON $COLL TO $WORKER"

check "create with grant" "$RDB" "$CREATE_RDB"
# The restored database uses the same ZooKeeper path.
$CLICKHOUSE_CLIENT -q "DROP DATABASE $RDB SYNC"
check "restore with grant" "$RESTORED" "$RESTORE_RDB"

# Drop the database first: its metadata refers to the collection.
$CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS $RESTORED SYNC" \
    && $CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION IF EXISTS $COLL"
$CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS $WORKER"
