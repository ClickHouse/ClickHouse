#!/usr/bin/env bash
# Tags: zookeeper

# A `Replicated` database keeps its name in its path in Keeper, and the check of a path
# (`access_control_improvements.keeper_path_of_another_object_requires_alter_grant`, which the configuration
# of the tests enables) tells by this name what the path belongs to.
#
# The replicas that `CREATE DATABASE ... ON CLUSTER` creates at the same moment find the path right after
# the first of them has created it. If the name was written later, they would find the path of a database
# without a name, and would be refused: the hosts of an `ON CLUSTER` query run it without the user.
# So the name is written by the request that creates the path.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

database="${CLICKHOUSE_DATABASE}_replicated"
path="/clickhouse/databases/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/db"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${database} SYNC"
}
trap cleanup EXIT

# The log of the requests to Keeper is read from here on: the whole log can have more rows than a query may read.
start_time=$($CLICKHOUSE_CLIENT -q "SELECT toUnixTimestamp(now())")

$CLICKHOUSE_CLIENT -q "CREATE DATABASE ${database} ENGINE = Replicated('${path}', 's1', 'r1')"

echo "--- the name that the database keeps in its path"
$CLICKHOUSE_CLIENT -q "
    SELECT value = '${database}' FROM system.zookeeper WHERE path = '${path}' AND name = 'first_replica_database_name'
"

echo "--- it is written by the request that creates the path"
$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS zookeeper_log"

# The requests of one transaction have the same session and the same number in it.
$CLICKHOUSE_CLIENT -q "
    SELECT count() > 0
    FROM system.zookeeper_log
    WHERE event_date >= yesterday() AND event_time >= fromUnixTimestamp(${start_time}) AND type = 'Request' AND op_num = 'Create'
        AND path = '${path}/first_replica_database_name'
        AND (session_id, xid) IN (
            SELECT session_id, xid
            FROM system.zookeeper_log
            WHERE event_date >= yesterday() AND event_time >= fromUnixTimestamp(${start_time})
                AND type = 'Request' AND op_num = 'Create' AND path = '${path}')
"
