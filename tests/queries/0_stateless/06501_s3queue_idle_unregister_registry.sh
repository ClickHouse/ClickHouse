#!/usr/bin/env bash
# Tags: no-fasttest, zookeeper
# Tag no-fasttest: the `S3Queue` engine is not built in the fast test.
# Tag zookeeper: the active registry of the queue lives in Keeper.

# After an idle poll the table removes itself from the active registry (`<keeper_path>/registry/<processor id>`)
# only when the next poll is further away than `idle_unregister_threshold_ms`; `0` keeps it registered.
# The queue polls an empty MinIO prefix, so after the first poll the reschedule interval is `polling_max_timeout_ms`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

KEEPER_PATH="/clickhouse/${CLICKHOUSE_DATABASE}/s3queue_idle_unregister"

# Count only the registration of this server: with `Replicated` databases the table exists on
# several servers, and all of them register in the same Keeper path. Each node stores the server UUID.
function registered()
{
    $CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '${KEEPER_PATH}/registry' AND position(value, toString(serverUUID())) > 0"
}

# wait_for <expected number of active registrations> <consecutive observations>
function wait_for()
{
    local expected=$1
    local consecutive=$2
    local seen=0
    for _ in {1..600}
    do
        if [ "$(registered)" == "$expected" ]
        then
            seen=$((seen + 1))
            if [ "$seen" -ge "$consecutive" ]
            then
                echo "registered: $expected"
                return
            fi
        else
            seen=0
        fi
        sleep 0.1
    done
    echo "timeout waiting for registered = $expected, last value: $(registered)"
}

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE dst (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE queue (x UInt64)
    ENGINE = S3Queue('http://localhost:11111/test/${CLICKHOUSE_DATABASE}_s3queue_idle_unregister/*.csv', 'test', 'testtest', 'CSV')
    SETTINGS
        keeper_path = '${KEEPER_PATH}',
        mode = 'unordered',
        polling_min_timeout_ms = 100,
        polling_max_timeout_ms = 1000,
        polling_backoff_ms = 1000,
        idle_unregister_threshold_ms = 0;
    CREATE MATERIALIZED VIEW mv TO dst AS SELECT x FROM queue;
"

echo "-- threshold 0: stays registered between polls"
# A second of observations covers at least one completed poll.
wait_for 1 15

echo "-- threshold 500 < polling interval 1000: unregisters after each idle poll"
# Would time out with the old hard-coded threshold of 5000 ms.
$CLICKHOUSE_CLIENT -q "ALTER TABLE queue MODIFY SETTING idle_unregister_threshold_ms = 500"
wait_for 0 3

echo "-- threshold 5000 > polling interval 1000: stays registered again"
$CLICKHOUSE_CLIENT -q "ALTER TABLE queue MODIFY SETTING idle_unregister_threshold_ms = 5000"
wait_for 1 15

$CLICKHOUSE_CLIENT -q "
    DROP TABLE mv;
    DROP TABLE queue;
    DROP TABLE dst;
"
