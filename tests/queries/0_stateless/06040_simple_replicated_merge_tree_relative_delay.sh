#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test relies on the number of replicas of the table: in a `Replicated` database the tables
# have replicas on the other servers as well, and the relative delay is counted from the least delayed of all replicas.

# The relative delay of a replica is how much its delay is greater than the least delay of the other active replicas.
# `/replicas_status` reports it, and the server stops answering `Ok.` when it reaches `min_relative_delay_to_close`.
# A replica knows only its own delay, so the replicas report their delays in Keeper when the delays reach
# `min_relative_delay_to_measure`, and a replica that is the least delayed of all has no relative delay.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

STATUS_URL="${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}/replicas_status?verbose=1"

# The caller prints the delays after that, so a timeout shows up as a difference with the reference.
function wait_for_absolute_delay()
{
    local table=$1
    local delay=$2
    local deadline=$((SECONDS + 60))
    while (( SECONDS < deadline )); do
        [ "$($CLICKHOUSE_CLIENT -q "SELECT absolute_delay >= $delay FROM system.replicas WHERE database = currentDatabase() AND table = '$table'")" == "1" ] && return
        sleep 0.2
    done
}

# The page is about all replicated tables of the server, and a table of another test can break it for a moment.
function print_delays()
{
    local table=$1
    local line=""
    for _ in {1..30}; do
        line=$(${CLICKHOUSE_CURL} -sS "$STATUS_URL" | grep "^${CLICKHOUSE_DATABASE}\.${table}:.*Absolute delay")
        [ -n "$line" ] && break
        sleep 0.2
    done

    if [ -z "$line" ]; then
        echo "$table: the delays are not reported"
        return
    fi

    local absolute=${line#*Absolute delay: }
    absolute=${absolute%%.*}
    local relative=${line#*Relative delay: }
    relative=${relative%%.*}

    echo "$table: has a delay $(( absolute > 0 )), has a relative delay $(( relative > 0 )), the relative delay is less than the delay $(( relative < absolute ))"
}

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;

    -- The delays of one second and more are compared.
    CREATE TABLE r1 (k UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY k
        SETTINGS min_relative_delay_to_measure = 1;
    CREATE TABLE r2 (k UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY k
        SETTINGS min_relative_delay_to_measure = 1;

    -- The first replica is behind: it does not have a part that the second replica has.
    SYSTEM STOP FETCHES r1;
    INSERT INTO r2 VALUES (1);
    SYSTEM SYNC REPLICA r1 PULL;
"

wait_for_absolute_delay r1 2

echo 'One replica is behind'
print_delays r1
print_delays r2

$CLICKHOUSE_CLIENT -q "
    -- Now the second replica is behind as well, for a shorter time: it does not have a newer part that the first replica has.
    SYSTEM STOP FETCHES r2;
    INSERT INTO r1 VALUES (2);
    SYSTEM SYNC REPLICA r2 PULL;
"

wait_for_absolute_delay r2 1

# A replica reports its delay when it synchronizes with Keeper.
$CLICKHOUSE_CLIENT -q "
    SYSTEM SYNC REPLICA r1 PULL;
    SYSTEM SYNC REPLICA r2 PULL;
"

echo 'Both replicas are behind, the first one for a longer time'
print_delays r1
print_delays r2

$CLICKHOUSE_CLIENT -q "
    -- The first replica catches up and reports it, and the second replica is still behind.
    SYSTEM START FETCHES r1;
    SYSTEM SYNC REPLICA r1;
    SYSTEM SYNC REPLICA r1 PULL;
"

echo 'The second replica is behind'
print_delays r1
print_delays r2

$CLICKHOUSE_CLIENT -q "
    SYSTEM START FETCHES r2;
    SYSTEM SYNC REPLICA r2;

    SELECT 'rows', (SELECT count() FROM r1), (SELECT count() FROM r2);

    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;
"
