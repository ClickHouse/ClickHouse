#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-random-detach
# Tag no-random-detach: the test races DROP and DETACH against an INSERT in flight, and a random DETACH/ATTACH of the
#   table changes how the INSERT ends
# Tag no-fasttest: Kafka is not available in fast tests
# Tag no-replicated-database: named collections created by SQL are not replicated

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The stress test fuzzes every query: a fuzzed `DETACH ... ON CLUSTER` copy can run late, after the `ATTACH`, and leave a table detached.
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --ast_fuzzer_any_query=0"

# An INSERT into a Kafka table must fail, not succeed with rows missing, when DROP or DETACH stops it.

name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
# Nothing listens on port 1, so the messages of an INSERT wait for the broker until they time out.
broker="127.0.0.1:1"

cleanup()
{
    local exit_code=$?

    trap - EXIT INT TERM
    set +e

    # A kill between DETACH and ATTACH leaves ${name}_detach detached, which DROP TABLE IF EXISTS skips and DROP NAMED COLLECTION
    # does not see. So it is attached back, and its collection kept if that fails.
    local keep_collection=0
    $CLICKHOUSE_CLIENT -q "ATTACH TABLE IF NOT EXISTS ${name}_detach; DROP TABLE IF EXISTS ${name}_detach" 2>/dev/null || keep_collection=1
    for table in drop keeper down; do
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${name}_${table}" 2>/dev/null
    done
    [ "$keep_collection" = 0 ] && $CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION IF EXISTS ${name}" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION IF EXISTS ${name}_down" 2>/dev/null

    exit $exit_code
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Each message is a batch of its own, so message 1 waits for the broker while the INSERT still produces.
$CLICKHOUSE_CLIENT -q "
    CREATE NAMED COLLECTION ${name} AS
        kafka_broker_list = '${broker}', kafka_topic_list = 'topic', kafka_group_name = '${name}', kafka_format = 'JSONEachRow',
        \`kafka.batch_num_messages\` = '1', \`kafka.message_timeout_ms\` = '60000'"

# Both messages are in one batch, so they wait for the broker in the final flush of the INSERT.
$CLICKHOUSE_CLIENT -q "
    CREATE NAMED COLLECTION ${name}_down AS
        kafka_broker_list = '${broker}', kafka_topic_list = 'topic', kafka_group_name = '${name}', kafka_format = 'JSONEachRow',
        \`kafka.message_timeout_ms\` = '60000'"

# $1: case name, $2: statement that shuts the table down, $3: extra CREATE clause, $4: extra client settings for CREATE, $5: named collection
insert_and_shut_down()
{
    local table="${name}_$1"
    local query_id="${name}_$1_insert"

    $CLICKHOUSE_CLIENT $4 -q "CREATE TABLE ${table} (x UInt64) ENGINE = Kafka(${5:-$name}) $3"
    $CLICKHOUSE_CLIENT --query_id "$query_id" -q "INSERT INTO ${table} SETTINGS async_insert = 0 VALUES (1), (2)" > "${CLICKHOUSE_TMP}/${table}.out" 2>&1 &
    for _ in {1..300}; do
        [ "$($CLICKHOUSE_CLIENT -q "SELECT ProfileEvents['KafkaMessagesProduced'] >= 1 FROM system.processes WHERE query_id = '$query_id'")" = 1 ] && break
        sleep 0.1
    done
    $CLICKHOUSE_CLIENT -q "$2 TABLE ${table}"
    wait
    echo "$1: $(grep -m1 -c 'ABORTED' "${CLICKHOUSE_TMP}/${table}.out")"
}

insert_and_shut_down drop DROP
insert_and_shut_down detach DETACH
$CLICKHOUSE_CLIENT -q "ATTACH TABLE ${name}_detach"
insert_and_shut_down keeper DROP "SETTINGS kafka_keeper_path = '/clickhouse/test/${name}', kafka_replica_name = 'r1'" "--allow_kafka_offsets_storage_in_keeper 1"
insert_and_shut_down down DROP "" "" "${name}_down"
