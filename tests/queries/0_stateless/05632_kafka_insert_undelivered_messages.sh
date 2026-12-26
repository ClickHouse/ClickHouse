#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-async-insert, no-random-detach
# Tag no-fasttest: Kafka is not available in fast tests
# Tag no-replicated-database: named collections created by SQL are not replicated
# Tag no-async-insert: the KILL case needs the INSERT itself to run the producer
# Tag no-random-detach: the KILL case runs the INSERT in a background client while the polling queries reattach its table

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An INSERT into a Kafka table must fail when its messages are not delivered, and must be killable while it waits.

name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
missing_topic=$(echo "${name}_missing" | tr '_' '-')
insert_id="${name}_insert"
select_error_id="${name}_select_error"
timeout_id="${name}_timeout"

cleanup()
{
    local exit_code=$?

    trap - EXIT INT TERM
    set +e

    for table in missing_topic no_broker no_broker_keeper small_batches select_error kill; do
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${name}_${table}" 2>/dev/null
    done
    for collection in missing_topic no_broker small_batches select_error kill; do
        $CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION IF EXISTS ${name}_${collection}" 2>/dev/null
    done

    exit $exit_code
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# The CI broker on 127.0.0.1:9092 does not create topics automatically.
$CLICKHOUSE_CLIENT -q "
    CREATE NAMED COLLECTION ${name}_missing_topic AS
        kafka_broker_list = '127.0.0.1:9092', kafka_topic_list = '${missing_topic}', kafka_group_name = '${name}', kafka_format = 'JSONEachRow',
        \`kafka.allow_auto_create_topics\` = 'false', \`kafka.topic_metadata_propagation_max_ms\` = '1000', \`kafka.message_timeout_ms\` = '30000';
    CREATE NAMED COLLECTION ${name}_no_broker AS
        kafka_broker_list = '127.0.0.1:1', kafka_topic_list = 'topic', kafka_group_name = '${name}', kafka_format = 'JSONEachRow',
        \`kafka.message_timeout_ms\` = '1000';
    CREATE NAMED COLLECTION ${name}_small_batches AS
        kafka_broker_list = '127.0.0.1:1', kafka_topic_list = 'topic', kafka_group_name = '${name}', kafka_format = 'JSONEachRow',
        \`kafka.message_timeout_ms\` = '1000', \`kafka.batch_num_messages\` = '1';
    CREATE NAMED COLLECTION ${name}_select_error AS
        kafka_broker_list = '127.0.0.1:1', kafka_topic_list = 'topic', kafka_group_name = '${name}', kafka_format = 'JSONEachRow',
        \`kafka.linger_ms\` = '60000';
    CREATE NAMED COLLECTION ${name}_kill AS
        kafka_broker_list = '127.0.0.1:1', kafka_topic_list = 'topic', kafka_group_name = '${name}', kafka_format = 'JSONEachRow',
        \`kafka.message_timeout_ms\` = '120000', \`kafka.linger_ms\` = '60000';
    CREATE TABLE ${name}_missing_topic (x UInt64) ENGINE = Kafka(${name}_missing_topic);
    CREATE TABLE ${name}_no_broker (x UInt64) ENGINE = Kafka(${name}_no_broker);
    CREATE TABLE ${name}_small_batches (x UInt64) ENGINE = Kafka(${name}_small_batches);
    CREATE TABLE ${name}_select_error (x UInt64) ENGINE = Kafka(${name}_select_error);
    CREATE TABLE ${name}_kill (x UInt64) ENGINE = Kafka(${name}_kill);"
$CLICKHOUSE_CLIENT --allow_kafka_offsets_storage_in_keeper 1 -q "
    CREATE TABLE ${name}_no_broker_keeper (x UInt64) ENGINE = Kafka(${name}_no_broker)
        SETTINGS kafka_keeper_path = '/clickhouse/test/${name}', kafka_replica_name = 'r1'"

# The messages wait for the topic and for the broker for as long as the timeouts allow, and then the INSERT fails.
echo "missing topic: $($CLICKHOUSE_CLIENT -q "INSERT INTO ${name}_missing_topic VALUES (1)" 2>&1 | grep -m1 -c "Failed to deliver messages to Kafka topic '${missing_topic}': Cannot deliver 1 record(s): topic '${missing_topic}' does not exist.*UNKNOWN_TOPIC_OR_PARTITION")"
echo "no broker: $($CLICKHOUSE_CLIENT -q "INSERT INTO ${name}_no_broker VALUES (1)" 2>&1 | grep -m1 -c "Failed to deliver messages to Kafka topic 'topic': Cannot deliver 1 record(s) to topic 'topic' in 1000 ms: Cannot connect to 127.0.0.1:1")"
echo "no broker, offsets in Keeper: $($CLICKHOUSE_CLIENT -q "INSERT INTO ${name}_no_broker_keeper VALUES (1)" 2>&1 | grep -m1 -c "Failed to deliver messages to Kafka topic 'topic': Cannot deliver 1 record(s) to topic 'topic' in 1000 ms: Cannot connect to 127.0.0.1:1")"
# Each message is a batch of its own, so the failure of message 1 is seen while the INSERT still produces, and the INSERT stops there.
echo "small batches: $($CLICKHOUSE_CLIENT -q "INSERT INTO ${name}_small_batches SELECT number FROM numbers(5)" 2>&1 | grep -m1 -c "Failed to deliver messages to Kafka topic 'topic': Cannot deliver 1 record(s) to topic 'topic' in 1000 ms: Cannot connect to 127.0.0.1:1")"
# Whether the INSERT took less than 60 s on the server. The client's own start does not count, and 60 s is half of the shortest
# message timeout (120 s) that an INSERT which waits for its messages would wait out.
within_60_s()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM FLUSH LOGS query_log;
        SELECT query_duration_ms < 60000 FROM system.query_log
        WHERE current_database = currentDatabase() AND event_date >= yesterday() AND query_id = '$1' AND type = 'ExceptionWhileProcessing'"
}

# The rows produced before the error of the SELECT wait in a batch. The INSERT reports the error at once, without waiting the default
# 300 s message timeout for them.
select_out=$($CLICKHOUSE_CLIENT --query_id "$select_error_id" -q "INSERT INTO ${name}_select_error SELECT throwIf(number = 3) FROM numbers(10) SETTINGS max_block_size = 1" 2>&1)
echo "select error: $(grep -m1 -c FUNCTION_THROW_IF_VALUE_IS_NON_ZERO <<< "$select_out"), within 60 s: $(within_60_s "$select_error_id")"

# The messages wait for the broker in the final flush: with a `linger.ms` of a minute both of them stay in a batch until then,
# however slow the server is. With the default 5 ms, a server that spends longer than that on the first message sends it alone,
# waits for the broker with it, and does not produce the second one. The message timeout only limits the test when the INSERT
# is not killed: it is long, so that the INSERT does not end by itself before the KILL.
$CLICKHOUSE_CLIENT --query_id "$insert_id" -q "INSERT INTO ${name}_kill VALUES (1), (2)" > "${CLICKHOUSE_TMP}/${name}_kill.out" 2>&1 &
for _ in {1..300}; do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT ProfileEvents['KafkaMessagesProduced'] FROM system.processes WHERE query_id = '$insert_id'")" = 2 ] && break
    sleep 0.1
done
$CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id = '$insert_id' ASYNC FORMAT Null"
for _ in {1..150}; do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE query_id = '$insert_id'")" = 0 ] && break
    sleep 0.1
done
echo "killed: $($CLICKHOUSE_CLIENT -q "SELECT count() = 0 FROM system.processes WHERE query_id = '$insert_id'")"
wait
echo "cancelled: $(grep -m1 -c QUERY_WAS_CANCELLED "${CLICKHOUSE_TMP}/${name}_kill.out")"

# The INSERT waits in the final flush as well.
timeout_out=$($CLICKHOUSE_CLIENT --query_id "$timeout_id" --max_execution_time 1 --timeout_overflow_mode throw -q "INSERT INTO ${name}_kill VALUES (1)" 2>&1)
echo "timeout: $(grep -m1 -c TIMEOUT_EXCEEDED <<< "$timeout_out"), within 60 s: $(within_60_s "$timeout_id")"
