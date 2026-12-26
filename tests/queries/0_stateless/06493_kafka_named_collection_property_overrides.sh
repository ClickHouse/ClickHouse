#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# no-fasttest: the Kafka engine is not built in fasttest
# no-replicated-database: named collections created by SQL are not replicated

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The `kafka.*` keys in `ENGINE = Kafka(collection, ...)` override the properties of the Kafka client that are stored
# in the named collection. No broker is needed: the properties are logged before the connection.

collection="${CLICKHOUSE_TEST_UNIQUE_NAME}"
locked="${collection}_locked"
user="${collection}_user"
required_keys="kafka_broker_list = '127.0.0.1:1', kafka_topic_list = 'topic', kafka_group_name = 'group', kafka_format = 'JSONEachRow'"
table_settings="SETTINGS kafka_poll_timeout_ms = 100, kafka_flush_interval_ms = 100"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS kafka_table;
        DROP TABLE IF EXISTS kafka_config_table;
        DROP TABLE IF EXISTS kafka_rejected;
        DROP NAMED COLLECTION IF EXISTS ${collection};
        DROP NAMED COLLECTION IF EXISTS ${locked};
        DROP USER IF EXISTS ${user};"
}
trap cleanup EXIT

# Prints the properties of the client that a query creates.
function properties()
{
    $CLICKHOUSE_CLIENT --allow_repeated_settings --send_logs_level=trace -q "$1" 2>&1 \
        | grep -oE '(Consumer|Producer) set property (fetch\.min\.bytes|fetch\.wait\.max\.ms|request\.required\.acks|retry\.backoff\.ms|reconnect\.backoff\.ms|session\.timeout\.ms|heartbeat\.interval\.ms|max\.poll\.interval\.ms|batch\.num\.messages|metadata\.broker\.list):.*' \
        | sort -u
}

# Tries to create a table with an override and prints the error.
function rejected()
{
    local from="$1"
    local key="$2"
    local value="$3"
    local output
    if output=$($CLICKHOUSE_CLIENT "${@:4}" -q "CREATE TABLE kafka_rejected (x UInt64) ENGINE = Kafka(${from}, \`${key}\` = '${value}') ${table_settings}" 2>&1)
    then
        echo "${key}: OK"
        $CLICKHOUSE_CLIENT -q "DROP TABLE kafka_rejected"
    else
        echo "${key}: $(grep -oE "Kafka property .*\(BAD_ARGUMENTS\)|Override not allowed for '[^']*'|ACCESS_DENIED" <<< "$output" | head -1)"
    fi
}

$CLICKHOUSE_CLIENT -q "
    CREATE NAMED COLLECTION ${collection} AS ${required_keys},
        \`kafka.fetch_min_bytes\` = '1',
        \`kafka.fetch_wait_max_ms\` = '101',
        \`kafka.request_required_acks\` = '1',
        \`kafka.kafka_topic.name\` = 'topic',
        \`kafka.kafka_topic.retry_backoff_ms\` = '201',
        \`kafka.kafka_topic.reconnect_backoff_ms\` = '301',
        \`kafka.kafka_topic[1].name\` = 'topic',
        \`kafka.kafka_topic[1].heartbeat_interval_ms\` = '501',
        \`kafka.kafka_topic[1].max_poll_interval_ms\` = '60001',
        \`kafka.producer.batch_num_messages\` = '401',
        \`kafka.producer.message_timeout_ms\` = '1000';
    CREATE NAMED COLLECTION ${locked} AS ${required_keys},
        kafka_sasl_mechanism = 'PLAIN' NOT OVERRIDABLE,
        kafka_compression_codec = 'gzip' NOT OVERRIDABLE;

    CREATE TABLE kafka_table (x UInt64) ENGINE = Kafka(${collection},
        \`kafka.fetch_min_bytes\` = '2',
        \`kafka.acks\` = '0',
        \`kafka[0].kafka_topic.retry_backoff_ms\` = '202',
        \`kafka.kafka_topic[1].heartbeat_interval_ms\` = '502',
        \`kafka.consumer.session_timeout_ms\` = '7000',
        \`kafka.producer.batch_num_messages\` = '402',
        \`kafka.consumer.sasl_password\` = 'the_secret') ${table_settings};

    -- A property that the table does not override is still read from the current state of the collection.
    ALTER NAMED COLLECTION ${collection} SET
        \`kafka.fetch_min_bytes\` = '3', \`kafka.fetch_wait_max_ms\` = '103';

    CREATE TABLE kafka_config_table (x UInt64)
    ENGINE = Kafka(kafka_config_file_paths, \`kafka.fetch_min_bytes\` = '5') ${table_settings};"

echo '--- Effective properties'
# A consumer waits for the assignment of partitions, thus the queries run at the same time.
consumer_log="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME}_consumer"
config_log="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME}_config"
properties "SELECT count() FROM kafka_table SETTINGS stream_like_engine_allow_direct_select = 1" > "$consumer_log" &
properties "SELECT count() FROM kafka_config_table SETTINGS stream_like_engine_allow_direct_select = 1" > "$config_log" &
properties "INSERT INTO kafka_table SELECT 1"
wait
cat "$consumer_log"
echo '--- Effective properties, the collection is defined in the server configuration file'
cat "$config_log"
rm -f "$consumer_log" "$config_log"

echo '--- A secret is hidden'
$CLICKHOUSE_CLIENT -q "SHOW CREATE TABLE kafka_table FORMAT TSVRaw" | grep -oE "\`kafka.consumer.sasl_password\` = '[^']*'"

echo '--- The brokers, the group and the client id have table settings'
rejected "${collection}" 'kafka.bootstrap_servers' '127.0.0.2:1'
rejected "${collection}" 'kafka.consumer.metadata.broker.list' '127.0.0.2:1'
rejected "${collection}" 'kafka.consumer[0]bootstrap_servers' '127.0.0.2:1'
rejected "${collection}" 'kafka.kafka_topic.group_id' 'other'
rejected "${collection}" 'kafka.client_id' 'other'

echo '--- The files of the server'
rejected "${collection}" 'kafka.ssl_key_location' '/etc/passwd'
rejected kafka_config_file_paths 'kafka.ssl_key_location' '/etc/passwd'
rejected kafka_config_file_paths 'kafka[0].consumer.ssl_ca_location' '/etc/passwd'

echo '--- NOT OVERRIDABLE'
rejected "${locked}" 'kafka.sasl_mechanisms' 'SCRAM-SHA-256'
rejected "${locked}" 'kafka.consumer.kafka_topic[0].sasl_mechanism' 'SCRAM-SHA-256'
rejected "${locked}" 'kafka.producer.topic.compression.type' 'none'

echo '--- An override of a stored property needs SHOW NAMED COLLECTIONS SECRETS'
$CLICKHOUSE_CLIENT -q "
    CREATE USER ${user};
    GRANT CREATE TABLE, DROP TABLE, TABLE ENGINE ON *.* TO ${user};
    GRANT NAMED COLLECTION ON ${collection} TO ${user};"
rejected "${collection}" 'kafka.fetch_min_bytes' '4' --user "${user}"
