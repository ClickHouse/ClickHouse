#!/usr/bin/env bash
# Tags: no-fasttest, zookeeper
# Tag no-fasttest: the `Kafka`, `RabbitMQ` and `NATS` engines are not built in the fast test
# Tag zookeeper: one of the `Kafka` tables keeps its offsets in Keeper

# The `CHECK` constraints of a message queue table are enforced on `INSERT`.
# No broker is needed: nothing listens on port 1, and the constraint is checked before anything is sent.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

$CLICKHOUSE_CLIENT --allow_kafka_offsets_storage_in_keeper 1 -q "
    CREATE TABLE kafka_brokers (x Int32, CONSTRAINT positive CHECK x > 0) ENGINE = Kafka
    SETTINGS kafka_broker_list = '127.0.0.1:1', kafka_topic_list = 't', kafka_group_name = 'g', kafka_format = 'JSONEachRow';

    CREATE TABLE kafka_keeper (x Int32, CONSTRAINT positive CHECK x > 0) ENGINE = Kafka
    SETTINGS kafka_broker_list = '127.0.0.1:1', kafka_topic_list = 't', kafka_group_name = 'g', kafka_format = 'JSONEachRow',
        kafka_keeper_path = '/clickhouse/{database}/kafka_keeper', kafka_replica_name = 'r1';"

for table in kafka_brokers kafka_keeper; do
    echo "$table"
    $CLICKHOUSE_CLIENT -q "SELECT name, expression FROM system.constraints WHERE database = currentDatabase() AND table = '$table'"
    # Without the check the `INSERT` waits for the broker, so it is limited in time.
    timeout 20 $CLICKHOUSE_CLIENT -q "INSERT INTO $table SELECT toInt32(-1)" 2>&1 | grep -o -m1 'VIOLATED_CONSTRAINT'
done

$CLICKHOUSE_CLIENT -q "
    DROP TABLE kafka_brokers;
    DROP TABLE kafka_keeper;"

# A full-definition `ATTACH` of a `RabbitMQ` or a `NATS` table does not need the broker.
echo "rabbitmq"
$CLICKHOUSE_LOCAL -q "
    ATTACH TABLE t UUID '00000000-0000-0000-0000-000000000001' (x Int32, CONSTRAINT positive CHECK x > 0) ENGINE = RabbitMQ
    SETTINGS rabbitmq_host_port = '127.0.0.1:1', rabbitmq_username = 'u', rabbitmq_password = 'p',
        rabbitmq_exchange_name = 'e', rabbitmq_format = 'JSONEachRow';
    SELECT name, expression FROM system.constraints WHERE table = 't';
    EXPLAIN PIPELINE INSERT INTO t SELECT toInt32(-1);" 2>&1 | grep -o -E '^positive.*|CheckConstraintsTransform|Exception.*'

# Building the pipeline of an `INSERT` into a `NATS` table connects to the broker, so check only the metadata.
echo "nats"
$CLICKHOUSE_LOCAL -q "
    ATTACH TABLE t UUID '00000000-0000-0000-0000-000000000002' (x Int32, CONSTRAINT positive CHECK x > 0) ENGINE = NATS
    SETTINGS nats_url = '127.0.0.1:1', nats_subjects = 's', nats_format = 'JSONEachRow',
        nats_startup_connect_tries = 1, nats_reconnect_wait = 1;
    SELECT name, expression FROM system.constraints WHERE table = 't';" 2>&1
