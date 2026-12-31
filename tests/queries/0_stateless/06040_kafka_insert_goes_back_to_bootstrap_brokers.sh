#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: Kafka is not available in fast tests
# Tag no-replicated-database: named collections created by SQL are not replicated

# All the brokers that a client knows can go away at once: the only broker of a cluster is started again under
# another name, or all the brokers of a cluster get other addresses. Nothing answers at the addresses that
# the client has learned from the metadata, and the only way to find the cluster again is the list of brokers of
# the configuration, where the client has started (`metadata.recovery.strategy` of librdkafka, `rebootstrap` by
# default). An `INSERT` must not send its messages to the old address until they are too old.
#
# The brokers of the test are fake, see helpers/fake_kafka_brokers.py: the broker A takes the first message and
# disappears, and from that moment the only broker of the cluster is at the address of B. Both A and B are
# in the list of brokers of the table.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
WORK_DIR="${CLICKHOUSE_TMP}/${name}"
mkdir -p "$WORK_DIR"

BROKERS_PID=
cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${name}_kafka" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION IF EXISTS ${name}_collection" 2>/dev/null
    [ -n "$BROKERS_PID" ] && kill "$BROKERS_PID" 2>/dev/null
    wait 2>/dev/null
    rm -rf "$WORK_DIR"
}
trap cleanup EXIT

: > "$WORK_DIR/brokers.log"
python3 "$CUR_DIR"/helpers/fake_kafka_brokers.py --port-file "$WORK_DIR/ports" --log "$WORK_DIR/brokers.log" --topic "$name" --after-move close &
BROKERS_PID=$!
for _ in $(seq 1 300); do
    [ -s "$WORK_DIR/ports" ] && break
    sleep 0.1
done
mapfile -t PORTS < "$WORK_DIR/ports"

# One message in a batch and one batch on the wire at a time, so that the broker A acknowledges exactly one
# message. The messages can wait for long: the test does not depend on how fast the producer finds the broker B.
$CLICKHOUSE_CLIENT -q "
    CREATE NAMED COLLECTION ${name}_collection AS
        kafka_broker_list = '127.0.0.1:${PORTS[0]},127.0.0.1:${PORTS[1]}',
        kafka_topic_list = '$name',
        kafka_group_name = '${name}_group',
        kafka_format = 'JSONEachRow',
        \`kafka.batch_num_messages\` = '1',
        \`kafka.max_in_flight_requests_per_connection\` = '1',
        \`kafka.retry_backoff_ms\` = '100',
        \`kafka.message_timeout_ms\` = '60000';

    CREATE TABLE ${name}_kafka (v UInt64) ENGINE = Kafka(${name}_collection);
"

$CLICKHOUSE_CLIENT -q "INSERT INTO ${name}_kafka SELECT number FROM numbers(5)" 2>&1 | grep -o -m1 "Cannot deliver"

# The messages that each of the brokers has acknowledged.
for broker in A B; do
    echo "$broker: $(awk -v broker="$broker" '$1 == broker && $3 == "acknowledged" { n += $2 } END { print n + 0 }' "$WORK_DIR/brokers.log")"
done
