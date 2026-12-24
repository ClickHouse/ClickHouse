#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Kafka is not available in fast tests

# What a broker answers takes more memory in the client than it takes on the wire: a broker of a `Metadata`
# response is 21 bytes of the response here, and three times as much in the array that the client reads it
# into. A response far below the largest one that a client takes (`receive.message.max.bytes`, 100 MB by default)
# can so take more memory than the query may use. The arrays of what a broker answers are refused by the limit
# of the memory of the query while they grow: without it they would only be counted, and a broker could make
# the server use any amount of memory.
#
# The brokers of the test are fake, see helpers/fake_kafka_brokers.py. Their `Metadata` response lists the only
# broker of the cluster a million times: 21 MB of the response, and 72 MB of the array.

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
    [ -n "$BROKERS_PID" ] && kill "$BROKERS_PID" 2>/dev/null
    wait 2>/dev/null
    rm -rf "$WORK_DIR"
}
trap cleanup EXIT

: > "$WORK_DIR/brokers.log"
python3 "$CUR_DIR"/helpers/fake_kafka_brokers.py --port-file "$WORK_DIR/ports" --log "$WORK_DIR/brokers.log" --topic "$name" \
    --metadata-brokers 1000000 &
BROKERS_PID=$!
for _ in $(seq 1 300); do
    [ -s "$WORK_DIR/ports" ] && break
    sleep 0.1
done
mapfile -t PORTS < "$WORK_DIR/ports"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE ${name}_kafka (v UInt64) ENGINE = Kafka
    SETTINGS kafka_broker_list = '127.0.0.1:${PORTS[0]}', kafka_topic_list = '$name', kafka_group_name = '${name}_group',
        kafka_format = 'JSONEachRow';
"

# The messages that the brokers have acknowledged.
acknowledged()
{
    awk '$3 == "acknowledged" { n += $2 } END { print n + 0 }' "$WORK_DIR/brokers.log"
}

echo "--- A limit that the response fits into, and its brokers do not ---"
$CLICKHOUSE_CLIENT --max_memory_usage 50331648 -q "INSERT INTO ${name}_kafka VALUES (1)" 2>&1 | grep -o -m1 "MEMORY_LIMIT_EXCEEDED"
echo "acknowledged: $(acknowledged)"

echo "--- With the memory for them ---"
$CLICKHOUSE_CLIENT --max_memory_usage 1073741824 -q "INSERT INTO ${name}_kafka VALUES (2)"
echo "acknowledged: $(acknowledged)"
