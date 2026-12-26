#!/usr/bin/env bash

# The Kafka-compatible interface (`kafka_port`) rejects a `Produce` request with more than one record batch in a partition,
# as Kafka does since the version 3 of the request, so a failed request does not leave an earlier batch written.
# A table with a partition that is not a valid Kafka partition (e.g. a negative one) is not a Kafka topic.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE topic (value Nullable(String)) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    CREATE TABLE negative (partition Int32, value Nullable(String)) ENGINE = MergeTree PARTITION BY partition ORDER BY tuple()
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    INSERT INTO negative VALUES (-1, 'x');
"

PYTHONPATH="$CUR_DIR/helpers" python3 - "${CLICKHOUSE_HOST}" "${CLICKHOUSE_PORT_KAFKA}" "${CLICKHOUSE_DATABASE}" <<'PYEOF'
import sys

from kafka_protocol_client import Client, record_batch

host, port, database = sys.argv[1], int(sys.argv[2]), sys.argv[3]

INVALID_TOPIC_EXCEPTION = 17
INVALID_RECORD = 87

with Client(host, port) as client:
    topic = f"{database}.topic"
    print("two batches:", client.produce(topic, 0, record_batch([b"a"]) + record_batch([b"b"])) == INVALID_RECORD)
    print("nothing written:", client.fetch(topic, 0, 0)[2])
    print("one batch:", client.produce(topic, 0, record_batch([b"c"])))
    print("written:", [record[1] for batch in client.fetch(topic, 0, 0)[2] for record in batch])
    print("negative partition:", client.fetch(f"{database}.negative", 0, 0)[0] == INVALID_TOPIC_EXCEPTION)
PYEOF
