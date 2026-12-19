#!/usr/bin/env bash

# The Kafka-compatible interface (`kafka_port`) fences the previous epoch of an idempotent producer after `InitProducerId`
# bumps it: a delayed batch of the previous epoch is rejected with `INVALID_PRODUCER_EPOCH`, so it does not insert the records
# that the producer retries in the new epoch (with other sequence numbers, so another deduplication token).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE topic (value Nullable(String)) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, non_replicated_deduplication_window = 100;
"

PYTHONPATH="$CUR_DIR/helpers" python3 - "${CLICKHOUSE_HOST}" "${CLICKHOUSE_PORT_KAFKA}" "${CLICKHOUSE_DATABASE}" <<'PYEOF'
import sys

from kafka_protocol_client import Client, record_batch

host, port, database = sys.argv[1], int(sys.argv[2]), sys.argv[3]

INVALID_PRODUCER_EPOCH = 47

with Client(host, port) as client:
    topic = f"{database}.topic"
    error, producer_id, epoch = client.init_producer_id()
    print("new producer:", error, epoch)

    print("epoch 0:", client.produce(topic, 0, record_batch([b"a"], producer=(producer_id, 0, 0))))
    print("retry in epoch 0 is deduplicated:", client.produce(topic, 0, record_batch([b"a"], producer=(producer_id, 0, 0))))

    error, same_id, epoch = client.init_producer_id(producer_id, 0)
    print("bump:", error, same_id == producer_id, epoch)
    error, same_id, epoch = client.init_producer_id(producer_id, 0)
    print("retried bump:", error, same_id == producer_id, epoch)

    print("retry in epoch 1:", client.produce(topic, 0, record_batch([b"b"], producer=(producer_id, 1, 0))))
    print("delayed epoch 0 is fenced:", client.produce(topic, 0, record_batch([b"c"], producer=(producer_id, 0, 1))) == INVALID_PRODUCER_EPOCH)

    error, _, _ = client.init_producer_id(producer_id, 1)
    print("bump to 2:", error)
    error, _, _ = client.init_producer_id(producer_id, 0)
    print("stale bump is fenced:", error == INVALID_PRODUCER_EPOCH)
    print("epoch 1 is fenced:", client.produce(topic, 0, record_batch([b"d"], producer=(producer_id, 1, 1))) == INVALID_PRODUCER_EPOCH)
    print("epoch 2:", client.produce(topic, 0, record_batch([b"e"], producer=(producer_id, 2, 0))))

    print("written:", [record[1] for batch in client.fetch(topic, 0, 0)[2] for record in batch])
PYEOF
