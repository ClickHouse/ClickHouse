#!/usr/bin/env bash

# The Kafka-compatible interface (`kafka_port`):
# - rejects a record batch with more records than it declares, instead of inserting only the declared ones;
# - a consumer at the old end offset of the last block, whose last rows were deleted, gets no records
#   instead of `OFFSET_OUT_OF_RANGE`, which would reset its position.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE topic (value Nullable(String)) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    CREATE TABLE deleted (value Nullable(String)) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    INSERT INTO deleted VALUES ('a'), ('b');
    ALTER TABLE deleted DELETE WHERE _block_offset = 1 SETTINGS mutations_sync = 1;
"

BLOCK_NUMBER=$($CLICKHOUSE_CLIENT -q "SELECT _block_number FROM deleted")

PYTHONPATH="$CUR_DIR/helpers" python3 - "${CLICKHOUSE_HOST}" "${CLICKHOUSE_PORT_KAFKA}" "${CLICKHOUSE_DATABASE}" "${BLOCK_NUMBER}" <<'PYEOF'
import struct
import sys

from kafka_protocol_client import Client, crc32c, record_batch

host, port, database, block_number = sys.argv[1], int(sys.argv[2]), sys.argv[3], int(sys.argv[4])

OFFSET_OUT_OF_RANGE = 1
INVALID_RECORD = 87

with Client(host, port) as client:
    topic = f"{database}.topic"
    # Declare one record, but keep both encoded records; the checksum is fixed.
    batch = bytearray(record_batch([b"a", b"b"]))
    batch[57:61] = struct.pack(">i", 1)
    batch[17:21] = struct.pack(">I", crc32c(bytes(batch[21:])))
    print("more records than declared:", client.produce(topic, 0, bytes(batch)) == INVALID_RECORD)
    print("nothing written:", client.fetch(topic, 0, 0)[2])
    print("valid batch:", client.produce(topic, 0, record_batch([b"c"])))
    print("written:", [record[1] for batch in client.fetch(topic, 0, 0)[2] for record in batch])

    topic = f"{database}.deleted"
    start = block_number << 24
    error, high_watermark, batches, _ = client.fetch(topic, 0, start + 2)
    print("at the old end offset:", error, high_watermark - start, batches)
    print("in the next block:", client.fetch(topic, 0, (block_number + 1) << 24)[0])
    print("after the next block:", client.fetch(topic, 0, ((block_number + 1) << 24) + 1)[0] == OFFSET_OUT_OF_RANGE)
    print("from the start:", [record[1] for batch in client.fetch(topic, 0, 0)[2] for record in batch])
PYEOF
