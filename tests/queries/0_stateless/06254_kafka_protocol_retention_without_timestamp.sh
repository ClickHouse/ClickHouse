#!/usr/bin/env bash

# The Kafka-compatible interface (`kafka_port`): in a topic created with `retention.ms`, a record without
# a timestamp (-1) is retained for `retention.ms` from the time it was written, rather than deleted by the first `TTL` merge.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PYTHONPATH="$CUR_DIR/helpers" python3 - "${CLICKHOUSE_HOST}" "${CLICKHOUSE_PORT_KAFKA}" "${CLICKHOUSE_DATABASE}" <<'PYEOF'
import sys

from kafka_protocol_client import Client, record_batch

host, port, database = sys.argv[1], int(sys.argv[2]), sys.argv[3]

with Client(host, port) as client:
    print("create:", client.create_topic(f"{database}.retained", configs={"retention.ms": "3600000"})[0])
    print("create without retention:", client.create_topic(f"{database}.kept")[0])
    print("without a timestamp:", client.produce(f"{database}.retained", 0, record_batch([b"a"], base_timestamp=-1)))
    print("with an old timestamp:", client.produce(f"{database}.retained", 0, record_batch([b"b"], base_timestamp=1000000)))
PYEOF

$CLICKHOUSE_CLIENT -q "
    OPTIMIZE TABLE retained FINAL;
    SELECT value, toUnixTimestamp64Milli(timestamp), append_time > now() - INTERVAL 1 DAY FROM retained ORDER BY value;
    SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 'kept' AND name = 'append_time';
"
