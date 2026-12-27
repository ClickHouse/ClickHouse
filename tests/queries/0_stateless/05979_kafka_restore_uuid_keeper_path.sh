#!/usr/bin/env bash
# Tags: no-fasttest, zookeeper
# no-fasttest: Kafka is not built in the fast test.
# zookeeper: the table keeps its offsets in Keeper.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A Kafka table with `{uuid}` in `kafka_keeper_path` is restored from a backup: RESTORE assigns the UUID of the new table,
# so the macro stays allowed. None of the statements connects to the broker.
trap '${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS src; DROP TABLE IF EXISTS restored"' EXIT
uuid=$(${CLICKHOUSE_CLIENT} -q "SELECT generateUUIDv4()")
# CREATE takes the macro with `ON CLUSTER`, or in a `Replicated` database, which refuses `ON CLUSTER`.
on_cluster="ON CLUSTER test_shard_localhost"
[ "$(${CLICKHOUSE_CLIENT} -q "SELECT engine FROM system.databases WHERE name = currentDatabase()")" = "Replicated" ] && on_cluster=""
${CLICKHOUSE_CLIENT} --send_logs_level=error --database_replicated_allow_explicit_uuid 1 --distributed_ddl_output_mode=none -m -q "
SET allow_kafka_offsets_storage_in_keeper = 1;
CREATE TABLE ${CLICKHOUSE_DATABASE}.src UUID '${uuid}' ${on_cluster} (id UInt64) ENGINE = Kafka
SETTINGS kafka_broker_list = '127.0.0.1:9092', kafka_topic_list = 'topic', kafka_group_name = 'group',
    kafka_format = 'JSONEachRow', kafka_keeper_path = '/clickhouse/${CLICKHOUSE_TEST_UNIQUE_NAME}/{uuid}', kafka_replica_name = 'r1';
BACKUP TABLE src TO Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}') FORMAT Null;
RESTORE TABLE src AS restored FROM Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}') FORMAT Null;
SELECT name, position(create_table_query, '{uuid}') > 0 FROM system.tables WHERE database = currentDatabase() AND name = 'restored';
"
