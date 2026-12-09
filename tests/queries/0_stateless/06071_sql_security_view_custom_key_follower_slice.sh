#!/usr/bin/env bash

# One parallel replicas follower (a secondary query) reads a `SQL SECURITY DEFINER` view. The invoker's custom key is never evaluated
# in the body; the body keeps its `sampling_key` slice only when the follower also reads in `sampling_key` mode.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

definer="definer06071_${CLICKHOUSE_DATABASE}_$RANDOM"
pinned="pinned06071_${CLICKHOUSE_DATABASE}_$RANDOM"
reader="reader06071_${CLICKHOUSE_DATABASE}_$RANDOM"
db=${CLICKHOUSE_DATABASE}

${CLICKHOUSE_CLIENT} <<EOF
DROP USER IF EXISTS $definer, $pinned, $reader;
CREATE TABLE $db.t (id UInt64) ENGINE = MergeTree ORDER BY intHash32(id) SAMPLE BY intHash32(id);
INSERT INTO $db.t SELECT number FROM numbers(100);
CREATE USER $definer;
CREATE USER $pinned SETTINGS parallel_replicas_mode = 'sampling_key' CONST;
CREATE USER $reader SETTINGS parallel_replicas_custom_key = 'id';
GRANT SELECT ON $db.* TO $definer, $pinned, $reader;
CREATE VIEW $db.v DEFINER = $definer SQL SECURITY DEFINER AS SELECT id FROM $db.t;
CREATE VIEW $db.v_pinned DEFINER = $pinned SQL SECURITY DEFINER AS SELECT id FROM $db.t;
EOF

sk="enable_parallel_replicas = 1, max_parallel_replicas = 2, parallel_replicas_mode = 'sampling_key', parallel_replicas_count = 2, parallel_replica_offset = 1, serialize_query_plan = 0, optimize_trivial_count_query = 0"
ck="enable_parallel_replicas = 1, max_parallel_replicas = 2, parallel_replicas_mode = 'custom_key_sampling', parallel_replicas_custom_key = 'id', parallel_replicas_count = 2, parallel_replica_offset = 1, serialize_query_plan = 0, optimize_trivial_count_query = 0, parallel_replicas_for_non_replicated_merge_tree = 0"

echo "sampling_key follower"
${CLICKHOUSE_CLIENT} --query_kind secondary_query -q "SELECT count(), sum(id) FROM $db.t SETTINGS $sk"
${CLICKHOUSE_CLIENT} --query_kind secondary_query -q "SELECT count(), sum(id) FROM $db.v SETTINGS $sk, parallel_replicas_custom_key = 'id'"
${CLICKHOUSE_CLIENT} --user "$reader" --query_kind secondary_query -q "SELECT count(), sum(id) FROM $db.v SETTINGS $sk"
echo "custom_key_sampling follower"
${CLICKHOUSE_CLIENT} --query_kind secondary_query -q "SELECT count(), sum(id) FROM $db.t SETTINGS $ck"
${CLICKHOUSE_CLIENT} --query_kind secondary_query -q "SELECT count(), sum(id) FROM $db.v_pinned SETTINGS $ck"

${CLICKHOUSE_CLIENT} -q "DROP VIEW $db.v SYNC; DROP VIEW $db.v_pinned SYNC; DROP TABLE $db.t; DROP USER $definer, $pinned, $reader"
