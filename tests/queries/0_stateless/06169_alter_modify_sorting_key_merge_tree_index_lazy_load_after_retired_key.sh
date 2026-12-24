#!/usr/bin/env bash
# Tags: no-shared-merge-tree
# no-shared-merge-tree: the engine does not support ALTER TABLE ... MODIFY ORDER BY to arbitrary keys yet

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `mergeTreeIndex` query that loads the primary index of a part only after a concurrent `ALTER` has retired
# the previous key of that (now outdated) part must still read the index with the key of its metadata snapshot,
# not return default values. The query is slowed down so that the ALTERs usually complete while it runs;
# if they do not, the test still passes, it only checks less.

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_index_retired_key"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_index_retired_key (a UInt64, b UInt64, c UInt64)
    ENGINE = MergeTree ORDER BY (a, b)
    SETTINGS primary_key_lazy_load = 1, use_primary_key_cache = 0, old_parts_lifetime = 600"

$CLICKHOUSE_CLIENT -q "SYSTEM STOP MERGES t_index_retired_key"
for i in $(seq 0 39); do echo "INSERT INTO t_index_retired_key VALUES ($i, $((100 + i)), $i);"; done | $CLICKHOUSE_CLIENT
# The indexes of the new parts are in memory, unload them so that the query below loads them.
$CLICKHOUSE_CLIENT -q "SYSTEM UNLOAD PRIMARY KEY t_index_retired_key"

# The values of `b` are 100..139, so zero can only come from the default value.
QUERY_ID="${CLICKHOUSE_DATABASE}_06169_$RANDOM$RANDOM"
$CLICKHOUSE_CLIENT --max_threads 1 --query_id "$QUERY_ID" -q "
    SELECT count() >= 40, countIf(b = 0)
    FROM (SELECT b, sleepEachRow(0.04) FROM mergeTreeIndex(currentDatabase(), t_index_retired_key))" &
PID=$!

# Wait until the query has produced its first rows: then it has captured the parts and the metadata snapshot,
# so the merges started below cannot reduce the number of parts it reads.
while [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE query_id = '$QUERY_ID' AND read_rows > 0") == 0 ]]
do
    kill -0 $PID 2>/dev/null || break
    sleep 0.01
done

$CLICKHOUSE_CLIENT -q "SYSTEM START MERGES t_index_retired_key"
$CLICKHOUSE_CLIENT --allow_experimental_modify_sorting_key 1 -q "ALTER TABLE t_index_retired_key MODIFY PRIMARY KEY a, MODIFY ORDER BY (a, c)"
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE t_index_retired_key FINAL"
# The parts with the previous key are outdated now, so the rename of `b` retires that key.
$CLICKHOUSE_CLIENT -q "ALTER TABLE t_index_retired_key RENAME COLUMN b TO b_old"

wait $PID

$CLICKHOUSE_CLIENT -q "DROP TABLE t_index_retired_key"
