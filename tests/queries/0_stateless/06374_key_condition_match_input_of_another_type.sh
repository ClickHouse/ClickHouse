#!/usr/bin/env bash
# Tags: no-fasttest, no-msan

# A data lake makes the partition key with the types of its schema, and the query can read the partition column with
# another type. The key column must still match the column of the query by its name (`analyze_index_match_key_by_structure`).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DELTA="$CUR_DIR/data_delta_lake/kernel_data/cdf-table-partitioned"

for schema in "" ", 'Parquet', 'id Nullable(Int64), text Nullable(String), part Nullable(Int32)'"
do
    # The partition pruner uses the global context, so the setting is not in the query.
    $CLICKHOUSE_LOCAL --send_logs_level test --analyze_index_match_key_by_structure 1 -q "
        SELECT count() FROM deltaLakeLocal('$DELTA'$schema) WHERE part = 0
        SETTINGS delta_lake_enable_engine_predicate = 0" 2>&1 \
        | grep -cF 'according to partition pruning'
done
