#!/usr/bin/env bash
# Tags: no-shared-merge-tree
# no-shared-merge-tree: uses DETACH PARTITION / ATTACH PARTITION

# A granule of a `set` index whose row count is damaged is corrupted data, not a logical error of the allocator.
# Not a `.sql` test: the client prints CORRUPTED_DATA to stderr even when a `serverError` hint expects it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The detached part keeps the files of the old index (#122282). Its granule is one UInt64 with the bits of the tokens 'f' (2^62)
# and 'd' (2^6): these bytes are the same in both byte orders.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS t;
    CREATE TABLE t (id UInt64, s String, v Nullable(UInt8), INDEX i s TYPE tokenbf_v1(8, 1, 0) GRANULARITY 1)
    ENGINE = MergeTree ORDER BY id;
    INSERT INTO t VALUES (1, 'f d', 1);

    ALTER TABLE t DETACH PARTITION tuple();
    ALTER TABLE t DROP INDEX i;
    ALTER TABLE t ADD INDEX i v TYPE set(10) GRANULARITY 1;
    ALTER TABLE t ATTACH PARTITION tuple();
"

for bulk in 0 1
do
    $CLICKHOUSE_CLIENT -q "
        SELECT count() FROM t WHERE v = 1
        SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 0, use_skip_indexes_for_disjunctions = 0,
            use_query_condition_cache = 0, secondary_indices_enable_bulk_filtering = ${bulk}
    " 2>&1 | grep -o -m1 'CORRUPTED_DATA'
done

$CLICKHOUSE_CLIENT -q "SELECT count() FROM t WHERE v = 1 SETTINGS use_skip_indexes = 0"

$CLICKHOUSE_CLIENT -q "DROP TABLE t"
