#!/usr/bin/env bash
# Tags: no-replicated-database, no-shared-merge-tree, no-object-storage
# Tag no-object-storage: the part is copied and broken directly in the data directory

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An unexpected part that fails to load is detached as `broken-on-start` and must not be detached again as `ignored`.

${CLICKHOUSE_CLIENT} --query "
    DROP TABLE IF EXISTS t_06203 SYNC;
    CREATE TABLE t_06203 (d Date, v UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_06203', 'r1')
    PARTITION BY d ORDER BY v;
    INSERT INTO t_06203 SELECT '2026-12-15', number FROM numbers(1000);
"

data_path=$(${CLICKHOUSE_CLIENT} --query "SELECT data_paths[1] FROM system.tables WHERE database = currentDatabase() AND name = 't_06203'")

${CLICKHOUSE_CLIENT} --query "DETACH TABLE t_06203 SYNC"
# A part that Keeper does not know.
cp -r "${data_path}/20261215_0_0_0" "${data_path}/20261215_1_1_0"
rm "${data_path}/20261215_1_1_0/count.txt"
${CLICKHOUSE_CLIENT} --query "ATTACH TABLE t_06203"

${CLICKHOUSE_CLIENT} --query "
    SELECT name, reason, partition_id, min_block_number FROM system.detached_parts
    WHERE database = currentDatabase() AND table = 't_06203';
    SELECT count() FROM t_06203;
    DROP TABLE t_06203 SYNC;
"
