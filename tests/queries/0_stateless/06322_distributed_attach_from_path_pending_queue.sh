#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: a Replicated database enqueues the query before the path is resolved against
# `user_files`, and the DDL worker then rejects the path as outside of `user_files`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `ATTACH TABLE ... FROM '<dir>'` of a `Distributed` table whose directory still has queued files.
# The table creates its async insert queues from the source directory before the data is moved
# to the table's own path, so the queues must be recreated from the new location afterwards:
# otherwise they keep pointing at the files in `user_files`, which are gone, and the rows are never sent.

staged_dir="${CLICKHOUSE_TEST_UNIQUE_NAME}_spool"

$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE spool (x UInt32) ENGINE = Distributed(test_shard_localhost, currentDatabase(), target) SETTINGS flush_on_detach = 0;
    SYSTEM STOP DISTRIBUTED SENDS spool;
    INSERT INTO spool SETTINGS prefer_localhost_replica = 0, distributed_foreground_insert = 0 VALUES (42);
"

data_path=$($CLICKHOUSE_CLIENT -q "SELECT data_paths[1] FROM system.tables WHERE database = currentDatabase() AND name = 'spool'")
cp -a "$data_path" "${USER_FILES_PATH}/${staged_dir}"
$CLICKHOUSE_CLIENT -q "DROP TABLE spool SYNC"

$CLICKHOUSE_CLIENT -m -q "
    ATTACH TABLE recovered FROM '${staged_dir}/' (x UInt32) ENGINE = Distributed(test_shard_localhost, currentDatabase(), target) SETTINGS flush_on_detach = 0;
    SYSTEM STOP DISTRIBUTED SENDS recovered;
    SELECT data_files FROM system.distribution_queue WHERE database = currentDatabase() AND table = 'recovered';
    CREATE TABLE target (x UInt32) ENGINE = Memory;
    SYSTEM FLUSH DISTRIBUTED recovered;
    SELECT * FROM target;
    SELECT data_files, broken_data_files FROM system.distribution_queue WHERE database = currentDatabase() AND table = 'recovered';
    DROP TABLE recovered;
    DROP TABLE target;
"

rm -rf "${USER_FILES_PATH:?}/${staged_dir}"
