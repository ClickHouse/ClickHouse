#!/usr/bin/env bash
# Tags: no-fasttest, no-object-storage, no-ordinary-database, no-replicated-database, no-shared-merge-tree
# UNIQUE KEY: a write fsyncs its delete bitmaps and the `checksums.txt` that lists them only if it fsyncs its data files.
# Red if a count is above 0 by default, or 0 with `fsync_after_insert = 1`.
# no-fasttest: a UNIQUE KEY INSERT writes the dense-index SST, which needs RocksDB.
# no-object-storage: the sync counts are a local disk's; object storage syncs no directory.
# no-ordinary-database: a UNIQUE KEY write commits under a transaction, which needs an Atomic database.
# no-replicated-database, no-shared-merge-tree: UNIQUE KEY is plain MergeTree only.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# One block per INSERT, whatever the random settings are: the counts are per part.
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --enable_unique_key 1 --async_insert 0 --max_block_size 65409 --max_insert_threads 1"

# Prints how many more files and directories are fsynced by an INSERT that replaces a key of each of three parts than by
# an INSERT of new keys, and by a DELETE of a key of each of three parts than by a DELETE of a key of one part.
# $1 is `fsync_after_insert`, $2 tells the attempts apart.
measure() {
    $CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS uk_sync SYNC"
    $CLICKHOUSE_CLIENT --query "CREATE TABLE uk_sync (id UInt32, v UInt32) ENGINE = MergeTree ORDER BY id UNIQUE KEY (id)
        SETTINGS merge_selector_algorithm = 'Manual', fsync_after_insert = $1"
    for part in 0 1 2; do
        $CLICKHOUSE_CLIENT --query "INSERT INTO uk_sync SELECT ${part} * 10 + number, 1 FROM numbers(10)"
    done
    $CLICKHOUSE_CLIENT --query_id "${CLICKHOUSE_DATABASE}_$1_$2_insert_new" --query "INSERT INTO uk_sync SELECT 100 + number, 2 FROM numbers(3)"
    $CLICKHOUSE_CLIENT --query_id "${CLICKHOUSE_DATABASE}_$1_$2_insert_replace" --query "INSERT INTO uk_sync SELECT 1 + 10 * number, 2 FROM numbers(3)"
    $CLICKHOUSE_CLIENT --query_id "${CLICKHOUSE_DATABASE}_$1_$2_delete_one" --query "DELETE FROM uk_sync WHERE id = 2"
    $CLICKHOUSE_CLIENT --query_id "${CLICKHOUSE_DATABASE}_$1_$2_delete_three" --query "DELETE FROM uk_sync WHERE id IN (3, 13, 23)"

    $CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log"
    $CLICKHOUSE_CLIENT --query "
        SELECT 'insert', sumIf(f, s = 'insert_replace') - sumIf(f, s = 'insert_new'), sumIf(d, s = 'insert_replace') - sumIf(d, s = 'insert_new'),
            'delete', sumIf(f, s = 'delete_three') - sumIf(f, s = 'delete_one'), sumIf(d, s = 'delete_three') - sumIf(d, s = 'delete_one')
        FROM
        (
            SELECT ProfileEvents['FileSync'] AS f, ProfileEvents['DirectorySync'] AS d, replaceOne(query_id, '${CLICKHOUSE_DATABASE}_$1_$2_', '') AS s
            FROM system.query_log
            WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish'
              AND startsWith(query_id, '${CLICKHOUSE_DATABASE}_$1_$2_')
        )"
}

# `txn_version.txt` is fsynced when the commit stamps it, which the transaction log's thread does at times, and a
# commit whose reply is lost is finished there too: that sync is not counted on the statement. So a measurement is repeated if it is off.
for setting in "0	insert	0	0	delete	0	0" "1	insert	4	3	delete	2	2"; do
    for attempt in 1 2 3 4 5; do
        result=$(measure "${setting%%	*}" "${attempt}")
        [ "${result}" = "${setting#*	}" ] && break
    done
    echo "fsync_after_insert = ${setting%%	*}	${result}"
done
$CLICKHOUSE_CLIENT --query "DROP TABLE uk_sync SYNC"
