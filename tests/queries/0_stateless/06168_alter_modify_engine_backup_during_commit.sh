#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest, no-replicated-database, no-shared-merge-tree
# no-parallel, no-fasttest: uses a server-wide failpoint that pauses the next ALTER after its metadata is persisted.
# no-replicated-database: a query that is paused on a failpoint blocks the later DDL queries of a Replicated database.
# no-shared-merge-tree: MODIFY ENGINE is not supported for Replicated/Shared MergeTree yet.

# A backup stores the parts written by the previous engine of a table with level zero when the definition
# in the backup has the new engine (see 06138_alter_modify_engine_part_levels_attach_backup). `BACKUP` does
# not exclude `ALTER`, so it can take the definition that `ALTER TABLE ... MODIFY ENGINE` has persisted
# before the `ALTER` puts the new engine into the in-memory metadata. The levels of the parts must not be
# kept in this case either, otherwise the restored `ReplacingMergeTree` trusts the level of a part
# that `MergeTree` merged and does not deduplicate its rows with `FINAL`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FAILPOINT="mt_alter_pause_after_durable_metadata_commit"
TABLE="t_modify_engine_backup_during_commit"

function cleanup()
{
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $FAILPOINT" 2>/dev/null || true
    wait || true
    $CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS $TABLE SYNC" 2>/dev/null || true
    $CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS ${TABLE}_restored SYNC" 2>/dev/null || true
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT --query "
    DROP TABLE IF EXISTS $TABLE SYNC;
    DROP TABLE IF EXISTS ${TABLE}_restored SYNC;

    CREATE TABLE $TABLE (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
    INSERT INTO $TABLE VALUES (1, 100), (1, 200);
    OPTIMIZE TABLE $TABLE FINAL;
    SELECT 'level of the merged part', level FROM system.parts WHERE database = currentDatabase() AND table = '$TABLE' AND active;

    SYSTEM ENABLE FAILPOINT $FAILPOINT;
"

# The ALTER persists the new definition of the table and pauses before it is in the in-memory metadata.
$CLICKHOUSE_CLIENT --allow_experimental_alter_modify_engine 1 --query "ALTER TABLE $TABLE MODIFY ENGINE = ReplacingMergeTree(v)" &

$CLICKHOUSE_CLIENT --query "SYSTEM WAIT FAILPOINT $FAILPOINT PAUSE"

$CLICKHOUSE_CLIENT --query "
    BACKUP TABLE $TABLE TO Memory('06168_backup_during_commit') FORMAT Null;
    RESTORE TABLE $TABLE AS ${TABLE}_restored FROM Memory('06168_backup_during_commit') FORMAT Null;
"

$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $FAILPOINT"
wait

$CLICKHOUSE_CLIENT --query "
    SELECT 'restored', engine FROM system.tables WHERE database = currentDatabase() AND name = '${TABLE}_restored';
    SELECT 'restored, level', level FROM system.parts WHERE database = currentDatabase() AND table = '${TABLE}_restored' AND active;
    SELECT 'restored, plain', count(), sum(v) FROM ${TABLE}_restored;
    SELECT 'restored, final', count(), sum(v) FROM ${TABLE}_restored FINAL;
    DROP TABLE ${TABLE}_restored SYNC;
    DROP TABLE $TABLE SYNC;
"
