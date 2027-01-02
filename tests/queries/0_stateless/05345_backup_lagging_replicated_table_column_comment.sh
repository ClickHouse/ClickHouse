#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-replicated-database, no-shared-merge-tree

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

queued="SELECT count() FROM system.replication_queue WHERE database = currentDatabase() AND table = 't' AND type = 'ALTER_METADATA'"

# A replicated ALTER writes the columns node in ZooKeeper before the replica applies it, so a backup taken in
# that window must keep the comments from that node, which is what the replica gets once it applies the ALTER.
n=0
for alter in \
    "MODIFY COLUMN c COMMENT 'new', ADD COLUMN d UInt64" \
    "MODIFY COLUMN c REMOVE COMMENT" \
    "DROP COLUMN c, RENAME COLUMN y TO c"
do
    n=$((n + 1))
    # An ALTER pulls the log of its replica itself, so another replica runs it while this one does not pull the log.
    # For DROP and RENAME this replica runs it and lags by not executing the entry.
    case "$alter" in
        DROP*) stop="REPLICATION QUEUES"; pull="SYSTEM SYNC REPLICA t PULL;"; target="t" ;;
        *) stop="PULLING REPLICATION LOG"; pull=""; target="t_other" ;;
    esac
    backup="Disk('backups', '${CLICKHOUSE_DATABASE}_lagging_column_comment_$n')"
    echo "$alter"
    $CLICKHOUSE_CLIENT --query "
        CREATE TABLE t (k UInt64, c UInt64 COMMENT 'old', y UInt64 COMMENT 'y', z UInt64)
            ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY k;
        CREATE TABLE t_other AS t ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY k;
        ALTER TABLE t COMMENT COLUMN z 'local';
        SYSTEM STOP $stop t;
        ALTER TABLE $target $alter SETTINGS alter_sync = 0;
        $pull
        SELECT 'queued before backup', ($queued);
        BACKUP TABLE t TO $backup SETTINGS structure_only = 1 FORMAT Null;
        SYSTEM START $stop t;
        SYSTEM SYNC REPLICA t;
        SELECT 'source', name, comment FROM system.columns WHERE database = currentDatabase() AND table = 't' ORDER BY position;
        DROP TABLE t SYNC;
        DROP TABLE t_other SYNC;
        RESTORE TABLE t FROM $backup FORMAT Null;
        SELECT 'restored', name, comment FROM system.columns WHERE database = currentDatabase() AND table = 't' ORDER BY position;
        DROP TABLE t SYNC;
    "
done

wait_for()
{
    for _ in {1..600}; do
        [ "$($CLICKHOUSE_CLIENT --query "$1")" = "$2" ] && return
        sleep 0.1
    done
    echo "Timeout waiting for: $1"
}

# A restart between the ZooKeeper write and the local apply of an ALTER_METADATA sets the replica's metadata version
# before the entry is applied. Forge that state; the entry stays queued behind a mutation that cannot finish.
# The second time the backup is taken while the replica reloads its queue, when the entry is not in memory. Unparsable
# nodes keep the replica there: the startup fails after it has set the metadata version, then every queue reload fails.
zk="/clickhouse/tables/${CLICKHOUSE_DATABASE}/t"
for reload in 0 1
do
    echo "restart before the queued ALTER_METADATA is applied, queue reload: $reload"
    backup="Disk('backups', '${CLICKHOUSE_DATABASE}_lagging_column_comment_restart_$reload')"
    $CLICKHOUSE_CLIENT --query "
        CREATE TABLE t (k UInt64, c UInt64 COMMENT 'old', x String)
            ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY k;
        INSERT INTO t VALUES (1, 1, 'abc');
        ALTER TABLE t MODIFY COLUMN x UInt8 SETTINGS alter_sync = 0;
    "
    wait_for "SELECT type FROM system.columns WHERE database = currentDatabase() AND table = 't' AND name = 'x'" "UInt8"
    $CLICKHOUSE_CLIENT --query "ALTER TABLE t MODIFY COLUMN c REMOVE COMMENT SETTINGS alter_sync = 0"
    wait_for "$queued" "1"
    $CLICKHOUSE_CLIENT --query "
        DETACH TABLE t;
        INSERT INTO system.zookeeper (name, path, value)
            SELECT name, '$zk/replicas/r1', value FROM system.zookeeper WHERE path = '$zk' AND name IN ('columns', 'metadata')
            UNION ALL SELECT 'metadata_version', '$zk/replicas/r1', '2'
            UNION ALL SELECT 'broken', '$zk/quorum/parallel', 'broken' WHERE $reload;
        SET send_logs_level = 'fatal';
        ATTACH TABLE t;
        INSERT INTO system.zookeeper (name, path, value) SELECT 'broken', '$zk/replicas/r1/queue', 'broken' WHERE $reload;
    "
    wait_for "SELECT is_readonly = $reload AND ($queued) = 1 - $reload FROM system.replicas WHERE database = currentDatabase() AND table = 't'" "1"
    $CLICKHOUSE_CLIENT --query "
        SELECT 'before backup', comment, ($queued) FROM system.columns WHERE database = currentDatabase() AND table = 't' AND name = 'c';
        BACKUP TABLE t TO $backup SETTINGS structure_only = 1 FORMAT Null;
    "
    if [ "$reload" = 0 ]; then
        $CLICKHOUSE_CLIENT --query "KILL MUTATION WHERE database = currentDatabase() AND table = 't' FORMAT Null"
        wait_for "$queued" "0"
        $CLICKHOUSE_CLIENT --query "
            SELECT 'source', name, comment FROM system.columns WHERE database = currentDatabase() AND table = 't' ORDER BY position"
    fi
    $CLICKHOUSE_CLIENT --query "
        DROP TABLE t SYNC;
        RESTORE TABLE t FROM $backup FORMAT Null;
        SELECT 'restored', name, comment FROM system.columns WHERE database = currentDatabase() AND table = 't' ORDER BY position;
        DROP TABLE t SYNC;
    "
done

# A queued ALTER_METADATA older than the replica's metadata is skipped when executed, so it changes no comment.
echo "queued ALTER_METADATA older than the applied metadata"
backup="Disk('backups', '${CLICKHOUSE_DATABASE}_lagging_column_comment_older')"
$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t (k UInt64, c UInt64 COMMENT 'old')
        ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY k;
    ALTER TABLE t ADD COLUMN d UInt8;
    ALTER TABLE t ADD COLUMN e UInt8;
    ALTER TABLE t COMMENT COLUMN c 'local';
    SYSTEM STOP REPLICATION QUEUES t;
    INSERT INTO system.zookeeper (name, path, value)
        SELECT 'log-0000000002', '$zk/log', value FROM system.zookeeper
        WHERE path = '$zk/log' AND position(value, 'alter_version\n1\n') != 0;
    SYSTEM SYNC REPLICA t PULL;
    SELECT 'before backup', comment, ($queued) FROM system.columns WHERE database = currentDatabase() AND table = 't' AND name = 'c';
    BACKUP TABLE t TO $backup SETTINGS structure_only = 1 FORMAT Null;
    SYSTEM START REPLICATION QUEUES t;
    SYSTEM SYNC REPLICA t;
    SELECT 'source', name, comment FROM system.columns WHERE database = currentDatabase() AND table = 't' ORDER BY position;
    DROP TABLE t SYNC;
    RESTORE TABLE t FROM $backup FORMAT Null;
    SELECT 'restored', name, comment FROM system.columns WHERE database = currentDatabase() AND table = 't' ORDER BY position;
    DROP TABLE t SYNC;
"
