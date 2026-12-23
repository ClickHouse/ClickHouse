#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-replicated-database
# Tag no-replicated-database: in a `Replicated` database the `ALTER` is executed by the DDL worker, which does not run as the initiating user, so no author is recorded.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A pending mutation keeps its `author` in the backed-up `mutations/*.txt` entry,
# for both `MergeTree` and `ReplicatedMergeTree`. Without `persist_mutation_author`
# no author is recorded, and the backed-up entry has no `author` line.

backup_name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
backup_path="${CLICKHOUSE_DISKS_FILES}/backups/${backup_name}"

$CLICKHOUSE_CLIENT --query "
    DROP TABLE IF EXISTS t_plain SYNC;
    DROP TABLE IF EXISTS t_replicated SYNC;
    DROP TABLE IF EXISTS t_no_author SYNC;
    CREATE TABLE t_plain (x UInt64, y UInt64) ENGINE = MergeTree ORDER BY x SETTINGS persist_mutation_author = 1;
    CREATE TABLE t_replicated (x UInt64, y UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_replicated', 'r1') ORDER BY x SETTINGS persist_mutation_author = 1;
    CREATE TABLE t_no_author (x UInt64, y UInt64) ENGINE = MergeTree ORDER BY x SETTINGS persist_mutation_author = 0;
    INSERT INTO t_plain VALUES (1, 1);
    INSERT INTO t_replicated VALUES (1, 1);
    INSERT INTO t_no_author VALUES (1, 1);
    SYSTEM STOP MERGES t_plain;
    SYSTEM STOP MERGES t_replicated;
    SYSTEM STOP MERGES t_no_author;
    ALTER TABLE t_plain UPDATE y = y + 1 WHERE 1 SETTINGS mutations_sync = 0;
    ALTER TABLE t_replicated UPDATE y = y + 1 WHERE 1 SETTINGS mutations_sync = 0;
    ALTER TABLE t_no_author UPDATE y = y + 1 WHERE 1 SETTINGS mutations_sync = 0;
    BACKUP TABLE t_plain, TABLE t_replicated, TABLE t_no_author TO Disk('backups', '${backup_name}') FORMAT Null;
"

for table in t_plain t_replicated t_no_author
do
    echo "$table"
    find "${backup_path}/data/${CLICKHOUSE_DATABASE}/${table}/mutations" -type f | sort | xargs grep -h '^author' || echo "no author"
done

$CLICKHOUSE_CLIENT --query "
    DROP TABLE t_plain SYNC;
    DROP TABLE t_replicated SYNC;
    DROP TABLE t_no_author SYNC;
"
