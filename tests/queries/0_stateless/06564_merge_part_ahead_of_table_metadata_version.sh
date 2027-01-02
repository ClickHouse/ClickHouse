#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database
# Tag no-shared-merge-tree, no-replicated-database: checks the queue of a single ReplicatedMergeTree replica

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

# Both tables have the same columns, but `dst` was created after the ALTER, so its metadata version is 0.
$CLICKHOUSE_CLIENT -m --insert_keeper_fault_injection_probability=0 -q "
    DROP TABLE IF EXISTS src;
    DROP TABLE IF EXISTS dst;

    CREATE TABLE src (key Int) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/src', 'r1') ORDER BY key;
    ALTER TABLE src ADD COLUMN value Int;
    INSERT INTO src VALUES (1, 10);

    CREATE TABLE dst (key Int, value Int) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/dst', 'r1') ORDER BY key;
    ALTER TABLE dst FETCH PARTITION ID 'all' FROM '/clickhouse/tables/$CLICKHOUSE_DATABASE/src';
    ALTER TABLE dst ATTACH PARTITION ID 'all';
    INSERT INTO dst VALUES (2, 20);

    SELECT name, metadata_version FROM system.tables WHERE database = currentDatabase() AND name IN ('src', 'dst') ORDER BY name;
    OPTIMIZE TABLE dst FINAL SETTINGS alter_sync = 0;
"

# The merge must be retried with a backoff and a visible reason instead of a busy loop.
query="
    SELECT type, num_tries < 20, extract(postpone_reason, 'metadata version 1 is newer than the table metadata version 0')
    FROM system.replication_queue WHERE database = currentDatabase() AND table = 'dst' AND postpone_reason != ''"
for ((i = 0; i < 300; ++i)); do
    result=$($CLICKHOUSE_CLIENT -q "$query")
    [[ -n $result ]] && break
    sleep 0.1
done
echo "$result"

# Once the table catches up with the part, the merge is executed.
$CLICKHOUSE_CLIENT -m -q "
    ALTER TABLE dst ADD COLUMN extra Int ALIAS 0;
    SYSTEM SYNC REPLICA dst;
    SELECT count() FROM system.replication_queue WHERE database = currentDatabase() AND table = 'dst';
    SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'dst' AND active;
    SELECT key, value FROM dst ORDER BY key;

    DROP TABLE src;
    DROP TABLE dst;
"
