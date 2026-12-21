#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh


# Disable force_primary_key_reverse_order: tests async insert with materialized views, creates MergeTree internally
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --force_primary_key_reverse_order=0"

SYNC_USER="${CLICKHOUSE_DATABASE}_sync_user"
ASYNC_USER="${CLICKHOUSE_DATABASE}_async_user"

# Pin the busy wait: the test checks which inserts end up asynchronous, not how long they are batched.
# A loaded runner can exceed the default 10 s handshake budget when the views push to the remote target.
${CLICKHOUSE_CLIENT} --handshake_timeout_ms 60000 --async_insert_use_adaptive_busy_timeout 0 --async_insert_busy_timeout_ms 1 --multiquery <<EOF
DROP TABLE IF EXISTS source_table, target_table, target_table_remote_sync, target_table_remote_async, async_insert_mv, sync_insert_mv;
DROP USER IF EXISTS ${SYNC_USER}, ${ASYNC_USER};

CREATE USER ${SYNC_USER} HOST ANY IDENTIFIED WITH NO_PASSWORD SETTINGS async_insert = 0;
CREATE USER ${ASYNC_USER} HOST ANY IDENTIFIED WITH NO_PASSWORD SETTINGS async_insert = 1;
GRANT ALL ON target_table TO ${SYNC_USER};
GRANT ALL ON target_table TO ${ASYNC_USER};

CREATE TABLE source_table (
    id UInt64,
    data String
)
ENGINE=MergeTree()
ORDER BY id;

CREATE TABLE target_table (
    id UInt64,
    data String
)
ENGINE=MergeTree()
ORDER BY id;

CREATE TABLE target_table_remote_sync (
    id UInt64,
    data String
)
AS remote('127.0.0.2', currentDatabase(), 'target_table', '${SYNC_USER}');

CREATE TABLE target_table_remote_async (
    id UInt64,
    data String
)
AS remote('127.0.0.2', currentDatabase(), 'target_table', '${ASYNC_USER}');

CREATE MATERIALIZED VIEW async_insert_mv TO target_table_remote_async AS
SELECT * FROM source_table;

CREATE MATERIALIZED VIEW sync_insert_mv TO target_table_remote_sync AS
SELECT * FROM source_table;

-- Default setting, unset async_insert, so its default is 0
-- One type of inserts each
INSERT INTO source_table (id, data) SETTINGS async_insert=DEFAULT VALUES (1, 'test1'), (2, 'test2'), (3, 'test3');

-- One type of inserts eacnnh
INSERT INTO source_table (id, data) SETTINGS async_insert=1 VALUES (4, 'test4'), (5, 'test5'), (6, 'test6');

-- This time both inserts have async_insert = 0. Flushes also send async_insert = 0 to the synchronous remote() targets, so 6 sync inserts in total
INSERT INTO source_table (id, data) SETTINGS async_insert=0 VALUES (7, 'test7'), (8, 'test8'), (9, 'test9');

SYSTEM FLUSH LOGS query_log;
SELECT count() FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND query_kind = 'Insert' AND type = 'QueryFinish'
  AND user IN ('${SYNC_USER}', '${ASYNC_USER}')
--  AND current_database = currentDatabase() -- to silent strange style check warning
  AND tables = [currentDatabase() || '.target_table']
GROUP BY Settings['async_insert']
ORDER BY count() ASC;

SELECT * FROM target_table ORDER BY id;
EOF
