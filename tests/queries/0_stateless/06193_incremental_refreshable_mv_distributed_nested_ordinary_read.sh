#!/usr/bin/env bash
# Tags: shard, atomic-database

# A shard of a `Distributed` source of an incremental refresh reports the cursor of its streaming read. Another read of
# a `Distributed` table in the query of the shard, here in the row policy of the table on the shard, has no STREAM and
# is an ordinary read: its shards must not be asked to report a cursor.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE src (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    CREATE TABLE dim (a UInt64) ENGINE = MergeTree ORDER BY a;
    INSERT INTO src VALUES (1), (2), (3);
    INSERT INTO dim VALUES (2), (3), (4), (5);
    CREATE TABLE d (a UInt64) ENGINE = Distributed(test_shard_localhost, currentDatabase(), src);
    CREATE TABLE d_dim (a UInt64) ENGINE = Distributed(test_shard_localhost, currentDatabase(), dim);
    CREATE ROW POLICY policy_06193 ON ${CLICKHOUSE_DATABASE}.src USING a IN (SELECT a FROM ${CLICKHOUSE_DATABASE}.d_dim) TO ALL;
    CREATE TABLE tgt_remote (a UInt64) ENGINE = MergeTree ORDER BY a;
    CREATE TABLE tgt_local (a UInt64) ENGINE = MergeTree ORDER BY a;
    -- The shard is read through a connection, and directly.
    CREATE MATERIALIZED VIEW mv_remote REFRESH EVERY 10 YEAR SETTINGS refresh_retries = 0 APPEND INCREMENTAL TO tgt_remote EMPTY
        AS SELECT a FROM d SETTINGS prefer_localhost_replica = 0;
    CREATE MATERIALIZED VIEW mv_local REFRESH EVERY 10 YEAR SETTINGS refresh_retries = 0 APPEND INCREMENTAL TO tgt_local EMPTY
        AS SELECT a FROM d SETTINGS prefer_localhost_replica = 1;
"

for view in mv_remote mv_local; do
    $CLICKHOUSE_CLIENT -q "SYSTEM REFRESH VIEW $view; SYSTEM WAIT VIEW $view;"
done
$CLICKHOUSE_CLIENT -q "INSERT INTO src VALUES (4), (5), (6)"
for view in mv_remote mv_local; do
    $CLICKHOUSE_CLIENT -q "SYSTEM REFRESH VIEW $view; SYSTEM WAIT VIEW $view;"
done

echo "remote"
$CLICKHOUSE_CLIENT -q "SELECT a FROM tgt_remote ORDER BY a"
echo "local"
$CLICKHOUSE_CLIENT -q "SELECT a FROM tgt_local ORDER BY a"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE mv_remote;
    DROP TABLE mv_local;
    DROP ROW POLICY policy_06193 ON ${CLICKHOUSE_DATABASE}.src;
    DROP TABLE tgt_remote;
    DROP TABLE tgt_local;
    DROP TABLE d_dim;
    DROP TABLE d;
    DROP TABLE dim;
    DROP TABLE src;
"
