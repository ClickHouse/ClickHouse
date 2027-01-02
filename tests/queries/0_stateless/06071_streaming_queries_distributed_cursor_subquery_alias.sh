#!/usr/bin/env bash
# Tags: shard

# The cursor of a STREAM read from a `Distributed` table is rewritten for every shard only in the table expression that
# replaced the distributed table. A table of a subquery (here of `IN`) gets the same generated alias in its own scope,
# and must not be confused with it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./streaming.lib
. "$CUR_DIR"/streaming.lib

$STREAMING_CLIENT -q "
    CREATE TABLE t (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS $STREAMING_TABLE_SETTINGS;
    CREATE TABLE filter (a UInt64) ENGINE = MergeTree ORDER BY a;
    CREATE TABLE d (a UInt64) ENGINE = Distributed(test_shard_localhost, currentDatabase(), t);
    INSERT INTO t VALUES (1), (2);
    INSERT INTO t VALUES (3), (4);
    INSERT INTO filter VALUES (1), (2), (4);
"

for prefer_localhost_replica in 0 1; do
    $STREAMING_CLIENT -q "
        SELECT a FROM d STREAM BOUNDED CURSOR {'1': {'all': {'block_number': 1, 'block_offset': 0}}}
        WHERE a IN (SELECT a FROM filter)
        ORDER BY a
        SETTINGS prefer_localhost_replica = $prefer_localhost_replica
    "
done

$STREAMING_CLIENT -q "DROP TABLE d; DROP TABLE filter; DROP TABLE t"
