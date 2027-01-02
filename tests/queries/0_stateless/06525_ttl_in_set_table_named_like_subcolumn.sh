#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The right side of `IN` in a TTL names a `Set` table, even when a subcolumn has the same name:
# `${CLICKHOUSE_DATABASE}.s` is the table and the subcolumn `s` of the tuple column `${CLICKHOUSE_DATABASE}`.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE s (v UInt64) ENGINE = Set;
    INSERT INTO s VALUES (0);

    CREATE TABLE t_ttl_in_set
    (
        d DateTime,
        a UInt64,
        \`${CLICKHOUSE_DATABASE}\` Tuple(s Array(UInt64), enabled UInt8)
    )
    ENGINE = MergeTree ORDER BY a
    TTL d DELETE WHERE a IN \`${CLICKHOUSE_DATABASE}\`.s AND tupleElement(\`${CLICKHOUSE_DATABASE}\`, 'enabled') = 1;

    SYSTEM STOP MERGES t_ttl_in_set;
    INSERT INTO t_ttl_in_set VALUES ('2000-01-01', 1, ([1], 1)), ('2000-01-01', 0, ([5], 1));
    SYSTEM START MERGES t_ttl_in_set;
    OPTIMIZE TABLE t_ttl_in_set FINAL;
    SELECT a FROM t_ttl_in_set ORDER BY a;

    SYSTEM STOP MERGES t_ttl_in_set;
    INSERT INTO t_ttl_in_set VALUES ('2000-01-01', 0, ([5], 1));
    SYSTEM START MERGES t_ttl_in_set;
    ALTER TABLE t_ttl_in_set MATERIALIZE TTL SETTINGS mutations_sync = 2;
    SELECT a FROM t_ttl_in_set ORDER BY a;

    DROP TABLE t_ttl_in_set;
    DROP TABLE s;
"
