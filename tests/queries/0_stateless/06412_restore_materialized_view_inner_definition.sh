#!/usr/bin/env bash
# Tags: no-replicated-database
# The test alters an Atomic materialized view's inner table directly.

set -e
CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

backup="Memory('${CLICKHOUSE_DATABASE}_mv_inner')"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE input (k UInt8, s UInt64) ENGINE = Null;
    CREATE MATERIALIZED VIEW src (k UInt8, s SimpleAggregateFunction(sum, UInt64))
        ENGINE = AggregatingMergeTree ORDER BY k AS SELECT k, s FROM input;
    INSERT INTO input VALUES (1, 10), (1, 20);
    OPTIMIZE TABLE src FINAL;
    CREATE MATERIALIZED VIEW dst (k UInt8, s SimpleAggregateFunction(sum, UInt64))
        ENGINE = AggregatingMergeTree ORDER BY k AS SELECT k, s FROM input;"

inner=".inner_id.$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'dst'")"
$CLICKHOUSE_CLIENT -q "
    ALTER TABLE \`$inner\` MODIFY COLUMN s UInt64;
    ALTER TABLE \`$inner\` MODIFY COLUMN s SimpleAggregateFunction(max, UInt64);
    BACKUP TABLE src TO $backup FORMAT Null;
    RESTORE TABLE src AS dst FROM $backup FORMAT Null; -- { serverError CANNOT_RESTORE_TABLE }
    SELECT count() FROM dst;

    ALTER TABLE \`$inner\` MODIFY COLUMN s UInt64;
    ALTER TABLE \`$inner\` MODIFY COLUMN s SimpleAggregateFunction(sum, UInt64);
    RESTORE TABLE src AS dst FROM $backup FORMAT Null;
    SELECT * FROM dst;
    DROP VIEW dst SYNC;
    DROP VIEW src SYNC;
    DROP TABLE input SYNC;"
