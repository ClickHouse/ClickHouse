#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `clickhouse-local`: the test servers enable `allow_nonconst_timezone_arguments` in the default profile, which the table's context inherits.
$CLICKHOUSE_LOCAL --multiquery "
SET allow_nonconst_timezone_arguments = 1;
SET optimize_use_materialized_columns_in_primary_key = 1;
CREATE TABLE t (ts DateTime, tz String, m DateTime MATERIALIZED toTimezone(ts, tz), v UInt64) ENGINE = MergeTree ORDER BY m SETTINGS index_granularity = 1;
INSERT INTO t (ts, tz, v) VALUES ('2024-01-01 00:00:00', 'UTC', 1), ('2024-01-02 00:00:00', 'UTC', 2);
SELECT count() FROM t WHERE v = 1;
SELECT trimBoth(explain) FROM (EXPLAIN indexes = 1 SELECT v FROM t WHERE toTimezone(ts, tz) = '2024-01-01 00:00:00') WHERE explain LIKE '%Granules: %/%';
SELECT v FROM t WHERE toTimezone(ts, tz) = '2024-01-01 00:00:00';
-- The part has no m2, so the read fills it from its default.
ALTER TABLE t ADD COLUMN m2 DateTime MATERIALIZED toTimezone(ts, tz);
SELECT m2 = ts FROM t ORDER BY v;
"
