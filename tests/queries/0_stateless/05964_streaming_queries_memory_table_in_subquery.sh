#!/usr/bin/env bash
# Tags: atomic-database

# A streaming read of a `Memory` table evaluates the row policy and `PREWHERE` inside its own pipe, so their sets of
# `IN (subquery)` are built in place, as for an ordinary read of a `Memory` table. This covers an explicit `PREWHERE`,
# a condition of `WHERE` that the optimizer moves to `PREWHERE`, a row policy, and an unbounded stream with `LIMIT`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./streaming.lib
. "$CUR_DIR"/streaming.lib

user="user_${CLICKHOUSE_DATABASE}"
policy="policy_${CLICKHOUSE_DATABASE}"

$STREAMING_CLIENT -q "
    DROP TABLE IF EXISTS m;
    DROP TABLE IF EXISTS keys;
    CREATE TABLE m (k UInt64, v String) ENGINE = Memory;
    CREATE TABLE keys (k UInt64) ENGINE = Memory;
    INSERT INTO keys VALUES (1), (3);
    INSERT INTO m VALUES (1, 'a'), (2, 'b');
    INSERT INTO m VALUES (3, 'c'), (4, 'd');
"

$STREAMING_CLIENT -q "SELECT k, v FROM m STREAM BOUNDED PREWHERE k IN (SELECT k FROM keys) ORDER BY k"
$STREAMING_CLIENT -q "SELECT k, v FROM m STREAM BOUNDED WHERE k IN (SELECT k FROM keys) ORDER BY k SETTINGS optimize_move_to_prewhere = 1"
$STREAMING_CLIENT -q "SELECT k, v FROM m STREAM PREWHERE k IN (SELECT k FROM keys) LIMIT 2"
$STREAMING_CLIENT -q "SELECT k, v FROM m STREAM WHERE k IN (SELECT k FROM keys) LIMIT 2"

$STREAMING_CLIENT -q "
    DROP USER IF EXISTS $user;
    CREATE USER $user;
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.m TO $user;
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.keys TO $user;
    CREATE ROW POLICY $policy ON ${CLICKHOUSE_DATABASE}.m USING k IN (SELECT k FROM ${CLICKHOUSE_DATABASE}.keys) TO $user;
"

$STREAMING_CLIENT --user "$user" -q "SELECT k, v FROM ${CLICKHOUSE_DATABASE}.m STREAM BOUNDED ORDER BY k"
$STREAMING_CLIENT --user "$user" -q "SELECT k, v FROM ${CLICKHOUSE_DATABASE}.m STREAM LIMIT 2"

$STREAMING_CLIENT -q "DROP ROW POLICY $policy ON ${CLICKHOUSE_DATABASE}.m; DROP USER $user; DROP TABLE m; DROP TABLE keys"
