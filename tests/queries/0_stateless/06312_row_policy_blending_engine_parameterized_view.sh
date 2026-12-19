#!/usr/bin/env bash
# the blending engine check must not resolve a parameterized table name in the query of a view against the current database

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -m -q "
    CREATE DATABASE $CLICKHOUSE_DATABASE_1;
    CREATE TABLE $CLICKHOUSE_DATABASE_1.src (k UInt64) ENGINE = MergeTree ORDER BY k;
    INSERT INTO $CLICKHOUSE_DATABASE_1.src VALUES (1), (2);

    -- a table with the same name and a blending engine in the current database
    CREATE TABLE src (k UInt64) ENGINE = SummingMergeTree ORDER BY k;
    CREATE VIEW v AS SELECT k FROM {pdb:Identifier}.src;

    CREATE ROW POLICY p ON v USING k > 1 TO ALL;
    SELECT k FROM v(pdb = '$CLICKHOUSE_DATABASE_1') ORDER BY k;
    DROP ROW POLICY p ON v;
"

# the same statement from another current database
$CLICKHOUSE_CLIENT -m -q "
    USE $CLICKHOUSE_DATABASE_1;
    CREATE ROW POLICY p ON $CLICKHOUSE_DATABASE.v USING k > 1 TO ALL;
    DROP ROW POLICY p ON $CLICKHOUSE_DATABASE.v;
"

# a view created under an existing policy
$CLICKHOUSE_CLIENT -m -q "
    CREATE ROW POLICY p ON v_later USING k > 1 TO ALL;
    CREATE VIEW v_later AS SELECT k FROM {pdb:Identifier}.src;
    SELECT k FROM v_later(pdb = '$CLICKHOUSE_DATABASE_1') ORDER BY k;
    DROP ROW POLICY p ON v_later;
    DROP DATABASE $CLICKHOUSE_DATABASE_1;
"
