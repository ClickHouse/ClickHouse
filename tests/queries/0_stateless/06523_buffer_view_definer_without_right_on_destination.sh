#!/usr/bin/env bash

# An INSERT into a `Buffer` reaches the materialized views over it when their definer has no right on the table behind the `Buffer`:
# such a view reads the inserted block, not the `Buffer`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

hidden_db="${CLICKHOUSE_DATABASE}_hidden"
definer="definer_${CLICKHOUSE_TEST_UNIQUE_NAME}"
buffer_sizes="1, 1000, 1000, 1000000, 1000000, 100000000, 100000000"
as_definer="DEFINER = $definer SQL SECURITY DEFINER"
early_short_circuit="SETTINGS enable_function_early_short_circuit = 1, short_circuit_function_evaluation = 'enable'"

${CLICKHOUSE_CLIENT} -m -q "
    CREATE DATABASE $hidden_db;
    CREATE USER $definer NOT IDENTIFIED;
    GRANT SELECT, INSERT ON $CLICKHOUSE_DATABASE.* TO $definer;

    CREATE TABLE $hidden_db.destination (x UInt8) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE buffer (x UInt8) ENGINE = Buffer($hidden_db, destination, $buffer_sizes);
    CREATE TABLE nested_buffer (x UInt8) ENGINE = Buffer($CLICKHOUSE_DATABASE, buffer, $buffer_sizes);
    CREATE TABLE plain (x UInt8) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE result (name String, x UInt64) ENGINE = Memory;

    CREATE MATERIALIZED VIEW mv_buffer TO result $as_definer AS SELECT 'Buffer' AS name, x FROM buffer;
    CREATE MATERIALIZED VIEW mv_join TO result $as_definer AS SELECT 'JOIN of itself' AS name, l.x AS x FROM buffer AS l INNER JOIN buffer AS r ON l.x = r.x;
    CREATE MATERIALIZED VIEW mv_in TO result $as_definer AS SELECT 'IN over itself' AS name, x FROM buffer WHERE x IN (SELECT x FROM buffer);
    CREATE MATERIALIZED VIEW mv_count TO result $as_definer AS SELECT 'count() of itself' AS name, x FROM buffer WHERE (SELECT count() FROM buffer) > 0 AND 1 $early_short_circuit;
    CREATE MATERIALIZED VIEW mv_nested TO result $as_definer AS SELECT 'Buffer over a Buffer' AS name, x FROM nested_buffer;

    INSERT INTO buffer VALUES (1);
    INSERT INTO nested_buffer VALUES (2);
    SELECT name, x FROM result ORDER BY name;

    SELECT '-- A view that does read the Buffer';
    CREATE MATERIALIZED VIEW mv_plain TO result $as_definer AS SELECT 'plain' AS name, x FROM plain WHERE x IN (SELECT x FROM buffer);
    INSERT INTO plain VALUES (1); -- { serverError ACCESS_DENIED }
    DROP TABLE mv_plain;
    CREATE MATERIALIZED VIEW mv_plain TO result $as_definer AS SELECT 'plain' AS name, x FROM plain WHERE (SELECT count() FROM buffer) > 0 AND 1 $early_short_circuit;
    INSERT INTO plain VALUES (1); -- { serverError ACCESS_DENIED }
    SELECT count() FROM result WHERE name = 'plain';

    DROP TABLE mv_buffer, mv_join, mv_in, mv_count, mv_nested, mv_plain;
    DROP TABLE nested_buffer;
    DROP TABLE buffer, plain, result;
    DROP DATABASE $hidden_db;
    DROP USER $definer;
"
