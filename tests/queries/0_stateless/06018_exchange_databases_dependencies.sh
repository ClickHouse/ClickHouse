#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Dependencies across `EXCHANGE DATABASES`. Whatever refers to a table name keeps referring to the name, as in `EXCHANGE TABLES`,
# also if only one of the databases has a table with this name.

A="${CLICKHOUSE_DATABASE}_a"
B="${CLICKHOUSE_DATABASE}_b"
C="${CLICKHOUSE_DATABASE}_c"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} --check_table_dependencies=0 -q "
        DROP DATABASE IF EXISTS ${C}; DROP DATABASE IF EXISTS ${A}; DROP DATABASE IF EXISTS ${B}" 2>/dev/null ||:
}
trap cleanup EXIT
cleanup

function dependencies()
{
    ${CLICKHOUSE_CLIENT} -q "
        SELECT replaceAll(database, '${CLICKHOUSE_DATABASE}', 'db'), name,
            arrayMap(x, y -> replaceAll(x, '${CLICKHOUSE_DATABASE}', 'db') || '.' || y, dependencies_database, dependencies_table)
        FROM system.tables WHERE database IN ('${A}', '${B}') AND name IN ('common', 'only_a', 'src') ORDER BY database, name"
}

${CLICKHOUSE_CLIENT} -q "
    CREATE DATABASE ${A} ENGINE = Atomic;
    CREATE DATABASE ${B} ENGINE = Atomic;
    CREATE DATABASE ${C} ENGINE = Atomic;

    CREATE TABLE ${A}.common (s String) ENGINE = MergeTree ORDER BY s;
    CREATE TABLE ${B}.common (s String) ENGINE = MergeTree ORDER BY s;
    CREATE TABLE ${A}.only_a (s String) ENGINE = MergeTree ORDER BY s;

    CREATE TABLE ${C}.dst (source String, s String) ENGINE = MergeTree ORDER BY s;
    CREATE MATERIALIZED VIEW ${C}.mv_common TO ${C}.dst AS SELECT 'common' AS source, s FROM ${A}.common;
    CREATE MATERIALIZED VIEW ${C}.mv_only_a TO ${C}.dst AS SELECT 'only_a' AS source, s FROM ${A}.only_a;
    CREATE VIEW ${C}.v AS SELECT s FROM ${A}.common;
    -- Views that are exchanged themselves and name their own database.
    CREATE VIEW ${A}.v_inside AS SELECT s FROM ${A}.common;
    CREATE TABLE ${A}.src (s String) ENGINE = MergeTree ORDER BY s;
    CREATE TABLE ${B}.src (s String) ENGINE = MergeTree ORDER BY s;
    CREATE TABLE ${A}.dst (source String, s String) ENGINE = MergeTree ORDER BY s;
    CREATE TABLE ${B}.dst (source String, s String) ENGINE = MergeTree ORDER BY s;
    CREATE MATERIALIZED VIEW ${A}.mv TO ${A}.dst AS SELECT 'mv created in a' AS source, s FROM ${A}.src;
    CREATE MATERIALIZED VIEW ${B}.mv TO ${B}.dst AS SELECT 'mv created in b' AS source, s FROM ${B}.src;
    -- A view that is exchanged and reads from a table that is not.
    CREATE TABLE ${C}.src (s String) ENGINE = MergeTree ORDER BY s;
    CREATE MATERIALIZED VIEW ${A}.mv_outside TO ${C}.dst AS SELECT 'mv_outside' AS source, s FROM ${C}.src;

    INSERT INTO ${A}.common VALUES ('from a');
    INSERT INTO ${B}.common VALUES ('from b');
    TRUNCATE TABLE ${C}.dst;
"

echo "-- before"
dependencies

echo "-- one-sided table with a dependent view"
${CLICKHOUSE_CLIENT} -q "
    SET check_referential_table_dependencies = 1;
    EXCHANGE DATABASES ${A} AND ${B}; -- { serverError HAVE_DEPENDENT_OBJECTS }
    EXCHANGE DATABASES ${B} AND ${A}; -- { serverError HAVE_DEPENDENT_OBJECTS }
"
dependencies

echo "-- exchanged"
${CLICKHOUSE_CLIENT} -q "EXCHANGE DATABASES ${A} AND ${B}"
dependencies
${CLICKHOUSE_CLIENT} -q "
    -- Views read from the table that has the name now.
    SELECT 'v', s FROM ${C}.v;
    SELECT 'v_inside', s FROM ${B}.v_inside;

    -- The view over the common name is triggered by inserts into the name.
    INSERT INTO ${A}.common VALUES ('to a.common');
    INSERT INTO ${B}.common VALUES ('to b.common');
    INSERT INTO ${C}.src VALUES ('to c.src');

    -- The view over the name that only one database had stays on the name. A new table with this name feeds it.
    INSERT INTO ${B}.only_a VALUES ('to b.only_a');
    CREATE TABLE ${A}.only_a (s String) ENGINE = MergeTree ORDER BY s;
    INSERT INTO ${A}.only_a VALUES ('to a.only_a');
    DROP TABLE ${A}.only_a;

    SELECT 'c.dst', source, s FROM ${C}.dst ORDER BY ALL;
    SELECT 'c.src', arrayMap(x -> replaceAll(x, '${CLICKHOUSE_DATABASE}', 'db'), dependencies_database), dependencies_table
    FROM system.tables WHERE database = '${C}' AND name = 'src';

    -- The same for views inside the exchanged databases: the definitions still name the databases they were created in.
    INSERT INTO ${A}.src VALUES ('to a.src');
    INSERT INTO ${B}.src VALUES ('to b.src');
    SELECT 'a.dst', source, s FROM ${A}.dst ORDER BY ALL;
    SELECT 'b.dst', source, s FROM ${B}.dst ORDER BY ALL;
"

echo "-- exchanged back"
${CLICKHOUSE_CLIENT} -q "EXCHANGE DATABASES ${A} AND ${B}"
dependencies

echo "-- cycles"
${CLICKHOUSE_CLIENT} -q "
    -- After the exchange the table would be ${B}.self and point at itself.
    CREATE TABLE ${A}.self ENGINE = Alias('${B}', 'self');
    EXCHANGE DATABASES ${A} AND ${B}; -- { serverError INFINITE_LOOP }
    EXCHANGE DATABASES ${B} AND ${A}; -- { serverError INFINITE_LOOP }
    DROP TABLE ${A}.self;

    -- The same with a table of that name in both databases.
    CREATE TABLE ${B}.cross (s String) ENGINE = MergeTree ORDER BY s;
    CREATE TABLE ${A}.cross ENGINE = Alias('${B}', 'cross');
    EXCHANGE DATABASES ${A} AND ${B}; -- { serverError INFINITE_LOOP }
    DROP TABLE ${A}.cross;
    DROP TABLE ${B}.cross;

    -- Nothing was changed by the refused queries.
    SELECT 'v', s FROM ${C}.v ORDER BY s;
    EXCHANGE DATABASES ${A} AND ${B};
    SELECT 'v', s FROM ${C}.v ORDER BY s;

    DROP DATABASE ${C};
    DROP DATABASE ${A};
    DROP DATABASE ${B};
"
