#!/usr/bin/env bash
# Tags: no-replicated-database
# This test moves a graph between databases, which must have the same engine.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
set -e

src="${CLICKHOUSE_DATABASE}_pgq_src"
dst="${CLICKHOUSE_DATABASE}_pgq_dst"
cleanup() {
    ${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS $src SYNC; DROP DATABASE IF EXISTS $dst SYNC;"
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} --multiquery <<SQL
SET enable_analyzer = 1;
SET enable_property_graph = 1;
CREATE DATABASE $src;
CREATE TABLE $src.v (id UInt64) ENGINE = Memory;
CREATE TABLE $src.e (src UInt64, dst UInt64) ENGINE = Memory;
INSERT INTO $src.v VALUES (1), (2);
INSERT INTO $src.e VALUES (1, 2);

-- Moving a graph preserves its source database, including after reloading the definition.
CREATE TABLE v (id UInt64) ENGINE = Memory;
INSERT INTO v VALUES (42);
USE $src;
CREATE PROPERTY GRAPH moved VERTEX TABLES (v KEY (id));
USE $CLICKHOUSE_DATABASE;
RENAME TABLE $src.moved TO moved;
SELECT * FROM GRAPH_TABLE(moved MATCH (a) COLUMNS (a.id)) ORDER BY id;
DETACH TABLE moved SYNC;
ATTACH TABLE moved;
SELECT * FROM GRAPH_TABLE(moved MATCH (a) COLUMNS (a.id)) ORDER BY id;
SET check_referential_table_dependencies = 1;
DROP TABLE $src.v; -- { serverError HAVE_DEPENDENT_OBJECTS }
DROP PROPERTY GRAPH moved;
DROP TABLE v;

-- Renaming a database or individual tables in a backup must also rewrite graph references in views.
USE $src;
CREATE PROPERTY GRAPH g VERTEX TABLES (v AS person KEY (id) LABEL Person)
    EDGE TABLES (e SOURCE KEY (src) REFERENCES person DESTINATION KEY (dst) REFERENCES person LABEL Knows);
CREATE VIEW matches AS SELECT * FROM GRAPH_TABLE(g MATCH (a:Person)-[:Knows]->(b) COLUMNS (a.id AS x, b.id AS y));
USE $CLICKHOUSE_DATABASE;
BACKUP DATABASE $src TO Memory('$CLICKHOUSE_TEST_UNIQUE_NAME') FORMAT Null;
RESTORE DATABASE $src AS $dst FROM Memory('$CLICKHOUSE_TEST_UNIQUE_NAME') FORMAT Null;
RESTORE TABLE $src.v AS nodes, TABLE $src.e AS links,
    TABLE $src.g AS social, TABLE $src.matches AS pairs
    FROM Memory('$CLICKHOUSE_TEST_UNIQUE_NAME') FORMAT Null;
DROP DATABASE $src SYNC;
SELECT * FROM $dst.matches;
SELECT * FROM pairs;
DROP DATABASE $dst SYNC;
DROP VIEW pairs;
DROP PROPERTY GRAPH social;
DROP TABLE links;
DROP TABLE nodes;
SQL
