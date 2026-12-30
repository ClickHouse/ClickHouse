#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `WITH` lambda or a SQL UDF in `GRAPH_TABLE` expands in the generated query.
# It must not read a column that the graph does not expose as a property.

expose="pgq_expose_${CLICKHOUSE_DATABASE}"
cleanup() {
    ${CLICKHOUSE_CLIENT} --query "DROP FUNCTION IF EXISTS $expose"
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} --enable_property_graph 1 --query "
CREATE TABLE pgq_v (id UInt64, name String, hidden String) ENGINE = Memory;
CREATE TABLE pgq_e (src UInt64, dst UInt64, weight UInt64, secret String) ENGINE = Memory;
INSERT INTO pgq_v VALUES (1, 'a', 'secret 1'), (2, 'b', 'secret 2');
INSERT INTO pgq_e VALUES (1, 2, 10, 'secret edge');
CREATE PROPERTY GRAPH pgq_g
    VERTEX TABLES (pgq_v KEY (id) PROPERTIES (name))
    EDGE TABLES (pgq_e SOURCE KEY (src) REFERENCES pgq_v DESTINATION KEY (dst) REFERENCES pgq_v PROPERTIES (weight));
CREATE PROPERTY GRAPH pgq_g_none
    VERTEX TABLES (pgq_v KEY (id) NO PROPERTIES);
CREATE FUNCTION $expose AS x -> concat(x, a.hidden);
"

query()
{
    local result
    result=$(${CLICKHOUSE_CLIENT} --send_logs_level=fatal --enable_property_graph 1 --query "$1" 2>&1)
    if grep -q UNKNOWN_IDENTIFIER <<< "$result"; then echo UNKNOWN_IDENTIFIER; else echo "$result"; fi
}

echo "WITH lambda in COLUMNS"
query "WITH (x -> a.hidden) AS expose SELECT * FROM GRAPH_TABLE(pgq_g_none MATCH (a) COLUMNS (expose(1) AS value))"
query "WITH (x -> a.hidden) AS expose SELECT * FROM GRAPH_TABLE(pgq_g MATCH (a) COLUMNS (expose(1) AS value))"
query "WITH (x -> hidden) AS expose SELECT * FROM GRAPH_TABLE(pgq_g MATCH (a) COLUMNS (expose(1) AS value))"
query "WITH (x -> e.secret) AS expose SELECT * FROM GRAPH_TABLE(pgq_g MATCH (a)-[e]->(b) COLUMNS (expose(1) AS value))"

echo "WITH lambda reading a key that is not a property"
query "WITH (x -> a.id) AS expose SELECT * FROM GRAPH_TABLE(pgq_g_none MATCH (a) COLUMNS (expose(1) AS value))"
query "WITH (x -> a.id) AS expose SELECT * FROM GRAPH_TABLE(pgq_g MATCH (a) COLUMNS (expose(1) AS value))"
query "WITH (x -> e.src) AS expose SELECT * FROM GRAPH_TABLE(pgq_g MATCH (a)-[e]->(b) COLUMNS (expose(1) AS value))"
query "WITH (x -> e.dst) AS expose, expose AS other SELECT * FROM GRAPH_TABLE(pgq_g MATCH (a)-[e]->(b) COLUMNS (other(1) AS value))"

echo "WITH lambda in WHERE"
query "WITH (x -> a.hidden = x) AS check SELECT * FROM GRAPH_TABLE(pgq_g MATCH (a) WHERE check('secret 1') COLUMNS (a.name))"

echo "SQL UDF"
query "SELECT * FROM GRAPH_TABLE(pgq_g MATCH (a) COLUMNS ($expose('x') AS value))"
query "SELECT * FROM GRAPH_TABLE(pgq_g MATCH (a) WHERE $expose('x') != '' COLUMNS (a.name))"

echo "Exposed properties"
${CLICKHOUSE_CLIENT} --enable_property_graph 1 --query "
WITH (x -> concat(a.name, x)) AS expose SELECT * FROM GRAPH_TABLE(pgq_g MATCH (a) WHERE a.name = 'a' COLUMNS (expose('!') AS value));
WITH (x -> e.weight + x) AS expose SELECT * FROM GRAPH_TABLE(pgq_g MATCH (a)-[e]->(b) COLUMNS (a.name AS from, b.name AS to, expose(1) AS value));
SELECT * FROM GRAPH_TABLE(pgq_g MATCH (a)-[e]->(b) WHERE e.weight > 5 COLUMNS (a.name, e.weight, b.name AS b_name));
SELECT count() FROM GRAPH_TABLE(pgq_g_none MATCH (a) COLUMNS (1 AS one));
"
