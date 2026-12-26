#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e
reader="pgq_reader_${CLICKHOUSE_DATABASE}"
cleanup() {
    ${CLICKHOUSE_CLIENT} --query "
        DROP ROW POLICY IF EXISTS hide_vertex ON pgq_v;
        DROP USER IF EXISTS $reader;
        DROP PROPERTY GRAPH IF EXISTS pgq_g;
        DROP TABLE IF EXISTS pgq_e;
        DROP TABLE IF EXISTS pgq_v;"
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} --enable_property_graph 1 --query "
    CREATE TABLE pgq_v (id UInt64, name String) ENGINE = Memory;
    CREATE TABLE pgq_e (src UInt64, dst UInt64) ENGINE = Memory;
    INSERT INTO pgq_v VALUES (1, 'Ann'), (2, 'Bob'), (3, 'Cy');
    INSERT INTO pgq_e VALUES (1, 2), (2, 3);
    CREATE PROPERTY GRAPH pgq_g VERTEX TABLES (pgq_v KEY (id))
        EDGE TABLES (pgq_e SOURCE KEY (src) REFERENCES pgq_v DESTINATION KEY (dst) REFERENCES pgq_v NO PROPERTIES)
        OPTIONS (TRUSTED MODE);
    CREATE USER $reader;
    GRANT CREATE TABLE ON $CLICKHOUSE_DATABASE.pgq_new TO $reader;"

as_reader() {
    ${CLICKHOUSE_CLIENT} --user "$reader" --enable_property_graph 1 --enable_keyed_recursive_cte 1 --query "$1"
}

fixed='SELECT count() FROM GRAPH_TABLE(pgq_g MATCH (a)->(b) COLUMNS (1 AS flag))'
paths='SELECT * FROM GRAPH_TABLE(pgq_g MATCH p = ANY SHORTEST (a WHERE a.id = 1)->*(b) COLUMNS (b.id, PATH_LENGTH(p) AS hops)) ORDER BY hops'
as_reader "CREATE PROPERTY GRAPH pgq_new VERTEX TABLES (pgq_v KEY (id)); -- { serverError ACCESS_DENIED }"
as_reader "$fixed; -- { serverError ACCESS_DENIED }"
as_reader 'DROP PROPERTY GRAPH pgq_g; -- { serverError ACCESS_DENIED }'
as_reader 'DROP PROPERTY GRAPH pgq_v; -- { serverError ACCESS_DENIED }'
${CLICKHOUSE_CLIENT} --query "
    GRANT SELECT ON $CLICKHOUSE_DATABASE.pgq_g TO $reader;
    GRANT SELECT(id) ON $CLICKHOUSE_DATABASE.pgq_v TO $reader;
    GRANT SELECT(src) ON $CLICKHOUSE_DATABASE.pgq_e TO $reader;"
# Even a constant projection needs access to both hidden edge keys.
as_reader "$fixed; -- { serverError ACCESS_DENIED }"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT(dst) ON $CLICKHOUSE_DATABASE.pgq_e TO $reader"
as_reader 'SELECT * FROM GRAPH_TABLE(pgq_g MATCH (a)->(b) COLUMNS (b.name)); -- { serverError ACCESS_DENIED }'
as_reader "$fixed"
as_reader "$paths"
${CLICKHOUSE_CLIENT} --query "CREATE ROW POLICY hide_vertex ON pgq_v FOR SELECT USING id != 2 TO $reader"
as_reader "$fixed"
as_reader "$paths"
