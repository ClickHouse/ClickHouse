#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A trusted graph can skip the reads of its vertex tables. An `Alias` table checks the access to its
# target when it is read, so a graph must not skip the read of an `Alias`.

set -e
reader="pgq_alias_reader_${CLICKHOUSE_DATABASE}"
cleanup() {
    ${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS $reader"
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} --enable_property_graph 1 --query "
    CREATE TABLE pgq_private_v (id UInt64) ENGINE = MergeTree ORDER BY id;
    INSERT INTO pgq_private_v VALUES (1), (2);
    CREATE TABLE pgq_alias_v ENGINE = Alias(pgq_private_v);
    CREATE TABLE pgq_alias_e (src UInt64, dst UInt64) ENGINE = Memory;
    INSERT INTO pgq_alias_e VALUES (1, 2);
    CREATE PROPERTY GRAPH pgq_alias_g VERTEX TABLES (pgq_alias_v KEY (id))
        EDGE TABLES (pgq_alias_e SOURCE KEY (src) REFERENCES pgq_alias_v DESTINATION KEY (dst) REFERENCES pgq_alias_v)
        OPTIONS (TRUSTED MODE);
    CREATE USER $reader;
    GRANT SELECT ON $CLICKHOUSE_DATABASE.pgq_alias_v TO $reader;
    GRANT SELECT ON $CLICKHOUSE_DATABASE.pgq_alias_e TO $reader;
    GRANT SELECT ON $CLICKHOUSE_DATABASE.pgq_alias_g TO $reader;"

as_reader() {
    ${CLICKHOUSE_CLIENT} --user "$reader" --enable_property_graph 1 --query "$1"
}

as_reader 'SELECT id FROM pgq_alias_v; -- { serverError ACCESS_DENIED }'
as_reader 'SELECT * FROM GRAPH_TABLE(pgq_alias_g MATCH (a)->(b) COLUMNS (a.id AS src, b.id AS dst)); -- { serverError ACCESS_DENIED }'
as_reader 'SELECT count() FROM GRAPH_TABLE(pgq_alias_g MATCH (a)->(b) COLUMNS (1 AS flag)); -- { serverError ACCESS_DENIED }'
${CLICKHOUSE_CLIENT} --query "GRANT SELECT ON $CLICKHOUSE_DATABASE.pgq_private_v TO $reader"
as_reader 'SELECT * FROM GRAPH_TABLE(pgq_alias_g MATCH (a)->(b) COLUMNS (a.id AS src, b.id AS dst))'
as_reader 'SELECT count() FROM GRAPH_TABLE(pgq_alias_g MATCH (a)->(b) COLUMNS (1 AS flag))'
