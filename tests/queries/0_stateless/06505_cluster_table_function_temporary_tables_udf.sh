#!/usr/bin/env bash
# Tags: no-fasttest, zookeeper
# no-fasttest: needs the test clusters and, for the INSERT, a Replicated table

# A cluster table function sends the replicas also the temporary tables that the query reads only through a SQL UDF
# or through a view with a namespace in its name.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

UDF="udf_06505_${CLICKHOUSE_DATABASE}"
FROM="FROM fileCluster('test_cluster_one_shard_three_replicas_localhost', '${CLICKHOUSE_DATABASE}_06505.tsv', 'TSV', 'n UInt64')"

$CLICKHOUSE_CLIENT <<SQL
INSERT INTO FUNCTION file('${CLICKHOUSE_DATABASE}_06505.tsv', 'TSV', 'n UInt64') SELECT number FROM numbers(4) SETTINGS engine_file_truncate_on_insert = 1;
CREATE TEMPORARY TABLE tmp (id UInt64) AS SELECT arrayJoin([2, 3]);

DROP FUNCTION IF EXISTS ${UDF}_has_tmp;
CREATE FUNCTION ${UDF}_has_tmp AS x -> x IN (SELECT id FROM tmp);

SELECT sum(n), count() $FROM WHERE ${UDF}_has_tmp(n);
SELECT sum(n), count() $FROM SETTINGS additional_table_filters = {'_table_function.fileCluster': '${UDF}_has_tmp(n)'};

DROP TABLE IF EXISTS dst SYNC;
CREATE TABLE dst (n UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/06505_dst', 'r1') ORDER BY n;
INSERT INTO dst SELECT n $FROM WHERE ${UDF}_has_tmp(n) SETTINGS parallel_distributed_insert_select = 2;
SELECT sum(n), count() FROM dst;
DROP TABLE dst SYNC;

DROP TABLE IF EXISTS dst_dist SYNC;
DROP TABLE IF EXISTS dst_local SYNC;
CREATE TABLE dst_local (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE TABLE dst_dist AS dst_local ENGINE = Distributed('test_shard_localhost', currentDatabase(), 'dst_local');
INSERT INTO dst_dist SELECT n $FROM WHERE ${UDF}_has_tmp(n) SETTINGS parallel_distributed_insert_select = 2;
SELECT sum(n), count() FROM dst_local;
DROP TABLE dst_dist SYNC;
DROP TABLE dst_local SYNC;

DROP FUNCTION ${UDF}_has_tmp;

-- A view with a namespace in its name, read through another view and in a filter.
SET enable_table_namespaces = 1;
DROP VIEW IF EXISTS v_over_path;
DROP VIEW IF EXISTS \`ns.v\`;
CREATE VIEW \`ns.v\` AS SELECT id FROM tmp;
CREATE VIEW v_over_path AS SELECT id FROM ${CLICKHOUSE_DATABASE}.ns.v;
SELECT sum(n), count() $FROM WHERE n IN (SELECT id FROM v_over_path);
SELECT sum(n), count() $FROM SETTINGS additional_table_filters = {'_table_function.fileCluster': 'n IN ${CLICKHOUSE_DATABASE}.ns.v'};
DROP VIEW v_over_path;
DROP VIEW \`ns.v\`;
SQL

# The bodies of a chain of functions can be nested much deeper than one query, and that must not overflow the stack.
# The query does not read `unread_table`, so nothing else expands the functions in its filter.
echo 'deep chain'
OPEN=$(printf 'abs(%.0s' {1..200})
CLOSE=$(printf ')%.0s' {1..200})
{
    echo "DROP FUNCTION IF EXISTS ${UDF}_0; CREATE FUNCTION ${UDF}_0 AS x -> x;"
    for i in {1..200}; do
        echo "DROP FUNCTION IF EXISTS ${UDF}_$i; CREATE FUNCTION ${UDF}_$i AS x -> ${OPEN}${UDF}_$((i - 1))(x)${CLOSE};"
    done
    echo "CREATE TEMPORARY TABLE tmp (id UInt64);"
    echo "SELECT count() $FROM SETTINGS additional_table_filters = {'unread_table': '${UDF}_200(1) = 1'};"
    for i in {0..200}; do
        echo "DROP FUNCTION ${UDF}_$i;"
    done
} | $CLICKHOUSE_CLIENT
