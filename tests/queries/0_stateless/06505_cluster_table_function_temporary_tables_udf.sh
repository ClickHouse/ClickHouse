#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, zookeeper
# no-fasttest: needs the test clusters and, for the INSERT, a Replicated table
# no-replicated-database: a view over a temporary table cannot be read there, its stored query names `<database>.tmp`

# A cluster table function sends the replicas also the temporary tables that the query reads only through a SQL UDF
# or through a view with a namespace in its name, or that a settings profile adds.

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

-- A view that only names the function.
DROP VIEW IF EXISTS v_map;
DROP VIEW IF EXISTS v_apply;
CREATE VIEW v_map AS SELECT number AS v FROM numbers(4) WHERE arrayMap(${UDF}_has_tmp, [number])[1];
CREATE VIEW v_apply AS SELECT * APPLY(${UDF}_has_tmp) FROM (SELECT number FROM numbers(4));
SELECT sum(n), count() $FROM WHERE n IN (SELECT v FROM v_map);
SELECT sum(n), count() $FROM WHERE n IN (SELECT * FROM v_apply);
DROP VIEW v_apply;
DROP VIEW v_map;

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

-- A profile in a subquery sets the filter.
CREATE SETTINGS PROFILE OR REPLACE ${UDF}_profile SETTINGS additional_table_filters = \$\${'system.numbers': 'number IN tmp'}\$\$;
SELECT sum(n), count() $FROM WHERE n IN (SELECT number FROM (SELECT number FROM system.numbers LIMIT 2) SETTINGS profile = '${UDF}_profile');
DROP SETTINGS PROFILE ${UDF}_profile;
SQL

# The bytes sent do not tell a user without the grant whether the definition of a view names some table,
# or whether the target of an alias exists.
echo 'no grant'
USER="user_06505_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT <<SQL
DROP USER IF EXISTS $USER;
CREATE USER $USER;
GRANT CREATE TEMPORARY TABLE ON *.* TO $USER;
GRANT TABLE ENGINE ON Memory TO $USER;
GRANT READ ON FILE TO $USER;
CREATE TEMPORARY TABLE guess (v UInt64);
CREATE VIEW v_names_guess AS SELECT v FROM guess;
CREATE VIEW v_other AS SELECT 1 AS v;
CREATE TABLE alias_names_guess ENGINE = Alias(currentDatabase(), 'v_names_guess');
CREATE TABLE alias_other ENGINE = Alias(currentDatabase(), 'v_other');
CREATE TABLE plain (v UInt64) ENGINE = MergeTree ORDER BY v;
CREATE TABLE alias_plain ENGINE = Alias(currentDatabase(), 'plain');
CREATE TABLE dropped (v UInt64) ENGINE = MergeTree ORDER BY v;
CREATE TABLE alias_dropped ENGINE = Alias(currentDatabase(), 'dropped');
DROP TABLE dropped;
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.alias_names_guess TO $USER;
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.alias_other TO $USER;
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.alias_plain TO $USER;
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.alias_dropped TO $USER;
SQL
{
    echo "CREATE TEMPORARY TABLE guess (v UInt64) AS SELECT rand64() FROM numbers(200000);"
    for table in v_names_guess v_other alias_names_guess alias_other alias_plain alias_dropped; do
        echo "SELECT count() $FROM SETTINGS log_comment = '06505_no_grant', additional_table_filters = {'unread_table': 'n IN (SELECT v FROM ${CLICKHOUSE_DATABASE}.$table)'};"
    done
} | $CLICKHOUSE_CLIENT --user "$USER"
$CLICKHOUSE_CLIENT <<SQL
SYSTEM FLUSH LOGS query_log;
SELECT count(), countIf(ProfileEvents['NetworkSendBytes'] > 500000) FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '06505_no_grant' AND type = 'QueryFinish' AND is_initial_query;
DROP TABLE alias_dropped;
DROP TABLE alias_plain;
DROP TABLE plain;
DROP TABLE alias_other;
DROP TABLE alias_names_guess;
DROP VIEW v_other;
DROP VIEW v_names_guess;
DROP USER $USER;
SQL

# The bodies of a chain of functions can be nested much deeper than one query, and that must not overflow the stack.
# The query does not read `unread_table`, so nothing else expands the functions in its filter.
# Few functions with deep bodies, because every statement is slow under the thread fuzzer of the flaky check.
# TSan lets a query use only 5% of the stack, so the bodies are shorter there.
echo 'deep chain'
LEVELS=300
$CLICKHOUSE_CLIENT -q "SELECT value FROM system.build_options WHERE name = 'CXX_FLAGS'" | grep -qF -- '-fsanitize=thread' && LEVELS=60
OPEN=$(printf 'abs(%.0s' $(seq $LEVELS))
CLOSE=$(printf ')%.0s' $(seq $LEVELS))
{
    echo "CREATE OR REPLACE FUNCTION ${UDF}_0 AS x -> x;"
    for i in {1..80}; do
        echo "CREATE OR REPLACE FUNCTION ${UDF}_$i AS x -> ${OPEN}${UDF}_$((i - 1))(x)${CLOSE};"
    done
    echo "CREATE TEMPORARY TABLE tmp (id UInt64);"
    echo "SELECT count() $FROM SETTINGS additional_table_filters = {'unread_table': '${UDF}_80(1) = 1'};"
    for i in {0..80}; do
        echo "DROP FUNCTION ${UDF}_$i;"
    done
} | $CLICKHOUSE_CLIENT
