#!/usr/bin/env bash
# Tags: no-old-analyzer
# no-old-analyzer: the replacement of cluster engines by their `*Cluster` variant is decided in the analyzer.

# With `parallel_replicas_allow_in_with_subquery = 0` an `IN` subquery must not be executed on the replicas. The planner
# checks it only once the storages are chosen, and by then a cluster engine (`url`, `s3`, a table of a data lake catalog,
# ...) had already been replaced by its `*Cluster` variant, which ships the query with the subquery to every replica.
# Such a read now stays local instead.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

SETTINGS="enable_analyzer = 1, parallel_replicas_for_cluster_engines = 1, max_parallel_replicas = 3,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost', parallel_replicas_mode = 'read_tasks',
    automatic_parallel_replicas_mode = 0"
# The read goes to this server: the sum of 0..3 over `n IN (1, 3)` is 4.
URL="url('http://127.0.0.1:${CLICKHOUSE_PORT_HTTP}/?query=SELECT+number+AS+n+FROM+numbers(4)', TSV, 'n UInt64')"
QUERY="SELECT sum(n) FROM $URL WHERE n IN (SELECT arrayJoin([1, 3]))"

function run()
{
    local query="$1" settings="$2"
    echo "$($CLICKHOUSE_CLIENT -q "EXPLAIN $query SETTINGS $SETTINGS, $settings" 2>&1 | grep -oE -m1 'ReadFrom(URL|Cluster)|SUPPORT_IS_DISABLED')" \
        "$($CLICKHOUSE_CLIENT -q "$query SETTINGS $SETTINGS, $settings" 2>&1 | grep -oE -m1 '^[0-9]+$|SUPPORT_IS_DISABLED')"
}

echo "IN subquery allowed: $(run "$QUERY" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 1")"
echo "IN subquery not allowed: $(run "$QUERY" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"

# `IN` a table or a CTE builds the set from a subquery too.
$CLICKHOUSE_CLIENT -q "CREATE TABLE in_set (x UInt64) ENGINE = MergeTree ORDER BY x; INSERT INTO in_set VALUES (1), (3);" --multiquery
echo "IN table not allowed: $(run "SELECT sum(n) FROM $URL WHERE n IN in_set" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
echo "IN CTE not allowed: $(run "WITH c AS (SELECT x FROM in_set) SELECT sum(n) FROM $URL WHERE n IN c" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"

# `IN` that appears only while the query is resolved: through an alias of the WITH section, the body of a SQL
# user-defined function, and `EXISTS`, which is rewritten to `IN` unless it is executed as a scalar subquery.
echo "IN in a WITH alias not allowed: $(run "WITH n IN (SELECT arrayJoin([1, 3])) AS cond SELECT sum(n) FROM $URL WHERE cond" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
echo "IN in a WITH alias used in a subquery not allowed: $(run "WITH n IN (SELECT arrayJoin([1, 3])) AS cond SELECT * FROM (SELECT sum(n) FROM $URL WHERE cond)" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
UDF="in_udf_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT -q "CREATE FUNCTION $UDF AS (v) -> v IN (SELECT arrayJoin([1, 3]))"
echo "IN in a SQL UDF not allowed: $(run "SELECT sum(n) FROM $URL WHERE $UDF(n)" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
$CLICKHOUSE_CLIENT -q "DROP FUNCTION $UDF"
echo "EXISTS rewritten to IN not allowed: $(run "SELECT sum(n) FROM $URL WHERE EXISTS (SELECT arrayJoin([1, 3]) AS v WHERE v = 1)" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0, execute_exists_as_scalar_subquery = 0")"
# In force mode the combination is still rejected.
echo "IN subquery not allowed, force mode: $(run "$QUERY" "enable_parallel_replicas = 2, parallel_replicas_allow_in_with_subquery = 0")"
# `IN` with a set of constants is not a subquery.
echo "IN constants, not allowed: $(run "SELECT sum(n) FROM $URL WHERE n IN (1, 3)" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
echo "IN an alias of constants, not allowed: $(run "WITH [1, 3] AS s SELECT sum(n) FROM $URL WHERE n IN s" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
echo "IN a transitive alias of constants, not allowed: $(run "WITH [1, 3] AS s1, s1 AS s2 SELECT sum(n) FROM $URL WHERE n IN s2" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
echo "IN an outer alias of constants in a subquery, not allowed: $(run "WITH [1, 3] AS s SELECT * FROM (SELECT sum(n) FROM $URL WHERE n IN s)" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
echo "IN an alias of a scalar subquery, not allowed: $(run "WITH (SELECT [1, 3]) AS s SELECT sum(n) FROM $URL WHERE n IN s" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
# A SQL user-defined function without a subquery in its body.
UDF="plain_udf_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT -q "CREATE FUNCTION $UDF AS (v) -> v IN (1, 3)"
echo "SQL UDF without a subquery, not allowed: $(run "SELECT sum(n) FROM $URL WHERE $UDF(n)" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
$CLICKHOUSE_CLIENT -q "DROP FUNCTION $UDF"
# A scalar subquery in a SQL user-defined function is executed before the query is sent to the replicas.
UDF="scalar_udf_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT -q "CREATE FUNCTION $UDF AS () -> (SELECT 1)"
echo "SQL UDF with a scalar subquery, not allowed: $(run "SELECT sum(n) FROM $URL WHERE $UDF() = 1" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
$CLICKHOUSE_CLIENT -q "DROP FUNCTION $UDF"
# A SQL user-defined function with `IN` a parameter: the argument is resolved before it is bound, so it is never a set
# built from a subquery.
UDF="param_udf_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT -q "CREATE FUNCTION $UDF AS (s, v) -> v IN s"
echo "SQL UDF with IN a parameter, not allowed: $(run "SELECT sum(n) FROM $URL WHERE $UDF([1, 3], n)" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
# A SQL user-defined function with `IN` a table.
$CLICKHOUSE_CLIENT -q "CREATE OR REPLACE FUNCTION $UDF AS (v) -> v IN in_set"
echo "SQL UDF with IN a table, not allowed: $(run "SELECT sum(n) FROM $URL WHERE $UDF(n)" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
$CLICKHOUSE_CLIENT -q "DROP FUNCTION $UDF"
# A SQL user-defined function that returns a subquery is a scalar subquery, like an alias of a subquery: the set is built
# from its value, computed before the query is sent to the replicas.
UDF="set_udf_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT -q "CREATE FUNCTION $UDF AS () -> (SELECT [1, 3])"
echo "IN a SQL UDF returning a subquery, not allowed: $(run "SELECT sum(n) FROM $URL WHERE n IN $UDF()" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
echo "IN an alias of a SQL UDF returning a subquery, not allowed: $(run "WITH $UDF() AS s SELECT sum(n) FROM $URL WHERE n IN s" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
$CLICKHOUSE_CLIENT -q "DROP FUNCTION $UDF"
# An unused alias of the WITH section is never resolved.
echo "IN in an unused WITH alias, not allowed: $(run "WITH n IN (SELECT arrayJoin([1, 3])) AS unused SELECT sum(n) FROM $URL" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
# The settings of a subquery decide how its identifiers are resolved: with `enable_global_with_statement = 0` the outer
# alias `in_set` is not visible, so `in_set` is the table.
echo "IN a table hidden by an outer alias, not allowed: $(run "WITH [1] AS in_set SELECT * FROM (SELECT sum(n) FROM $URL WHERE n IN in_set SETTINGS enable_global_with_statement = 0)" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
echo "IN a table hidden by an outer alias in a nested subquery, not allowed: $(run "WITH [1] AS in_set SELECT sum(n) FROM $URL WHERE (SELECT 1 IN in_set SETTINGS enable_global_with_statement = 0)" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
echo "IN an outer alias of constants in a nested subquery, not allowed: $(run "WITH [1] AS in_set SELECT sum(n) FROM $URL WHERE (SELECT 1 IN in_set)" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
# So do they for `EXISTS`.
echo "EXISTS rewritten to IN by a subquery, not allowed: $(run "SELECT * FROM (SELECT sum(n) FROM $URL WHERE EXISTS (SELECT arrayJoin([1, 3]) AS v WHERE v = 1) SETTINGS execute_exists_as_scalar_subquery = 0)" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
# The name of a SQL user-defined function passed to a higher-order function or composed with `|` is turned into a call
# while resolving.
UDF="in_udf_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT -q "CREATE FUNCTION $UDF AS (v) -> v IN (SELECT arrayJoin([1, 3]))"
echo "SQL UDF passed to a higher-order function, not allowed: $(run "SELECT sum(n) FROM $URL WHERE arrayExists($UDF, [n])" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
echo "SQL UDF composed with |, not allowed: $(run "SELECT sum(n) FROM $URL WHERE arrayExists($UDF | identity, [n])" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
# A lambda bound to an alias has priority over a SQL user-defined function with the same name.
echo "Lambda shadowing a SQL UDF, not allowed: $(run "WITH (v -> v IN (1, 3)) AS $UDF SELECT sum(n) FROM $URL WHERE $UDF(n)" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
# The body of a SQL user-defined function is resolved inside the scope of the call, so it sees the aliases of the query.
BODY_UDF="body_udf_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT -q "CREATE FUNCTION $BODY_UDF AS (v) -> arrayExists($UDF, [v])"
echo "SQL UDF passed by name in a SQL UDF, not allowed: $(run "SELECT sum(n) FROM $URL WHERE $BODY_UDF(n)" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
$CLICKHOUSE_CLIENT -q "CREATE OR REPLACE FUNCTION $BODY_UDF AS () -> cond"
echo "SQL UDF using an alias with IN, not allowed: $(run "WITH n IN (SELECT arrayJoin([1, 3])) AS cond SELECT sum(n) FROM $URL WHERE $BODY_UDF()" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
$CLICKHOUSE_CLIENT -q "CREATE OR REPLACE FUNCTION $BODY_UDF AS (v) -> f(v)"
echo "SQL UDF calling a lambda with IN, not allowed: $(run "WITH (v -> v IN (SELECT arrayJoin([1, 3]))) AS f SELECT sum(n) FROM $URL WHERE $BODY_UDF(n)" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
# An argument of a lambda is bound to a value, so `IN` an argument is not a subquery.
$CLICKHOUSE_CLIENT -q "CREATE OR REPLACE FUNCTION $BODY_UDF AS (v) -> arrayExists(s -> v IN s, [[1, 3]])"
echo "IN an argument of a lambda in a SQL UDF, not allowed: $(run "SELECT sum(n) FROM $URL WHERE $BODY_UDF(n)" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
$CLICKHOUSE_CLIENT -q "DROP FUNCTION $BODY_UDF"
$CLICKHOUSE_CLIENT -q "DROP FUNCTION $UDF"
echo "IN an argument of a lambda, not allowed: $(run "WITH (s, v) -> v IN s AS f SELECT sum(n) FROM $URL WHERE f([1, 3], n)" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
echo "IN an argument of a lambda named as a table, not allowed: $(run "SELECT sum(n) FROM $URL WHERE arrayExists(in_set -> n IN in_set, [[1, 3]])" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
echo "IN a table in a lambda, not allowed: $(run "SELECT sum(n) FROM $URL WHERE arrayExists(v -> v IN in_set, [n])" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
# A column on the right side of `IN` is checked row by row, and only a table or a CTE builds a set from a subquery. Here
# `n IN arr` holds in every row.
ARR_URL="url('http://127.0.0.1:${CLICKHOUSE_PORT_HTTP}/?query=SELECT+number+AS+n,+%5Bnumber,+number%2B1%5D+AS+arr+FROM+numbers(4)', TSV, 'n UInt64, arr Array(UInt64)')"
echo "IN a column, not allowed: $(run "SELECT sum(n) FROM $ARR_URL WHERE n IN arr" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
echo "IN a qualified column, not allowed: $(run "SELECT sum(n) FROM $ARR_URL AS u WHERE n IN u.arr" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
echo "IN an alias of a column, not allowed: $(run "WITH arr AS a SELECT sum(n) FROM $ARR_URL WHERE n IN a" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
echo "IN a table with a database, not allowed: $(run "SELECT sum(n) FROM $URL WHERE n IN ${CLICKHOUSE_DATABASE}.in_set" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
echo "IN a CTE of a subquery, not allowed: $(run "SELECT * FROM (WITH c AS (SELECT x FROM in_set) SELECT sum(n) FROM $URL WHERE n IN c)" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
# `IN` the alias of a table expression builds the set from a subquery as well.
echo "IN a table expression, not allowed: $(run "SELECT sum(n) FROM $URL AS src WHERE n IN src" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
echo "IN a table expression of a subquery, not allowed: $(run "SELECT * FROM (SELECT sum(n) FROM $URL AS src WHERE n IN src)" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
# A lambda bound to an alias has priority over a function with the same name, `IN` included.
echo "Lambda shadowing IN, not allowed: $(run "WITH (x, s) -> x IN in_set AS globalIn SELECT sum(n) FROM $URL WHERE globalIn(n, [1])" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
# `IN` a `Set` table uses its set, which is not built from a subquery.
$CLICKHOUSE_CLIENT -q "CREATE TABLE prepared_set (x UInt64) ENGINE = Set; INSERT INTO prepared_set VALUES (1), (3);" --multiquery
echo "IN a Set table, not allowed: $(run "SELECT sum(n) FROM $URL WHERE n IN prepared_set" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
$CLICKHOUSE_CLIENT -q "CREATE TABLE prepared_set_alias ENGINE = Alias(prepared_set)"
echo "IN an Alias of a Set table, not allowed: $(run "SELECT sum(n) FROM $URL WHERE n IN prepared_set_alias" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
# A table that the user cannot see does not change the plan: here the identifier is the array column `in_set` of the
# table expression named as the database.
PROBE_USER="probe_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS $PROBE_USER; CREATE USER $PROBE_USER IDENTIFIED WITH no_password; GRANT URL, CREATE TEMPORARY TABLE ON *.* TO $PROBE_USER;" --multiquery
COLUMN_URL="url('http://127.0.0.1:${CLICKHOUSE_PORT_HTTP}/?query=SELECT+number+AS+n,+%5Bnumber%5D+AS+in_set+FROM+numbers(4)', TSV, 'n UInt64, in_set Array(UInt64)')"
echo "IN a column named as a table that the user cannot see, not allowed: $($CLICKHOUSE_CLIENT --user "$PROBE_USER" -q "EXPLAIN SELECT sum(n) FROM $COLUMN_URL AS ${CLICKHOUSE_DATABASE} WHERE n IN ${CLICKHOUSE_DATABASE}.in_set SETTINGS $SETTINGS, enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0" 2>&1 | grep -oE -m1 'ReadFrom(URL|Cluster)|Code: [0-9]+')"
# Nothing is read from such a table, such as the target of an `Alias` whose target is dropped.
$CLICKHOUSE_CLIENT -q "CREATE TABLE dangling_target (x UInt64) ENGINE = TinyLog; CREATE TABLE dangling ENGINE = Alias(dangling_target); DROP TABLE dangling_target;" --multiquery
echo "IN a tuple element named as an Alias that the user cannot see, not allowed: $($CLICKHOUSE_CLIENT --user "$PROBE_USER" -q "WITH CAST(tuple([toUInt64(1)]), 'Tuple(dangling Array(UInt64))') AS ${CLICKHOUSE_DATABASE} SELECT 1 IN ${CLICKHOUSE_DATABASE}.dangling SETTINGS $SETTINGS, parallel_replicas_allow_in_with_subquery = 0" 2>&1)"
# Not even the database catalog is searched for such a table, as a `URL` database checks the access then.
URL_DATABASE="${CLICKHOUSE_DATABASE}_url"
$CLICKHOUSE_CLIENT -q "CREATE DATABASE $URL_DATABASE ENGINE = URL('http://127.0.0.1:1/')"
echo "IN a tuple element named as a table of a URL database that the user cannot see, not allowed: $($CLICKHOUSE_CLIENT --user "$PROBE_USER" -q "WITH CAST(tuple([toUInt64(1)]), 'Tuple(arr Array(UInt64))') AS ${URL_DATABASE} SELECT 1 IN ${URL_DATABASE}.arr SETTINGS $SETTINGS, parallel_replicas_allow_in_with_subquery = 0" 2>&1)"
$CLICKHOUSE_CLIENT -q "DROP DATABASE $URL_DATABASE"
$CLICKHOUSE_CLIENT -q "DROP USER $PROBE_USER"
# The body of a SQL user-defined function is visited once, so references to it do not multiply the work.
for i in $(seq 0 23); do
    $CLICKHOUSE_CLIENT -q "CREATE FUNCTION dag_${i}_${CLICKHOUSE_DATABASE} AS x -> arrayExists(dag_$((i + 1))_${CLICKHOUSE_DATABASE}, [x]) OR arrayExists(dag_$((i + 1))_${CLICKHOUSE_DATABASE}, [x])"
done
$CLICKHOUSE_CLIENT -q "CREATE FUNCTION dag_24_${CLICKHOUSE_DATABASE} AS x -> x = 1"
echo "SQL UDFs referring to each other twice, not allowed: $(run "SELECT sum(n) FROM $URL WHERE (WITH dag_0_${CLICKHOUSE_DATABASE}(1) AS unused SELECT 1)" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
for i in $(seq 0 24); do
    $CLICKHOUSE_CLIENT -q "DROP FUNCTION dag_${i}_${CLICKHOUSE_DATABASE}"
done
# The body of a SQL user-defined function is expanded inside the lambda of the calling one, so it sees its parameters.
$CLICKHOUSE_CLIENT -q "CREATE FUNCTION inner_${CLICKHOUSE_DATABASE} AS v -> v IN in_set"
$CLICKHOUSE_CLIENT -q "CREATE FUNCTION outer_${CLICKHOUSE_DATABASE} AS (in_set, v) -> inner_${CLICKHOUSE_DATABASE}(v)"
echo "IN a parameter of a calling SQL UDF named as a table, not allowed: $(run "SELECT sum(n) FROM $URL WHERE outer_${CLICKHOUSE_DATABASE}([1, 3], n)" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
echo "IN a table in a SQL UDF called in a lambda, not allowed: $(run "SELECT sum(n) FROM $URL WHERE arrayExists(x -> inner_${CLICKHOUSE_DATABASE}(x), [n])" "enable_parallel_replicas = 1, parallel_replicas_allow_in_with_subquery = 0")"
$CLICKHOUSE_CLIENT -q "DROP FUNCTION outer_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT -q "DROP FUNCTION inner_${CLICKHOUSE_DATABASE}"
