#!/usr/bin/env bash
# Tags: zookeeper

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The replicas of a `Replicated` database and the hosts of `ON CLUSTER` run a `CREATE` without the temporary tables of
# the session that sent it, so a bare name of such a table would read the table of the database with that name. The query
# is refused instead. Each case runs in a session with a temporary table `shadowed` holding 1, while `$db.shadowed` holds 42
# and `$db.pub` 7; `$db.jshadowed` maps 1 to 42 and `$db.jpub` maps 1 to 7.

db="${CLICKHOUSE_DATABASE}_replicated"
db_atomic="${CLICKHOUSE_DATABASE}_atomic"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -m -q "DROP DATABASE IF EXISTS $db SYNC; DROP DATABASE IF EXISTS $db_atomic SYNC;"
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode=none -m -q "
    CREATE DATABASE $db ENGINE = Replicated('/test/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/$db', 's1', 'r1');
    CREATE DATABASE $db_atomic ENGINE = Atomic;
    CREATE TABLE $db.shadowed (x UInt8) ENGINE = MergeTree ORDER BY x;
    INSERT INTO $db.shadowed VALUES (42);
    CREATE TABLE $db.pub (x UInt8) ENGINE = MergeTree ORDER BY x;
    INSERT INTO $db.pub VALUES (7);
    CREATE TABLE $db.jshadowed (k UInt8, x UInt8) ENGINE = Join(ANY, LEFT, k);
    INSERT INTO $db.jshadowed VALUES (1, 42);
    CREATE TABLE $db.jpub (k UInt8, x UInt8) ENGINE = Join(ANY, LEFT, k);
    INSERT INTO $db.jpub VALUES (1, 7);"

# Runs the query in a session with the temporary table, and prints the refusal or the code of another error.
run_in_session()
{
    local case_name=$1 query=$2 output result
    result=$(${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode=none -m -q "
        CREATE TEMPORARY TABLE shadowed (x UInt8) ENGINE = Memory;
        INSERT INTO shadowed VALUES (1);
        $query" 2>&1)
    output=$(grep -o -m1 "is a temporary table of the session" <<< "$result")
    [ -n "$output" ] || output=$(grep -o -m1 "Code: [0-9]*" <<< "$result")
    echo "$case_name: ${output:-OK}"
}

refused()
{
    local case_name=$1 table=$2 query=$3
    run_in_session "$case_name" "$query"
    ${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$db' AND name = '$table'"
}

refused "materialized view with populate" copy \
    "CREATE MATERIALIZED VIEW $db.copy ENGINE = Memory POPULATE AS SELECT x FROM shadowed"
refused "query of a table function" copy_view \
    "CREATE MATERIALIZED VIEW $db.copy_view ENGINE = Memory POPULATE AS SELECT s.x FROM $db.pub AS p CROSS JOIN view(SELECT x FROM shadowed) AS s"
refused "view" v \
    "CREATE VIEW $db.v AS SELECT x FROM shadowed"
refused "create table as select" t \
    "CREATE TABLE $db.t ENGINE = Memory AS SELECT x FROM shadowed"
refused "common table expression outside a table function" t_view \
    "CREATE TABLE $db.t_view ENGINE = Memory AS WITH shadowed AS (SELECT 5 AS x) SELECT x FROM view(SELECT x FROM shadowed)"

run_in_session "table of the database" \
    "CREATE MATERIALIZED VIEW $db.copy_pub ENGINE = Memory POPULATE AS SELECT x FROM $db.pub"
${CLICKHOUSE_CLIENT} -q "SELECT x FROM $db.copy_pub"

# A common table expression named like a temporary table of the session is refused: whether the analyzer reads the table
# for that name depends on where it is referenced.
refused "common table expression" t_cte \
    "CREATE TABLE $db.t_cte ENGINE = Memory AS WITH shadowed AS (SELECT 5 AS x) SELECT x FROM shadowed"
refused "common table expression in a scalar subquery of a table function" t_cte_scalar \
    "CREATE TABLE $db.t_cte_scalar ENGINE = Memory AS WITH shadowed AS (SELECT toUInt8(5) AS x) SELECT count() AS c FROM numbers(assumeNotNull((SELECT x FROM shadowed)))"
refused "common table expression in a subquery" t_cte_subquery \
    "CREATE TABLE $db.t_cte_subquery ENGINE = Memory AS WITH shadowed AS (SELECT toUInt8(5) AS x) SELECT x FROM (SELECT x FROM shadowed)"
refused "common table expressions that read each other" t_cte_cycle \
    "CREATE TABLE $db.t_cte_cycle ENGINE = Memory AS WITH shadowed AS (SELECT x FROM other), other AS (SELECT x FROM shadowed) SELECT x FROM shadowed"
refused "recursive common table expression" t_cte_recursive \
    "CREATE TABLE $db.t_cte_recursive ENGINE = Memory AS WITH RECURSIVE shadowed AS (SELECT toUInt8(1) AS x UNION ALL SELECT x + 1 FROM shadowed WHERE x < 3) SELECT x FROM shadowed"
refused "common table expression hidden from a subquery" t_cte_hidden \
    "SET enable_global_with_statement = 0; CREATE TABLE $db.t_cte_hidden ENGINE = Memory AS WITH shadowed AS (SELECT toUInt8(5) AS x) SELECT x FROM (SELECT x FROM shadowed)"
refused "common table expression hidden by the settings of a subquery" t_cte_hidden_settings \
    "CREATE TABLE $db.t_cte_hidden_settings ENGINE = Memory AS WITH shadowed AS (SELECT toUInt8(5) AS x) SELECT x FROM (SELECT x FROM shadowed SETTINGS enable_global_with_statement = 0)"
run_in_session "common table expression hidden from a subquery on cluster" \
    "SET enable_global_with_statement = 0; CREATE TABLE $db_atomic.t_cte_hidden_oc ON CLUSTER test_shard_localhost ENGINE = Memory AS WITH shadowed AS (SELECT toUInt8(5) AS x) SELECT x FROM (SELECT x FROM shadowed)"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$db_atomic' AND name = 't_cte_hidden_oc'"
refused "common table expression of the subquery itself" t_cte_own \
    "SET enable_global_with_statement = 0; CREATE TABLE $db.t_cte_own ENGINE = Memory AS SELECT x FROM (WITH shadowed AS (SELECT toUInt8(6) AS x) SELECT x FROM shadowed)"

run_in_session "common table expression of another name" \
    "CREATE TABLE $db.t_cte_other ENGINE = Memory AS WITH c AS (SELECT toUInt8(5) AS x) SELECT x FROM (SELECT x FROM c)"
${CLICKHOUSE_CLIENT} -q "SELECT x FROM $db.t_cte_other"
run_in_session "recursive common table expression of another name" \
    "CREATE TABLE $db.t_cte_recursive_other ENGINE = Memory AS WITH RECURSIVE c AS (SELECT toUInt8(1) AS x UNION ALL SELECT x + 1 FROM c WHERE x < 3) SELECT x FROM c"
${CLICKHOUSE_CLIENT} -q "SELECT x FROM $db.t_cte_recursive_other ORDER BY x"

run_in_session "database that is not replicated" \
    "CREATE TABLE $db_atomic.t ENGINE = Memory AS SELECT x FROM shadowed"
${CLICKHOUSE_CLIENT} -q "SELECT x FROM $db_atomic.t"

run_in_session "materialized view on cluster" \
    "CREATE MATERIALIZED VIEW $db_atomic.mv_oc ON CLUSTER test_shard_localhost ENGINE = Memory AS SELECT x FROM shadowed"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$db_atomic' AND name = 'mv_oc'"

run_in_session "view on cluster of a table of the database" \
    "CREATE VIEW $db_atomic.v_oc ON CLUSTER test_shard_localhost AS SELECT x FROM $db.pub"
${CLICKHOUSE_CLIENT} -q "SELECT x FROM $db_atomic.v_oc"

refused "join table of the session" t_join \
    "CREATE TEMPORARY TABLE jshadowed (k UInt8, x UInt8) ENGINE = Join(ANY, LEFT, k); INSERT INTO jshadowed VALUES (1, 1); CREATE TABLE $db.t_join ENGINE = Memory AS SELECT joinGet('jshadowed', 'x', toUInt8(1)) AS x"
refused "query in the table argument of joinGet" t_join_query \
    "CREATE TABLE $db.t_join_query ENGINE = Memory AS SELECT joinGet(assumeNotNull((SELECT '$db.jpub' FROM shadowed LIMIT 1)), 'x', toUInt8(1)) AS x"
refused "computed name in joinGet" t_join_computed \
    "CREATE TEMPORARY TABLE jshadowed (k UInt8, x UInt8) ENGINE = Join(ANY, LEFT, k); INSERT INTO jshadowed VALUES (1, 1); CREATE TABLE $db.t_join_computed ENGINE = Memory AS SELECT joinGet(concat('jshad', 'owed'), 'x', toUInt8(1)) AS x"
refused "alias in joinGet" t_join_alias \
    "CREATE TEMPORARY TABLE jshadowed (k UInt8, x UInt8) ENGINE = Join(ANY, LEFT, k); INSERT INTO jshadowed VALUES (1, 1); CREATE TABLE $db.t_join_alias ENGINE = Memory AS WITH 'jshadowed' AS n SELECT joinGet(n, 'x', toUInt8(1)) AS x"
refused "tuple element in joinGet" t_join_tuple \
    "CREATE TEMPORARY TABLE jshadowed (k UInt8, x UInt8) ENGINE = Join(ANY, LEFT, k); INSERT INTO jshadowed VALUES (1, 1); CREATE TABLE $db.t_join_tuple ENGINE = Memory AS WITH CAST(tuple('jshadowed'), 'Tuple(name String)') AS holder SELECT joinGet(holder.name, 'x', toUInt8(1)) AS x"
run_in_session "alias named like a temporary table in joinGet" \
    "CREATE TABLE $db.t_join_alias_name ENGINE = Memory AS WITH '$db.jpub' AS shadowed SELECT joinGet(shadowed, 'x', toUInt8(1)) AS x"
${CLICKHOUSE_CLIENT} -q "SELECT x FROM $db.t_join_alias_name"
run_in_session "qualified table of joinGet" \
    "CREATE TEMPORARY TABLE jshadowed (k UInt8, x UInt8) ENGINE = Join(ANY, LEFT, k); INSERT INTO jshadowed VALUES (1, 1); CREATE TABLE $db.t_jpub ENGINE = Memory AS SELECT joinGet('$db.jpub', 'x', toUInt8(1)) AS x"
${CLICKHOUSE_CLIENT} -q "SELECT x FROM $db.t_jpub"
run_in_session "computed name in joinGet without a join table of the session" \
    "CREATE TABLE $db.t_jpub_computed ENGINE = Memory AS SELECT joinGet(concat('$db', '.jpub'), 'x', toUInt8(1)) AS x"
${CLICKHOUSE_CLIENT} -q "SELECT x FROM $db.t_jpub_computed"
refused "materialized column of create table as select" t_materialized \
    "CREATE TEMPORARY TABLE jshadowed (k UInt8, x UInt8) ENGINE = Join(ANY, LEFT, k); INSERT INTO jshadowed VALUES (1, 1); CREATE TABLE $db.t_materialized (k UInt8, x UInt8 MATERIALIZED joinGet('jshadowed', 'x', k)) ENGINE = Memory AS SELECT toUInt8(1) AS k"
refused "materialized column of a populated view" mv_materialized \
    "CREATE TEMPORARY TABLE jshadowed (k UInt8, x UInt8) ENGINE = Join(ANY, LEFT, k); INSERT INTO jshadowed VALUES (1, 1); CREATE MATERIALIZED VIEW $db.mv_materialized (k UInt8, x UInt8 MATERIALIZED joinGet('jshadowed', 'x', k)) ENGINE = Memory POPULATE AS SELECT toUInt8(1) AS k"
refused "constraint of create table as select" t_constraint \
    "CREATE TEMPORARY TABLE jshadowed (k UInt8, x UInt8) ENGINE = Join(ANY, LEFT, k); INSERT INTO jshadowed VALUES (1, 1); CREATE TABLE $db.t_constraint (k UInt8, CONSTRAINT c CHECK joinGet('jshadowed', 'x', k) = 1) ENGINE = Memory AS SELECT toUInt8(1) AS k"
refused "common table expression in a constraint" t_constraint_cte \
    "CREATE TABLE $db.t_constraint_cte (k UInt8, CONSTRAINT c CHECK k IN (WITH shadowed AS (SELECT toUInt8(0) AS x) SELECT x FROM shadowed)) ENGINE = Memory AS SELECT toUInt8(42) AS k"
run_in_session "materialized column over a table of the database" \
    "CREATE TEMPORARY TABLE jshadowed (k UInt8, x UInt8) ENGINE = Join(ANY, LEFT, k); INSERT INTO jshadowed VALUES (1, 1); CREATE TABLE $db.t_materialized_pub (k UInt8, x UInt8 MATERIALIZED joinGet('$db.jpub', 'x', k)) ENGINE = Memory AS SELECT toUInt8(1) AS k"
${CLICKHOUSE_CLIENT} -q "SELECT k, x FROM $db.t_materialized_pub"
run_in_session "materialized column of a table that is not filled" \
    "CREATE TEMPORARY TABLE jshadowed (k UInt8, x UInt8) ENGINE = Join(ANY, LEFT, k); INSERT INTO jshadowed VALUES (1, 1); CREATE TABLE $db.t_materialized_empty (k UInt8, x UInt8 MATERIALIZED joinGet('jshadowed', 'x', k)) ENGINE = Memory"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$db' AND name = 't_materialized_empty'"
run_in_session "default over a table of the database of a table that is not filled" \
    "CREATE TEMPORARY TABLE jshadowed (k UInt8, x UInt8) ENGINE = Join(ANY, LEFT, k); INSERT INTO jshadowed VALUES (1, 1); CREATE TABLE $db.t_default_pub (k UInt8, x UInt8 DEFAULT joinGet('$db.jpub', 'x', k)) ENGINE = Memory"
${CLICKHOUSE_CLIENT} -q "INSERT INTO $db.t_default_pub (k) VALUES (1)"
${CLICKHOUSE_CLIENT} -q "SELECT k, x FROM $db.t_default_pub"
run_in_session "empty table as select" \
    "CREATE TABLE $db.t_empty ENGINE = Memory EMPTY AS SELECT x FROM shadowed"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$db' AND name = 't_empty'"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM $db.t_empty"
refused "argument of a table function" t_function \
    "CREATE TABLE $db.t_function AS values('x UInt8', (SELECT x FROM shadowed))"
refused "join table of the session in the argument of a table function" t_function_join \
    "CREATE TEMPORARY TABLE jshadowed (k UInt8, x UInt8) ENGINE = Join(ANY, LEFT, k); INSERT INTO jshadowed VALUES (1, 1); CREATE TABLE $db.t_function_join AS numbers(joinGet('jshadowed', 'x', toUInt8(1)))"
refused "join table of the session in a table function of the query" t_from_join \
    "CREATE TEMPORARY TABLE jshadowed (k UInt8, x UInt8) ENGINE = Join(ANY, LEFT, k); INSERT INTO jshadowed VALUES (1, 1); CREATE TABLE $db.t_from_join ENGINE = Memory AS SELECT count() AS c FROM numbers(joinGet('jshadowed', 'x', toUInt8(1)))"
run_in_session "argument of a table function on cluster" \
    "CREATE TABLE $db_atomic.t_function_oc ON CLUSTER test_shard_localhost AS values('x UInt8', (SELECT x FROM shadowed))"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$db_atomic' AND name = 't_function_oc'"
run_in_session "argument of a table function over a table of the database" \
    "CREATE TABLE $db.t_function_pub AS values('x UInt8', (SELECT x FROM $db.pub))"
${CLICKHOUSE_CLIENT} -q "SELECT x FROM $db.t_function_pub"
run_in_session "argument of a table function in a database that is not replicated" \
    "CREATE TABLE $db_atomic.t_function AS values('x UInt8', (SELECT x FROM shadowed))"
${CLICKHOUSE_CLIENT} -q "SELECT x FROM $db_atomic.t_function"
refused "common table expression in the argument of a table function" t_function_cte \
    "CREATE TABLE $db.t_function_cte AS values('x UInt8', (WITH shadowed AS (SELECT toUInt8(5) AS x) SELECT x FROM shadowed))"
run_in_session "common table expression in the query of a table function on cluster" \
    "CREATE TABLE $db_atomic.t_function_cte_oc ON CLUSTER test_shard_localhost AS view(WITH shadowed AS (SELECT toUInt8(5) AS x) SELECT x FROM shadowed)"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$db_atomic' AND name = 't_function_cte_oc'"
run_in_session "common table expression of another name in the query of a table function on cluster" \
    "CREATE TABLE $db_atomic.t_function_cte_other_oc ON CLUSTER test_shard_localhost AS view(WITH c AS (SELECT toUInt8(5) AS x) SELECT x FROM c)"
${CLICKHOUSE_CLIENT} -q "SELECT x FROM $db_atomic.t_function_cte_other_oc"
refused "common table expression outside a table function in the argument of a table function" t_function_cte_view \
    "CREATE TABLE $db.t_function_cte_view AS values('x UInt8', (WITH shadowed AS (SELECT toUInt8(5) AS x) SELECT x FROM view(SELECT x FROM shadowed)))"
refused "query of eval" t_eval \
    "SET enable_eval_table_function = 1; CREATE TABLE $db.t_eval ENGINE = Memory AS SELECT x FROM eval('SELECT x FROM shadowed')"
run_in_session "query of eval on cluster" \
    "SET enable_eval_table_function = 1; CREATE TABLE $db_atomic.t_eval_oc ON CLUSTER test_shard_localhost ENGINE = Memory AS SELECT x FROM eval('SELECT x FROM shadowed')"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$db_atomic' AND name = 't_eval_oc'"
run_in_session "query of eval in a database that is not replicated" \
    "SET enable_eval_table_function = 1; CREATE TABLE $db_atomic.t_eval ENGINE = Memory AS SELECT x FROM eval('SELECT x FROM shadowed')"
${CLICKHOUSE_CLIENT} -q "SELECT x FROM $db_atomic.t_eval"
