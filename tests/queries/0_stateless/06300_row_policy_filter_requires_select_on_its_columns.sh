#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The author of a row policy needs SELECT on the columns its filter reads.

user="u_${CLICKHOUSE_DATABASE}"
reader="r_${CLICKHOUSE_DATABASE}"
udf="f_${CLICKHOUSE_DATABASE}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "DROP ROW POLICY IF EXISTS p_token, p_conv, p_alias, p_qualified, p_alias_column, p_materialized, p_cluster, p_cluster_ok,
        ok, sub, adm, adm2, pf, p_last, p_last2, p_folded, p_folded_ok, p_from, p_correlated, p_dead, p_null_in,
        p_udf_later, p_udf_ho, p_udf_compose, p_lambda_ok, p_table_function, p_lambda_call, p_lambda_param, p_virtual,
        p_future, p_future_alias ON ${CLICKHOUSE_DATABASE}.customers"
    ${CLICKHOUSE_CLIENT} --query "DROP ROW POLICY IF EXISTS p_hidden, p_hidden_const ON ${CLICKHOUSE_DATABASE}.hidden"
    ${CLICKHOUSE_CLIENT} --query "DROP ROW POLICY IF EXISTS p_rebind, p_rebind2, p_tuple, p_meta ON ${CLICKHOUSE_DATABASE}.events"
    ${CLICKHOUSE_CLIENT} --query "DROP ROW POLICY IF EXISTS p_mirror, p_unresolved ON ${CLICKHOUSE_DATABASE}.mirror"
    ${CLICKHOUSE_CLIENT} --query "DROP ROW POLICY IF EXISTS p_nested ON ${CLICKHOUSE_DATABASE}.nested_t"
    ${CLICKHOUSE_CLIENT} --query "DROP ROW POLICY IF EXISTS p_subgrant, p_subgrant2 ON ${CLICKHOUSE_DATABASE}.sub"
    ${CLICKHOUSE_CLIENT} --query "DROP ROW POLICY IF EXISTS p_quoted ON ${CLICKHOUSE_DATABASE}.dotted"
    ${CLICKHOUSE_CLIENT} --query "DROP ROW POLICY IF EXISTS pdb ON ${CLICKHOUSE_DATABASE}.*"
    ${CLICKHOUSE_CLIENT} --query "DROP ROW POLICY IF EXISTS pm ON ${CLICKHOUSE_DATABASE}.missing_table"
    for t in customers secrets api_token hidden events mirror nested_t sub dotted; do ${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS ${t}"; done
    ${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS ${user}, ${reader}"
    ${CLICKHOUSE_CLIENT} --query "DROP FUNCTION IF EXISTS ${udf}"
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} --multiquery --query "
    CREATE TABLE customers (id UInt64, name String, api_token String,
        token_prefix String ALIAS substring(api_token, 1, 5), token_len UInt64 MATERIALIZED length(api_token))
        ENGINE = MergeTree ORDER BY id;
    INSERT INTO customers (id, name, api_token) VALUES (1, 'alice', 'tok-ALICE-7f3a9c'), (2, 'bob', 'tok-BOB-51d2e8');
    CREATE TABLE secrets (id UInt64, value String) ENGINE = MergeTree ORDER BY id;
    INSERT INTO secrets VALUES (1, 'tok-ALICE-7f3a9c'), (2, 'tok-BOB-51d2e8');
    CREATE USER ${user}, ${reader} IDENTIFIED WITH no_password;
    GRANT SELECT(id, name) ON ${CLICKHOUSE_DATABASE}.customers TO ${user}, ${reader};
    GRANT SELECT(id) ON ${CLICKHOUSE_DATABASE}.secrets TO ${user};
    GRANT CREATE ROW POLICY, ALTER ROW POLICY, DROP ROW POLICY ON ${CLICKHOUSE_DATABASE}.* TO ${user};
    GRANT CLUSTER ON *.* TO ${user};
"

# Prints the output and OK, or the name of the error.
run()
{
    local as="$1"
    local out
    if out=$(${CLICKHOUSE_CLIENT} --user "${as}" --distributed_ddl_output_mode none --query "$2" 2>&1); then
        [ -n "$out" ] && echo "$out"
        echo OK
    else
        echo "$out" | grep -oE '\([A-Z][A-Z_]+\)' | tail -n1
    fi
}
stored() { ${CLICKHOUSE_CLIENT} --query "SELECT count() FROM system.row_policies WHERE database = currentDatabase() AND short_name = '$1'"; }

echo "-- controls"
run "${user}" "SELECT api_token FROM customers"
run "${user}" "SELECT id FROM customers WHERE api_token LIKE 'tok-A%'"

echo "-- a filter over a column the author cannot select"
run "${user}" "CREATE ROW POLICY p_token ON customers USING startsWith(api_token, 'tok-A') TO ${user}"
stored p_token
run "${user}" "CREATE ROW POLICY p_conv ON customers USING toUInt64(api_token) = 0 TO ${user}"
stored p_conv
run "${user}" "CREATE ROW POLICY p_alias ON customers USING (toString(id) AS api_token) = '1' OR startsWith(api_token, 'tok-A') TO ${user}"
stored p_alias
run "${user}" "CREATE ROW POLICY p_qualified ON customers USING startsWith(customers.api_token, 'tok-A') TO ${user}"
stored p_qualified
run "${user}" "CREATE ROW POLICY p_alias_column ON customers USING token_prefix = 'tok-A' TO ${user}"
stored p_alias_column
run "${user}" "CREATE ROW POLICY p_materialized ON customers USING token_len > 0 TO ${user}"
stored p_materialized
run "${user}" "CREATE ROW POLICY p_cluster ON customers ON CLUSTER test_shard_localhost USING startsWith(api_token, 'tok-A') TO ${user}"
stored p_cluster

echo "-- a database or a table whose columns cannot be resolved"
run "${user}" "CREATE ROW POLICY pdb ON ${CLICKHOUSE_DATABASE}.* USING id = 1"
stored pdb
run "${user}" "CREATE ROW POLICY pdb ON ${CLICKHOUSE_DATABASE}.* USING 1"
run "${user}" "DROP ROW POLICY pdb ON ${CLICKHOUSE_DATABASE}.*"
run "${user}" "CREATE ROW POLICY pm ON missing_table USING id = 1"
stored pm

echo "-- a filter over granted columns"
run "${user}" "CREATE ROW POLICY ok ON customers USING name = 'alice' TO ${user}"
run "${user}" "SELECT id, name FROM customers ORDER BY id"
run "${user}" "ALTER ROW POLICY ok ON customers USING id = 2"
run "${user}" "SELECT id, name FROM customers ORDER BY id"
run "${user}" "ALTER ROW POLICY ok ON customers USING startsWith(api_token, 'tok-A')"
${CLICKHOUSE_CLIENT} --query "SELECT select_filter FROM system.row_policies WHERE database = currentDatabase() AND short_name = 'ok'"
run "${user}" "DROP ROW POLICY ok ON customers"

echo "-- ON CLUSTER: the other servers apply the statement without checking the user"
run "${user}" "CREATE ROW POLICY p_cluster_ok ON customers ON CLUSTER test_shard_localhost USING name = 'alice' TO ${user}"
stored p_cluster_ok
run "${user}" "CREATE ROW POLICY p_cluster_ok ON customers ON CLUSTER test_shard_localhost USING 1 TO ${user}"
run "${user}" "ALTER ROW POLICY p_cluster_ok ON customers ON CLUSTER test_shard_localhost USING id = 1"
${CLICKHOUSE_CLIENT} --query "SELECT select_filter FROM system.row_policies WHERE database = currentDatabase() AND short_name = 'p_cluster_ok'"
run "${user}" "DROP ROW POLICY p_cluster_ok ON customers"

echo "-- a subquery is checked when the policy is applied"
run "${user}" "CREATE ROW POLICY sub ON customers USING id IN (SELECT id FROM secrets WHERE startsWith(value, 'tok-A')) TO ${user}"
run "${user}" "SELECT id, name FROM customers ORDER BY id"
run "${user}" "DROP ROW POLICY sub ON customers"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE api_token (id UInt64) ENGINE = MergeTree ORDER BY id"
run "${user}" "CREATE ROW POLICY p_from ON customers USING id IN (SELECT id FROM api_token) TO ${user}"
run "${user}" "DROP ROW POLICY p_from ON customers"

echo "-- a name in a subquery can refer to the table of the policy"
run "${user}" "CREATE ROW POLICY p_correlated ON customers USING id IN (SELECT id FROM secrets WHERE startsWith(api_token, 'tok-A')) TO ${user}"
stored p_correlated

echo "-- an administrator's policy"
${CLICKHOUSE_CLIENT} --query "CREATE ROW POLICY adm ON customers USING startsWith(api_token, 'tok-A') TO ${reader}"
# Query-based parallel replicas refuse this read: they check the reader's grants on the columns of the filter too.
run "${reader}" "SELECT id, name FROM customers ORDER BY id SETTINGS parallel_replicas_plan_based = 1"
run "${user}" "ALTER ROW POLICY adm ON customers TO ${user}"
${CLICKHOUSE_CLIENT} --query "SELECT apply_to_list = ['${reader}'] FROM system.row_policies WHERE database = currentDatabase() AND short_name = 'adm'"
${CLICKHOUSE_CLIENT} --query "CREATE ROW POLICY adm2 ON customers USING id = 1 TO ${reader}"
run "${user}" "ALTER ROW POLICY adm2 ON customers TO ${user}"
${CLICKHOUSE_CLIENT} --query "SELECT apply_to_list = ['${user}'] FROM system.row_policies WHERE database = currentDatabase() AND short_name = 'adm2'"
${CLICKHOUSE_CLIENT} --query "DROP ROW POLICY adm, adm2 ON customers"

echo "-- a SQL user-defined function"
${CLICKHOUSE_CLIENT} --query "CREATE FUNCTION ${udf} AS (x) -> x"
run "${user}" "CREATE ROW POLICY pf ON customers USING ${udf}(id) = 1"
stored pf
run "${user}" "CREATE ROW POLICY p_udf_later ON customers USING ${udf}_later(id) = 1 TO ${user}"
stored p_udf_later
run "${user}" "CREATE ROW POLICY p_udf_ho ON customers USING arrayExists(${udf}_later, [id]) TO ${user}"
stored p_udf_ho
run "${user}" "CREATE ROW POLICY p_udf_compose ON customers USING length(arrayMap(${udf}_later | toString, [id])) = 1 TO ${user}"
stored p_udf_compose
run "${user}" "CREATE ROW POLICY p_lambda_ok ON customers USING arrayExists(x -> x = 'alice', [name]) TO ${user}"
run "${user}" "SELECT id, name FROM customers ORDER BY id"
run "${user}" "DROP ROW POLICY p_lambda_ok ON customers"
run "${user}" "CREATE ROW POLICY p_table_function ON customers USING id IN (SELECT number FROM numbers(3)) TO ${user}"
run "${user}" "DROP ROW POLICY p_table_function ON customers"
run "${user}" "CREATE ROW POLICY p_lambda_call ON customers USING lambda(id) = 1 TO ${user}"
stored p_lambda_call
run "${user}" "CREATE ROW POLICY p_lambda_param ON customers USING arrayExists(api_token -> api_token = 'alice', [name]) TO ${user}"
run "${user}" "SELECT id, name FROM customers ORDER BY id"
run "${user}" "DROP ROW POLICY p_lambda_param ON customers"

echo "-- a table whose columns the author cannot see"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE hidden (id UInt64, api_token String) ENGINE = MergeTree ORDER BY id"
run "${user}" "CREATE ROW POLICY p_hidden ON hidden USING api_tokn = 'x'"
stored p_hidden
run "${user}" "CREATE ROW POLICY p_hidden_const ON hidden USING 1 = 1"
stored p_hidden_const

echo "-- repeated USING clauses: the policy keeps the last"
run "${user}" "CREATE ROW POLICY p_last ON customers USING startsWith(api_token, 'tok-A'), USING name = 'alice' TO ${user}"
run "${user}" "SELECT id, name FROM customers ORDER BY id"
run "${user}" "DROP ROW POLICY p_last ON customers"
run "${user}" "CREATE ROW POLICY p_last2 ON customers USING name = 'alice', USING startsWith(api_token, 'tok-A') TO ${user}"
stored p_last2

echo "-- a part of the condition that is constant for the author"
run "${user}" "SET max_threads = 1; CREATE ROW POLICY p_folded ON customers USING if(getSetting('max_threads') = 1, 1, startsWith(api_token, 'tok-A')) TO ${user}"
stored p_folded
run "${user}" "SET max_threads = 1; CREATE ROW POLICY p_dead ON customers USING if(getSetting('max_threads') = 1, 1, startsWith(api_token, 'tok-A') AND intDiv(1, getSetting('max_threads') - 1) = 1) TO ${user}"
stored p_dead
run "${user}" "SET transform_null_in = 0; CREATE ROW POLICY p_null_in ON customers USING NULL IN (api_token) TO ${user}"
stored p_null_in
run "${user}" "SET max_threads = 1; CREATE ROW POLICY p_folded_ok ON customers USING if(getSetting('max_threads') = 1, 1, name = 'bob') TO ${user}"
run "${user}" "SELECT id, name FROM customers ORDER BY id SETTINGS max_threads = 2"
run "${user}" "DROP ROW POLICY p_folded_ok ON customers"

echo "-- a compound name that a reader's settings bind to another column"
${CLICKHOUSE_CLIENT} --multiquery --query "
    CREATE TABLE events (id UInt64, events Tuple(api_token String, kind String), __table1 Tuple(api_token String, kind String),
        meta Tuple(api_token String, kind String), api_token String) ENGINE = MergeTree ORDER BY id;
    INSERT INTO events VALUES (1, ('x', 'a'), ('x', 'a'), ('tok-A1', 'a'), 'tok-ALICE-7f3a9c'), (2, ('y', 'b'), ('y', 'b'), ('tok-B2', 'b'), 'tok-BOB-51d2e8');
    GRANT SELECT(id, events, __table1, meta) ON ${CLICKHOUSE_DATABASE}.events TO ${user};
"
run "${user}" "CREATE ROW POLICY p_rebind ON events USING startsWith(events.api_token, 'tok-A') TO ${user}"
stored p_rebind
run "${user}" "CREATE ROW POLICY p_rebind2 ON events USING startsWith(__table1.api_token, 'tok-A') TO ${user}"
stored p_rebind2
run "${user}" "CREATE ROW POLICY p_tuple ON events USING events.kind = 'a' TO ${user}"
run "${user}" "SELECT id FROM events ORDER BY id SETTINGS analyzer_compatibility_prefer_alias_over_subcolumn = 1"
run "${user}" "DROP ROW POLICY p_tuple ON events"
run "${user}" "CREATE ROW POLICY p_meta ON events USING startsWith(meta.api_token, 'tok-A') TO ${user}"
stored p_meta
${CLICKHOUSE_CLIENT} --multiquery --query "
    CREATE TABLE mirror (id UInt64, mirror Tuple(api_token String), api_token String) ENGINE = MergeTree ORDER BY id;
    INSERT INTO mirror VALUES (1, tuple('tok-ALICE-7f3a9c'), 'x'), (2, tuple('tok-BOB-51d2e8'), 'y');
    GRANT SELECT(id, api_token) ON ${CLICKHOUSE_DATABASE}.mirror TO ${user};
"
run "${user}" "SET analyzer_compatibility_prefer_alias_over_subcolumn = 1; CREATE ROW POLICY p_mirror ON mirror USING startsWith(mirror.api_token, 'tok-A') TO ${user}"
stored p_mirror

echo "-- a Nested prefix with compound members"
${CLICKHOUSE_CLIENT} --multiquery --query "
    CREATE TABLE nested_t (id UInt64, \`n.x\` Array(UInt64), \`n.b.c\` Array(String)) ENGINE = MergeTree ORDER BY id;
    INSERT INTO nested_t VALUES (1, [1], ['tok-ALICE-7f3a9c']), (2, [2], ['tok-BOB-51d2e8']);
    GRANT SELECT(id, \`n.x\`) ON ${CLICKHOUSE_DATABASE}.nested_t TO ${user};
"
run "${user}" "SET analyzer_compatibility_allow_compound_identifiers_in_unflatten_nested = 0; CREATE ROW POLICY p_nested ON nested_t USING position(toString(n), 'tok-A') > 0 TO ${user}"
stored p_nested

echo "-- a virtual column"
run "${user}" "SELECT _part FROM customers"
run "${user}" "CREATE ROW POLICY p_virtual ON customers USING _part != '' TO ${user}"
stored p_virtual

echo "-- a grant on a subcolumn"
${CLICKHOUSE_CLIENT} --multiquery --query "
    CREATE TABLE sub (id UInt64, meta Tuple(secret String, other String)) ENGINE = MergeTree ORDER BY id;
    INSERT INTO sub VALUES (1, ('tok-A1', 'x')), (2, ('tok-B2', 'y'));
    GRANT SELECT(id, \`meta.secret\`) ON ${CLICKHOUSE_DATABASE}.sub TO ${user};
"
run "${user}" "CREATE ROW POLICY p_subgrant ON sub USING startsWith(meta.secret, 'tok-A') TO ${user}"
run "${user}" "SELECT id FROM sub ORDER BY id"
run "${user}" "DROP ROW POLICY p_subgrant ON sub"
run "${user}" "CREATE ROW POLICY p_subgrant2 ON sub USING meta.other = 'x' TO ${user}"
stored p_subgrant2
run "${user}" "CREATE ROW POLICY p_unresolved ON mirror USING mirror.nosuch = 'x' TO ${user}"
stored p_unresolved

echo "-- a quoted column name with a dot"
${CLICKHOUSE_CLIENT} --multiquery --query "
    CREATE TABLE dotted (id UInt64, \`a.b\` String, b String) ENGINE = MergeTree ORDER BY id;
    GRANT SELECT(id, \`a.b\`) ON ${CLICKHOUSE_DATABASE}.dotted TO ${user};
"
run "${user}" "CREATE ROW POLICY p_quoted ON dotted USING \`a.b\` = 'x' TO ${user}"
run "${user}" "DROP ROW POLICY p_quoted ON dotted"

echo "-- a name that is no column of the table"
run "${user}" "CREATE ROW POLICY p_future ON customers USING startsWith(api_token_later, 'tok-A') TO ${user}"
stored p_future
run "${user}" "CREATE ROW POLICY p_future_alias ON customers USING (id + 1 AS next_id) = 2 AND next_id > 0 TO ${user}"
stored p_future_alias
