#!/usr/bin/env bash
# Tags: atomic-database
# The test server runs with `normalize_queries_in_logs_mode = per_query` (tests/config/config.d/normalize_queries_in_logs.xml).

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

db=${CLICKHOUSE_DATABASE}
q="${CLICKHOUSE_DATABASE}_"

function http()
{
    local url_params=$1
    local query=$2
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&${url_params}" -d "${query}"
}

function sql()
{
    ${CLICKHOUSE_CLIENT} --query "$1"
}

# 1: the query setting, set for the request
for v in 0 1; do
    ${CLICKHOUSE_CLIENT} --query_id="${q}c1_$v" --normalize_queries_in_logs=$v --log_formatted_queries=1 --log_query_threads=1 \
        --param_p=param_secret --query "SELECT 'lit_secret' AS a, 271828 AS b, {p:String} AS c FORMAT Null"
done

# 2: system.processes
for v in 0 1; do
    ${CLICKHOUSE_CLIENT} --normalize_queries_in_logs=$v \
        --query "SELECT countSubstrings(query, 'proc_secret'), query = 'SELECT countSubstrings(query, ?), query = ? FROM system.processes WHERE query_id = queryID()' FROM system.processes WHERE query_id = queryID()"
done

# 3: the SETTINGS clause, the transport and the constraints
http "query_id=${q}c3a&normalize_queries_in_logs=1&log_formatted_queries=1" \
    "SELECT 'off_secret' SETTINGS normalize_queries_in_logs = 0 FORMAT Null"
http "query_id=${q}c3b&log_formatted_queries=1" \
    "SELECT 'on_secret' SETTINGS normalize_queries_in_logs = 1 FORMAT Null"
${CLICKHOUSE_CLIENT} --query_id="${q}c3c" --log_formatted_queries=1 \
    --query "SELECT 'native_secret' SETTINGS normalize_queries_in_logs = 1 FORMAT Null"

u_c1="u_c1_${db}"
u_c0="u_c0_${db}"
sql "DROP USER IF EXISTS ${u_c1}, ${u_c0};
    CREATE USER ${u_c1} SETTINGS normalize_queries_in_logs = 1 CONST;
    CREATE USER ${u_c0} SETTINGS normalize_queries_in_logs = 0 CONST"
http "query_id=${q}c3d1&user=${u_c1}" "SELECT 'c1_secret' SETTINGS normalize_queries_in_logs = 0" | grep -c 'SETTING_CONSTRAINT_VIOLATION'
http "query_id=${q}c3d0&user=${u_c0}" "SELECT 'c0_secret' AS s FROM (SELECT 1 SETTINGS normalize_queries_in_logs = 1) FORMAT Null"

for v in 0 1; do
    http "query_id=${q}c3e_$v&normalize_queries_in_logs=$v" "SELECT 'pfail_secret', {missing:String} FORMAT Null" | grep -c 'UNKNOWN_QUERY_PARAMETER'
done

# 4: remote queries
remote_query="SELECT concat(toString(dummy), 'alias_secret') AS c FROM remote('127.0.0.2', system.one) WHERE toString(dummy) != 'remote_secret'"
for v in 0 1; do
    http "query_id=${q}c4a_$v&normalize_queries_in_logs=$v&serialize_query_plan=0" "${remote_query} FORMAT Null"
done
http "query_id=${q}c4b&serialize_query_plan=0" "${remote_query} SETTINGS normalize_queries_in_logs = 1 FORMAT Null"
http "query_id=${q}c4c&normalize_queries_in_logs=1&serialize_query_plan=1&distributed_group_by_no_merge=0" "${remote_query} FORMAT Null"

# 5: another dialect
for v in 0 1; do
    ${CLICKHOUSE_CLIENT} --query_id="${q}c5_$v" --enable_kusto_dialect=1 --dialect=kusto --normalize_queries_in_logs=$v \
        --query 'print x = "kusto_secret"' > /dev/null
done

# 6: a syntax error
for v in 0 1; do
    http "query_id=${q}c6_$v&normalize_queries_in_logs=$v" "SELECT 'syntax_secret' +" | grep -c 'SYNTAX_ERROR'
done

# 7: a heredoc cut by log_queries_cut_to_length
heredoc_query='SELECT $$heredoc_secret_'$(printf 'x%.0s' {1..280})'$$ AS h FORMAT Null'
for v in 0 1; do
    ${CLICKHOUSE_CLIENT} --query_id="${q}c7_$v" --log_queries_cut_to_length=100 --normalize_queries_in_logs=$v --query "${heredoc_query}"
done

# 8: refreshes of materialized views
sql "CREATE MATERIALIZED VIEW ${db}.mv_on REFRESH EVERY 1 YEAR (s_on String) ENGINE = Memory AS SELECT 'refresh_secret' AS s_on SETTINGS normalize_queries_in_logs = 1;
    CREATE MATERIALIZED VIEW ${db}.mv_off REFRESH EVERY 1 YEAR (s_off String) ENGINE = Memory AS SELECT 'refresh_secret' AS s_off;
    SYSTEM REFRESH VIEW ${db}.mv_on; SYSTEM WAIT VIEW ${db}.mv_on;
    SYSTEM REFRESH VIEW ${db}.mv_off; SYSTEM WAIT VIEW ${db}.mv_off"

# 9: the bodies of SQL SECURITY DEFINER views
u_on="u_on_${db}"
u_const="u_const_${db}"
u_off="u_off_${db}"
sql "DROP USER IF EXISTS ${u_on}, ${u_const}, ${u_off};
    CREATE USER ${u_on} SETTINGS normalize_queries_in_logs = 1;
    CREATE USER ${u_const} SETTINGS normalize_queries_in_logs = 1 CONST;
    CREATE USER ${u_off};
    CREATE VIEW ${db}.v_on DEFINER = ${u_on} SQL SECURITY DEFINER AS SELECT 'body_on_secret' AS s, getSetting('normalize_queries_in_logs') AS g;
    CREATE VIEW ${db}.v_const DEFINER = ${u_const} SQL SECURITY DEFINER AS SELECT 'body_const_secret' AS s, getSetting('normalize_queries_in_logs') AS g;
    CREATE VIEW ${db}.v_off DEFINER = ${u_off} SQL SECURITY DEFINER AS SELECT 'body_off_secret' AS s, getSetting('normalize_queries_in_logs') AS g;
    CREATE VIEW ${db}.v_clause DEFINER = ${u_off} SQL SECURITY DEFINER AS SELECT 'body_clause_secret' AS s, getSetting('normalize_queries_in_logs') AS g SETTINGS normalize_queries_in_logs = 1"
${CLICKHOUSE_CLIENT} --query_id="${q}c9a" --query "SELECT toUInt8(g) FROM ${db}.v_on"
${CLICKHOUSE_CLIENT} --query_id="${q}c9b_on" --query "SELECT toUInt8(g) FROM ${db}.v_on SETTINGS normalize_queries_in_logs = 0"
${CLICKHOUSE_CLIENT} --query_id="${q}c9b_const" --query "SELECT toUInt8(g) FROM ${db}.v_const SETTINGS normalize_queries_in_logs = 0"
${CLICKHOUSE_CLIENT} --query_id="${q}c9c" --normalize_queries_in_logs=1 --query "SELECT toUInt8(g) FROM ${db}.v_off"
${CLICKHOUSE_CLIENT} --query_id="${q}c9d" --query "SELECT toUInt8(g) FROM ${db}.v_off"
${CLICKHOUSE_CLIENT} --query_id="${q}c9e" --query "SELECT toUInt8(g) FROM ${db}.v_clause"
${CLICKHOUSE_CLIENT} --query_id="${q}c9f" --query "SELECT s FROM (SELECT s FROM ${db}.v_off SETTINGS normalize_queries_in_logs = 1) UNION ALL SELECT s FROM (SELECT s FROM ${db}.v_off SETTINGS normalize_queries_in_logs = 0) FORMAT Null"
${CLICKHOUSE_CLIENT} --query_id="${q}c9g" --query "SELECT s FROM (SELECT s FROM ${db}.v_off SETTINGS normalize_queries_in_logs = 0) UNION ALL SELECT s FROM (SELECT s FROM ${db}.v_off SETTINGS normalize_queries_in_logs = 1) FORMAT Null"

# 15: the messages of the query
for v in 0 1; do
    out=$(${CLICKHOUSE_CLIENT} --query_id="${q}c15_$v" --normalize_queries_in_logs=$v --query "SELECT throwIf(1, 'message_secret_value')" 2>&1)
    echo "c15_$v $(grep '^Code:' <<< "$out" | grep -c 'message_secret_value') $(grep '^Code:' <<< "$out" | grep -c 'HIDDEN')"
    out=$(${CLICKHOUSE_CLIENT} --query_id="${q}c15b_$v" --normalize_queries_in_logs=$v \
        --query "SELECT throwIf(1, getSetting('log_comment')) SETTINGS log_comment = 'setting_secret_value'" 2>&1)
    echo "c15b_$v $(grep '^Code:' <<< "$out" | grep -c 'setting_secret_value') $(grep '^Code:' <<< "$out" | grep -c 'HIDDEN')"
    # A member of a `JSON` value, which the message shows on its own.
    out=$(${CLICKHOUSE_CLIENT} --query_id="${q}c15c_$v" --normalize_queries_in_logs=$v --param_j='{"k":"json_secret_value"}' --query "SELECT {j:JSON}.k::UInt64" 2>&1)
    echo "c15c_$v $(grep '^Code:' <<< "$out" | grep -c 'json_secret_value') $(grep '^Code:' <<< "$out" | grep -c 'HIDDEN')"
done

# 16: values that the parser keeps outside of literals
for v in 0 1; do
    ${CLICKHOUSE_CLIENT} --query_id="${q}c16a_$v" --normalize_queries_in_logs=$v --query "SHOW FUNCTIONS LIKE 'private_pattern_x'" > /dev/null
    ${CLICKHOUSE_CLIENT} --query_id="${q}c16b_$v" --normalize_queries_in_logs=$v --query "SELECT COLUMNS('dummy|colpattern_secret') FROM system.one FORMAT Null"
    out=$(${CLICKHOUSE_CLIENT} --query_id="${q}c16c_$v" --normalize_queries_in_logs=$v \
        --query "SELECT COLUMNS('colpattern_secret_value[') FROM system.one" 2>&1)
    echo "c16c_$v $(grep '^Code:' <<< "$out" | grep -c 'colpattern_secret_value') $(grep '^Code:' <<< "$out" | grep -c 'HIDDEN')"
done
# The names in a setting value that is not a literal are kept.
${CLICKHOUSE_CLIENT} --normalize_queries_in_logs=1 --query "CREATE TABLE ${db}.disk_name (x UInt8) ENGINE = MergeTree ORDER BY x
    SETTINGS disk = disk(type = unknown_disk_type_name, path = '/disk_path/')" 2>&1 | grep '^Code:' | grep -c 'unknown_disk_type_name'

# 17: a secret that the formatter hides in a part of a literal
for v in 0 1; do
    ${CLICKHOUSE_CLIENT} --query_id="${q}c17_$v" --normalize_queries_in_logs=$v \
        --query "CREATE TABLE ${db}.url_$v (x String) ENGINE = URL('http://user:url_password_secret@127.0.0.1:1/path_secret', CSV)"
done

# 18: query-construction settings, which the server adds to the query after its text is logged
for v in 0 1; do
    out=$(http "query_id=${q}c18_$v&normalize_queries_in_logs=$v&filter=throwIf(dummy%20%3D%200%2C%20%27filter_secret_value%27)%20%3D%200" \
        "SELECT dummy FROM system.one FORMAT TSV")
    echo "c18_$v $(grep '^Code:' <<< "$out" | grep -c 'filter_secret_value') $(grep '^Code:' <<< "$out" | grep -c 'HIDDEN')"
done

# 12: flushes of asynchronous inserts
sql "CREATE TABLE ${db}.async_0 (x UInt8) ENGINE = MergeTree ORDER BY x; CREATE TABLE ${db}.async_1 (x UInt8) ENGINE = MergeTree ORDER BY x"
for v in 0 1; do
    http "query_id=${q}c12_$v&async_insert=1&wait_for_async_insert=1&async_insert_use_adaptive_busy_timeout=0&async_insert_busy_timeout_ms=1&normalize_queries_in_logs=$v" \
        "INSERT INTO ${db}.async_$v SETTINGS log_comment = 'async_secret' VALUES (1)"
done

# 13: query plans in system.query_log
for v in 0 1; do
    ${CLICKHOUSE_CLIENT} --query_id="${q}c13_$v" --normalize_queries_in_logs=$v --log_query_plans=1 --log_query_plans_probability=1 \
        --query "SELECT count() FROM numbers(10) WHERE toString(number) != 'plan_secret' FORMAT Null"
done
# A `transparent` view is not sealed, so its body is a part of the plan of the query that reads it.
u_plan_on="u_plan_on_${db}"
u_plan_off="u_plan_off_${db}"
sql "DROP USER IF EXISTS ${u_plan_on}, ${u_plan_off};
    CREATE USER ${u_plan_on} SETTINGS normalize_queries_in_logs = 1, sql_security_view_isolation = 'transparent';
    CREATE USER ${u_plan_off} SETTINGS sql_security_view_isolation = 'transparent';
    CREATE VIEW ${db}.v_plan_on DEFINER = ${u_plan_on} SQL SECURITY DEFINER AS SELECT dummy FROM system.one WHERE toString(dummy) != 'vplan_on_secret';
    CREATE VIEW ${db}.v_plan_off DEFINER = ${u_plan_off} SQL SECURITY DEFINER AS SELECT dummy FROM system.one WHERE toString(dummy) != 'vplan_off_secret'"
for v in on off; do
    ${CLICKHOUSE_CLIENT} --query_id="${q}c13_v$v" --log_query_plans=1 --log_query_plans_probability=1 --query "SELECT count() FROM ${db}.v_plan_$v FORMAT Null"
done

# 14: values of query parameters written as identifiers
for v in 0 1; do
    ${CLICKHOUSE_CLIENT} --query_id="${q}c14a_$v" --normalize_queries_in_logs=$v --query "SET param_p = set_secret"
    ${CLICKHOUSE_CLIENT} --query_id="${q}c14b_$v" --normalize_queries_in_logs=$v \
        --query "SELECT 1 SETTINGS param_p = db_secret.t_secret, \`param_q\` = q_secret, param_r.s = rs_secret, max_threads = 1 FORMAT Null"
    ${CLICKHOUSE_CLIENT} --query_id="${q}c14c_$v" --normalize_queries_in_logs=$v \
        --query "SELECT 1 SETTINGS param_p = a.^jp_secret, param_q.^s = jq_secret, param_r = b.:c_secret, param_s = d.@e_secret, param_t = f.g[].h_secret, param_v.w[] = x_secret, param_u = k.l_secret[] FORMAT Null"
done

function flush_row()
{
    echo "(SELECT * FROM system.query_log WHERE event_date >= yesterday() AND type = 'QueryFinish' AND query_kind = 'AsyncInsertFlush'
        AND initial_query_id = (SELECT flush_query_id FROM system.asynchronous_insert_log WHERE event_date >= yesterday() AND query_id = '${q}$1'))"
}

# The query_log row of an HTTP query is written after its response is sent.
http_ids="'${q}c3a', '${q}c3b', '${q}c3d1', '${q}c3d0', '${q}c3e_0', '${q}c3e_1', '${q}c4a_0', '${q}c4a_1', '${q}c4b', '${q}c4c', '${q}c6_0', '${q}c6_1',
    '${q}c18_0', '${q}c18_1'"
for _ in {1..120}; do
    logged=$(sql "SYSTEM FLUSH LOGS query_log, query_thread_log, text_log, asynchronous_insert_log;
        SELECT uniqExact(query_id) = 14 AND (SELECT uniqExact(initial_query_id) FROM system.query_log WHERE event_date >= yesterday()
        AND initial_query_id IN ('${q}c4a_0', '${q}c4a_1', '${q}c4b', '${q}c4c') AND is_initial_query = 0 AND type = 'QueryFinish' AND query_kind = 'Select') = 4
        AND (SELECT count() FROM $(flush_row c12_0)) = 1 AND (SELECT count() FROM $(flush_row c12_1)) = 1
        FROM system.query_log WHERE event_date >= yesterday() AND current_database = currentDatabase() AND query_id IN (${http_ids})
        AND type IN ('QueryFinish', 'ExceptionBeforeStart', 'ExceptionWhileProcessing')")
    [ "$logged" = 1 ] && break
    sleep 0.5
done

function row()
{
    # The QueryFinish or ExceptionBeforeStart row of the query with the given id.
    echo "(SELECT * FROM system.query_log WHERE event_date >= yesterday() AND current_database = currentDatabase() AND query_id = '${q}$1'
        AND type IN ('QueryFinish', 'ExceptionBeforeStart'))"
}

function exception_row()
{
    echo "(SELECT * FROM system.query_log WHERE event_date >= yesterday() AND current_database = currentDatabase() AND query_id = '${q}$1'
        AND type IN ('ExceptionBeforeStart', 'ExceptionWhileProcessing'))"
}

function shard_row()
{
    echo "(SELECT * FROM system.query_log WHERE event_date >= yesterday() AND initial_query_id = '${q}$1' AND is_initial_query = 0
        AND type = 'QueryFinish' AND query_kind = 'Select')"
}

function text_log_lines()
{
    echo "(SELECT * FROM system.text_log WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE
        AND logger_name = 'executeQuery' AND query_id = '$1')"
}

# The checks run in a few client calls at once; their output is printed in order.
checks=()
function group()
{
    checks+=("")
}

function check()
{
    checks[-1]+="$1;"$'\n'
}

c4a_1_shard_id=$(sql "SELECT query_id FROM $(shard_row c4a_1)")

group
check "SELECT '-- 1'"
check "SELECT query LIKE '%lit_secret%' AND query LIKE '%271828%' AND query LIKE '%param_secret%', formatted_query LIKE '%lit_secret%' FROM $(row c1_0)"
check "SELECT query LIKE '%secret%' OR query LIKE '%271828%', formatted_query LIKE '%secret%' OR formatted_query LIKE '%271828%', query, formatted_query FROM $(row c1_1)"
check "SELECT uniqExact(normalized_query_hash) FROM system.query_log WHERE event_date >= yesterday() AND query_id IN ('${q}c1_0', '${q}c1_1') AND type = 'QueryFinish'"
check "SELECT count() > 0, countIf(query LIKE '%secret%' OR query LIKE '%271828%'), countIf(normalized_query_hash != (SELECT normalized_query_hash FROM $(row c1_1))),
    countIf(query != (SELECT query FROM $(row c1_1))) FROM system.query_thread_log WHERE event_date >= yesterday() AND query_id = '${q}c1_1'"
check "SELECT countIf(message LIKE '%lit_secret%') > 0 FROM $(text_log_lines "${q}c1_0")"
check "SELECT count() > 0, countIf(message LIKE '%secret%' OR message LIKE '%271828%'), countIf(position(message, (SELECT query FROM $(row c1_1))) > 0) > 0
    FROM $(text_log_lines "${q}c1_1")"

check "SELECT '-- 3'"
check "SELECT query LIKE '%off_secret%', formatted_query LIKE '%off_secret%', query, formatted_query FROM $(row c3a)"
check "SELECT count() > 0, countIf(message LIKE '%off_secret%'), countIf(position(message, (SELECT query FROM $(row c3a))) > 0) > 0 FROM $(text_log_lines "${q}c3a")"
check "SELECT query LIKE '%on_secret%', formatted_query LIKE '%on_secret%' FROM $(row c3b)"
check "SELECT query LIKE '%native_secret%', formatted_query LIKE '%native_secret%', query, formatted_query FROM $(row c3c)"
check "SELECT type, query != '', query LIKE '%c1_secret%', query FROM $(row c3d1)"
check "SELECT type, query LIKE '%c0_secret%' FROM $(row c3d0)"
check "SELECT type, query LIKE '%pfail_secret%' FROM $(row c3e_0)"
check "SELECT type, query FROM $(row c3e_1)"

check "SELECT '-- 4'"
check "SELECT query LIKE '%alias_secret%', query LIKE '%remote_secret%' FROM $(shard_row c4a_0)"
check "SELECT query LIKE '%secret%', query FROM $(row c4a_1)"
check "SELECT query FROM $(shard_row c4a_1)"
check "SELECT count() > 0, countIf(message LIKE '%secret%'), countIf(position(message, (SELECT query FROM $(shard_row c4a_1))) > 0) > 0
    FROM $(text_log_lines "${c4a_1_shard_id}")"
check "SELECT query LIKE '%alias_secret%' FROM $(row c4b)"
check "SELECT query LIKE '%secret%', query FROM $(shard_row c4b)"
check "SELECT query = '' FROM $(shard_row c4c)"

check "SELECT '-- 5'"
check "SELECT query LIKE '%kusto_secret%' FROM $(row c5_0)"
check "SELECT query, normalized_query_hash = (SELECT normalized_query_hash FROM $(row c5_0)) FROM $(row c5_1)"

check "SELECT '-- 6'"
check "SELECT type, query LIKE '%syntax_secret%' FROM $(row c6_0)"
check "SELECT type, query, normalized_query_hash = (SELECT normalized_query_hash FROM $(row c6_0)) FROM $(row c6_1)"

group
check "SELECT '-- 7'"
check "SELECT query LIKE '%heredoc_secret%', length(query) < length('${heredoc_query}') FROM $(row c7_0)"
check "SELECT query LIKE '%heredoc_secret%', normalized_query_hash = (SELECT normalized_query_hash FROM $(row c7_0)), query FROM $(row c7_1)"

check "SELECT '-- 8'"
check "SELECT count() > 0, countIf(query LIKE '%refresh_secret%') > 0, countIf(query LIKE '%SELECT ? AS s_off%') > 0 FROM system.query_log WHERE event_date >= yesterday()
    AND current_database = '${db}' AND type = 'QueryFinish' AND query_kind = 'Insert' AND query LIKE '%(s_off)%'"
check "SELECT count() > 0, countIf(query LIKE '%refresh_secret%'), countIf(query LIKE '%SELECT ? AS s_on%') > 0 FROM system.query_log WHERE event_date >= yesterday()
    AND current_database = '${db}' AND type = 'QueryFinish' AND query_kind = 'Insert' AND query LIKE '%(s_on)%'"

check "SELECT '-- 9'"
for c in c9a c9b_on c9b_const c9c c9d c9e c9f c9g; do
    check "SELECT '$c', count(), countIf(query LIKE '%body_%_secret%'), countIf(query = 'SELECT ? AS s, getSetting(?) AS g') FROM system.query_log WHERE event_date >= yesterday()
        AND initial_query_id = '${q}$c' AND is_initial_query = 0 AND type = 'QueryFinish'"
done
check "SELECT query FROM system.query_log WHERE event_date >= yesterday() AND initial_query_id = '${q}c9a' AND is_initial_query = 0 AND type = 'QueryFinish'"

check "SELECT '-- 15'"
for c in c15 c15b c15c c18 c16c; do
    for v in 0 1; do
        check "SELECT '${c}_$v', position(exception, '_secret_value') > 0, position(exception, '[HIDDEN]') > 0 FROM $(exception_row ${c}_$v)"
        check "SELECT '${c}_$v', count() > 0, countIf(position(message, '_secret_value') > 0) > 0, countIf(position(message, '[HIDDEN]') > 0) > 0
            FROM system.text_log WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND query_id = '${q}${c}_$v'"
    done
done

group
check "SELECT '-- 16'"
for v in 0 1; do
    check "SELECT query LIKE '%private_pattern_x%', query FROM $(row c16a_$v)"
    check "SELECT query LIKE '%colpattern_secret%', query FROM $(row c16b_$v)"
done

check "SELECT '-- 17'"
for v in 0 1; do
    check "SELECT query LIKE '%path_secret%', query LIKE '%url_password_secret%', query LIKE '%[HIDDEN]%', replace(query, '${db}', 'db') FROM $(row c17_$v)"
done

check "SELECT '-- 12'"
for v in 0 1; do
    check "SELECT query LIKE '%async_secret%', startsWith(query, 'INSERT INTO'), position(query, 'log_comment = ?') > 0 FROM $(flush_row c12_$v)"
    check "SELECT query LIKE '%async_secret%', startsWith(query, 'INSERT INTO'), position(query, 'log_comment = ?') > 0
        FROM system.asynchronous_insert_log WHERE event_date >= yesterday() AND query_id = '${q}c12_$v'"
done

check "SELECT '-- 13'"
check "SELECT position(toJSONString(query_plan), 'plan_secret') > 0 FROM $(row c13_0)"
check "SELECT toJSONString(query_plan) FROM $(row c13_1)"
for v in off on; do
    check "SELECT position(toJSONString(query_plan), 'vplan_${v}_secret') > 0, toJSONString(query_plan) = '{}' FROM $(row c13_v$v)"
done

check "SELECT '-- 14'"
for v in 0 1; do
    check "SELECT countSubstrings(query, '_secret'), query FROM $(row c14a_$v)"
    check "SELECT countSubstrings(query, '_secret'), query FROM $(row c14b_$v)"
    check "SELECT countSubstrings(query, '_secret'), query FROM $(row c14c_$v)"
done

out="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
for i in "${!checks[@]}"; do
    sql "${checks[$i]}" > "${out}_$i" &
done
wait
for i in "${!checks[@]}"; do
    cat "${out}_$i"
    rm "${out}_$i"
done

sql "DROP VIEW ${db}.v_on, ${db}.v_const, ${db}.v_off, ${db}.v_clause, ${db}.mv_on, ${db}.mv_off, ${db}.v_plan_on, ${db}.v_plan_off;
    DROP TABLE ${db}.async_0, ${db}.async_1, ${db}.url_0, ${db}.url_1;
    DROP USER ${u_c1}, ${u_c0}, ${u_on}, ${u_const}, ${u_off}, ${u_plan_on}, ${u_plan_off}"

echo '-- 10'
mode_query="SELECT countSubstrings(query, 'mode_secret'), query = 'SELECT countSubstrings(query, ?), query = ? FROM system.processes WHERE query_id = queryID()' FROM system.processes WHERE query_id = queryID()"
${CLICKHOUSE_LOCAL} --normalize_queries_in_logs=1 --query "${mode_query}"
${CLICKHOUSE_LOCAL} --normalize_queries_in_logs=1 --query "${mode_query}" -- --normalize_queries_in_logs_mode=false
${CLICKHOUSE_LOCAL} --query "${mode_query}; SET normalize_queries_in_logs = 1; ${mode_query}" -- --normalize_queries_in_logs_mode=per_query
${CLICKHOUSE_LOCAL} --query "${mode_query}" -- --normalize_queries_in_logs_mode=true

