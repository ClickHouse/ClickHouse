#!/usr/bin/env bash
# 1. A `DEFAULT` expression or a `CHECK` constraint of the target table that reads through `dictGetKeys` reads with the
#    quota of the user who inserts, without any materialized view: after a flush that mixes client keys exhausts the
#    `read_rows` quota of both buckets, the next inserts are rejected.
# 2. A materialized view whose query reads the inserted block through a CTE reads nothing charged to the quota: an
#    asynchronous insert through it succeeds after another query exhausted the `read_rows` quota, as a synchronous one does.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Quotas and users are server-global entities, so scope the names to this test's database.
U="user_06535_${CLICKHOUSE_DATABASE}"
Q="quota_06535_${CLICKHOUSE_DATABASE}"
CU="cte_user_06535_${CLICKHOUSE_DATABASE}"
CQ="cte_quota_06535_${CLICKHOUSE_DATABASE}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${Q}"
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${U}"
    ${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${CQ}"
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${CU}"
}
cleanup

# The inserts stay in the queue until the flush is forced: the timeout is long and not adaptive.
QUEUE_SETTINGS="async_insert=1&wait_for_async_insert=0&async_insert_use_adaptive_busy_timeout=0&async_insert_busy_timeout_min_ms=600000&async_insert_busy_timeout_max_ms=600000"

${CLICKHOUSE_CLIENT} -q "CREATE TABLE dict_src (id UInt64, attr UInt64) ENGINE = Memory"
${CLICKHOUSE_CLIENT} -q "INSERT INTO dict_src VALUES (1, 1), (2, 1), (3, 1), (4, 1)"
${CLICKHOUSE_CLIENT} -q "CREATE DICTIONARY dict (id UInt64, attr UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'dict_src' DB '${CLICKHOUSE_DATABASE}')) LIFETIME(0) LAYOUT(HASHED())"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE t_default (x UInt64, ids Array(UInt64) DEFAULT dictGetKeys('${CLICKHOUSE_DATABASE}.dict', 'attr', toUInt64(1))) ENGINE = Memory"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE t_check (x UInt64, CONSTRAINT c CHECK length(dictGetKeys('${CLICKHOUSE_DATABASE}.dict', 'attr', toUInt64(1))) > 0) ENGINE = Memory"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${U}"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT, INSERT, dictGet ON ${CLICKHOUSE_DATABASE}.* TO ${U}"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${Q} KEYED BY client_key FOR INTERVAL 100 YEAR MAX read_rows = 1 TO ${U}"

URL="${CLICKHOUSE_URL}&user=${U}&${QUEUE_SETTINGS}"
for table in t_default t_check
do
    echo "${table}"
    for batch in 1 2
    do
        # Fresh buckets for each table.
        for key in "${table}_a" "${table}_b"
        do
            ${CLICKHOUSE_CURL} -sS "${URL}&quota_key=${key}&query=INSERT+INTO+${table}+(x)+FORMAT+Values" --data-binary '(1)'
        done
        ${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE ${table}" 2>&1 | grep -v -F 'QUOTA_EXCEEDED'
        # The first flush exhausts the quota of both buckets, so the inserts of the second one are rejected.
        ${CLICKHOUSE_CLIENT} -q "SELECT 'batch ${batch}, rows:', count() FROM ${table}"
    done
done

echo "CTE over the inserted block"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE cte_src (x UInt64) ENGINE = Null"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE cte_dst (x UInt64) ENGINE = Memory"
${CLICKHOUSE_CLIENT} -q "CREATE MATERIALIZED VIEW cte_mv TO cte_dst AS WITH input AS (SELECT x FROM cte_src) SELECT x FROM input"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${CU}"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.* TO ${CU}"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${CQ} KEYED BY user_name FOR INTERVAL 100 YEAR MAX read_rows = 1 TO ${CU}"
# Exhaust the read quota with an unrelated query.
${CLICKHOUSE_CLIENT} --user "${CU}" -q "SELECT sum(number) FROM numbers(10)" 2>&1 | grep -o -m1 -F 'QUOTA_EXCEEDED'
for async in 0 1
do
    ${CLICKHOUSE_CLIENT} --user "${CU}" -q "INSERT INTO cte_src SETTINGS async_insert = ${async}, wait_for_async_insert = 1 VALUES (1)"
done
${CLICKHOUSE_CLIENT} -q "SELECT 'rows:', count() FROM cte_dst"

cleanup
