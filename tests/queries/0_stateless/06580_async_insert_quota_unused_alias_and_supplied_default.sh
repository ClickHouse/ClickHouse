#!/usr/bin/env bash
# After another query exhausts the `read_rows` quota, an asynchronous insert is rejected before the flush only if it
# evaluates an expression that reads (here `dictGetKeys`), as the synchronous insert is:
# - an `ALIAS` column that nothing evaluated on write refers to is not computed, and neither is the `DEFAULT` of a
#   column the insert supplies: both inserts succeed;
# - an omitted `DEFAULT` column, and a `MATERIALIZED` column that refers to such an `ALIAS` column, are computed: both
#   inserts fail.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Quotas and users are server-global entities, so scope the names to this test's database.
U="user_06580_${CLICKHOUSE_DATABASE}"
Q="quota_06580_${CLICKHOUSE_DATABASE}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${Q}"
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${U}"
}
cleanup

DICT_GET="dictGetKeys('${CLICKHOUSE_DATABASE}.dict', 'attr', toUInt64(1))"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE dict_src (id UInt64, attr UInt64) ENGINE = Memory"
${CLICKHOUSE_CLIENT} -q "INSERT INTO dict_src VALUES (1, 1), (2, 1)"
${CLICKHOUSE_CLIENT} -q "CREATE DICTIONARY dict (id UInt64, attr UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'dict_src' DB '${CLICKHOUSE_DATABASE}')) LIFETIME(0) LAYOUT(HASHED())"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE t_default (x UInt64, ids Array(UInt64) DEFAULT ${DICT_GET}) ENGINE = Memory"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE t_alias (x UInt64, ids Array(UInt64) ALIAS ${DICT_GET}) ENGINE = Memory"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE t_alias_used (x UInt64, ids Array(UInt64) ALIAS ${DICT_GET}, n UInt64 MATERIALIZED length(ids)) ENGINE = Memory"
# Load the dictionary, so that the inserts do not read its source.
${CLICKHOUSE_CLIENT} -q "SYSTEM RELOAD DICTIONARY dict"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${U}"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT, INSERT, dictGet ON ${CLICKHOUSE_DATABASE}.* TO ${U}"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${Q} KEYED BY user_name FOR INTERVAL 100 YEAR MAX read_rows = 1 TO ${U}"

# Exhaust the read quota with an unrelated query.
${CLICKHOUSE_CLIENT} --user "${U}" -q "SELECT sum(number) FROM numbers(10)" 2>&1 | grep -o -m1 -F 'QUOTA_EXCEEDED'

run()
{
    local description=$1 query=$2
    for async in 0 1
    do
        echo -n "${description}, async_insert = ${async}: "
        ${CLICKHOUSE_CLIENT} --user "${U}" -q "${query} SETTINGS async_insert = ${async}, wait_for_async_insert = 1 VALUES ${3}" 2>&1 \
            | grep -o -m1 -F 'QUOTA_EXCEEDED' || echo 'OK'
    done
}

run "supplied DEFAULT" "INSERT INTO t_default (x, ids)" "(1, [])"
run "unused ALIAS" "INSERT INTO t_alias (x)" "(1)"
run "omitted DEFAULT" "INSERT INTO t_default (x)" "(1)"
run "ALIAS used by MATERIALIZED" "INSERT INTO t_alias_used (x)" "(1)"

${CLICKHOUSE_CLIENT} -q "SELECT 't_default', count() FROM t_default"
${CLICKHOUSE_CLIENT} -q "SELECT 't_alias', count() FROM t_alias"
${CLICKHOUSE_CLIENT} -q "SELECT 't_alias_used', count() FROM t_alias_used"

cleanup
