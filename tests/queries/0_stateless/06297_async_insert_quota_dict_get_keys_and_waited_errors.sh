#!/usr/bin/env bash
# 1. A materialized view whose query reads through `dictGetKeys` (and no table) reads with the quota of the user who
#    inserts, so after a flush exhausts the `read_rows` quota of both buckets of a mixed-bucket flush, the next inserts
#    are rejected, as a synchronous insert is.
# 2. A flush that fails before it starts counts `errors` once per failed insert: an insert whose client waits for the
#    flush (`wait_for_async_insert = 1`) counts the error in its own query, not in the flush again.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Quotas and users are server-global entities, so scope the names to this test's database.
U="user_06297_${CLICKHOUSE_DATABASE}"
Q="quota_06297_${CLICKHOUSE_DATABASE}"
U2="user2_06297_${CLICKHOUSE_DATABASE}"
Q2="quota2_06297_${CLICKHOUSE_DATABASE}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${Q}"
    ${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${Q2}"
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${U}"
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${U2}"
}
cleanup

# The inserts stay in the queue until the flush is forced: the timeout is long and not adaptive.
QUEUE_SETTINGS="async_insert=1&async_insert_use_adaptive_busy_timeout=0&async_insert_busy_timeout_min_ms=600000&async_insert_busy_timeout_max_ms=600000"

${CLICKHOUSE_CLIENT} -q "CREATE TABLE src (x UInt64) ENGINE = Null"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE dst (ids Array(UInt64)) ENGINE = Memory"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE dict_src (id UInt64, attr UInt64) ENGINE = Memory"
${CLICKHOUSE_CLIENT} -q "INSERT INTO dict_src VALUES (1, 1), (2, 1), (3, 1), (4, 1)"
${CLICKHOUSE_CLIENT} -q "CREATE DICTIONARY dict (id UInt64, attr UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'dict_src' DB '${CLICKHOUSE_DATABASE}')) LIFETIME(0) LAYOUT(HASHED())"
# The view has no `SQL SECURITY`, so it runs as the user who inserts, with the quota of that user.
${CLICKHOUSE_CLIENT} -q "CREATE MATERIALIZED VIEW mv TO dst AS SELECT dictGetKeys('${CLICKHOUSE_DATABASE}.dict', 'attr', toUInt64(1)) AS ids FROM src"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${U}"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT, INSERT, dictGet ON ${CLICKHOUSE_DATABASE}.* TO ${U}"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${Q} KEYED BY client_key FOR INTERVAL 100 YEAR MAX read_rows = 1 TO ${U}"

URL="${CLICKHOUSE_URL}&user=${U}&wait_for_async_insert=0&${QUEUE_SETTINGS}"
insert_both_keys()
{
    for key in a b
    do
        ${CLICKHOUSE_CURL} -sS "${URL}&quota_key=${key}&query=INSERT+INTO+src+FORMAT+Values" -d '(1)'
    done
    ${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE src" 2>&1 | grep -v -F 'QUOTA_EXCEEDED'
}

echo "the first flush reads the dictionary and exhausts the quota of both buckets"
insert_both_keys
${CLICKHOUSE_CLIENT} -q "SELECT 'rows:', count() FROM dst"
${CLICKHOUSE_CLIENT} -q "SELECT quota_key, read_rows >= 1 FROM system.quotas_usage WHERE quota_name = '${Q}' AND quota_key IN ('a', 'b') ORDER BY quota_key"
echo "a synchronous insert is rejected"
${CLICKHOUSE_CLIENT} --user "${U}" --quota_key a -q "INSERT INTO src SETTINGS async_insert = 0 VALUES (1)" 2>&1 | grep -o -m1 -F 'QUOTA_EXCEEDED'
echo "and so are the asynchronous inserts of the next flush"
insert_both_keys
${CLICKHOUSE_CLIENT} -q "SELECT 'rows:', count() FROM dst"

${CLICKHOUSE_CLIENT} -q "CREATE TABLE err_src (x UInt64) ENGINE = MergeTree ORDER BY tuple()"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${U2}"
${CLICKHOUSE_CLIENT} -q "GRANT INSERT ON ${CLICKHOUSE_DATABASE}.err_src TO ${U2}"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${Q2} KEYED BY user_name FOR INTERVAL 100 YEAR MAX errors = 100 TO ${U2}"

URL2="${CLICKHOUSE_URL}&user=${U2}&${QUEUE_SETTINGS}"
# One insert waits for the flush, the other does not.
${CLICKHOUSE_CURL} -sS "${URL2}&wait_for_async_insert=1&query=INSERT+INTO+err_src+FORMAT+Values" -d '(1)' > /dev/null 2>&1 &
${CLICKHOUSE_CURL} -sS "${URL2}&wait_for_async_insert=0&query=INSERT+INTO+err_src+FORMAT+Values" -d '(2)'
until [ "$(${CLICKHOUSE_CLIENT} -q "SELECT sum(length(entries.query_id)) FROM system.asynchronous_inserts WHERE database = currentDatabase() AND table = 'err_src'")" -ge 2 ]
do
    sleep 0.1
done

# The flush fails before it starts: the column of the inserted data is renamed.
${CLICKHOUSE_CLIENT} -q "ALTER TABLE err_src RENAME COLUMN x TO z"
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE err_src" 2>&1 | grep -v -F 'NO_SUCH_COLUMN_IN_TABLE'
wait

echo "two failed inserts count two errors"
${CLICKHOUSE_CLIENT} -q "SELECT 'errors:', errors FROM system.quotas_usage WHERE quota_name = '${Q2}'"

cleanup
