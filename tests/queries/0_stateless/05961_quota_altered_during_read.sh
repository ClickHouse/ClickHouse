#!/usr/bin/env bash
# A quota altered while a query is reading keeps being charged for the rest of the read. Every change of a quota,
# even a rename, replaces its intervals and copies their usage once, so a query that kept charging the replaced
# intervals would lose its later reads, and the next query would exceed the limit.
#
# The charge is compared with a margin: a block charged between the copy of the usage and the publication of the
# new intervals goes to the replaced ones.
# `ast_fuzzer_runs` is pinned because a fuzzed re-execution would be charged to the same quota.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

USER="u_${CLICKHOUSE_TEST_UNIQUE_NAME}"
QUOTA="q_${CLICKHOUSE_TEST_UNIQUE_NAME}"

${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${QUOTA}, ${QUOTA}_renamed"
${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${USER}"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${USER}"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON system.* TO ${USER}"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${QUOTA} KEYED BY user_name FOR INTERVAL 100 YEAR MAX read_rows = 1500 TO ${USER}"

${CLICKHOUSE_CLIENT} --user "${USER}" -q "SELECT sum(number + sleepEachRow(0.002)) FROM numbers(1000) FORMAT Null
    SETTINGS max_block_size = 10, max_threads = 1, ast_fuzzer_runs = 0" &

for _ in {1..100}
do
    read_rows=$(${CLICKHOUSE_CLIENT} -q "SELECT ifNull(sum(read_rows), 0) FROM system.quotas_usage WHERE quota_name = '${QUOTA}'")
    [ "${read_rows:-0}" -gt 0 ] && break
    sleep 0.02
done

${CLICKHOUSE_CLIENT} -q "ALTER QUOTA ${QUOTA} RENAME TO ${QUOTA}_renamed"
wait

${CLICKHOUSE_CLIENT} -q "SELECT read_rows BETWEEN 900 AND 1000 FROM system.quotas_usage WHERE quota_name = '${QUOTA}_renamed'"
${CLICKHOUSE_CLIENT} --user "${USER}" -q "SELECT sum(number) FROM numbers(1000) FORMAT Null SETTINGS ast_fuzzer_runs = 0" 2>&1 | grep -o -m1 "QUOTA_EXCEEDED"

${CLICKHOUSE_CLIENT} -q "DROP QUOTA ${QUOTA}_renamed"
${CLICKHOUSE_CLIENT} -q "DROP USER ${USER}"
