#!/usr/bin/env bash
# A record cut after a key fails with `ATTEMPT_TO_READ_AFTER_EOF`, which is not a parse error code. It must not stop
# a FileLog table that streams into a materialized view: it is skipped and the records after it still arrive.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

logs_dir=${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}
mkdir -p "${logs_dir}"
rm -rf "${logs_dir:?}"/*

printf '{"a":1}\n{"a":\n{"a":3}\n{"a":4}\n' > "${logs_dir}/a.jsonl"

# One record per poll: the records after the cut one are read by later polls.
${CLICKHOUSE_CLIENT} -q "CREATE TABLE file_log (a UInt64) ENGINE = FileLog('${logs_dir}/a.jsonl', 'JSONEachRow') SETTINGS poll_max_batch_size = 1"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE dst (a UInt64) ENGINE = MergeTree ORDER BY a"
${CLICKHOUSE_CLIENT} -q "CREATE MATERIALIZED VIEW mv TO dst AS SELECT a FROM file_log"

for _ in {1..120}; do
    [ "$(${CLICKHOUSE_CLIENT} -q "SELECT countIf(a = 4) FROM dst")" -ge 1 ] && break
    sleep 0.5
done
${CLICKHOUSE_CLIENT} -q "SELECT countIf(a = 4) FROM dst"

${CLICKHOUSE_CLIENT} -q "DROP TABLE mv"
${CLICKHOUSE_CLIENT} -q "DROP TABLE dst"
${CLICKHOUSE_CLIENT} -q "DROP TABLE file_log"
rm -rf "${logs_dir:?}"
