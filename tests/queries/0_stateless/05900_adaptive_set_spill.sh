#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

LOCAL_DIR=$(mktemp -d "${CLICKHOUSE_TMP}/adaptive-set-spill.XXXXXX")
trap 'rm -rf "${LOCAL_DIR}"' EXIT

cat > "${LOCAL_DIR}/query-log.yaml" <<'YAML'
query_log:
    database: system
    table: query_log
    engine: "ENGINE = Memory"
YAML

# The adaptive build of the sets of `IN` with exact memory tracking. With a threshold of 1 byte, a set whose keys
# take more than 1 MiB goes to disk with its first routed chunk, and a smaller set when the query first probes it.
# Failing queries do not stop the others, and the report tells how each one ended.
${CLICKHOUSE_LOCAL} --path "${LOCAL_DIR}" --config-file "${LOCAL_DIR}/query-log.yaml" --log_queries 1 \
    --enable_adaptive_set 1 --max_threads 4 --max_threads_min_free_memory_per_thread 0 --max_untracked_memory 0 \
    --max_bytes_ratio_before_external_set 0 --send_logs_level trace --ignore-error --multiquery \
    2> "${LOCAL_DIR}/log" <<'SQL'
SET max_bytes_before_external_set = 1;

-- Both `IN` and `NOT IN` look up numbers in a set on disk.
WITH keys AS (SELECT number * 3 FROM numbers(300000))
SELECT 'numbers', countIf(x IN keys), countIf(x NOT IN keys) FROM (SELECT if(number % 10 = 0, NULL, number) AS x FROM numbers(1000000))
SETTINGS log_comment = 'numbers';

-- The streams buffer 20 MB of fingerprints, within the threshold of 64 MiB, but their hash table would take more
-- than 64 MiB, so the fingerprints go to disk before the table is built.
SELECT 'form over the threshold', count() FROM numbers(1000000) WHERE intHash64(number) IN (SELECT intHash64(number * 3) FROM numbers(2500000))
SETTINGS max_bytes_before_external_set = 67108864, log_comment = 'form over the threshold';

-- On the first probe a small set writes its table, bitmap or flags for the short keys to disk.
SELECT 'small table', count() FROM numbers(100000) WHERE number IN (SELECT number * 1003 FROM numbers(1000))
SETTINGS max_block_size = 10000, log_comment = 'small table';
SELECT 'small bitmap', count() FROM numbers(100000) WHERE number IN (SELECT 1000 + number * 3 FROM numbers(1000))
SETTINGS max_block_size = 10000, log_comment = 'small bitmap';
SELECT 'keys of 1 byte', count() FROM numbers(100000) WHERE toUInt8(number) IN (SELECT toUInt8(number * 3) FROM numbers(1000))
SETTINGS max_block_size = 10000, log_comment = 'keys of 1 byte';
SELECT 'keys of 2 bytes', count() FROM numbers(100000) WHERE toInt16(number) IN (SELECT toInt16(number * 3 - 1000) FROM numbers(1000))
SETTINGS max_block_size = 10000, log_comment = 'keys of 2 bytes';

-- The limits count the distinct keys on disk and their bytes, 8 for each number: reaching them passes, and
-- exceeding them throws.
SELECT 'rows limit', count() FROM numbers(10) WHERE number IN (SELECT number % 200000 FROM numbers(400000))
SETTINGS max_rows_in_set = 200000, log_comment = 'rows limit reached';
SELECT 'rows limit', count() FROM numbers(10) WHERE number IN (SELECT number % 200001 FROM numbers(400000))
SETTINGS max_rows_in_set = 200000, log_comment = 'rows limit exceeded';
SELECT 'bytes limit', count() FROM numbers(10) WHERE number IN (SELECT number FROM numbers(200000))
SETTINGS max_bytes_in_set = 1600000, log_comment = 'bytes limit reached';
SELECT 'bytes limit', count() FROM numbers(10) WHERE number IN (SELECT number FROM numbers(200000))
SETTINGS max_bytes_in_set = 1599999, log_comment = 'bytes limit exceeded';

-- A set on disk has no keys for the analysis of the primary key, which then reads every granule.
CREATE TABLE t (k Int64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 64;
INSERT INTO t SELECT number - 100000 FROM numbers(200000);
SELECT 'elements', count(), sum(k) FROM t WHERE k IN (SELECT toInt64(number * 7) - 100000 FROM numbers(300000))
SETTINGS log_comment = 'elements';

-- For each query: how it ended, the sets spilled, and whether they wrote files.
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, if(type = 'QueryFinish', 'finished', errorCodeToName(exception_code)), ProfileEvents['SetsSpilledToDisk'],
    ProfileEvents['ExternalSetWritePart'] > 0
FROM system.query_log
WHERE type IN ('QueryFinish', 'ExceptionWhileProcessing') AND log_comment != '' AND current_database = currentDatabase()
ORDER BY event_time_microseconds;
SQL

# The sets that switched to disk while they were built and while they were used.
printf 'while built %d, while used %d\n' \
    "$(grep -c 'Switching the set of IN to external mode while it is built' "${LOCAL_DIR}/log" || true)" \
    "$(grep -c 'Switching the set of IN to external mode while it is used' "${LOCAL_DIR}/log" || true)"
