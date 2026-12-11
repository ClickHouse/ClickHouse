#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# With handle_error_mode = 'stream', a memory limit hit while reading a record after other records of the same block
# ends the block before that record, which is read again; only a record that does not fit alone becomes an error row.

DATA_DIR=${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}
rm -rf "${DATA_DIR:?}"
mkdir -p "${DATA_DIR}"/{fits,too_big,limit}

# One record of 10000 elements of FixedString(1024) fits into the memory limit, two do not; 40000 do not fit alone.
python3 -c "
record = lambda n: '{\"a\":[' + ','.join(['\"\"'] * n) + ']}\n'
open('${DATA_DIR}/fits/a.jsonl', 'w').write(record(10000) * 8)
open('${DATA_DIR}/limit/a.jsonl', 'w').write(record(10000) * 8)
open('${DATA_DIR}/too_big/a.jsonl', 'w').write(record(40000) * 8)
"

for name in fits too_big limit
do
    ${CLICKHOUSE_CLIENT} --allow_suspicious_fixed_string_types 1 --query "
        CREATE TABLE file_log_${name} (a Array(FixedString(1024)))
        ENGINE = FileLog('${DATA_DIR}/${name}', 'JSONEachRow')
        SETTINGS handle_error_mode = 'stream', max_threads = 1, max_block_size = 8, poll_max_batch_size = 8, poll_timeout_ms = 1000"
done

SETTINGS="stream_like_engine_allow_direct_select = 1, max_memory_usage = 67108864, max_untracked_memory = 1, max_threads = 1"
# The server sends progress and profile events from a thread charged to the same memory limit: keep it idle.
CLIENT="${CLICKHOUSE_CLIENT} --interactive_delay 1000000000"

function read_all()
{
    ${CLIENT} --query "
        SELECT count(), sum(length(a)), countIf(_error ILIKE '%memory limit exceeded%') FROM file_log_$1 SETTINGS ${SETTINGS}"
}

echo "fits"
read_all fits
# The stored offsets are at the end of the file: nothing is read twice.
read_all fits

echo "too_big"
read_all too_big

echo "limit"
${CLIENT} --query "SELECT length(a) FROM file_log_limit LIMIT 1 SETTINGS ${SETTINGS}"
# The records after the first one were not returned, so they are read now.
read_all limit

for name in fits too_big limit
do
    ${CLICKHOUSE_CLIENT} --query "DROP TABLE file_log_${name}"
done

rm -rf "${DATA_DIR:?}"
