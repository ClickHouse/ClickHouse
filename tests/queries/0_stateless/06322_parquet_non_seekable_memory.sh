#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: S3 is not available in fasttest

# A non-seekable `Parquet` input (a pipe, a file compressed as a whole, an HTTP request body) is loaded into memory.
# That copy must cost about the file size (162 MiB here): it grew by doubling to a 512 MiB buffer (768 MiB while
# growing), which failed these reads. And the file in memory must be read in small ranges, as a local file: an `s3`
# file used the thresholds of remote reads, which copied much more of it into read buffers.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -eo pipefail

DATA_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.parquet.zst"
S3_FILE="http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}.parquet.zst"
STDERR_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.stderr"
trap 'rm -f "${DATA_FILE}" "${STDERR_FILE}"' EXIT

GENERATE="SELECT number AS n FROM numbers(17000000)"
CHECK="SELECT count(), sum(n), sum(cityHash64(n))"
COLUMNS="number AS c1"
for i in $(seq 2 16); do COLUMNS+=", number * $i AS c$i"; done
GENERATE_WIDE="SELECT ${COLUMNS} FROM numbers(1200000)"
WRITE_SETTINGS="--output_format_parquet_compression_method=none"
# `operator new` does not throw on the limit by default; with `max_untracked_memory = 0` the next allocation, even
# a small one, notices an oversized buffer.
LIMITS="--max_memory_usage 400Mi --max_untracked_memory 0"
# Measured query peaks for max_threads 1-256: 209-285 MiB, 770-813 MiB before the fix, and 374-379 MiB for the `s3`
# file read with the thresholds of remote reads.
MAX_PEAK=$((330 << 20))

# Prints the result. Prints stderr and exits with an error if the query fails, or stderr has anything but the peaks
# (one per query, the checked one last), or the last peak is not between 0 and `MAX_PEAK`.
check()
{
    ${CLICKHOUSE_LOCAL} ${LIMITS} --memory-usage "$@" 2>"${STDERR_FILE}" \
        || { cat "${STDERR_FILE}"; echo "The query failed"; exit 1; }
    local peak
    peak=$(tail -n1 "${STDERR_FILE}")
    if grep -qvE '^[0-9]+$' "${STDERR_FILE}" || ! (( peak > 0 && peak < MAX_PEAK )); then
        cat "${STDERR_FILE}"
        echo "Expected only peaks on stderr, the last one between 0 and ${MAX_PEAK}, got '${peak}'"
        exit 1
    fi
}

${CLICKHOUSE_LOCAL} ${WRITE_SETTINGS} -q "${GENERATE} INTO OUTFILE '${DATA_FILE}' TRUNCATE FORMAT Parquet"
${CLICKHOUSE_LOCAL} ${WRITE_SETTINGS} --s3_truncate_on_insert 1 \
    -q "INSERT INTO FUNCTION s3('${S3_FILE}', 'test', 'testtest', Parquet) ${GENERATE_WIDE}"

# A pipe, a file compressed as a whole with the structure given, and the same with the schema inferred (which reads
# the file twice).
${CLICKHOUSE_LOCAL} ${WRITE_SETTINGS} -q "${GENERATE} FORMAT Parquet" \
    | check --input-format Parquet --structure 'n UInt64' -q "${CHECK} FROM table"
check -q "${CHECK} FROM file('${DATA_FILE}', Parquet, 'n UInt64')"
check -q "${CHECK} FROM file('${DATA_FILE}', Parquet)"

# A file compressed as a whole in S3, with 16 columns in 2 row groups.
check -q "SELECT count(), sum(cityHash64(*)) FROM s3('${S3_FILE}', 'test', 'testtest', Parquet)"
