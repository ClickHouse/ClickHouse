#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: delta-kernel pulls in extra dependencies.
# Tag no-msan: delta-kernel-rs (Rust) is not built under MSan, so DeltaLakeLocal is absent.

# Regression test for https://github.com/ClickHouse/ClickHouse/issues/112096
# An error of the _delta_log commit does not mean that the commit is absent: the response can be lost, or a retried
# conditional PUT collides with the entry that its first attempt stored. Both DeltaLake sinks used to delete their data
# files after any such error, so the committed version referenced objects that no longer existed: every SELECT failed
# and the rows were gone. The log entry of the version now tells whether the commit took effect.
#
# Case A: an error after the log write. The entry adds the files of the INSERT, so the INSERT succeeds.
# Case B: an error before the commit starts. The data files are deleted.
# Case C: an error of the commit, and there is no log entry. A request can still be in flight, so the outcome is unknown
# and the data files are kept.
#
# The empty Delta tables are bootstrapped by hand (a v0 _delta_log with only protocol +
# metaData), because ClickHouse cannot initialize a Delta transaction log itself, and because a
# partitioned Delta table cannot be created through CREATE at all.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

ROOT="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_delta_unknown"
trap 'rm -rf "${ROOT}" 2>/dev/null' EXIT
rm -rf "${ROOT}"

PROTOCOL_DEFAULT='{"minReaderVersion":1,"minWriterVersion":2}'

# Create an empty Delta table at $1 with the given JSON schema string ($2) and partitionColumns
# array ($3), using a minimal v0 transaction log (what delta-rs writes for an empty overwrite).
# $4 is the protocol action, PROTOCOL_DEFAULT if absent.
bootstrap() {
    local path="$1"
    local schema="$2"
    local partition_cols="$3"
    local protocol="${4:-${PROTOCOL_DEFAULT}}"
    mkdir -p "${path}/_delta_log"
    cat > "${path}/_delta_log/00000000000000000000.json" <<EOF
{"protocol":${protocol}}
{"metaData":{"id":"${CLICKHOUSE_DATABASE}-$(basename "${path}")","format":{"provider":"parquet","options":{}},"schemaString":"${schema}","partitionColumns":${partition_cols},"configuration":{},"createdTime":1700000000000}}
EOF
}

# yes/no rather than a match count, so an extra stack-trace line cannot move the number.
has() {
    if printf '%s' "$1" | grep -qF "$2"; then echo "yes"; else echo "no"; fi
}

# How many files the warning line actually names. The names themselves are per-writer UUIDs, so
# they cannot be matched literally; restricting the count to that one line keeps any other
# stderr line from contributing to it.
count_retained() {
    printf '%s' "$1" | grep -F 'keeping the' | grep -o '\.parquet' | wc -l | tr -d ' '
}

# Absolute number of data files physically present under the table root. Never a lower bound:
# "at least one survived" is satisfied by a single survivor out of many deleted files.
count_parquet() {
    find "$1" -name '*.parquet' -type f 2>/dev/null | wc -l | tr -d ' '
}

# Absolute number of commits in the log. The v0 bootstrap counts as one.
count_commits() {
    find "$1/_delta_log" -name '*.json' -type f 2>/dev/null | wc -l | tr -d ' '
}

SCHEMA_PLAIN='{\"type\":\"struct\",\"fields\":[{\"name\":\"c0\",\"type\":\"integer\",\"nullable\":false,\"metadata\":{}}]}'
SCHEMA_PART='{\"type\":\"struct\",\"fields\":[{\"name\":\"c0\",\"type\":\"integer\",\"nullable\":false,\"metadata\":{}},{\"name\":\"part\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]}'

# $1 = table dir, $2 = failpoint name, $3 = SELECT feeding the INSERT.
# The failpoint is armed in the same process as the INSERT: the registry is process-global, and
# clickhouse-local is a separate process, which is what keeps this test parallel-safe.
# CLICKHOUSE_LOCAL carries no log-level flag of its own (shell_config.sh only puts
# --send_logs_level into CLICKHOUSE_CLIENT_OPT), so ask for warnings explicitly to see the line
# naming the retained files. Every assertion over this output is a yes/no or comes from find, so
# the extra lines cannot move one.
insert_with_failpoint() {
    ${CLICKHOUSE_LOCAL} --allow_delta_lake_writes=1 --send_logs_level=warning --query "
        SYSTEM ENABLE FAILPOINT $2;
        INSERT INTO FUNCTION deltaLakeLocal('$1') $3;
    " 2>&1 && echo "INSERT succeeded"
}

# A FRESH clickhouse-local process for every read back: no failpoint left armed and no cached
# snapshot. sum(c0) and the row list must open the data files. count() alone would be a VACUOUS
# oracle here -- DeltaLakeMetadataDeltaKernel::totalRows answers it from the log's numRecords
# stats, so it returns 6 even with every parquet file deleted.
read_sum() {
    ${CLICKHOUSE_LOCAL} --query "SELECT sum(c0) FROM deltaLakeLocal('$1')" 2>&1 | tail -1
}
read_rows() {
    ${CLICKHOUSE_LOCAL} --query "SELECT arraySort(groupArray(c0)) FROM deltaLakeLocal('$1')" 2>&1 | tail -1
}

for layout in plain partitioned; do
    if [ "${layout}" = "plain" ]; then
        # 6 rows (c0 = 0..5, sum 15) in one data file.
        SCHEMA="${SCHEMA_PLAIN}"
        PARTITION_BY='[]'
        SELECT="SELECT number::Int32 AS c0 FROM numbers(6)"
        FILES=1
    else
        # The same rows over 2 partitions, so 2 data files. A space needs URI encoding but no Hive escaping, so the two
        # forms of the partition directory differ, and the log entry has the encoded one (`part=a%20b`).
        SCHEMA="${SCHEMA_PART}"
        PARTITION_BY='["part"]'
        SELECT="SELECT number::Int32 AS c0, if(number % 2 = 0, 'a b', 'c d') AS part FROM numbers(6)"
        FILES=2
    fi

    echo "==== Case A, ${layout}: the commit reached the log and only the response was lost ===="
    T="${ROOT}/a_${layout}"
    bootstrap "${T}" "${SCHEMA}" "${PARTITION_BY}"
    ERR=$(insert_with_failpoint "${T}" delta_lake_commit_response_lost "${SELECT}")
    echo "the commit reported an error: $(has "${ERR}" 'Failpoint for a lost commit response')"
    echo "found in the log: $(has "${ERR}" 'the log entry of version 1 adds its data files, so it took effect')"
    echo "INSERT succeeded: $(has "${ERR}" 'INSERT succeeded')"
    echo "sum(c0) after reopen: $(read_sum "${T}") (expected 15)"
    echo "rows after reopen: $(read_rows "${T}") (expected [0,1,2,3,4,5])"
    echo "data files kept: $(count_parquet "${T}") (expected ${FILES})"
    echo "commits in log: $(count_commits "${T}") (expected 2)"

    echo "==== Case B, ${layout}: the commit was not started ===="
    T="${ROOT}/b_${layout}"
    bootstrap "${T}" "${SCHEMA}" "${PARTITION_BY}"
    ERR=$(insert_with_failpoint "${T}" delta_lake_commit_fail_before_log_write "${SELECT}")
    echo "INSERT succeeded: $(has "${ERR}" 'INSERT succeeded')"
    echo "failed for the injected reason: $(has "${ERR}" 'Failpoint for a commit failure before the log write')"
    echo "reported as unknown outcome: $(has "${ERR}" 'UNKNOWN_STATUS_OF_TRANSACTION')"
    echo "data files removed: $(count_parquet "${T}") (expected 0)"
    echo "commits in log: $(count_commits "${T}") (expected 1)"
    echo "rows readable: $(read_rows "${T}") (expected [])"

    echo "==== Case C, ${layout}: the commit reported an error and there is no log entry ===="
    T="${ROOT}/c_${layout}"
    bootstrap "${T}" "${SCHEMA}" "${PARTITION_BY}"
    ERR=$(insert_with_failpoint "${T}" delta_lake_commit_request_lost "${SELECT}")
    echo "INSERT succeeded: $(has "${ERR}" 'INSERT succeeded')"
    echo "reported as unknown outcome: $(has "${ERR}" 'UNKNOWN_STATUS_OF_TRANSACTION')"
    echo "original error chained: $(has "${ERR}" 'Failpoint for a lost commit request')"
    echo "retained files logged: $(has "${ERR}" "keeping the ${FILES} data file(s) written for it")"
    echo "retained files named: $(count_retained "${ERR}") (expected ${FILES})"
    if [ "${layout}" = "partitioned" ]; then
        # The names must be the object keys, not the encoded form of the log entry.
        W=$(printf '%s' "${ERR}" | grep -F 'keeping the')
        echo "retained files carry the physical partition dirs: $(has "${W}" 'part=a b/')/$(has "${W}" 'part=c d/'), encoded form absent: $(has "${W}" 'part=a%20b/')"
    fi
    echo "data files kept: $(count_parquet "${T}") (expected ${FILES})"
    echo "commits in log: $(count_commits "${T}") (expected 1)"
    echo "rows readable: $(read_rows "${T}") (expected [])"
done

echo "==== NDV statistics: the file that the log can reference is never deleted ===="
# The first INSERT writes a statistics file, and the second one replaces it. The old file is removed only if the commit
# took effect, and the new one only if it did not.
for failpoint in delta_lake_commit_response_lost delta_lake_commit_fail_before_log_write delta_lake_commit_request_lost; do
    T="${ROOT}/ndv_${failpoint}"
    bootstrap "${T}" "${SCHEMA_PLAIN}" '[]' '{"minReaderVersion":1,"minWriterVersion":7,"writerFeatures":["domainMetadata"]}'
    SELECT="SELECT number::Int32 AS c0 FROM numbers(6) SETTINGS delta_lake_write_table_statistics_ndv = 1"
    ${CLICKHOUSE_LOCAL} --allow_delta_lake_writes=1 --query "INSERT INTO FUNCTION deltaLakeLocal('${T}') ${SELECT}"
    insert_with_failpoint "${T}" "${failpoint}" "${SELECT}" > /dev/null
    REFERENCED=$(cat "${T}"/_delta_log/*.json | grep -o '[0-9a-f-]*\.puffin' | tail -1)
    echo "${failpoint}: statistics files: $(find "${T}/_clickhouse_statistics" -name '*.puffin' | wc -l | tr -d ' '), referenced one exists: $([ -f "${T}/_clickhouse_statistics/${REFERENCED:-none}" ] && echo yes || echo no)"
done

echo "==== control: an INSERT with no failpoint commits and reads back ===="
bootstrap "${ROOT}/ok" "${SCHEMA_PLAIN}" '[]'
${CLICKHOUSE_LOCAL} --allow_delta_lake_writes=1 --query "
    INSERT INTO FUNCTION deltaLakeLocal('${ROOT}/ok') SELECT number::Int32 AS c0 FROM numbers(6);
"
echo "control: sum(c0): $(read_sum "${ROOT}/ok") (expected 15)"
echo "control: data files: $(count_parquet "${ROOT}/ok") (expected 1)"
echo "control: commits in log: $(count_commits "${ROOT}/ok") (expected 2)"
