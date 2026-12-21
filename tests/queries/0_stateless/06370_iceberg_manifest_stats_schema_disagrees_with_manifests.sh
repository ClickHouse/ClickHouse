#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg needs Avro and Parquet, which the fasttest build lacks.

# The file metrics of a column whose `metadata.json` schema disagrees with the manifests of its data files.
# `src/Storages/ObjectStorage/DataLakes/Iceberg/ManifestColumnStatistics.h` states the rule: the schema a file was
# written with says how its metrics are decoded, and the bounds are then converted to the current column type. A
# bound or a partition value that does not fit is dropped rather than wrapped, so the column falls back to the
# estimator's own guess instead of a range that excludes its own rows. Both edits below are schema changes that
# `ALTER TABLE ... MODIFY COLUMN` refuses ("Iceberg spec doesn't allow schema evolution to type Int32"), so only
# another writer can leave them behind.
# - T1: the current schema narrows `long` to `int`. The lower bound of `big` and the upper bound of `mixed` are
#   above 2^31 and do not convert; so is every identity partition value of `big`. `lo` fits and keeps its range.
# - T2: the schema the files were written with says `long` while their bounds are the 4 bytes of an `int`, so no
#   bounds can be read at all. `q` loses its range; `p` keeps its estimate because every row of a file holds the
#   file's identity partition value, which stands in for the missing bounds (and for the NULL partition says that
#   all of its rows are NULL).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./iceberg.lib
. "$CUR_DIR"/iceberg.lib

CLICKHOUSE_CLIENT_TRACE=${CLICKHOUSE_CLIENT/"--send_logs_level=${CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL}"/"--send_logs_level=trace"}

# The trace line is printed by join reordering, which the randomized settings can turn off. A hand-written
# metadata version is read only with the metadata files cache out of the way.
PINS="--query_plan_optimize_join_order_randomize=0 --query_plan_optimize_join_order_limit=10
    --use_hash_table_stats_for_join_reordering=0 --enable_join_runtime_filters=0 --enable_parallel_replicas=0
    --use_datalake_metadata_statistics=1 --use_statistics=1 --use_iceberg_metadata_files_cache=0"

# Prints `<column>: <distinct values>[ [null <fraction>]]` of the Iceberg side of a join, sorted by column name.
# The table function is read anew by every query: a table keeps the schemas of the metadata version it was read
# with, and rejects an edited one with `Iceberg schema with schema-id 0 is bound to two different schemas`.
estimates()
{
    local trace rc rows
    trace=$(${CLICKHOUSE_CLIENT_TRACE} ${PINS} --query "
        EXPLAIN SELECT $2 FROM icebergLocal('${LAKE}/$1') AS t JOIN dim ON t.k = dim.k" 2>&1 >/dev/null)
    rc=$?
    rows=$(echo "${trace}" | grep -oE "Estimated statistics for [A-Za-z]+ t: .*" | head -n 1 \
        | grep -oE '__table1\.[a-z_]+: [0-9]+( \[[^]]*\])?' | sort)
    # Without this the query errors are swallowed by the two greps and the run ends with no sign of why.
    if [ "${rc}" -ne 0 ] || [ -z "${rows}" ]; then
        echo "no estimates for $1: rc=${rc}"
        echo "${trace}" | grep -oE '^Code: [0-9]+' | head -n 1
        return 1
    fi
    echo "${rows}"
}

LAKE="${CLICKHOUSE_USER_FILES_UNIQUE}"
rm -rf "${LAKE}"
mkdir -p "${LAKE}"
trap 'rm -rf "${LAKE}"' EXIT   # cleanup as a trap, so it cannot mask the exit status of the test

${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "
    CREATE TABLE dim (k Int32) ENGINE = MergeTree ORDER BY k;
    INSERT INTO dim SELECT number FROM numbers(10);

    CREATE TABLE narrowed (big Int64, mixed Int64, lo Int64, k Int32)
        ENGINE = IcebergLocal('${LAKE}/narrowed') PARTITION BY big;
    INSERT INTO narrowed SELECT 10000000000 + intDiv(number, 50), 2147483640 + number % 20, number % 5,
        number % 10 FROM numbers(100);
    DETACH TABLE narrowed;

    CREATE TABLE unreadable (p Nullable(Int32), q Int32, k Int32)
        ENGINE = IcebergLocal('${LAKE}/unreadable') PARTITION BY p;
    INSERT INTO unreadable SELECT if(number % 4 = 3, NULL, 5 + number % 4), number % 5, number % 10 FROM numbers(40);
    DETACH TABLE unreadable;"

echo '--- T1 as written: 2 identity partition values of big, the 20 values of mixed, the 5 of lo'
estimates narrowed 't.big, t.mixed, t.lo'

iceberg_edit_metadata "${LAKE}/narrowed/metadata" \
    '.schemas += [(.schemas[0] | .["schema-id"] = 1 | .fields |= map(if .type == "long" then .type = "int" else . end))]
     | .["current-schema-id"] = 1' > /dev/null

echo '--- T1 narrowed to int: big and mixed fall back to the guess of 10, lo keeps its 5'
estimates narrowed 't.big, t.mixed, t.lo'

echo '--- T2 as written: 3 non-NULL identity partition values of p, the 5 values of q'
estimates unreadable 't.p, t.q'

iceberg_edit_metadata "${LAKE}/unreadable/metadata" \
    '.schemas |= map(.fields |= map(if .name == "p" or .name == "q" then .type = "long" else . end))' > /dev/null

echo '--- T2 widened to long: q falls back to the guess of 4, p keeps its 3 values and its NULL quarter'
estimates unreadable 't.p, t.q'
