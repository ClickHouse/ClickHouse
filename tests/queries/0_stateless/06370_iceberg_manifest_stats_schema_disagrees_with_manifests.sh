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

# Prints `<column>: <distinct values>[ [null <fraction>]]` of the relation whose alias is $2 in the trace $1,
# sorted by column name. $3 is the return code of the client call that produced the trace.
one_table()
{
    local rows
    rows=$(echo "$1" | grep -oE "Estimated statistics for [A-Za-z]+ $2: .*" | head -n 1 \
        | grep -oE '__table1\.[a-z_]+: [0-9]+( \[[^]]*\])?' | sort)
    # Without this the query errors are swallowed by the two greps and the run ends with no sign of why.
    if [ "$3" -ne 0 ] || [ -z "${rows}" ]; then
        echo "no estimates for alias $2: rc=$3"
        echo "$1" | grep -oE '^Code: [0-9]+' | head -n 1
        return 1
    fi
    echo "${rows}"
}

# Both reads of one round go through a single client call: on the instrumented build of the coverage job every
# client start costs more than the queries, and nothing between the two reads touches the lake. The reads use the
# table function because a table keeps the schemas of the metadata version it was read with and rejects an edited
# one with `Iceberg schema with schema-id 0 is bound to two different schemas`.
round()
{
    local trace rc
    trace=$(${CLICKHOUSE_CLIENT_TRACE} ${PINS} --query "
        EXPLAIN SELECT t.big, t.mixed, t.lo FROM icebergLocal('${LAKE}/narrowed') AS t
            JOIN (SELECT toInt32(number) AS k FROM numbers(10)) AS d ON t.k = d.k;
        EXPLAIN SELECT s.p, s.q FROM icebergLocal('${LAKE}/unreadable') AS s
            JOIN (SELECT toInt32(number) AS k FROM numbers(10)) AS d ON s.k = d.k" 2>&1 >/dev/null)
    rc=$?
    local ok=0
    echo "--- T1 $1"
    one_table "${trace}" t "${rc}" || ok=1
    echo "--- T2 $2"
    one_table "${trace}" s "${rc}" || ok=1
    return ${ok}
}

# A test that a pull request adds must leave no table in its database, and it must be re-runnable in the same
# database. The join side is a `numbers` subquery rather than a table, and both Iceberg tables are dropped right
# after their `INSERT`, which removes their definitions as well. `iceberg_delete_data_on_drop` is off by default,
# so the drop keeps the lake; the lake directory is removed in a trap, which cannot mask the exit status.
LAKE="${CLICKHOUSE_USER_FILES_UNIQUE}"
rm -rf "${LAKE}"
mkdir -p "${LAKE}"
trap 'rm -rf "${LAKE}"' EXIT

${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --iceberg_delete_data_on_drop=0 --query "
    CREATE TABLE narrowed (big Int64, mixed Int64, lo Int64, k Int32)
        ENGINE = IcebergLocal('${LAKE}/narrowed') PARTITION BY big;
    INSERT INTO narrowed SELECT 10000000000 + intDiv(number, 50), 2147483640 + number % 20, number % 5,
        number % 10 FROM numbers(100);
    DROP TABLE narrowed SYNC;

    CREATE TABLE unreadable (p Nullable(Int32), q Int32, k Int32)
        ENGINE = IcebergLocal('${LAKE}/unreadable') PARTITION BY p;
    INSERT INTO unreadable SELECT if(number % 4 = 3, NULL, 5 + number % 4), number % 5, number % 10 FROM numbers(40);
    DROP TABLE unreadable SYNC;"

round 'as written: 2 identity partition values of big, the 20 values of mixed, the 5 of lo' \
      'as written: 3 non-NULL identity partition values of p, the 5 values of q' || exit 1

iceberg_edit_metadata "${LAKE}/narrowed/metadata" \
    '.schemas += [(.schemas[0] | .["schema-id"] = 1 | .fields |= map(if .type == "long" then .type = "int" else . end))]
     | .["current-schema-id"] = 1' > /dev/null

iceberg_edit_metadata "${LAKE}/unreadable/metadata" \
    '.schemas |= map(.fields |= map(if .name == "p" or .name == "q" then .type = "long" else . end))' > /dev/null

round 'narrowed to int: big and mixed fall back to the guess of 10, lo keeps its 5' \
      'widened to long: q falls back to the guess of 4, p keeps its 3 values and its NULL quarter' || exit 1
