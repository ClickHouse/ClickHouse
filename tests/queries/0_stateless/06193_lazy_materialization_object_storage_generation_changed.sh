#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-parallel-replicas
# Tag no-fasttest: IcebergLocal needs the USE_AVRO build option
# Tag no-parallel: SYSTEM ENABLE FAILPOINT is system-global, a concurrent reader of object storage would park in it too
# Tag no-parallel-replicas: with parallel replicas the table is read by ReadFromCluster, which builds no lazy object storage read step

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Lazy materialization over object storage reads the columns that only the surviving rows need in a
# second pass over the same data files. That pass must prove it sees the same generation of every
# file as the main pass did, otherwise it would combine rows of two versions of a file. So it probes
# the metadata of each object and compares it with the metadata the main pass captured (see
# `LazyRowsObjectIterator::validateObjectGeneration`). When the probe shows another object, or finds
# no object at all, the query fails with S3_OBJECT_CHANGED_DURING_READ instead of returning rows of
# mixed generations (the behaviour is specified by the comments at
# src/Processors/Sources/LazyReadFromObjectStorageSource.cpp:62-65 and :85-91); the way to switch
# the second pass off is `query_plan_optimize_lazy_materialization_for_object_storage`.
# Each mutation below is applied while the main pass is parked in a failpoint, so no timing is
# involved: the metadata is already captured and the lazy pass has not run yet.

TABLE="t_${CLICKHOUSE_DATABASE}_lazy_gen"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"
FP="object_storage_source_pause_before_virtual_columns"
OUT="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.out"

trap '${CLICKHOUSE_CLIENT} -q "SYSTEM DISABLE FAILPOINT ${FP}"; rm -rf "${TABLE_PATH}" "${OUT}"' EXIT

# The three `query_plan_*` settings are pinned because the settings randomizer may turn the
# optimization off (`query_plan_optimize_lazy_materialization`, `query_plan_max_limit_for_lazy_materialization`).
LAZY=(--query_plan_optimize_lazy_materialization=1
      --query_plan_max_limit_for_lazy_materialization=0
      --query_plan_optimize_lazy_materialization_for_object_storage=1)
# `_etag` is requested so that the metadata of the main pass is a stat of the object. Without it the
# size recorded in the Iceberg manifest is used instead (`tryMakeObjectMetadataFromTableRecords`),
# which describes no generation of the object and is accepted without a probe.
# `use_query_cache` is pinned in the query itself, not on the command line: the three reads below are
# the same query, so with the cache on the first one would answer the other two from the cache and
# they would never reach the storage pipeline and its failpoint. A SETTINGS clause wins over a value
# that the environment put into CLICKHOUSE_CLIENT_OPT (as the cache-enabled stress runs do), while a
# repeated command line option is rejected unless --allow_repeated_settings happens to be set.
QUERY="SELECT k, s, _etag != '' FROM ${TABLE} ORDER BY k LIMIT 3 SETTINGS use_query_cache = 0"

${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE ${TABLE} (k Int64, s String) ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet')"
# One row group, so the main pass parks in the failpoint once.
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --output_format_parquet_row_group_size=1000 -q "
    INSERT INTO ${TABLE} SELECT number AS k, concat('val_', toString(number)) AS s FROM numbers(100)"

echo '-- the deferred column is read by a lazy object storage step'
${CLICKHOUSE_CLIENT} "${LAZY[@]}" -q "
    SELECT countIf(explain LIKE '%LazilyReadFromObjectStorage%') FROM (EXPLAIN ${QUERY})"

echo '-- an unchanged data file: the reread returns the deferred column'
${CLICKHOUSE_CLIENT} "${LAZY[@]}" -q "${QUERY}"

# Starts the query, waits until its main pass has read a chunk and parked in the failpoint, applies
# "$@" to the data file, lets the query finish, and prints the name of the error it reported.
# The timeout only bounds a wait that would otherwise be unbounded if the query failed before the
# failpoint; a run that needs it fails the test instead of hanging.
run_with_mutation()
{
    ${CLICKHOUSE_CLIENT} -q "SYSTEM ENABLE FAILPOINT ${FP}"
    ${CLICKHOUSE_CLIENT} "${LAZY[@]}" -q "${QUERY}" > "${OUT}" 2>&1 &
    timeout 60 ${CLICKHOUSE_CLIENT} -q "SYSTEM WAIT FAILPOINT ${FP} PAUSE"
    "$@"
    ${CLICKHOUSE_CLIENT} -q "SYSTEM DISABLE FAILPOINT ${FP}"
    wait
    grep -o -m1 'S3_OBJECT_CHANGED_DURING_READ' "${OUT}" || cat "${OUT}"
}

# The ETag of a local object is `(mtime, inode, size)`, so a new modification time is already
# another generation of the same path: the probe can no longer prove the file did not change.
echo '-- the data file has a new ETag, so the reread is not the generation the main pass read'
run_with_mutation touch -d @1000000000 "${TABLE_PATH}"data/*.parquet

echo '-- the data file is gone: the reread cannot be proven to see one generation'
run_with_mutation rm -f "${TABLE_PATH}"data/*.parquet

${CLICKHOUSE_CLIENT} -q "DROP TABLE ${TABLE}"
