#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel-replicas
# Tag no-fasttest: Iceberg needs Avro, Parquet and ORC, which the fasttest build lacks.
# Tag no-parallel-replicas: asserts on `ProfileEvents` of the initial query

# Fixture written by Spark 4.0.0 with Iceberg 1.11.0. `s` is an optional struct with the required fields `x string` and
# `d date`; it is NULL in rows 1 and 5, ('us', 2020-01-01) in row 2 and ('fr', 2021-01-01) in row 3.
# `identity`: partitioned by `s.x`.
# `days`: partitioned by `id_mod, days(s.d)`. The second snapshot adds a manifest with row 9 (`s.d` = 2022-01-01) and was
# committed after `s.d` became optional.
# `orc`: not partitioned, one ORC data file.
# `orc_top_k`: not partitioned, one manifest with 8 ORC data files, `s` has the required fields `x string` and `n int`. Six
# files have `s.n` from 5 to 104. One has rows 1 and 5 with a NULL `s`, and `s.n` = 700 and 1000 in rows 2 and 3. The last one
# has `s.n` = 800 and 900. In `v3.metadata.json` the field `s.n` is optional; the files were written before that.
# `sorted`: not partitioned, one Parquet data file sorted by `s.n ASC NULLS LAST`: `s.n` = -50, -5 and 700, then rows 1 and 5.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

LAKE="${CLICKHOUSE_USER_FILES_UNIQUE}"
rm -rf "${LAKE}"
cp -r "${CUR_DIR}/data_minio/iceberg_null_struct" "${LAKE}"

FIRST_SNAPSHOT_OF_DAYS=8870897893950164077

SQL="SELECT id, s.x FROM icebergLocal('${LAKE}/identity', 'Parquet') ORDER BY id;"

function check()
{
    local name=$1 table=$2 format=$3 predicate=$4 snapshot=${5:+iceberg_snapshot_id = $5,}
    for pruning in 1 0; do
        SQL+="
            SELECT \$\$${name}: ${predicate}\$\$, 'pruning ${pruning}', groupArray(id)
            FROM (SELECT id FROM icebergLocal('${LAKE}/${table}', '${format}') WHERE ${predicate} ORDER BY id)
            SETTINGS use_iceberg_partition_pruning = ${pruning}, use_iceberg_manifest_list_partition_pruning = ${pruning},
                ${snapshot} log_comment = \$\$pruning ${pruning}, ${name}: ${predicate}\$\$;"
    done
}

for predicate in "s.x = ''" "s.x = 'us'"; do
    check identity identity Parquet "${predicate}"
done
for predicate in "s.d < '2000-01-01'" "s.d > '2020-06-01'" "id_mod = 0 AND s.d < '2000-01-01'"; do
    check days days Parquet "${predicate}"
done
check 'days, first snapshot' days Parquet "s.d < '2000-01-01'" ${FIRST_SNAPSHOT_OF_DAYS}
for predicate in "s.x = ''" 'id = 100'; do
    check orc orc ORC "${predicate}"
done

# With the default format of the table function (Parquet) the files are taken in the order of their bounds; they are read as ORC.
for version in v2 v3; do
    for order in 's.n, id LIMIT 2' 's.n DESC, id LIMIT 1'; do
        for pruning in 1 0; do
            SQL+="
                SELECT 'orc_top_k ${version}: ORDER BY ${order}', 'pruning ${pruning}', groupArray(id)
                FROM (
                    SELECT id
                    FROM icebergLocal('${LAKE}/orc_top_k', SETTINGS iceberg_metadata_file_path = 'metadata/${version}.metadata.json')
                    ORDER BY ${order})
                SETTINGS use_iceberg_top_k_file_pruning = ${pruning}, use_top_k_dynamic_filtering = 1,
                    query_plan_max_limit_for_top_k_optimization = 1000, use_query_condition_cache = 0, max_threads = 1,
                    log_comment = 'top k ${version}, pruning ${pruning}: ${order}';"
        done
    done
done

# No `id` in ORDER BY: with a second column every block is sorted again, which hides a wrong order of the file.
for in_order in 1 0; do
    SQL+="
        SELECT 'sorted: ORDER BY s.n', 'read in order ${in_order}', groupArray(n)
        FROM (SELECT s.n AS n FROM icebergLocal('${LAKE}/sorted', 'Parquet') ORDER BY s.n)
        SETTINGS optimize_read_in_order = ${in_order}, max_threads = 1;"
done

SQL+="
    SYSTEM FLUSH LOGS query_log;
    SELECT 'files pruned by partition, files pruned by min/max, manifests pruned';
    SELECT
        log_comment,
        ProfileEvents['IcebergPartitionPrunedFiles'],
        ProfileEvents['IcebergMinMaxIndexPrunedFiles'],
        ProfileEvents['IcebergPartitionPrunedManifestFiles']
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND startsWith(log_comment, 'pruning 1, ')
    ORDER BY log_comment;
    SELECT 'files skipped by ORDER BY ... LIMIT';
    SELECT log_comment, ProfileEvents['IcebergTopKPrunedFiles']
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'top k %, pruning 1: s.n, id LIMIT 2'
    ORDER BY log_comment;"

${CLICKHOUSE_CLIENT} --format TSVRaw --query "${SQL}"

rm -rf "${LAKE}"
