#!/usr/bin/env bash
# Tags: no-fasttest
# Random settings limits: output_format_parquet_write_page_index=(1, 1)

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PREFIX="${CLICKHOUSE_TEST_UNIQUE_NAME}"
NAN="${PREFIX}_nan.parquet"
NAN_F32="${PREFIX}_nan_f32.parquet"
NAN_NULLABLE="${PREFIX}_nan_nullable.parquet"
NAN_WITH_NULL="${PREFIX}_nan_with_null.parquet"
NAN_TUPLE="${PREFIX}_nan_tuple.parquet"
# Negative finite values are load-bearing: with a positive fixture sign maps the bounds and the
# hidden NaN alike, so a chain over it cannot tell a widened decision from a pruned one.
NAN_NEG="${PREFIX}_nan_neg.parquet"
NAN_NEG_F32="${PREFIX}_nan_neg_f32.parquet"
LEGACY="${PREFIX}_legacy_no_nan_count.parquet"
FINITE="${PREFIX}_finite.parquet"
INTEGER="${PREFIX}_integer.parquet"
MANY="${PREFIX}_many.parquet"

# A float column holding a NaN next to finite values advertises min = max = 5, because Parquet
# statistics are computed from non-NaN values only.
${CLICKHOUSE_CLIENT} --query "
    INSERT INTO FUNCTION file('${NAN}', Parquet, 'val Float64')
    SELECT arrayJoin([toFloat64(5), toFloat64(5), nan]) SETTINGS engine_file_truncate_on_insert = 1;

    INSERT INTO FUNCTION file('${NAN_F32}', Parquet, 'val Float32')
    SELECT arrayJoin([toFloat32(5), toFloat32(5), toFloat32(nan)]) SETTINGS engine_file_truncate_on_insert = 1;

    INSERT INTO FUNCTION file('${NAN_NULLABLE}', Parquet, 'val Nullable(Float64)')
    SELECT arrayJoin([toFloat64(5), toFloat64(5), nan]) SETTINGS engine_file_truncate_on_insert = 1;

    INSERT INTO FUNCTION file('${NAN_WITH_NULL}', Parquet, 'val Nullable(Float64)')
    SELECT arrayJoin([toFloat64(5), toFloat64(5), nan, NULL]) SETTINGS engine_file_truncate_on_insert = 1;

    INSERT INTO FUNCTION file('${NAN_TUPLE}', Parquet, 'i Int64, val Float64')
    SELECT 1, arrayJoin([toFloat64(5), toFloat64(5), nan]) SETTINGS engine_file_truncate_on_insert = 1;

    INSERT INTO FUNCTION file('${NAN_NEG}', Parquet, 'val Float64')
    SELECT arrayJoin([toFloat64(-5), toFloat64(-5), nan]) SETTINGS engine_file_truncate_on_insert = 1;

    INSERT INTO FUNCTION file('${NAN_NEG_F32}', Parquet, 'val Float32')
    SELECT arrayJoin([toFloat32(-5), toFloat32(-5), toFloat32(nan)]) SETTINGS engine_file_truncate_on_insert = 1;

    INSERT INTO FUNCTION file('${FINITE}', Parquet, 'val Float64')
    SELECT arrayJoin([toFloat64(5), toFloat64(5)]) SETTINGS engine_file_truncate_on_insert = 1;

    INSERT INTO FUNCTION file('${INTEGER}', Parquet, 'i Int64')
    SELECT arrayJoin([toInt64(5), toInt64(5)]) SETTINGS engine_file_truncate_on_insert = 1;

    INSERT INTO FUNCTION file('${MANY}', Parquet, 'val Float64')
    SELECT toFloat64(number) FROM numbers(30000)
    SETTINGS engine_file_truncate_on_insert = 1,
             output_format_parquet_row_group_size = 10000, output_format_parquet_data_page_size = 1024"

# The one fixture that is not written by the build under test: float statistics with min = max = -5
# and no nan_count field at all, which per parquet.thrift obliges a reader to assume that a NaN may
# be present. Reproduce on a build whose Parquet writer does not emit nan_count, then base64 -w0:
#   INSERT INTO FUNCTION file('legacy.parquet', Parquet, 'val Float64')
#   SELECT arrayJoin([toFloat64(-5), toFloat64(-5), nan]) SETTINGS engine_file_truncate_on_insert = 1
LEGACY_B64="UEFSMRUEFSAVQBWZ5d6KAjwVBBUAAAAotS/9BFiAAAAAAAAAAAAUwAAAAAAAAPh/AQAAW1tYuxUAFQYVJhXRmuHvARwVBhUQFQYVBhwYCAAAAAAAABTAGAgAAAAAAAAUwDgIAAAAAAAAFMAYCAAAAAAAABTAEREAAAAotS/9BFgYAAABAwQBAADZXG8EJpoCHBUKGSUAEBkYA3ZhbBUMFgYW0gEWkgImbiYIHBgIAAAAAAAAFMAYCAAAAAAAABTAOAgAAAAAAAAUwBgIAAAAAAAAFMAREQAZLBUEFQAVAgAVABUQFQIAPAAAABVAHBwAABwcAAAcHAAAACAAAAEgACAAAAEQAEAAAASAAAAQAAAIBAAIAIABACAAGRECGRgIAAAAAAAAFMAZGAgAAAAAAAAUwBUAABkcFm4VrAEWAAAAFQQZLEgGc2NoZW1hFQIAFQolABgDdmFsABYGGRwZHCaaAhwVChklABAZGAN2YWwVDBYGFtIBFpICJm4mCBwYCAAAAAAAABTAGAgAAAAAAAAUwDgIAAAAAAAAFMAYCAAAAAAAABTAEREAGSwVBBUAFQIAFQAVEBUCABbWAxVeHAAAFuwEFRYWtAQVOAAW0gEWBiYIFpICAChKQ2xpY2tIb3VzZSB2ZXJzaW9uIDI2LjkuMSAoYnVpbGQgOTRhMTU1MzEyM2JiMjlkZDhlM2EzZjg1ZDcwNTIzMjI0MjhhMjdiZCkZHBwAAADpAAAAUEFSMQ=="
echo "${LEGACY_B64}" | base64 -d > "${USER_FILES_PATH}/${LEGACY}"

# The statistics every pruning decision below is taken from: min and max are both 5 while the file
# holds three values, so the third one is not described by them.
echo '-- statistics: min and max exclude the NaN'
${CLICKHOUSE_CLIENT} --query "
    SELECT row_groups[1].columns[1].statistics FROM file('${NAN}', ParquetMetadata)"

# Both sides of every correctness check are printed. Pushdown off is the oracle, so a fixture that
# stopped holding a readable NaN would change the reference instead of silently passing.
# input_format_parquet_dictionary_filter_push_down is pinned because the test runner randomizes it.
SQL=""

check() {
    local label="$1"
    local file="$2"
    local predicate="$3"
    local extra="$4"
    local structure="$5"
    local source="file('${file}', Parquet)"
    [ -n "${structure}" ] && source="file('${file}', Parquet, '${structure}')"

    SQL+="
        SELECT '${label} on=' || toString(count()) FROM ${source} WHERE ${predicate}
        SETTINGS input_format_parquet_filter_push_down = 1, max_threads = 1,
                 input_format_parquet_page_filter_push_down = 1,
                 input_format_parquet_dictionary_filter_push_down = 1048576${extra:+, ${extra}};
        SELECT 'off=' || toString(count()) FROM ${source} WHERE ${predicate}
        SETTINGS input_format_parquet_filter_push_down = 0, max_threads = 1,
                 input_format_parquet_page_filter_push_down = 0,
                 input_format_parquet_dictionary_filter_push_down = 1048576${extra:+, ${extra}};"
}

# Same, with row group pushdown disabled, so only the page statistics can prune.
check_page_only() {
    local label="$1"
    local file="$2"
    local predicate="$3"

    SQL+="
        SELECT '${label} on=' || toString(count()) FROM file('${file}', Parquet) WHERE ${predicate}
        SETTINGS input_format_parquet_filter_push_down = 0, max_threads = 1,
                 input_format_parquet_page_filter_push_down = 1;
        SELECT 'off=' || toString(count()) FROM file('${file}', Parquet) WHERE ${predicate}
        SETTINGS input_format_parquet_filter_push_down = 0, max_threads = 1,
                 input_format_parquet_page_filter_push_down = 0;"
}

# Each check queues exactly two statements, on before off, and the batch keeps that order, so the two
# counts rejoined into one line are always the two sides of the same check.
run_checks() {
    ${CLICKHOUSE_CLIENT} --query "${SQL}" | paste -d' ' - -
    SQL=""
}

echo '-- a negated range predicate must still see the NaN row'
check not_equals "${NAN}" 'val != 5.'
check not_equals_negated "${NAN}" 'NOT (val = 5.)'
check not_equals_float32 "${NAN_F32}" 'val != 5.'
check not_equals_nullable "${NAN_NULLABLE}" 'val != 5.'
check not_equals_low_cardinality "${NAN}" 'val != 5.' 'allow_suspicious_low_cardinality_types = 1' 'val LowCardinality(Float64)'
# LowCardinality(Nullable(Float64)) is the only structure that needs both wrappers stripped, and in
# that order: removeNullable alone cannot see through LowCardinality.
check not_equals_lc_nullable "${NAN_NULLABLE}" 'val != 5.' 'allow_suspicious_low_cardinality_types = 1' 'val LowCardinality(Nullable(Float64))'
# The three absent_ checks below carry the same bounds as ${NAN_NEG} in a different statistics state:
# nan_count absent rather than present and non-zero, which is how a reader must treat any file whose
# writer did not report the count.
check absent_not_equals "${LEGACY}" 'val != -5.'
run_checks

echo '-- and so must a negated set predicate'
check not_in_one "${NAN}" 'val NOT IN (5.)'
check not_in_two "${NAN}" 'val NOT IN (5., 6.)'
run_checks

# Set membership treats NaN as equal to NaN (nan IN (nan) is 1 while nan = nan is 0), so a NaN
# outside the bounds can match the set. This is the direction that needs can_be_true, not can_be_false.
echo '-- a set holding a NaN must match the NaN row the bounds hide'
check in_nan "${NAN}" 'val IN (nan)'
check in_finite_and_nan "${NAN}" 'val IN (1., nan)'
check in_nan_float32 "${NAN_F32}" 'val IN (toFloat32(nan))'
check in_nan_and_null "${NAN}" 'val IN (nan, NULL)'
check in_nan_and_null_nullable "${NAN_WITH_NULL}" 'val IN (nan, NULL)'
check in_null_and_nan_nullable "${NAN_WITH_NULL}" 'val IN (NULL, nan)'
check in_nan_lc_nullable "${NAN_NULLABLE}" 'val IN (nan)' 'allow_suspicious_low_cardinality_types = 1' 'val LowCardinality(Nullable(Float64))'
run_checks

# A tuple set is ordered lexicographically, so a NaN in a non-leading position is not the last
# element of its own column: here the val column of the set sorts to [nan, 7].
echo '-- a NaN in a non-leading tuple position must match too'
check in_tuple_nan "${NAN_TUPLE}" '(i, val) IN ((1, nan), (2, 7.))'
run_checks

# With transform_null_in the NULL stays in the set and sorts after the NaN, so finding the NaN
# means looking past it.
echo '-- a set ending in NULL still has to find the NaN'
check in_nan_null_transform "${NAN_WITH_NULL}" 'val IN (nan, NULL)' 'transform_null_in = 1'
check in_null_nan_transform "${NAN_WITH_NULL}" 'val IN (NULL, nan)' 'transform_null_in = 1'
run_checks

# A monotonic function is applied to the bounds, and the atom is then compared against that image.
# The hidden NaN is not described by the bounds, so its own image is not described by theirs either:
# sign maps -5 to -1 and NaN to 1. The last check reaches the same row through bounds whose image is
# NaN itself (-1 * inf is -inf, -inf + inf is NaN) while the row's image is +inf.
echo '-- a monotonic chain must not map the hidden NaN out of the atom range'
check chain_sign "${NAN_NEG}" 'sign(val) = 1'
check chain_sign_float32 "${NAN_NEG_F32}" 'sign(val) = 1'
check chain_nan_bound "${NAN_NEG}" 'sign(val) * inf + inf > 0'
check chain_in "${NAN_NEG}" 'sign(val) IN (0, 1)'
check absent_chain_sign "${LEGACY}" 'sign(val) = 1'
run_checks

echo '-- page statistics prune the same way, with row group pushdown disabled'
check_page_only page_not_equals "${NAN}" 'val != 5.'
check_page_only page_not_in "${NAN}" 'val NOT IN (5.)'
check_page_only page_in_nan "${NAN}" 'val IN (nan)'
check_page_only page_chain_sign "${NAN_NEG}" 'sign(val) = 1'
check_page_only page_chain_in "${NAN_NEG}" 'sign(val) IN (0, 1)'
check_page_only page_absent_chain_sign "${LEGACY}" 'sign(val) = 1'
run_checks

echo '-- already correct before, must stay correct'
check equals "${NAN}" 'val = 5.'
check in_finite "${NAN}" 'val IN (5., 6.)'
check in_nan_and_present_finite "${NAN}" 'val IN (nan, 5.)'
check not_in_finite_and_nan "${NAN}" 'val NOT IN (1., nan)'
check equals_nan "${NAN}" 'val = nan'
check is_nan "${NAN}" 'isNaN(val)'
check self_inequality "${NAN}" 'val != val'
check in_finite_and_null "${NAN_WITH_NULL}" 'val IN (5., NULL)'
check is_null "${NAN_WITH_NULL}" 'val IS NULL'
run_checks

# The statistics kept with the cached footer let a later query skip a file, but only a file whose
# mtime is at least a few seconds old, so the fixture is backdated instead of waiting.
echo '-- a later query must not skip the file on the statistics an earlier one kept'
touch -d '1 minute ago' "${USER_FILES_PATH}/${NAN}"
for i in 1 2; do
    ${CLICKHOUSE_CLIENT} --query "
        SELECT 'kept_${i}=' || toString(count()) FROM file('${NAN}', Parquet) WHERE val != 5.
        SETTINGS use_parquet_metadata_cache = 1, input_format_parquet_filter_push_down = 1,
                 max_threads = 4, input_format_parquet_preserve_order = 0"
done

# A JOIN runtime filter prunes the row groups of an Iceberg read by the same statistics. Its key is a
# cast, which maps the bounds [0, 0] to false and the hidden NaN to true. The finite table must stay pruned.
RF_ROOT="${USER_FILES_PATH}/${PREFIX}_rf"
rm -rf "${RF_ROOT}"
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --use_iceberg_metadata_files_cache=0 --max_insert_threads=1 --query "
    DROP TABLE IF EXISTS rf_nan, rf_finite, rf_dim;
    CREATE TABLE rf_nan (x Float64) ENGINE = IcebergLocal('${RF_ROOT}/nan/', 'Parquet')
    SETTINGS allow_experimental_iceberg_compaction = 0;
    INSERT INTO rf_nan SELECT arrayJoin([0., 0., nan]);
    CREATE TABLE rf_finite (x Float64) ENGINE = IcebergLocal('${RF_ROOT}/finite/', 'Parquet')
    SETTINGS allow_experimental_iceberg_compaction = 0;
    INSERT INTO rf_finite SELECT arrayJoin([0., 0.]);
    CREATE TABLE rf_dim (b Bool) ENGINE = Memory;
    INSERT INTO rf_dim VALUES (true);" < /dev/null

RF_SETTINGS="enable_join_runtime_filters = 1, join_algorithm = 'hash', enable_join_runtime_filters_index_analysis = 1,
    join_runtime_filter_min_probe_rows = 0, query_plan_join_swap_table = 'false', query_plan_optimize_join_order_randomize = 0,
    use_hash_table_stats_for_join_reordering = 0, enable_parallel_replicas = 0, use_iceberg_metadata_files_cache = 0,
    use_iceberg_partition_pruning = 0, input_format_parquet_filter_push_down = 1,
    input_format_parquet_page_filter_push_down = 0, use_query_condition_cache = 0, max_threads = 1"

echo '-- a JOIN runtime filter on a cast of the float key'
for table in rf_nan rf_finite; do
    for rf in 1 0; do
        ${CLICKHOUSE_CLIENT} --query "
            SELECT '${table} rf=${rf} count=' || toString(count())
            FROM ${table} AS f INNER JOIN rf_dim AS d ON CAST(f.x, 'Bool') = d.b
            SETTINGS ${RF_SETTINGS}, use_join_runtime_filters_for_iceberg_pruning = ${rf},
                     log_comment = '${CLICKHOUSE_DATABASE}_${table}_${rf}'"
    done
done
${CLICKHOUSE_CLIENT} --query "
    SYSTEM FLUSH LOGS query_log;
    SELECT replaceOne(log_comment, '${CLICKHOUSE_DATABASE}_', '') || ' pruned_row_groups='
        || toString(ProfileEvents['ParquetRuntimeFilterPrunedRowGroups'])
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish'
        AND startsWith(log_comment, '${CLICKHOUSE_DATABASE}_rf_')
    ORDER BY log_comment
    SETTINGS enable_parallel_replicas = 0;
    DROP TABLE rf_nan, rf_finite, rf_dim;"
rm -rf "${RF_ROOT}"

# rows_read is the pruning oracle: a pruned row group or page is never read, so a file that is
# still pruned reports fewer rows than it holds. Every check below must keep pruning everything,
# which is what makes this a check on lost pruning rather than on wrong results.
# input_format_parquet_dictionary_filter_push_down is pinned because the test runner randomizes it.
PRUNE_SQL=""
PRUNE_LABELS=()

prune() {
    local label="$1"
    local file="$2"
    local predicate="$3"
    local row_group="${4:-1}"
    local page="${5:-1}"

    PRUNE_LABELS+=("${label}")
    PRUNE_SQL+="
        SELECT count() FROM file('${file}', Parquet) WHERE ${predicate}
        SETTINGS input_format_parquet_filter_push_down = ${row_group}, max_threads = 1,
                 input_format_parquet_page_filter_push_down = ${page},
                 input_format_parquet_dictionary_filter_push_down = 1048576
        FORMAT JSON;"
}

# transpose pads the shorter side with null, so a batch that lost a statement prints a null field
# instead of silently relabelling the surviving ones.
run_prunes() {
    ${CLICKHOUSE_CLIENT} --query "${PRUNE_SQL}" \
        | jq -cs --args '[$ARGS.positional, .] | transpose[]
              | {label: .[0], result: .[1].data, rows_read: .[1].statistics.rows_read}' \
              "${PRUNE_LABELS[@]}"
}

echo '-- pruning is preserved: nothing below may read a row'
prune float_above_max "${MANY}" 'val > 1e9'
prune float_above_max_pages "${MANY}" 'val > 1e9' 0
prune float_above_max_rowgroup "${MANY}" 'val > 1e9' 1 0
prune integer_not_equals "${INTEGER}" 'i != 5'
prune integer_not_in "${INTEGER}" 'i NOT IN (5, 6)'
prune chain_integer "${INTEGER}" 'sign(i) = -1'
# A float column that declares no NaNs keeps chain-based pruning, because the count says the bounds
# describe every row: sign maps them to 0, 1 and the atom asks for -1. The second check reads that
# count from the page index alone, the third from the column chunk alone.
prune chain_finite_float "${MANY}" 'sign(val) = -1'
prune chain_finite_float_pages "${MANY}" 'sign(val) = -1' 0
prune chain_finite_float_rowgroup "${MANY}" 'sign(val) = -1' 1 0
# A NaN-bearing row group or page still prunes an atom without a chain that is false on its bounds and for NaN.
prune nan_above_max_rowgroup "${NAN}" 'val > 6.' 1 0
prune nan_above_max_pages "${NAN}" 'val > 6.' 0
prune finite_float_in "${FINITE}" 'val IN (6.)'
run_prunes

rm -f "${USER_FILES_PATH}/${PREFIX}"_*.parquet
