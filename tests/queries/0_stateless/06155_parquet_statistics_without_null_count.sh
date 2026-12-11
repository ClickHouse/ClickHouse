#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `null_count` of the row group statistics is optional, and writers of the old format leave it out while
# writing `min_value` and `max_value`. Then a row group may hold NULLs: `IS NULL` must not skip it, and a
# range condition must not skip PREWHERE in it, but the range condition can still skip row groups by min/max.
# The range of such a row group includes NULL as negative infinity, so only a lower bound such as `x > 50`
# skips it by the statistics, while `x < 50` does not.
#
# Both files hold the same 10 rows (id UInt32, x Nullable(Int64)) in two row groups of 5 rows:
# x in {1, 2, NULL, 4, 5} and x in {100, ..., 104}. The checked-in file is the one written below with
# `null_count` removed from the footer, so it has the min/max of the second file and no `null_count`.
NO_NULL_COUNT="$CUR_DIR/data_parquet/06155_statistics_without_null_count.parquet"
WITH_NULL_COUNT="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}.parquet"

${CLICKHOUSE_LOCAL} --query "
INSERT INTO FUNCTION file('$WITH_NULL_COUNT', Parquet)
SELECT number::UInt32 AS id, if(number = 2, NULL, if(number < 5, number + 1, number + 95))::Nullable(Int64) AS x
FROM numbers(10)
SETTINGS output_format_parquet_row_group_size = 5, output_format_parquet_write_page_index = 0,
    output_format_parquet_write_bloom_filter = 0, engine_file_truncate_on_insert = 1"

SETTINGS="input_format_parquet_filter_push_down = 1, input_format_parquet_page_filter_push_down = 0,
    input_format_parquet_bloom_filter_push_down = 0, input_format_parquet_dictionary_filter_push_down = 0,
    input_format_parquet_skip_prewhere_for_matching_row_groups = 1, use_parquet_metadata_cache = 0"

# The statistics of each file, then the query result and the profile events of each query on each file.
# A profile event that stays 0 is not printed.
for FILE in "$NO_NULL_COUNT" "$WITH_NULL_COUNT"; do
    if [ "$FILE" = "$NO_NULL_COUNT" ]; then echo "--- without null_count"; else echo "--- with null_count"; fi

    ${CLICKHOUSE_LOCAL} --query "
    SELECT c.name, c.statistics.min, c.statistics.max, c.statistics.null_count
    FROM file('$FILE', ParquetMetadata) ARRAY JOIN row_groups AS rg ARRAY JOIN rg.columns AS c WHERE c.name = 'x'"

    for CONDITION in "WHERE x IS NULL" "WHERE x > 50" "WHERE x < 50" "PREWHERE x >= 1"; do
        echo "$CONDITION"
        ${CLICKHOUSE_LOCAL} --profile-events-delay-ms=-1 --print-profile-events --query "
        SELECT count(), sum(id) FROM file('$FILE', Parquet) $CONDITION SETTINGS $SETTINGS" 2>&1 \
            | grep -o -E '^[0-9]+	[0-9]+$|(ParquetPrunedRowGroups|ParquetReadRowGroups|ParquetRowsFilterExpression): [0-9]+'
    done
done

rm -f "$WITH_NULL_COUNT"
