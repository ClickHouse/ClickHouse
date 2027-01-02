#!/usr/bin/env bash
# Tags: long, no-fasttest, no-asan, no-msan, no-tsan, no-debug

# Load various .parquet files from the internet, and files used by other tests.

# userdata{1..5}.parquet are from:
# wget https://github.com/Teradata/kylo/raw/master/samples/sample-data/parquet/userdata1.parquet
# ...
# wget https://github.com/Teradata/kylo/raw/master/samples/sample-data/parquet/userdata5.parquet

# set -x

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR=$CUR_DIR/data_parquet

EXCLUDE=(
    # These have extremely long strings and blow up the output.
    list_monotonically_increasing_offsets.parquet
    string_int_list_inconsistent_offset_multiple_batches.parquet
    # Date out of range.
    02716_data.parquet
    # GeoParquet files with Geometry (Variant) columns tested separately.
    03600_geoparquet_multi_geometry_empty_types.parquet
    03600_geoparquet_multi_geometry_explicit_types.parquet
    04614_geoparquet_multipoint_mixed.parquet
    04059_geo_spatial_pruning.parquet
    04060_geo_page_pruning.parquet
    04512_geo_pruning_iceberg.parquet
    04514_geo_pruning_iceberg_geostats.parquet
    04515_geo_pruning_iceberg_malformed_bbox.parquet
    04691_geo_page_pruning_null_bbox.parquet
    # Files with the `GEOMETRY` and `GEOGRAPHY` logical types, tested separately.
    05361_geospatial_crs_default.parquet
    05361_geospatial_crs_geography.parquet
    05361_geospatial_crs_srid.parquet
    05361_geospatial_geography_points.parquet
    # GeoParquet 1.1 native (GeoArrow) encodings, tested by 05497.
    05497_geoparquet_native_encodings.parquet
    # Intentionally non-compliant files for testing DELTA_BINARY_PACKED padding tolerance.
    04045_delta_no_padding_3vals.parquet
    04045_delta_no_padding_5vals.parquet
    04045_delta_sample_93093.parquet
    # `FILE` logical type fixture with raw binary `inline` values, tested by 05361.
    file_logical_type_arrow_rs.parquet
    # Hand-crafted file for testing dictionary memory estimation with sparse nullables.
    04099_dict_nullable_string_memory.parquet
    # Schema fixtures for the 04757 schema-inference cache key test. The VARIANT one carries a
    # logical type this reader rejects, so loading it here would print an exception.
    parquet_variant_logical_type.parquet
    parquet_required_json_column.parquet
    # Schema fixtures for 04065 Nullable(Tuple) wrapper test (LIST/MAP optional wrappers).
    04065_optional_list_wrapper_required_element.parquet
    04065_optional_map_wrapper_required_value.parquet
    04065_optional_struct_under_list.parquet
    04065_optional_struct_nullable_leaf_under_list.parquet
    # More 04065 fixtures. All three hold a nullable struct, so what they load as depends on whether
    # Nullable(Tuple) inference is enabled, and the all-nullable one is refused outright when it is.
    04065_clickhouse_written_ambiguous_all_nullable.parquet
    04065_clickhouse_written_ambiguous_nullable_tuple_levels.parquet
    04065_optional_struct_array_between_nullable_groups.parquet
    # Hand-crafted file with an inconsistent bloom filter size for the 04654 out-of-bounds test.
    04654_bloom_filter_bitset_out_of_bounds.parquet
    # Fixtures for 05446 with long strings and no `size_statistics`; they blow up the output.
    dictionary_short_strings_without_size_statistics.parquet
    dictionary_strings_without_size_statistics.parquet
    # The same for 06175.
    dictionary_medium_strings_without_size_statistics.parquet
    # Fixtures for 06196 with unknown column orders; the values depend on pruning.
    06196_missing_column_order_page_index.parquet
    06196_missing_column_order_row_group_stats.parquet
    06196_unknown_column_order_page_index.parquet
    06196_unknown_column_order_row_group_stats.parquet
    # Hand-crafted DELTA_BYTE_ARRAY files for the 05035 malformed-input test. The first one is
    # malformed on purpose, so loading it here would print an exception.
    05035_delta_byte_array_zero_values.parquet
    05035_delta_byte_array_decimal.parquet
    # Variant fixtures for the 04928-04933 tests. This test hashes a file through GROUP BY, which
    # rejects the Dynamic columns they are read as, so there is nothing for it to check here.
    04928_variant_spark.parquet
    04929_variant_all_types.parquet
    04930_variant_shredded.parquet
    04931_variant_max_dynamic_types.parquet
    04932_variant_null.parquet
    04933_variant_binary_and_string.parquet
    05227_variant_nested_types.parquet
    05296_variant_json_objects.parquet
    05297_variant_json_shared_data.parquet
    # Its object has a duplicate path on purpose, so loading it here would print an exception.
    05298_variant_json_duplicate_path.parquet
    05299_variant_read_as_json.parquet
    # Intentionally truncated variant blobs for the 05228 malformed-input test.
    05228_variant_malformed.parquet
    # Unsupported `VARIANT` specification version and one-sided null leaves, on purpose.
    05306_variant_unsupported_version.parquet
    05307_variant_one_sided_null.parquet
    # Hand-crafted files with only min or only max statistics for the 05230 partial-statistics test.
    05230_date_max_only_statistics.parquet
    05230_date_min_only_statistics.parquet
    # Hand-crafted RLE-encoded files for the 05318 filter-in-decoder test.
    05318_parquet_dictionary_bit_width_0.parquet
    05318_parquet_rle_boolean.parquet
    # File for the 05334 test of string filters with `DELTA_BYTE_ARRAY` pages.
    string_filters_delta_byte_array.parquet
    # Hand-crafted malformed DELTA_BINARY_PACKED file for the 05459 test, loading it here would print an exception.
    05459_delta_binary_packed_miniblock_overflow.parquet
    # `INT96` timestamps outside the `DateTime64(9)` range (throws with the default `date_time_overflow_behavior`), tested by 05443.
    05443_int96_out_of_range.parquet
    # `INT96` timestamp on the lower boundary day of the `DateTime64(9)` range, tested by 05444.
    05444_int96_lower_boundary.parquet
    # Hand-crafted `DELTA_BINARY_PACKED` file for the 05479 filter-in-decoder test.
    05479_delta_binary_packed_filter_int8.parquet
    # Two-level LIST fixtures, tested by 05872.
    05872_parquet_two_level_list_single_field.parquet
    05872_parquet_two_level_list_annotated.parquet
    # Hand-crafted file with min/max statistics but no `null_count`, tested by 06155.
    06155_statistics_without_null_count.parquet
    # Hand-crafted malformed Decimal files for the 06352 test, loading them here would print an exception.
    06352_empty_byte_array_decimal.parquet
    06352_empty_byte_array_decimal_stats.parquet
    06352_zero_width_fixed_decimal.parquet
)

for NAME in $(find "$DATA_DIR" -type f \( -iname '*.parquet' -o -iname '*.parquet.gz' \) -print0 | xargs -0 -n 1 basename | LC_ALL=C sort | grep -vFf <(printf '%s\n' "${EXCLUDE[@]}")); do
    echo "=== Try load data from $NAME"

    # We want to read the file once and get both a hash of the whole data and a sample of a few
    # pseudorandomly chosen rows. We use a dummy GROUP BY WITH TOTALS for that.
    # (Maybe the unnecessary GROUP BY could be expensive if there are lots of rows, but these test
    #  files don't have lots of rows or they would be too big to check into git.)
    ${CLICKHOUSE_LOCAL} --query="
        SELECT _row_number, *, count(), sum(cityHash64(_row_number, *)) FROM file('$DATA_DIR/$NAME') GROUP BY all WITH TOTALS ORDER BY cityHash64(_row_number) LIMIT 20;" 2>&1
done
