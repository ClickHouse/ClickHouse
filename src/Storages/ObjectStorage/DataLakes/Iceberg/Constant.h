#pragma once

#include <base/types.h>
#include <limits>
namespace DB::Iceberg
{
/// This file define the field name appearing in Iceberg files.
#define DEFINE_ICEBERG_FIELD_ALIAS(name, strval) constexpr const char * f_##name = #strval;
#define DEFINE_ICEBERG_FIELD_COMPOUND(name, subname) constexpr const char * c_##name##_##subname = #name "." #subname;
#define DEFINE_ICEBERG_FIELD(name) constexpr const char * f_##name = #name;

/// These variables begin with 'f_', following the field name in Iceberg files.
DEFINE_ICEBERG_FIELD(boolean);
DEFINE_ICEBERG_FIELD(bigint);
DEFINE_ICEBERG_FIELD(binary);
DEFINE_ICEBERG_FIELD(varbyte);
DEFINE_ICEBERG_FIELD(double);
DEFINE_ICEBERG_FIELD(date);
DEFINE_ICEBERG_FIELD(data_file);
DEFINE_ICEBERG_FIELD(element);
DEFINE_ICEBERG_FIELD(fields);
DEFINE_ICEBERG_FIELD(float);
DEFINE_ICEBERG_FIELD(geometry);
DEFINE_ICEBERG_FIELD(geography);
DEFINE_ICEBERG_FIELD(key);
DEFINE_ICEBERG_FIELD(list)
DEFINE_ICEBERG_FIELD(location);
DEFINE_ICEBERG_FIELD(long);
DEFINE_ICEBERG_FIELD(id)
DEFINE_ICEBERG_FIELD(int)
DEFINE_ICEBERG_FIELD(manifest_path);
DEFINE_ICEBERG_FIELD(map);
DEFINE_ICEBERG_FIELD(name);
DEFINE_ICEBERG_FIELD(names);
DEFINE_ICEBERG_FIELD(required);
DEFINE_ICEBERG_FIELD(schema);
DEFINE_ICEBERG_FIELD(schemas);
/// The Avro file-header metadata key that stores the writer schema (Avro spec, "avro.schema").
DEFINE_ICEBERG_FIELD_ALIAS(avro_schema, avro.schema);
DEFINE_ICEBERG_FIELD(sequence_number);
DEFINE_ICEBERG_FIELD(snapshots);
DEFINE_ICEBERG_FIELD(status);
DEFINE_ICEBERG_FIELD(struct);
DEFINE_ICEBERG_FIELD(string);
DEFINE_ICEBERG_FIELD(summary);
DEFINE_ICEBERG_FIELD(time);
DEFINE_ICEBERG_FIELD(timestamp);
DEFINE_ICEBERG_FIELD(timestamptz);
DEFINE_ICEBERG_FIELD_ALIAS(timestamp_with_local_time_zone, timestamp with local time zone);
DEFINE_ICEBERG_FIELD(timestamp_ns);
DEFINE_ICEBERG_FIELD(timestamptz_ns);
DEFINE_ICEBERG_FIELD(type)
DEFINE_ICEBERG_FIELD(transform);
DEFINE_ICEBERG_FIELD(direction);
DEFINE_ICEBERG_FIELD(variant);
DEFINE_ICEBERG_FIELD(unknown);

DEFINE_ICEBERG_FIELD(uuid);
DEFINE_ICEBERG_FIELD(value);
DEFINE_ICEBERG_FIELD(manifest_length);
DEFINE_ICEBERG_FIELD(partition_spec_id);
DEFINE_ICEBERG_FIELD(content);
DEFINE_ICEBERG_FIELD(min_sequence_number);
DEFINE_ICEBERG_FIELD(added_snapshot_id);
DEFINE_ICEBERG_FIELD(added_files_count);
DEFINE_ICEBERG_FIELD(existing_files_count);
DEFINE_ICEBERG_FIELD(deleted_files_count);
DEFINE_ICEBERG_FIELD(added_data_files_count);
DEFINE_ICEBERG_FIELD(existing_data_files_count);
DEFINE_ICEBERG_FIELD(deleted_data_files_count);
DEFINE_ICEBERG_FIELD(added_rows_count);
DEFINE_ICEBERG_FIELD(existing_rows_count);
DEFINE_ICEBERG_FIELD(deleted_rows_count);
DEFINE_ICEBERG_FIELD(record_count);
DEFINE_ICEBERG_FIELD(file_path);
DEFINE_ICEBERG_FIELD(file_format);
DEFINE_ICEBERG_FIELD(file_size_in_bytes);
DEFINE_ICEBERG_FIELD(sort_order_id);
DEFINE_ICEBERG_FIELD(referenced_data_file);
DEFINE_ICEBERG_FIELD(content_offset);
DEFINE_ICEBERG_FIELD(content_size_in_bytes);
DEFINE_ICEBERG_FIELD(split_offsets);
DEFINE_ICEBERG_FIELD(refs);
DEFINE_ICEBERG_FIELD(branch);
DEFINE_ICEBERG_FIELD(tag);
DEFINE_ICEBERG_FIELD(main);
DEFINE_ICEBERG_FIELD(operation);
DEFINE_ICEBERG_FIELD(append);
DEFINE_ICEBERG_FIELD(overwrite);
DEFINE_ICEBERG_FIELD(delete);
DEFINE_ICEBERG_FIELD(partition);
DEFINE_ICEBERG_FIELD(file_sequence_number);
DEFINE_ICEBERG_FIELD(snapshot_id);
DEFINE_ICEBERG_FIELD(statistics);
DEFINE_ICEBERG_FIELD_ALIAS(blob_metadata, blob-metadata);
DEFINE_ICEBERG_FIELD(ndv);
DEFINE_ICEBERG_FIELD(properties);
DEFINE_ICEBERG_FIELD(owner);
DEFINE_ICEBERG_FIELD(column_sizes);
DEFINE_ICEBERG_FIELD(value_counts);
DEFINE_ICEBERG_FIELD(null_value_counts);
DEFINE_ICEBERG_FIELD(nan_value_counts);
DEFINE_ICEBERG_FIELD(lower_bounds);
DEFINE_ICEBERG_FIELD(upper_bounds);
DEFINE_ICEBERG_FIELD(partitions);
/// Fields of a manifest-list `partitions` field_summary record.
DEFINE_ICEBERG_FIELD(contains_null);
DEFINE_ICEBERG_FIELD(contains_nan);
DEFINE_ICEBERG_FIELD(lower_bound);
DEFINE_ICEBERG_FIELD(upper_bound);
DEFINE_ICEBERG_FIELD(key_metadata);
DEFINE_ICEBERG_FIELD(replace);


/// These variables replace `-` with underscore `_` to be compatible with c++ code.
DEFINE_ICEBERG_FIELD_ALIAS(format_version, format-version);
DEFINE_ICEBERG_FIELD_ALIAS(current_snapshot_id, current-snapshot-id);
DEFINE_ICEBERG_FIELD_ALIAS(first_row_id, first-row-id);
DEFINE_ICEBERG_FIELD_ALIAS(manifest_first_row_id, first_row_id);
DEFINE_ICEBERG_FIELD_ALIAS(added_rows, added-rows);
DEFINE_ICEBERG_FIELD_ALIAS(next_row_id, next-row-id);
DEFINE_ICEBERG_FIELD_ALIAS(metadata_snapshot_id, snapshot-id);
DEFINE_ICEBERG_FIELD_ALIAS(parent_snapshot_id, parent-snapshot-id);
DEFINE_ICEBERG_FIELD_ALIAS(snapshot_log, snapshot-log);
DEFINE_ICEBERG_FIELD_ALIAS(schema_id, schema-id);
DEFINE_ICEBERG_FIELD_ALIAS(current_schema_id, current-schema-id);
DEFINE_ICEBERG_FIELD_ALIAS(table_uuid, table-uuid);
DEFINE_ICEBERG_FIELD_ALIAS(total_records, total-records);
DEFINE_ICEBERG_FIELD_ALIAS(total_files_size, total-files-size);
DEFINE_ICEBERG_FIELD_ALIAS(refresh_cursor, clickhouse.refresh-cursor);
DEFINE_ICEBERG_FIELD_ALIAS(manifest_list, manifest-list);
DEFINE_ICEBERG_FIELD(manifests);
DEFINE_ICEBERG_FIELD_ALIAS(timestamp_ms, timestamp-ms);
DEFINE_ICEBERG_FIELD_ALIAS(last_updated_ms, last-updated-ms);
DEFINE_ICEBERG_FIELD_ALIAS(last_column_id, last-column-id);
DEFINE_ICEBERG_FIELD_ALIAS(element_id, element-id);
DEFINE_ICEBERG_FIELD_ALIAS(identifier_field_ids, identifier-field-ids);
DEFINE_ICEBERG_FIELD_ALIAS(element_required, element-required);
DEFINE_ICEBERG_FIELD_ALIAS(key_id, key-id);
DEFINE_ICEBERG_FIELD_ALIAS(value_id, value-id);
DEFINE_ICEBERG_FIELD_ALIAS(value_required, value-required);
DEFINE_ICEBERG_FIELD_ALIAS(initial_default, initial-default);
DEFINE_ICEBERG_FIELD_ALIAS(write_default, write-default);
DEFINE_ICEBERG_FIELD_ALIAS(last_partition_id, last-partition-id);
DEFINE_ICEBERG_FIELD_ALIAS(order_id, order-id);
DEFINE_ICEBERG_FIELD_ALIAS(default_sort_order_id, default-sort-order-id);
DEFINE_ICEBERG_FIELD_ALIAS(sort_orders, sort-orders);
DEFINE_ICEBERG_FIELD_ALIAS(source_id, source-id);
DEFINE_ICEBERG_FIELD_ALIAS(source_ids, source-ids);
DEFINE_ICEBERG_FIELD_ALIAS(null_order, null-order);
DEFINE_ICEBERG_FIELD_ALIAS(partition_transform, transform);
DEFINE_ICEBERG_FIELD_ALIAS(partition_name, name);
DEFINE_ICEBERG_FIELD_ALIAS(default_spec_id, default-spec-id);
DEFINE_ICEBERG_FIELD_ALIAS(partition_spec, partition-spec);
DEFINE_ICEBERG_FIELD_ALIAS(manifest_partition_spec_id, partition-spec-id);
DEFINE_ICEBERG_FIELD_ALIAS(partition_specs, partition-specs);
DEFINE_ICEBERG_FIELD_ALIAS(spec_id, spec-id);
DEFINE_ICEBERG_FIELD_ALIAS(added_records, added-records);
DEFINE_ICEBERG_FIELD_ALIAS(added_data_files, added-data-files);
DEFINE_ICEBERG_FIELD_ALIAS(added_delete_files, added-delete-files);
DEFINE_ICEBERG_FIELD_ALIAS(added_position_delete_files, added-position-delete-files);
DEFINE_ICEBERG_FIELD_ALIAS(added_position_deletes, added-position-deletes);
DEFINE_ICEBERG_FIELD_ALIAS(added_files_size, added-files-size);
DEFINE_ICEBERG_FIELD_ALIAS(total_data_files, total-data-files);
DEFINE_ICEBERG_FIELD_ALIAS(changed_partition_count, changed-partition-count);
DEFINE_ICEBERG_FIELD_ALIAS(added_equality_delete_files, added-equality-delete-files);
DEFINE_ICEBERG_FIELD_ALIAS(added_equality_deletes, added-equality-deletes);
DEFINE_ICEBERG_FIELD_ALIAS(removed_data_files, removed-data-files);
DEFINE_ICEBERG_FIELD_ALIAS(removed_delete_files, removed-delete-files);
DEFINE_ICEBERG_FIELD_ALIAS(removed_position_delete_files, removed-position-delete-files);
DEFINE_ICEBERG_FIELD_ALIAS(removed_position_deletes, removed-position-deletes);
DEFINE_ICEBERG_FIELD_ALIAS(removed_equality_delete_files, removed-equality-delete-files);
DEFINE_ICEBERG_FIELD_ALIAS(removed_equality_deletes, removed-equality-deletes);
DEFINE_ICEBERG_FIELD_ALIAS(removed_files_size, removed-files-size);
DEFINE_ICEBERG_FIELD_ALIAS(deleted_data_files, deleted-data-files);
DEFINE_ICEBERG_FIELD_ALIAS(deleted_records, deleted-records);
DEFINE_ICEBERG_FIELD_ALIAS(total_delete_files, total-delete-files);
DEFINE_ICEBERG_FIELD_ALIAS(total_position_deletes, total-position-deletes);
DEFINE_ICEBERG_FIELD_ALIAS(total_equality_deletes, total-equality-deletes);
/// Engine/version markers written into the snapshot summary by the producing engine.
DEFINE_ICEBERG_FIELD_ALIAS(app_id, app-id);
DEFINE_ICEBERG_FIELD_ALIAS(engine_name, engine-name);
DEFINE_ICEBERG_FIELD_ALIAS(engine_version, engine-version);
DEFINE_ICEBERG_FIELD_ALIAS(iceberg_version, iceberg-version);
DEFINE_ICEBERG_FIELD_ALIAS(field_id, field-id);
DEFINE_ICEBERG_FIELD_ALIAS(last_sequence_number, last-sequence-number);
DEFINE_ICEBERG_FIELD_ALIAS(metadata_file, metadata-file);
DEFINE_ICEBERG_FIELD_ALIAS(metadata_log, metadata-log);
DEFINE_ICEBERG_FIELD_ALIAS(metadata_previous_versions_max, write.metadata.previous-versions-max);
DEFINE_ICEBERG_FIELD_ALIAS(name_mapping_default, schema.name-mapping.default);
DEFINE_ICEBERG_FIELD_ALIAS(partition_statistics, partition-statistics);
DEFINE_ICEBERG_FIELD_ALIAS(statistics_path, statistics-path);
DEFINE_ICEBERG_FIELD_ALIAS(metadata_file_size_in_bytes, file-size-in-bytes);
DEFINE_ICEBERG_FIELD_ALIAS(file_footer_size_in_bytes, file-footer-size-in-bytes);
DEFINE_ICEBERG_FIELD_ALIAS(metadata_sequence_number, sequence-number);
DEFINE_ICEBERG_FIELD_ALIAS(min_snapshots_to_keep, history.expire.min-snapshots-to-keep);
DEFINE_ICEBERG_FIELD_ALIAS(max_snapshot_age_ms, history.expire.max-snapshot-age-ms);
DEFINE_ICEBERG_FIELD_ALIAS(max_ref_age_ms, history.expire.max-ref-age-ms);
/// Ref-level override fields (short names inside the "refs" map per Iceberg spec).
DEFINE_ICEBERG_FIELD_ALIAS(ref_min_snapshots_to_keep, min-snapshots-to-keep);
DEFINE_ICEBERG_FIELD_ALIAS(ref_max_snapshot_age_ms, max-snapshot-age-ms);
DEFINE_ICEBERG_FIELD_ALIAS(ref_max_ref_age_ms, max-ref-age-ms);
/// Table properties controlling the merge of manifests on append.
DEFINE_ICEBERG_FIELD_ALIAS(manifest_merge_enabled, commit.manifest-merge.enabled);
DEFINE_ICEBERG_FIELD_ALIAS(manifest_min_count_to_merge, commit.manifest.min-count-to-merge);
DEFINE_ICEBERG_FIELD_ALIAS(manifest_target_size_bytes, commit.manifest.target-size-bytes);
/// These are compound fields like `data_file.file_path`, we use prefix 'c_' to distinguish them.
DEFINE_ICEBERG_FIELD_COMPOUND(data_file, file_path);
DEFINE_ICEBERG_FIELD_COMPOUND(data_file, file_format);
DEFINE_ICEBERG_FIELD_COMPOUND(data_file, content);
DEFINE_ICEBERG_FIELD_COMPOUND(data_file, equality_ids);
DEFINE_ICEBERG_FIELD_COMPOUND(data_file, partition);
DEFINE_ICEBERG_FIELD_COMPOUND(data_file, value_counts);
DEFINE_ICEBERG_FIELD_COMPOUND(data_file, column_sizes);
DEFINE_ICEBERG_FIELD_COMPOUND(data_file, null_value_counts);
DEFINE_ICEBERG_FIELD_COMPOUND(data_file, nan_value_counts);
DEFINE_ICEBERG_FIELD_COMPOUND(data_file, lower_bounds);
DEFINE_ICEBERG_FIELD_COMPOUND(data_file, upper_bounds);
DEFINE_ICEBERG_FIELD_COMPOUND(data_file, referenced_data_file);
DEFINE_ICEBERG_FIELD_COMPOUND(data_file, content_offset);
DEFINE_ICEBERG_FIELD_COMPOUND(data_file, content_size_in_bytes);
DEFINE_ICEBERG_FIELD_COMPOUND(data_file, sort_order_id);
DEFINE_ICEBERG_FIELD_COMPOUND(data_file, split_offsets);
DEFINE_ICEBERG_FIELD_COMPOUND(data_file, record_count);
DEFINE_ICEBERG_FIELD_COMPOUND(data_file, file_size_in_bytes);
DEFINE_ICEBERG_FIELD_COMPOUND(data_file, key_metadata);
DEFINE_ICEBERG_FIELD_COMPOUND(partitions, contains_null);
DEFINE_ICEBERG_FIELD_COMPOUND(partitions, contains_nan);
DEFINE_ICEBERG_FIELD_COMPOUND(partitions, lower_bound);
DEFINE_ICEBERG_FIELD_COMPOUND(partitions, upper_bound);
DEFINE_ICEBERG_FIELD_COMPOUND(data_file, first_row_id);

constexpr Int32 row_id_field_id = 2147483540;
constexpr Int32 last_updated_sequence_number_field_id = 2147483539;

/// Fallback defaults for snapshot retention policy when table properties are absent.
/// These values follow the Java reference implementation; the Iceberg spec does not
/// mandate specific defaults. They are used as defaults for corresponding ClickHouse
/// settings `iceberg_expire_default_*`.
constexpr Int32 default_min_snapshots_to_keep = 1;
constexpr Int64 default_max_snapshot_age_ms = 432000000; // 5 days
constexpr Int64 default_max_ref_age_ms = std::numeric_limits<Int64>::max(); // forever, main branch never expires

/// The attempts of a writer to commit a metadata file over conflicting commits.
/// TODO: take the table's `commit.retry.num-retries` (default 4) with the backoff of `commit.retry.min-wait-ms` /
/// `commit.retry.max-wait-ms`, as Iceberg does; only `INSERT` backs off now, with its own settings.
constexpr auto MAX_TRANSACTION_RETRIES = 100;
}
