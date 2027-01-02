#include <algorithm>
#include <Core/Settings.h>
#include <Interpreters/Cache/QueryConditionCache.h>
#include <Storages/MergeTree/MergeTreeIOSettings.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/SelectQueryInfo.h>

#include <Interpreters/Context.h>

namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 low_cardinality_max_dictionary_size;
    extern const SettingsBool low_cardinality_use_single_dictionary_for_part;
    extern const SettingsUInt64 min_compress_block_size;
    extern const SettingsUInt64 max_compress_block_size;
    extern const SettingsBool merge_tree_use_v1_object_and_dynamic_serialization;

    extern const SettingsBool checksum_on_read;
    extern const SettingsBool apply_deleted_mask;
    extern const SettingsBool allow_asynchronous_read_from_io_pool_for_merge_tree;
    extern const SettingsBool enable_multiple_prewhere_read_steps;
    extern const SettingsBool query_plan_merge_filters;
    extern const SettingsFloat max_streams_to_max_threads_ratio;
    extern const SettingsUInt64 max_streams_for_merge_tree_reading;
    extern const SettingsBool use_query_condition_cache;
    extern const SettingsBool use_query_condition_cache_for_time_conditions;
    extern const SettingsFloat query_condition_cache_time_condition_grid_factor;
    extern const SettingsBool load_marks_asynchronously;
    extern const SettingsBool use_streaming_marks_compression;
    extern const SettingsBool merge_tree_use_deserialization_prefixes_cache;
    extern const SettingsBool merge_tree_use_prefixes_deserialization_thread_pool;
    extern const SettingsBool merge_tree_prefetch_json_shared_data_substreams;
    extern const SettingsUInt64 object_shared_data_max_sub_object_paths_to_read_separately;
    extern const SettingsUInt64 filesystem_prefetches_limit;
    extern const SettingsBool secondary_indexes_enable_bulk_filtering;
    extern const SettingsUInt64 merge_tree_min_bytes_for_seek;
    extern const SettingsUInt64 merge_tree_min_rows_for_seek;
    extern const SettingsBool enable_reads_from_columns_cache;
    extern const SettingsBool enable_writes_to_columns_cache;
    extern const SettingsBool columns_cache_wait_for_concurrent_fills;
    extern const SettingsUInt64 merge_tree_coarse_index_granularity;
    extern const SettingsNonZeroUInt64 max_block_size;
    extern const SettingsUInt64 merge_tree_generic_exclusion_search_max_steps;
    extern const SettingsUInt64 predicate_statistics_sample_rate;
    extern const SettingsBool use_page_cache_lookahead_for_text_index;
    extern const SettingsShortCircuitFunctionEvaluation short_circuit_function_evaluation;
    extern const SettingsUInt64 merge_tree_compact_parts_min_granules_to_multibuffer_read;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool compress_primary_key;
    extern const MergeTreeSettingsBool use_adaptive_write_buffer_for_dynamic_subcolumns;
    extern const MergeTreeSettingsBool use_adaptive_write_buffer_for_skip_indexes;
    extern const MergeTreeSettingsUInt64 min_columns_to_activate_adaptive_write_buffer;
    extern const MergeTreeSettingsBool use_compact_variant_discriminators_serialization;
    extern const MergeTreeSettingsNonZeroUInt64 marks_compress_block_size;
    extern const MergeTreeSettingsString marks_compression_codec;
    extern const MergeTreeSettingsString primary_key_compression_codec;
    extern const MergeTreeSettingsNonZeroUInt64 adaptive_write_buffer_initial_size;
    extern const MergeTreeSettingsFloat max_memory_ratio_to_activate_adaptive_write_buffer;
    extern const MergeTreeSettingsUInt64 max_compress_block_size;
    extern const MergeTreeSettingsUInt64 min_compress_block_size;
    extern const MergeTreeSettingsNonZeroUInt64 primary_key_compress_block_size;
    extern const MergeTreeSettingsMergeTreeObjectSerializationVersion object_serialization_version;
    extern const MergeTreeSettingsNonZeroUInt64 object_shared_data_buckets_for_compact_part;
    extern const MergeTreeSettingsNonZeroUInt64 object_shared_data_buckets_for_wide_part;
    extern const MergeTreeSettingsNonZeroUInt64 object_shared_data_target_chunk_rows;
    extern const MergeTreeSettingsNonZeroUInt64 object_shared_data_max_paths_in_statistics;
    extern const MergeTreeSettingsMergeTreeObjectTypedSharedDataSerializationVersion object_typed_shared_data_serialization_version;
    extern const MergeTreeSettingsUInt64 serialization_spill_max_bytes_to_buffer;
    extern const MergeTreeSettingsUInt64 serialization_spill_max_temporary_data_size;
    extern const MergeTreeSettingsMergeTreeSerializationSpillErrorMode serialization_spill_error_mode;
    extern const MergeTreeSettingsBool serialization_spill_to_part_disk_only;
    extern const MergeTreeSettingsUInt64 max_shared_typed_paths_to_store_separately_in_compact_parts;
    extern const MergeTreeSettingsMergeTreeDynamicSerializationVersion dynamic_serialization_version;
    extern const MergeTreeSettingsNonZeroUInt64 max_buckets_in_map;
    extern const MergeTreeSettingsMergeTreeMapBucketsStrategy map_buckets_strategy;
    extern const MergeTreeSettingsFloat map_buckets_coefficient;
    extern const MergeTreeSettingsUInt64 map_buckets_min_avg_size;
    extern const MergeTreeSettingsBool compress_per_column_in_compact_parts;
    extern const MergeTreeSettingsBool compress_per_substream_in_compact_parts;
    extern const MergeTreeSettingsBool enable_adaptive_codec_selection;
    extern const MergeTreeSettingsNonZeroUInt64 adaptive_codec_selection_period;
    extern const MergeTreeSettingsUInt64 compact_parts_max_bytes_to_buffer;
    extern const MergeTreeSettingsNonZeroUInt64 compact_parts_max_granules_to_buffer;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

MergeTreeObjectSharedDataSerializationVersion getObjectSharedDataSerializationVersion(const IMergeTreeDataPart & data_part)
{
    if (!data_part.object_shared_data_serialization_version)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "JSON shared data serialization version is not chosen for part {}", data_part.name);
    return *data_part.object_shared_data_serialization_version;
}

}

MergeTreeWriterSettings::MergeTreeWriterSettings(
    const Settings & global_settings,
    const WriteSettings & query_write_settings_,
    const MergeTreeSettingsPtr & storage_settings,
    const MergeTreeDataPartPtr & data_part,
    bool can_use_adaptive_granularity_,
    bool rewrite_primary_key_,
    bool save_marks_in_cache_,
    bool save_primary_index_in_memory_,
    bool blocks_are_granules_size_,
    bool try_adaptive_codec_)
    : min_compress_block_size(std::min<size_t>(
        (*storage_settings)[MergeTreeSetting::min_compress_block_size] ? (*storage_settings)[MergeTreeSetting::min_compress_block_size] : global_settings[Setting::min_compress_block_size],
        MAX_COMPRESS_BLOCK_SIZE))
    , max_compress_block_size(std::min<size_t>(
        (*storage_settings)[MergeTreeSetting::max_compress_block_size] ? (*storage_settings)[MergeTreeSetting::max_compress_block_size] : global_settings[Setting::max_compress_block_size],
        MAX_COMPRESS_BLOCK_SIZE))
    , marks_compression_codec((*storage_settings)[MergeTreeSetting::marks_compression_codec])
    , marks_compress_block_size(std::min<size_t>((*storage_settings)[MergeTreeSetting::marks_compress_block_size], MAX_COMPRESS_BLOCK_SIZE))
    , compress_primary_key((*storage_settings)[MergeTreeSetting::compress_primary_key])
    , primary_key_compression_codec((*storage_settings)[MergeTreeSetting::primary_key_compression_codec])
    , primary_key_compress_block_size(std::min<size_t>((*storage_settings)[MergeTreeSetting::primary_key_compress_block_size], MAX_COMPRESS_BLOCK_SIZE))
    , can_use_adaptive_granularity(can_use_adaptive_granularity_)
    , rewrite_primary_key(rewrite_primary_key_)
    , save_marks_in_cache(save_marks_in_cache_)
    , save_primary_index_in_memory(save_primary_index_in_memory_)
    , compact_parts_max_bytes_to_buffer((*storage_settings)[MergeTreeSetting::compact_parts_max_bytes_to_buffer])
    , compact_parts_max_granules_to_buffer((*storage_settings)[MergeTreeSetting::compact_parts_max_granules_to_buffer])
    , blocks_are_granules_size(blocks_are_granules_size_)
    , query_write_settings(query_write_settings_)
    , low_cardinality_max_dictionary_size(global_settings[Setting::low_cardinality_max_dictionary_size])
    , low_cardinality_use_single_dictionary_for_part(global_settings[Setting::low_cardinality_use_single_dictionary_for_part] != 0)
    , use_compact_variant_discriminators_serialization((*storage_settings)[MergeTreeSetting::use_compact_variant_discriminators_serialization])
    , dynamic_serialization_version(global_settings[Setting::merge_tree_use_v1_object_and_dynamic_serialization] ? MergeTreeDynamicSerializationVersion::V1 : (*storage_settings)[MergeTreeSetting::dynamic_serialization_version])
    , object_serialization_version(global_settings[Setting::merge_tree_use_v1_object_and_dynamic_serialization] ? MergeTreeObjectSerializationVersion::V1 : (*storage_settings)[MergeTreeSetting::object_serialization_version])
    , object_shared_data_serialization_version(getObjectSharedDataSerializationVersion(*data_part))
    , object_shared_data_buckets(isCompactPart(data_part) ? (*storage_settings)[MergeTreeSetting::object_shared_data_buckets_for_compact_part] : (*storage_settings)[MergeTreeSetting::object_shared_data_buckets_for_wide_part])
    , object_shared_data_target_chunk_rows((*storage_settings)[MergeTreeSetting::object_shared_data_target_chunk_rows])
    , object_shared_data_max_paths_in_statistics((*storage_settings)[MergeTreeSetting::object_shared_data_max_paths_in_statistics])
    , object_typed_shared_data_serialization_version((*storage_settings)[MergeTreeSetting::object_typed_shared_data_serialization_version])
    , serialization_spill_max_bytes_to_buffer((*storage_settings)[MergeTreeSetting::serialization_spill_max_bytes_to_buffer])
    , serialization_spill_max_temporary_data_size((*storage_settings)[MergeTreeSetting::serialization_spill_max_temporary_data_size])
    , serialization_spill_error_mode((*storage_settings)[MergeTreeSetting::serialization_spill_error_mode])
    , serialization_spill_to_part_disk_only((*storage_settings)[MergeTreeSetting::serialization_spill_to_part_disk_only])
    , max_shared_typed_paths_to_store_separately_in_compact_parts((*storage_settings)[MergeTreeSetting::max_shared_typed_paths_to_store_separately_in_compact_parts])
    , max_buckets_in_map((*storage_settings)[MergeTreeSetting::max_buckets_in_map])
    , map_buckets_strategy((*storage_settings)[MergeTreeSetting::map_buckets_strategy])
    , map_buckets_coefficient(static_cast<double>((*storage_settings)[MergeTreeSetting::map_buckets_coefficient]))
    , map_buckets_min_avg_size((*storage_settings)[MergeTreeSetting::map_buckets_min_avg_size])
    , use_adaptive_write_buffer_for_dynamic_subcolumns((*storage_settings)[MergeTreeSetting::use_adaptive_write_buffer_for_dynamic_subcolumns])
    , use_adaptive_write_buffer_for_skip_indexes((*storage_settings)[MergeTreeSetting::use_adaptive_write_buffer_for_skip_indexes])
    , min_columns_to_activate_adaptive_write_buffer((*storage_settings)[MergeTreeSetting::min_columns_to_activate_adaptive_write_buffer])
    , adaptive_write_buffer_initial_size((*storage_settings)[MergeTreeSetting::adaptive_write_buffer_initial_size])
    , max_memory_ratio_to_activate_adaptive_write_buffer(query_write_settings_.allow_adaptive_write_buffer_by_memory_ratio
        ? static_cast<float>((*storage_settings)[MergeTreeSetting::max_memory_ratio_to_activate_adaptive_write_buffer]) : 0.f)
    , compress_per_column_in_compact_parts((*storage_settings)[MergeTreeSetting::compress_per_column_in_compact_parts])
    , compress_per_substream_in_compact_parts((*storage_settings)[MergeTreeSetting::compress_per_substream_in_compact_parts])
    , apply_adaptive_codec(try_adaptive_codec_ && (*storage_settings)[MergeTreeSetting::enable_adaptive_codec_selection])
    , adaptive_codec_selection_period(isCompactPart(data_part) ? 1 : (*storage_settings)[MergeTreeSetting::adaptive_codec_selection_period])
    , only_generic_codecs(data_part->info.isPatch() || data_part->isProjectionPart())
    , is_patch_part(data_part->info.isPatch())
{
}

MergeTreeReaderSettings MergeTreeReaderSettings::createFromContext(const ContextPtr & context)
{
    const auto & settings = context->getSettingsRef();

    MergeTreeReaderSettings result;
    result.read_settings = context->getReadSettings();
    result.save_marks_in_cache = true;
    result.checksum_on_read = settings[Setting::checksum_on_read];
    result.apply_deleted_mask = settings[Setting::apply_deleted_mask];
    result.use_asynchronous_read_from_pool = settings[Setting::allow_asynchronous_read_from_io_pool_for_merge_tree]
        && (settings[Setting::max_streams_to_max_threads_ratio] > 1 || settings[Setting::max_streams_for_merge_tree_reading] > 1);
    result.enable_multiple_prewhere_read_steps = settings[Setting::enable_multiple_prewhere_read_steps];
    /// With `force_enable` every function is executed lazily, so any condition can be guarded by the preceding PREWHERE steps.
    result.force_short_circuit_execution = settings[Setting::query_plan_merge_filters]
        || settings[Setting::short_circuit_function_evaluation] == ShortCircuitFunctionEvaluation::FORCE_ENABLE;
    /// `apply_deleted_mask = 0` reads deleted rows, so its entries and those of normal reads are not
    /// interchangeable. The setting is a debugging aid, so such queries skip the cache instead of
    /// getting a key space of their own. Mirrored on the read side in MergeTreeDataSelectExecutor.
    result.use_query_condition_cache = settings[Setting::use_query_condition_cache] && settings[Setting::apply_deleted_mask];
    result.use_query_condition_cache_for_time_conditions = settings[Setting::use_query_condition_cache_for_time_conditions];
    result.query_condition_cache_time_condition_grid_factor = static_cast<double>(settings[Setting::query_condition_cache_time_condition_grid_factor]);
    result.query_condition_cache_settings_salt = queryConditionCacheSettingsSalt(settings);
    result.enable_columns_cache_reads = settings[Setting::enable_reads_from_columns_cache];
    result.enable_columns_cache_writes = settings[Setting::enable_writes_to_columns_cache];
    result.columns_cache_wait_for_concurrent_fills = settings[Setting::columns_cache_wait_for_concurrent_fills];
    result.use_deserialization_prefixes_cache = settings[Setting::merge_tree_use_deserialization_prefixes_cache];
    result.use_prefixes_deserialization_thread_pool = settings[Setting::merge_tree_use_prefixes_deserialization_thread_pool];
    result.prefetch_json_shared_data_substreams = settings[Setting::merge_tree_prefetch_json_shared_data_substreams];
    result.object_shared_data_max_sub_object_paths_to_read_separately = settings[Setting::object_shared_data_max_sub_object_paths_to_read_separately];
    result.secondary_indices_enable_bulk_filtering = settings[Setting::secondary_indexes_enable_bulk_filtering];
    result.bulk_filtering_chunk_size = settings[Setting::max_block_size];
    result.merge_tree_min_bytes_for_seek = settings[Setting::merge_tree_min_bytes_for_seek];
    result.merge_tree_min_rows_for_seek = settings[Setting::merge_tree_min_rows_for_seek];
    result.merge_tree_coarse_index_granularity = settings[Setting::merge_tree_coarse_index_granularity];
    result.merge_tree_generic_exclusion_search_max_steps = settings[Setting::merge_tree_generic_exclusion_search_max_steps];
    result.filesystem_prefetches_limit = settings[Setting::filesystem_prefetches_limit];
    result.load_marks_asynchronously = settings[Setting::load_marks_asynchronously];
    result.use_streaming_marks_compression = settings[Setting::use_streaming_marks_compression];
    result.collect_predicate_statistics = settings[Setting::predicate_statistics_sample_rate] > 0;
    result.use_page_cache_lookahead_for_text_index = settings[Setting::use_page_cache_lookahead_for_text_index];
    return result;
}

MergeTreeReaderSettings MergeTreeReaderSettings::createForQuery(const ContextPtr & context, const MergeTreeSettings & storage_settings, const SelectQueryInfo & query_info)
{
    auto result = createFromContext(context);
    const auto & settings = context->getSettingsRef();
    result.read_in_order = query_info.input_order_info != nullptr;
    result.compact_parts_read_method = storage_settings[MergeTreeSetting::compact_parts_max_granules_to_buffer] >= settings[Setting::merge_tree_compact_parts_min_granules_to_multibuffer_read]
        ? CompactPartsReadMethod::MultiBuffer
        : CompactPartsReadMethod::SingleBuffer;
    return result;
}

MergeTreeReaderSettings MergeTreeReaderSettings::createForMergeMutation(ReadSettings read_settings)
{
    MergeTreeReaderSettings result;
    result.read_settings = std::move(read_settings);
    result.load_marks_asynchronously = false;
    result.save_marks_in_cache = false;
    result.can_read_part_without_marks = true;
    result.is_merge_or_mutation = true;
    return result;
}

MergeTreeReaderSettings MergeTreeReaderSettings::createFromSettings(ReadSettings read_settings)
{
    MergeTreeReaderSettings result;
    result.read_settings = std::move(read_settings);
    result.load_marks_asynchronously = false;
    return result;
}

}
