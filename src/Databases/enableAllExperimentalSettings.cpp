#include <Compression/CompressionFactory.h>
#include <Core/Field.h>
#include <Databases/enableAllExperimentalSettings.h>
#include <Interpreters/Context.h>

namespace DB
{

/*
 * Enables all settings that allow the use of experimental, deprecated, or potentially unsafe features
 * in a CREATE query. This function is used in DatabaseReplicated::recoverLostReplica() to create tables
 * when the original settings used to create the table are not available.
 */

void enableAllExperimentalSettings(ContextMutablePtr context)
{
    for (const auto & name : CompressionCodecFactory::instance().getGateSettingNames())
        context->setSetting(name, 1);
    context->setSetting("enable_table_namespaces", 1);
    context->setSetting("allow_experimental_funnel_functions", 1);
    context->setSetting("allow_experimental_nlp_functions", 1);
    context->setSetting("allow_fuzz_query_functions", 1);
    context->setSetting("allow_experimental_hash_functions", 1);
    context->setSetting("enable_keyed_recursive_cte", 1);
    context->setSetting("enable_ipcrypt", 1);
    context->setSetting("allow_experimental_vector_similarity_index", 1);
    context->setSetting("allow_experimental_text_index_lazy_apply", 1);
    context->setSetting("allow_experimental_window_functions", 1);
    context->setSetting("allow_experimental_geo_types", 1);
    context->setSetting("allow_experimental_map_type", 1);
    context->setSetting("allow_experimental_bigint_types", 1);
    context->setSetting("allow_experimental_bfloat16_type", 1);
    context->setSetting("allow_experimental_time_time64_type", 1);
    context->setSetting("allow_experimental_nullable_tuple_type", 1);
    context->setSetting("allow_experimental_correlated_subqueries", 1);
    context->setSetting("allow_experimental_lateral_join", 1);
    context->setSetting("allow_experimental_unique_key", 1);
    context->setSetting("allow_deprecated_error_prone_window_functions", 1);

    context->setSetting("enable_xgboost", 1);
    context->setSetting("enable_elasticsearch", 1);

    context->setSetting("allow_suspicious_low_cardinality_types", 1);
    context->setSetting("allow_suspicious_fixed_string_types", 1);
    context->setSetting("allow_suspicious_types_in_group_by", 1);
    context->setSetting("allow_suspicious_types_in_order_by", 1);
    context->setSetting("allow_suspicious_indices", 1);
    context->setSetting("allow_minmax_index_for_json", 1);
    context->setSetting("allow_suspicious_codecs", 1);
    context->setSetting("allow_hyperscan", 1);
    context->setSetting("allow_simdjson", 1);
    context->setSetting("allow_deprecated_syntax_for_merge_tree", 1);
    context->setSetting("allow_suspicious_primary_key", 1);
    context->setSetting("allow_reserved_column_names", 1);
    context->setSetting("allow_unstable_functions_in_keys", 1);
    context->setSetting("allow_time_zone_dependent_functions_in_keys", 1);
    context->setSetting("allow_suspicious_ttl_expressions", 1);
    context->setSetting("allow_suspicious_variant_types", 1);
    context->setSetting("allow_create_index_without_type", 1);
    context->setSetting("allow_experimental_s3queue", 1);
    context->setSetting("allow_experimental_database_iceberg", 1);
    context->setSetting("allow_experimental_database_hms_catalog", 1);
    context->setSetting("allow_experimental_database_unity_catalog", 1);
    context->setSetting("allow_experimental_database_glue_catalog", 1);
    context->setSetting("allow_database_unity_catalog", 1);
    context->setSetting("allow_database_glue_catalog", 1);
    context->setSetting("allow_database_iceberg", 1);
    context->setSetting("allow_experimental_ytsaurus_table_function", 1);
    context->setSetting("allow_experimental_eval_table_function", 1);
    context->setSetting("allow_experimental_ytsaurus_table_engine", 1);
    context->setSetting("allow_experimental_ytsaurus_dictionary_source", 1);
    context->setSetting("allow_experimental_time_series_aggregate_functions", 1);
    context->setSetting("allow_experimental_lightweight_update", 1);
    context->setSetting("allow_insert_into_iceberg", 1);
    context->setSetting("allow_iceberg_remove_orphan_files", 1);
    context->setSetting("allow_experimental_expire_snapshots", 1);
    context->setSetting("allow_experimental_delta_lake_writes", 1);
    context->setSetting("allow_delta_lake_create_table", 1);
    context->setSetting("allow_experimental_paimon_storage_engine", 1);
    context->setSetting("enable_pulsar", 1);
    context->setSetting("allow_dynamic_type_in_join_keys", 1);
    context->setSetting("allow_experimental_alias_table_engine", 1);
    context->setSetting("allow_experimental_database_paimon_rest_catalog", 1);
    context->setSetting("allow_experimental_object_storage_queue_hive_partitioning", 1);
    context->setSetting("allow_experimental_json_lazy_type_hints", 1);
    context->setSetting("allow_experimental_shuffle_query", 1);
    context->setSetting("allow_experimental_url_wildcard_from_index_pages", 1);
    context->setSetting("allow_experimental_full_text_index", 1);

    /// clickhouse-private settings
    context->setSetting("allow_experimental_shared_set_join", 1);
}

}
