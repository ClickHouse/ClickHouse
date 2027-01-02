#include <Client/BuzzHouse/Generator/RandomSettings.h>
#include <Common/ProfileEvents.h>
#include <Core/Defines.h>

namespace DB
{
namespace ErrorCodes
{
extern const int BUZZHOUSE;
}
}

namespace BuzzHouse
{

const std::unordered_set<String> blockSizes = {"1", "2", "4", "8", "16", "32", "64", "1024", "2048", "4096", "16384", "1048576"}; /// 1MB

static const auto nastyStrings = [](RandomGenerator & rg, FuzzConfig &)
{
    String ret = "'";

    for (const char c : rg.pickRandomly(rg.nasty_strings))
    {
        ret += (c == '\'') ? "''" : String(1, c);
    }
    ret += "'";
    return ret;
};

static const auto setSetting = CHSetting(
    [](RandomGenerator & rg, FuzzConfig &)
    {
        static const DB::Strings choices = {"''", "'ALL'", "'DISTINCT'"};
        return rg.pickRandomly(choices);
    },
    {},
    false);

std::unordered_map<String, CHSetting> hotSettings;

String settingCombinations(RandomGenerator & rg, DB::Strings && choices)
{
    String res;

    if (rg.nextBool())
    {
        /// Pick just one
        res = rg.pickRandomly(choices);
    }
    else
    {
        /// Pick a combination of some or none
        const uint32_t nalgo = rg.randomInt<uint32_t>(0, static_cast<uint32_t>(choices.size()));

        std::shuffle(choices.begin(), choices.end(), rg.generator);
        for (uint32_t i = 0; i < nalgo; i++)
        {
            if (i != 0)
            {
                res += ",";
            }
            res += choices[i];
        }
    }
    return "'" + res + "'";
}

/// A codec argument, with `bad_args` sometimes out of its range, e.g. `Delta(9)` or `ZSTD(-131073)`
static String codecArgument(RandomGenerator & rg, const bool bad_args, const int64_t valid)
{
    if (bad_args && rg.nextSmallNumber() < 3)
    {
        return std::to_string(rg.nextBool() ? static_cast<int64_t>(rg.nextRandomInt16()) : rg.nextRandomInt64());
    }
    return std::to_string(valid);
}

static String formatCodecChoices(RandomGenerator & rg, const DB::Strings & choices, const bool bad_args = false)
{
    String res;
    for (size_t i = 0; i < choices.size(); i++)
    {
        if (i != 0)
        {
            res += ",";
        }
        res += choices[i];
        if (choices[i] == "LZ4HC" && rg.nextBool())
        {
            res += "(";
            res += codecArgument(rg, bad_args, rg.randomInt<uint32_t>(0, 12));
            res += ")";
        }
        else if (choices[i] == "ZSTD" && rg.nextBool())
        {
            res += "(";
            res += codecArgument(rg, bad_args, rg.randomInt<uint32_t>(1, 22));
            if (rg.nextBool())
            {
                /// Optional second argument: zstd window log; 0 means the library default.
                /// Interacts with the `zstd_window_log_max` setting on the read side.
                res += ",";
                res += codecArgument(rg, bad_args, rg.nextBool() ? 0 : rg.randomInt<uint32_t>(10, 31));
            }
            res += ")";
        }
        else if (choices[i] == "PCO" && rg.nextBool())
        {
            /// Optional compression level, 0 to 12; default is 8.
            res += "(";
            res += codecArgument(rg, bad_args, rg.randomInt<uint32_t>(0, 12));
            res += ")";
        }
        else if (choices[i] == "MinLZ" && rg.nextBool())
        {
            /// Optional compression level: -1, 1 or 2 for classic blocks, 4 to 7 add entropy coding; default is 1.
            static const std::vector<int64_t> minlz_levels = {-1, 1, 2, 4, 5, 6, 7};
            res += "(";
            res += codecArgument(rg, bad_args, rg.pickRandomly(minlz_levels));
            res += ")";
        }
        else if (choices[i] == "ZXC" && rg.nextBool())
        {
            /// Optional compression level, 1 (fastest) to 7 (max density); default is 3.
            res += "(";
            res += codecArgument(rg, bad_args, rg.randomInt<uint32_t>(1, 7));
            res += ")";
        }
        else if ((choices[i] == "Delta" || choices[i] == "DoubleDelta") && rg.nextBool())
        {
            res += "(";
            res += codecArgument(rg, bad_args, UINT32_C(1) << rg.randomInt<uint32_t>(0, 3));
            res += ")";
        }
        else if (choices[i] == "Gorilla" && rg.nextBool())
        {
            res += "(";
            res += codecArgument(rg, bad_args, rg.nextBool() ? 4 : 8);
            res += ")";
        }
        else if (choices[i] == "FPC" && rg.nextBool())
        {
            res += "(";
            res += codecArgument(rg, bad_args, rg.randomInt<uint32_t>(1, 28));
            res += ",";
            res += codecArgument(rg, bad_args, rg.nextBool() ? 4 : 8);
            res += ")";
        }
        else if (choices[i] == "T64" && rg.nextBool())
        {
            /// Transposition variant: 'byte' (the default), 'bit' (full bit transpose), or their `_mask` forms,
            /// which keep only the bits that differ in a block
            static const DB::Strings t64_variants = {"bit", "byte", "bit_mask", "byte_mask"};
            res += "('";
            res += rg.pickRandomly(t64_variants);
            res += "')";
        }
        else if (choices[i] == "ALP" && rg.nextBool())
        {
            /// Encoding variant: AUTO (sample and pick), STD (integerization) or RD (real doubles).
            /// Must be a bare identifier, not a string literal.
            static const DB::Strings alp_variants = {"AUTO", "STD", "RD"};
            res += "(";
            res += rg.pickRandomly(alp_variants);
            res += ")";
        }
        else if (choices[i] == "SZ3" && rg.nextBool())
        {
            /// Lossy float-only codec: SZ3('<algorithm>', '<error_bound_mode>', <error_value>).
            /// All three arguments are required together; the value must be finite and positive.
            static const DB::Strings sz3_algorithms = {"ALGO_LORENZO_REG", "ALGO_INTERP_LORENZO", "ALGO_INTERP"};
            static const DB::Strings sz3_error_modes = {"ABS", "REL", "PSNR", "ABS_AND_REL"};
            static const DB::Strings sz3_error_values = {"0.0001", "0.001", "0.01", "0.1", "1"};
            res += "('";
            res += rg.pickRandomly(sz3_algorithms);
            res += "', '";
            res += rg.pickRandomly(sz3_error_modes);
            res += "', ";
            res += rg.pickRandomly(sz3_error_values);
            res += ")";
        }
        else if (choices[i] == "Quantized")
        {
            /// Vector-quantization codec, only for Array(Float32/Float64/BFloat16); arguments are mandatory.
            /// Quantized('<method>', dimensions[, ...]); dimensions is a multiple of 8 so every method accepts it.
            static const DB::Strings quant_methods = {"turboquant", "rabitq", "int8", "prefix", "product"};
            const String method = rg.pickRandomly(quant_methods);
            const uint32_t dimensions = rg.randomInt<uint32_t>(1, 64) * 8;

            res += "('";
            res += method;
            res += "', ";
            res += std::to_string(dimensions);
            if (method == "prefix")
            {
                /// leading dimensions in [1, dimensions], then format 'int8' or 'bf16'.
                res += ", ";
                res += std::to_string(rg.randomInt<uint32_t>(1, dimensions));
                res += rg.nextBool() ? ", 'int8'" : ", 'bf16'";
            }
            else if (method == "product")
            {
                /// nbits in [1, 16] (capped at 8 to keep the codebook within limits), m > 0 dividing dimensions.
                static const std::vector<uint32_t> subspaces = {1, 2, 4, 8};
                res += ", ";
                res += std::to_string(rg.randomInt<uint32_t>(1, 8));
                res += ", ";
                res += std::to_string(rg.pickRandomly(subspaces));
            }
            res += ")";
        }
    }
    return res;
}

static DB::Strings pickCodecSubset(RandomGenerator & rg, const DB::Strings & pool)
{
    DB::Strings choices;
    if (rg.nextBool())
    {
        choices.emplace_back(rg.pickRandomly(pool));
    }
    else
    {
        std::vector<uint32_t> ids;
        const uint32_t ncodecs = rg.randomInt<uint32_t>(1, std::min(UINT32_C(4), static_cast<uint32_t>(pool.size())));

        for (size_t i = 0; i < pool.size(); i++)
        {
            ids.emplace_back(static_cast<uint32_t>(i));
        }
        std::shuffle(ids.begin(), ids.end(), rg.generator);
        for (uint32_t i = 0; i < ncodecs; i++)
        {
            choices.emplace_back(pool[ids[i]]);
        }
    }
    return choices;
}

/// `FirstApplicable(a, b, ...)` uses the first alternative that applies to the data type, so its alternatives come from
/// every codec, not only the ones of the type. An alternative can be a `Multiple(...)` chain. Without a general codec at
/// the end no alternative may apply, which is an error, also when the type is unknown, as for a default codec.
String formatFirstApplicable(RandomGenerator & rg, const bool bad_args)
{
    String res = "FirstApplicable(";
    const uint32_t alternatives = rg.randomInt<uint32_t>(1, 3);

    for (uint32_t i = 0; i < alternatives; i++)
    {
        if (i != 0)
        {
            res += ", ";
        }
        if (rg.nextSmallNumber() < 3)
        {
            res += "Multiple(" + formatCodecChoices(rg, pickCodecSubset(rg, codecs), bad_args) + ")";
        }
        else
        {
            res += formatCodecChoices(rg, {rg.pickRandomly(codecs)}, bad_args);
        }
    }
    if (rg.nextSmallNumber() < 10)
    {
        res += ", ";
        res += formatCodecChoices(rg, {rg.nextBool() ? "ZSTD" : "LZ4"}, bad_args);
    }
    res += ")";
    return res;
}

String generateNextCodecString(RandomGenerator & rg, const bool bad_args)
{
    if (rg.nextSmallNumber() < 3)
    {
        return formatFirstApplicable(rg, bad_args);
    }
    return formatCodecChoices(rg, pickCodecSubset(rg, codecs), bad_args);
}

/// Unwraps `Nullable` and `LowCardinality` wrappers, returning the concrete leaf type.
static const SQLType * leafType(const SQLType * tp)
{
    while (tp)
    {
        const SQLTypeClass tc = tp->getTypeClass();
        if (tc == SQLTypeClass::NULLABLE)
        {
            tp = static_cast<const Nullable *>(tp)->subtype.get();
        }
        else if (tc == SQLTypeClass::LOWCARDINALITY)
        {
            tp = static_cast<const LowCardinality *>(tp)->subtype.get();
        }
        else
        {
            break;
        }
    }
    return tp;
}

/// General-purpose compression codecs: work on any column type.
static const DB::Strings kGeneralCodecs = {"LZ4", "LZ4HC", "ZSTD", "ZXC", "MinLZ", "NONE", "AES_128_GCM_SIV", "AES_256_GCM_SIV"};

String generateNextCodecStringForType(RandomGenerator & rg, const SQLType * tp, const bool lossy)
{
    /// Build the codec pool based on the leaf type class.
    const SQLType * leaf = leafType(tp);
    DB::Strings pool = kGeneralCodecs;

    switch (leaf->getTypeClass())
    {
        case SQLTypeClass::BOOL:
            /// Bool is stored as UInt8 (8-bit integer): all narrow-int codecs apply.
            pool.insert(pool.end(), {"Delta", "DoubleDelta", "T64", "GCD", "PCO"});
            break;
        case SQLTypeClass::INT:
            /// DoubleDelta and T64 support integers up to 64 bits; GCD supports all integer widths.
            pool.emplace_back("Delta");
            pool.emplace_back("GCD");
            if (static_cast<const IntType *>(leaf)->size <= 64)
            {
                /// PCO supports numeric types of 1, 2, 4 or 8 bytes.
                pool.emplace_back("DoubleDelta");
                pool.emplace_back("T64");
                pool.emplace_back("PCO");
            }
            break;
        case SQLTypeClass::FLOAT:
            pool.emplace_back("Delta");
            pool.emplace_back("PCO");
            if (static_cast<const FloatType *>(leaf)->size >= 32)
            {
                /// Gorilla, FPC, ALP, Wallaby support Float32 and Float64 but not BFloat16.
                /// SZ3 is lossy and Float32/Float64-only (rejected on Map keys and untyped codec settings).
                pool.insert(pool.end(), {"Gorilla", "FPC", "ALP", "Wallaby"});
                if (lossy)
                    pool.emplace_back("SZ3");
            }
            break;
        case SQLTypeClass::DATE: pool.insert(pool.end(), {"Delta", "DoubleDelta", "T64", "PCO"}); break;
        case SQLTypeClass::DATETIME:
            pool.emplace_back("Delta");
            pool.emplace_back("PCO");
            if (!static_cast<const DateTimeType *>(leaf)->extended)
            {
                /// DateTime (32-bit) supports DoubleDelta and T64; DateTime64 does not.
                pool.emplace_back("DoubleDelta");
                pool.emplace_back("T64");
            }
            break;
        case SQLTypeClass::DECIMAL: {
            /// Delta works for Decimal32/64; for wider precisions it may fail but is rare enough.
            pool.emplace_back("Delta");
            pool.emplace_back("PCO");
            break;
        }
        case SQLTypeClass::ARRAY: {
            /// The Quantized (vector quantization) codec applies only to Array(Float32/Float64/BFloat16),
            /// i.e. an array whose element is a bare Float (a Nullable/LowCardinality element is rejected).
            const auto * subtype = static_cast<const ArrayType *>(leaf)->subtype.get();
            if (lossy && subtype && subtype->getTypeClass() == SQLTypeClass::FLOAT)
                pool.emplace_back("Quantized");
            break;
        }
        default:
            /// Other types just support general-purpose codecs
            break;
    }
    if (rg.nextSmallNumber() < 3)
    {
        return formatFirstApplicable(rg);
    }
    return formatCodecChoices(rg, pickCodecSubset(rg, pool));
}

String getNextIcebergTimestamp(RandomGenerator & rg, FuzzConfig & fc)
{
    if (rg.nextBool())
    {
        return fc.getRandomIcebergHistoryValue("toUnixTimestamp64Milli(\"made_current_at\")");
    }
    else
    {
        static const std::vector<uint32_t> values = {1, 2, 3, 5, 10, 15, 20};
        const auto now = std::chrono::system_clock::now();

        /// Convert to milliseconds since epoch
        auto ms = duration_cast<std::chrono::milliseconds>(now.time_since_epoch()).count();
        ms -= (rg.pickRandomly(values) * 1000);
        return std::to_string(ms);
    }
}

/// Delta Lake versions and Paimon snapshot ids are small sequential numbers (each write adds one),
/// so low values usually exist. `DEFAULT` resets the pin to the latest version.
static String getNextLakeVersion(RandomGenerator & rg, const int64_t min_version)
{
    return rg.nextSmallNumber() < 3 ? "DEFAULT" : std::to_string(rg.randomInt<int64_t>(min_version, min_version + 10));
}

/// Returns a DateTime string suitable for expire_snapshots positional/expire_before arguments.
/// The parser uses readDateTimeText (expects "YYYY-MM-DD HH:MM:SS") and then multiplies by 1000,
/// so we must produce seconds-granularity DateTime strings, not millisecond integers.
String getNextIcebergExpireTimestamp(RandomGenerator & rg, FuzzConfig & fc)
{
    if (rg.nextBool())
    {
        /// Convert history ms timestamp to DateTime string that readDateTimeText can parse.
        return fc.getRandomIcebergHistoryValue("toString(toDateTime(\"made_current_at\"))");
    }
    else
    {
        char buf[32];
        struct tm tm_buf{};
        static const std::vector<uint32_t> offsets_sec = {1, 2, 3, 5, 10, 15, 20, 30, 60};
        const auto now = std::chrono::system_clock::now();
        auto secs = static_cast<time_t>(duration_cast<std::chrono::seconds>(now.time_since_epoch()).count());

        secs -= rg.pickRandomly(offsets_sec);
        if (!localtime_r(&secs, &tm_buf) || !strftime(buf, sizeof(buf), "%Y-%m-%d %H:%M:%S", &tm_buf))
            return {};
        return buf;
    }
}

std::unordered_map<String, CHSetting> performanceSettings
    = {{"adaptive_aggregator_combine_rows", trueOrFalseSetting},
       {"adaptive_aggregator_disable_thaw", trueOrFalseSetting},
       {"allow_aggregate_partitions_independently", trueOrFalseSetting},
       {"allow_block_nested_loop_join", trueOrFalseSetting},
       {"allow_calculating_subcolumns_sizes_for_merge_tree_reading", trueOrFalseSetting},
       {"allow_creating_set_partitions_independently", trueOrFalseSetting},
       {"allow_distinct_partitions_independently", trueOrFalseSetting},
       {"allow_execute_multiif_columnar", trueOrFalseSetting},
       {"allow_general_join_planning", trueOrFalseSetting},
       {"allow_join_right_table_sorting", trueOrFalseSetting},
       {"allow_key_condition_coalesce_rewrite", trueOrFalseSetting},
       {"allow_limit_by_partitions_independently", trueOrFalseSetting},
       {"allow_parallel_distinct", trueOrFalseSetting},
       {"allow_preliminary_distinct_abandoning", trueOrFalseSetting},
       {"allow_push_predicate_ast_for_distributed_subqueries", trueOrFalseSetting},
       {"allow_push_predicate_when_subquery_contains_with", trueOrFalseSetting},
       {"allow_reorder_prewhere_conditions", trueOrFalseSetting},
       {"allow_simdjson", trueOrFalseSetting},
       {"allow_statistics_optimize", trueOrFalseSetting},
       {"allow_window_partitions_independently", trueOrFalseSetting},
       {"analyze_index_match_key_by_structure", trueOrFalseSetting},
       {"analyze_index_with_multiple_key_columns_per_condition", trueOrFalseSetting},
       {"apply_string_filters_during_scan", trueOrFalseSetting},
       {"automatic_parallel_replicas_ignore_thresholds", trueOrFalseSetting},
       {"automatic_parallel_replicas_max_duplicated_read_ratio", probRangeSetting},
       {"automatic_parallel_replicas_remember_boundary", trueOrFalseSetting},
       /// The ratio of the larger to the smaller row count before the statistics are collected again
       {"automatic_parallel_replicas_statistics_drift_ratio",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &)
            {
                static const DB::Strings choices = {"1", "1.01", "1.5", "2", "10", "1000"};
                return rg.pickRandomly(choices);
            },
            {"1", "1.5", "1000"},
            false)},
       {"automatic_parallel_replicas_undecided_retry_after_executions",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 20)); },
            {"0", "1", "10"},
            false)},
       {"cascades_aggregation_pushdown", trueOrFalseSetting},
       {"cascades_distinct_aggregation_split", trueOrFalseSetting},
       {"cluster_function_process_archive_on_multiple_nodes", trueOrFalseSetting},
       {"columns_cache_wait_for_concurrent_fills", trueOrFalseSetting},
       {"compile_aggregate_expressions", trueOrFalseSetting},
       {"compile_expressions", trueOrFalseSetting},
       {"compile_regular_expressions", trueOrFalseSetting},
       {"compile_regular_expressions_to_bitstreams", trueOrFalseSetting},
       {"compile_sort_description", trueOrFalseSetting},
       {"correlated_subqueries_substitute_equivalent_expressions", trueOrFalseSetting},
       {"correlated_subqueries_use_in_memory_buffer", trueOrFalseSetting},
       {"defer_partition_pruning_after_final", trueOrFalseSetting},
       {"distributed_plan_exchange_compression_method",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &)
            {
                static const DB::Strings choices = {"''", "'NONE'", "'LZ4'", "'LZ4HC'", "'ZSTD'"};
                return rg.pickRandomly(choices);
            },
            {"''", "'NONE'", "'LZ4'", "'LZ4HC'", "'ZSTD'"},
            false)},
       {"distributed_plan_exchange_max_held_state_packet_bytes",
        CHSetting(bytesRange, {"0", "1", "1024", "65536", "1048576"}, false)},
       {"distributed_plan_exchange_zstd_compression_level",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(1, 22)); },
            {"1", "3", "22"},
            false)},
       {"distributed_plan_join_runtime_filters", trueOrFalseSetting},
       {"distributed_plan_partial_aggregation_before_shuffle", trueOrFalseSetting},
       {"enable_adaptive_aggregator", trueOrFalseSetting},
       {"enable_add_distinct_to_in_subqueries", trueOrFalseSetting},
       {"enable_amac_in_hash_join",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &)
            {
                static const DB::Strings choices = {"'auto'", "'on'", "'off'"};
                return rg.pickRandomly(choices);
            },
            {"'auto'", "'on'", "'off'"},
            false)},
       {"enable_automatic_decision_for_merging_across_partitions_for_final", trueOrFalseSetting},
       {"enable_cascades_optimizer", trueOrFalseSetting},
       {"enable_function_early_short_circuit", trueOrFalseSetting},
       {"enable_group_by_top_k_dynamic_filtering", trueOrFalseSetting},
       {"enable_group_by_top_k_optimization", trueOrFalseSetting},
       {"enable_hash_join_row_store", trueOrFalseSetting},
       {"enable_identifier_resolve_cache", trueOrFalseSetting},
       {"enable_join_fixed_hash_table_conversion", trueOrFalseSetting},
       {"enable_join_key_only_hash_tables", trueOrFalseSetting},
       {"enable_join_runtime_filters", trueOrFalseSetting},
       {"enable_join_runtime_filters_index_analysis", trueOrFalseSetting},
       {"enable_join_seal_gated_reading", trueOrFalseSetting},
       {"enable_join_transitive_predicates", trueOrFalseSetting},
       {"enable_lazy_columns_replication", trueOrFalseSetting},
       {"enable_optimize_predicate_expression_to_final_subquery", trueOrFalseSetting},
       {"enable_packed_string_keys_in_aggregation", trueOrFalseSetting},
       {"enable_fixed_and_packed_string_keys_in_aggregation", trueOrFalseSetting},
       {"enable_packed_string_keys_in_hash_join", trueOrFalseSetting},
       {"enable_parallel_replicas", trueOrFalseSetting},
       {"enable_parallel_single_level_merge", trueOrFalseSetting},
       {"enable_parallel_single_level_merge_by_index", trueOrFalseSetting},
       {"enable_producing_buckets_out_of_order_in_aggregation", trueOrFalseSetting},
       {"enable_robin_hood_hash_for_joins", trueOrFalseSetting},
       {"enable_robin_hood_hash_under_memory_pressure", trueOrFalseSetting},
       {"enable_software_prefetch_in_join", trueOrFalseSetting},
       {"external_storage_push_down_limit", trueOrFalseSetting},
       {"group_by_top_k_optimization_shared_boundary", trueOrFalseSetting},
       {"hash_join_layout",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &)
            {
                static const DB::Strings choices = {"'auto'", "'serial'", "'parallel'"};
                return rg.pickRandomly(choices);
            },
            {"'auto'", "'serial'", "'parallel'"},
            false)},
       {"input_format_parquet_skip_prewhere_for_matching_row_groups", trueOrFalseSetting},
       {"input_format_text_batch_parsing", trueOrFalseSetting},
       {"join_algorithm",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &)
            {
                String res = settingCombinations(
                    rg,
                    {"auto",
                     "default",
                     "direct",
                     "full_sorting_merge",
                     "grace_hash",
                     "hash",
                     "inequality",
                     "parallel_full_sorting_merge",
                     "parallel_hash",
                     "partial_merge",
                     "prefer_partial_merge"});
                /// `inequality` only handles an `ON` with two inequality comparisons, so on its own it
                /// makes every ordinary join fail to plan. Add a fallback when the combination has
                /// none; `grace_hash` and `parallel_hash` serve just as well, hence the substring test
                if (res.contains("inequality") && !res.contains("hash"))
                    res.insert(res.size() - 1, ",hash");
                return res;
            },
            {"'default'",
             "'grace_hash'",
             "'direct, hash'",
             /// `inequality` only handles an `ON` with two inequality comparisons, so keep `hash` as a fallback
             "'inequality, hash'",
             "'hash'",
             "'parallel_hash'",
             "'partial_merge'",
             "'direct'",
             "'auto'",
             "'full_sorting_merge'",
             "'parallel_full_sorting_merge'",
             "'prefer_partial_merge'"},
            false)},
       {"join_runtime_bloom_filter_built_by_join",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &)
            {
                static const DB::Strings choices = {"'auto'", "'forced'", "'off'"};
                return rg.pickRandomly(choices);
            },
            {"'auto'", "'forced'", "'off'"},
            false)},
       {"join_runtime_filter_from_fixed_hash_table", trueOrFalseSetting},
       {"join_runtime_filter_size_from_hash_table_stats", trueOrFalseSetting},
       {"json_use_optimized_type_conversion", trueOrFalseSetting},
       {"max_external_merge_fan_in",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &)
            { return std::to_string(rg.nextSmallNumber() < 3 ? 0 : rg.thresholdGenerator<uint64_t>(0.2, 0.2, 2, 256)); },
            {"0", "2", "64"},
            false)},
       {"max_generic_compression_threads", threadSetting},
       {"minmax_index_bulk_filtering_min_granules",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 2048)); },
            {"0", "1", "1024"},
            false)},
       {"move_all_conditions_to_prewhere", trueOrFalseSetting},
       {"move_primary_key_columns_to_end_of_prewhere", trueOrFalseSetting},
       {"object_shared_data_max_sub_object_paths_to_read_separately",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 64)); },
            {"0", "1", "32"},
            false)},
       {"optimize_aggregation_in_order", trueOrFalseSetting},
       {"optimize_aggregation_in_order_limit", trueOrFalseSetting},
       {"optimize_aggregators_of_group_by_keys", trueOrFalseSetting},
       {"optimize_and_compare_chain", trueOrFalseSetting},
       {"optimize_and_compare_chain_max_hash_work", CHSetting(highRange, {}, false)},
       {"optimize_append_index", trueOrFalseSetting},
       {"optimize_arithmetic_operations_in_aggregate_functions", trueOrFalseSetting},
       {"optimize_constant_columns_after_filter", trueOrFalseSetting},
       {"optimize_dictget_tuple_element", trueOrFalseSetting},
       {"optimize_distinct_in_order", trueOrFalseSetting},
       {"optimize_distributed_group_by_sharding_key", trueOrFalseSetting},
       {"optimize_empty_string_comparisons", trueOrFalseSetting},
       {"optimize_functions_to_subcolumns", trueOrFalseSetting},
       {"optimize_functions_to_subcolumns_on_shards", trueOrFalseSetting},
       {"optimize_group_by_constant_keys", trueOrFalseSetting},
       {"optimize_group_by_function_keys", trueOrFalseSetting},
       {"optimize_if_chain_to_multiif", trueOrFalseSetting},
       {"optimize_if_transform_const_strings_to_lowcardinality", trueOrFalseSetting},
       {"optimize_if_transform_strings_to_enum", trueOrFalseSetting},
       {"optimize_injective_functions_in_group_by", trueOrFalseSetting},
       {"optimize_injective_functions_in_limit_by", trueOrFalseSetting},
       {"optimize_injective_functions_inside_uniq", trueOrFalseSetting},
       {"optimize_inverse_dictionary_lookup", trueOrFalseSetting},
       {"optimize_limit_by_function_keys", trueOrFalseSetting},
       {"optimize_limit_by_in_order", trueOrFalseSetting},
       {"optimize_min_max_from_files", trueOrFalseSetting},
       {"optimize_move_to_prewhere", trueOrFalseSetting},
       {"optimize_move_to_prewhere_if_final", trueOrFalseSetting},
       {"optimize_multiif_to_if", trueOrFalseSetting},
       {"optimize_normalize_count_variants", trueOrFalseSetting},
       {"optimize_prewhere_after_pushdown", trueOrFalseSetting},
       {"optimize_projection_skip_index_ratio", probRangeSetting},
       {"optimize_qbit_distance_function_reads", trueOrFalseSetting},
       {"optimize_read_in_order", trueOrFalseSetting},
       {"optimize_read_in_reverse_order_final", trueOrFalseSetting},
       {"optimize_read_in_window_order", trueOrFalseSetting},
       {"optimize_redundant_comparisons", trueOrFalseSetting},
       {"optimize_redundant_distinct_in_aggregate_functions", trueOrFalseSetting},
       {"optimize_redundant_functions_in_order_by", trueOrFalseSetting},
       {"optimize_respect_aliases", trueOrFalseSetting},
       {"optimize_rewrite_aggregate_function_or_null", trueOrFalseSetting},
       {"optimize_rewrite_aggregate_function_with_if", trueOrFalseSetting},
       {"optimize_rewrite_array_exists_to_has", trueOrFalseSetting},
       {"optimize_rewrite_array_filter_length_to_array_count", trueOrFalseSetting},
       {"optimize_rewrite_has_to_in", trueOrFalseSetting},
       {"optimize_rewrite_like_perfect_affix", trueOrFalseSetting},
       {"optimize_rewrite_regexp_functions", trueOrFalseSetting},
       {"optimize_rewrite_sum_if_to_count_if", trueOrFalseSetting},
       {"optimize_skip_merged_partitions", trueOrFalseSetting},
       {"optimize_skip_unused_shards", trueOrFalseSetting},
       {"optimize_skip_unused_shards_nesting", CHSetting(zeroOneTwo, {"0", "1", "2"}, false)},
       {"optimize_skip_unused_shards_rewrite_in", trueOrFalseSetting},
       {"optimize_sorting_by_input_stream_properties", trueOrFalseSetting},
       {"optimize_substitute_columns", trueOrFalseSetting},
       {"optimize_syntax_fuse_functions", trueOrFalseSetting},
       {"optimize_trivial_approximate_count_query", trueOrFalseSetting},
       {"optimize_trivial_count_query", trueOrFalseSetting},
       {"optimize_trivial_count_with_sparsity_filter", trueOrFalseSetting},
       {"optimize_trivial_group_by_limit_query", trueOrFalseSetting},
       {"optimize_trivial_min_max_query", trueOrFalseSetting},
       {"optimize_trivial_view_pushdown_to_distributed", trueOrFalseSetting},
       {"optimize_truncate_order_by_after_group_by_keys", trueOrFalseSetting},
       {"optimize_uniq_exact_radix_partitioning", trueOrFalseSetting},
       {"optimize_uniq_to_count", trueOrFalseSetting},
       {"optimize_use_implicit_projections", trueOrFalseSetting},
       {"optimize_use_projection_filtering", trueOrFalseSetting},
       {"optimize_use_projection_time_keys", trueOrFalseSetting},
       {"optimize_use_projections", trueOrFalseSetting},
       {"page_cache_max_blocks_per_read",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 512)); },
            {"0", "1", "2", "256"},
            false)},
       {"parallel_non_joined_rows_processing", trueOrFalseSetting},
       {"parallel_replicas_evaluate_skip_indexes_per_task", trueOrFalseSetting},
       {"parallel_replicas_for_object_storage_tables", trueOrFalseSetting},
       {"parallel_replicas_for_queries_with_multiple_tables", trueOrFalseSetting},
       {"parallel_replicas_plan_based", trueOrFalseSetting},
       {"parallel_replicas_prefer_local_join", trueOrFalseSetting},
       {"parallel_replicas_prefer_local_replica", trueOrFalseSetting},
       {"parallelize_output_from_storages", trueOrFalseSetting},
       {"parquet_adaptive_prewhere_step_order", trueOrFalseSetting},
       {"partial_merge_join_optimizations", trueOrFalseSetting},
       {"prefer_global_in_and_join", trueOrFalseSetting},
       {"prefer_localhost_replica", trueOrFalseSetting},
       {"prefer_optimize_projection", trueOrFalseSetting},
       {"promql_push_down_label_matchers", trueOrFalseSetting},
       {"query_condition_cache_time_condition_grid_factor",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &)
            {
                static const DB::Strings choices = {"0", "0.5", "1", "2", "10"};
                return rg.pickRandomly(choices);
            },
            {"0", "0.5", "1", "10"},
            false)},
       {"query_plan_aggregation_bucket_top_k", trueOrFalseSetting},
       {"query_plan_aggregation_in_order", trueOrFalseSetting},
       {"query_plan_convert_any_join_to_semi_or_anti_join", trueOrFalseSetting},
       {"query_plan_convert_outer_join_to_inner_join", trueOrFalseSetting},
       {"query_plan_convert_outer_join_to_inner_join_transitively", trueOrFalseSetting},
       {"query_plan_direct_read_from_text_index", trueOrFalseSetting},
       {"query_plan_enable_multithreading_after_window_functions", trueOrFalseSetting},
       {"query_plan_enable_optimizations", trueOrFalseSetting},
       {"query_plan_execute_functions_after_sorting", trueOrFalseSetting},
       {"query_plan_filter_push_down", trueOrFalseSetting},
       {"query_plan_filter_push_down_below_limit_by", trueOrFalseSetting},
       {"query_plan_fuse_filter_into_array_join", trueOrFalseSetting},
       {"query_plan_join_order_use_interesting_orders", trueOrFalseSetting},
       {"query_plan_join_multiway_merge", trueOrFalseSetting},
       {"query_plan_join_shard_by_partitions", trueOrFalseSetting},
       {"query_plan_join_shard_by_pk_ranges", trueOrFalseSetting},
       {"query_plan_join_swap_table",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &)
            {
                static const DB::Strings choices = {"0", "1", "'auto'"};
                return rg.pickRandomly(choices);
            },
            {"0", "1", "'auto'"},
            false)},
       {"query_plan_lazy_materialization_for_join", trueOrFalseSetting},
       {"query_plan_lazy_materialization_with_ties", trueOrFalseSetting},
       {"query_plan_lift_up_array_join", trueOrFalseSetting},
       {"query_plan_lift_up_union", trueOrFalseSetting},
       {"query_plan_max_limit_for_join_lazy_indexing", CHSetting(highRange, {}, false)},
       {"query_plan_max_set_size_for_projection_match",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.3, 0.2, 0, 10000)); },
            {"0", "1", "100", "1000", "10000"},
            false)},
       {"query_plan_merge_expression_into_join", trueOrFalseSetting},
       {"query_plan_merge_expressions", trueOrFalseSetting},
       {"query_plan_merge_filter_into_join_condition", trueOrFalseSetting},
       {"query_plan_merge_filters", trueOrFalseSetting},
       {"query_plan_min_columns_for_join_lazy_indexing", CHSetting(columnsRange, {}, false)},
       {"query_plan_optimize_count_from_text_index", trueOrFalseSetting},
       {"query_plan_optimize_join_order_algorithm",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &) { return settingCombinations(rg, {"greedy", "dpsize", "dphyp", "dpsub"}); },
            {"'greedy'", "'dpsize'", "'dphyp'", "'dpsub'"},
            false)},
       {"query_plan_optimize_join_order_conflict_detector",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &)
            {
                static const DB::Strings choices = {"''", "'a'", "'c'"};
                return rg.pickRandomly(choices);
            },
            {"''", "'a'", "'c'"},
            false)},
       {"query_plan_optimize_join_order_limit",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(0, 64)); },
            {"0", "1", "2", "4", "16", "64"},
            false)},
       {"query_plan_optimize_join_order_max_searched_plans", CHSetting(highRange, {}, false)},
       {"query_plan_optimize_join_order_randomize",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(0, 64)); },
            {"0", "1", "2", "4", "16", "64"},
            false)},
       {"query_plan_optimize_lazy_final", trueOrFalseSetting},
       {"query_plan_optimize_lazy_materialization", trueOrFalseSetting},
       {"query_plan_optimize_lazy_materialization_for_file", trueOrFalseSetting},
       {"query_plan_optimize_lazy_materialization_for_object_storage", trueOrFalseSetting},
       {"query_plan_optimize_prewhere", trueOrFalseSetting},
       {"query_plan_propagate_predicate_across_join", trueOrFalseSetting},
       {"query_plan_push_down_expressions_below_window", trueOrFalseSetting},
       {"query_plan_push_down_limit", trueOrFalseSetting},
       {"query_plan_push_down_limit_below_limit_by", trueOrFalseSetting},
       {"query_plan_push_down_volume_reducing_functions", trueOrFalseSetting},
       {"query_plan_remove_unused_joins", trueOrFalseSetting},
       {"query_plan_remove_unused_subcolumns", trueOrFalseSetting},
       {"query_plan_push_limit_by_into_sort", trueOrFalseSetting},
       {"query_plan_remove_redundant_distinct", trueOrFalseSetting},
       {"query_plan_remove_redundant_sorting", trueOrFalseSetting},
       {"query_plan_remove_unused_columns", trueOrFalseSetting},
       {"query_plan_replace_always_true_filter", trueOrFalseSetting},
       {"query_plan_reuse_storage_ordering_for_window_functions", trueOrFalseSetting},
       {"query_plan_short_circuit_constant_false_join", trueOrFalseSetting},
       {"query_plan_split_filter", trueOrFalseSetting},
       {"query_plan_top_k_through_array_join", trueOrFalseSetting},
       {"query_plan_top_k_through_join", trueOrFalseSetting},
       {"query_plan_use_shuffle_for_order_by_rand", trueOrFalseSetting},
       {"read_in_order_use_buffering", trueOrFalseSetting},
       {"read_in_order_use_virtual_row", trueOrFalseSetting},
       {"read_in_order_use_virtual_row_per_block", trueOrFalseSetting},
       {"rewrite_count_distinct_if_with_count_distinct_implementation", trueOrFalseSetting},
       {"rewrite_in_to_join", trueOrFalseSetting},
       {"rewrite_intersect_except_distinct_to_join", trueOrFalseSetting},
       {"secondary_indexes_enable_bulk_filtering", trueOrFalseSetting},
       {"short_circuit_function_evaluation",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &)
            {
                static const DB::Strings choices = {"'enable'", "'force_enable'", "'disable'"};
                return rg.pickRandomly(choices);
            },
            {"'enable'", "'force_enable'", "'disable'"},
            false)},
       {"short_circuit_function_evaluation_reorder_arguments", trueOrFalseSetting},
       {"split_intersecting_parts_ranges_into_layers_final", trueOrFalseSetting},
       {"split_parts_ranges_into_intersecting_and_non_intersecting_final", trueOrFalseSetting},
       {"temporary_files_codec",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &)
            {
                static const DB::Strings choices = {"'lz4'", "'none'"};
                return rg.pickRandomly(choices);
            },
            {"'lz4'", "'none'"},
            false)},
       {"text_index_posting_list_apply_mode",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &)
            {
                static const DB::Strings choices = {"'materialize'", "'lazy'"};
                return rg.pickRandomly(choices);
            },
            {"'materialize'", "'lazy'"},
            false)},
       {"use_aggregation_memory_tracker", trueOrFalseSetting},
       {"use_concurrency_control_for_indexes", trueOrFalseSetting},
       {"use_concurrency_control_for_max_threads", trueOrFalseSetting},
       {"use_constant_folding_in_index_analysis", trueOrFalseSetting},
       {"use_datalake_metadata_statistics", trueOrFalseSetting},
       {"use_iceberg_manifest_list_partition_pruning", trueOrFalseSetting},
       {"use_iceberg_partition_pruning", trueOrFalseSetting},
       {"use_iceberg_table_statistics_ndv", trueOrFalseSetting},
       {"use_iceberg_top_k_file_pruning", trueOrFalseSetting},
       {"use_index_for_in_with_subqueries", trueOrFalseSetting},
       {"use_index_for_in_with_subqueries_max_values",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.3, 0.2, 0, 10000)); },
            {"0", "1", "100", "1000", "10000"},
            false)},
       {"use_indexes_refiner_in_read_pools", trueOrFalseSetting},
       {"use_join_disjunctions_push_down", trueOrFalseSetting},
       {"use_join_runtime_filters_for_iceberg_pruning", trueOrFalseSetting},
       {"use_lightweight_primary_key_index_analysis", trueOrFalseSetting},
       {"use_minmax_index_bulk_filtering", trueOrFalseSetting},
       {"use_page_cache_with_distributed_cache", trueOrFalseSetting},
       {"use_paimon_partition_pruning", trueOrFalseSetting},
       {"use_partition_minmax_for_primary_key_pruning", trueOrFalseSetting},
       {"use_partition_pruning", trueOrFalseSetting},
       {"use_primary_key", trueOrFalseSetting},
       {"use_query_condition_cache", trueOrFalseSetting},
       {"use_query_condition_cache_for_time_conditions", trueOrFalseSetting},
       {"use_query_condition_cache_for_top_k", trueOrFalseSetting},
       {"use_reader_executor", trueOrFalseSetting},
       {"use_skip_indexes", trueOrFalseSetting},
       {"use_skip_indexes_for_disjunctions", trueOrFalseSetting},
       {"use_skip_indexes_for_disjunctions_max_rpn_elements",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &)
            {
                static const DB::Strings choices = {"0", "1", "8", "128", "1000"};
                return rg.pickRandomly(choices);
            },
            {"0", "1", "8", "128", "1000"},
            false)},
       {"use_skip_indexes_for_top_k", trueOrFalseSetting},
       {"use_skip_indexes_if_final", trueOrFalseSetting},
       {"use_skip_indexes_on_data_read", trueOrFalseSetting},
       {"use_smt_solver", trueOrFalseSetting},
       {"use_statistics", trueOrFalseSetting},
       {"use_statistics_for_min_max_aggregation", trueOrFalseSetting},
       {"use_statistics_for_part_pruning", trueOrFalseSetting},
       {"use_statistics_for_sum_avg_aggregation", trueOrFalseSetting},
       {"use_streaming_marks_compression", trueOrFalseSetting},
       {"use_top_k_dynamic_filtering", trueOrFalseSetting},
       {"use_top_k_dynamic_filtering_for_single_string_sort_column", trueOrFalseSetting},
       {"use_top_k_dynamic_filtering_for_variable_length_types", trueOrFalseSetting}};

std::unordered_map<String, CHSetting> serverSettings = {
    {"add_http_cors_header", trueOrFalseSettingNoOracle},
    {"aggregate_function_input_format",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'state'", "'value'", "'array'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"aggregate_functions_null_for_empty", trueOrFalseSettingNoOracle},
    {"aggregation_memory_efficient_merge_threads", threadSetting},
    {"allow_archive_path_syntax", trueOrFalseSettingNoOracle},
    {"allow_asynchronous_read_from_io_pool_for_merge_tree", trueOrFalseSettingNoOracle},
    {"allow_changing_replica_until_first_data_packet", trueOrFalseSettingNoOracle},
    {"allow_hyperscan", trueOrFalseSettingNoOracle},
    {"allow_lossy_numeric_supertype", CHSetting(trueOrFalse, {"0", "1"}, true)},
    {"allow_metadata_only_named_tuple_alter", trueOrFalseSettingNoOracle},
    {"allow_minmax_index_for_json", trueOrFalseSettingNoOracle},
    {"allow_nondeterministic_engine_arguments", trueOrFalseSettingNoOracle},
    {"allow_prefetched_read_pool_for_local_filesystem", trueOrFalseSettingNoOracle},
    {"allow_prefetched_read_pool_for_remote_filesystem", trueOrFalseSettingNoOracle},
    {"allow_special_bool_values_inside_variant", trueOrFalseSettingNoOracle},
    {"allow_special_serialization_kinds_in_output_formats", trueOrFalseSetting},
    {"allow_suspicious_aggregate_function_version_0", trueOrFalseSettingNoOracle},
    {"allow_unrestricted_reads_from_keeper", trueOrFalseSettingNoOracle},
    {"alter_move_to_space_execute_async", trueOrFalseSettingNoOracle},
    {"alter_partition_verbose_result", trueOrFalseSettingNoOracle},
    {"alter_update_mode",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'heavy'", "'lightweight'", "'lightweight_force'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"analyze_index_with_space_filling_curves", trueOrFalseSetting},
    {"analyzer_compatibility_allow_compound_identifiers_in_unflatten_nested", trueOrFalseSettingNoOracle},
    {"analyzer_compatibility_allow_cte_redefinition", trueOrFalseSettingNoOracle},
    {"analyzer_compatibility_allow_non_aggregate_in_having", trueOrFalseSettingNoOracle},
    {"analyzer_compatibility_apply_final_to_all_joined_tables", trueOrFalseSettingNoOracle},
    {"analyzer_compatibility_join_using_top_level_identifier", trueOrFalseSettingNoOracle},
    {"analyzer_compatibility_multiple_joins_qualify_column_names", trueOrFalseSettingNoOracle},
    {"analyzer_compatibility_prefer_alias_over_subcolumn", trueOrFalseSettingNoOracle},
    {"analyzer_inline_views", trueOrFalseSetting},
    {"anti_join_include_columns_from_both_sides", trueOrFalseSettingNoOracle},
    {"any_join_distinct_right_table_keys", trueOrFalseSettingNoOracle},
    {"apply_deleted_mask", trueOrFalseSettingNoOracle},
    {"apply_mutations_on_fly", trueOrFalseSettingNoOracle},
    {"apply_patch_parts", trueOrFalseSetting},
    {"apply_patch_parts_join_cache_buckets",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 1, 64)); },
         {"1", "2", "4", "16", "64"},
         false)},
    {"apply_prewhere_after_final", trueOrFalseSettingNoOracle},
    {"apply_row_policy_after_final", trueOrFalseSettingNoOracle},
    {"apply_settings_from_server", trueOrFalseSettingNoOracle},
    {"array_count_legacy_uint32_result", trueOrFalseSettingNoOracle},
    {"asterisk_include_alias_columns", trueOrFalseSettingNoOracle},
    {"asterisk_include_materialized_columns", trueOrFalseSettingNoOracle},
    {"asterisk_include_virtual_columns", trueOrFalseSettingNoOracle},
    {"async_insert", trueOrFalseSettingNoOracle},
    {"async_insert_deduplicate", trueOrFalseSettingNoOracle},
    {"async_insert_select_as_async_insert", trueOrFalseSettingNoOracle},
    {"async_insert_threads", CHSetting(threadSetting.random_func, {}, false)},
    {"async_insert_use_adaptive_busy_timeout", trueOrFalseSettingNoOracle},
    {"async_insert_use_deduplication_cache", trueOrFalseSettingNoOracle},
    {"async_query_sending_for_remote", trueOrFalseSettingNoOracle},
    {"async_socket_for_remote", trueOrFalseSettingNoOracle},
    {"automatic_parallel_replicas_mode", CHSetting(zeroOneTwo, {"0", "1", "2"}, false)},
    {"azure_skip_hidden_files", trueOrFalseSettingNoOracle},
    {"azure_validate_etag_on_read", trueOrFalseSettingNoOracle},
    {"backup_s3_expired_token_retry_timeout_ms",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"0", "1000", "120000"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"cache_warmer_threads", CHSetting(threadSetting.random_func, {}, false)},
    {"calculate_text_stack_trace", trueOrFalseSettingNoOracle},
    {"cancel_http_readonly_queries_on_client_close", trueOrFalseSettingNoOracle},
    {"cast_ipv4_ipv6_default_on_conversion_error", trueOrFalseSettingNoOracle},
    {"cast_keep_nullable", trueOrFalseSetting},
    {"cast_string_to_date_time_mode",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'best_effort'", "'best_effort_us'", "'basic'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"cast_string_to_dynamic_use_inference", trueOrFalseSettingNoOracle},
    {"cast_string_to_variant_use_inference", trueOrFalseSettingNoOracle},
    {"chart_grid_size",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 200)); },
         {},
         false)},
    {"chart_image_height",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 60, 4096)); },
         {},
         false)},
    {"chart_image_width",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 100, 4096)); },
         {},
         false)},
    {"chart_max_rows", CHSetting(rowsRange, {}, false)},
    {"chart_output",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'auto'", "'unicode'", "'svg'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"chart_series",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"''", "'c0'", "'c1'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"chart_text_height",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 5, 1000)); },
         {},
         false)},
    {"chart_text_width",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 20, 1000)); },
         {},
         false)},
    {"chart_title", CHSetting(nastyStrings, {}, false)},
    {"chart_type",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'auto'", "'line'", "'bar'", "'scatter'", "'heatmap'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"chart_value",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"''", "'c0'", "'c1'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"chart_x",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"''", "'c0'", "'c1'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"chart_y",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"''", "'c0'", "'c1'", "'c0,c1'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"check_conversion_from_numbers_to_enum", trueOrFalseSettingNoOracle},
    {"check_named_collection_dependencies", trueOrFalseSettingNoOracle},
    {"check_query_single_value_result", trueOrFalseSettingNoOracle},
    {"check_query_verify_projection_deleted_rows", trueOrFalseSettingNoOracle},
    {"check_referential_table_dependencies", trueOrFalseSettingNoOracle},
    {"check_table_dependencies", trueOrFalseSettingNoOracle},
    {"checksum_on_read", trueOrFalseSettingNoOracle},
    /// {"cloud_mode", trueOrFalseSettingNoOracle}, not worth to randomize
    {"cloud_mode_engine",
     CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(0, 4)); }, {}, false)},
    {"cluster_function_wait_for_replica_ms",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"0", "10", "1000"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"cluster_table_function_split_by_split_offsets", trueOrFalseSetting},
    {"cluster_table_function_split_granularity",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'file'", "'bucket'"};
             return rg.pickRandomly(choices);
         },
         {"'file'", "'bucket'"},
         false)},
    {"collect_hash_table_stats_during_aggregation", trueOrFalseSettingNoOracle},
    {"collect_hash_table_stats_during_joins", trueOrFalseSettingNoOracle},
    {"compatibility_ignore_auto_increment_in_create_table", trueOrFalseSettingNoOracle},
    {"compatibility_ignore_collation_in_create_table", trueOrFalseSettingNoOracle},
    {"compatibility_s3_presigned_url_query_in_path", trueOrFalseSettingNoOracle},
    {"convert_query_to_cnf", trueOrFalseSettingNoOracle},
    {"correlated_subqueries_default_join_kind",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'left'", "'right'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"count_distinct_implementation",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'uniq'", "'uniqCombined'", "'uniqCombined64'", "'uniqHLL12'", "'uniqExact'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"count_matches_stop_at_empty_match", trueOrFalseSettingNoOracle},
    {"create_index_ignore_unique", trueOrFalseSettingNoOracle},
    {"create_table_empty_primary_key_by_default", trueOrFalseSettingNoOracle},
    {"cross_to_inner_join_rewrite", CHSetting(zeroOneTwo, {"0", "1", "2"}, false)},
    {"data_type_default_nullable", trueOrFalseSettingNoOracle},
    {"database_atomic_wait_for_drop_and_detach_synchronously", trueOrFalseSettingNoOracle},
    {"database_datalake_require_metadata_access", trueOrFalseSettingNoOracle},
    {"database_replicated_allow_explicit_uuid", CHSetting(zeroOneTwo, {}, false)},
    {"database_replicated_allow_heavy_create", trueOrFalseSettingNoOracle},
    {"database_replicated_allow_only_replicated_engine", trueOrFalseSettingNoOracle},
    {"database_replicated_allow_replicated_engine_arguments",
     CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(0, 3)); }, {}, false)},
    {"database_replicated_always_detach_permanently", trueOrFalseSettingNoOracle},
    {"database_replicated_enforce_synchronous_settings", trueOrFalseSettingNoOracle},
    {"date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands", trueOrFalseSettingNoOracle},
    {"date_time_output_format",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices
                 = {"'simple', date_time_input_format = 'basic'",
                    "'iso', date_time_input_format = 'best_effort'",
                    "'unix_timestamp', date_time_input_format = 'basic'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"date_time_overflow_behavior",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'ignore'", "'saturate'", "'throw'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"decimal_check_overflow", trueOrFalseSettingNoOracle},
    {"deduplicate_insert",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'disable'", "'enable'", "'backward_compatible_choice'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"deduplicate_insert_select",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'enable_when_possible'", "'force_enable'", "'disable'", "'enable_even_for_bad_queries'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"default_streaming_table_sql_security",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'DEFINER'", "'INVOKER'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    /// Off silently truncates a written value that doesn't fit the target type instead of throwing
    {"delta_lake_accurate_write_cast", trueOrFalseSettingNoOracle},
    {"delta_lake_enable_engine_predicate", trueOrFalseSetting},
    {"delta_lake_enable_expression_visitor_logging", trueOrFalseSettingNoOracle},
    {"delta_lake_log_metadata", trueOrFalseSettingNoOracle},
    {"delta_lake_reload_schema_for_consistency", trueOrFalseSettingNoOracle},
    {"delta_lake_report_scan_totals_upfront", trueOrFalseSettingNoOracle},
    /// Time travel and the change data feed range: versions start at 0
    {"delta_lake_snapshot_end_version",
     CHSetting([](RandomGenerator & rg, FuzzConfig &) { return getNextLakeVersion(rg, 0); }, {}, false)},
    {"delta_lake_snapshot_start_version",
     CHSetting([](RandomGenerator & rg, FuzzConfig &) { return getNextLakeVersion(rg, 0); }, {}, false)},
    {"delta_lake_snapshot_version", CHSetting([](RandomGenerator & rg, FuzzConfig &) { return getNextLakeVersion(rg, 0); }, {}, false)},
    {"delta_lake_throw_on_engine_predicate_error", trueOrFalseSettingNoOracle},
    {"describe_include_subcolumns", trueOrFalseSettingNoOracle},
    {"describe_include_virtual_columns", trueOrFalseSettingNoOracle},
    {"dictionary_use_async_executor", trueOrFalseSettingNoOracle},
    {"dictionary_validate_primary_key_type", trueOrFalseSettingNoOracle},
    {"discard_query_data", trueOrFalseSettingNoOracle},
    {"distributed_aggregation_memory_efficient", trueOrFalseSetting},
    {"distributed_background_insert_batch", trueOrFalseSettingNoOracle},
    {"distributed_background_insert_split_batch_on_failure", trueOrFalseSettingNoOracle},
    {"distributed_cache_bypass_connection_pool", trueOrFalseSettingNoOracle},
    {"distributed_cache_discard_connection_if_unread_data", trueOrFalseSettingNoOracle},
    {"distributed_cache_fetch_metrics_only_from_current_az", trueOrFalseSettingNoOracle},
    {"distributed_cache_file_cache_name",
     CHSetting([](RandomGenerator &, FuzzConfig & fc) { return "'" + fc.getRandomFileSystemCacheValue() + "'"; }, {}, false)},
    {"distributed_cache_log_mode",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'nothing'", "'on_error'", "'all'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"distributed_cache_prefer_bigger_buffer_size", trueOrFalseSettingNoOracle},
    {"distributed_cache_read_only_from_current_az", trueOrFalseSettingNoOracle},
    {"distributed_cache_read_request_max_tries", CHSetting(highRange, {}, false)},
    {"distributed_cache_registry_show_certificate_and_signature", trueOrFalseSettingNoOracle},
    {"distributed_cache_throw_on_error", trueOrFalseSettingNoOracle},
    {"distributed_cache_use_clients_cache_for_read", trueOrFalseSettingNoOracle},
    {"distributed_cache_use_clients_cache_for_write", trueOrFalseSettingNoOracle},
    {"distributed_cache_write_request_max_tries", CHSetting(highRange, {}, false)},
    {"distributed_foreground_insert", trueOrFalseSettingNoOracle},
    {"distributed_group_by_no_merge", CHSetting(zeroOneTwo, {}, false)},
    {"distributed_group_by_top_k",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 100)); }, {}, false)},
    {"distributed_index_analysis", trueOrFalseSetting},
    {"distributed_index_analysis_for_non_shared_merge_tree", trueOrFalseSetting},
    {"distributed_index_analysis_on_stateless_workers", trueOrFalseSetting},
    {"distributed_index_analysis_only_on_coordinator", trueOrFalseSetting},
    {"distributed_insert_skip_read_only_replicas", trueOrFalseSettingNoOracle},
    {"distributed_plan_default_reader_bucket_count",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 1, 128)); }, {}, false)},
    {"distributed_plan_default_shuffle_join_bucket_count",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 1, 128)); }, {}, false)},
    {"distributed_plan_exchange_max_packet_bytes",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"1024", "65536", "1048576", "268435456"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"distributed_plan_execute_locally", trueOrFalseSetting},
    {"distributed_plan_fallback_to_local_execution", trueOrFalseSettingNoOracle},
    {"distributed_plan_force_exchange_kind",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"''", "'Persisted'", "'Streaming'"};
             return rg.pickRandomly(choices);
         },
         {"''", "'Persisted'", "'Streaming'"},
         false)},
    {"distributed_plan_force_shuffle_aggregation", trueOrFalseSetting},
    {"distributed_plan_forward_worker_query_log", trueOrFalseSettingNoOracle},
    {"distributed_plan_optimize_exchanges", trueOrFalseSetting},
    {"distributed_plan_prefer_replicas_over_workers", trueOrFalseSettingNoOracle},
    {"distributed_plan_read_in_order", trueOrFalseSettingNoOracle},
    {"distributed_plan_worker_query_lease_ms",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 1000, 60000)); },
         {},
         false)},
    {"distributed_plan_workers_num", CHSetting(zeroToThree, {}, false)},
    {"distributed_product_mode",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'deny'", "'local'", "'global'", "'allow'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"distributed_push_down_limit", trueOrFalseSetting},
    {"do_not_merge_across_partitions_select_final", trueOrFalseSettingNoOracle},
    {"drop_partition_removes_parts_immediately", trueOrFalseSettingNoOracle},
    {"dynamic_disk_allow_include", trueOrFalseSettingNoOracle},
    {"empty_result_for_aggregation_by_constant_keys_on_empty_set", trueOrFalseSettingNoOracle},
    {"enable_blob_storage_log", trueOrFalseSettingNoOracle},
    {"enable_blob_storage_log_for_read_operations", trueOrFalseSettingNoOracle},
    {"enable_delta_lake_native_metadata_reader", trueOrFalseSettingNoOracle},
    {"enable_early_constant_folding", trueOrFalseSettingNoOracle},
    {"enable_extended_results_for_datetime_functions", trueOrFalseSettingNoOracle},
    {"enable_filesystem_cache", trueOrFalseSetting},
    {"enable_filesystem_cache_log", trueOrFalseSettingNoOracle},
    {"enable_filesystem_cache_on_write_operations", trueOrFalseSettingNoOracle},
    {"enable_filesystem_read_prefetches_log", trueOrFalseSettingNoOracle},
    {"enable_global_with_statement", trueOrFalseSettingNoOracle},
    {"enable_hdfs_pread", trueOrFalseSettingNoOracle},
    {"enable_http_compression", trueOrFalseSettingNoOracle},
    {"enable_job_stack_trace", trueOrFalseSettingNoOracle},
    {"enable_memory_bound_merging_of_aggregation_results", trueOrFalseSettingNoOracle},
    {"enable_multiple_prewhere_read_steps", trueOrFalseSetting},
    {"enable_named_columns_in_function_tuple", trueOrFalseSettingNoOracle},
    /// Needed by `use_hive_partitioning` on the `S3Queue` and `AzureQueue` engines
    {"enable_parallel_blocks_marshalling", trueOrFalseSettingNoOracle},
    {"enable_parsing_to_custom_serialization", trueOrFalseSetting},
    {"enable_positional_arguments_for_projections", trueOrFalseSettingNoOracle},
    {"enable_reads_from_columns_cache", trueOrFalseSetting},
    {"enable_reads_from_query_cache", trueOrFalseSetting},
    {"enable_reads_from_query_cache_on_disk", trueOrFalseSetting},
    {"enable_s3_requests_logging", trueOrFalseSettingNoOracle},
    {"enable_scalar_subquery_optimization", trueOrFalseSetting},
    {"enable_scopes_for_with_statement", trueOrFalseSettingNoOracle},
    {"enable_shared_storage_snapshot_in_query", trueOrFalseSetting},
    {"enable_sharing_sets_for_mutations", trueOrFalseSettingNoOracle},
    {"enable_software_prefetch_in_aggregation", trueOrFalseSettingNoOracle},
    {"enable_unaligned_array_join", trueOrFalseSetting},
    {"enable_url_encoding", trueOrFalseSettingNoOracle},
    {"enable_vertical_final", trueOrFalseSettingNoOracle},
    {"enable_writes_to_columns_cache", trueOrFalseSetting},
    {"enable_writes_to_query_cache", trueOrFalseSetting},
    {"enable_writes_to_query_cache_on_disk", trueOrFalseSetting},
    {"engine_file_allow_create_multiple_files", trueOrFalseSettingNoOracle},
    {"engine_file_empty_if_not_exists", trueOrFalseSettingNoOracle},
    {"engine_file_skip_empty_files", trueOrFalseSettingNoOracle},
    {"engine_url_skip_empty_files", trueOrFalseSettingNoOracle},
    /// {"exact_rows_before_limit", trueOrFalseSetting}, cannot use with generateRandom
    {"except_default_mode", setSetting},
    {"exclude_materialize_skip_indexes_on_insert",
     CHSetting([](RandomGenerator & rg, FuzzConfig &) { return settingCombinations(rg, {"i0", "i1", "i2"}); }, {}, false)},
    {"exclude_materialize_statistics_on_insert",
     CHSetting([](RandomGenerator & rg, FuzzConfig &) { return settingCombinations(rg, {"c0", "c1", "c2"}); }, {}, false)},
    {"explain_query_plan_default",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'legacy'", "'pretty'"};
             return rg.pickRandomly(choices);
         },
         {},
         true)},
    {"explain_syntax_single_record", CHSetting(trueOrFalse, {}, true)},
    {"extremes", trueOrFalseSettingNoOracle},
    {"fallback_to_stale_replicas_for_distributed_queries", trueOrFalseSetting},
    {"file_like_engine_default_partition_strategy",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'wildcard'", "'hive'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"filesystem_cache_allow_background_download", trueOrFalseSettingNoOracle},
    {"filesystem_cache_enable_background_download_during_fetch", trueOrFalseSettingNoOracle},
    {"filesystem_cache_enable_background_download_for_metadata_files_in_packed_storage", trueOrFalseSettingNoOracle},
    {"filesystem_cache_prefer_bigger_buffer_size", trueOrFalseSettingNoOracle},
    {"filesystem_cache_segments_batch_size",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             const std::vector<uint32_t> choices{0, 3, 10, 50};
             return std::to_string(rg.pickRandomly(choices));
         },
         {},
         false)},
    {"filesystem_cache_verbose_logging", trueOrFalseSettingNoOracle},
    {"filesystem_prefetch_step_marks", CHSetting([](RandomGenerator & rg, FuzzConfig &) { return rg.nextBool() ? "0" : "50"; }, {}, false)},
    {"filesystem_prefetches_limit", CHSetting([](RandomGenerator & rg, FuzzConfig &) { return rg.nextBool() ? "0" : "10"; }, {}, false)},
    {"final", trueOrFalseSettingNoOracle},
    {"finalize_projection_parts_synchronously", trueOrFalseSettingNoOracle},
    {"flatten_nested", trueOrFalseSettingNoOracle},
};

/// Split from `serverSettings`, because a single huge initializer exceeds the stack frame limit on some platforms.
static std::unordered_map<String, CHSetting> serverSettings3 = {
    {"force_aggregate_partitions_independently", trueOrFalseSetting},
    {"force_creating_set_partitions_independently", trueOrFalseSetting},
    {"force_distinct_partitions_independently", trueOrFalseSetting},
    {"force_primary_key_reverse_order", trueOrFalseSettingNoOracle},
    {"force_read_through_distributed_cache",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"0", "1", "'auto'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"force_window_partitions_independently", trueOrFalseSetting},
    {"force_write_through_distributed_cache",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"0", "1", "'auto'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"format_capn_proto_use_autogenerated_schema", trueOrFalseSettingNoOracle},
    {"format_display_secrets_in_show_and_select", trueOrFalseSettingNoOracle},
    {"format_geojson_validate_geometry", trueOrFalseSettingNoOracle},
    {"format_protobuf_use_autogenerated_schema", trueOrFalseSettingNoOracle},
    {"format_regexp_skip_unmatched", trueOrFalseSettingNoOracle},
    {"formatdatetime_e_with_space_padding", trueOrFalseSettingNoOracle},
    {"formatdatetime_f_prints_scale_number_of_digits", trueOrFalseSettingNoOracle},
    {"formatdatetime_f_prints_single_zero", trueOrFalseSettingNoOracle},
    {"formatdatetime_format_without_leading_zeros", trueOrFalseSettingNoOracle},
    {"formatdatetime_parsedatetime_m_is_month_name", trueOrFalseSettingNoOracle},
    {"fsync_metadata", trueOrFalseSettingNoOracle},
    {"function_base58_max_input_size", CHSetting(highRange, {}, false)},
    {"function_concat_appends_elements_to_arrays_and_tuples", trueOrFalseSettingNoOracle},
    {"function_date_trunc_return_type_behavior", trueOrFalseSettingNoOracle},
    {"function_json_value_return_type_allow_complex", trueOrFalseSettingNoOracle},
    {"function_json_value_return_type_allow_nullable", trueOrFalseSettingNoOracle},
    {"function_locate_has_mysql_compatible_argument_order", trueOrFalseSettingNoOracle},
    {"function_visible_width_behavior", trueOrFalseSettingNoOracle},
    {"functions_h3_default_if_invalid", trueOrFalseSettingNoOracle},
    {"geo_distance_returns_float64_on_float64_arguments", trueOrFalseSettingNoOracle},
    {"geotoh3_argument_order",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'lon_lat'", "'lat_lon'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"grace_hash_join_initial_buckets",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 1, 1024)); }, {}, false)},
    {"grace_hash_join_max_buckets",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 1, 1024)); }, {}, false)},
    {"group_by_unwrap_nested_tuples", trueOrFalseSettingNoOracle},
    {"group_by_use_nulls", trueOrFalseSettingNoOracle},
    {"group_by_use_nulls_with_totals", trueOrFalseSettingNoOracle},
    {"h3togeo_lon_lat_result_order", trueOrFalseSettingNoOracle},
    {"hdfs_create_new_file_on_insert", trueOrFalseSettingNoOracle},
    {"hdfs_ignore_file_doesnt_exist", trueOrFalseSettingNoOracle},
    {"hdfs_skip_empty_files", trueOrFalseSettingNoOracle},
    {"hdfs_skip_hidden_files", trueOrFalseSettingNoOracle},
    {"hdfs_throw_on_zero_files_match", trueOrFalseSettingNoOracle},
    {"http_allow_database_as_path", trueOrFalseSettingNoOracle},
    {"http_allow_filters_as_path", trueOrFalseSettingNoOracle},
    {"http_allow_filters_as_unrecognized_url_parameters", trueOrFalseSettingNoOracle},
    {"http_allow_table_as_file", trueOrFalseSettingNoOracle},
    {"http_make_head_request", trueOrFalseSettingNoOracle},
    {"http_max_field_name_size", CHSetting(highRange, {}, false)},
    {"http_max_fields", CHSetting(highRange, {}, false)},
    {"http_max_request_header_size", CHSetting(highRange, {}, false)},
    {"http_native_compression_disable_checksumming_on_decompress", trueOrFalseSettingNoOracle},
    {"http_put_create_table_with_inferred_schema_if_not_exists", trueOrFalseSettingNoOracle},
    {"http_response_buffer_size", CHSetting(highRange, {}, false)},
    {"http_skip_not_found_url_for_globs", trueOrFalseSettingNoOracle},
    {"http_wait_end_of_query", trueOrFalseSettingNoOracle},
    {"http_x_clickhouse_format_overrides_output_format", trueOrFalseSettingNoOracle},
    {"iceberg_compaction_data_cleanup",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.3, 0.2, 0, 10800)); },
         {},
         false)},
    {"iceberg_compaction_delay_bias",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.3, 0.2, 0, 10800)); },
         {},
         false)},
    {"iceberg_delete_data_on_drop", trueOrFalseSettingNoOracle},
    {"iceberg_expire_default_min_snapshots_to_keep",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 10)); }, {}, false)},
    {"iceberg_insert_commit_retry_initial_backoff_ms",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 1000)); }, {}, false)},
    {"iceberg_insert_commit_retry_max_backoff_ms",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 10000)); },
         {},
         false)},
    {"iceberg_insert_max_data_files_in_upload",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 16)); }, {}, false)},
    {"iceberg_insert_merge_manifests", trueOrFalseSettingNoOracle},
    {"iceberg_insert_single_manifest_for_all_partitions", trueOrFalseSettingNoOracle},
    {"iceberg_insert_snapshot_interval_minutes",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"0", "0.001", "1", "60"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"iceberg_list_only_v_prefixed_metadata_files", trueOrFalseSettingNoOracle},
    {"iceberg_manifest_min_count_to_compact",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 100)); },
         {},
         false)},
    {"iceberg_metadata_compression_method",
     CHSetting([](RandomGenerator & rg, FuzzConfig &) { return "'" + rg.pickRandomly(compressionMethods) + "'"; }, {}, false)},
    {"iceberg_metadata_log_level",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices
                 = {"'none'",
                    "'metadata'",
                    "'manifest_list_metadata'",
                    "'manifest_list_entry'",
                    "'manifest_file_metadata'",
                    "'manifest_file_entry'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"iceberg_snapshot_id",
     CHSetting([](RandomGenerator &, FuzzConfig & fc) { return fc.getRandomIcebergHistoryValue("\"snapshot_id\""); }, {}, false)},
    {"iceberg_timestamp_ms", CHSetting([](RandomGenerator & rg, FuzzConfig & fc) { return getNextIcebergTimestamp(rg, fc); }, {}, false)},
    {"iceberg_tolerate_conflicting_manifest_schemas", trueOrFalseSettingNoOracle},
    {"iceberg_write_table_statistics_ndv", trueOrFalseSettingNoOracle},
    {"ignore_format_null_for_explain", trueOrFalseSettingNoOracle},
    {"ignore_materialized_views_with_dropped_target_table", trueOrFalseSettingNoOracle},
    {"ignore_on_cluster_for_replicated_access_entities_queries", trueOrFalseSettingNoOracle},
    {"ignore_on_cluster_for_replicated_database", trueOrFalseSettingNoOracle},
    {"ignore_on_cluster_for_replicated_handler_queries", trueOrFalseSettingNoOracle},
    {"ignore_on_cluster_for_replicated_named_collections_queries", trueOrFalseSettingNoOracle},
    {"ignore_on_cluster_for_replicated_udf_queries", trueOrFalseSettingNoOracle},
    {"implicit_merge_of_aggregate_function_states", trueOrFalseSettingNoOracle},
    {"implicit_select", trueOrFalseSettingNoOracle},
    {"inject_random_order_for_select_without_order_by", trueOrFalseSettingNoOracle},
    {"input_format_allow_errors_num", CHSetting(highRange, {}, false)},
    {"input_format_allow_errors_ratio", CHSetting(probRange, {}, false)},
    {"input_format_allow_seeks", trueOrFalseSettingNoOracle},
    {"input_format_arrow_allow_missing_columns", trueOrFalseSettingNoOracle},
    {"input_format_arrow_case_insensitive_column_matching", trueOrFalseSettingNoOracle},
    {"input_format_arrow_skip_columns_with_unsupported_types_in_schema_inference", trueOrFalseSettingNoOracle},
    {"input_format_avro_allow_missing_fields", trueOrFalseSettingNoOracle},
    {"input_format_avro_null_as_default", trueOrFalseSettingNoOracle},
    {"input_format_binary_read_json_as_string", trueOrFalseSettingNoOracle},
    {"input_format_bson_skip_fields_with_unsupported_types_in_schema_inference", trueOrFalseSettingNoOracle},
    {"input_format_capn_proto_skip_fields_with_unsupported_types_in_schema_inference", trueOrFalseSettingNoOracle},
    {"input_format_column_name_matching_mode",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'auto'", "'ignore_case'", "'match_case'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"input_format_csv_allow_cr_end_of_line", trueOrFalseSettingNoOracle},
    {"input_format_csv_allow_variable_number_of_columns", trueOrFalseSettingNoOracle},
    {"input_format_csv_allow_whitespace_or_tab_as_delimiter", trueOrFalseSettingNoOracle},
    {"input_format_csv_deserialize_separate_columns_into_tuple", trueOrFalseSettingNoOracle},
    {"input_format_csv_skip_trailing_empty_lines", trueOrFalseSettingNoOracle},
    {"input_format_csv_trim_whitespaces", trueOrFalseSettingNoOracle},
    {"input_format_csv_try_infer_numbers_from_strings", trueOrFalseSettingNoOracle},
    {"input_format_csv_try_infer_strings_from_quoted_tuples", trueOrFalseSettingNoOracle},
    {"input_format_csv_use_best_effort_in_schema_inference", trueOrFalseSettingNoOracle},
    {"input_format_csv_use_default_on_bad_values", trueOrFalseSettingNoOracle},
    {"input_format_custom_allow_variable_number_of_columns", trueOrFalseSettingNoOracle},
    {"input_format_custom_skip_trailing_empty_lines", trueOrFalseSettingNoOracle},
    {"input_format_defaults_for_omitted_fields", trueOrFalseSettingNoOracle},
    {"input_format_force_null_for_omitted_fields", trueOrFalseSettingNoOracle},
    /// 0 is unbounded and can exhaust memory on a wide row
    {"input_format_freeform_max_search_steps",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"1", "2", "16", "256", "4096", "65536"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"input_format_geojson_unsupported_geometry_handling",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'throw'", "'null'"};
             return rg.pickRandomly(choices);
         },
         {},
         true)},
    {"input_format_hive_text_allow_variable_number_of_columns", trueOrFalseSettingNoOracle},
    {"input_format_import_nested_json", trueOrFalseSettingNoOracle},
    {"input_format_ipv4_default_on_conversion_error", trueOrFalseSettingNoOracle},
    {"input_format_ipv6_default_on_conversion_error", trueOrFalseSettingNoOracle},
    {"input_format_json_compact_allow_variable_number_of_columns", trueOrFalseSettingNoOracle},
    {"input_format_json_defaults_for_missing_elements_in_named_tuple", trueOrFalseSettingNoOracle},
    {"input_format_json_ignore_unknown_keys_in_named_tuple", trueOrFalseSettingNoOracle},
    {"input_format_json_ignore_unnecessary_fields", trueOrFalseSettingNoOracle},
    {"input_format_json_infer_incomplete_types_as_strings", trueOrFalseSettingNoOracle},
    {"input_format_json_named_tuples_as_objects", trueOrFalseSettingNoOracle},
    {"input_format_json_read_arrays_as_strings", trueOrFalseSettingNoOracle},
    {"input_format_json_read_bools_as_numbers", trueOrFalseSettingNoOracle},
    {"input_format_json_read_bools_as_strings", trueOrFalseSettingNoOracle},
    {"input_format_json_read_numbers_as_strings", trueOrFalseSettingNoOracle},
    {"input_format_json_read_objects_as_strings", trueOrFalseSettingNoOracle},
    {"input_format_json_throw_on_bad_escape_sequence", trueOrFalseSettingNoOracle},
    {"input_format_json_try_infer_named_tuples_from_objects", trueOrFalseSettingNoOracle},
    {"input_format_json_try_infer_numbers_from_strings", trueOrFalseSettingNoOracle},
    {"input_format_json_use_string_type_for_ambiguous_paths_in_named_tuples_inference_from_objects", trueOrFalseSettingNoOracle},
    {"input_format_json_validate_types_from_metadata", trueOrFalseSettingNoOracle},
    {"input_format_native_allow_types_conversion", trueOrFalseSettingNoOracle},
    {"input_format_null_as_default", trueOrFalseSettingNoOracle},
    {"input_format_orc_allow_missing_columns", trueOrFalseSettingNoOracle},
    {"input_format_orc_case_insensitive_column_matching", trueOrFalseSettingNoOracle},
    {"input_format_orc_dictionary_as_low_cardinality", trueOrFalseSettingNoOracle},
    {"input_format_orc_filter_push_down", trueOrFalseSetting},
    {"input_format_orc_skip_columns_with_unsupported_types_in_schema_inference", trueOrFalseSettingNoOracle},
    {"input_format_parallel_parsing", trueOrFalseSetting},
    {"input_format_parquet_allow_missing_columns", trueOrFalseSettingNoOracle},
    {"input_format_parquet_bloom_filter_push_down", trueOrFalseSetting},
    {"input_format_parquet_case_insensitive_column_matching", trueOrFalseSettingNoOracle},
    {"input_format_parquet_detect_variant_by_structure", trueOrFalseSettingNoOracle},
    {"input_format_parquet_enable_json_parsing", trueOrFalseSettingNoOracle},
    {"input_format_parquet_enable_row_group_prefetch", trueOrFalseSettingNoOracle},
    {"input_format_parquet_filter_push_down", trueOrFalseSetting},
    {"input_format_parquet_footer_read_size", CHSetting(bytesRange, {"0", "8", "65536", "1048576"}, false)},
    {"input_format_parquet_local_time_as_utc", trueOrFalseSettingNoOracle},
    {"input_format_parquet_page_filter_push_down", trueOrFalseSetting},
    {"input_format_parquet_preserve_order", trueOrFalseSettingNoOracle},
    {"input_format_parquet_skip_columns_with_unsupported_types_in_schema_inference", trueOrFalseSettingNoOracle},
    {"input_format_parquet_spatial_filter_push_down", trueOrFalseSetting},
    {"input_format_parquet_use_offset_index", trueOrFalseSetting},
    {"input_format_parquet_verify_checksums", trueOrFalseSettingNoOracle},
    {"input_format_protobuf_flatten_google_wrappers", trueOrFalseSettingNoOracle},
    {"input_format_protobuf_oneof_presence", trueOrFalseSettingNoOracle},
    {"input_format_protobuf_skip_fields_with_unsupported_types_in_schema_inference", trueOrFalseSettingNoOracle},
    {"input_format_read_datetime_number_as_raw_value", trueOrFalseSettingNoOracle},
    {"input_format_skip_duplicated_fields", trueOrFalseSettingNoOracle},
    {"input_format_skip_unknown_fields", trueOrFalseSettingNoOracle},
    {"input_format_sqlite_table_name",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"''", "'table'", "'t0'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"input_format_try_infer_dates", trueOrFalseSettingNoOracle},
    {"input_format_try_infer_datetimes", trueOrFalseSettingNoOracle},
    {"input_format_try_infer_datetimes_only_datetime64", trueOrFalseSettingNoOracle},
    {"input_format_try_infer_exponent_floats", trueOrFalseSettingNoOracle},
    {"input_format_try_infer_integers", trueOrFalseSettingNoOracle},
    {"input_format_try_infer_variants", trueOrFalseSettingNoOracle},
    {"input_format_tsv_allow_variable_number_of_columns", trueOrFalseSettingNoOracle},
    {"input_format_tsv_enum_as_number", trueOrFalseSettingNoOracle},
    {"input_format_tsv_skip_trailing_empty_lines", trueOrFalseSettingNoOracle},
    {"input_format_tsv_use_best_effort_in_schema_inference", trueOrFalseSettingNoOracle},
    {"input_format_values_accurate_types_of_literals", trueOrFalseSettingNoOracle},
    {"input_format_vortex_filter_push_down", trueOrFalseSetting},
    {"input_format_vortex_max_block_size", CHSetting(rowsRangeNonZero, {}, false)},
    {"input_format_vortex_preserve_order", trueOrFalseSetting},
    {"input_format_values_deduce_templates_of_expressions", trueOrFalseSettingNoOracle},
    {"insert_deduplicate", trueOrFalseSettingNoOracle},
    {"insert_distributed_one_random_shard", trueOrFalseSettingNoOracle},
    {"insert_null_as_default", trueOrFalseSettingNoOracle},
    {"insert_quorum",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"0", "1", "2", "'auto'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"insert_quorum_parallel", trueOrFalseSettingNoOracle},
    {"insert_shard_id",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 1, 2)); }, {}, false)},
    {"insert_squashing_max_memory_ratio",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"0", "0.0001", "0.01", "0.1125", "0.5", "1"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"intersect_default_mode", setSetting},
    {"interval_output_format",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'numeric'", "'kusto'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"jemalloc_profile_text_collapsed_use_count", trueOrFalseSettingNoOracle},
    {"jemalloc_profile_text_output_format",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'raw'", "'symbolized'", "'collapsed'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"jemalloc_profile_text_symbolize_with_inline", trueOrFalseSettingNoOracle},
    {"join_any_take_last_row", trueOrFalseSettingNoOracle},
    {"join_default_strictness",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'ALL'", "'ANY'", "''"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"join_on_disk_max_files_to_merge",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 2, 32)); }, {}, false)},
    {"join_runtime_bloom_filter_hash_functions",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint32_t>(0.2, 0.2, 0, 10)); },
         {"0", "1", "2", "3", "4", "10"},
         false)},
    {"join_runtime_bloom_filter_max_ratio_of_set_bits", probRangeSetting},
    {"join_runtime_filter_pass_ratio_threshold_for_disabling", probRangeSetting},
    {"join_use_nulls", trueOrFalseSettingNoOracle},
    {"joined_block_split_single_row", trueOrFalseSetting},
    {"json_extract_named_tuples_as_objects", trueOrFalseSettingNoOracle},
    {"json_extract_use_cast_string_to_date_time_mode", trueOrFalseSettingNoOracle},
    {"json_type_escape_dots_in_keys", trueOrFalseSettingNoOracle},
    {"keeper_map_strict_mode", trueOrFalseSettingNoOracle},
    {"kill_throw_if_noop", trueOrFalseSettingNoOracle},
    {"least_greatest_legacy_null_behavior", trueOrFalseSettingNoOracle},
    {"legacy_column_name_of_tuple_literal", trueOrFalseSettingNoOracle},
    /// No oracle: it restores the old meaning of `max_rows_in_join` / `max_bytes_in_join` (both
    /// fuzzed below), so reaching one spills further instead of failing the query.
    {"legacy_join_size_limits_trigger_spilling", trueOrFalseSettingNoOracle},
    {"lightweight_delete_mode",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'alter_update'", "'lightweight_update'", "'lightweight_update_force'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"load_balancing",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices
                 = {"'round_robin'",
                    "'in_order'",
                    "'hostname_levenshtein_distance'",
                    "'hostname_longest_common_prefix'",
                    "'hostname_longest_common_suffix'",
                    "'nearest_hostname'",
                    "'first_or_random'",
                    "'random'"};
             return rg.pickRandomly(choices);
         },
         {"'round_robin'",
          "'in_order'",
          "'hostname_levenshtein_distance'",
          "'hostname_longest_common_prefix'",
          "'hostname_longest_common_suffix'",
          "'nearest_hostname'",
          "'first_or_random'",
          "'random'"},
         false)},
    {"load_balancing_first_offset",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 8)); }, {}, false)},
    {"load_marks_asynchronously", trueOrFalseSettingNoOracle},
    {"local_filesystem_read_method",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'read'", "'pread'", "'mmap'", "'pread_threadpool'", "'io_uring'", "'pread_fake_async'"};
             return rg.pickRandomly(choices);
         },
         {"'read'", "'pread'", "'mmap'", "'pread_threadpool'", "'io_uring'", "'pread_fake_async'"},
         false)},
    {"log_query_plans", trueOrFalseSettingNoOracle},
    {"log_query_plans_join_matches", trueOrFalseSettingNoOracle},
    {"log_query_plans_probability", CHSetting(probRange, {}, false)},
    {"log_query_plans_time", trueOrFalseSettingNoOracle},
    {"max_bytes_ratio_before_external_limit_by", probRangeSetting},
    {"obfuscate_markov_determinator_sliding_window_size",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"0", "1", "8", "64"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"obfuscate_markov_frequency_add",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"0", "1", "10"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"obfuscate_markov_frequency_cutoff",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"0", "1", "5", "100"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"obfuscate_markov_frequency_desaturate",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"0", "0.5", "1"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"obfuscate_markov_num_buckets_cutoff",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"0", "1", "10"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"obfuscate_markov_order",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"1", "2", "5", "10"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"obfuscate_seed",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"''", "'buzzhouse'", "'seed'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"optimize_move_to_prewhere_respect_short_circuit", trueOrFalseSettingNoOracle},
    {"optimize_mutations_with_partition_pruning", trueOrFalseSettingNoOracle},
    {"parallel_view_processing", trueOrFalseSettingNoOracle},
    {"promql_max_points_per_series",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 20000)); },
         {},
         false)},
    {"query_plan_try_use_vector_search", trueOrFalseSettingNoOracle},
    {"reserve_memory", CHSetting(bytesRange, {}, false)},
    {"s3_list_object_parallelism",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 64)); }, {}, false)},
    {"s3_request_payer",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'none'", "'requester'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"sql_security_view_isolation",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'opaque'", "'key_lookup'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"throw_on_unknown_storage_setting", trueOrFalseSettingNoOracle},
    {"truncate_removes_parts_immediately", trueOrFalseSettingNoOracle},
    {"url_wildcard_max_directories_to_read", CHSetting(highRange, {}, false)},
};

static std::unordered_map<String, CHSetting> serverSettings2 = {
    {"dynamic_throw_on_type_mismatch", trueOrFalseSettingNoOracle},
    {"highlight_max_matches_per_row",
     CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.nextBool() ? 0 : 10000); }, {}, false)},
    {"lag_lead_use_nulls", trueOrFalseSettingNoOracle},
    {"local_filesystem_read_prefetch", trueOrFalseSettingNoOracle},
    {"log_formatted_queries", trueOrFalseSettingNoOracle},
    {"log_processors_profiles", trueOrFalseSettingNoOracle},
    {"log_profile_events", trueOrFalseSettingNoOracle},
    {"log_queries", trueOrFalseSettingNoOracle},
    {"log_query_settings", trueOrFalseSettingNoOracle},
    {"log_query_threads", trueOrFalseSettingNoOracle},
    {"log_query_views", trueOrFalseSettingNoOracle},
    {"low_cardinality_max_dictionary_size", CHSetting(highRange, {}, false)},
    {"low_cardinality_use_single_dictionary_for_part", trueOrFalseSettingNoOracle},
    {"make_distributed_plan", trueOrFalseSetting},
    {"materialize_skip_indexes_on_insert", trueOrFalseSettingNoOracle},
    {"materialize_statistics_on_insert", trueOrFalseSettingNoOracle},
    {"materialize_ttl_after_modify", trueOrFalseSettingNoOracle},
    {"materialized_views_ignore_errors", trueOrFalseSettingNoOracle},
    {"materialized_views_populate_atomically", trueOrFalseSettingNoOracle},
    {"materialized_views_squash_parallel_inserts", trueOrFalseSettingNoOracle},
    /// Memory thresholds that decide when to spill to disk, not plan choices; the absolute
    /// `max_bytes_before_external_*` counterparts are attached from `max_bytes_values` below.
    {"max_bytes_ratio_before_external_distinct", probRangeNoZeroSetting},
    {"max_bytes_ratio_before_external_group_by", probRangeNoZeroSetting},
    {"max_bytes_ratio_before_external_join", probRangeNoZeroSetting},
    {"max_bytes_ratio_before_external_set", probRangeNoZeroSetting},
    {"max_bytes_ratio_before_external_sort", probRangeNoZeroSetting},
    {"max_consume_snapshots",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 10)); },
         {},
         false)},
    {"max_download_threads", threadSetting},
    {"max_dynamic_subcolumns_in_json_type_parsing", CHSetting(columnsRange, {"0", "1", "2", "16", "64"}, false)},
    {"max_final_threads", threadSetting},
    {"max_insert_delayed_streams_for_parallel_write",
     CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(UINT32_C(1) << (rg.nextLargeNumber() % 12)); }, {}, false)},
    {"max_insert_threads", threadSetting},
    {"max_insert_threads_min_free_memory_per_thread", CHSetting(bytesRange, {}, false)},
    {"max_parallel_replicas",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.3, 0.2, 1, 5)); }, {}, false)},
    {"max_parsing_threads", threadSetting},
    {"max_parts_to_move",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, UINT32_C(4096))); },
         {},
         false)},
    {"max_rand_distribution_parameter",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<double>(0.2, 0.2, 0.0, 1.0)); },
         {},
         false)},
    {"max_rand_distribution_trials", CHSetting(highRange, {}, false)},
    {"max_skip_unavailable_shards_num",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.3, 0.2, 0, 10)); }, {}, false)},
    {"max_skip_unavailable_shards_ratio",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<double>(0.3, 0.2, 0.0, 1.0)); }, {}, false)},
    {"max_streams_for_union_step_to_max_threads_ratio", probRangeSetting},
    {"max_streams_to_max_threads_ratio", probRangeSetting},
    {"max_threads", threadSetting},
    {"max_threads_for_indexes", threadSetting},
    {"max_threads_min_free_memory_per_thread", CHSetting(bytesRange, {}, false)},
    {"max_wkb_geometry_elements", CHSetting(highRange, {}, false)},
    {"merge_tree_coarse_index_granularity",
     CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(2, 32)); }, {}, false)},
    {"merge_tree_compact_parts_min_granules_to_multibuffer_read",
     CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(1, 128)); }, {}, false)},
    {"merge_tree_determine_task_size_by_prewhere_columns", trueOrFalseSetting},
    {"merge_tree_generic_exclusion_search_max_steps", CHSetting(highRange, {}, false)},
    {"merge_tree_read_end_tasks_per_stream",
     CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(0, 128)); }, {"0", "1", "32", "128"}, false)},
    {"merge_tree_use_const_size_tasks_for_remote_reading", trueOrFalseSettingNoOracle},
    {"merge_tree_use_v1_object_and_dynamic_serialization", trueOrFalseSettingNoOracle},
    {"metrics_perf_events_enabled", trueOrFalseSettingNoOracle},
    {"metrics_perf_events_list",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             /// Empty opens every event for each thread, and some events are unsupported on VMs, each logging a warning
             return settingCombinations(
                 rg,
                 {"PerfCPUCycles",
                  "PerfInstructions",
                  "PerfCacheReferences",
                  "PerfCacheMisses",
                  "PerfBranchInstructions",
                  "PerfBranchMisses",
                  "PerfBusCycles",
                  "PerfStalledCyclesFrontend",
                  "PerfStalledCyclesBackend",
                  "PerfRefCPUCycles",
                  "PerfCPUClock",
                  "PerfTaskClock",
                  "PerfContextSwitches",
                  "PerfCPUMigrations",
                  "PerfAlignmentFaults",
                  "PerfEmulationFaults",
                  "PerfDataTLBReferences",
                  "PerfDataTLBMisses",
                  "PerfInstructionTLBReferences",
                  "PerfInstructionTLBMisses",
                  "PerfLocalMemoryReferences",
                  "PerfLocalMemoryMisses"});
         },
         {},
         false)},
    {"min_count_to_compile_aggregate_expression", CHSetting(zeroToThree, {"0", "1", "2", "3"}, false)},
    {"min_count_to_compile_expression", CHSetting(zeroToThree, {"0", "1", "2", "3"}, false)},
    {"min_count_to_compile_regular_expression", CHSetting(zeroToThree, {"0", "1", "2", "3"}, false)},
    {"min_count_to_compile_sort_description", CHSetting(zeroToThree, {"0", "1", "2", "3"}, false)},
    {"min_filtered_ratio_for_lazy_final", probRangeSetting},
    {"min_hit_rate_to_use_consecutive_keys_optimization", probRangeSetting},
    {"min_marks_per_part_to_load_statistics", CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(0, 128)); }, {"0", "64", "1000000"}, false)},
    {"min_rows_ratio_for_hash_join_row_store",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<double>(0.2, 0.2, 0.0, 100.0)); },
         {"0", "1", "5", "100"},
         false)},
    {"mongodb_throw_on_unsupported_query", trueOrFalseSettingNoOracle},
    {"multiple_joins_try_to_keep_original_names", trueOrFalseSettingNoOracle},
    {"mutations_execute_nondeterministic_on_initiator", trueOrFalseSettingNoOracle},
    {"mutations_execute_subqueries_on_initiator", trueOrFalseSettingNoOracle},
    {"mysql_datatypes_support_level",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         { return settingCombinations(rg, {"decimal", "datetime64", "date2Date32", "date2String", "geometry"}); },
         {},
         false)},
    {"mysql_map_fixed_string_to_text_in_show_columns", trueOrFalseSettingNoOracle},
    {"mysql_map_string_to_text_in_show_columns", trueOrFalseSettingNoOracle},
    {"network_compression_method",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'NONE'", "'LZ4'", "'LZ4HC'", "'ZSTD'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"network_zstd_compression_level",
     CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<int32_t>(1, 22)); }, {}, false)},
    {"normalize_function_names", trueOrFalseSetting},
    {"opentelemetry_start_keeper_trace_probability", CHSetting(probRange, {}, false)},
    {"opentelemetry_trace_cpu_scheduling", trueOrFalseSettingNoOracle},
    {"optimize_const_name_size",
     CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<int32_t>(-100, 100)); }, {}, false)},
    {"optimize_count_from_files", trueOrFalseSetting},
    {"optimize_dry_run_check_part", trueOrFalseSettingNoOracle},
    {"optimize_extract_common_expressions", trueOrFalseSetting},
    {"optimize_insert_select_in_order", trueOrFalseSettingNoOracle},
    {"optimize_min_equality_disjunction_chain_length",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(0, 10)); }, {"0", "1", "5", "10"}, false)},
    {"optimize_min_inequality_conjunction_chain_length",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(0, 10)); }, {"0", "1", "5", "10"}, false)},
    {"optimize_on_insert", trueOrFalseSettingNoOracle},
    {"optimize_or_like_chain", trueOrFalseSetting},
    {"optimize_or_like_chain_min_patterns",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(0, 12)); }, {"0", "1", "9", "10"}, false)},
    {"optimize_or_like_chain_min_substrings",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(0, 8)); }, {"0", "1", "4", "5"}, false)},
    {"optimize_skip_unused_shards_limit",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(0, 30)); }, {"0", "1", "5", "10"}, false)},
    {"optimize_throw_if_noop", trueOrFalseSettingNoOracle},
    {"optimize_comparisons_of_monotonic_functions", trueOrFalseSetting},
    {"optimize_idempotent_and_involutive_functions", trueOrFalseSettingNoOracle},
    {"optimize_time_filter_with_preimage", trueOrFalseSetting},
    {"merge_tree_prefetch_json_shared_data_substreams", trueOrFalseSettingNoOracle},
    {"optimize_trivial_insert_select", trueOrFalseSetting},
    {"output_format_arrow_compression_method",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'lz4_frame'", "'zstd'", "'none'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"output_format_arrow_fixed_string_as_fixed_byte_array", trueOrFalseSettingNoOracle},
    {"output_format_arrow_low_cardinality_as_dictionary", trueOrFalseSettingNoOracle},
    {"output_format_arrow_max_record_batch_size_bytes", CHSetting(bytesRangeNonZero, {}, false)},
    {"output_format_arrow_string_as_string", trueOrFalseSettingNoOracle},
    {"output_format_arrow_uuid_as_fixed_byte_array", trueOrFalseSettingNoOracle},
    {"output_format_arrow_unsupported_types",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'throw'", "'text'", "'binary'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"output_format_arrow_unsupported_types_as_binary", trueOrFalseSettingNoOracle},
    {"output_format_arrow_use_64_bit_indexes_for_dictionary", trueOrFalseSettingNoOracle},
    {"output_format_arrow_use_signed_indexes_for_dictionary", trueOrFalseSettingNoOracle},
    {"output_format_avro_codec",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'null'", "'deflate'", "'snappy'", "'zstd'", "'bzip2'", "'xz'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"output_format_avro_sync_interval",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 32, UINT32_C(10) * UINT32_C(1024) * UINT32_C(1024))); },
         {},
         false)},
    {"output_format_binary_write_json_as_string", trueOrFalseSettingNoOracle},
    {"output_format_bson_string_as_string", trueOrFalseSettingNoOracle},
    {"output_format_compression_level",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 1, 22)); }, {}, false)},
    {"output_format_compression_zstd_window_log",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         { return std::to_string(rg.nextBool() ? 0 : rg.thresholdGenerator<uint64_t>(0.3, 0.2, 10, 31)); },
         {},
         false)},
    {"output_format_csv_header_serialize_tuple_into_separate_columns", trueOrFalseSettingNoOracle},
    {"output_format_csv_serialize_tuple_into_separate_columns", trueOrFalseSettingNoOracle},
    {"output_format_decimal_trailing_zeros", trueOrFalseSettingNoOracle},
    {"output_format_enable_streaming", trueOrFalseSettingNoOracle},
    {"output_format_json_array_of_rows", trueOrFalseSettingNoOracle},
    {"output_format_json_escape_forward_slashes", trueOrFalseSettingNoOracle},
    {"output_format_json_named_tuples_as_objects", trueOrFalseSettingNoOracle},
    {"output_format_json_pretty_print", trueOrFalseSettingNoOracle},
    {"output_format_json_quote_64bit_floats", trueOrFalseSettingNoOracle},
    {"output_format_json_quote_64bit_integers", trueOrFalseSettingNoOracle},
    {"output_format_json_quote_decimals", trueOrFalseSettingNoOracle},
    {"output_format_json_quote_denormals", trueOrFalseSettingNoOracle},
    {"output_format_json_skip_null_value_in_named_tuples", trueOrFalseSettingNoOracle},
    {"output_format_json_validate_utf8", trueOrFalseSettingNoOracle},
    {"output_format_markdown_escape_special_characters", trueOrFalseSettingNoOracle},
    {"output_format_native_use_flattened_dynamic_and_json_serialization", trueOrFalseSettingNoOracle},
    {"output_format_native_write_header_for_empty_result", trueOrFalseSettingNoOracle},
    {"output_format_native_write_json_as_string", trueOrFalseSettingNoOracle},
    {"output_format_orc_compression_method",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'lz4'", "'snappy'", "'zlib'", "'zstd'", "'none'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"output_format_orc_string_as_string", trueOrFalseSettingNoOracle},
    {"output_format_parallel_formatting", trueOrFalseSetting},
    {"output_format_parquet_bloom_filter_bits_per_value",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<double>(0.2, 0.2, 0.0, 100.0)); },
         {},
         false)},
    {"output_format_parquet_bloom_filter_flush_threshold_bytes",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, UINT32_C(1024) * UINT32_C(1024) * UINT32_C(1024))); },
         {},
         false)},
    {"output_format_parquet_compliant_nested_types", trueOrFalseSettingNoOracle},
    {"output_format_parquet_compression_method",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'snappy'", "'lz4'", "'brotli'", "'zstd'", "'gzip'", "'none'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"output_format_parquet_date_as_uint16", trueOrFalseSettingNoOracle},
    {"output_format_parquet_datetime_as_uint32", trueOrFalseSettingNoOracle},
    {"output_format_parquet_enum_as_byte_array", CHSetting(trueOrFalse, {}, false)},
    {"output_format_parquet_fixed_string_as_fixed_byte_array", trueOrFalseSettingNoOracle},
    {"output_format_parquet_geometadata", trueOrFalseSettingNoOracle},
    {"output_format_parquet_geometry_logical_type", trueOrFalseSettingNoOracle},
    {"output_format_parquet_write_file_logical_type", trueOrFalseSettingNoOracle},
    {"output_format_parquet_max_dictionary_size",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         { return std::to_string(rg.thresholdGenerator<uint32_t>(0.3, 0.3, 0, UINT32_C(1024) * UINT32_C(1024) * UINT32_C(1024))); },
         {},
         false)},
    {"output_format_parquet_parallel_encoding", trueOrFalseSettingNoOracle},
    {"output_format_parquet_string_as_string", trueOrFalseSettingNoOracle},
    {"output_format_parquet_unsupported_types_as_binary", trueOrFalseSettingNoOracle},
    {"output_format_parquet_use_custom_encoder", trueOrFalseSettingNoOracle},
    {"output_format_parquet_write_bloom_filter", trueOrFalseSettingNoOracle},
    {"output_format_parquet_write_page_index", trueOrFalseSettingNoOracle},
    {"output_format_pretty_color",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"0", "1", "'auto'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"output_format_pretty_display_control_characters", trueOrFalseSettingNoOracle},
    {"output_format_pretty_fallback_to_vertical", trueOrFalseSettingNoOracle},
    {"output_format_pretty_glue_chunks", trueOrFalseSettingNoOracle},
    {"output_format_pretty_grid_charset",
     CHSetting([](RandomGenerator & rg, FuzzConfig &) { return rg.nextBool() ? "'UTF-8'" : "'ASCII'"; }, {}, false)},
    {"output_format_pretty_highlight_digit_groups", trueOrFalseSettingNoOracle},
    {"output_format_pretty_highlight_trailing_spaces", trueOrFalseSettingNoOracle},
    {"output_format_pretty_multiline_fields", trueOrFalseSettingNoOracle},
    {"output_format_pretty_named_tuples_as_json", trueOrFalseSettingNoOracle},
    {"output_format_pretty_named_tuples_as_subcolumns", trueOrFalseSettingNoOracle},
    {"output_format_pretty_row_numbers", trueOrFalseSettingNoOracle},
    {"output_format_pretty_use_nbsp_for_padding", trueOrFalseSettingNoOracle},
    {"output_format_protobuf_nullables_with_google_wrappers", trueOrFalseSettingNoOracle},
    {"output_format_sql_insert_include_column_names", trueOrFalseSettingNoOracle},
    {"output_format_sql_insert_quote_names", trueOrFalseSettingNoOracle},
    {"output_format_sql_insert_use_replace", trueOrFalseSettingNoOracle},
    {"output_format_sqlite_table_name",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'table'", "'t0'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"output_format_vortex_compression",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'default'", "'compact'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    /// {"output_format_vortex_compression_by_column", ...}, a map value breaks the `SETTINGS` of a dictionary, see issue #132864
    {"output_format_vortex_parallel_encoding", trueOrFalseSetting},
    {"output_format_vortex_string_as_string", trueOrFalseSettingNoOracle},
    {"output_format_write_statistics", trueOrFalseSettingNoOracle},
    {"page_cache_inject_eviction", trueOrFalseSettingNoOracle},
    /// Targeted snapshot read of Paimon incremental mode; snapshot ids start at 1
    {"paimon_target_snapshot_id", CHSetting([](RandomGenerator & rg, FuzzConfig &) { return getNextLakeVersion(rg, 1); }, {}, false)},
    {"parallel_distributed_insert_select", CHSetting(zeroOneTwo, {}, false)},
    {"parallel_replicas_allow_in_with_subquery", trueOrFalseSetting},
    {"parallel_replicas_allow_merge_tables", trueOrFalseSettingNoOracle},
    {"parallel_replicas_allow_view_over_mergetree", trueOrFalseSettingNoOracle},
    {"parallel_replicas_custom_key_range_lower", CHSetting(highRange, {}, false)},
    {"parallel_replicas_custom_key_range_upper", CHSetting(highRange, {}, false)},
    {"parallel_replicas_filter_pushdown", trueOrFalseSetting},
    {"parallel_replicas_for_cluster_engines", trueOrFalseSetting},
    {"parallel_replicas_for_non_replicated_merge_tree", trueOrFalseSetting},
    {"parallel_replicas_index_analysis_only_on_coordinator", trueOrFalseSetting},
    {"parallel_replicas_local_plan", trueOrFalseSetting},
    {"parallel_replicas_mark_segment_size", CHSetting(highRange, {}, false)},
    {"parallel_replicas_min_number_of_rows_per_replica", CHSetting(highRange, {}, false)},
    {"parallel_replicas_mode",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'sampling_key'", "'read_tasks'", "'custom_key_range'", "'custom_key_sampling'", "'auto'"};
             return rg.pickRandomly(choices);
         },
         {"'sampling_key'", "'read_tasks'", "'custom_key_range'", "'custom_key_sampling'", "'auto'"},
         false)},
    {"parallel_replicas_support_projection", trueOrFalseSetting},
    {"parsedatetime_e_requires_space_padding", trueOrFalseSettingNoOracle},
    {"parsedatetime_parse_without_leading_zeros", trueOrFalseSettingNoOracle},
    {"partial_result_on_first_cancel", trueOrFalseSettingNoOracle},
    {"per_part_index_stats", trueOrFalseSettingNoOracle},
};

/// Split from `serverSettings2` for the same reason as `serverSettings3`.
static std::unordered_map<String, CHSetting> serverSettings4 = {
    {"precise_float_parsing", trueOrFalseSettingNoOracle},
    {"predicate_statistics_sample_rate", CHSetting(probRange, {}, false)},
    {"prefer_column_name_to_alias", trueOrFalseSettingNoOracle},
    {"prefer_localhost_replica", trueOrFalseSetting},
    {"print_pretty_type_names", trueOrFalseSettingNoOracle},
    {"push_external_roles_in_interserver_queries", trueOrFalseSettingNoOracle},
    /// No oracle: at precision 1 this reduces the reference vector to signs too, so the distance
    /// ignores element magnitudes and legitimately returns different values.
    {"qbit_one_bit_symmetric_distance", trueOrFalseSettingNoOracle},
    {"query_cache_compress_entries", trueOrFalseSetting},
    {"query_cache_for_subqueries", trueOrFalseSettingNoOracle},
    {"query_cache_herd_wait_timeout",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"0", "0.1", "1", "10"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"query_cache_nondeterministic_function_handling",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'throw'", "'save'", "'ignore'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"query_cache_on_disk_codec",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'NONE'", "'LZ4'", "'LZ4HC(9)'", "'ZSTD(1)'", "'ZSTD(3)'", "'ZSTD(22)'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"query_cache_share_between_users", trueOrFalseSettingNoOracle},
    {"query_cache_squash_partial_results", trueOrFalseSetting},
    {"query_cache_system_table_handling",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'throw'", "'save'", "'ignore'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"query_condition_cache_store_conditions_as_plaintext", trueOrFalseSettingNoOracle},
    {"query_plan_aggregation_having_prefilter", trueOrFalseSettingNoOracle},
    {"query_plan_convert_join_to_in", trueOrFalseSettingNoOracle},
    {"query_plan_display_internal_aliases", trueOrFalseSettingNoOracle},
    {"query_plan_max_limit_for_top_k_optimization",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 1000)); },
         {"0", "1", "2", "4", "16", "64"},
         false)},
    {"query_plan_max_step_description_length",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 1000)); }, {}, false)},
    {"query_plan_read_in_order_through_join", trueOrFalseSetting},
    {"query_plan_text_index_add_hint", trueOrFalseSetting},
    {"read_from_distributed_cache_if_exists_otherwise_bypass_cache", trueOrFalseSetting},
    {"read_from_filesystem_cache_if_exists_otherwise_bypass_cache", trueOrFalseSetting},
    {"read_from_filesystem_cache_if_exists_otherwise_cache_temporarily", trueOrFalseSetting},
    {"read_from_page_cache_if_exists_otherwise_bypass_cache", trueOrFalseSetting},
    {"read_in_order_two_level_merge_threshold",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(0, 100)); },
         {"0", "1", "10", "100"},
         false)},
    {"read_through_distributed_cache", trueOrFalseSetting},
    {"reader_executor_max_tail_for_drain", CHSetting(bytesRange, {}, false)},
    {"reader_executor_min_bytes_for_seek", CHSetting(bytesRange, {}, false)},
    {"reader_executor_use_long_connections", trueOrFalseSettingNoOracle},
    {"recursive_cte_max_steps_in_type_inference",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(0, 32)); },
         {"0", "1", "5", "10", "32"},
         false)},
    {"regexp_dict_allow_hyperscan", trueOrFalseSetting},
    {"regexp_dict_flag_case_insensitive", trueOrFalseSettingNoOracle},
    {"regexp_dict_flag_dotall", trueOrFalseSettingNoOracle},
    {"reject_expensive_hyperscan_regexps", trueOrFalseSettingNoOracle},
    {"remerge_sort_lowered_memory_bytes_ratio",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<double>(0.2, 0.2, 0.0, 4.0)); },
         {"0", "0.001", "0.01", "0.1", "0.5", "0.9", "0.99", "0.999", "1", "1.5", "2", "2.5"},
         false)},
    {"remote_filesystem_read_prefetch", trueOrFalseSettingNoOracle},
    {"replace_running_query", trueOrFalseSettingNoOracle},
    {"resumable_backup_from_snapshot", trueOrFalseSettingNoOracle},
    {"restore_replace_external_dictionary_source_to_null", trueOrFalseSettingNoOracle},
    {"restore_replace_external_engines_to_null", trueOrFalseSettingNoOracle},
    {"restore_replace_external_table_functions_to_null", trueOrFalseSettingNoOracle},
    {"restore_replicated_merge_tree_to_shared_merge_tree", trueOrFalseSettingNoOracle},
    {"s3_use_idempotency_id", trueOrFalseSettingNoOracle},
    {"semi_join_include_columns_from_both_sides", trueOrFalseSettingNoOracle},
    /// Only a ratio above 1 shrinks anything; 1 and below is the disabled default.
    {"shrink_over_allocated_columns_min_waste_ratio",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<double>(0.2, 0.2, 1.0, 10.0)); },
         {"1.0", "1.01", "1.5", "2", "10"},
         false)},
    {"smt_solver_max_filter_nodes", CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(0, 1000)); }, {"0", "500"}, false)},
    {"smt_solver_max_steps", CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(0, 100000)); }, {"0", "10000"}, false)},
    {"smt_solver_min_rows_to_read", CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(0, 128)); }, {"0", "10000000"}, false)},
    {"sql_compatible_division_for_integers", trueOrFalseSettingNoOracle},
    {"time_series_prefer_recent_samples_table", trueOrFalseSetting},
    {"rows_before_aggregation", trueOrFalseSettingNoOracle},
    {"s3_allow_multipart_copy", trueOrFalseSettingNoOracle},
    {"s3_allow_parallel_part_upload", trueOrFalseSettingNoOracle},
    {"s3_allow_server_credentials_in_user_queries", trueOrFalseSettingNoOracle},
    {"s3_check_objects_after_upload", trueOrFalseSettingNoOracle},
    {"s3_create_new_file_on_insert", trueOrFalseSettingNoOracle},
    {"s3_ignore_file_doesnt_exist", trueOrFalseSettingNoOracle},
    {"s3_skip_empty_files", trueOrFalseSettingNoOracle},
    {"s3_skip_hidden_files", trueOrFalseSettingNoOracle},
    {"s3_slow_all_threads_after_network_error", trueOrFalseSettingNoOracle},
    {"s3_throw_on_zero_files_match", trueOrFalseSettingNoOracle},
    {"s3_upload_checksum_algorithm",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"''", "'CRC32'", "'SHA256'", "'MD5'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"s3_uri_style",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'auto'", "'path'", "'virtual_hosted'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"s3_use_adaptive_timeouts", trueOrFalseSettingNoOracle},
    {"s3_validate_etag_on_read", trueOrFalseSettingNoOracle},
    {"s3_validate_request_settings", trueOrFalseSettingNoOracle},
    {"s3queue_enable_logging_to_s3queue_log", trueOrFalseSettingNoOracle},
    {"schema_inference_cache_require_modification_time_for_url", trueOrFalseSettingNoOracle},
    {"schema_inference_make_columns_nullable",
     CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(0, 3)); }, {}, false)},
    {"schema_inference_make_json_columns_nullable", trueOrFalseSettingNoOracle},
    {"schema_inference_mode",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'default'", "'union'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"schema_inference_use_cache_for_azure", trueOrFalseSettingNoOracle},
    {"schema_inference_use_cache_for_file", trueOrFalseSettingNoOracle},
    {"schema_inference_use_cache_for_hdfs", trueOrFalseSettingNoOracle},
    {"schema_inference_use_cache_for_s3", trueOrFalseSettingNoOracle},
    {"schema_inference_use_cache_for_url", trueOrFalseSettingNoOracle},
    {"select_sequential_consistency", trueOrFalseSetting},
    {"send_logs_level",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices
                 = {"'debug'", "'information'", "'trace'", "'error'", "'test'", "'warning'", "'fatal'", "'none'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"send_profile_events", trueOrFalseSettingNoOracle},
    {"send_progress_in_http_headers", trueOrFalseSettingNoOracle},
    {"send_table_structure_on_insert_with_inline_data", trueOrFalseSettingNoOracle},
    /// A server without `process_query_plan_packet` refuses plans over connections without a cluster secret, e.g. `remote`
    {"serialize_query_plan", trueOrFalseSettingNoOracle},
    {"session_query_ids_history_size", CHSetting(rowsRange, {}, false)},
    {"shared_merge_tree_sequential_consistency_initial_parts_update_backoff_ms",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.3, 0.2, 1, 500)); }, {}, false)},
    {"shared_merge_tree_sequential_consistency_max_parts_update_backoff_ms",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.3, 0.2, 100, 5000)); },
         {},
         false)},
    {"shared_merge_tree_sequential_consistency_parts_update_max_retries",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.3, 0.2, 1, 50)); }, {}, false)},
    {"shared_merge_tree_sync_parts_on_partition_operations", trueOrFalseSettingNoOracle},
    {"short_circuit_function_evaluation_for_nulls", trueOrFalseSetting},
    {"short_circuit_function_evaluation_for_nulls_threshold", probRangeSetting},
    {"show_data_lake_catalogs_in_system_tables", trueOrFalseSettingNoOracle},
    {"show_create_query_identifier_quoting_rule",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'when_necessary'", "'always'", "'user_display'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"show_create_query_identifier_quoting_style",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'Backticks'", "'DoubleQuotes'", "'BackticksMySQL'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"show_processlist_include_internal", trueOrFalseSettingNoOracle},
    {"show_remote_databases_in_system_tables", trueOrFalseSettingNoOracle},
    {"show_table_uuid_in_table_create_query_if_not_nil", trueOrFalseSettingNoOracle},
    {"single_join_prefer_left_table", trueOrFalseSettingNoOracle},
    {"skip_redundant_aliases_in_udf", trueOrFalseSettingNoOracle},
    {"skip_unavailable_shards", trueOrFalseSettingNoOracle},
    {"skip_unavailable_shards_mode",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices
                 = {"'unavailable'", "'unavailable_or_table_missing'", "'unavailable_or_exception_before_processing'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"splitby_max_substrings_includes_remaining_string", trueOrFalseSettingNoOracle},
    {"stop_refreshable_materialized_views_on_startup", trueOrFalseSettingNoOracle},
    {"storage_file_read_method",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'read'", "'pread'", "'mmap'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"stream_like_engine_allow_direct_select", trueOrFalseSettingNoOracle},
    {"system_events_show_zero_values", trueOrFalseSettingNoOracle},
    {"system_metric_log_show_zero_values_in_histograms", trueOrFalseSettingNoOracle},
    {"table_engine_read_through_distributed_cache", trueOrFalseSetting},
    {"table_function_remote_max_addresses",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.3, 0.2, 1, 100)); }, {}, false)},
    {"text_index_hint_max_selectivity", probRangeSetting},
    {"text_index_like_max_postings_to_read",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 500)); }, {}, false)},
    {"text_index_like_min_pattern_length",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.3, 0.3, 0, 20)); }, {}, false)},
    {"text_index_postings_intersection_algorithm",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'auto'", "'bruteforce'", "'leapfrog'"};
             return rg.pickRandomly(choices);
         },
         {"'auto'", "'bruteforce'", "'leapfrog'"},
         false)},
    {"throw_if_deduplication_in_dependent_materialized_views_enabled_with_async_insert", trueOrFalseSettingNoOracle},
    {"throw_if_no_data_to_insert", trueOrFalseSettingNoOracle},
    {"throw_on_error_from_cache_on_write_operations", trueOrFalseSettingNoOracle},
    {"throw_on_hive_partitioning_resolution_failure", trueOrFalseSettingNoOracle},
    {"throw_on_max_partitions_per_insert_block", trueOrFalseSettingNoOracle},
    {"throw_on_unsupported_query_inside_transaction", trueOrFalseSettingNoOracle},
    {"to_start_of_interval_preserves_argument_type", trueOrFalseSettingNoOracle},
    {"totals_auto_threshold", CHSetting(probRange, {}, false)},
    {"totals_mode",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices
                 = {"'before_having'", "'after_having_exclusive'", "'after_having_inclusive'", "'after_having_auto'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"trace_profile_events", trueOrFalseSettingNoOracle},
    {"trace_profile_events_list",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             const auto end = ProfileEvents::end();
             if (end == 0 || rg.nextBool())
                 return String("''");
             const uint32_t count = rg.randomInt<uint32_t>(1, std::min(static_cast<uint32_t>(end), UINT32_C(5)));
             String ret = "'";
             for (uint32_t i = 0; i < count; ++i)
             {
                 if (i > 0)
                     ret += ',';
                 ret += ProfileEvents::getName(
                     static_cast<ProfileEvents::Event>(rg.randomInt<uint32_t>(0, static_cast<uint32_t>(end) - 1)));
             }
             ret += "'";
             return ret;
         },
         {},
         false)},
    {"transform_null_in", trueOrFalseSettingNoOracle},
    {"traverse_shadow_remote_data_paths", trueOrFalseSettingNoOracle},
    {"type_json_allow_duplicated_key_with_literal_and_nested_object", trueOrFalseSettingNoOracle},
    {"type_json_skip_duplicate_key_detection", trueOrFalseSettingNoOracle},
    {"type_json_skip_duplicated_paths", trueOrFalseSettingNoOracle},
    {"type_json_skip_invalid_typed_paths", trueOrFalseSettingNoOracle},
    {"type_json_skip_null_typed_paths", trueOrFalseSettingNoOracle},
    {"type_json_use_partial_match_to_skip_paths_by_regexp", trueOrFalseSettingNoOracle},
    {"union_default_mode", setSetting},
    {"unique_key_max_encoded_size",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.3, 0.2, 1, 16384)); },
         {},
         false)},
    /// Both values resolve to the same probe today, so results must not change
    {"unique_key_probe_implementation",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return rg.nextBool() ? "'auto'" : "'simple'"; }, {}, false)},
    {"update_insert_deduplication_token_in_dependent_materialized_views", trueOrFalseSettingNoOracle},
    {"update_parallel_mode",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'sync'", "'async'", "'auto'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"update_sequential_consistency", trueOrFalseSettingNoOracle},
    {"url_base",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings bases = {"''", "'http://localhost'", "'http://localhost/'", "'http://example.com/'"};
             return rg.pickRandomly(bases);
         },
         {},
         false)},
    {"use_ai_call_result_cache", trueOrFalseSettingNoOracle},
    {"use_async_executor_for_materialized_views", trueOrFalseSettingNoOracle},
    {"use_cache_for_count_from_files", trueOrFalseSetting},
    {"use_client_time_zone", trueOrFalseSettingNoOracle},
    {"use_columns_cache", trueOrFalseSetting},
    {"use_concurrency_control", trueOrFalseSettingNoOracle},
    {"use_hash_table_stats_for_join_reordering", trueOrFalseSetting},
    {"use_hedged_requests", trueOrFalseSetting},
    {"use_hive_partitioning", trueOrFalseSettingNoOracle},
    {"use_iceberg_metadata_files_cache", trueOrFalseSetting},
    {"use_page_cache_lookahead_for_text_index", trueOrFalseSettingNoOracle},
    {"use_paimon_metadata_files_cache", trueOrFalseSetting},
    {"use_legacy_to_time", trueOrFalseSettingNoOracle},
    {"use_lz4_library_compression", trueOrFalseSetting},
    {"use_lz4_library_decompression", trueOrFalseSetting},
    {"use_native_gcs", trueOrFalseSettingNoOracle},
    {"use_page_cache_for_disks_without_file_cache", trueOrFalseSetting},
    {"use_page_cache_for_local_disks", trueOrFalseSetting},
    {"use_page_cache_for_object_storage", trueOrFalseSetting},
    {"use_parquet_metadata_cache", trueOrFalseSetting},
    {"use_query_cache", trueOrFalseSetting},
    {"use_roaring_bitmap_iceberg_positional_deletes", trueOrFalseSetting},
    {"use_skip_indexes_if_final_exact_mode", CHSetting(trueOrFalse, {"0", "1"}, true)},
    {"use_strict_insert_block_limits", trueOrFalseSettingNoOracle},
    {"use_structure_from_insertion_table_in_table_functions", CHSetting(zeroOneTwo, {}, false)},
    {"use_text_index_header_cache", trueOrFalseSetting},
    {"use_text_index_like_evaluation_by_dictionary_scan", trueOrFalseSetting},
    {"use_text_index_negative_tokens_cache", trueOrFalseSetting},
    {"use_text_index_pattern_bypass_cache", trueOrFalseSetting},
    {"use_text_index_postings_cache", trueOrFalseSetting},
    {"use_text_index_tokens_cache", trueOrFalseSetting},
    {"use_uncompressed_cache", trueOrFalseSettingNoOracle},
    {"use_variant_as_common_type", CHSetting(trueOrFalse, {"0", "1"}, true)},
    {"use_variant_default_implementation_for_comparisons", trueOrFalseSettingNoOracle},
    {"use_vortex_metadata_cache", trueOrFalseSetting},
    {"use_with_fill_by_sorting_prefix", trueOrFalseSetting},
    {"validate_enum_literals_in_operators", trueOrFalseSettingNoOracle},
    {"validate_experimental_and_suspicious_types_inside_nested_types", trueOrFalseSettingNoOracle},
    {"validate_group_by_all_key_types", trueOrFalseSettingNoOracle},
    {"validate_polygons", trueOrFalseSettingNoOracle},
    {"variant_throw_on_type_mismatch", trueOrFalseSettingNoOracle},
    {"vector_search_filter_strategy",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'auto'", "'postfilter'", "'prefilter'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"vector_search_index_fetch_multiplier",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<double>(0.2, 0.2, 0.0, 4.0)); },
         {},
         true)},
    {"vector_search_postfilter_multiplier",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<double>(0.2, 0.2, 1.0, 10.0)); },
         {},
         true)},
    {"vector_search_quantized_codes_with_rescoring", trueOrFalseSettingNoOracle},
    {"vector_search_use_quantized_codes", trueOrFalseSettingNoOracle},
    {"vector_search_with_rescoring", trueOrFalseSettingNoOracle},
    {"wait_changes_become_visible_after_commit_mode",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'wait_unknown'", "'wait_commit'", "'wait_visible'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"wait_changes_become_visible_timeout_ms",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"0", "10", "1000", "10000"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"wait_for_part_commit_in_dependent_materialized_views", trueOrFalseSettingNoOracle},
    {"webassembly_udf_input_split_memory_ratio", probRangeSetting},
    {"write_full_path_in_iceberg_metadata", trueOrFalseSettingNoOracle},
    {"zstd_window_log_max",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.3, 0.2, 0, 31)); }, {}, false)}};

std::unordered_map<String, CHSetting> queryOracleSettings;

std::unordered_map<String, CHSetting> formatSettings;

void loadFuzzerServerSettings(const FuzzConfig & fc)
{
    if (!fc.clusters.empty())
    {
        serverSettings.insert(
            {{"cluster_for_parallel_replicas",
              CHSetting([&](RandomGenerator & rg, FuzzConfig &) { return "'" + rg.pickRandomly(fc.clusters) + "'"; }, {}, false)}});
    }
    if (!fc.caches.empty())
    {
        serverSettings.insert(
            {{"filesystem_cache_name",
              CHSetting([&](RandomGenerator & rg, FuzzConfig &) { return "'" + rg.pickRandomly(fc.caches) + "'"; }, {}, false)},
             {"query_cache_on_disk_cache_name",
              CHSetting([&](RandomGenerator & rg, FuzzConfig &) { return "'" + rg.pickRandomly(fc.caches) + "'"; }, {}, false)}});
    }
    for (const auto & setting : performanceSettings)
    {
        serverSettings.insert(setting);
    }
    for (auto & setting : serverSettings2)
    {
        serverSettings.emplace(std::move(setting));
    }
    for (auto & setting : serverSettings3)
    {
        serverSettings.emplace(std::move(setting));
    }
    for (auto & setting : serverSettings4)
    {
        serverSettings.emplace(std::move(setting));
    }
    if (fc.allow_transactions)
    {
        serverSettings.insert({{"implicit_transaction", trueOrFalseSettingNoOracle}});
    }
    if (!fc.dolor_server.has_value() || !fc.dolor_spark_tables)
    {
        /// Dolor writes whole-file snappy File tables in the basic/Hadoop framing (the server
        /// default), so flipping the decode mode would fail every read of them. Randomize only
        /// when dolor writes no File tables; the oracle values would flip it behind the tables' back too.
        serverSettings.insert(
            {{"snappy_mode",
              CHSetting(
                  [](RandomGenerator & rg, FuzzConfig &) { return rg.nextBool() ? "'basic'" : "'framed'"; },
                  {"'basic'", "'framed'"},
                  false)}});
    }

    /// NonZeroUInt64 byte-size settings — must not receive 0
    DB::Strings nonzero_bytes_values
        = {"max_read_buffer_size",
           "min_chunk_bytes_for_parallel_parsing",
           "temporary_files_buffer_size"};
    DB::Strings max_bytes_values
        = {"adaptive_aggregator_freeze_threshold_bytes",
           "aggregation_in_order_max_block_bytes",
           "archive_adaptive_buffer_max_size_bytes",
           "automatic_parallel_replicas_min_bytes_per_replica",
           "automatic_parallel_replicas_min_bytes_per_replica_thread",
           "columns_cache_max_bytes_to_write_to_cache",
           "columns_cache_max_estimated_bytes_to_write_to_cache",
           "cross_join_min_bytes_to_compress",
           "default_max_bytes_in_join",
           "distributed_cache_alignment",
           "distributed_cache_min_bytes_for_seek",
           "distributed_cache_min_inflight_bytes_to_discard_connection",
           "distributed_cache_min_inflight_bytes_to_discard_connection_on_seek",
           "distributed_cache_read_alignment",
           "filesystem_cache_boundary_alignment",
           "filesystem_prefetch_min_bytes_for_single_read_task",
           "filesystem_prefetch_step_bytes",
           "group_by_two_level_threshold_bytes",
           "input_format_max_block_size_bytes",
           "input_format_parquet_dictionary_filter_push_down",
           "input_format_parquet_filesystem_cache_min_bytes_for_seek",
           "input_format_parquet_filesystem_cache_min_column_chunk_bytes_for_page_read",
           "input_format_parquet_local_file_min_bytes_for_seek",
           "input_format_parquet_memory_high_watermark",
           "input_format_parquet_memory_low_watermark",
           "input_format_parquet_prefer_block_bytes",
           "join_runtime_bloom_filter_bytes",
           "max_bytes_before_external_distinct",
           "max_bytes_before_external_group_by",
           "max_bytes_before_external_join",
           "max_bytes_before_external_limit_by",
           "max_bytes_before_external_set",
           "max_bytes_before_external_sort",
           "max_bytes_before_remerge_sort",
           "max_bytes_for_external_set_bloom_filter",
           "max_bytes_for_external_set_cache",
           "max_bytes_for_lazy_final",
           "max_download_buffer_size",
           "max_insert_block_size_bytes",
           "max_joined_block_size_bytes",
           "max_read_buffer_size_local_fs",
           "max_read_buffer_size_remote_fs",
           "max_reverse_dictionary_lookup_cache_size_bytes",
           "merge_tree_max_bytes_to_use_cache",
           "merge_tree_min_bytes_for_concurrent_read",
           "merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem",
           "merge_tree_min_bytes_for_seek",
           "merge_tree_min_bytes_per_read_stream",
           "merge_tree_min_bytes_per_task_for_remote_reading",
           "min_bytes_before_external_group_by",
           "min_bytes_before_external_sort",
           "min_bytes_to_use_direct_io",
           "min_bytes_to_use_mmap_io",
           "min_external_table_block_size_bytes",
           "min_insert_block_size_bytes",
           "min_joined_block_size_bytes",
           "min_string_column_bytes_for_hash_join_row_store",
           "page_cache_block_size",
           "page_cache_max_coalesced_bytes",
           "partial_merge_join_left_table_buffer_bytes",
           "prefer_external_sort_block_bytes",
           "preferred_block_size_bytes",
           "preferred_max_column_in_block_size_bytes",
           "prefetch_buffer_size",
           "query_cache_max_size_in_bytes",
           "read_in_order_max_bytes_to_prefetch",
           "remote_read_min_bytes_for_seek",
           "shrink_over_allocated_columns_min_waste_bytes"};
    /// NonZeroUInt64 row-count settings — must not receive 0
    DB::Strings nonzero_rows_values
        = {"distributed_plan_min_rows_per_reader",
           "max_insert_block_size_rows",
           "merge_tree_min_read_task_size"};
    DB::Strings max_rows_values
        = {"adaptive_aggregator_freeze_threshold",
           "cluster_table_function_buckets_batch_size",
           "cross_join_min_rows_to_compress",
           "distributed_plan_max_rows_to_broadcast",
           "group_by_top_k_optimization_observation_rows",
           "group_by_two_level_threshold",
           "join_output_by_rowlist_perkey_rows_threshold",
           "join_runtime_filter_exact_values_limit",
           "join_runtime_filter_min_probe_rows",
           "join_to_sort_maximum_table_rows",
           "join_to_sort_minimum_perkey_rows",
           "max_joined_block_size_rows",
           "max_rows_for_lazy_final",
           "max_number_of_partitions_for_independent_aggregation",
           "max_number_of_partitions_for_independent_distinct",
           "max_number_of_partitions_for_independent_window",
           "max_projection_rows_to_use_projection_index",
           "max_streams_for_files_processing_in_cluster_functions",
           "max_streams_for_union_step",
           "merge_tree_max_rows_to_use_cache",
           "merge_tree_min_rows_for_concurrent_read",
           "merge_tree_min_rows_for_concurrent_read_for_remote_filesystem",
           "merge_tree_min_rows_for_seek",
           "min_external_table_block_size_rows",
           "min_insert_block_size_rows",
           "min_joined_block_size_rows",
           "min_outstreams_per_resize_after_split",
           "min_rows_for_packed_string_keys_in_hash_join",
           "min_table_rows_to_use_projection_index",
           "query_cache_max_entries",
           "query_cache_min_query_runs",
           "page_cache_lookahead_blocks",
           "parallel_hash_join_threshold",
           "partial_merge_join_rows_in_right_blocks",
           "query_plan_max_limit_for_lazy_materialization",
           "statistics_max_set_size_for_exact_selectivity_estimation",
           "window_sliding_aggregation_min_frame_rows"};
    /// Same generators, but kept out of the settings oracle: they cannot affect its `INSERT INTO FUNCTION file(...) SELECT`
    /// in CSV, TSV or Values (other statements, formats, logs), can only make it throw, or change its result (vector search).
    DB::Strings nonzero_bytes_values_no_oracle = {"delta_lake_insert_max_bytes_in_data_file"};
    DB::Strings max_bytes_values_no_oracle
        = {"async_insert_max_data_size",
           "azure_max_single_part_upload_size",
           "external_storage_max_read_bytes",
           "iceberg_compaction_max_bytes_in_data_file",
           "iceberg_compaction_max_bytes_to_merge",
           "iceberg_data_file_size_lower_threshold_compaction",
           "iceberg_data_file_size_upper_threshold_compaction",
           "iceberg_insert_manifest_target_size_bytes",
           "iceberg_insert_max_bytes_in_data_file",
           "iceberg_insert_max_sort_buffer_bytes",
           "input_format_pcap_prefer_block_bytes",
           "log_query_plans_max_size",
           "materialize_statistics_on_insert_max_table_size",
           "max_partition_size_to_drop",
           "max_partitions_per_insert_block",
           "max_table_size_to_drop",
           "max_temporary_data_on_disk_size_for_query",
           "max_temporary_data_on_disk_size_for_user",
           "max_temporary_table_memory_usage",
           "max_temporary_table_size_bytes_compressed",
           "max_temporary_table_size_bytes_uncompressed",
           "max_untracked_memory",
           "min_insert_block_size_bytes_for_materialized_views",
           "mutations_max_literal_size_to_replace",
           "output_format_arrow_record_batch_size_bytes",
           "output_format_parquet_row_group_size_bytes",
           "s3_max_single_part_upload_size",
           "write_through_distributed_cache_buffer_size"};
    DB::Strings nonzero_rows_values_no_oracle
        = {"delta_lake_insert_max_rows_in_data_file",
           "iceberg_metadata_previous_versions_max",
           "input_format_pcap_max_block_size",
           "output_format_arrow_row_group_size",
           "output_format_parquet_batch_size"};
    DB::Strings max_rows_values_no_oracle
        = {"async_insert_max_query_number",
           "automatic_parallel_replicas_max_counted_ranges",
           "check_query_verify_projection_max_aggregate_groups",
           "dead_blobs_to_delay_insert",
           "dead_blobs_to_throw_insert",
           "distributed_plan_max_buffered_log_rows",
           "external_storage_max_read_rows",
           "extract_key_value_pairs_max_pairs_per_row",
           "function_range_max_elements_in_block",
           "glob_expansion_max_elements",
           "hnsw_candidate_list_size_for_search",
           "iceberg_compaction_max_rows_in_data_file",
           "iceberg_compaction_max_rows_to_merge",
           "iceberg_insert_manifest_min_count_to_merge",
           "iceberg_insert_max_partitions",
           "iceberg_insert_max_rows_in_data_file",
           "iceberg_max_number_datafiles_to_compact",
           "max_limit_for_vector_search_queries",
           "max_rows_to_transfer",
           "max_temporary_tables",
           "min_insert_block_size_rows_for_materialized_views",
           "number_of_mutations_to_delay",
           "number_of_mutations_to_throw",
           "output_format_arrow_record_batch_size",
           "output_format_parquet_data_page_size",
           "output_format_parquet_row_group_size",
           "output_format_pretty_max_rows",
           "parts_to_delay_insert",
           "parts_to_throw_insert"};
    /// NonZeroUInt64 block-size settings — must not receive 0
    DB::Strings nonzero_block_sizes = {"input_format_parquet_max_block_size", "max_block_size", "max_insert_block_size"};
    DB::Strings max_block_sizes = {"join_runtime_filter_blocks_to_skip_before_reenabling",
            "max_compress_block_size",
            "min_compress_block_size"/*,
            "output_format_orc_compression_block_size" can give std::exception */};
    DB::Strings max_columns_values;

    if (!fc.allow_query_oracles)
    {
        serverSettings.insert(
            {{"deduplicate_blocks_in_dependent_materialized_views", trueOrFalseSettingNoOracle},
             {"describe_compact_output", trueOrFalseSettingNoOracle},
             {"empty_result_for_aggregation_by_empty_set", trueOrFalseSettingNoOracle}, /// the oracle doesn't get output
             {"external_table_functions_use_nulls", trueOrFalseSettingNoOracle},
             {"external_table_strict_query", trueOrFalseSettingNoOracle},
             {"ignore_data_skipping_indexes",
              CHSetting([](RandomGenerator & rg, FuzzConfig &) { return settingCombinations(rg, {"i0", "i1", "i2"}); }, {}, false)},
             {"ignore_data_skipping_indices",
              CHSetting([](RandomGenerator & rg, FuzzConfig &) { return settingCombinations(rg, {"i0", "i1", "i2"}); }, {}, false)},
             {"optimize_using_constraints", trueOrFalseSettingNoOracle},
             {"parallel_replica_offset",
              CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.nextSmallNumber() - 1); }, {}, false)},
             {"parallel_replicas_count",
              CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.nextSmallNumber() - 1); }, {}, false)},
             {"remote_filesystem_read_method",
              CHSetting([](RandomGenerator & rg, FuzzConfig &) { return rg.nextBool() ? "'read'" : "'threadpool'"; }, {}, false)},
             {"wait_for_async_insert", trueOrFalseSettingNoOracle}}); /// breaks table dump oracle
        nonzero_rows_values.emplace_back("max_distributed_connections");
        max_block_sizes.insert(
            max_block_sizes.end(),
            {/*"max_analyze_depth",
             "max_ast_depth",
             "max_ast_elements",*/
             "max_autoincrement_series",
             /// "max_backup_bandwidth",
             /// "max_distributed_depth",
             "max_download_threads",
             /// "max_expanded_ast_elements",
             "max_fetch_partition_retries_count",
             "max_http_get_redirects",
             /*"max_network_bandwidth",
             "max_network_bandwidth_for_all_users",
             "max_network_bandwidth_for_user",
             "max_parser_backtracks",
             "max_parser_depth",
             "max_partitions_to_read",*/
             "max_recursive_cte_evaluation_depth",
             "max_sessions_for_user",
             "max_streams_for_merge_tree_reading",
             "max_streams_multiplier_for_merge_tables"/*,
             "max_subquery_depth"*/});
        max_bytes_values.insert(
            max_bytes_values.end(),
            {/*"max_bytes_in_distinct",
             "max_bytes_in_join",
             "max_bytes_in_set",
             "max_bytes_to_read",
             "max_bytes_to_read_leaf",
             "max_bytes_to_sort",
             "max_bytes_to_transfer",
             "max_execution_speed_bytes",*/
             "max_hyperscan_regexp_length",
             "max_hyperscan_regexp_total_length",
             /*"max_network_bytes",
             "max_query_size",
             "max_result_bytes",*/
             "max_size_to_preallocate_for_aggregation",
             "max_size_to_preallocate_for_joins"/*,
             "min_execution_speed_bytes"*/});
        max_rows_values.insert(
            max_rows_values.end(),
            {"limit",
             "max_concurrent_queries_for_all_users",
             "max_concurrent_queries_for_user",
             "query_plan_max_optimizations_to_apply",
             /*"max_execution_speed",
             "max_result_rows",
             "max_rows_in_distinct",
             "max_rows_in_join",
             "max_rows_in_set",
             "max_rows_in_set_to_optimize_join",
             "max_rows_to_group_by",
             "max_rows_to_read",
             "max_rows_to_read_leaf",
             "max_rows_to_sort",
             "min_execution_speed",*/
             "regexp_max_matches_per_row"});
        /*max_columns_values.insert( too many errors on queries
            max_columns_values.end(), {"max_columns_to_read", "max_temporary_columns", "max_temporary_non_const_columns"});*/
    }

    /// When measuring performance use bigger block sizes
    for (const auto & entry : max_bytes_values)
    {
        performanceSettings.insert({{entry, CHSetting(bytesRange, {"32768", "65536", "1048576", "4194304", "33554432", "'10M'"}, false)}});
        serverSettings.insert(
            {{entry, CHSetting(bytesRange, {"0", "1", "2", "4", "8", "16", "32", "1024", "2048", "4096", "16384"}, false)}});
    }
    for (const auto & entry : nonzero_bytes_values)
    {
        performanceSettings.insert(
            {{entry, CHSetting(bytesRangeNonZero, {"32768", "65536", "1048576", "4194304", "33554432", "'10M'"}, false)}});
        serverSettings.insert(
            {{entry, CHSetting(bytesRangeNonZero, {"1", "2", "4", "8", "16", "32", "1024", "2048", "4096", "16384"}, false)}});
    }
    for (const auto & entry : max_rows_values)
    {
        performanceSettings.insert({{entry, CHSetting(rowsRange, {"0", "512", "1024", "2048", "4096", "16384", "'10M'"}, false)}});
        serverSettings.insert(
            {{entry, CHSetting(rowsRange, {"0", "1", "2", "4", "8", "16", "32", "1024", "2048", "4096", "16384"}, false)}});
    }
    for (const auto & entry : nonzero_rows_values)
    {
        performanceSettings.insert({{entry, CHSetting(rowsRangeNonZero, {"1", "512", "1024", "2048", "4096", "16384", "'10M'"}, false)}});
        serverSettings.insert(
            {{entry, CHSetting(rowsRangeNonZero, {"1", "2", "4", "8", "16", "32", "1024", "2048", "4096", "16384"}, false)}});
    }
    for (const auto & entry : max_bytes_values_no_oracle)
    {
        serverSettings.insert({{entry, CHSetting(bytesRange, {}, false)}});
    }
    for (const auto & entry : nonzero_bytes_values_no_oracle)
    {
        serverSettings.insert({{entry, CHSetting(bytesRangeNonZero, {}, false)}});
    }
    for (const auto & entry : max_rows_values_no_oracle)
    {
        serverSettings.insert({{entry, CHSetting(rowsRange, {}, false)}});
    }
    for (const auto & entry : nonzero_rows_values_no_oracle)
    {
        serverSettings.insert({{entry, CHSetting(rowsRangeNonZero, {}, false)}});
    }
    for (const auto & entry : max_block_sizes)
    {
        performanceSettings.insert({{entry, CHSetting(highRange, {"1024", "2048", "4096", "8192", "16384", "'10M'"}, false)}});
        serverSettings.insert({{entry, CHSetting(highRange, blockSizes, false)}});
    }
    for (const auto & entry : nonzero_block_sizes)
    {
        performanceSettings.insert({{entry, CHSetting(highRangeNonZero, {"1024", "2048", "4096", "8192", "16384"}, false)}});
        serverSettings.insert({{entry, CHSetting(highRangeNonZero, blockSizes, false)}});
    }
    /// `Context::getReadSettings` rejects a bad combination even with `use_reader_executor` disabled: the look-ahead must be
    /// at least the block size and twice the window size. Settings are drawn independently, so every range keeps both
    /// rules against the defaults of the others.
    static constexpr uint64_t reader_executor_max_block_size = UINT32_C(10) * UINT32_C(1024) * UINT32_C(1024);
    static constexpr uint64_t reader_executor_max_window_size = DB::DEFAULT_READER_EXECUTOR_PLAN_LOOK_AHEAD / 2;
    static_assert(reader_executor_max_block_size <= DB::DEFAULT_READER_EXECUTOR_PLAN_LOOK_AHEAD);
    const auto readerExecutorSizeRange = [](const uint64_t min_val, const uint64_t max_val)
    {
        return [min_val, max_val](RandomGenerator & rg, FuzzConfig &)
        { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, min_val, max_val)); };
    };
    const std::unordered_map<String, CHSetting> reader_executor_sizes
        = {{"reader_executor_block_size",
            CHSetting(
                readerExecutorSizeRange(DB::MIN_READER_EXECUTOR_SIZE, reader_executor_max_block_size),
                {"131072", "1048576", "'10M'"},
                false)},
           {"reader_executor_window_size",
            CHSetting(
                readerExecutorSizeRange(DB::MIN_READER_EXECUTOR_SIZE, reader_executor_max_window_size),
                {"131072", "1048576", std::to_string(reader_executor_max_window_size)},
                false)},
           {"reader_executor_plan_look_ahead",
            CHSetting(
                readerExecutorSizeRange(DB::DEFAULT_READER_EXECUTOR_PLAN_LOOK_AHEAD, DB::MAX_READER_EXECUTOR_SIZE),
                {std::to_string(DB::DEFAULT_READER_EXECUTOR_PLAN_LOOK_AHEAD), "31457280", "41943040"},
                false)}};
    performanceSettings.insert(reader_executor_sizes.begin(), reader_executor_sizes.end());
    serverSettings.insert(reader_executor_sizes.begin(), reader_executor_sizes.end());
    for (const auto & entry : max_columns_values)
    {
        chassert(!fc.allow_query_oracles);
        serverSettings.insert({{entry, CHSetting(columnsRange, {}, false)}});
    }

    if (!fc.timezones.empty())
    {
        const auto timeZones = [&](RandomGenerator & rg, FuzzConfig &) { return "'" + rg.pickRandomly(fc.timezones) + "'"; };

        serverSettings.insert({{"session_timezone", CHSetting(timeZones, {}, false)}});
        formatSettings.insert(
            {{"input_format_orc_reader_time_zone_name", CHSetting(timeZones, {}, false)},
             {"output_format_orc_writer_time_zone_name", CHSetting(timeZones, {}, false)}});
    }
    if (fc.enable_fault_injection_settings)
    {
        serverSettings.insert(
            {{"backup_restore_keeper_fault_injection_probability", CHSetting(probRange, {}, false)},
             {"create_replicated_merge_tree_fault_injection_probability", CHSetting(probRange, {}, false)},
             {"enforce_strict_identifier_format", trueOrFalseSettingNoOracle},
             {"input_format_values_interpret_expressions", trueOrFalseSettingNoOracle},
             {"insert_keeper_fault_injection_probability", CHSetting(probRange, {}, false)},
             {"memory_tracker_fault_probability", CHSetting(probRange, {}, false)},
             {"merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability", CHSetting(probRange, {}, false)},
             {"min_free_disk_bytes_to_perform_insert", CHSetting(bytesRange, {}, false)},
             {"min_free_disk_ratio_to_perform_insert", CHSetting(probRange, {}, false)},
             {"min_free_disk_space_for_temporary_data", CHSetting(bytesRange, {}, false)},
             {"postgresql_fault_injection_probability", CHSetting(probRange, {}, false)},
             {"s3queue_keeper_fault_injection_probability", CHSetting(probRange, {}, false)},
             {"unknown_packet_in_send_data",
              CHSetting(
                  [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.1, 0.1, 0, 16384)); },
                  {},
                  false)}});
    }
    if (fc.enable_time_settings)
    {
        /// Connection / wait / poll timeouts. Fuzzed with bounded generators since
        /// extreme values would stall retry paths for hours rather than exercise new code.

        /// Sometimes use a very short timeout, to cancel operations midway. Only `Seconds` settings accept fractions.
        static const DB::Strings shortSeconds = {"0.01", "0.05", "0.1", "0.5", "1"};

        /// Bounded timeout in seconds — for connect/wait/lock-acquire-style settings.
        /// Capped so that retry paths multiplied by these values cannot stall fuzzing for hours.
        const auto timeoutSecondsRange = [](RandomGenerator & rg, FuzzConfig &)
        {
            return rg.nextMediumNumber() < 11 ? rg.pickRandomly(shortSeconds)
                                              : std::to_string(rg.thresholdGenerator<uint64_t>(0.3, 0.3, 0, 30));
        };
        /// Bounded timeout in milliseconds — for poll intervals and ms-based connect/wait timeouts.
        /// Capped at low minutes so polls stay short and retries don't compound into hour-scale waits.
        const auto timeoutMillisRange = [](RandomGenerator & rg, FuzzConfig &)
        {
            return std::to_string(
                rg.nextMediumNumber() < 11 ? rg.randomInt<uint64_t>(1, 500) : rg.thresholdGenerator<uint64_t>(0.3, 0.3, 0, 60000));
        };
        /// Query execution time limits. Mostly >= 3s, so most queries don't fail with TIMEOUT_EXCEEDED.
        const auto executionTimeRange = [](RandomGenerator & rg, FuzzConfig &)
        {
            return rg.nextMediumNumber() < 11 ? rg.pickRandomly(shortSeconds)
                                              : std::to_string(rg.thresholdGenerator<uint64_t>(0.3, 0.3, 3, 3600));
        };

        serverSettings.insert(
            {{"arrow_flight_request_timeout_sec",
              CHSetting(
                  [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.3, 0.3, 0, 30)); },
                  {},
                  false)},
             {"async_insert_busy_timeout_min_ms", CHSetting(timeoutMillisRange, {}, false)},
             {"async_insert_poll_timeout_ms", CHSetting(timeoutMillisRange, {}, false)},
             {"connect_timeout", CHSetting(timeoutSecondsRange, {}, false)},
             {"connect_timeout_with_failover_ms", CHSetting(timeoutMillisRange, {}, false)},
             {"connect_timeout_with_failover_secure_ms", CHSetting(timeoutMillisRange, {}, false)},
             {"connection_pool_max_wait_ms", CHSetting(timeoutMillisRange, {}, false)},
             {"distributed_plan_workers_provisioning_timeout_ms", CHSetting(timeoutMillisRange, {}, false)},
             {"distributed_replica_error_half_life", CHSetting(timeoutSecondsRange, {}, false)},
             {"filesystem_cache_wait_for_concurrent_download_timeout_milliseconds", CHSetting(timeoutMillisRange, {}, false)},
             {"format_avro_schema_registry_retry_initial_backoff_ms",
              CHSetting(
                  [](RandomGenerator & rg, FuzzConfig &)
                  {
                      const std::vector<uint32_t> choices{1, 10, 100, 1000};
                      return std::to_string(rg.pickRandomly(choices));
                  },
                  {},
                  false)},
             {"handshake_timeout_ms", CHSetting(timeoutMillisRange, {}, false)},
             {"hedged_connection_timeout_ms", CHSetting(timeoutMillisRange, {}, false)},
             {"http_connection_timeout", CHSetting(timeoutSecondsRange, {}, false)},
             {"http_headers_read_timeout", CHSetting(timeoutSecondsRange, {}, false)},
             {"http_receive_timeout", CHSetting(timeoutSecondsRange, {}, false)},
             {"http_send_timeout", CHSetting(timeoutSecondsRange, {}, false)},
             {"iceberg_expire_default_max_ref_age_ms",
              CHSetting(
                  [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.3, 0.3, 0, 300000)); },
                  {},
                  false)},
             {"iceberg_expire_default_max_snapshot_age_ms",
              CHSetting(
                  [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.3, 0.3, 0, 300000)); },
                  {},
                  false)},
             {"iceberg_metadata_staleness_ms",
              CHSetting(
                  [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.3, 0.3, 0, 60000)); },
                  {},
                  false)},
             {"iceberg_orphan_files_min_retention_seconds",
              CHSetting(
                  [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.3, 0.3, 0, 600)); },
                  {},
                  false)},
             {"iceberg_orphan_files_older_than_seconds",
              CHSetting(
                  [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.3, 0.3, 0, 600)); },
                  {},
                  false)},
             {"ignore_cold_parts_seconds",
              CHSetting(
                  [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 60)); },
                  {},
                  false)},
             {"get_zookeeper_lock_acquire_timeout_ms", CHSetting(timeoutMillisRange, {}, false)},
             {"insert_quorum_timeout", CHSetting(timeoutMillisRange, {}, false)},
             {"kafka_max_wait_ms", CHSetting(timeoutMillisRange, {}, false)},
             {"lock_acquire_timeout", CHSetting(timeoutSecondsRange, {}, false)},
             {"log_queries_min_query_duration_ms", CHSetting(timeoutMillisRange, {}, false)},
             {"low_priority_query_wait_time_ms", CHSetting(timeoutMillisRange, {}, false)},
             {"max_estimated_execution_time", CHSetting(executionTimeRange, {}, false)},
             {"max_execution_time", CHSetting(executionTimeRange, {}, false)},
             {"max_execution_time_leaf", CHSetting(executionTimeRange, {}, false)},
             {"parallel_replicas_connect_timeout_ms", CHSetting(timeoutMillisRange, {}, false)},
             {"query_cache_min_query_duration", CHSetting(timeoutMillisRange, {}, false)},
             {"query_cache_ttl", CHSetting(timeoutSecondsRange, {}, false)},
             {"queue_max_wait_ms", CHSetting(timeoutMillisRange, {}, false)},
             {"rabbitmq_max_wait_ms", CHSetting(timeoutMillisRange, {}, false)},
             {"read_backoff_min_interval_between_events_ms", CHSetting(timeoutMillisRange, {}, false)},
             {"read_backoff_min_latency_ms", CHSetting(timeoutMillisRange, {}, false)},
             {"receive_data_timeout_ms", CHSetting(timeoutMillisRange, {}, false)},
             {"receive_timeout", CHSetting(timeoutSecondsRange, {}, false)},
             {"send_timeout", CHSetting(timeoutSecondsRange, {}, false)},
             {"storage_system_stack_trace_pipe_read_timeout_ms", CHSetting(timeoutMillisRange, {}, false)},
             {"stream_flush_interval_ms", CHSetting(timeoutMillisRange, {}, false)},
             {"stream_poll_timeout_ms", CHSetting(timeoutMillisRange, {}, false)},
             {"tcp_keep_alive_timeout", CHSetting(timeoutSecondsRange, {}, false)},
             {"timeout_before_checking_execution_speed", CHSetting(timeoutSecondsRange, {}, false)},
             {"wait_for_async_insert_timeout", CHSetting(timeoutSecondsRange, {}, false)}});
    }
    if (fc.enable_force_settings)
    {
        serverSettings.insert(
            {{"force_aggregation_in_order", trueOrFalseSettingNoOracle},
             {"force_data_skipping_indexes",
              CHSetting([](RandomGenerator & rg, FuzzConfig &) { return settingCombinations(rg, {"i0", "i1", "i2"}); }, {}, false)},
             {"force_data_skipping_indices",
              CHSetting([](RandomGenerator & rg, FuzzConfig &) { return settingCombinations(rg, {"i0", "i1", "i2"}); }, {}, false)},
             {"force_grouping_standard_compatibility", trueOrFalseSettingNoOracle},
             {"force_index_by_date", trueOrFalseSettingNoOracle},
             {"force_optimize_projection", trueOrFalseSettingNoOracle},
             {"force_optimize_skip_unused_shards", CHSetting(zeroOneTwo, {}, false)},
             {"force_optimize_skip_unused_shards_nesting", CHSetting(zeroOneTwo, {}, false)},
             {"force_primary_key", trueOrFalseSettingNoOracle},
             {"force_remove_data_recursively_on_drop", trueOrFalseSettingNoOracle}});
    }
    if (fc.enable_overflow_settings)
    {
        static const auto overflowSetting = CHSetting(
            [](RandomGenerator & rg, FuzzConfig &)
            {
                static const DB::Strings choices = {"'throw'", "'break'"};
                return rg.pickRandomly(choices);
            },
            {},
            false);

        /// Only group_by_overflow_mode is typed OverflowModeGroupBy, which also accepts 'any';
        /// the other overflow settings are plain OverflowMode (throw/break) and reject 'any'.
        static const auto groupByOverflowSetting = CHSetting(
            [](RandomGenerator & rg, FuzzConfig &)
            {
                static const DB::Strings choices = {"'throw'", "'break'", "'any'"};
                return rg.pickRandomly(choices);
            },
            {},
            false);

        serverSettings.insert(
            {{"distinct_overflow_mode", overflowSetting},
             {"group_by_overflow_mode", groupByOverflowSetting},
             {"join_overflow_mode", overflowSetting},
             {"read_overflow_mode", overflowSetting},
             {"read_overflow_mode_leaf", overflowSetting},
             {"result_overflow_mode", overflowSetting},
             {"set_overflow_mode", overflowSetting},
             {"sort_overflow_mode", overflowSetting},
             {"timeout_overflow_mode", overflowSetting},
             {"timeout_overflow_mode_leaf", overflowSetting},
             {"transfer_overflow_mode", overflowSetting}});
    }
    if (fc.enable_compatibility_settings)
    {
        serverSettings.insert(
            {{"compatibility",
              CHSetting(
                  [&](RandomGenerator & rg, FuzzConfig &)
                  {
                      /// The first release with the analyzer enabled
                      const uint32_t minYear = 24;
                      const uint32_t minMonth = 3;
                      const std::chrono::year_month_day ymd{std::chrono::floor<std::chrono::days>(std::chrono::system_clock::now())};
                      const uint32_t currentYear
                          = std::max<uint32_t>(minYear, static_cast<uint32_t>(static_cast<int>(ymd.year()) % 100)); /// YY
                      const uint32_t currentMonth = static_cast<uint32_t>(ymd.month()); /// 1–12

                      /// Map (year, month) to a linear month index
                      const uint32_t startIndex = minYear * 12 + (minMonth - 1); /// 24.3
                      const uint32_t total = (currentYear * 12 + (currentMonth - 1)) - startIndex + 1;
                      const uint32_t randomIndex = startIndex + rg.randomInt<uint32_t>(0, total - 1);
                      /// Convert back from linear month index to (year, month)
                      return fmt::format("'{}.{}'", randomIndex / 12, (randomIndex % 12) + 1);
                  },
                  {},
                  false)}});
    }
    if (fc.enable_memory_settings)
    {
        static const auto memorySetting = CHSetting(
            [](RandomGenerator & rg, FuzzConfig &)
            {
                return std::to_string(rg.thresholdGenerator<uint64_t>(
                    0.2, 0.2, UINT32_C(10) * UINT32_C(1024) * UINT32_C(1024), UINT32_C(100) * UINT32_C(1024) * UINT32_C(1024)));
            },
            {"'10M'", "'20M'", "'50M'", "'100M'"},
            false);

        serverSettings.insert(
            {{"filesystem_prefetch_max_memory_usage", memorySetting},
             {"max_memory_usage", memorySetting},
             {"max_memory_usage_for_user", memorySetting},
             {"max_server_memory_usage", memorySetting}});
    }
    if (fc.enable_sync_settings)
    {
        serverSettings.insert(
            {{"alter_sync", CHSetting(zeroToThree, {}, false)},
             {"lightweight_deletes_sync", CHSetting(zeroToThree, {}, false)},
             {"mutations_sync", CHSetting(zeroToThree, {}, false)}});
    }

    /// Set hot settings
    for (const auto & entry : fc.hot_settings)
    {
        if (!serverSettings.contains(entry))
        {
            throw DB::Exception(DB::ErrorCodes::BUZZHOUSE, "Unknown server setting: {}", entry);
        }
        const auto & next = serverSettings.at(entry);
        if (next.oracle_values.empty())
        {
            throw DB::Exception(DB::ErrorCodes::BUZZHOUSE, "Server setting {} can't be set as hot", entry);
        }
        hotSettings.insert({entry, next});
    }
    for (const auto & [key, value] : serverSettings)
    {
        if (!value.oracle_values.empty())
        {
            queryOracleSettings.insert({{key, value}});
        }
    }

    /// Format settings are to be used by the dump oracle when not looking for correctness
    for (const auto & setting : serverSettings)
    {
        formatSettings.insert(setting);
    }
    formatSettings.insert(
        {{"input_format_detect_utf_bom", trueOrFalseSettingNoOracle},
         {"input_format_utf_replace_invalid_sequences", trueOrFalseSettingNoOracle},
         {"output_format_write_utf8_bom", trueOrFalseSettingNoOracle},
         {"bool_false_representation", CHSetting(nastyStrings, {}, false)},
         {"bool_true_representation", CHSetting(nastyStrings, {}, false)},
         {"format_avro_schema_registry_max_retries",
          CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(0, 10)); }, {}, false)},
         {"format_binary_max_array_size", CHSetting(rowsRange, {}, false)},
         {"format_binary_max_object_size", CHSetting(bytesRange, {}, false)},
         {"format_binary_max_string_size", CHSetting(rowsRange, {}, false)},
         {"format_capn_proto_enum_comparising_mode",
          CHSetting(
              [](RandomGenerator & rg, FuzzConfig &)
              {
                  static const DB::Strings choices = {"'by_names'", "'by_names_case_insensitive'", "'by_values'"};
                  return rg.pickRandomly(choices);
              },
              {},
              false)},
         {"format_capn_proto_max_message_size", CHSetting(bytesRange, {}, false)},
         {"date_time_input_format",
          CHSetting(
              [](RandomGenerator & rg, FuzzConfig &)
              {
                  static const DB::Strings choices = {"'basic'", "'best_effort'", "'best_effort_us'"};
                  return rg.pickRandomly(choices);
              },
              {},
              false)},
         {"format_csv_allow_double_quotes", trueOrFalseSettingNoOracle},
         {"format_csv_allow_single_quotes", trueOrFalseSettingNoOracle},
         {"format_csv_delimiter", CHSetting(nastyStrings, {}, false)},
         {"format_csv_null_representation", CHSetting(nastyStrings, {}, false)},
         {"format_custom_escaping_rule",
          CHSetting(
              [](RandomGenerator & rg, FuzzConfig &)
              {
                  static const DB::Strings choices = {"'None'", "'Escaped'", "'Quoted'", "'CSV'", "'JSON'", "'XML'", "'Raw'"};
                  return rg.pickRandomly(choices);
              },
              {},
              false)},
         {"format_custom_field_delimiter", CHSetting(nastyStrings, {}, false)},
         {"format_custom_row_before_delimiter", CHSetting(nastyStrings, {}, false)},
         {"format_custom_row_after_delimiter", CHSetting(nastyStrings, {}, false)},
         {"format_custom_row_between_delimiter", CHSetting(nastyStrings, {}, false)},
         {"format_custom_result_before_delimiter", CHSetting(nastyStrings, {}, false)},
         {"format_custom_result_after_delimiter", CHSetting(nastyStrings, {}, false)},
         {"format_hive_text_rows_delimiter", CHSetting(nastyStrings, {}, false)},
         {"format_tsv_null_representation", CHSetting(nastyStrings, {}, false)},
         {"input_format_binary_decode_types_in_binary_format", trueOrFalseSettingNoOracle},
         {"input_format_binary_max_type_complexity", CHSetting(rowsRange, {}, false)},
         {"input_format_connection_handling", trueOrFalseSettingNoOracle},
         {"input_format_csv_arrays_as_nested_csv", trueOrFalseSettingNoOracle},
         {"input_format_csv_detect_header", trueOrFalseSettingNoOracle},
         {"input_format_csv_empty_as_default", trueOrFalseSettingNoOracle},
         {"input_format_csv_enum_as_number", trueOrFalseSettingNoOracle},
         {"input_format_csv_missing_nullable_as_empty_string", trueOrFalseSettingNoOracle},
         {"input_format_csv_skip_first_lines", CHSetting(rowsRange, {}, false)},
         {"input_format_custom_detect_header", trueOrFalseSettingNoOracle},
         {"input_format_excel_header",
          CHSetting(
              [](RandomGenerator & rg, FuzzConfig &)
              {
                  static const DB::Strings choices = {"0", "1", "'auto'"};
                  return rg.pickRandomly(choices);
              },
              {},
              false)},
         {"input_format_excel_range",
          CHSetting(
              [](RandomGenerator & rg, FuzzConfig &)
              {
                  static const DB::Strings choices = {"''", "'A1'", "'B2'", "'B2:D10'", "'B2:D'", "'A:C'", "'3:10'", "'XFD1048576'"};
                  return rg.pickRandomly(choices);
              },
              {},
              false)},
         {"input_format_excel_sheet",
          CHSetting(
              [](RandomGenerator & rg, FuzzConfig &)
              {
                  static const DB::Strings choices = {"''", "'Sheet1'", "'Sheet1 (2)'", "'1'", "'2'", "'0'", "'t0'"};
                  return rg.pickRandomly(choices);
              },
              {},
              false)},
         {"input_format_excel_skip_empty_rows", trueOrFalseSettingNoOracle},
         {"input_format_json_empty_as_default", trueOrFalseSettingNoOracle},
         {"input_format_json_infer_array_of_dynamic_from_array_of_different_types", trueOrFalseSettingNoOracle},
         {"input_format_json_map_as_array_of_tuples", trueOrFalseSettingNoOracle},
         {"input_format_json_max_depth", CHSetting(rowsRange, {}, false)},
         {"input_format_max_rows_to_read_for_schema_inference", CHSetting(rowsRange, {}, false)},
         {"input_format_max_bytes_to_read_for_schema_inference", CHSetting(bytesRange, {}, false)},
         {"input_format_msgpack_number_of_columns",
          CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(0, 20)); }, {}, false)},
         /// {"input_format_native_decode_types_in_binary_format", trueOrFalseSettingNoOracle}, may block the client
         {"input_format_orc_row_batch_size", CHSetting(rowsRange, {}, false)},
         {"input_format_tsv_crlf_end_of_line", trueOrFalseSettingNoOracle},
         {"input_format_tsv_detect_header", trueOrFalseSettingNoOracle},
         {"input_format_tsv_empty_as_default", trueOrFalseSettingNoOracle},
         {"input_format_tsv_skip_first_lines", CHSetting(rowsRange, {}, false)},
         {"input_format_with_names_use_header", trueOrFalseSettingNoOracle},
         {"input_format_with_types_use_header", trueOrFalseSettingNoOracle},
         {"low_cardinality_allow_in_native_format", trueOrFalseSettingNoOracle},
         {"output_format_avro_confluent_subject", CHSetting(nastyStrings, {}, false)},
         {"output_format_avro_rows_in_file", CHSetting(rowsRangeNonZero, {}, false)},
         {"output_format_arrow_date_as_uint16", trueOrFalseSettingNoOracle},
         {"output_format_orc_dictionary_key_size_threshold",
          CHSetting(
              [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<double>(0.2, 0.2, 0.0, 1.0)); },
              {},
              false)},
         {"output_format_always_write_decimal_point_in_float_and_decimal", trueOrFalseSettingNoOracle},
         {"output_format_binary_encode_types_in_binary_format", trueOrFalseSettingNoOracle},
         {"output_format_csv_crlf_end_of_line", trueOrFalseSettingNoOracle},
         {"output_format_float_precision",
          CHSetting(
              [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.3, 0.3, 0, 20)); },
              {},
              false)},
         {"output_format_json_map_as_array_of_tuples", trueOrFalseSettingNoOracle},
         {"output_format_msgpack_uuid_representation",
          CHSetting(
              [](RandomGenerator & rg, FuzzConfig &)
              {
                  static const DB::Strings choices = {"'ext'", "'str'", "'bin'"};
                  return rg.pickRandomly(choices);
              },
              {},
              false)},
         /// {"output_format_native_encode_types_in_binary_format", trueOrFalseSettingNoOracle}, may block the client
         {"output_format_orc_row_index_stride", CHSetting(rowsRange, {}, false)},
         {"output_format_parquet_use_alp_encoding", trueOrFalseSettingNoOracle},
         {"output_format_parquet_use_data_page_v2", trueOrFalseSettingNoOracle},
         {"output_format_parquet_write_checksums", trueOrFalseSettingNoOracle},
         {"output_format_trim_fixed_string", trueOrFalseSettingNoOracle},
         {"output_format_tsv_crlf_end_of_line", trueOrFalseSettingNoOracle},
         {"output_format_values_escape_quote_with_quote", trueOrFalseSettingNoOracle},
         {"output_format_xlsx_sheet_name",
          CHSetting(
              [](RandomGenerator & rg, FuzzConfig &)
              {
                  static const DB::Strings choices = {"'Sheet1'", "'t0'", "'1'", "''", "'a/b'", "'[x]'"};
                  return rg.pickRandomly(choices);
              },
              {},
              false)},
         {"output_format_xlsx_write_header", trueOrFalseSettingNoOracle}});

    /// Remove disallowed settings
    for (const auto & entry : fc.disallowed_settings)
    {
        hotSettings.erase(entry);
        serverSettings.erase(entry);
        performanceSettings.erase(entry);
        queryOracleSettings.erase(entry);
        formatSettings.erase(entry);
    }
    if (serverSettings.empty() || performanceSettings.empty() || queryOracleSettings.empty() || formatSettings.empty())
    {
        throw DB::Exception(DB::ErrorCodes::BUZZHOUSE, "Settings map can't be empty");
    }
}

std::unique_ptr<SQLType> size_tp, null_tp, string_tp, uint8_tp;

std::vector<SystemTable> systemTables;

void loadSystemTables(FuzzConfig & fc)
{
    size_tp = std::make_unique<IntType>(64, true);
    null_tp = std::make_unique<BoolType>();
    string_tp = std::make_unique<StringType>(1);
    uint8_tp = std::make_unique<IntType>(8, false);

    fc.loadSystemTables(systemTables);
}

}
