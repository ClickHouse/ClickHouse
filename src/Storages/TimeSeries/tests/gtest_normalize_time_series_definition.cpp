#include <Storages/TimeSeries/normalizeTimeSeriesDefinitionImpl.h>

#include <Common/Exception.h>
#include <Common/tests/gtest_global_register.h>
#include <Core/Defines.h>
#include <Core/Settings.h>
#include <Core/SettingsEnums.h>
#include <DataTypes/DataTypeFactory.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/Prometheus/TimeSeriesVersion.h>
#include <Parsers/parseQuery.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/MergeTree/MergeTreeSettings.h>

#include <gtest/gtest.h>

#include <algorithm>
#include <functional>
#include <utility>
#include <vector>

using namespace DB;

namespace DB::Setting
{
    extern const SettingsDefaultTableEngine default_table_engine;
}

namespace DB::MergeTreeSetting
{
    extern const MergeTreeSettingsBool min_age_to_force_merge_on_partition_only;
    extern const MergeTreeSettingsUInt64 min_age_to_force_merge_seconds;
}

namespace DB::ErrorCodes
{
    extern const int BAD_TYPE_OF_FIELD;
    extern const int INCORRECT_QUERY;
    extern const int INVALID_SETTING_VALUE;
    extern const int THERE_IS_NO_COLUMN;
}

namespace
{
    boost::intrusive_ptr<ASTCreateQuery> parseCreateQuery(const String & query)
    {
        ParserCreateQuery parser;
        ASTPtr ast = parseQuery(parser, query, /* max_query_size = */ 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
        return boost::intrusive_ptr<ASTCreateQuery>(&ast->as<ASTCreateQuery &>());
    }

    ASTPtr parseExpression(const String & expression)
    {
        ParserExpression parser;
        return parseQuery(parser, expression, /* max_query_size = */ 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
    }

    ColumnDescription makeColumn(const String & name, const String & type, const String & default_expression = {})
    {
        ColumnDescription column{name, DataTypeFactory::instance().get(type)};
        if (!default_expression.empty())
        {
            column.default_desc.kind = ColumnDefaultKind::Default;
            column.default_desc.expression = parseExpression(default_expression);
        }
        return column;
    }

    ColumnsDescription makeColumns(const std::vector<ColumnDescription> & columns)
    {
        ColumnsDescription result;
        for (const auto & column : columns)
            result.add(column);
        return result;
    }

    /// Normalizes the definition of a new table and returns the normalized definition as text.
    String normalizeNewTable(const String & query, NormalizeTimeSeriesDefinitionParams params = {})
    {
        static const Settings default_query_settings;
        if (!params.query_settings)
            params.query_settings = &default_query_settings;
        auto create_query = parseCreateQuery(query);
        normalizeTimeSeriesDefinitionImpl(*create_query, params);
        return create_query->formatWithSecretsOneLine();
    }

    /// Normalizes the definition of a new table with the specified query-level settings and returns the normalized definition as text.
    String normalizeNewTableWithSettings(const String & query, const Settings & query_settings)
    {
        NormalizeTimeSeriesDefinitionParams params;
        params.query_settings = &query_settings;
        return normalizeNewTable(query, params);
    }

    /// Normalizes the definition of a new table with the clause `AS <old_table>` and returns the normalized definition as text.
    /// `old_table_definition` is the stored definition of the old table, i.e. what the database catalog keeps for it.
    String normalizeNewTableAs(const String & query, const String & old_table_definition, NormalizeTimeSeriesDefinitionParams params = {})
    {
        params.as_create_query = parseCreateQuery(old_table_definition);
        return normalizeNewTable(query, params);
    }

    /// Normalizes the stored definition of an existing table (as on ATTACH) and returns the normalized definition as text.
    String normalizeExistingTable(const String & query)
    {
        auto create_query = parseCreateQuery(query);
        NormalizeTimeSeriesDefinitionParams params;
        params.mode = LoadingStrictnessLevel::ATTACH;
        normalizeTimeSeriesDefinitionImpl(*create_query, params);
        return create_query->formatWithSecretsOneLine();
    }

    /// Extracts the outer columns from a normalized definition, e.g. "`metric_name` String, `tags` Map(String, String), ...".
    String extractOuterColumns(const String & definition)
    {
        String prefix = " (";
        String suffix = ") ENGINE = TimeSeries";
        size_t start = definition.find(prefix);
        size_t end = definition.find(suffix);
        if ((start == String::npos) || (end == String::npos) || (end < start))
            return "";
        start += prefix.size();
        return definition.substr(start, end - start);
    }

    /// Extracts the inner columns of a target from a normalized definition, e.g. `extractInnerColumns(definition, "TAGS")`.
    String extractInnerColumns(const String & definition, const String & target)
    {
        String prefix = target + " INNER COLUMNS (";
        String suffix = ") " + target + " INNER ENGINE";
        size_t start = definition.find(prefix);
        if (start == String::npos)
            return "";
        start += prefix.size();
        size_t end = definition.find(suffix, start);
        if (end == String::npos)
            return "";
        return definition.substr(start, end - start);
    }

    /// Extracts the inner engine of a target from a normalized definition, e.g. `extractInnerEngine(definition, "TAGS")`.
    /// The engine of a target is followed by the clause of the next target or by the end of the definition.
    String extractInnerEngine(const String & definition, const String & target)
    {
        static const std::vector<String> target_clauses
            = {" SAMPLES INNER ", " RECENT SAMPLES INNER ", " TAGS INNER ", " TIME RANGES INNER ", " METRIC FAMILIES INNER ", " METRICS INNER "};

        String prefix = target + " INNER ENGINE = ";
        size_t start = definition.find(prefix);
        if (start == String::npos)
            return "";
        start += prefix.size();

        size_t end = definition.size();
        for (const auto & clause : target_clauses)
            end = std::min(end, definition.find(clause, start));
        return definition.substr(start, end - start);
    }

    int getExceptionCode(const std::function<void()> & function)
    {
        try
        {
            function();
        }
        catch (const Exception & e)
        {
            return e.code();
        }
        return 0;
    }

    String getExceptionMessage(const std::function<void()> & function)
    {
        try
        {
            function();
        }
        catch (const Exception & e)
        {
            return e.message();
        }
        return "";
    }

    /// The generated columns and engines of the inner tables of a table of the latest version with the default settings.
    /// These constants are for the latest version only. Constants related to an earlier version must be added
    /// to the tests dedicated to that version, not here.
    const String DEFAULT_ID_TYPE = "Tuple(UInt64, UUID)";
    const String DEFAULT_ID_GENERATOR = "tuple(sipHash64(metric_name), reinterpretAsUUID(sipHash128(tags)))";
    const String DEFAULT_SAMPLES_TYPE = "SimpleAggregateFunction(timeSeriesGroupArray, Array(Tuple(timestamp DateTime64(3), value Float64)))";

    /// The array of histogram samples for the specified type of `timestamp`: the type of the outer `histograms` column.
    String histogramsArrayType(const String & timestamp_type)
    {
        return "Array(Tuple(timestamp " + timestamp_type
            + ", is_float Bool, counter_reset_hint Enum8('unknown' = 0, 'reset' = 1, 'not_reset' = 2, 'gauge' = 3), schema Int8, zero_threshold Float64, "
            "sum Float64, count_int Int64, zero_count_int Int64, "
            "count_float Float64, zero_count_float Float64, positive_int Array(Tuple(index Int32, count Int64)), "
            "negative_int Array(Tuple(index Int32, count Int64)), positive_float Array(Tuple(index Int32, count Float64)), "
            "negative_float Array(Tuple(index Int32, count Float64)), custom_values Array(Float64)))";
    }

    /// The type of the generated `histograms` column of the samples tables for the specified type of `timestamp`.
    String histogramsInnerType(const String & timestamp_type)
    {
        return "SimpleAggregateFunction(timeSeriesGroupArray, " + histogramsArrayType(timestamp_type) + ")";
    }

    const String DEFAULT_HISTOGRAMS_TYPE = histogramsInnerType("DateTime64(3)");
    /// The codecs declared for the subcolumns of the generated `histograms` column, after the codecs of `samples`.
    const String DEFAULT_HISTOGRAMS_CODECS = ", CODEC `histograms.timestamp` (Delta, T64, ZSTD(3)), CODEC `histograms.is_float` (ZSTD(3)), "
        "CODEC `histograms.counter_reset_hint` (ZSTD(3)), CODEC `histograms.schema` (ZSTD(3)), CODEC `histograms.zero_threshold` (ZSTD(3)), "
        "CODEC `histograms.sum` (ZSTD(3)), CODEC `histograms.count_int` (T64, ZSTD(3)), CODEC `histograms.zero_count_int` (T64, ZSTD(3)), "
        "CODEC `histograms.count_float` (ZSTD(3)), CODEC `histograms.zero_count_float` (ZSTD(3)), "
        "CODEC `histograms.positive_int.index` (Delta, ZSTD(3)), CODEC `histograms.positive_int.count` (T64, ZSTD(3)), "
        "CODEC `histograms.negative_int.index` (Delta, ZSTD(3)), CODEC `histograms.negative_int.count` (T64, ZSTD(3)), "
        "CODEC `histograms.positive_float.index` (Delta, ZSTD(3)), CODEC `histograms.positive_float.count` (ZSTD(3)), "
        "CODEC `histograms.negative_float.index` (Delta, ZSTD(3)), CODEC `histograms.negative_float.count` (ZSTD(3)), "
        "CODEC `histograms.custom_values` (ZSTD(3))";
    /// The codecs declared for the elements of the generated `samples` column; the declarations follow the columns in the column list.
    const String DEFAULT_SAMPLES_CODECS = ", CODEC `samples.timestamp` (Delta, T64, ZSTD(3)), CODEC `samples.value` (ALP, ZSTD(4))";
    /// The codec of the generated `bucket`, `min_time` and `max_time` columns: the same as for the timestamps.
    const String DEFAULT_TIMESTAMP_CODEC = " CODEC(Delta, T64, ZSTD(3))";
    const String DEFAULT_SAMPLES_COLUMNS = "`id` " + DEFAULT_ID_TYPE + ", `samples` " + DEFAULT_SAMPLES_TYPE + ", `histograms` " + DEFAULT_HISTOGRAMS_TYPE
        + ", `bucket` DateTime64(3)" + DEFAULT_TIMESTAMP_CODEC
        + ", `min_time` SimpleAggregateFunction(min, DateTime64(3))" + DEFAULT_TIMESTAMP_CODEC
        + ", `max_time` SimpleAggregateFunction(max, DateTime64(3))" + DEFAULT_TIMESTAMP_CODEC + DEFAULT_SAMPLES_CODECS + DEFAULT_HISTOGRAMS_CODECS;
    const String DEFAULT_SAMPLES_MERGE_TREE_SETTINGS = ", merge_selector_base = 10, min_parts_to_merge_at_once = 5, "
        "min_partition_age_to_force_merge_seconds = 3600, use_primary_key_cache = 1, use_const_adaptive_granularity = 1";
    const String DEFAULT_RECENT_SAMPLES_MERGE_TREE_SETTINGS = ", min_parts_to_merge_at_once = 5, "
        "min_partition_age_to_force_merge_seconds = 900, use_primary_key_cache = 1, prewarm_primary_key_cache = 1";
    const String DEFAULT_TAGS_MERGE_TREE_SETTINGS = ", prewarm_mark_cache = 1, min_partition_age_to_force_merge_seconds = 1800";

    const String DEFAULT_SAMPLES_ENGINE = "AggregatingMergeTree PARTITION BY toYYYYMM(toDateTime64(bucket, 0, 'UTC') - 1) ORDER BY (id, bucket) "
        "SETTINGS index_granularity = 256, index_granularity_bytes = 262144" + DEFAULT_SAMPLES_MERGE_TREE_SETTINGS;
    const String DEFAULT_RECENT_SAMPLES_ENGINE = "AggregatingMergeTree PARTITION BY toStartOfInterval(toDateTime(bucket, 'UTC') - 1, toIntervalHour(5)) ORDER BY (id, bucket) "
        "TTL toDateTime(bucket) + toIntervalSecond(345600) SETTINGS index_granularity = 256, index_granularity_bytes = 131072, ttl_only_drop_parts = 1" + DEFAULT_RECENT_SAMPLES_MERGE_TREE_SETTINGS;

    const String DEFAULT_TAGS_INDEX = ", INDEX tags_idx tags TYPE text(tokenizer = 'keyValuePairs') GRANULARITY 100000000";
    const String DEFAULT_TAGS_COLUMNS = "`id` " + DEFAULT_ID_TYPE + " DEFAULT " + DEFAULT_ID_GENERATOR
        + ", `metric_name` LowCardinality(String), `tags` Map(LowCardinality(String), String), `bucket` DateTime64(3)" + DEFAULT_TAGS_INDEX;
    const String DEFAULT_TAGS_ENGINE = "ReplacingMergeTree PARTITION BY toYYYYMM(toDateTime64(bucket, 0, 'UTC') - 1) PRIMARY KEY (bucket, metric_name) "
        "ORDER BY (bucket, metric_name, id) SETTINGS index_granularity = 8192" + DEFAULT_TAGS_MERGE_TREE_SETTINGS;
    const String DEFAULT_METRIC_FAMILIES_COLUMNS = "`metric_family` String, `type` LowCardinality(String), `unit` LowCardinality(String), `help` String";
    const String DEFAULT_METRIC_FAMILIES_ENGINE = "ReplacingMergeTree ORDER BY metric_family";


    /// The `version` setting as written in a normalized definition.
    String versionSetting(UInt64 version)
    {
        return "version = " + std::to_string(version);
    }

    const String latest_version_setting = versionSetting(TimeSeriesVersion::LATEST);

    /// The generated outer column `histograms` for the specified type of `timestamp`.
    String histogramsOuterColumn(const String & timestamp_type)
    {
        return "`histograms` " + histogramsArrayType(timestamp_type);
    }
}


class NormalizeTimeSeriesDefinitionTest : public ::testing::Test
{
protected:
    void SetUp() override
    {
        /// The types of the `min_time` and `max_time` columns of the time ranges table are `SimpleAggregateFunction(min|max, ...)`.
        tryRegisterAggregateFunctions();
    }
};


TEST_F(NormalizeTimeSeriesDefinitionTest, DefaultDefinition)
{
    auto definition = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries");

    EXPECT_TRUE(definition.contains("`samples` Array(Tuple(DateTime64(3), Float64))")) << definition;
    EXPECT_TRUE(definition.contains(latest_version_setting)) << definition;
    EXPECT_TRUE(definition.contains("recent_samples_ttl_seconds = 345600")) << definition;
    EXPECT_TRUE(definition.contains("samples_bucket_step_seconds = 3600")) << definition;
    EXPECT_TRUE(definition.contains("recent_samples_bucket_step_seconds = 900")) << definition;
    EXPECT_TRUE(definition.contains("tags_bucket_step_seconds = 86400")) << definition;

    /// The `id` type is declared in the inner columns, so there is no need to record it in the settings.
    EXPECT_FALSE(definition.contains("id_type")) << definition;
    EXPECT_FALSE(definition.contains("id_generator")) << definition;

    EXPECT_EQ(extractInnerColumns(definition, "SAMPLES"), DEFAULT_SAMPLES_COLUMNS);
    EXPECT_EQ(extractInnerColumns(definition, "RECENT SAMPLES"), DEFAULT_SAMPLES_COLUMNS);
    EXPECT_EQ(extractInnerColumns(definition, "TAGS"), DEFAULT_TAGS_COLUMNS);
    EXPECT_EQ(extractInnerColumns(definition, "METRIC FAMILIES"), DEFAULT_METRIC_FAMILIES_COLUMNS);

    EXPECT_EQ(extractInnerEngine(definition, "SAMPLES"), DEFAULT_SAMPLES_ENGINE);
    EXPECT_EQ(extractInnerEngine(definition, "RECENT SAMPLES"), DEFAULT_RECENT_SAMPLES_ENGINE);
    EXPECT_EQ(extractInnerEngine(definition, "TAGS"), DEFAULT_TAGS_ENGINE);
    EXPECT_EQ(extractInnerEngine(definition, "METRIC FAMILIES"), DEFAULT_METRIC_FAMILIES_ENGINE);

    /// The time series are filtered by time with the `bucket` column of the tags table, so there is no time ranges table.
    EXPECT_FALSE(definition.contains("TIME RANGES")) << definition;
}


TEST_F(NormalizeTimeSeriesDefinitionTest, TimeRangesTarget)
{
    /// The last version with the time ranges table, its tags table has one row per time series (see TimeSeriesVersion.h).
    const String time_ranges_version_setting = versionSetting(TimeSeriesVersion::MIN_WITH_BUCKETED_TAGS - 1);
    /// The default `id` type is dictionary-encoded in this version.
    const String tags_columns_without_bucket = "`id` Tuple(UInt64, LowCardinality(UUID)) DEFAULT tuple(sipHash64(metric_name), toLowCardinality(reinterpretAsUUID(sipHash128(tags)))), "
        "`metric_name` LowCardinality(String), `tags` Map(LowCardinality(String), String)" + DEFAULT_TAGS_INDEX;
    const String tags_engine_without_bucket = "ReplacingMergeTree PRIMARY KEY metric_name ORDER BY (metric_name, id) SETTINGS index_granularity = 8192";
    const String time_ranges_columns = "`id` Tuple(UInt64, LowCardinality(UUID)), "
        "`min_time` SimpleAggregateFunction(min, DateTime64(3)), `max_time` SimpleAggregateFunction(max, DateTime64(3))";
    const String time_ranges_engine = "AggregatingMergeTree ORDER BY id";

    const String with_time_ranges = "CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS " + time_ranges_version_setting;

    /// The time ranges target is on by default and disabled by an explicit `store_time_ranges = 0`.
    auto definition = normalizeNewTable(with_time_ranges);
    EXPECT_EQ(extractInnerColumns(definition, "TAGS"), tags_columns_without_bucket);
    EXPECT_EQ(extractInnerEngine(definition, "TAGS"), tags_engine_without_bucket);
    EXPECT_EQ(extractInnerColumns(definition, "TIME RANGES"), time_ranges_columns);
    EXPECT_EQ(extractInnerEngine(definition, "TIME RANGES"), time_ranges_engine);

    definition = normalizeNewTable(with_time_ranges + ", store_time_ranges = 0");
    EXPECT_FALSE(definition.contains("TIME RANGES")) << definition;
    EXPECT_EQ(extractInnerColumns(definition, "TAGS"), tags_columns_without_bucket);
    EXPECT_EQ(extractInnerEngine(definition, "TAGS"), tags_engine_without_bucket);

    /// A TIME RANGES declaration can't be used with the target disabled.
    EXPECT_EQ(getExceptionCode([&]
    {
        normalizeNewTable(with_time_ranges + ", store_time_ranges = 0 TIME RANGES INNER ENGINE = AggregatingMergeTree");
    }), ErrorCodes::INCORRECT_QUERY);

    /// The types declared in the inner columns of the time ranges table are used, the declared engine gets the generated key.
    definition = normalizeNewTable(
        "CREATE TABLE db.ts (samples Array(Tuple(DateTime64(6), Float64))) ENGINE = TimeSeries SETTINGS " + time_ranges_version_setting + " "
        "TIME RANGES INNER COLUMNS (id UInt64) TIME RANGES INNER ENGINE = AggregatingMergeTree");
    EXPECT_EQ(extractInnerColumns(definition, "TIME RANGES"),
        "`id` UInt64, `min_time` SimpleAggregateFunction(min, DateTime64(6)), `max_time` SimpleAggregateFunction(max, DateTime64(6))");
    EXPECT_EQ(extractInnerEngine(definition, "TIME RANGES"), time_ranges_engine);
    EXPECT_TRUE(extractInnerColumns(definition, "TAGS").starts_with("`id` UInt64 DEFAULT sipHash64(tags), ")) << definition;

    /// The `id` type must be the same in all the inner tables.
    EXPECT_EQ(getExceptionCode([&]
    {
        normalizeNewTable(with_time_ranges + " TAGS INNER COLUMNS (id UInt64) TIME RANGES INNER COLUMNS (id UUID)");
    }), ErrorCodes::BAD_TYPE_OF_FIELD);

    /// An external time ranges table must have the required columns of the right types.
    NormalizeTimeSeriesDefinitionParams params;
    params.external_target_columns[ViewTarget::TimeRanges] = makeColumns({
        makeColumn("id", "UInt64"),
        makeColumn("min_time", "SimpleAggregateFunction(min, DateTime64(3))"),
        makeColumn("max_time", "SimpleAggregateFunction(max, DateTime64(3))")});
    definition = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 8 TIME RANGES db.ext_time_ranges", params);
    EXPECT_TRUE(definition.contains(" TIME RANGES db.ext_time_ranges")) << definition;
    EXPECT_EQ(extractInnerColumns(definition, "TIME RANGES"), "");
    EXPECT_TRUE(extractInnerColumns(definition, "TAGS").starts_with("`id` UInt64 DEFAULT sipHash64(tags), ")) << definition;

    params.external_target_columns[ViewTarget::TimeRanges] = makeColumns({makeColumn("id", "UInt64"), makeColumn("min_time", "DateTime64(3)")});
    EXPECT_EQ(getExceptionCode([&]
    {
        normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 8 TIME RANGES db.ext_time_ranges", params);
    }), ErrorCodes::THERE_IS_NO_COLUMN);

    params.external_target_columns[ViewTarget::TimeRanges] = makeColumns({
        makeColumn("id", "UInt64"), makeColumn("min_time", "DateTime64(3)"), makeColumn("max_time", "String")});
    EXPECT_EQ(getExceptionCode([&]
    {
        normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 8 TIME RANGES db.ext_time_ranges", params);
    }), ErrorCodes::BAD_TYPE_OF_FIELD);

    /// Tables of earlier versions store `min_time` and `max_time` in the tags table and have no time ranges table,
    /// and the settings of one form of storing the time ranges are rejected for the versions using the other form.
    const String tags_columns_of_version_7 = "`id` Tuple(UInt64, LowCardinality(UUID)) DEFAULT tuple(sipHash64(metric_name), toLowCardinality(reinterpretAsUUID(sipHash128(tags)))), "
        "`metric_name` LowCardinality(String), `tags` Map(LowCardinality(String), String), "
        "`min_time` SimpleAggregateFunction(min, Nullable(DateTime64(3))), `max_time` SimpleAggregateFunction(max, Nullable(DateTime64(3)))" + DEFAULT_TAGS_INDEX;
    const String tags_engine_of_version_7
        = "AggregatingMergeTree PRIMARY KEY metric_name ORDER BY (metric_name, id) SETTINGS index_granularity = 8192, allow_dimensions_outside_sorting_key = 1";
    definition = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 7");
    EXPECT_FALSE(definition.contains("TIME RANGES")) << definition;
    EXPECT_EQ(extractInnerColumns(definition, "TAGS"), tags_columns_of_version_7);
    EXPECT_EQ(extractInnerEngine(definition, "TAGS"), tags_engine_of_version_7);
    EXPECT_EQ(getExceptionCode([] { normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 7, store_time_ranges = 0"); }), ErrorCodes::INVALID_SETTING_VALUE);
    EXPECT_EQ(getExceptionCode([] { normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS store_min_time_and_max_time = 0"); }), ErrorCodes::INVALID_SETTING_VALUE);

    /// A copy of a table of version 7 with a version having the time ranges table gets that table,
    /// the columns `min_time` and `max_time` move out of the tags table, and the settings of the old form aren't copied.
    definition = normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries SETTINGS " + time_ranges_version_setting,
        normalizeNewTable("CREATE TABLE db.src ENGINE = TimeSeries SETTINGS version = 7, filter_by_min_time_and_max_time = 0"));
    EXPECT_FALSE(definition.contains("min_time_and_max_time")) << definition;
    EXPECT_EQ(extractInnerColumns(definition, "TAGS"), tags_columns_without_bucket);
    EXPECT_EQ(extractInnerColumns(definition, "TIME RANGES"), time_ranges_columns);
}


TEST_F(NormalizeTimeSeriesDefinitionTest, DefaultTableEngineChoosesInnerEngineFamily)
{
    Settings query_settings;
    query_settings[Setting::default_table_engine] = DefaultTableEngine::ReplicatedMergeTree;

    auto definition = normalizeNewTableWithSettings("CREATE TABLE db.ts ENGINE = TimeSeries", query_settings);
    EXPECT_TRUE(extractInnerEngine(definition, "SAMPLES").starts_with("ReplicatedAggregatingMergeTree ")) << definition;
    EXPECT_TRUE(extractInnerEngine(definition, "RECENT SAMPLES").starts_with("ReplicatedAggregatingMergeTree ")) << definition;
    EXPECT_TRUE(extractInnerEngine(definition, "TAGS").starts_with("ReplicatedReplacingMergeTree ")) << definition;
    EXPECT_TRUE(extractInnerEngine(definition, "METRIC FAMILIES").starts_with("ReplicatedReplacingMergeTree ")) << definition;

    query_settings[Setting::default_table_engine] = DefaultTableEngine::SharedMergeTree;
    definition = normalizeNewTableWithSettings("CREATE TABLE db.ts ENGINE = TimeSeries", query_settings);
    EXPECT_TRUE(extractInnerEngine(definition, "SAMPLES").starts_with("SharedAggregatingMergeTree ")) << definition;
    EXPECT_TRUE(extractInnerEngine(definition, "RECENT SAMPLES").starts_with("SharedAggregatingMergeTree ")) << definition;
    EXPECT_TRUE(extractInnerEngine(definition, "TAGS").starts_with("SharedReplacingMergeTree ")) << definition;
    EXPECT_TRUE(extractInnerEngine(definition, "METRIC FAMILIES").starts_with("SharedReplacingMergeTree ")) << definition;

    /// A declared inner engine chooses the family of the other inner engines.
    definition = normalizeNewTableWithSettings("CREATE TABLE db.ts ENGINE = TimeSeries SAMPLES ENGINE = AggregatingMergeTree", query_settings);
    EXPECT_TRUE(extractInnerEngine(definition, "SAMPLES").starts_with("AggregatingMergeTree ")) << definition;
    EXPECT_TRUE(extractInnerEngine(definition, "TAGS").starts_with("ReplacingMergeTree ")) << definition;

    query_settings[Setting::default_table_engine] = DefaultTableEngine::MergeTree;
    definition = normalizeNewTableWithSettings("CREATE TABLE db.ts ENGINE = TimeSeries SAMPLES ENGINE = SharedAggregatingMergeTree", query_settings);
    EXPECT_TRUE(extractInnerEngine(definition, "SAMPLES").starts_with("SharedAggregatingMergeTree ")) << definition;
    EXPECT_TRUE(extractInnerEngine(definition, "TAGS").starts_with("SharedReplacingMergeTree ")) << definition;

    /// Only the MergeTree families can be the engines of the inner tables.
    query_settings[Setting::default_table_engine] = DefaultTableEngine::Memory;
    EXPECT_EQ(getExceptionCode([&] { normalizeNewTableWithSettings("CREATE TABLE db.ts ENGINE = TimeSeries", query_settings); }), ErrorCodes::INCORRECT_QUERY);

    /// Without a default engine the inner engines must be declared.
    query_settings[Setting::default_table_engine] = DefaultTableEngine::None;
    EXPECT_EQ(getExceptionCode([&] { normalizeNewTableWithSettings("CREATE TABLE db.ts ENGINE = TimeSeries", query_settings); }), ErrorCodes::INCORRECT_QUERY);
}


TEST_F(NormalizeTimeSeriesDefinitionTest, TypesDeclaredInInnerColumns)
{
    /// The timestamp and value types are declared in the `samples` column of the inner samples table; a declared column keeps
    /// its codecs (here: none), the generated column of the recent samples table gets the generated codecs.
    auto definition = normalizeNewTable(
        "CREATE TABLE db.ts ENGINE = TimeSeries "
        "SAMPLES INNER COLUMNS (samples SimpleAggregateFunction(timeSeriesGroupArray, Array(Tuple(timestamp DateTime64(6), value Float32)))) "
        "TAGS INNER COLUMNS (id UInt64)");

    EXPECT_TRUE(definition.contains("`samples` Array(Tuple(DateTime64(6), Float32))")) << definition;
    const String samples_column = "`id` UInt64, `samples` SimpleAggregateFunction(timeSeriesGroupArray, Array(Tuple(timestamp DateTime64(6), value Float32))), "
        "`histograms` " + histogramsInnerType("DateTime64(6)") + ", `bucket` DateTime64(6)";
    EXPECT_TRUE(extractInnerColumns(definition, "SAMPLES").contains(samples_column)) << definition;
    EXPECT_FALSE(extractInnerColumns(definition, "SAMPLES").contains("CODEC `samples")) << definition;
    EXPECT_TRUE(extractInnerColumns(definition, "RECENT SAMPLES").contains(samples_column)) << definition;
    EXPECT_TRUE(extractInnerColumns(definition, "RECENT SAMPLES").ends_with(DEFAULT_SAMPLES_CODECS + DEFAULT_HISTOGRAMS_CODECS)) << definition;
    EXPECT_TRUE(extractInnerColumns(definition, "TAGS").starts_with("`id` UInt64 DEFAULT sipHash64(tags), ")) << definition;
    EXPECT_TRUE(extractInnerColumns(definition, "TAGS").contains("`bucket` DateTime64(6)")) << definition;

    /// A declared `samples` column must have exactly the generated type: wrapped in `SimpleAggregateFunction(timeSeriesGroupArray, ...)`,
    /// the function the aggregating engine merges the rows of the same series and bucket with, and with the elements named
    /// `timestamp` and `value`, the names the codecs of the elements are declared by.
    for (const String & samples_type : {"Array(Tuple(DateTime64(6), Float32))",
                                        "SimpleAggregateFunction(timeSeriesGroupArray, Array(Tuple(DateTime64(6), Float32)))",
                                        "SimpleAggregateFunction(timeSeriesGroupArray, Array(Tuple(ts DateTime64(6), val Float32)))"})
    {
        EXPECT_EQ(getExceptionCode([&]
        {
            normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SAMPLES INNER COLUMNS (samples " + samples_type + ")");
        }), ErrorCodes::BAD_TYPE_OF_FIELD) << samples_type;
    }

    /// The columns `timestamp` and `value` belong to the samples tables of the earlier versions.
    EXPECT_EQ(getExceptionCode([]
    {
        normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SAMPLES INNER COLUMNS (timestamp DateTime64(6), value Float32)");
    }), ErrorCodes::INCORRECT_QUERY);
    definition = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 10 SAMPLES INNER COLUMNS (timestamp DateTime64(6), value Float32)");
    EXPECT_EQ(extractInnerColumns(definition, "SAMPLES"), "`id` Tuple(UInt64, LowCardinality(UUID)), `timestamp` DateTime64(6), `value` Float32");

    /// The `samples` column must be an array of tuples (timestamp, value).
    EXPECT_EQ(getExceptionCode([]
    {
        normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SAMPLES INNER COLUMNS (samples Array(DateTime64(6)))");
    }), ErrorCodes::BAD_TYPE_OF_FIELD);
    EXPECT_EQ(getExceptionCode([]
    {
        normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SAMPLES INNER COLUMNS (samples SimpleAggregateFunction(max, Array(Tuple(DateTime64(6), Float32))))");
    }), ErrorCodes::BAD_TYPE_OF_FIELD);

    /// The same type declared in several places must be the same everywhere.
    EXPECT_EQ(getExceptionCode([]
    {
        normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SAMPLES INNER COLUMNS (id UInt64) TAGS INNER COLUMNS (id UUID)");
    }), ErrorCodes::BAD_TYPE_OF_FIELD);

    /// Every inner column must have a type: only the names and the types are checked during the normalization.
    EXPECT_EQ(getExceptionCode([]
    {
        normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries TAGS INNER COLUMNS (id DEFAULT sipHash64(tags))");
    }), ErrorCodes::INCORRECT_QUERY);
}


TEST_F(NormalizeTimeSeriesDefinitionTest, IdTypeSetting)
{
    /// The setting applies to tables of version 9 or earlier (see TimeSeriesVersion.h).
    auto definition = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 8, id_type = 'UInt64'");
    EXPECT_TRUE(definition.contains("id_type = 'UInt64'")) << definition;
    EXPECT_EQ(extractInnerColumns(definition, "SAMPLES"), "`id` UInt64, `timestamp` DateTime64(3) CODEC(Delta, T64, ZSTD(3)), `value` Float64 CODEC(ALP, ZSTD(3))");
    EXPECT_TRUE(extractInnerColumns(definition, "TAGS").starts_with("`id` UInt64 DEFAULT sipHash64(tags), ")) << definition;

    /// The setting must match the declared type.
    EXPECT_EQ(getExceptionCode([]
    {
        normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 8, id_type = 'UInt64' TAGS INNER COLUMNS (id UUID)");
    }), ErrorCodes::BAD_TYPE_OF_FIELD);

    /// The `id` type must be comparable and non-Nullable.
    EXPECT_EQ(getExceptionCode([]
    {
        normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 8, id_type = 'Nullable(UInt64)'");
    }), ErrorCodes::BAD_TYPE_OF_FIELD);
}


TEST_F(NormalizeTimeSeriesDefinitionTest, IdGeneratorSettingRecordsIdType)
{
    /// The setting applies to tables of version 9 or earlier (see TimeSeriesVersion.h).
    auto definition = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 8, id_generator = 'sipHash64(tags)' TAGS INNER COLUMNS (id UInt64)");
    EXPECT_TRUE(definition.contains("id_generator = 'sipHash64(tags)'")) << definition;
    EXPECT_TRUE(definition.contains("id_type = 'UInt64'")) << definition;

    /// The `id` column of the inner tags table has no DEFAULT expression: the setting generates identifiers.
    EXPECT_TRUE(extractInnerColumns(definition, "TAGS").starts_with("`id` UInt64, `metric_name` LowCardinality(String), ")) << definition;
}


TEST_F(NormalizeTimeSeriesDefinitionTest, ExternalTagsTableRecordsIdTypeAndIdGenerator)
{
    /// External target tables can be used by tables of version 9 or earlier only (see TimeSeriesVersion.h).
    auto external_tags_columns = [](const String & id_type, const String & id_default_expression = {})
    {
        return makeColumns({
            makeColumn("id", id_type, id_default_expression),
            makeColumn("metric_name", "LowCardinality(String)"),
            makeColumn("tags", "Map(LowCardinality(String), String)")});
    };

    NormalizeTimeSeriesDefinitionParams params;
    params.external_target_columns[ViewTarget::Tags] = external_tags_columns("UInt64");

    auto definition = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 8 TAGS db.ext_tags", params);
    EXPECT_TRUE(definition.contains("id_type = 'UInt64'")) << definition;
    EXPECT_TRUE(definition.contains("id_generator = 'sipHash64(tags)'")) << definition;
    EXPECT_TRUE(definition.contains("db.ext_tags")) << definition;
    EXPECT_EQ(extractInnerColumns(definition, "TAGS"), "");
    EXPECT_EQ(extractInnerColumns(definition, "SAMPLES"), "`id` UInt64, `timestamp` DateTime64(3) CODEC(Delta, T64, ZSTD(3)), `value` Float64 CODEC(ALP, ZSTD(3))");

    /// The DEFAULT expression of the `id` column of the external table is recorded as the generator.
    params.external_target_columns[ViewTarget::Tags] = external_tags_columns("UInt64", "cityHash64(tags)");
    definition = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 8 TAGS db.ext_tags", params);
    EXPECT_TRUE(definition.contains("id_generator = 'cityHash64(tags)'")) << definition;

    /// An explicit `id_generator` wins over the DEFAULT expression.
    definition = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 8, id_generator = 'sipHash64(tags)' TAGS db.ext_tags", params);
    EXPECT_TRUE(definition.contains("id_generator = 'sipHash64(tags)'")) << definition;
    EXPECT_FALSE(definition.contains("cityHash64")) << definition;

    /// The `id_type` setting must match the type of the `id` column of the external table.
    EXPECT_EQ(getExceptionCode([&]
    {
        normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 8, id_type = 'UUID' TAGS db.ext_tags", params);
    }), ErrorCodes::BAD_TYPE_OF_FIELD);

    /// The external table must have all the required columns.
    params.external_target_columns[ViewTarget::Tags] = makeColumns({makeColumn("id", "UInt64"), makeColumn("metric_name", "String")});
    EXPECT_EQ(getExceptionCode([&]
    {
        normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 8 TAGS db.ext_tags", params);
    }), ErrorCodes::THERE_IS_NO_COLUMN);
}


TEST_F(NormalizeTimeSeriesDefinitionTest, ExternalTargetTablesDefineTypes)
{
    auto external_tags_columns = [](const String & id_type)
    {
        return makeColumns({
            makeColumn("id", id_type),
            makeColumn("metric_name", "LowCardinality(String)"),
            makeColumn("tags", "Map(LowCardinality(String), String)")});
    };

    /// The `min_time` and `max_time` columns must have the timestamp type of the external samples table, DateTime64(6) here.
    auto external_time_ranges_columns = [](const String & id_type)
    {
        return makeColumns({
            makeColumn("id", id_type),
            makeColumn("min_time", "SimpleAggregateFunction(min, DateTime64(6))"),
            makeColumn("max_time", "SimpleAggregateFunction(max, DateTime64(6))")});
    };

    NormalizeTimeSeriesDefinitionParams params;
    params.external_target_columns[ViewTarget::Samples] = makeColumns(
        {makeColumn("id", "UInt64"), makeColumn("timestamp", "DateTime64(6)"), makeColumn("value", "Float32")});
    params.external_target_columns[ViewTarget::Tags] = external_tags_columns("UInt64");
    params.external_target_columns[ViewTarget::TimeRanges] = external_time_ranges_columns("UInt64");
    params.external_target_columns[ViewTarget::MetricFamilies] = makeColumns(
        {makeColumn("metric_family", "String"), makeColumn("type", "String"), makeColumn("unit", "String"), makeColumn("help", "String")});

    const String query = "CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 8, recent_samples_ttl_seconds = 0 "
        "SAMPLES db.ext_samples TAGS db.ext_tags TIME RANGES db.ext_time_ranges METRIC FAMILIES db.ext_metric_families";

    auto definition = normalizeNewTable(query, params);
    EXPECT_TRUE(definition.contains("`samples` Array(Tuple(DateTime64(6), Float32))")) << definition;
    EXPECT_TRUE(definition.contains("id_type = 'UInt64'")) << definition;
    EXPECT_FALSE(definition.contains("INNER")) << definition;

    /// The types of the external tables must match each other.
    params.external_target_columns[ViewTarget::Tags] = external_tags_columns("UUID");
    EXPECT_EQ(getExceptionCode([&] { normalizeNewTable(query, params); }), ErrorCodes::BAD_TYPE_OF_FIELD);

    params.external_target_columns[ViewTarget::Tags] = external_tags_columns("UInt64");
    params.external_target_columns[ViewTarget::TimeRanges] = external_time_ranges_columns("UUID");
    EXPECT_EQ(getExceptionCode([&] { normalizeNewTable(query, params); }), ErrorCodes::BAD_TYPE_OF_FIELD);

    /// Without an external time ranges table the inner one is generated with the types of the external tables.
    params.external_target_columns.erase(ViewTarget::TimeRanges);
    definition = normalizeNewTable(
        "CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 8, recent_samples_ttl_seconds = 0 SAMPLES db.ext_samples TAGS db.ext_tags METRIC FAMILIES db.ext_metric_families", params);
    EXPECT_EQ(extractInnerColumns(definition, "TIME RANGES"),
        "`id` UInt64, `min_time` SimpleAggregateFunction(min, DateTime64(6)), `max_time` SimpleAggregateFunction(max, DateTime64(6))");
}


TEST_F(NormalizeTimeSeriesDefinitionTest, MetricsKeywordIsAliasOfMetricFamilies)
{
    /// The "metric families" target was named "metrics" before, the old keyword is still accepted
    /// but a normalized definition is always written with the new keyword.
    auto definition = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries METRICS INNER ENGINE = ReplacingMergeTree");
    EXPECT_EQ(extractInnerEngine(definition, "METRIC FAMILIES"), DEFAULT_METRIC_FAMILIES_ENGINE);
    EXPECT_FALSE(definition.contains("METRICS")) << definition;

    definition = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries METRICS INNER COLUMNS (extra UInt8)");
    EXPECT_EQ(extractInnerColumns(definition, "METRIC FAMILIES"),
        "`metric_family` String, `type` LowCardinality(String), `unit` LowCardinality(String), `help` String, `extra` UInt8");

    /// An external metric families table can be specified with either keyword.
    NormalizeTimeSeriesDefinitionParams params;
    params.external_target_columns[ViewTarget::MetricFamilies] = makeColumns(
        {makeColumn("metric_family", "String"), makeColumn("type", "String"), makeColumn("unit", "String"), makeColumn("help", "String")});
    definition = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 8 METRICS db.ext_metric_families", params);
    EXPECT_TRUE(definition.contains(" METRIC FAMILIES db.ext_metric_families")) << definition;
    EXPECT_FALSE(definition.contains("METRICS")) << definition;
    EXPECT_EQ(definition, normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 8 METRIC FAMILIES db.ext_metric_families", params));

    /// A table of a version before the rename is written with the old keyword, so an older server can read its definition.
    definition = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 3 METRIC FAMILIES INNER ENGINE = ReplacingMergeTree");
    EXPECT_TRUE(definition.contains("version = 3")) << definition;
    EXPECT_EQ(extractInnerEngine(definition, "METRICS"), "ReplacingMergeTree ORDER BY metric_family_name");
    EXPECT_FALSE(definition.contains("METRIC FAMILIES")) << definition;

    definition = normalizeExistingTable(
        "CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 3, recent_samples_ttl_seconds = 0 "
        "SAMPLES db.ext_samples TAGS db.ext_tags METRICS db.ext_metric_families");
    EXPECT_TRUE(definition.contains(" METRICS db.ext_metric_families")) << definition;
    EXPECT_FALSE(definition.contains("METRIC FAMILIES")) << definition;
}


TEST_F(NormalizeTimeSeriesDefinitionTest, OuterColumns)
{
    /// The prealpha columns `id`, `timestamp`, `value` are not allowed in the outer column list.
    EXPECT_EQ(getExceptionCode([] { normalizeNewTable("CREATE TABLE db.ts (id String) ENGINE = TimeSeries"); }), ErrorCodes::INCORRECT_QUERY);
    EXPECT_EQ(getExceptionCode([] { normalizeNewTable("CREATE TABLE db.ts (timestamp String) ENGINE = TimeSeries"); }), ErrorCodes::INCORRECT_QUERY);
    EXPECT_EQ(getExceptionCode([] { normalizeNewTable("CREATE TABLE db.ts (value Int32) ENGINE = TimeSeries"); }), ErrorCodes::INCORRECT_QUERY);

    /// The `samples` column must have type Array(Tuple(timestamp, value)) with a date/time timestamp and a floating-point value.
    EXPECT_EQ(getExceptionCode([] { normalizeNewTable("CREATE TABLE db.ts (samples String) ENGINE = TimeSeries"); }), ErrorCodes::BAD_TYPE_OF_FIELD);
    EXPECT_EQ(getExceptionCode([] { normalizeNewTable("CREATE TABLE db.ts (samples Array(Tuple(String, Float64))) ENGINE = TimeSeries"); }), ErrorCodes::BAD_TYPE_OF_FIELD);
    EXPECT_EQ(getExceptionCode([] { normalizeNewTable("CREATE TABLE db.ts (samples Array(Tuple(DateTime64(3), String))) ENGINE = TimeSeries"); }), ErrorCodes::BAD_TYPE_OF_FIELD);

    /// The declared element types of `samples` propagate to the generated samples columns.
    auto definition = normalizeNewTable("CREATE TABLE db.ts (samples Array(Tuple(UInt32, Float32))) ENGINE = TimeSeries");
    EXPECT_TRUE(definition.contains("`samples` Array(Tuple(UInt32, Float32))")) << definition;
    EXPECT_TRUE(extractInnerColumns(definition, "SAMPLES").contains("`samples` SimpleAggregateFunction(timeSeriesGroupArray, Array(Tuple(timestamp UInt32, value Float32))), `histograms` " + histogramsInnerType("UInt32") + ", `bucket` UInt32")) << definition;

    /// The outer columns are an IO interface which stores no data, so the declared ones are replaced with the canonical list.
    definition = normalizeNewTable("CREATE TABLE db.ts (metric_name Int32, tags String, histograms Array(UInt64)) ENGINE = TimeSeries");
    EXPECT_EQ(extractOuterColumns(definition),
        "`metric_name` String, `tags` Map(String, String), `samples` Array(Tuple(DateTime64(3), Float64)), "
        + histogramsOuterColumn("DateTime64(3)") + ", "
        "`metric_family` String, `type` String, `unit` String, `help` String");

    /// The `histograms` column takes the timestamp type of the table.
    definition = normalizeNewTable("CREATE TABLE db.ts (samples Array(Tuple(UInt32, Float32))) ENGINE = TimeSeries");
    EXPECT_TRUE(definition.contains(histogramsOuterColumn("UInt32"))) << definition;
}


TEST_F(NormalizeTimeSeriesDefinitionTest, SamplesOuterColumnNameDependsOnVersion)
{
    /// The outer column with samples is named `samples` from version 3 and `time_series` in the earlier versions (see TimeSeriesVersion.h).
    const String samples_column = "`samples` Array(Tuple(DateTime64(3), Float64))";
    const String time_series_column = "`time_series` Array(Tuple(DateTime64(3), Float64))";

    auto definition = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries");
    EXPECT_TRUE(definition.contains(samples_column)) << definition;
    EXPECT_FALSE(definition.contains("`time_series`")) << definition;

    definition = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 3");
    EXPECT_TRUE(definition.contains(samples_column)) << definition;

    for (UInt64 version : {0, 1, 2})
    {
        definition = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = " + std::to_string(version));
        EXPECT_TRUE(definition.contains(time_series_column)) << definition;
        EXPECT_FALSE(definition.contains("`samples`")) << definition;
    }

    /// Both names are accepted in a CREATE query whatever the version is: the column is regenerated under the name
    /// of the version and keeps the declared type.
    definition = normalizeNewTable("CREATE TABLE db.ts (time_series Array(Tuple(UInt32, Float32))) ENGINE = TimeSeries");
    EXPECT_TRUE(definition.contains("`samples` Array(Tuple(UInt32, Float32))")) << definition;
    EXPECT_TRUE(extractInnerColumns(definition, "SAMPLES").contains("`samples` SimpleAggregateFunction(timeSeriesGroupArray, Array(Tuple(timestamp UInt32, value Float32))), `histograms` " + histogramsInnerType("UInt32") + ", `bucket` UInt32")) << definition;

    definition = normalizeNewTable("CREATE TABLE db.ts (samples Array(Tuple(UInt32, Float32))) ENGINE = TimeSeries SETTINGS version = 2");
    EXPECT_TRUE(definition.contains("`time_series` Array(Tuple(UInt32, Float32))")) << definition;

    /// The stored definition of a table of an earlier version keeps the old name on ATTACH.
    const String stored_definition_of_version_2 = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 2");
    EXPECT_TRUE(stored_definition_of_version_2.contains(time_series_column)) << stored_definition_of_version_2;
    EXPECT_EQ(normalizeExistingTable(stored_definition_of_version_2), stored_definition_of_version_2);

    /// The clause `AS <other_table>` doesn't copy the version, so a copy of a table of an earlier version gets the new name.
    definition = normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries", stored_definition_of_version_2);
    EXPECT_TRUE(definition.contains(samples_column)) << definition;
    EXPECT_FALSE(definition.contains("`time_series`")) << definition;
}


TEST_F(NormalizeTimeSeriesDefinitionTest, MetricFamilyInnerColumnNameDependsOnVersion)
{
    /// The column of the inner metric families table with the name of a metric family is named `metric_family` from version 6
    /// and `metric_family_name` in the earlier versions (see TimeSeriesVersion.h). The default definition is checked in DefaultDefinition.
    const String old_columns = "`metric_family_name` String, `type` LowCardinality(String), `unit` LowCardinality(String), `help` String";

    const String stored_definition_of_version_5 = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 5");
    EXPECT_EQ(extractInnerColumns(stored_definition_of_version_5, "METRIC FAMILIES"), old_columns);
    EXPECT_EQ(extractInnerEngine(stored_definition_of_version_5, "METRIC FAMILIES"), "ReplacingMergeTree ORDER BY metric_family_name");
    EXPECT_EQ(normalizeExistingTable(stored_definition_of_version_5), stored_definition_of_version_5);

    /// A declaration under the name used by the other versions is rejected: nothing would write to that column.
    EXPECT_EQ(getExceptionCode([]
    {
        normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries METRIC FAMILIES INNER COLUMNS (metric_family_name LowCardinality(String)) "
            "METRIC FAMILIES ENGINE = ReplacingMergeTree ORDER BY metric_family_name");
    }), ErrorCodes::INCORRECT_QUERY);
    EXPECT_EQ(getExceptionCode([]
    {
        normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 5 METRIC FAMILIES INNER COLUMNS (metric_family LowCardinality(String))");
    }), ErrorCodes::INCORRECT_QUERY);

    /// An external metric families table must name the column the way the version does, the error suggests renaming the column otherwise.
    NormalizeTimeSeriesDefinitionParams params;
    params.external_target_columns[ViewTarget::MetricFamilies] = makeColumns({makeColumn("metric_family_name", "String"), makeColumn("type", "String"), makeColumn("unit", "String"), makeColumn("help", "String")});
    EXPECT_TRUE(normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 5 METRIC FAMILIES db.ext_metrics", params).contains("db.ext_metrics"));
    auto create_with_new_version = [&] { normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 8 METRIC FAMILIES db.ext_metrics", params); };
    EXPECT_EQ(getExceptionCode(create_with_new_version), ErrorCodes::THERE_IS_NO_COLUMN);
    EXPECT_TRUE(getExceptionMessage(create_with_new_version).contains("ALTER TABLE db.ext_metrics RENAME COLUMN metric_family_name TO metric_family"))
        << getExceptionMessage(create_with_new_version);

    params.external_target_columns[ViewTarget::MetricFamilies] = makeColumns({makeColumn("metric_family", "String"), makeColumn("type", "String"), makeColumn("unit", "String"), makeColumn("help", "String")});
    auto create_with_old_version = [&] { normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 5 METRIC FAMILIES db.ext_metrics", params); };
    EXPECT_EQ(getExceptionCode(create_with_old_version), ErrorCodes::THERE_IS_NO_COLUMN);
    EXPECT_TRUE(getExceptionMessage(create_with_old_version).contains("ALTER TABLE db.ext_metrics RENAME COLUMN metric_family TO metric_family_name"))
        << getExceptionMessage(create_with_old_version);

    /// The clause `AS <other_table>` doesn't copy a customized column and the engine keys under the name of the other versions:
    /// they are generated again for the version of the new table, while the other customized parts are copied.
    auto definition = normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries",
        normalizeNewTable("CREATE TABLE db.src ENGINE = TimeSeries SETTINGS version = 5 METRIC FAMILIES INNER COLUMNS (metric_family_name LowCardinality(String)) "
            "METRIC FAMILIES ENGINE = ReplacingMergeTree PARTITION BY substring(metric_family_name, 1, 1) ORDER BY (metric_family_name, type) SETTINGS index_granularity = 1024"));
    EXPECT_EQ(extractInnerColumns(definition, "METRIC FAMILIES"), DEFAULT_METRIC_FAMILIES_COLUMNS);
    EXPECT_EQ(extractInnerEngine(definition, "METRIC FAMILIES"), "ReplacingMergeTree ORDER BY metric_family SETTINGS index_granularity = 1024");

    definition = normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries SETTINGS version = 5",
        normalizeNewTable("CREATE TABLE db.src ENGINE = TimeSeries METRIC FAMILIES INNER COLUMNS (metric_family LowCardinality(String)) "
            "METRIC FAMILIES ENGINE = ReplacingMergeTree ORDER BY (metric_family, type)"));
    EXPECT_EQ(extractInnerColumns(definition, "METRIC FAMILIES"), old_columns);
    EXPECT_EQ(extractInnerEngine(definition, "METRIC FAMILIES"), "ReplacingMergeTree ORDER BY metric_family_name");
}


TEST_F(NormalizeTimeSeriesDefinitionTest, DeclaredEnginesWithoutKeysGetGeneratedKeys)
{
    auto definition = normalizeNewTable(
        "CREATE TABLE db.ts ENGINE = TimeSeries SAMPLES ENGINE = AggregatingMergeTree RECENT SAMPLES ENGINE = AggregatingMergeTree "
        "TAGS ENGINE = ReplacingMergeTree METRIC FAMILIES ENGINE = ReplacingMergeTree");
    EXPECT_EQ(extractInnerEngine(definition, "SAMPLES"), DEFAULT_SAMPLES_ENGINE);
    EXPECT_EQ(extractInnerEngine(definition, "RECENT SAMPLES"), DEFAULT_RECENT_SAMPLES_ENGINE);
    EXPECT_EQ(extractInnerEngine(definition, "TAGS"), DEFAULT_TAGS_ENGINE);
    EXPECT_EQ(extractInnerEngine(definition, "METRIC FAMILIES"), DEFAULT_METRIC_FAMILIES_ENGINE);

    /// A declared aggregating engine of the tags table gets the setting allowing the tag columns outside the sorting key.
    definition = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries TAGS ENGINE = AggregatingMergeTree");
    EXPECT_EQ(extractInnerEngine(definition, "TAGS"),
        "AggregatingMergeTree PARTITION BY toYYYYMM(toDateTime64(bucket, 0, 'UTC') - 1) PRIMARY KEY (bucket, metric_name) ORDER BY (bucket, metric_name, id) "
        "SETTINGS index_granularity = 8192, allow_dimensions_outside_sorting_key = 1" + DEFAULT_TAGS_MERGE_TREE_SETTINGS);
}


TEST_F(NormalizeTimeSeriesDefinitionTest, DeclaredSortingKeys)
{
    /// An engine of the tags table merging the rows with the same sorting key must have `id` and `bucket` in that key:
    /// otherwise a merge would make one row from the rows of different time series or buckets.
    for (const String & inner_engine : {"TAGS ENGINE = ReplacingMergeTree ORDER BY (metric_name, id)",
                                        "TAGS ENGINE = ReplacingMergeTree ORDER BY (bucket, metric_name)",
                                        "TAGS ENGINE = ReplacingMergeTree ORDER BY (toStartOfDay(bucket), id)",
                                        "TAGS ENGINE = ReplacingMergeTree PRIMARY KEY metric_name"})
    {
        EXPECT_EQ(getExceptionCode([&] { normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries " + inner_engine); }), ErrorCodes::INCORRECT_QUERY) << inner_engine;
    }

    /// The key can contain other columns and have any order of columns, and an engine which doesn't merge rows can have any key.
    for (const String & inner_engine : {"TAGS ENGINE = ReplacingMergeTree ORDER BY (id, bucket, metric_name)",
                                        "TAGS ENGINE = ReplacingMergeTree PRIMARY KEY (bucket, id)",
                                        "TAGS ENGINE = MergeTree ORDER BY metric_name"})
    {
        EXPECT_EQ(getExceptionCode([&] { normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries " + inner_engine); }), 0) << inner_engine;
    }

    /// `CREATE AS` keeps a declared sorting key, so the key of a table of an earlier version is checked for the version of the copy.
    const String earlier_version_setting = versionSetting(TimeSeriesVersion::MIN_WITH_BUCKETED_TAGS - 1);
    const String src = normalizeNewTable(
        "CREATE TABLE db.src ENGINE = TimeSeries SETTINGS " + earlier_version_setting + " TAGS ENGINE = ReplacingMergeTree ORDER BY (id, metric_name)");
    EXPECT_EQ(getExceptionCode([&] { normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries", src); }), ErrorCodes::INCORRECT_QUERY);
    EXPECT_EQ(getExceptionCode([&] { normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries SETTINGS " + earlier_version_setting, src); }), 0);

    /// A generated key reversed by the setting `force_primary_key_reverse_order` is still a generated one, so the copy generates it again.
    const String reversed_src = normalizeNewTable(
        "CREATE TABLE db.src ENGINE = TimeSeries SETTINGS " + earlier_version_setting
        + " TAGS ENGINE = ReplacingMergeTree PRIMARY KEY metric_name ORDER BY (metric_name DESC, id DESC)");
    EXPECT_EQ(extractInnerEngine(normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries", reversed_src), "TAGS"), DEFAULT_TAGS_ENGINE);
}


TEST_F(NormalizeTimeSeriesDefinitionTest, VersionSetting)
{
    /// An explicit supported version is accepted, an unknown one is rejected.
    for (UInt64 version = TimeSeriesVersion::MIN_SUPPORTED; version <= TimeSeriesVersion::LATEST; ++version)
    {
        auto definition = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS " + versionSetting(version));
        EXPECT_TRUE(definition.contains(versionSetting(version))) << definition;
    }
    EXPECT_EQ(getExceptionCode([]
    {
        normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS " + versionSetting(TimeSeriesVersion::LATEST + 1));
    }), ErrorCodes::INVALID_SETTING_VALUE);

    /// The clause `AS <other_table>` doesn't copy the version: a new table gets the latest one.
    auto definition = normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries",
        normalizeNewTable("CREATE TABLE db.src ENGINE = TimeSeries SETTINGS version = 0"));
    EXPECT_TRUE(definition.contains(latest_version_setting)) << definition;
    EXPECT_FALSE(definition.contains("version = 0")) << definition;
}


TEST_F(NormalizeTimeSeriesDefinitionTest, LowCardinalityDefaultIdOfEarlierVersions)
{
    /// The default `id` type and the expression generating identifiers of the versions before MIN_WITH_PLAIN_DEFAULT_ID
    /// (see TimeSeriesVersion.h): the hash of the tags is dictionary-encoded.
    const String low_cardinality_id_type = "Tuple(UInt64, LowCardinality(UUID))";
    const String low_cardinality_id_generator = "tuple(sipHash64(metric_name), toLowCardinality(reinterpretAsUUID(sipHash128(tags))))";
    const String earlier_version_setting = versionSetting(TimeSeriesVersion::MIN_WITH_PLAIN_DEFAULT_ID - 1);

    auto expect_id = [](const String & definition, const String & id_type, const String & id_generator)
    {
        EXPECT_TRUE(extractInnerColumns(definition, "SAMPLES").starts_with("`id` " + id_type + ", ")) << definition;
        EXPECT_TRUE(extractInnerColumns(definition, "RECENT SAMPLES").starts_with("`id` " + id_type + ", ")) << definition;
        EXPECT_TRUE(extractInnerColumns(definition, "TAGS").starts_with("`id` " + id_type + " DEFAULT " + id_generator + ", ")) << definition;
    };

    const String earlier_version_definition = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS " + earlier_version_setting);
    expect_id(earlier_version_definition, low_cardinality_id_type, low_cardinality_id_generator);

    expect_id(normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries"), DEFAULT_ID_TYPE, DEFAULT_ID_GENERATOR);

    /// A declared type wins over the default of any version.
    expect_id(normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries TAGS INNER COLUMNS (id " + low_cardinality_id_type + ")"),
        low_cardinality_id_type, low_cardinality_id_generator);
    expect_id(normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS " + earlier_version_setting + " TAGS INNER COLUMNS (id " + DEFAULT_ID_TYPE + ")"),
        DEFAULT_ID_TYPE, DEFAULT_ID_GENERATOR);

    /// The clause `AS <other_table>` doesn't copy the version, but the `id` type is inherited from the other table.
    auto copy = normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries", earlier_version_definition);
    EXPECT_TRUE(copy.contains(latest_version_setting)) << copy;
    expect_id(copy, low_cardinality_id_type, low_cardinality_id_generator);
}


TEST_F(NormalizeTimeSeriesDefinitionTest, HistogramsAreAbsentInEarlierVersions)
{
    /// Neither the `histograms` column of the samples tables nor the outer `histograms` column.
    for (UInt64 version = TimeSeriesVersion::MIN_SUPPORTED; version < TimeSeriesVersion::MIN_WITH_NATIVE_HISTOGRAMS; ++version)
    {
        auto definition = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS " + versionSetting(version));
        EXPECT_FALSE(definition.contains("histograms")) << definition;
        EXPECT_EQ(normalizeExistingTable(definition), definition);
    }
}


TEST_F(NormalizeTimeSeriesDefinitionTest, HistogramsSettingsRequireVersion)
{
    EXPECT_EQ(getExceptionCode([]
    {
        normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS native_histogram_bucket_limit = 4096, "
            + versionSetting(TimeSeriesVersion::MIN_WITH_NATIVE_HISTOGRAMS - 1));
    }), ErrorCodes::INVALID_SETTING_VALUE);
    EXPECT_TRUE(normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS native_histogram_bucket_limit = 4096").contains("native_histogram_bucket_limit = 4096"));
}


TEST_F(NormalizeTimeSeriesDefinitionTest, CreateAsPinnedToEarlierVersionDropsHistograms)
{
    /// A copy pinned to a version without histograms drops the `histograms` column with the codecs declared for its elements,
    /// the outer `histograms` column and the settings of the histograms.
    const String src = normalizeNewTable("CREATE TABLE db.src ENGINE = TimeSeries SETTINGS native_histogram_bucket_limit = 1000");
    auto definition = normalizeNewTableAs(
        "CREATE TABLE db.copy AS db.src ENGINE = TimeSeries SETTINGS " + versionSetting(TimeSeriesVersion::MIN_WITH_NATIVE_HISTOGRAMS - 1), src);
    EXPECT_FALSE(definition.contains("histograms")) << definition;
    EXPECT_TRUE(extractInnerColumns(definition, "SAMPLES").contains("`samples` " + DEFAULT_SAMPLES_TYPE + ", `bucket` DateTime64(3)")) << definition;

    /// A copy of a table of version 11 gets the column: it's generated for the version of the copy.
    definition = normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries",
        normalizeNewTable("CREATE TABLE db.src ENGINE = TimeSeries SETTINGS " + versionSetting(TimeSeriesVersion::MIN_WITH_NATIVE_HISTOGRAMS - 1)));
    EXPECT_TRUE(extractInnerColumns(definition, "SAMPLES").contains("`samples` " + DEFAULT_SAMPLES_TYPE + ", `histograms` " + DEFAULT_HISTOGRAMS_TYPE + ", `bucket` DateTime64(3)")) << definition;
    EXPECT_TRUE(definition.contains(histogramsOuterColumn("DateTime64(3)"))) << definition;
}


TEST_F(NormalizeTimeSeriesDefinitionTest, SamplesEngineSettings)
{
    /// The generated engine of the samples table: one partition per month (see DEFAULT_SAMPLES_ENGINE).
    auto definition = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries");
    EXPECT_EQ(extractInnerEngine(definition, "SAMPLES"), DEFAULT_SAMPLES_ENGINE);

    /// In the earlier versions `bucket` is the start of the bucket, so the month is taken from `bucket` itself.
    for (UInt64 version = TimeSeriesVersion::MIN_WITH_BUCKETED_SAMPLES; version < TimeSeriesVersion::MIN_WITH_END_INCLUSIVE_BUCKETS; ++version)
    {
        EXPECT_TRUE(extractInnerEngine(normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS " + versionSetting(version)), "SAMPLES")
            .contains("PARTITION BY toYYYYMM(toDateTime(bucket, 'UTC')) ")) << version;
    }

    /// `samples_partition_by` and the `*_index_granularity*` settings override the engine declaration.
    definition = normalizeNewTable(
        "CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS samples_partition_by = 'toStartOfWeek(bucket)', samples_index_granularity = 1024, samples_index_granularity_bytes = 65536 "
        "SAMPLES ENGINE = AggregatingMergeTree PARTITION BY toYYYYMM(bucket) ORDER BY (id, bucket) SETTINGS index_granularity = 2048");
    EXPECT_EQ(extractInnerEngine(definition, "SAMPLES"),
        "AggregatingMergeTree PARTITION BY toStartOfWeek(bucket) ORDER BY (id, bucket) SETTINGS index_granularity = 1024, index_granularity_bytes = 65536"
        + DEFAULT_SAMPLES_MERGE_TREE_SETTINGS);

    /// A declared partition key is kept.
    definition = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SAMPLES ENGINE = AggregatingMergeTree PARTITION BY toYYYYMM(bucket)");
    EXPECT_EQ(extractInnerEngine(definition, "SAMPLES"),
        "AggregatingMergeTree PARTITION BY toYYYYMM(bucket) ORDER BY (id, bucket) SETTINGS index_granularity = 256, index_granularity_bytes = 262144"
        + DEFAULT_SAMPLES_MERGE_TREE_SETTINGS);

    /// The samples tables require an aggregating engine: the rows of the same series and bucket are merged.
    for (const String & engine : {"MergeTree", "ReplacingMergeTree", "Memory", "ReplicatedMergeTree('/clickhouse/tables/{shard}/ts_samples', '{replica}')"})
    {
        EXPECT_EQ(getExceptionCode([&] { normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SAMPLES ENGINE = " + engine); }), ErrorCodes::INCORRECT_QUERY) << engine;
        EXPECT_EQ(getExceptionCode([&] { normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries RECENT SAMPLES ENGINE = " + engine); }), ErrorCodes::INCORRECT_QUERY) << engine;
    }
    definition = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SAMPLES ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{shard}/ts_samples', '{replica}')");
    EXPECT_TRUE(extractInnerEngine(definition, "SAMPLES").starts_with("ReplicatedAggregatingMergeTree('/clickhouse/tables/{shard}/ts_samples', '{replica}') ")) << definition;
}


TEST_F(NormalizeTimeSeriesDefinitionTest, RecentSamplesEngineSettings)
{
    /// `recent_samples_partition_by` and the `recent_samples_index_granularity*` settings override the engine declaration,
    /// and the TTL always comes from `recent_samples_ttl_seconds`: it counts from the end of the bucket.
    auto definition = normalizeNewTable(
        "CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 3600, recent_samples_partition_by = 'toStartOfHour(bucket)', "
        "recent_samples_index_granularity = 1024, recent_samples_index_granularity_bytes = 65536 "
        "RECENT SAMPLES ENGINE = AggregatingMergeTree PARTITION BY toYYYYMM(bucket) ORDER BY (id, bucket) TTL toDateTime(bucket) + toIntervalSecond(1) SETTINGS index_granularity = 2048");
    EXPECT_EQ(extractInnerEngine(definition, "RECENT SAMPLES"),
        "AggregatingMergeTree PARTITION BY toStartOfHour(bucket) ORDER BY (id, bucket) TTL toDateTime(bucket) + toIntervalSecond(3600) "
        "SETTINGS index_granularity = 1024, index_granularity_bytes = 65536, ttl_only_drop_parts = 1" + DEFAULT_RECENT_SAMPLES_MERGE_TREE_SETTINGS);

    /// A declared partition key is kept.
    definition = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries RECENT SAMPLES ENGINE = AggregatingMergeTree PARTITION BY toYYYYMM(bucket)");
    EXPECT_EQ(extractInnerEngine(definition, "RECENT SAMPLES"),
        "AggregatingMergeTree PARTITION BY toYYYYMM(bucket) ORDER BY (id, bucket) TTL toDateTime(bucket) + toIntervalSecond(345600) "
        "SETTINGS index_granularity = 256, index_granularity_bytes = 131072, ttl_only_drop_parts = 1" + DEFAULT_RECENT_SAMPLES_MERGE_TREE_SETTINGS);

    /// In the earlier versions `bucket` is the start of the bucket: the partition key takes it as is, and the TTL adds the step of the buckets.
    for (UInt64 version = TimeSeriesVersion::MIN_WITH_BUCKETED_SAMPLES; version < TimeSeriesVersion::MIN_WITH_END_INCLUSIVE_BUCKETS; ++version)
    {
        const String engine = extractInnerEngine(normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS " + versionSetting(version)), "RECENT SAMPLES");
        EXPECT_TRUE(engine.contains("PARTITION BY toStartOfInterval(toDateTime(bucket, 'UTC'), toIntervalHour(5)) ")) << version;
        EXPECT_TRUE(engine.contains("TTL toDateTime(bucket) + toIntervalSecond(346500) ")) << version;
    }

    /// The default partition key is spelled by the version: the timezone is named only from the version that introduced it,
    /// so an earlier version keeps generating the expression it always generated.
    for (UInt64 version : {7, 8, 9, 10})
    {
        const String time = (version >= 9) ? "toDateTime(timestamp, 'UTC')" : "toDateTime(timestamp)";
        EXPECT_EQ(extractInnerEngine(normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = " + std::to_string(version)), "RECENT SAMPLES"),
            "MergeTree PARTITION BY toStartOfInterval(" + time + ", toIntervalHour(5)) ORDER BY (id, timestamp) "
            "TTL toDateTime(timestamp) + toIntervalSecond(345600) SETTINGS index_granularity = 8192, ttl_only_drop_parts = 1") << version;
    }
    EXPECT_EQ(extractInnerEngine(normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries"), "RECENT SAMPLES"), DEFAULT_RECENT_SAMPLES_ENGINE);

    /// A copy is a new table at the latest version: the generated key of the source is recognized by its own spelling and regenerated
    /// for the buckets, and the engine of the other layout isn't kept, so a copy of a replicated source gets the generated aggregating
    /// engine of the same family without the arguments of the old engine.
    const String bucketed_replicated_engine = "Replicated" + DEFAULT_RECENT_SAMPLES_ENGINE;
    auto replicated_copy = normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries",
        normalizeNewTable("CREATE TABLE db.src ENGINE = TimeSeries SETTINGS version = 7 "
            "RECENT SAMPLES ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/ts_recent_samples', '{replica}')"));
    EXPECT_TRUE(replicated_copy.contains(latest_version_setting)) << replicated_copy;
    EXPECT_EQ(extractInnerEngine(replicated_copy, "RECENT SAMPLES"), bucketed_replicated_engine);

    /// A declared partition key is kept by a copy even when the engine has arguments.
    auto custom_partition_copy = normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries",
        normalizeNewTable("CREATE TABLE db.src ENGINE = TimeSeries "
            "RECENT SAMPLES ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{shard}/ts_recent_samples', '{replica}') "
            "PARTITION BY toYYYYMM(bucket)"));
    EXPECT_TRUE(extractInnerEngine(custom_partition_copy, "RECENT SAMPLES").contains("PARTITION BY toYYYYMM(bucket)")) << custom_partition_copy;

    /// A declared key over the `timestamp` column of an earlier version can't be kept by a copy storing buckets of samples: it's regenerated.
    custom_partition_copy = normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries",
        normalizeNewTable("CREATE TABLE db.src ENGINE = TimeSeries SETTINGS version = 10 "
            "RECENT SAMPLES ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/ts_recent_samples', '{replica}') "
            "PARTITION BY toYYYYMM(timestamp) ORDER BY (id, timestamp) TTL toDateTime(timestamp) + toIntervalSecond(100)"));
    EXPECT_EQ(extractInnerEngine(custom_partition_copy, "RECENT SAMPLES"), bucketed_replicated_engine);
}


TEST_F(NormalizeTimeSeriesDefinitionTest, NormalizationIsIdempotent)
{
    /// A stored definition is normalized again on ATTACH, and it can be replayed as a new table (e.g. on another replica):
    /// both must keep it unchanged, otherwise the generated parts would be applied twice.
    NormalizeTimeSeriesDefinitionParams params_with_external_tags;
    params_with_external_tags.external_target_columns[ViewTarget::Tags] = makeColumns({
        makeColumn("id", "UInt64", "cityHash64(tags)"),
        makeColumn("metric_name", "LowCardinality(String)"),
        makeColumn("tags", "Map(LowCardinality(String), String)")});

    const std::vector<std::pair<String, NormalizeTimeSeriesDefinitionParams>> definitions =
    {
        {"CREATE TABLE db.ts ENGINE = TimeSeries", {}},
        {"CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 12", {}},
        {"CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 11", {}},
        {"CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 10", {}},
        {"CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 9", {}},
        {"CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 8", {}},
        {"CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 7", {}},
        {"CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 6", {}},
        {"CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 5", {}},
        {"CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 4", {}},
        {"CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 3", {}},
        {"CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 2", {}},
        {"CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 1", {}},
        {"CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS tags_to_columns = {'job': 'job'}, tags_bucket_step_seconds = 3600, "
         "tags_partition_by = 'toStartOfWeek(bucket)', recent_samples_ttl_seconds = 0 "
         "TAGS INNER COLUMNS (id UInt64) TAGS ENGINE = ReplacingMergeTree ORDER BY (bucket, id) SETTINGS index_granularity = 1024", {}},
        {"CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 7, tags_to_columns = {'job': 'job'}, store_min_time_and_max_time = 0, recent_samples_ttl_seconds = 0", {}},
        {"CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS recent_samples_partition_by = 'toStartOfHour(bucket)', samples_partition_by = 'toYYYYMM(bucket)', "
         "samples_bucket_step_seconds = 60, recent_samples_bucket_step_seconds = 30, samples_index_granularity_bytes = 1024 "
         "SAMPLES INNER COLUMNS (samples SimpleAggregateFunction(timeSeriesGroupArray, Array(Tuple(timestamp DateTime64(6), value Float64))) CODEC(ZSTD(1)), extra UInt8) "
         "TAGS INNER COLUMNS (id UInt64) TAGS ENGINE = AggregatingMergeTree ORDER BY (bucket, metric_name, id) SETTINGS index_granularity = 1024", {}},
        {"CREATE TABLE db.ts ENGINE = TimeSeries SAMPLES INNER COLUMNS (samples SimpleAggregateFunction(timeSeriesGroupArray, Array(Tuple(timestamp DateTime64(6), value Float64))), "
         "CODEC samples.timestamp (DoubleDelta, ZSTD(1)), CODEC samples.value (Gorilla, ZSTD(1)))", {}},
        {"CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 10, recent_samples_partition_by = 'toStartOfHour(timestamp)' "
         "SAMPLES INNER COLUMNS (timestamp DateTime64(6) CODEC(Delta, ZSTD(1)), extra UInt8) TAGS INNER COLUMNS (id UInt64)", {}},
        {"CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 8 TAGS db.ext_tags", params_with_external_tags},
    };

    for (const auto & [query, params] : definitions)
    {
        auto stored_text = normalizeNewTable(query, params);
        EXPECT_EQ(normalizeExistingTable(stored_text), stored_text) << query;
        EXPECT_EQ(normalizeNewTable(stored_text, params), stored_text) << query;
    }
}


TEST_F(NormalizeTimeSeriesDefinitionTest, CreateAsCopiesInnerDefinitions)
{
    /// The clause `AS <other_table>` copies the inner columns and engines of the other table, except the parts generated
    /// for the other table: they are generated again for the new table from its settings, while the customized parts are copied.

    /// A customized `min_time` column of the tags table of a table of version 6 is not copied: the tags table of the new table
    /// has no such column, it is generated with a row per time bucket.
    auto definition = normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries",
        normalizeNewTable("CREATE TABLE db.src ENGINE = TimeSeries SETTINGS version = 6 TAGS INNER COLUMNS (min_time SimpleAggregateFunction(min, Nullable(DateTime64(3))) CODEC(ZSTD(1)))"));
    EXPECT_EQ(extractInnerColumns(definition, "TAGS"),
        "`id` Tuple(UInt64, LowCardinality(UUID)) DEFAULT tuple(sipHash64(metric_name), toLowCardinality(reinterpretAsUUID(sipHash128(tags)))), "
        "`metric_name` LowCardinality(String), `tags` Map(LowCardinality(String), String), `bucket` DateTime64(3)" + DEFAULT_TAGS_INDEX);
    EXPECT_EQ(extractInnerEngine(definition, "TAGS"), DEFAULT_TAGS_ENGINE);
    EXPECT_FALSE(definition.contains("TIME RANGES")) << definition;

    /// `tags_to_columns` written in the query replaces the copied one: the column of a removed tag is not copied,
    /// the column of an added tag is generated.
    definition = normalizeNewTableAs(
        "CREATE TABLE db.copy AS db.src ENGINE = TimeSeries SETTINGS tags_to_columns = {'instance': 'instance', 'region': 'region'}",
        normalizeNewTable("CREATE TABLE db.src ENGINE = TimeSeries SETTINGS tags_to_columns = {'job': 'job', 'instance': 'instance'}"));
    EXPECT_EQ(extractInnerColumns(definition, "TAGS"),
        "`id` " + DEFAULT_ID_TYPE + " DEFAULT " + DEFAULT_ID_GENERATOR + ", `metric_name` LowCardinality(String), `instance` String, `region` String, "
        "`tags` Map(LowCardinality(String), String), `bucket` DateTime64(3)" + DEFAULT_TAGS_INDEX);

    /// The source customizes the codec of `samples` and adds an extra column in the samples table, sets the `id` type,
    /// and adds settings to the tags engine; everything else is generated.
    const String src = normalizeNewTable(
        "CREATE TABLE db.src ENGINE = TimeSeries "
        "SAMPLES INNER COLUMNS (samples SimpleAggregateFunction(timeSeriesGroupArray, Array(Tuple(timestamp DateTime64(6), value Float64))) CODEC(ZSTD(1)), extra UInt8) "
        "TAGS INNER COLUMNS (id UInt64) TAGS ENGINE = ReplacingMergeTree ORDER BY (bucket, metric_name, id) SETTINGS index_granularity = 1024, min_bytes_for_wide_part = 0");

    /// The customized parts are copied, the generated parts follow the settings of the new table: a copy pinned to version 7
    /// stores `min_time`/`max_time` in the tags table without aggregation, so the tags engine is ReplacingMergeTree with them
    /// in the sorting key, and keeps its settings. The `bucket` column of the tags table of the source is not copied, and neither
    /// is the customized `samples` column: a table of version 7 stores one sample per row (the extra column is copied).
    definition = normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries SETTINGS version = 7, aggregate_min_time_and_max_time = 0", src);
    EXPECT_EQ(extractInnerColumns(definition, "SAMPLES"),
        "`id` UInt64, `timestamp` DateTime64(6) CODEC(Delta, T64, ZSTD(3)), `value` Float64 CODEC(ALP, ZSTD(3)), `extra` UInt8");
    EXPECT_EQ(extractInnerEngine(definition, "SAMPLES"), "MergeTree ORDER BY (id, timestamp) SETTINGS index_granularity = 32768");
    EXPECT_EQ(extractInnerColumns(definition, "TAGS"),
        "`id` UInt64 DEFAULT sipHash64(tags), `metric_name` LowCardinality(String), `tags` Map(LowCardinality(String), String), "
        "`min_time` Nullable(DateTime64(6)), `max_time` Nullable(DateTime64(6))" + DEFAULT_TAGS_INDEX);
    EXPECT_EQ(extractInnerEngine(definition, "TAGS"),
        "ReplacingMergeTree PRIMARY KEY metric_name ORDER BY (metric_name, id, min_time, max_time) "
        "SETTINGS index_granularity = 1024, min_bytes_for_wide_part = 0, allow_nullable_key = 1");
    EXPECT_FALSE(definition.contains("TIME RANGES")) << definition;

    /// The types declared in the query win over the types of the other table, the other types are inherited: the samples are
    /// Array(Tuple(DateTime64(6), Float32)) as declared, `id` is UInt64 as in the source. The declared samples columns replace the copied ones.
    definition = normalizeNewTableAs(
        "CREATE TABLE db.copy AS db.src ENGINE = TimeSeries SAMPLES INNER COLUMNS (samples SimpleAggregateFunction(timeSeriesGroupArray, Array(Tuple(timestamp DateTime64(6), value Float32))))", src);
    EXPECT_EQ(extractInnerColumns(definition, "SAMPLES"),
        "`id` UInt64, `samples` SimpleAggregateFunction(timeSeriesGroupArray, Array(Tuple(timestamp DateTime64(6), value Float32))), "
        "`histograms` " + histogramsInnerType("DateTime64(6)") + ", `bucket` DateTime64(6)" + DEFAULT_TIMESTAMP_CODEC
        + ", `min_time` SimpleAggregateFunction(min, DateTime64(6))" + DEFAULT_TIMESTAMP_CODEC
        + ", `max_time` SimpleAggregateFunction(max, DateTime64(6))" + DEFAULT_TIMESTAMP_CODEC + DEFAULT_HISTOGRAMS_CODECS);
    EXPECT_TRUE(extractInnerColumns(definition, "RECENT SAMPLES").contains("`id` UInt64, `samples` SimpleAggregateFunction(timeSeriesGroupArray, Array(Tuple(timestamp DateTime64(6), value Float32)))")) << definition;
    EXPECT_EQ(extractInnerColumns(definition, "TAGS"),
        "`id` UInt64 DEFAULT sipHash64(tags), `metric_name` LowCardinality(String), `tags` Map(LowCardinality(String), String), "
        "`bucket` DateTime64(6)" + DEFAULT_TAGS_INDEX);
    EXPECT_EQ(extractInnerEngine(definition, "TAGS"),
        "ReplacingMergeTree PARTITION BY toYYYYMM(toDateTime64(bucket, 0, 'UTC') - 1) PRIMARY KEY (bucket, metric_name) ORDER BY (bucket, metric_name, id) "
        "SETTINGS index_granularity = 1024, min_bytes_for_wide_part = 0" + DEFAULT_TAGS_MERGE_TREE_SETTINGS);

    /// The inner columns of the other table are not copied for a target replaced with an external table, the types come
    /// from the external table: `timestamp` is DateTime64(3) in the source and DateTime64(6) in the external table.
    NormalizeTimeSeriesDefinitionParams params;
    params.external_target_columns[ViewTarget::Samples] = makeColumns(
        {makeColumn("id", "UInt64"), makeColumn("timestamp", "DateTime64(6)"), makeColumn("value", "Float64")});
    definition = normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries SETTINGS version = 8 SAMPLES db.ext_data",
        normalizeNewTable("CREATE TABLE db.src ENGINE = TimeSeries "
            "SAMPLES INNER COLUMNS (samples SimpleAggregateFunction(timeSeriesGroupArray, Array(Tuple(timestamp DateTime64(3), value Float64))) CODEC(ZSTD(5)))"), params);
    EXPECT_FALSE(definition.contains("ext_data SAMPLES INNER COLUMNS")) << definition;
    EXPECT_EQ(extractInnerColumns(definition, "RECENT SAMPLES"), "`id` UInt64, `timestamp` DateTime64(6) CODEC(Delta, T64, ZSTD(3)), `value` Float64 CODEC(ALP, ZSTD(3))");

    /// The engine of the tags table isn't kept when the copy generates another engine kind: the source aggregates `min_time`
    /// and `max_time` in the tags table with `ReplicatedAggregatingMergeTree`, the copy doesn't store them
    /// and gets the replacing engine of the same family without the arguments of the old engine.
    definition = normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries",
        normalizeNewTable("CREATE TABLE db.src ENGINE = TimeSeries SETTINGS version = 7 "
            "TAGS ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{shard}/ts_tags', '{replica}')"));
    EXPECT_EQ(extractInnerEngine(definition, "TAGS"), "Replicated" + DEFAULT_TAGS_ENGINE);

    /// A declared key over `min_time` of the tags table of an earlier version can't be kept by a copy
    /// whose tags table has no such column: the key is regenerated.
    definition = normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries",
        normalizeNewTable("CREATE TABLE db.src ENGINE = TimeSeries SETTINGS version = 7, aggregate_min_time_and_max_time = 0 "
            "TAGS ENGINE = ReplacingMergeTree ORDER BY (id, min_time) SETTINGS allow_nullable_key = 1"));
    EXPECT_TRUE(extractInnerEngine(definition, "TAGS").starts_with(
        "ReplacingMergeTree PARTITION BY toYYYYMM(toDateTime64(bucket, 0, 'UTC') - 1) PRIMARY KEY (bucket, metric_name) ORDER BY (bucket, metric_name, id) ")) << definition;
}


TEST_F(NormalizeTimeSeriesDefinitionTest, CreateAsMergesSettings)
{
    /// The clause `AS <other_table>` copies the settings of the other table. A `SETTINGS` clause written in the query
    /// doesn't replace them: the settings are merged by name, so a written setting overrides the copied one, a written
    /// setting the other table doesn't have is added, and the rest of the other table's settings are still copied.
    const String src = normalizeNewTable(
        "CREATE TABLE db.src ENGINE = TimeSeries SETTINGS tags_to_columns = {'job': 'job'}, recent_samples_ttl_seconds = 0");

    const String tags_with_job = "`id` " + DEFAULT_ID_TYPE + " DEFAULT " + DEFAULT_ID_GENERATOR
        + ", `metric_name` LowCardinality(String), `job` String, `tags` Map(LowCardinality(String), String), `bucket` DateTime64(3)" + DEFAULT_TAGS_INDEX;

    /// Without a `SETTINGS` clause: `job` comes from the copied `tags_to_columns`,
    /// and there is no recent samples table because the copied `recent_samples_ttl_seconds` is 0.
    auto definition = normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries", src);
    EXPECT_EQ(extractInnerColumns(definition, "TAGS"), tags_with_job);
    EXPECT_FALSE(definition.contains("RECENT SAMPLES")) << definition;

    /// The written `recent_samples_ttl_seconds` overrides the copied one so the recent samples table appears,
    /// the written `tags_index_granularity` is added, and `tags_to_columns` is still copied.
    definition = normalizeNewTableAs(
        "CREATE TABLE db.copy AS db.src ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 345600, tags_index_granularity = 4096", src);
    EXPECT_EQ(extractInnerColumns(definition, "TAGS"), tags_with_job);
    EXPECT_EQ(extractInnerColumns(definition, "RECENT SAMPLES"), DEFAULT_SAMPLES_COLUMNS);
    EXPECT_TRUE(extractInnerEngine(definition, "TAGS").contains("index_granularity = 4096")) << definition;

    /// A setting written as `name = DEFAULT` is a mention of that setting too, so the value of the other table is not
    /// copied for it: the setting gets its default value and the recent samples table appears, while `tags_to_columns` is still copied.
    definition = normalizeNewTableAs(
        "CREATE TABLE db.copy AS db.src ENGINE = TimeSeries SETTINGS tags_index_granularity = 4096, recent_samples_ttl_seconds = DEFAULT", src);
    EXPECT_EQ(extractInnerColumns(definition, "TAGS"), tags_with_job);
    EXPECT_EQ(extractInnerColumns(definition, "RECENT SAMPLES"), DEFAULT_SAMPLES_COLUMNS);

    /// A written value wins over a reset of the same setting, so there is no recent samples table.
    definition = normalizeNewTableAs(
        "CREATE TABLE db.copy AS db.src ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0, recent_samples_ttl_seconds = DEFAULT", src);
    EXPECT_EQ(extractInnerColumns(definition, "TAGS"), tags_with_job);
    EXPECT_FALSE(definition.contains("RECENT SAMPLES")) << definition;
}


TEST_F(NormalizeTimeSeriesDefinitionTest, CreateAsTableWithExternalTargetTables)
{
    /// The stored definition of a table with external target tables keeps the `id` type in the `id_type` setting,
    /// so the columns of the external tables are not needed to create a table `AS` that table.
    const String src = "CREATE TABLE db.src (`time_series` Array(Tuple(DateTime64(6), Float64))) ENGINE = TimeSeries "
        "SETTINGS id_type = 'UInt64', id_generator = 'sipHash64(tags)', version = 2, recent_samples_ttl_seconds = 345600 "
        "SAMPLES db.ext_samples RECENT SAMPLES db.ext_recent_samples TAGS db.ext_tags METRIC FAMILIES db.ext_metric_families";

    auto definition = normalizeNewTableAs(
        "CREATE TABLE db.copy AS db.src ENGINE = TimeSeries "
        "SAMPLES INNER COLUMNS (extra UInt8) RECENT SAMPLES INNER COLUMNS (extra UInt8) TAGS INNER COLUMNS (extra UInt8) METRIC FAMILIES INNER COLUMNS (extra UInt8)",
        src);

    /// The copy gets the latest version, which has no settings `id_type` and `id_generator` (see TimeSeriesVersion.h):
    /// the `id` type is inherited, the expression generating identifiers is generated for it.
    EXPECT_FALSE(definition.contains("id_type")) << definition;
    EXPECT_FALSE(definition.contains("id_generator")) << definition;
    /// The copy gets the latest version, so the column with samples is named `samples` (see SamplesOuterColumnNameDependsOnVersion).
    EXPECT_TRUE(definition.contains("`samples` Array(Tuple(DateTime64(6), Float64))")) << definition;
    EXPECT_TRUE(extractInnerColumns(definition, "SAMPLES").starts_with("`id` UInt64, `samples` SimpleAggregateFunction(timeSeriesGroupArray, Array(Tuple(timestamp DateTime64(6), value Float64)))")) << definition;
    EXPECT_TRUE(extractInnerColumns(definition, "SAMPLES").contains(", `extra` UInt8")) << definition;
    EXPECT_EQ(extractInnerColumns(definition, "TAGS"),
        "`id` UInt64 DEFAULT sipHash64(tags), `metric_name` LowCardinality(String), `tags` Map(LowCardinality(String), String), "
        "`bucket` DateTime64(6), `extra` UInt8" + DEFAULT_TAGS_INDEX);
    /// The copy gets the latest version, whose tags table has the `bucket` column, and which has no time ranges table.
    EXPECT_FALSE(definition.contains("TIME RANGES")) << definition;
    EXPECT_FALSE(definition.contains("ext_")) << definition;

    /// The external target tables of the other table are not copied: the new table gets generated inner tables instead,
    /// with the types of the other table.
    definition = normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries", src);
    EXPECT_FALSE(definition.contains("ext_")) << definition;
    EXPECT_FALSE(definition.contains("id_type")) << definition;
    EXPECT_FALSE(definition.contains("id_generator")) << definition;
    EXPECT_TRUE(extractInnerColumns(definition, "SAMPLES").starts_with("`id` UInt64, `samples` SimpleAggregateFunction(timeSeriesGroupArray, Array(Tuple(timestamp DateTime64(6), value Float64)))")) << definition;
    EXPECT_EQ(extractInnerEngine(definition, "SAMPLES"), DEFAULT_SAMPLES_ENGINE);
    EXPECT_EQ(extractInnerColumns(definition, "TAGS"),
        "`id` UInt64 DEFAULT sipHash64(tags), `metric_name` LowCardinality(String), `tags` Map(LowCardinality(String), String), "
        "`bucket` DateTime64(6)" + DEFAULT_TAGS_INDEX);
    EXPECT_EQ(extractInnerEngine(definition, "TAGS"), DEFAULT_TAGS_ENGINE);
    EXPECT_EQ(extractInnerColumns(definition, "METRIC FAMILIES"), DEFAULT_METRIC_FAMILIES_COLUMNS);
    EXPECT_EQ(extractInnerEngine(definition, "METRIC FAMILIES"), DEFAULT_METRIC_FAMILIES_ENGINE);
}


TEST_F(NormalizeTimeSeriesDefinitionTest, CreateAsTableWithAnotherIdType)
{
    const String src = "CREATE TABLE db.src ENGINE = TimeSeries SETTINGS id_type = 'UInt64', id_generator = 'cityHash64(tags)', version = 2, recent_samples_ttl_seconds = 345600 "
        "SAMPLES INNER COLUMNS (`id` UInt64) TAGS INNER COLUMNS (`id` UInt64)";

    /// The copy gets the latest version, which has no settings `id_type` and `id_generator` (see TimeSeriesVersion.h):
    /// the `id` type is inherited, the expression generating identifiers is generated for it.
    auto definition = normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries", src);
    EXPECT_FALSE(definition.contains("id_type")) << definition;
    EXPECT_FALSE(definition.contains("id_generator")) << definition;
    EXPECT_FALSE(definition.contains("cityHash64")) << definition;
    EXPECT_TRUE(extractInnerColumns(definition, "TAGS").starts_with("`id` UInt64 DEFAULT sipHash64(tags), ")) << definition;

    /// A copy pinned to a version with the settings copies them if the `id` type stays the same.
    definition = normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries SETTINGS version = 8", src);
    EXPECT_TRUE(definition.contains("id_type = 'UInt64'")) << definition;
    EXPECT_TRUE(definition.contains("id_generator = 'cityHash64(tags)'")) << definition;
    EXPECT_TRUE(extractInnerColumns(definition, "TAGS").starts_with("`id` UInt64, ")) << definition;

    definition = normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries TAGS INNER COLUMNS (id UUID)", src);
    EXPECT_FALSE(definition.contains("id_type")) << definition;
    EXPECT_FALSE(definition.contains("id_generator")) << definition;
    EXPECT_TRUE(extractInnerColumns(definition, "TAGS").starts_with("`id` UUID DEFAULT reinterpretAsUUID(sipHash128(tags)), ")) << definition;
    EXPECT_TRUE(extractInnerColumns(definition, "SAMPLES").starts_with("`id` UUID, ")) << definition;
}


TEST_F(NormalizeTimeSeriesDefinitionTest, EarlierVersionDoesNotRecordIdType)
{
    NormalizeTimeSeriesDefinitionParams params;
    params.external_target_columns[ViewTarget::Tags] = makeColumns({
        makeColumn("id", "UInt64"),
        makeColumn("metric_name", "LowCardinality(String)"),
        makeColumn("tags", "Map(LowCardinality(String), String)"),
        makeColumn("min_time", "Nullable(DateTime64(3))"),
        makeColumn("max_time", "Nullable(DateTime64(3))")});

    /// A table pinned to version 1 is defined the way version 1 did it: an older server must be able to read it.
    auto definition = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 1 TAGS db.ext_tags", params);
    EXPECT_TRUE(definition.contains("version = 1")) << definition;
    EXPECT_FALSE(definition.contains("id_type")) << definition;
    EXPECT_FALSE(definition.contains("id_generator")) << definition;
    EXPECT_EQ(extractInnerColumns(definition, "SAMPLES"), "`id` UInt64, `timestamp` DateTime64(3) CODEC(Delta, T64, ZSTD(3)), `value` Float64 CODEC(ALP, ZSTD(3))");

    definition = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 1, id_generator = 'sipHash64(tags)' TAGS INNER COLUMNS (id UInt64)");
    EXPECT_FALSE(definition.contains("id_type")) << definition;

    /// The setting itself is rejected for an earlier version.
    EXPECT_EQ(getExceptionCode([]
    {
        normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 1, id_type = 'UInt64'");
    }), ErrorCodes::INVALID_SETTING_VALUE);

    /// The `id_type` copied from the other table is dropped if this table is pinned to an earlier version,
    /// while the `id` type is still inherited from it.
    definition = normalizeNewTableAs(
        "CREATE TABLE db.copy AS db.src ENGINE = TimeSeries SETTINGS version = 1 "
        "SAMPLES INNER COLUMNS (extra UInt8) TAGS INNER COLUMNS (extra UInt8) METRIC FAMILIES INNER COLUMNS (extra UInt8)",
        "CREATE TABLE db.src (`time_series` Array(Tuple(DateTime64(3), Float64))) ENGINE = TimeSeries "
        "SETTINGS id_type = 'UInt64', id_generator = 'sipHash64(tags)', version = 2, recent_samples_ttl_seconds = 0 "
        "SAMPLES db.ext_samples TAGS db.ext_tags METRIC FAMILIES db.ext_metric_families");
    EXPECT_TRUE(definition.contains("version = 1")) << definition;
    EXPECT_FALSE(definition.contains("id_type")) << definition;
    EXPECT_TRUE(definition.contains("id_generator = 'sipHash64(tags)'")) << definition;
    EXPECT_TRUE(extractInnerColumns(definition, "SAMPLES").starts_with("`id` UInt64, ")) << definition;
    EXPECT_TRUE(extractInnerColumns(definition, "TAGS").starts_with("`id` UInt64, `metric_name` ")) << definition;
}


TEST_F(NormalizeTimeSeriesDefinitionTest, DeduplicationCacheSettings)
{
    const std::vector<String> settings = {"metric_families_deduplication_cache_size_bytes", "metric_families_deduplication_cache_expiration_seconds",
                                          "tags_deduplication_cache_size_bytes", "tags_deduplication_cache_expiration_seconds"};

    /// The settings are recorded, rejected for an earlier version, and dropped from a copy pinned to an earlier version.
    auto definition = normalizeNewTable(
        "CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS metric_families_deduplication_cache_size_bytes = 10, "
        "metric_families_deduplication_cache_expiration_seconds = 10, tags_deduplication_cache_size_bytes = 10, tags_deduplication_cache_expiration_seconds = 10");
    auto copy = normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries SETTINGS version = 6", definition);
    for (const auto & setting : settings)
    {
        EXPECT_TRUE(definition.contains(setting + " = 10")) << definition;
        EXPECT_FALSE(copy.contains(setting)) << copy;
        EXPECT_EQ(getExceptionCode([&] { normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 6, store_min_time_and_max_time = 0, " + setting + " = 10"); }), ErrorCodes::INVALID_SETTING_VALUE) << setting;
    }

    /// A copy of the latest version keeps the settings of the tags cache: its tags table doesn't store `min_time` and `max_time`.
    copy = normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries", definition);
    for (const auto & setting : settings)
        EXPECT_TRUE(copy.contains(setting + " = 10")) << copy;

    /// In a table of an earlier version the cache of the tags table is useless when every insert changes `min_time` and `max_time`:
    /// enabling it is rejected, an explicit zero is harmless, and its settings are dropped from a copy which stores these columns.
    EXPECT_EQ(getExceptionCode([] { normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 7, tags_deduplication_cache_size_bytes = 10"); }), ErrorCodes::INVALID_SETTING_VALUE);
    EXPECT_TRUE(normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 7, tags_deduplication_cache_size_bytes = 0").contains("tags_deduplication_cache_size_bytes = 0"));
    copy = normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries SETTINGS version = 7", definition);
    EXPECT_FALSE(copy.contains("tags_deduplication_cache")) << copy;
    EXPECT_TRUE(copy.contains("metric_families_deduplication_cache_size_bytes = 10")) << copy;

    /// The settings of the tags cache are kept by a copy which inherits `store_min_time_and_max_time = 0` from the old table,
    /// also when that setting follows another setting removed from the copied ones.
    definition = normalizeNewTable(
        "CREATE TABLE db.src ENGINE = TimeSeries SETTINGS version = 7, filter_by_min_time_and_max_time = 0, store_min_time_and_max_time = 0, "
        "tags_deduplication_cache_size_bytes = 10");
    copy = normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries SETTINGS version = 7", definition);
    EXPECT_TRUE(copy.contains("store_min_time_and_max_time = 0")) << copy;
    EXPECT_TRUE(copy.contains("tags_deduplication_cache_size_bytes = 10")) << copy;
}


TEST_F(NormalizeTimeSeriesDefinitionTest, BucketedSamples)
{
    /// The steps of the buckets are pinned, the explicit values are kept.
    auto definition = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS samples_bucket_step_seconds = 60, recent_samples_bucket_step_seconds = 30");
    EXPECT_TRUE(definition.contains("samples_bucket_step_seconds = 60")) << definition;
    EXPECT_TRUE(definition.contains("recent_samples_bucket_step_seconds = 30")) << definition;
    EXPECT_TRUE(extractInnerEngine(definition, "RECENT SAMPLES").contains("TTL toDateTime(bucket) + toIntervalSecond(345600)")) << definition;

    /// The step of the buckets of the recent samples table isn't pinned without the table.
    definition = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0");
    EXPECT_TRUE(definition.contains("samples_bucket_step_seconds = 3600")) << definition;
    EXPECT_FALSE(definition.contains("recent_samples_bucket_step_seconds")) << definition;
    EXPECT_EQ(getExceptionCode([] { normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0, recent_samples_bucket_step_seconds = 60"); }), ErrorCodes::INVALID_SETTING_VALUE);
    EXPECT_EQ(getExceptionCode([] { normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0, recent_samples_index_granularity_bytes = 1024"); }), ErrorCodes::INVALID_SETTING_VALUE);

    /// The step must be positive and not too big.
    EXPECT_EQ(getExceptionCode([] { normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS samples_bucket_step_seconds = 0"); }), ErrorCodes::INVALID_SETTING_VALUE);
    EXPECT_EQ(getExceptionCode([] { normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS recent_samples_bucket_step_seconds = 4294967296"); }), ErrorCodes::INVALID_SETTING_VALUE);

    /// The clause `AS <other_table>` doesn't copy the version: a copy of a table of version 10 stores buckets of samples,
    /// the generated columns and engines of the other layout are regenerated, the settings of the buckets get the defaults.
    definition = normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries",
        normalizeNewTable("CREATE TABLE db.src ENGINE = TimeSeries SETTINGS version = 10, samples_index_granularity = 65536 SAMPLES INNER COLUMNS (extra UInt8)"));
    EXPECT_TRUE(definition.contains(latest_version_setting)) << definition;
    EXPECT_TRUE(definition.contains("samples_bucket_step_seconds = 3600")) << definition;
    EXPECT_TRUE(extractInnerColumns(definition, "SAMPLES").contains("`samples` " + DEFAULT_SAMPLES_TYPE + ", `histograms` " + DEFAULT_HISTOGRAMS_TYPE + ", `bucket` DateTime64(3)")) << definition;
    EXPECT_TRUE(extractInnerColumns(definition, "SAMPLES").contains(", `extra` UInt8" + DEFAULT_SAMPLES_CODECS + DEFAULT_HISTOGRAMS_CODECS)) << definition;
    EXPECT_FALSE(extractInnerColumns(definition, "SAMPLES").contains("`timestamp`")) << definition;
    EXPECT_TRUE(extractInnerColumns(definition, "RECENT SAMPLES").contains("`samples` " + DEFAULT_SAMPLES_TYPE + ", `histograms` " + DEFAULT_HISTOGRAMS_TYPE + ", `bucket` DateTime64(3)")) << definition;
    EXPECT_FALSE(extractInnerColumns(definition, "RECENT SAMPLES").contains("`timestamp`")) << definition;
    EXPECT_EQ(extractInnerEngine(definition, "SAMPLES"),
        "AggregatingMergeTree PARTITION BY toYYYYMM(toDateTime64(bucket, 0, 'UTC') - 1) ORDER BY (id, bucket) SETTINGS index_granularity = 65536, index_granularity_bytes = 262144"
        + DEFAULT_SAMPLES_MERGE_TREE_SETTINGS);
    EXPECT_EQ(extractInnerEngine(definition, "RECENT SAMPLES"), DEFAULT_RECENT_SAMPLES_ENGINE);
}


TEST_F(NormalizeTimeSeriesDefinitionTest, BucketedTags)
{
    /// The last version whose tags table has one row per time series (see TimeSeriesVersion.h).
    const String earlier_version_setting = versionSetting(TimeSeriesVersion::MIN_WITH_BUCKETED_TAGS - 1);

    /// The default definition of the tags table with a row per time bucket is checked in DefaultDefinition.

    /// The step of the buckets is pinned, an explicit value is kept, and the `bucket` column has the type of the timestamps.
    auto definition = normalizeNewTable(
        "CREATE TABLE db.ts (samples Array(Tuple(DateTime64(6), Float64))) ENGINE = TimeSeries SETTINGS tags_bucket_step_seconds = 3600");
    EXPECT_TRUE(definition.contains("tags_bucket_step_seconds = 3600")) << definition;
    EXPECT_TRUE(extractInnerColumns(definition, "TAGS").contains("`bucket` DateTime64(6)")) << definition;
    EXPECT_EQ(extractInnerEngine(definition, "TAGS"), DEFAULT_TAGS_ENGINE);

    /// The step must be positive and not too big.
    EXPECT_EQ(getExceptionCode([] { normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS tags_bucket_step_seconds = 0"); }), ErrorCodes::INVALID_SETTING_VALUE);
    EXPECT_EQ(getExceptionCode([] { normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS tags_bucket_step_seconds = 4294967296"); }), ErrorCodes::INVALID_SETTING_VALUE);

    /// `tags_partition_by` overrides the partition key of the engine declaration, a declared one is kept if the setting is not set.
    definition = normalizeNewTable(
        "CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS tags_partition_by = 'toStartOfWeek(bucket)' "
        "TAGS ENGINE = ReplacingMergeTree PARTITION BY toYYYYMM(bucket)");
    EXPECT_TRUE(definition.contains("tags_partition_by = 'toStartOfWeek(bucket)'")) << definition;
    EXPECT_EQ(extractInnerEngine(definition, "TAGS"),
        "ReplacingMergeTree PARTITION BY toStartOfWeek(bucket) PRIMARY KEY (bucket, metric_name) ORDER BY (bucket, metric_name, id) SETTINGS index_granularity = 8192"
        + DEFAULT_TAGS_MERGE_TREE_SETTINGS);

    definition = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries TAGS ENGINE = ReplacingMergeTree PARTITION BY toYYYYMM(bucket)");
    EXPECT_EQ(extractInnerEngine(definition, "TAGS"),
        "ReplacingMergeTree PARTITION BY toYYYYMM(bucket) PRIMARY KEY (bucket, metric_name) ORDER BY (bucket, metric_name, id) SETTINGS index_granularity = 8192"
        + DEFAULT_TAGS_MERGE_TREE_SETTINGS);

    /// An engine of another family has no partition key, so the setting is rejected for it.
    EXPECT_TRUE(extractInnerEngine(normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries TAGS ENGINE = Memory"), "TAGS").starts_with("Memory"));
    EXPECT_EQ(getExceptionCode([]
    {
        normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS tags_partition_by = 'toStartOfWeek(bucket)' TAGS ENGINE = Memory");
    }), ErrorCodes::INVALID_SETTING_VALUE);

    /// The time ranges table and its setting belong to the earlier versions.
    EXPECT_EQ(getExceptionCode([] { normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS store_time_ranges = 0"); }), ErrorCodes::INVALID_SETTING_VALUE);
    EXPECT_EQ(getExceptionCode([] { normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS store_time_ranges = 1"); }), ErrorCodes::INVALID_SETTING_VALUE);
    EXPECT_EQ(getExceptionCode([]
    {
        normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries TIME RANGES INNER ENGINE = AggregatingMergeTree");
    }), ErrorCodes::INCORRECT_QUERY);

    /// The settings of the buckets of the tags table are rejected for the earlier versions.
    for (const String & setting : {"tags_bucket_step_seconds = 3600", "tags_partition_by = 'toYYYYMM(bucket)'"})
    {
        EXPECT_EQ(getExceptionCode([&]
        {
            normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS " + earlier_version_setting + ", " + setting);
        }), ErrorCodes::INVALID_SETTING_VALUE) << setting;
    }

    /// The name `bucket` can't be used for the column of a tag.
    EXPECT_EQ(getExceptionCode([]
    {
        normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS tags_to_columns = {'bucket': 'bucket'}");
    }), ErrorCodes::INVALID_SETTING_VALUE);

    /// The clause `AS <other_table>` doesn't copy the version: a copy of a table of an earlier version gets the tags table
    /// with a row per time bucket and no time ranges table, the keys of the tags engine are generated again and its settings are
    /// copied, and `store_time_ranges` isn't copied.
    definition = normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries",
        normalizeNewTable("CREATE TABLE db.src ENGINE = TimeSeries SETTINGS " + earlier_version_setting + ", store_time_ranges = 0 "
            "TAGS ENGINE = ReplacingMergeTree SETTINGS min_bytes_for_wide_part = 0"));
    EXPECT_TRUE(definition.contains(latest_version_setting)) << definition;
    EXPECT_TRUE(definition.contains("tags_bucket_step_seconds = 86400")) << definition;
    EXPECT_FALSE(definition.contains("store_time_ranges")) << definition;
    EXPECT_FALSE(definition.contains("TIME RANGES")) << definition;
    EXPECT_EQ(extractInnerColumns(definition, "TAGS"),
        "`id` Tuple(UInt64, LowCardinality(UUID)) DEFAULT tuple(sipHash64(metric_name), toLowCardinality(reinterpretAsUUID(sipHash128(tags)))), "
        "`metric_name` LowCardinality(String), `tags` Map(LowCardinality(String), String), `bucket` DateTime64(3)" + DEFAULT_TAGS_INDEX);
    EXPECT_EQ(extractInnerEngine(definition, "TAGS"),
        "ReplacingMergeTree PARTITION BY toYYYYMM(toDateTime64(bucket, 0, 'UTC') - 1) PRIMARY KEY (bucket, metric_name) ORDER BY (bucket, metric_name, id) "
        "SETTINGS min_bytes_for_wide_part = 0, index_granularity = 8192" + DEFAULT_TAGS_MERGE_TREE_SETTINGS);

    /// A copy pinned to an earlier version drops the `bucket` column, the generated keys of the tags engine
    /// and the settings of the buckets of the tags table.
    definition = normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries SETTINGS " + earlier_version_setting,
        normalizeNewTable("CREATE TABLE db.src ENGINE = TimeSeries SETTINGS tags_bucket_step_seconds = 3600, tags_partition_by = 'toStartOfWeek(bucket)'"));
    EXPECT_FALSE(definition.contains("tags_bucket_step_seconds")) << definition;
    EXPECT_FALSE(definition.contains("tags_partition_by")) << definition;
    EXPECT_FALSE(extractInnerColumns(definition, "TAGS").contains("`bucket`")) << definition;
    EXPECT_EQ(extractInnerEngine(definition, "TAGS"), "ReplacingMergeTree PRIMARY KEY metric_name ORDER BY (metric_name, id) SETTINGS index_granularity = 8192");
}


TEST_F(NormalizeTimeSeriesDefinitionTest, SamplesSubcolumnCodecs)
{
    /// The generated `samples` column has no codec of its own, the codecs are declared for the elements of its tuples (see DEFAULT_SAMPLES_CODECS).
    auto definition = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries");
    EXPECT_EQ(extractInnerColumns(definition, "SAMPLES"), DEFAULT_SAMPLES_COLUMNS);
    EXPECT_EQ(extractInnerColumns(definition, "RECENT SAMPLES"), DEFAULT_SAMPLES_COLUMNS);

    /// A declared `samples` column keeps its own codec and gets no codecs for its elements; the recent samples table is generated as usual.
    definition = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SAMPLES INNER COLUMNS (samples " + DEFAULT_SAMPLES_TYPE + " CODEC(ZSTD(5)))");
    EXPECT_TRUE(extractInnerColumns(definition, "SAMPLES").contains("`samples` " + DEFAULT_SAMPLES_TYPE + " CODEC(ZSTD(5)), `histograms` " + DEFAULT_HISTOGRAMS_TYPE + ", `bucket` DateTime64(3)")) << definition;
    EXPECT_FALSE(extractInnerColumns(definition, "SAMPLES").contains("CODEC `samples")) << definition;
    EXPECT_EQ(extractInnerColumns(definition, "RECENT SAMPLES"), DEFAULT_SAMPLES_COLUMNS);

    /// The codecs declared for the elements of a declared `samples` column are kept.
    const String declared_codecs = ", CODEC `samples.timestamp` (DoubleDelta, ZSTD(1)), CODEC `samples.value` (Gorilla, ZSTD(1))";
    const String src = normalizeNewTable(
        "CREATE TABLE db.src ENGINE = TimeSeries SAMPLES INNER COLUMNS (samples " + DEFAULT_SAMPLES_TYPE + ", "
        "CODEC samples.timestamp (DoubleDelta, ZSTD(1)), CODEC samples.value (Gorilla, ZSTD(1)))");
    EXPECT_TRUE(extractInnerColumns(src, "SAMPLES").ends_with(declared_codecs + DEFAULT_HISTOGRAMS_CODECS)) << src;
    EXPECT_FALSE(extractInnerColumns(src, "SAMPLES").contains(DEFAULT_SAMPLES_CODECS)) << src;

    /// A copy keeps the declared codecs of the source, and the generated codecs are generated again without duplicates.
    definition = normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries", src);
    const String copied_samples_columns = extractInnerColumns(definition, "SAMPLES");
    EXPECT_TRUE(copied_samples_columns.ends_with(declared_codecs + DEFAULT_HISTOGRAMS_CODECS)) << definition;
    EXPECT_EQ(copied_samples_columns.find("CODEC `samples.timestamp`"), copied_samples_columns.rfind("CODEC `samples.timestamp`")) << definition;

    definition = normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries", normalizeNewTable("CREATE TABLE db.src ENGINE = TimeSeries"));
    EXPECT_EQ(extractInnerColumns(definition, "SAMPLES"), DEFAULT_SAMPLES_COLUMNS);

    /// A codec declared for the `samples` column itself by a `CODEC samples (...)` entry (the same as an inline codec) is kept by a copy too.
    definition = normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries",
        normalizeNewTable("CREATE TABLE db.src ENGINE = TimeSeries SAMPLES INNER COLUMNS (samples " + DEFAULT_SAMPLES_TYPE + ", CODEC samples (ZSTD(5)))"));
    EXPECT_TRUE(extractInnerColumns(definition, "SAMPLES").contains(", CODEC `samples` (ZSTD(5))")) << definition;
    EXPECT_FALSE(extractInnerColumns(definition, "SAMPLES").contains("CODEC `samples.")) << definition;
}


TEST_F(NormalizeTimeSeriesDefinitionTest, OneSamplePerRowVersions)
{
    /// The generated columns and engines of the inner samples tables of the versions storing one sample per row (see TimeSeriesVersion.h).
    const String timestamp_and_value_columns = "`timestamp` DateTime64(3) CODEC(Delta, T64, ZSTD(3)), `value` Float64 CODEC(ALP, ZSTD(3))";
    const String samples_engine = "MergeTree ORDER BY (id, timestamp) SETTINGS index_granularity = 32768";
    const String recent_samples_engine = "MergeTree PARTITION BY toStartOfInterval(toDateTime(timestamp, 'UTC'), toIntervalHour(5)) ORDER BY (id, timestamp) "
        "TTL toDateTime(timestamp) + toIntervalSecond(345600) SETTINGS index_granularity = 8192, ttl_only_drop_parts = 1";
    auto expect_one_sample_per_row = [&](const String & definition, const String & id_type)
    {
        const String samples_columns = "`id` " + id_type + ", " + timestamp_and_value_columns;
        EXPECT_FALSE(definition.contains("bucket")) << definition;
        EXPECT_EQ(extractInnerColumns(definition, "SAMPLES"), samples_columns) << definition;
        EXPECT_EQ(extractInnerColumns(definition, "RECENT SAMPLES"), samples_columns) << definition;
        EXPECT_EQ(extractInnerEngine(definition, "SAMPLES"), samples_engine) << definition;
        EXPECT_EQ(extractInnerEngine(definition, "RECENT SAMPLES"), recent_samples_engine) << definition;
    };

    /// Tables of version 10 and earlier store one sample per row with the generated codecs of those versions.
    expect_one_sample_per_row(normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 10"), "Tuple(UInt64, LowCardinality(UUID))");

    /// The settings of the buckets are rejected for those versions.
    for (const String & setting : {"samples_bucket_step_seconds = 60", "samples_partition_by = 'toYYYYMM(bucket)'", "samples_index_granularity_bytes = 1024",
                                   "recent_samples_bucket_step_seconds = 60", "recent_samples_index_granularity_bytes = 1024"})
    {
        EXPECT_EQ(getExceptionCode([&] { normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 10, " + setting); }), ErrorCodes::INVALID_SETTING_VALUE) << setting;
    }

    /// Their samples tables don't merge rows, so any engine is accepted, except that the recent samples table needs a MergeTree-family
    /// engine for its TTL.
    EXPECT_TRUE(extractInnerEngine(normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 10 SAMPLES ENGINE = Memory"), "SAMPLES").starts_with("Memory"));
    EXPECT_EQ(getExceptionCode([] { normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 10 RECENT SAMPLES ENGINE = Memory"); }), ErrorCodes::INVALID_SETTING_VALUE);

    /// A copy pinned to version 10 of a table with buckets of samples doesn't get the settings of the buckets, and drops
    /// the `samples` column together with the codecs declared for its elements: it stores one sample per row.
    /// The `id` type is inherited from the copied table.
    const String copy = normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries SETTINGS version = 10",
        normalizeNewTable("CREATE TABLE db.src ENGINE = TimeSeries SETTINGS samples_bucket_step_seconds = 60, samples_partition_by = 'toYYYYMM(bucket)' "
            "SAMPLES INNER COLUMNS (samples " + DEFAULT_SAMPLES_TYPE + ", CODEC samples.timestamp (DoubleDelta, ZSTD(1)), CODEC samples.value (Gorilla, ZSTD(1)))"));
    EXPECT_FALSE(copy.contains("CODEC `samples")) << copy;
    expect_one_sample_per_row(copy, DEFAULT_ID_TYPE);
}


TEST_F(NormalizeTimeSeriesDefinitionTest, CreateAsNonTimeSeriesTable)
{
    EXPECT_EQ(getExceptionCode([]
    {
        normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries", "CREATE TABLE db.src (x UInt8) ENGINE = MergeTree ORDER BY x");
    }), ErrorCodes::INCORRECT_QUERY);
}


TEST_F(NormalizeTimeSeriesDefinitionTest, ExistingTableNeedsNoParams)
{
    /// On ATTACH the external target tables may not be loaded yet, so they are not read.
    auto definition = normalizeExistingTable(
        "CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 1, recent_samples_ttl_seconds = 0 "
        "SAMPLES db.ext_samples TAGS db.ext_tags METRIC FAMILIES db.ext_metric_families");
    EXPECT_TRUE(definition.contains("`time_series` Array(Tuple(DateTime64(3), Float64))")) << definition;
    EXPECT_TRUE(definition.contains("db.ext_tags")) << definition;
    EXPECT_FALSE(definition.contains("id_type")) << definition;
}


TEST_F(NormalizeTimeSeriesDefinitionTest, ConvertsDefinitionsOfOlderVersions)
{
    /// A definition without the `version` setting was written before versioning existed: it gets version 0,
    /// and it has no recent samples table.
    auto definition = normalizeExistingTable(
        "CREATE TABLE db.ts ENGINE = TimeSeries SAMPLES INNER COLUMNS (`id` UUID, `timestamp` DateTime64(3), `value` Float64)");
    EXPECT_TRUE(definition.contains("version = 0")) << definition;
    EXPECT_TRUE(definition.contains("recent_samples_ttl_seconds = 0")) << definition;

    /// The prealpha version declared the columns of the inner tables as outer columns.
    definition = normalizeExistingTable(
        "CREATE TABLE db.ts (`id` UInt64, `timestamp` DateTime64(6), `value` Float32, `metric_name` LowCardinality(String), "
        "`tags` Map(LowCardinality(String), String), `metric_family_name` String, `type` String, `unit` String, `help` String) "
        "ENGINE = TimeSeries");
    EXPECT_TRUE(definition.contains("version = 0")) << definition;
    EXPECT_TRUE(definition.contains("`time_series` Array(Tuple(DateTime64(6), Float32))")) << definition;
    EXPECT_TRUE(definition.contains("SAMPLES INNER COLUMNS (`id` UInt64, `timestamp` DateTime64(6), `value` Float32)")) << definition;
    EXPECT_TRUE(definition.contains("TAGS INNER COLUMNS (`id` UInt64 DEFAULT sipHash64(tags), `metric_name` LowCardinality(String), ")) << definition;

    /// The prealpha form is rejected for a new table.
    EXPECT_EQ(getExceptionCode([]
    {
        normalizeNewTable("CREATE TABLE db.ts (`id` UInt64, `timestamp` DateTime64(3), `value` Float64) ENGINE = TimeSeries");
    }), ErrorCodes::INCORRECT_QUERY);
}


TEST_F(NormalizeTimeSeriesDefinitionTest, InnerMergeTreeDefaults)
{
    /// Earlier versions do not get the v16+ inner-table MergeTree defaults.
    const String v15_setting = versionSetting(TimeSeriesVersion::MIN_WITH_SAMPLES_DOWNSAMPLING - 1);
    const String v15 = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS " + v15_setting);
    EXPECT_EQ(extractInnerEngine(v15, "SAMPLES"),
        "AggregatingMergeTree PARTITION BY toYYYYMM(toDateTime64(bucket, 0, 'UTC') - 1) ORDER BY (id, bucket) "
        "SETTINGS index_granularity = 256, index_granularity_bytes = 262144");
    EXPECT_EQ(extractInnerEngine(v15, "RECENT SAMPLES"),
        "AggregatingMergeTree PARTITION BY toStartOfInterval(toDateTime(bucket, 'UTC') - 1, toIntervalHour(5)) ORDER BY (id, bucket) "
        "TTL toDateTime(bucket) + toIntervalSecond(345600) SETTINGS index_granularity = 256, index_granularity_bytes = 131072, ttl_only_drop_parts = 1");
    EXPECT_EQ(extractInnerEngine(v15, "TAGS"),
        "ReplacingMergeTree PARTITION BY toYYYYMM(toDateTime64(bucket, 0, 'UTC') - 1) PRIMARY KEY (bucket, metric_name) "
        "ORDER BY (bucket, metric_name, id) SETTINGS index_granularity = 8192");

    /// Version 16+ gets asymmetric defaults per inner table, and leaves metric families unchanged.
    const String v16 = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries");
    const String v16_samples = extractInnerEngine(v16, "SAMPLES");
    const String v16_recent = extractInnerEngine(v16, "RECENT SAMPLES");
    const String v16_tags = extractInnerEngine(v16, "TAGS");
    EXPECT_EQ(v16_samples, DEFAULT_SAMPLES_ENGINE);
    EXPECT_EQ(v16_recent, DEFAULT_RECENT_SAMPLES_ENGINE);
    EXPECT_EQ(v16_tags, DEFAULT_TAGS_ENGINE);
    EXPECT_EQ(extractInnerEngine(v16, "METRIC FAMILIES"), DEFAULT_METRIC_FAMILIES_ENGINE);
    EXPECT_FALSE(v16_samples.contains("prewarm_primary_key_cache")) << v16_samples;
    EXPECT_FALSE(v16_samples.contains("max_parts_to_merge_at_once")) << v16_samples;
    EXPECT_FALSE(v16_samples.contains("min_bytes_for_full_part_storage")) << v16_samples;
    EXPECT_FALSE(v16_recent.contains("merge_selector_base")) << v16_recent;
    EXPECT_FALSE(v16_recent.contains("max_parts_to_merge_at_once")) << v16_recent;
    EXPECT_FALSE(v16_recent.contains("min_bytes_for_full_part_storage")) << v16_recent;
    EXPECT_FALSE(v16_recent.contains("use_const_adaptive_granularity")) << v16_recent;
    EXPECT_FALSE(v16_tags.contains("merge_selector_base")) << v16_tags;
    EXPECT_FALSE(v16_tags.contains("min_parts_to_merge_at_once")) << v16_tags;
    EXPECT_FALSE(v16_tags.contains("use_primary_key_cache")) << v16_tags;
    EXPECT_FALSE(v16_tags.contains("prewarm_primary_key_cache")) << v16_tags;
    EXPECT_FALSE(v16_tags.contains("use_const_adaptive_granularity")) << v16_tags;

    /// User-declared SETTINGS override defaults while omitted defaults are still generated.
    const String overridden = normalizeNewTable(
        "CREATE TABLE db.ts ENGINE = TimeSeries "
        "SAMPLES INNER SETTINGS merge_selector_base = 5, use_primary_key_cache = 0, use_const_adaptive_granularity = 0 "
        "RECENT SAMPLES INNER ENGINE = AggregatingMergeTree SETTINGS prewarm_primary_key_cache = 0, min_partition_age_to_force_merge_seconds = 0 "
        "TAGS INNER SETTINGS prewarm_mark_cache = 0, min_age_to_force_merge_seconds = 60, min_age_to_force_merge_on_partition_only = 1");
    EXPECT_EQ(extractInnerEngine(overridden, "SAMPLES"),
        "AggregatingMergeTree PARTITION BY toYYYYMM(toDateTime64(bucket, 0, 'UTC') - 1) ORDER BY (id, bucket) "
        "SETTINGS merge_selector_base = 5, use_primary_key_cache = 0, use_const_adaptive_granularity = 0, "
        "index_granularity = 256, index_granularity_bytes = 262144, "
        "min_parts_to_merge_at_once = 5, min_partition_age_to_force_merge_seconds = 3600");
    EXPECT_EQ(extractInnerEngine(overridden, "RECENT SAMPLES"),
        "AggregatingMergeTree PARTITION BY toStartOfInterval(toDateTime(bucket, 'UTC') - 1, toIntervalHour(5)) ORDER BY (id, bucket) "
        "TTL toDateTime(bucket) + toIntervalSecond(345600) "
        "SETTINGS prewarm_primary_key_cache = 0, min_partition_age_to_force_merge_seconds = 0, index_granularity = 256, index_granularity_bytes = 131072, "
        "ttl_only_drop_parts = 1, min_parts_to_merge_at_once = 5, use_primary_key_cache = 1");
    EXPECT_EQ(extractInnerEngine(overridden, "TAGS"),
        "ReplacingMergeTree PARTITION BY toYYYYMM(toDateTime64(bucket, 0, 'UTC') - 1) PRIMARY KEY (bucket, metric_name) ORDER BY (bucket, metric_name, id) "
        "SETTINGS prewarm_mark_cache = 0, min_age_to_force_merge_seconds = 60, min_age_to_force_merge_on_partition_only = 1, index_granularity = 8192");

    /// Non-MergeTree engines do not get MergeTree settings.
    EXPECT_EQ(extractInnerEngine(normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries TAGS ENGINE = Memory"), "TAGS"), "Memory");

    /// Replayed v16 definitions without the defaults stay unchanged on SECONDARY_CREATE replay.
    NormalizeTimeSeriesDefinitionParams replay_params;
    replay_params.mode = LoadingStrictnessLevel::SECONDARY_CREATE;
    replay_params.is_replayed_definition = true;
    const String pre_defaults_v16 = normalizeNewTable(
        "CREATE TABLE db.ts ENGINE = TimeSeries SETTINGS version = 16 "
        "SAMPLES ENGINE = AggregatingMergeTree PARTITION BY toYYYYMM(toDateTime64(bucket, 0, 'UTC') - 1) ORDER BY (id, bucket) "
        "SETTINGS index_granularity = 256, index_granularity_bytes = 262144 "
        "RECENT SAMPLES ENGINE = AggregatingMergeTree PARTITION BY toStartOfInterval(toDateTime(bucket, 'UTC') - 1, toIntervalHour(5)) ORDER BY (id, bucket) "
        "TTL toDateTime(bucket) + toIntervalSecond(345600) SETTINGS index_granularity = 256, index_granularity_bytes = 131072, ttl_only_drop_parts = 1 "
        "TAGS ENGINE = ReplacingMergeTree PARTITION BY toYYYYMM(toDateTime64(bucket, 0, 'UTC') - 1) PRIMARY KEY (bucket, metric_name) ORDER BY (bucket, metric_name, id) "
        "SETTINGS index_granularity = 8192",
        replay_params);
    EXPECT_FALSE(extractInnerEngine(pre_defaults_v16, "SAMPLES").contains("merge_selector_base")) << pre_defaults_v16;
    EXPECT_FALSE(extractInnerEngine(pre_defaults_v16, "RECENT SAMPLES").contains("prewarm_primary_key_cache")) << pre_defaults_v16;
    EXPECT_FALSE(extractInnerEngine(pre_defaults_v16, "TAGS").contains("prewarm_mark_cache")) << pre_defaults_v16;

    /// `CREATE TABLE ... AS` downgrading to v15 strips generated defaults and keeps user overrides.
    const String downgraded = normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries SETTINGS " + v15_setting, overridden);
    EXPECT_EQ(extractInnerEngine(downgraded, "SAMPLES"),
        "AggregatingMergeTree PARTITION BY toYYYYMM(toDateTime64(bucket, 0, 'UTC') - 1) ORDER BY (id, bucket) "
        "SETTINGS merge_selector_base = 5, use_primary_key_cache = 0, use_const_adaptive_granularity = 0, "
        "index_granularity = 256, index_granularity_bytes = 262144");
    EXPECT_EQ(extractInnerEngine(downgraded, "RECENT SAMPLES"),
        "AggregatingMergeTree PARTITION BY toStartOfInterval(toDateTime(bucket, 'UTC') - 1, toIntervalHour(5)) ORDER BY (id, bucket) "
        "TTL toDateTime(bucket) + toIntervalSecond(345600) "
        "SETTINGS prewarm_primary_key_cache = 0, min_partition_age_to_force_merge_seconds = 0, index_granularity = 256, index_granularity_bytes = 131072, ttl_only_drop_parts = 1");
    EXPECT_EQ(extractInnerEngine(downgraded, "TAGS"),
        "ReplacingMergeTree PARTITION BY toYYYYMM(toDateTime64(bucket, 0, 'UTC') - 1) PRIMARY KEY (bucket, metric_name) ORDER BY (bucket, metric_name, id) "
        "SETTINGS prewarm_mark_cache = 0, min_age_to_force_merge_seconds = 60, min_age_to_force_merge_on_partition_only = 1, index_granularity = 8192");

    /// `CREATE TABLE ... AS` upgrading from v15 adds v16+ defaults while keeping user overrides from the source.
    const String v15_custom = normalizeNewTable(
        "CREATE TABLE db.src ENGINE = TimeSeries SETTINGS " + v15_setting
        + " SAMPLES INNER SETTINGS merge_selector_base = 8 TAGS INNER SETTINGS prewarm_mark_cache = 0");
    const String upgraded = normalizeNewTableAs("CREATE TABLE db.copy AS db.src ENGINE = TimeSeries", v15_custom);
    EXPECT_EQ(extractInnerEngine(upgraded, "SAMPLES"),
        "AggregatingMergeTree PARTITION BY toYYYYMM(toDateTime64(bucket, 0, 'UTC') - 1) ORDER BY (id, bucket) "
        "SETTINGS merge_selector_base = 8, index_granularity = 256, index_granularity_bytes = 262144, "
        "min_parts_to_merge_at_once = 5, min_partition_age_to_force_merge_seconds = 3600, use_primary_key_cache = 1, use_const_adaptive_granularity = 1");
    EXPECT_EQ(extractInnerEngine(upgraded, "RECENT SAMPLES"), DEFAULT_RECENT_SAMPLES_ENGINE);
    EXPECT_EQ(extractInnerEngine(upgraded, "TAGS"),
        "ReplacingMergeTree PARTITION BY toYYYYMM(toDateTime64(bucket, 0, 'UTC') - 1) PRIMARY KEY (bucket, metric_name) ORDER BY (bucket, metric_name, id) "
        "SETTINGS prewarm_mark_cache = 0, index_granularity = 8192, min_partition_age_to_force_merge_seconds = 1800");
}


TEST_F(NormalizeTimeSeriesDefinitionTest, InnerMergeTreeDefaultsInheritedForceMerge)
{
    const MergeTreeSettings default_mt_settings;
    MergeTreeSettings whole_partition_force_merge;
    whole_partition_force_merge[MergeTreeSetting::min_age_to_force_merge_seconds] = 60;
    whole_partition_force_merge[MergeTreeSetting::min_age_to_force_merge_on_partition_only] = true;

    auto make_params = [](const MergeTreeSettings & mt_settings)
    {
        NormalizeTimeSeriesDefinitionParams params;
        params.get_merge_tree_settings = [&mt_settings](std::string_view) -> const MergeTreeSettings & { return mt_settings; };
        return params;
    };

    /// Inherited `<merge_tree>` whole-partition force-merge omits `min_partition_age_to_force_merge_seconds`
    /// while keeping the other v16+ defaults.
    const auto inherited_params = make_params(whole_partition_force_merge);
    const String inherited = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries", inherited_params);
    for (const String & target : {"SAMPLES", "RECENT SAMPLES", "TAGS"})
        EXPECT_FALSE(extractInnerEngine(inherited, target).contains("min_partition_age_to_force_merge_seconds")) << target << ": " << inherited;
    EXPECT_TRUE(extractInnerEngine(inherited, "SAMPLES").contains("merge_selector_base = 10")) << inherited;
    EXPECT_TRUE(extractInnerEngine(inherited, "RECENT SAMPLES").contains("prewarm_primary_key_cache = 1")) << inherited;
    EXPECT_TRUE(extractInnerEngine(inherited, "TAGS").contains("prewarm_mark_cache = 1")) << inherited;

    /// Inherited `<replicated_merge_tree>` applies only to Replicated* inner engines.
    NormalizeTimeSeriesDefinitionParams replicated_params;
    replicated_params.get_merge_tree_settings = [&](std::string_view engine_name) -> const MergeTreeSettings &
    {
        return engine_name.starts_with("Replicated") ? whole_partition_force_merge : default_mt_settings;
    };
    EXPECT_TRUE(extractInnerEngine(normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries", replicated_params), "SAMPLES")
        .contains("min_partition_age_to_force_merge_seconds = 3600"));

    Settings replicated_query_settings;
    replicated_query_settings[Setting::default_table_engine] = DefaultTableEngine::ReplicatedMergeTree;
    replicated_params.query_settings = &replicated_query_settings;
    const String replicated = normalizeNewTable("CREATE TABLE db.ts ENGINE = TimeSeries", replicated_params);
    for (const String & target : {"SAMPLES", "RECENT SAMPLES", "TAGS"})
        EXPECT_FALSE(extractInnerEngine(replicated, target).contains("min_partition_age_to_force_merge_seconds")) << target << ": " << replicated;

    /// Mixed server config and AST enables whole-partition force-merge and omits `min_partition_age_to_force_merge_seconds`.
    MergeTreeSettings seconds_only;
    seconds_only[MergeTreeSetting::min_age_to_force_merge_seconds] = 60;
    const String mixed_on_partition = normalizeNewTable(
        "CREATE TABLE db.ts ENGINE = TimeSeries SAMPLES INNER SETTINGS min_age_to_force_merge_on_partition_only = 1",
        make_params(seconds_only));
    EXPECT_FALSE(extractInnerEngine(mixed_on_partition, "SAMPLES").contains("min_partition_age_to_force_merge_seconds")) << mixed_on_partition;
    EXPECT_TRUE(extractInnerEngine(mixed_on_partition, "TAGS").contains("min_partition_age_to_force_merge_seconds = 1800")) << mixed_on_partition;

    MergeTreeSettings partition_only;
    partition_only[MergeTreeSetting::min_age_to_force_merge_on_partition_only] = true;
    const String mixed_seconds = normalizeNewTable(
        "CREATE TABLE db.ts ENGINE = TimeSeries TAGS INNER SETTINGS min_age_to_force_merge_seconds = 60",
        make_params(partition_only));
    EXPECT_FALSE(extractInnerEngine(mixed_seconds, "TAGS").contains("min_partition_age_to_force_merge_seconds")) << mixed_seconds;
    EXPECT_TRUE(extractInnerEngine(mixed_seconds, "SAMPLES").contains("min_partition_age_to_force_merge_seconds = 3600")) << mixed_seconds;

    /// AST overriding either inherited setting to `0` or `false` still injects `min_partition_age_to_force_merge_seconds`.
    const String disabled_inherited = normalizeNewTable(
        "CREATE TABLE db.ts ENGINE = TimeSeries "
        "SAMPLES INNER SETTINGS min_age_to_force_merge_seconds = 0 "
        "RECENT SAMPLES INNER SETTINGS min_age_to_force_merge_on_partition_only = 0 "
        "TAGS INNER SETTINGS min_age_to_force_merge_on_partition_only = false",
        inherited_params);
    EXPECT_TRUE(extractInnerEngine(disabled_inherited, "SAMPLES").contains("min_partition_age_to_force_merge_seconds = 3600")) << disabled_inherited;
    EXPECT_TRUE(extractInnerEngine(disabled_inherited, "RECENT SAMPLES").contains("min_partition_age_to_force_merge_seconds = 900")) << disabled_inherited;
    EXPECT_TRUE(extractInnerEngine(disabled_inherited, "TAGS").contains("min_partition_age_to_force_merge_seconds = 1800")) << disabled_inherited;

    /// Pure AST settings with either value disabled still inject `min_partition_age_to_force_merge_seconds`.
    const String pure_ast_disabled = normalizeNewTable(
        "CREATE TABLE db.ts ENGINE = TimeSeries "
        "SAMPLES INNER SETTINGS min_age_to_force_merge_seconds = 0, min_age_to_force_merge_on_partition_only = 1 "
        "TAGS INNER SETTINGS min_age_to_force_merge_seconds = 60, min_age_to_force_merge_on_partition_only = 0");
    EXPECT_TRUE(extractInnerEngine(pure_ast_disabled, "SAMPLES").contains("min_partition_age_to_force_merge_seconds = 3600")) << pure_ast_disabled;
    EXPECT_TRUE(extractInnerEngine(pure_ast_disabled, "TAGS").contains("min_partition_age_to_force_merge_seconds = 1800")) << pure_ast_disabled;
}
