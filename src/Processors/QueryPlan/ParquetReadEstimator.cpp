#include <Processors/QueryPlan/ParquetReadEstimator.h>

#if USE_PARQUET

#include <Core/Settings.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <Formats/FormatFactory.h>
#include <Interpreters/Context.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Storages/Statistics/ConditionSelectivityEstimator.h>
#include <Storages/Statistics/Statistics.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/prepareReadingFromFormat.h>
#include <boost/algorithm/string/predicate.hpp>
#include <ranges>

namespace DB
{

namespace Setting
{
    extern const SettingsBool use_statistics;
    extern const SettingsBool use_parquet_metadata_statistics;
}

bool ParquetReadEstimator::canEstimate(
    const SourceStepWithFilter & step, const String & format, const std::optional<FormatSettings> & format_settings_)
{
    const auto context = step.getContext();
    const auto & settings = context->getSettingsRef();
    if (!settings[Setting::use_statistics] || !settings[Setting::use_parquet_metadata_statistics] || !boost::iequals(format, "Parquet")
        || !FormatFactory::instance().checkIfFormatIsRandomAccessInput(format, context, format_settings_))
        return false;
    /// File selection cannot use the filter until its sets are ready.
    const auto & filter = step.getFilterActionsDAG();
    return !filter || !QueryPlanOptimizations::dagContainsNonReadySet(*filter);
}

ParquetReadEstimator::ParquetReadEstimator(
    const SourceStepWithFilter & step, const ReadFromFormatInfo & info, const std::optional<FormatSettings> & settings)
    : context(step.getContext())
    , format_settings(settings ? *settings : getFormatSettings(context))
{
    for (const auto & name : step.requiredSourceColumns())
    {
        auto column = step.getStorageSnapshot()->metadata->getColumns().tryGetPhysical(name);
        if (!column || info.hive_partition_columns_to_read_from_file_path.contains(name))
            continue;
        const auto type_id = removeLowCardinalityAndNullable(column->type)->getTypeId();
        if (type_id == TypeIndex::Tuple || type_id == TypeIndex::Map || type_id == TypeIndex::Array || type_id == TypeIndex::Variant
            || type_id == TypeIndex::Object || type_id == TypeIndex::Dynamic || type_id == TypeIndex::Nothing)
            continue;
        targets.push_back(Target{.name = name, .type = column->type});
        target_names.push_back(name);
    }
}

bool ParquetReadEstimator::addFile(ReadBuffer & buf, const String & path, const std::optional<String> & cache_token)
{
    /// Each dictionary page header costs one range read.
    constexpr size_t max_dictionary_pages_per_column_and_file = 4;
    auto file_summary = summarizeParquetFile(
        buf, path, cache_token, format_settings, context, target_names, max_dictionary_pages_per_column_and_file);
    if (!file_summary)
        return false;
    auto & summary = *file_summary;
    if (!summary.rows)
        return true;
    total_rows += summary.rows;

    for (auto & target : targets)
    {
        const auto it = summary.columns.find(target.name);
        /// A summary must cover all selected files, including ones missing this column.
        if (it == summary.columns.end() || it->second.rows != summary.rows)
        {
            target.has_distinct_values = false;
            target.has_bounds = false;
            target.nulls.reset();
            continue;
        }
        auto & column = it->second;
        target.has_null_count = target.has_null_count || column.nulls.has_value();
        if (target.nulls && column.nulls)
            *target.nulls += *column.nulls;
        else
            target.nulls.reset();

        /// NULLs read as default values need not be inside the bounds of the non-NULL values.
        if (!isNullableOrLowCardinalityNullable(target.type) && column.nulls != 0)
            target.has_bounds = false;
        if (target.has_bounds && column.nulls != column.rows)
        {
            auto [minimum, maximum] = column.getIntegerBounds(removeLowCardinalityAndNullable(target.type)->getTypeId());
            if (minimum.isNull())
                target.has_bounds = false;
            else
            {
                StatisticsUtils::updateMin(target.minimum, minimum);
                StatisticsUtils::updateMax(target.maximum, maximum);
            }
        }

        const bool has_row_group_distinct_values
            = std::ranges::any_of(column.row_groups, [](const auto & row_group) { return row_group.distinct_values.has_value(); });
        target.has_distinct_values = target.has_distinct_values && column.has_distinct_values && has_row_group_distinct_values;
        if (!target.has_files)
            target.order = column.order;
        else if (target.order != column.order)
            target.order.reset();
        target.has_files = true;
        if (target.has_distinct_values && target.order)
            target.row_groups.append_range(column.row_groups | std::views::as_rvalue);
    }
    return true;
}

FileReadEstimate ParquetReadEstimator::finish() const
{
    FileReadEstimate estimate;
    estimate.rows = total_rows;
    ConditionSelectivityEstimatorBuilder statistics_builder(context);
    statistics_builder.incrementRowCount(total_rows);
    for (const auto & target : targets)
    {
        /// Compressed sizes do not determine cardinality because runs of sorted values also compress well.
        std::optional<UInt64> distinct_values;
        if (target.has_distinct_values && target.order)
            distinct_values = estimateDistinctValuesFromDictionaries(*target.order, target.row_groups);

        const bool has_bounds = target.has_bounds && !target.minimum.isNull();
        if (!target.has_null_count && !has_bounds && !distinct_values)
            continue;
        statistics_builder.addStatistics(
            target.name,
            ColumnStatistics::createBasicFromSummary(
                target.type, total_rows, has_bounds ? target.minimum : Field(), has_bounds ? target.maximum : Field(), target.nulls));
        if (distinct_values)
        {
            statistics_builder.setCardinality(target.name, std::clamp<UInt64>(*distinct_values, 1, total_rows));
            estimate.distinct_values_from_metadata.insert(target.name);
        }
    }
    estimate.estimator = statistics_builder.getEstimator();
    return estimate;
}

}

#endif
