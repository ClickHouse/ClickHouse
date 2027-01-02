#pragma once

#include "config.h"

#if USE_PARQUET

#include <DataTypes/IDataType_fwd.h>
#include <Formats/FormatSettings.h>
#include <Processors/Formats/Impl/Parquet/FileStatistics.h>
#include <Storages/FileReadEstimate.h>

namespace DB
{

class SourceStepWithFilter;
struct ReadFromFormatInfo;

/// Summarize the files selected by a storage one at a time. Each file costs a footer read
/// during planning, so check the file limit before opening any of them.
class ParquetReadEstimator
{
public:
    static constexpr size_t max_files = 100;
    static bool canEstimate(const SourceStepWithFilter & step, const String & format, const std::optional<FormatSettings> & format_settings_);

    ParquetReadEstimator(const SourceStepWithFilter & step, const ReadFromFormatInfo & info, const std::optional<FormatSettings> & settings);

    /// If a file cannot be read by ranges, discard the entire estimate.
    [[nodiscard]] bool addFile(ReadBuffer & buf, const String & path, const std::optional<String> & cache_token);
    [[nodiscard]] FileReadEstimate finish() const;

private:
    ContextPtr context;
    FormatSettings format_settings;
    UInt64 total_rows = 0;

    /// The requested columns that can have statistics, as for Iceberg.
    struct Target
    {
        String name;
        DataTypePtr type;
        /// Any file can supply a count. Only a count covering every file can be used as a total.
        bool has_null_count = false;
        std::optional<UInt64> nulls = 0;
        bool has_bounds = true;
        Field minimum = {};
        Field maximum = {};
        /// All files have the column, each of its column chunks has `statistics.distinct_count` or is dictionary-encoded,
        /// and the number of distinct values of a row group of each file is known.
        bool has_distinct_values = true;
        /// The ordering of the bounds, if usable and consistent across files.
        std::optional<ParquetValueOrder> order = {};
        bool has_files = false;
        /// The row groups of all files.
        VectorWithMemoryTracking<ParquetRowGroupColumnSummary> row_groups = {};
    };
    VectorWithMemoryTracking<Target> targets;
    Names target_names;
};

}

#endif
