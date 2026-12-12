#pragma once

#include <span>
#include <Columns/IColumn_fwd.h>
#include <Core/Block_fwd.h>
#include <Core/BlockNameMap.h>
#include <Core/Names.h>
#include <DataTypes/IDataType_fwd.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>

namespace DB
{

struct FormatSettings;
class CaseAwareBlockNameMap;

/// Used for input text formats with headers/structure to map columns from input
/// and columns in header by names.
/// It's also used to pass info from header between different InputFormats in ParallelParsing
struct ColumnMapping
{
    /// Special flag for ParallelParsing. Non-atomic because there is strict
    /// `happens-before` between read and write access. See InputFormatParallelParsing
    bool is_set{false};

    /// Maps indexes of columns in the input file to indexes of table columns
    using OptionalIndexes = VectorWithMemoryTracking<std::optional<size_t>>;
    OptionalIndexes column_indexes_for_input_fields;

    /// The list of column indexes that are not presented in input data.
    VectorWithMemoryTracking<size_t> not_presented_columns;

    /// The list of column names in input data. Needed for better exception messages.
    Names names_of_columns;

    void setupByHeader(const Block & header);

    void addColumns(
        std::span<const String> column_names, const BlockNameMap & column_indexes_by_names, const FormatSettings & settings);

    void addColumns(
        std::span<const String> column_names, const CaseAwareBlockNameMap & column_indexes_by_names, const FormatSettings & settings);

    void insertDefaultsForNotSeenColumns(MutableColumns & columns, const DataTypes & data_types, std::span<UInt8> read_columns)
    {
        if (!not_presented_columns.empty())
            insertDefaultsForNotSeenColumnsImpl(columns, data_types, read_columns);
    }

private:
    void insertDefaultsForNotSeenColumnsImpl(MutableColumns & columns, const DataTypes & data_types, std::span<UInt8> read_columns);
};

}
