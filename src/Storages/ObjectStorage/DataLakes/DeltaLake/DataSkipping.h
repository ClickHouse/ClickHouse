#pragma once

#include "config.h"

#if USE_PARQUET && USE_DELTA_KERNEL_RS

#include <Core/Names.h>
#include <Core/NamesAndTypes.h>
#include <Core/Types.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/MergeTree/KeyCondition.h>

#include <memory>
#include <optional>
#include <string_view>
#include <vector>

namespace DB
{
class ActionsDAG;
}

namespace DeltaLake
{

/// The number of the rows of a data file from its statistics (`add.stats`, in JSON), if the statistics have it.
/// The rows which a deletion vector removes are counted too.
std::optional<UInt64> tryGetNumRecords(std::string_view stats);

/// Skips the data files which cannot have rows that pass a filter: by the per-file statistics of the columns
/// in the transaction log (the minimum and maximum values and the number of NULLs,
/// https://github.com/delta-io/delta/blob/master/PROTOCOL.md#per-file-statistics), and by the values
/// of the partition columns of the files.
///
/// The statistics are used for the columns of the primitive types, top-level and inside structs, which the filter
/// reads by their names.
///
/// Not thread-safe.
class DataSkipper
{
public:
    /// The values of the partition columns of a data file in their serialized form, by the physical names of the columns.
    using PartitionValues = std::vector<std::pair<std::string, std::string>>;

    DataSkipper(
        const DB::ActionsDAG & filter,
        const DB::NamesAndTypesList & table_schema,
        const DB::Names & partition_columns,
        const DB::NameToNameMap & physical_names_map,
        DB::ContextPtr context);

    ~DataSkipper();

    /// Whether the filter has no conditions that statistics can check.
    [[nodiscard]] bool empty() const { return columns.empty(); }

    /// Whether no row of a data file can pass the filter. `stats` are the statistics of the file in JSON,
    /// empty if it has no statistics. `partition_values` are not used if null.
    [[nodiscard]] bool canSkip(std::string_view stats, const PartitionValues * partition_values) const;

private:
    struct Column
    {
        /// The name of the column in the filter: the name of a table column, or of a subcolumn for a field of a struct.
        std::string name;
        /// The names of the fields from the table column down to this one, as the data files and the statistics have them.
        std::vector<std::string> physical_path;
        /// A partition column has one value in a data file, from the `partitionValues` of the file.
        bool is_partition_column = false;
        /// Without `Nullable`.
        DB::DataTypePtr type;
        bool is_nullable = false;
        /// For the range of the values that are not NULL.
        DB::KeyCondition condition;
        /// For NULL, over the type with `Nullable`. Only for a nullable column.
        std::optional<DB::KeyCondition> null_condition;
        DB::DataTypePtr nullable_type;
        /// Whether the atoms of the condition allow it to be true for NULL, see `mayBeTrueForNull`.
        bool may_be_true_for_null = true;
    };

    std::vector<Column> columns;

    /// A condition over all of the columns: a filter like `a < 1 OR b < 1` has no condition on one column.
    std::optional<DB::KeyCondition> joint_condition;
    DB::DataTypes joint_types;

    struct Parser;
    std::unique_ptr<Parser> parser;
};

}

#endif
