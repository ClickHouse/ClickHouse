#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Core/Names.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/KDB/KDBColumnReader.h>

#include <memory>


namespace DB
{

class ActionsDAG;
class ColumnsDescription;
class ExpressionActions;
using ExpressionActionsPtr = std::shared_ptr<ExpressionActions>;
class KeyCondition;

}

namespace DB::KDB
{

/// The rows of a table from `begin` up to `end`.
struct RowRange
{
    UInt64 begin = 0;
    UInt64 end = 0;
};

/// In the order of the table, and apart from each other.
using RowRanges = VectorWithMemoryTracking<RowRange>;

/// The rows that are in ranges of both lists.
RowRanges intersectRowRanges(const RowRanges & left, const RowRanges & right);

/// The rows between two ranges of rows to read are read as well if they are not more than this many:
/// to start reading at another place of every file takes as long as reading this many rows.
constexpr UInt64 max_rows_between_ranges = 512;

/** Tells for which rows of a table the conditions of a query can hold, so that only these rows are read. What tells it:
  * - the attribute `s#` of a column: the values of the column do not decrease;
  * - the attribute `p#` of a column: the rows with the same value are together, and the file of the column has an index of them;
  * - the key of the table (`ORDER BY`): the rows are in the order of the columns of the key. The file of the first column
  *   of the key has to tell that with its attribute. If it is `s#`, the rows of the table are in the order of the key.
  *   If it is `p#`, the rows of every group of it are in the order of the next columns of the key: this is how kdb+ keeps
  *   the tables of a partitioned database, parted by `sym` and sorted by `time` inside. Without the attribute the key is not used:
  *   kdb+ and ClickHouse remove the attribute when rows are appended out of the order, and nothing else tells that.
  * The rows are found by looking at a few rows of the columns (a binary search), or at the index.
  * The conditions do not hold for all rows that are told, so the query filters the rows as it does without this.
  */
class RowSelector
{
public:
    /// `filter` has the condition of the query as its first output. `sorting_key` is the columns of the key of the table.
    /// `partition_column` is the name of the column of the partitions, if the table has it: it is not in the files.
    /// With `calculate_conditions`, the conditions on a column with `p#` are calculated for the values of its groups.
    /// Without it they are only analysed, as the conditions on the key of a `MergeTree` table are. This is for a query
    /// with a row policy: its conditions are not calculated for the rows that the policy hides, and a group can have
    /// only such rows, so a condition that fails for the value of a group would tell that there is such a value.
    RowSelector(
        const ActionsDAG & filter,
        const ColumnsDescription & columns,
        const Names & sorting_key,
        const String & partition_column,
        const ContextPtr & context,
        bool calculate_conditions);
    ~RowSelector();

    /// False if the conditions tell nothing about the rows, whatever the files have.
    [[nodiscard]] bool isUseful() const;

    /// The rows to read out of the first `rows` rows of the table in the directory `table_path` of `files`.
    /// `root` is the directory of the database. See `readColumnNames` about `column_of_partitions`:
    /// the order of a file with this name tells nothing about the rows.
    [[nodiscard]] RowRanges select(
        const FilesPtr & files,
        const String & table_path,
        const String & column_of_partitions,
        const String & root,
        SymbolDomainCache & domains,
        UInt64 rows) const;

private:
    /// What the conditions tell about one column, if the file of the column has an attribute.
    struct ColumnCondition
    {
        String name;
        DataTypePtr type;
        /// For `s#`: nothing, if the conditions do not tell ranges of the values of the column.
        /// For `p#` as well, if there is no `parted`: it tells the groups by their values.
        std::shared_ptr<const KeyCondition> sorted;
        /// For `p#`: the conditions that need this column and nothing else, to calculate them for the values of the groups.
        /// Nothing, if the conditions are not to be calculated: see `calculate_conditions`.
        ExpressionActionsPtr parted;
    };

    /// The columns of the key up to the last one that the conditions are about.
    Names key_columns;
    DataTypes key_types;
    /// For every number of the first columns of the key, the condition on them. Nothing, if it tells nothing.
    VectorWithMemoryTracking<std::shared_ptr<const KeyCondition>> key_conditions;
    /// The same for the columns of the key after the first one: for the rows of a group of the first column.
    VectorWithMemoryTracking<std::shared_ptr<const KeyCondition>> key_conditions_in_group;

    VectorWithMemoryTracking<ColumnCondition> column_conditions;
};

/// The positions of the values of a column that the conditions of `filter` on this column can hold for, in their order.
/// It is told by the analysis of the conditions (`KeyCondition`), as the partitions of a `MergeTree` table are chosen:
/// the conditions are not calculated for the values. `values` are what a query reads from the column `name`
/// of the type `type`. All positions, if the analysis tells nothing.
VectorWithMemoryTracking<size_t> selectValuesByAnalysis(
    const ActionsDAG & filter, const String & name, const DataTypePtr & type, const IColumn & values, const ContextPtr & context);

}
