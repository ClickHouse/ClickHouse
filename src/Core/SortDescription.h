#pragma once

#include <Core/Block_fwd.h>


#include <Core/Field.h>
#include <Core/Names.h>
#include <Core/SerializationVersions.h>
#include <Common/IntervalKind.h>
#include <Common/VectorWithMemoryTracking.h>
#include <DataTypes/IDataType.h>
#include <Columns/Collator.h>

#include <cstddef>
#include <string>
#include <memory>

namespace DB
{

namespace JSONBuilder
{
    class JSONMap;
    class IItem;
    using ItemPtr = std::unique_ptr<IItem>;
}

class Block;

struct FillColumnDescription
{
    /// All missed values in range [FROM, TO) will be filled
    /// Range [FROM, TO) respects sorting direction
    Field fill_from;        /// Fill value >= FILL_FROM
    DataTypePtr fill_from_type;
    Field fill_to;          /// Fill value + STEP < FILL_TO
    DataTypePtr fill_to_type;
    Field fill_step;        /// Default = +1 or -1 according to direction
    std::optional<IntervalKind> step_kind;
    Field fill_staleness;   /// Default = Null - should not be considered
    std::optional<IntervalKind> staleness_kind;
    DataTypePtr fill_column_type;
    /// The inclusive range of the values a fill column of `fill_column_type` can hold - the range of the storage
    /// type intersected with the calendar window for `Date32`/`DateTime64` - precomputed once so that the per-row
    /// representability check is two comparisons. Null bounds mean the type is not checked (see
    /// `fillRepresentableRangeOfColumnType`).
    Field fill_representable_min;
    Field fill_representable_max;

    using StepFunction = std::function<void(Field &, Int64 jumps_count)>;
    StepFunction step_func;
    StepFunction staleness_step_func;
};

/// How the values of one sort column are ordered, without the column itself.
struct SortColumnOrder
{
    std::string alias{};
    int direction{1};           /// 1 - ascending, -1 - descending.
    int nulls_direction{1};     /// 1 - NULLs and NaNs are greater, -1 - less.
                             /// To achieve NULLS LAST, set it equal to direction, to achieve NULLS FIRST, set it opposite.
    std::shared_ptr<Collator> collator{}; /// Collator for locale-specific comparison of strings
    bool with_fill{};
    FillColumnDescription fill_description{};

    static bool compareCollators(const std::shared_ptr<Collator> & a, const std::shared_ptr<Collator> & b)
    {
        if (unlikely(a && b))
            return *a == *b;

        return a == b;
    }

    [[nodiscard]] bool hasSameOrder(const SortColumnOrder & other) const
    {
        return direction == other.direction && nulls_direction == other.nulls_direction && compareCollators(collator, other.collator);
    }
};

/// Description of the sorting rule by one column, which is found by its name.
struct SortColumnDescription : SortColumnOrder
{
    std::string column_name; /// The name of the column.

    SortColumnDescription() = default;

    SortColumnDescription(SortColumnOrder order, std::string column_name_)
        : SortColumnOrder(std::move(order))
        , column_name(std::move(column_name_))
    {
    }

    explicit SortColumnDescription(
        std::string alias_,
        std::string column_name_,
        int direction_ = 1,
        int nulls_direction_ = 1,
        const std::shared_ptr<Collator> & collator_ = nullptr,
        bool with_fill_ = false,
        const FillColumnDescription & fill_description_ = {})
        : SortColumnOrder{std::move(alias_), direction_, nulls_direction_, collator_, with_fill_, fill_description_}
        , column_name(std::move(column_name_))
    {
    }

    explicit SortColumnDescription(
        std::string column_name_,
        int direction_ = 1,
        int nulls_direction_ = 1,
        const std::shared_ptr<Collator> & collator_ = nullptr,
        bool with_fill_ = false,
        const FillColumnDescription & fill_description_ = {})
        : SortColumnOrder{{}, direction_, nulls_direction_, collator_, with_fill_, fill_description_}
        , column_name(std::move(column_name_))
    {
    }

    bool operator==(const SortColumnDescription & other) const
    {
        return column_name == other.column_name && hasSameOrder(other);
    }

    bool operator != (const SortColumnDescription & other) const
    {
        return !(*this == other);
    }

    std::string dump() const { return fmt::format("{}:dir {}nulls {}", column_name, direction, nulls_direction); }

    void explain(JSONBuilder::JSONMap & map) const;
};

/// Description of the sorting rule by one column, which is found by its position in a header.
struct PositionalSortColumnDescription : SortColumnOrder
{
    size_t column_number = 0;

    PositionalSortColumnDescription() = default;

    PositionalSortColumnDescription(SortColumnOrder order, size_t column_number_)
        : SortColumnOrder(std::move(order)), column_number(column_number_)
    {
    }

    bool operator==(const PositionalSortColumnDescription & other) const
    {
        return column_number == other.column_number && hasSameOrder(other);
    }
};

class CompiledSortDescriptionFunctionHolder;

/// Description of the sorting rule for several columns.
class SortDescription : public VectorWithMemoryTracking<SortColumnDescription>
{
public:
    size_t min_count_to_compile_sort_description = 3;
    bool compile_sort_description = false;

    [[nodiscard]] bool hasPrefix(const SortDescription & prefix) const;
};

/// The same for the columns of one header, which are found by their positions. It has no names: a name comes from the
/// header by the position. So it is valid only together with a header of the layout it was made for.
class PositionalSortDescription : public VectorWithMemoryTracking<PositionalSortColumnDescription>
{
public:
    /// Can be safely cast into JITSortDescriptionFunc
    void * compiled_sort_description = nullptr;
    std::shared_ptr<CompiledSortDescriptionFunctionHolder> compiled_sort_description_holder;
    size_t min_count_to_compile_sort_description = 3;
    bool compile_sort_description = false;

    [[nodiscard]] bool hasPrefix(const PositionalSortDescription & prefix) const;
    [[nodiscard]] bool hasCollation() const;
};

/// Finds the columns of `description` in `header`. Throws if there is no such column. A name that several columns have is
/// the first of them, as everywhere in `Block`.
PositionalSortDescription bindSortDescription(const SortDescription & description, const Block & header);

/// The opposite: takes the names from `header`. The names do not find the same columns if several columns have one name.
SortDescription getNamedSortDescription(const PositionalSortDescription & description, const Block & header);

NameSet getSortColumnNames(const PositionalSortDescription & description, const Block & header);

/// The positions in `new_header`, which takes the place of `old_header`: a column that has its name at the same position in
/// both headers keeps the position, and any other column is found by its name. Throws if there is no such column.
PositionalSortDescription
rebindSortDescription(const PositionalSortDescription & description, const Block & old_header, const Block & new_header);

/// The positions after the columns at `removed_positions` (sorted) are removed from the header. Throws if a sort column is
/// one of them.
PositionalSortDescription
removeHeaderColumns(const PositionalSortDescription & description, const VectorWithMemoryTracking<size_t> & removed_positions);

/// Returns a copy of lhs containing only the prefix of columns matching rhs's columns.
SortDescription commonPrefix(const SortDescription & lhs, const SortDescription & rhs);
PositionalSortDescription commonPrefix(const PositionalSortDescription & lhs, const PositionalSortDescription & rhs);

/// True if comparison can declare equal the values that hash equality - the equality of `GROUP BY`,
/// `DISTINCT`, `LIMIT BY` and `IN` - keeps apart, and that functions can tell apart: `-0.0` and `0.0`,
/// and the `NaN` payloads. `Dynamic`, `Variant` and `Object` are only known at run time and may hold
/// such a value. Nested types are checked too.
bool comparisonCanMergeDistinctValues(const IDataType & type);

/// The leading run of `description` whose column names all belong to `columns` (compared as a set) and
/// are ordered by value. A collated column is ordered by its collation key, not by value, so equal
/// values are not adjacent; it stops the prefix (in-order DISTINCT / LIMIT BY rely on value-adjacency).
/// A column whose values comparison cannot tell apart, such as a float column holding both `-0.0` and
/// `0.0`, stops it as well: the groups of the in-order variants come from comparison, while every other
/// variant groups by hash, and both must give the same answer. `header` provides the column types.
/// If the result has `columns.size()` entries, then `columns` -- in any order -- form such a prefix, so
/// grouping by them yields contiguous groups.
SortDescription getCollationAwareSortPrefixInColumns(const SortDescription & description, const Names & columns, const Block & header);

/// True when every key of `description` is constant in `header`, so all rows compare equal under it.
bool sortDescriptionIsAllConstant(const PositionalSortDescription & description, const Block & header);

/** Compile sort description for header_types.
  * Description is compiled only if compilation attempts to compile identical description is more than min_count_to_compile_sort_description.
  */
void compileSortDescriptionIfNeeded(PositionalSortDescription & description, const DataTypes & sort_description_types, bool increase_compile_attempts);

/// Outputs user-readable description into `out`.
void dumpSortDescription(const SortDescription & description, WriteBuffer & out);

struct ExplainFormatSettings;
void dumpSortDescription(const SortDescription & description, ExplainFormatSettings & settings);

std::string dumpSortDescription(const SortDescription & description);
void dumpSortDescription(const PositionalSortDescription & description, const Block & header, ExplainFormatSettings & settings);
std::string dumpSortDescription(const PositionalSortDescription & description, const Block & header);

JSONBuilder::ItemPtr explainSortDescription(const SortDescription & description);
JSONBuilder::ItemPtr explainSortDescription(const PositionalSortDescription & description, const Block & header);

/// The `WITH FILL` rules that `FillingRow` and `FillingTransform` rely on: a step that does not advance
/// the row (zero, or pointing away from the sort direction) makes them generate rows without end, and a
/// non-numeric step reaches `safeGet` in `getStepFunction`. Returns the violated rule, or an empty string
/// when `fill` is usable for a column sorted in `direction`. Both planners and the plan deserializer
/// check the same rules through this function, each throwing its own error code.
String checkFillDescription(const FillColumnDescription & fill, int direction);

class WriteBuffer;
class ReadBuffer;

/// `version` is the query-plan serialization version of the stream. `for_cache_key` and `input_header` make the sort
/// columns build-independent; see `writeCacheKeyColumnName`.
void serializeSortDescription(
    const SortDescription & sort_description,
    WriteBuffer & out,
    QueryPlanSerializationVersion version,
    bool for_cache_key = false,
    const Block * input_header = nullptr);
/// Writes the names that the columns have in `header`. Throws if a reader would find other columns by these names.
void serializeSortDescription(
    const PositionalSortDescription & sort_description,
    const Block & header,
    WriteBuffer & out,
    QueryPlanSerializationVersion version,
    bool for_cache_key = false,
    const Block * input_header = nullptr);
void deserializeSortDescription(
    SortDescription & sort_description, ReadBuffer & in, size_t max_type_complexity = 0);

}
