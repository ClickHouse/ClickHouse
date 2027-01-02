#pragma once

#include <Core/SortDescription.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

/// Compares fields in terms of sorting order, considering direction.
bool less(const Field & lhs, const Field & rhs, int direction);
bool equals(const Field & lhs, const Field & rhs);

/// Whether `value` is a valid value of a fill column of type `type`: it fits the range of the storage type and,
/// for the calendar-backed `Date32` and `DateTime64`, the representable calendar window as well. Types that
/// saturate instead of wrapping around (`Float`, `Decimal`) are not checked and always pass.
bool fillValueFitsColumnType(const Field & value, const IDataType & type);

/// The inclusive `[min, max]` range that `fillValueFitsColumnType` checks against, as `Field`s comparable with
/// the values the filling generates, so that the per-generated-value check does not have to redo the type
/// dispatch. Null bounds mean the type is not checked and every value passes.
std::pair<Field, Field> fillRepresentableRangeOfColumnType(const IDataType & type);

/** Helps to implement modifier WITH FILL for ORDER BY clause.
 *  Stores row as array of fields and provides functions to generate next row for filling gaps and for comparing rows.
 *  Used in FillingTransform.
 */
class FillingRow
{
    /// finds the last value whose stored value is <= to
    Field doLongJump(const FillColumnDescription & descr, size_t column_ind, const Field & to);

    /// `Float32` or `BFloat16` for a column of that type, which narrows the Float64 values of the filling, else `Nothing`.
    TypeIndex narrowingType(size_t column_ind) const
    {
        if (narrowing_types.empty()) [[unlikely]]
            initNarrowingTypes();
        return narrowing_types[column_ind];
    }
    void initNarrowingTypes() const;

    /// The value the fill column stores for `value`: `value` itself, or its narrowed copy in `narrowed`.
    const Field & storedValue(
        const Field & value [[clang::lifetimebound]], size_t column_ind, Field & narrowed [[clang::lifetimebound]]) const;

    /// `next_value` is one step from the cursor; moves it to the first step that changes the stored value.
    void skipStepsNotChangingStoredValue(Field & next_value, size_t column_ind);

    /// Resets the keys after `pos` to FROM, or to `next_original_row` without FROM. Returns whether the row goes before it:
    /// never if equal to it in all keys, or up to `pos` with a first differing later key (neither NULL nor NaN) that is not less.
    [[nodiscard]] bool resetKeysAfter(size_t pos, const FillingRow & next_original_row);

    void checkGeneratedValueFitsColumnType(const Field & value, size_t column_ind) const;
    void checkFillingTowardsConstraintFitsColumnType(size_t column_ind);

    [[nodiscard]] bool hasSomeConstraints(size_t pos) const;
    [[nodiscard]] bool isConstraintsSatisfied(size_t pos) const;

public:
    explicit FillingRow(const SortDescription & sort_description);

    /// Generates next row according to fill 'from', 'to' and 'step' values.
    /// Returns true if filling values should be inserted into result set
    bool next(const FillingRow & next_original_row, bool& value_changed);

    /// Returns true if need to generate some prefix for to_row
    bool shift(const FillingRow & next_original_row, bool& value_changed);

    [[nodiscard]] bool hasSomeConstraints() const;
    [[nodiscard]] bool isConstraintsSatisfied() const;

    void initUsingFrom(size_t from_pos = 0);
    void initUsingTo(size_t from_pos = 0);
    void updateConstraintsWithStalenessRow(const Columns& base_row, size_t row_ind);

    /// Throws when filling from the current row towards a constraint past the range of a column type would
    /// generate a value the column cannot hold. The per-value check in `next` rejects such a value too, but only
    /// after generating every value up to the boundary of the type - 2^32 rows for `DateTime` - so this is checked
    /// up front once the anchor of the filling is known.
    void checkFillingTowardsConstraintsFitsColumnTypes();

    Field & operator[](size_t index) { return row[index]; }
    const Field & operator[](size_t index) const { return row[index]; }
    [[nodiscard]] size_t size() const { return row.size(); }
    bool operator<(const FillingRow & other) const;
    bool operator==(const FillingRow & other) const;
    bool operator>=(const FillingRow & other) const;
    [[nodiscard]] bool isNull() const;

    [[nodiscard]] int getDirection(size_t index) const { return sort_description[index].direction; }
    FillColumnDescription & getFillDescription(size_t index) { return sort_description[index].fill_description; }
    [[nodiscard]] const FillColumnDescription & getFillDescription(size_t index) const { return sort_description[index].fill_description; }

    [[nodiscard]] String dump() const;

private:
    Row row;
    Row constraints;
    /// Whether the constraint of a column is a STALENESS border that does not advance the value it was derived from.
    VectorWithMemoryTracking<bool> constraint_is_stalled_border;
    /// The value and the constraint of each column whose walk towards its constraint in `next` was last checked
    /// by `checkFillingTowardsConstraintFitsColumnType`, so that the check runs once per walk, not once per step.
    Row checked_walk_cursor;
    Row checked_walk_constraint;
    /// `narrowingType` by column, computed on the first use: the column types are set after the construction.
    mutable VectorWithMemoryTracking<TypeIndex> narrowing_types;
    SortDescription sort_description;
};

WriteBuffer & operator<<(WriteBuffer & out, const FillingRow & row);

}
