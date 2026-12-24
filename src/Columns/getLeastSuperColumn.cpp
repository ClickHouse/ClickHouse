#include <Columns/getLeastSuperColumn.h>
#include <Columns/IColumn.h>
#include <Common/Exception.h>
#include <Columns/ColumnAggregateFunction.h>
#include <Columns/ColumnConst.h>
#include <Common/assert_cast.h>
#include <Core/Field.h>
#include <DataTypes/getLeastSupertype.h>
#include <DataTypes/Utils.h>


namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}

static bool containsAggregateStateColumn(const IColumn & column)
{
    if (typeid_cast<const ColumnAggregateFunction *>(&column))
        return true;

    bool found = false;
    column.forEachSubcolumn([&](const auto & subcolumn) { found = found || containsAggregateStateColumn(*subcolumn); });
    return found;
}

/// `Field` equality alone is true for `0.` and `-0.`, and for the values of other types in `Dynamic`, so one constant would
/// replace the values of the other branches: `isSameValue` is exact. The `Field` values must also be equal: the constant of the
/// result is the constant of one branch converted to the common type, and `ActionsDAG::makeConvertingActions` checks it against
/// the constant of each branch as `Field`. The `Field` values are equal for `toUInt8(3)` and `toUInt16(3)`, which keep the
/// constant, and other for `toUInt8(1)` and `toInt32(1)` (`UInt64` and `Int64`), which do not. Aggregate states are never kept
/// constant, as before: the `Field` comparison throws when the aggregate function names differ, and they can differ between
/// `UNION` branches with the same state representation (e.g. `quantileState` and `quantilesState(0.9)`).
static bool sameConstants(const ColumnWithTypeAndName & a, const ColumnWithTypeAndName & b)
{
    const auto & a_const = assert_cast<const ColumnConst &>(*a.column);
    if (containsAggregateStateColumn(a_const.getDataColumn()))
        return false;

    return isSameValue(*a.column, *a.type, 0, *b.column, *b.type, 0)
        && a_const.getField() == assert_cast<const ColumnConst &>(*b.column).getField();
}

ColumnsWithTypeAndName reconcileConstness(
    const ColumnsWithTypeAndName & reference,
    size_t num_siblings,
    const std::function<const ColumnWithTypeAndName *(size_t sibling, size_t position, const String & name)> & lookup,
    bool * materialized)
{
    ColumnsWithTypeAndName common = reference;

    for (size_t col = 0; col < common.size(); ++col)
    {
        if (!common[col].column || !isColumnConst(*common[col].column))
            continue;

        if (containsAggregateStateColumn(assert_cast<const ColumnConst &>(*common[col].column).getDataColumn()))
        {
            common[col].column = common[col].column->convertToFullColumnIfConst();
            if (materialized)
                *materialized = true;
            continue;
        }

        bool keep_const = true;
        for (size_t sibling = 0; sibling < num_siblings; ++sibling)
        {
            const auto * branch = lookup(sibling, col, common[col].name);
            if (!branch || !branch->column || !isColumnConst(*branch->column)
                || !sameConstants(common[col], *branch))
            {
                keep_const = false;
                break;
            }
        }

        if (!keep_const)
        {
            common[col].column = common[col].column->convertToFullColumnIfConst();
            if (materialized)
                *materialized = true;
        }
    }

    return common;
}

ColumnWithTypeAndName getLeastSuperColumn(const VectorWithMemoryTracking<const ColumnWithTypeAndName *> & columns, bool use_variant_as_common_type)
{
    if (columns.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "No src columns for supercolumn");

    ColumnWithTypeAndName result = *columns[0];

    /// Determine common type.

    size_t num_const = 0;
    DataTypes types(columns.size());
    for (size_t i = 0; i < columns.size(); ++i)
    {
        types[i] = columns[i]->type;
        if (isColumnConst(*columns[i]->column))
            ++num_const;
    }

    result.type = use_variant_as_common_type ? getLeastSupertypeOrVariant(types) : getLeastSupertype(types);

    /// Create supertype column saving constness if possible.

    bool save_constness = false;
    if (columns.size() == num_const)
    {
        save_constness = true;
        for (size_t i = 1; i < columns.size(); ++i)
        {
            const ColumnWithTypeAndName & first = *columns[0];
            const ColumnWithTypeAndName & other = *columns[i];

            if (!sameConstants(first, other))
            {
                save_constness = false;
                break;
            }
        }
    }

    if (save_constness)
        result.column = result.type->createColumnConst(0, assert_cast<const ColumnConst &>(*columns[0]->column).getField());
    else
        result.column = result.type->createColumn();

    return result;
}

}
