#include <Columns/getLeastSuperColumn.h>
#include <Columns/IColumn.h>
#include <Common/Exception.h>
#include <Columns/ColumnAggregateFunction.h>
#include <Columns/ColumnConst.h>
#include <Common/assert_cast.h>
#include <Core/Field.h>
#include <DataTypes/TypeTree.h>
#include <DataTypes/getLeastSupertype.h>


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

/// A `Field` of a `Variant` or `Dynamic` value lacks the alternative and the type, and `compareAt` misses aggregate states: compare both.
static bool compareConstantsAsColumns(const IDataType & type)
{
    return anyInTypeTree(type, [](const IDataType & nested) { return isVariant(nested) || isDynamic(nested) || isObject(nested); });
}

static bool sameConstantColumns(const ColumnWithTypeAndName & a, const ColumnWithTypeAndName & b)
{
    const auto & a_const = assert_cast<const ColumnConst &>(*a.column);
    const auto & b_const = assert_cast<const ColumnConst &>(*b.column);
    const auto & a_data = a_const.getDataColumn();
    if (containsAggregateStateColumn(a_data))
        return false;

    return a.type->getName() == b.type->getName()
        && a_data.compareAt(0, 0, b_const.getDataColumn(), /*nan_direction_hint=*/1) == 0
        && a_const.getField() == b_const.getField();
}

static bool sameConstants(const IColumn & a, const IColumn & b)
{
    /// Aggregate-state values cannot be compared as `Field`: the comparison throws when the
    /// aggregate function type names differ, and they may legitimately differ between `UNION`
    /// branches when the functions have the same state representation (e.g. `quantileState`
    /// and `quantilesState(0.9)`). Don't save constness for them.
    if (containsAggregateStateColumn(assert_cast<const ColumnConst &>(a).getDataColumn()))
        return false;

    return assert_cast<const ColumnConst &>(a).getField() == assert_cast<const ColumnConst &>(b).getField();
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

        const bool compare_as_columns = compareConstantsAsColumns(*common[col].type);
        const Field value = compare_as_columns ? Field{} : assert_cast<const ColumnConst &>(*common[col].column).getField();
        bool keep_const = true;
        for (size_t sibling = 0; sibling < num_siblings; ++sibling)
        {
            const auto * branch = lookup(sibling, col, common[col].name);
            if (!branch || !branch->column || !isColumnConst(*branch->column)
                || (compare_as_columns ? !sameConstantColumns(common[col], *branch)
                                       : assert_cast<const ColumnConst &>(*branch->column).getField() != value))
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

    const bool compare_as_columns = compareConstantsAsColumns(*result.type);
    bool save_constness = false;
    if (columns.size() == num_const)
    {
        save_constness = true;
        for (size_t i = compare_as_columns ? 0 : 1; i < columns.size(); ++i)
        {
            const ColumnWithTypeAndName & first = *columns[0];
            const ColumnWithTypeAndName & other = *columns[i];

            /// Such a constant is not rebuilt from a `Field`, so every source must have exactly the result type.
            const bool same = compare_as_columns
                ? other.type->getName() == result.type->getName() && sameConstantColumns(first, other)
                : sameConstants(*first.column, *other.column);
            if (!same)
            {
                save_constness = false;
                break;
            }
        }
    }

    if (save_constness && compare_as_columns)
        result.column = ColumnConst::create(assert_cast<const ColumnConst &>(*columns[0]->column).getDataColumnPtr(), 0);
    else if (save_constness)
        result.column = result.type->createColumnConst(0, assert_cast<const ColumnConst &>(*columns[0]->column).getField());
    else
        result.column = result.type->createColumn();

    return result;
}

}
