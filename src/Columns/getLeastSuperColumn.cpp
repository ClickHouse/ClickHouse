#include <Columns/getLeastSuperColumn.h>
#include <Columns/IColumn.h>
#include <Common/Exception.h>
#include <Columns/ColumnAggregateFunction.h>
#include <Columns/ColumnConst.h>
#include <Common/assert_cast.h>
#include <DataTypes/getLeastSupertype.h>
#include <DataTypes/TypeTree.h>
#include <DataTypes/Utils.h>
#include <Interpreters/castColumn.h>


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

/// The constant of `column` converted to `type`. The constant of a header can have no rows: it is converted with one row.
/// `castColumn` has no context, so it is used only for a conversion that does not depend on the settings, see `sameConstants`.
static ColumnPtr castConstant(const ColumnWithTypeAndName & column, const DataTypePtr & type)
{
    const ColumnWithTypeAndName value{
        ColumnConst::create(assert_cast<const ColumnConst &>(*column.column).getDataColumnPtr(), 1), column.type, column.name};
    return castColumn(value, type);
}

/// Whether a conversion to `type` can depend on the settings of the query, e.g. `cast_string_to_dynamic_use_inference` and
/// `cast_string_to_variant_use_inference`. The settings change the conversions into `Variant`, `Dynamic` and `JSON`, and the
/// parsing of strings, which have no common type with other types except these.
static bool conversionCanDependOnSettings(const IDataType & type)
{
    return anyInTypeTree(type, [](const IDataType & element)
    {
        const WhichDataType which(element);
        return which.isVariant() || which.isDynamic() || which.isObject();
    });
}

/// Whether the constants `a` and `b` are the same value after the conversion to `type`, which `ActionsDAG::makeConvertingActions`
/// checks. Not `Field` equality: it is true for `0.` and `-0.`, and for the values of other types in `Dynamic`, so one constant
/// would replace the values of the other branches. The constants are compared after the conversion, because it can depend on
/// their types: `toUInt8(1)` and `toInt32(1)` are the same in `Int32`, but other values in `Variant(Int32, UInt8)`.
/// `makeConvertingActions` converts with the settings of the query, and `castConstant` without them. So if the conversion can
/// depend on the settings, the constants must have the same type: then the conversions of both are the same, e.g. none if `type`
/// is their type. Otherwise `'1'` and `CAST('"1"', 'Dynamic')` would be the same `Dynamic` value `String('1')` without the
/// settings, but the conversion of `'1'` with `cast_string_to_dynamic_use_inference` gives `Int64(1)`.
/// Aggregate states are never kept constant, as before.
static bool sameConstants(const ColumnWithTypeAndName & a, const ColumnWithTypeAndName & b, const DataTypePtr & type)
{
    if (containsAggregateStateColumn(assert_cast<const ColumnConst &>(*a.column).getDataColumn()))
        return false;

    if (conversionCanDependOnSettings(*type) && !isSameType(*a.type, *b.type))
        return false;

    return isSameValue(*castConstant(a, type), *type, 0, *castConstant(b, type), *type, 0);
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
                || !sameConstants(common[col], *branch, common[col].type))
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

ColumnWithTypeAndName getSuperColumn(const VectorWithMemoryTracking<const ColumnWithTypeAndName *> & columns, const DataTypePtr & type)
{
    if (columns.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "No src columns for supercolumn");

    ColumnWithTypeAndName result = *columns[0];
    result.type = type;

    size_t num_const = 0;
    for (const auto * column : columns)
        if (isColumnConst(*column->column))
            ++num_const;

    /// Create supertype column saving constness if possible.

    bool save_constness = false;
    if (columns.size() == num_const)
    {
        save_constness = true;
        for (size_t i = 1; i < columns.size(); ++i)
        {
            const ColumnWithTypeAndName & first = *columns[0];
            const ColumnWithTypeAndName & other = *columns[i];

            if (!sameConstants(first, other, result.type))
            {
                save_constness = false;
                break;
            }
        }
    }

    if (save_constness)
        result.column = castConstant(*columns[0], result.type)->cloneResized(0);
    else
        result.column = result.type->createColumn();

    return result;
}

ColumnWithTypeAndName getLeastSuperColumn(const VectorWithMemoryTracking<const ColumnWithTypeAndName *> & columns, bool use_variant_as_common_type)
{
    DataTypes types(columns.size());
    for (size_t i = 0; i < columns.size(); ++i)
        types[i] = columns[i]->type;

    return getSuperColumn(columns, use_variant_as_common_type ? getLeastSupertypeOrVariant(types) : getLeastSupertype(types));
}

}
