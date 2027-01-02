#include <Interpreters/castColumn.h>
#include <Functions/CastOverloadResolver.h>
#include <Functions/IFunction.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/NullableUtils.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/IColumn.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <Core/Field.h>
#include <Common/assert_cast.h>


namespace DB
{

static ColumnPtr castColumn(
    CastType cast_type,
    const ColumnWithTypeAndName & arg,
    const DataTypePtr & type,
    InternalCastFunctionCache * cache = nullptr,
    const InternalCastSettings & internal_settings = {},
    const ContextPtr & context = nullptr)
{
    if (arg.type->equals(*type) && cast_type != CastType::accurateOrNull)
    {
        /// `equals` ignores the state version of `AggregateFunction` types, e.g. a version `0` state
        /// received from an older shard and consumed under a `AggregateFunction(1, uniq, UInt64)` header.
        /// The column must take the version of the target type, which it uses on a later round trip
        /// of its states through an arena.
        if (!haveSameAggregateStateVersions(*arg.type, *type))
            return relabelAggregateStateVersions(arg.column, type);
        return arg.column;
    }

    const auto from_name = arg.type->getName();
    const auto to_name = type->getName();
    ColumnsWithTypeAndName arguments
    {
        arg,
        {
            DataTypeString().createColumnConst(arg.column->size(), to_name),
            make_intrusive<DataTypeString>(),
            ""
        }
    };
    auto get_cast_func = [from = arg, to = type, cast_type, internal_settings, context]
    {
        return createInternalCast(from, to, cast_type, {}, context, internal_settings);
    };

    FunctionBasePtr func_cast = cache
        ? cache->getOrSet(
              cast_type, from_name, to_name, internal_settings.fixed_string_to_string_strip_trailing_zeros.value_or(false), std::move(get_cast_func))
        : get_cast_func();

    if (cast_type == CastType::accurateOrNull)
        return func_cast->execute(arguments, makeNullable(type), arg.column->size(), /* dry_run = */ false);
    return func_cast->execute(arguments, type, arg.column->size(), /* dry_run = */ false);
}

ColumnPtr castColumn(
    const ColumnWithTypeAndName & arg, const DataTypePtr & type, InternalCastFunctionCache * cache, bool fixed_string_to_string_strip_trailing_zeros)
{
    InternalCastSettings internal_settings;
    internal_settings.fixed_string_to_string_strip_trailing_zeros = fixed_string_to_string_strip_trailing_zeros;
    return castColumn(CastType::nonAccurate, arg, type, cache, internal_settings);
}

ColumnPtr castColumn(const ColumnWithTypeAndName & arg, const DataTypePtr & type, const ContextPtr & context)
{
    return castColumn(CastType::nonAccurate, arg, type, nullptr, {}, context);
}

ColumnPtr castColumn(const ColumnWithTypeAndName & arg, const DataTypePtr & type, const InternalCastSettings & internal_settings)
{
    return castColumn(CastType::nonAccurate, arg, type, nullptr, internal_settings);
}

ColumnPtr castColumnAccurate(const ColumnWithTypeAndName & arg, const DataTypePtr & type, InternalCastFunctionCache * cache)
{
    return castColumn(CastType::accurate, arg, type, cache);
}

ColumnPtr castColumnAccurate(const ColumnWithTypeAndName & arg, const DataTypePtr & type, const InternalCastSettings & internal_settings)
{
    return castColumn(CastType::accurate, arg, type, nullptr, internal_settings);
}

ColumnPtr castColumnAccurateOrNull(const ColumnWithTypeAndName & arg, const DataTypePtr & type, InternalCastFunctionCache * cache)
{
    return castColumn(CastType::accurateOrNull, arg, removeSimpleAggregateFunction(type, arg.type), cache);
}

ColumnPtr castColumnAccurateSkipNulls(
    const ColumnWithTypeAndName & arg, const DataTypePtr & type, InternalCastFunctionCache * cache)
{
    chassert(!type->isNullable());

    const ColumnPtr null_map_column = getOuterNullMap(*arg.column);
    if (!null_map_column)
        return castColumnAccurate(arg, type, cache);

    /// A `Nullable` column converts through its nested column. Any other column keeps its NULLs in its own
    /// representation, e.g. the discriminators of a `Variant`, and converts as it is once the NULL rows are
    /// filtered out.
    ColumnWithTypeAndName values = arg;
    if (const auto * column_nullable = checkAndGetColumn<ColumnNullable>(arg.column.get()))
        values = {column_nullable->getNestedColumnPtr(), removeNullable(arg.type), arg.name};

    if (values.type->equals(*type))
        return values.column;

    NullMapView null_map = assert_cast<const ColumnUInt8 &>(*null_map_column).getData();
    const size_t rows = arg.column->size();
    const size_t not_null_rows = rows - countBytesInFilter(null_map);
    if (not_null_rows == 0)
        return type->createColumn()->cloneResized(rows);

    if (not_null_rows == rows)
        return castColumnAccurate(values, type, cache);

    IColumn::Filter not_null(rows);
    for (size_t i = 0; i < rows; ++i)
        not_null[i] = !null_map[i];

    auto result = IColumn::mutate(castColumnAccurate(
        {values.column->filter(not_null, not_null_rows), values.type, arg.name}, type, cache));
    result->expand(not_null, false);
    return result;
}

ColumnPtr castColumnAccurateOrNullSkipNulls(
    const ColumnWithTypeAndName & arg, const DataTypePtr & type, InternalCastFunctionCache * cache)
{
    chassert(!type->isNullable());

    const ColumnPtr null_map_column = getOuterNullMap(*arg.column);
    if (!null_map_column)
        return castColumnAccurateOrNull(arg, type, cache);

    /// A column of NULLs has no value to convert, and its cast could fail on the types alone, e.g. for
    /// tuples of different sizes.
    NullMapView null_map = assert_cast<const ColumnUInt8 &>(*null_map_column).getData();
    const size_t rows = arg.column->size();
    if (countBytesInFilter(null_map) == rows)
        return makeNullable(type->createColumn()->cloneResized(rows));

    /// `accurateCastOrNull` reports a value that does not convert as NULL instead of throwing, so the whole
    /// column converts, and only the NULLs of its non-NULL rows are kept.
    auto result = IColumn::mutate(castColumnAccurateOrNull(arg, type, cache));
    auto & result_null_map = assert_cast<ColumnNullable &>(*result).getNullMapData();
    for (size_t i = 0; i < rows; ++i)
        result_null_map[i] = static_cast<UInt8>(result_null_map[i] != 0) & !null_map[i];
    return result;
}

CastColumnToType::CastColumnToType(DataTypePtr type_, const InternalCastSettings & internal_settings_)
    : type(std::move(type_))
    , internal_settings(internal_settings_)
{
}

ColumnPtr CastColumnToType::operator()(const ColumnWithTypeAndName & arg)
{
    if (arg.type->equals(*type))
        return castColumn(arg, type, internal_settings);

    const size_t rows = arg.column->size();
    if (!type_name.column || type_name.column->size() != rows)
        type_name = {DataTypeString().createColumnConst(rows, type->getName()), make_intrusive<DataTypeString>(), ""};

    ColumnsWithTypeAndName arguments{arg, type_name};
    PreparedCast & cast = casts[arg.type->getName()];
    if (!cast.executable)
    {
        cast.function = createInternalCast(arg, type, CastType::nonAccurate, {}, nullptr, internal_settings);
        cast.executable = cast.function->prepare(arguments);
    }
    return cast.executable->execute(arguments, type, rows, /* dry_run = */ false);
}

}
