#include <Interpreters/castColumn.h>
#include <Functions/CastOverloadResolver.h>
#include <Functions/IFunction.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/NullableUtils.h>
#include <DataTypes/Utils.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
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

    FunctionBasePtr func_cast = cache ? cache->getOrSet(cast_type, from_name, to_name, std::move(get_cast_func)) : get_cast_func();

    if (cast_type == CastType::accurateOrNull)
        return func_cast->execute(arguments, makeNullable(type), arg.column->size(), /* dry_run = */ false);
    return func_cast->execute(arguments, type, arg.column->size(), /* dry_run = */ false);
}

ColumnPtr castColumn(const ColumnWithTypeAndName & arg, const DataTypePtr & type, InternalCastFunctionCache * cache)
{
    return castColumn(CastType::nonAccurate, arg, type, cache);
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
    const ColumnWithTypeAndName & arg, const DataTypePtr & type, InternalCastFunctionCache * cache, const ColumnPtr & skipped_rows)
{
    chassert(!type->isNullable());

    const ColumnPtr null_map_column = mergeNullMaps(getOuterNullMap(*arg.column), skipped_rows);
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

static ColumnPtr getAccurateCastFailureMapImpl(
    const ColumnWithTypeAndName & arg, const DataTypePtr & type, InternalCastFunctionCache * cache, bool inside_composite)
{
    const DataTypePtr from_type = removeLowCardinality(arg.type);
    const DataTypePtr to_type = removeLowCardinality(type);
    if (from_type->equals(*to_type))
        return {};

    const ColumnPtr column = arg.column->convertToFullColumnIfConst()->convertToFullColumnIfLowCardinality();

    /// A nullable composite value, like a `Nullable(Tuple)`, converts through its nested value. A NULL inside an
    /// array, a map or a tuple fails the cast to an element type that cannot hold it.
    const bool null_fails = inside_composite && !canContainNull(*to_type);
    if ((from_type->isNullable() || to_type->isNullable()) && !canBeAccurateCastOrNullTarget(to_type))
    {
        /// The NULLs of a source that is not `Nullable`, like those of a `Variant`, fit the nullable target.
        if (!from_type->isNullable())
            return getAccurateCastFailureMapImpl({column, from_type, arg.name}, removeNullable(to_type), cache, false);

        const auto & nullable = assert_cast<const ColumnNullable &>(*column);
        const DataTypePtr nested_type = removeNullable(from_type);
        const ColumnPtr null_map = nullable.tryGetNullMapColumnPtr();
        const size_t rows = column->size();
        const size_t null_rows = null_map ? countBytesInFilter(assert_cast<const ColumnUInt8 &>(*null_map).getData()) : 0;
        if (null_rows == 0)
            return getAccurateCastFailureMapImpl(
                {nullable.getNestedColumnPtr(), nested_type, arg.name}, removeNullable(to_type), cache, inside_composite);

        /// The nested value of a NULL row may be no value of its type, like the element 0 of an `Enum`, so it is not converted.
        ColumnPtr failures;
        if (null_rows != rows)
        {
            const auto & nulls = assert_cast<const ColumnUInt8 &>(*null_map).getData();
            IColumn::Filter not_null(rows);
            for (size_t row = 0; row < rows; ++row)
                not_null[row] = !nulls[row];

            const ColumnPtr not_null_values = nullable.getNestedColumn().filter(not_null, rows - null_rows);
            failures = getAccurateCastFailureMapImpl(
                {not_null_values, nested_type, arg.name}, removeNullable(to_type), cache, inside_composite);
            if (failures)
            {
                auto expanded = IColumn::mutate(std::move(failures));
                expanded->expand(not_null, false);
                failures = std::move(expanded);
            }
        }
        return null_fails ? mergeNullMaps(std::move(failures), null_map) : failures;
    }

    /// A `Variant` checks each alternative on its own values, and each row takes the result of its active alternative.
    const auto * from_variant = typeid_cast<const DataTypeVariant *>(from_type.get());
    if (from_variant && !typeid_cast<const DataTypeVariant *>(to_type.get()))
    {
        const auto & column_variant = assert_cast<const ColumnVariant &>(*column);
        const auto & variant_types = from_variant->getVariants();
        Columns variant_failures(variant_types.size());
        for (size_t global_discriminator = 0; global_discriminator < variant_types.size(); ++global_discriminator)
        {
            const auto & variant = column_variant.getVariantPtrByGlobalDiscriminator(global_discriminator);
            if (!variant->empty())
                variant_failures[global_discriminator] = getAccurateCastFailureMapImpl(
                    {variant, variant_types[global_discriminator], arg.name}, to_type, cache, inside_composite);
        }

        auto result = ColumnUInt8::create(column_variant.size(), UInt8(0));
        auto & rows = result->getData();
        for (size_t row = 0; row < rows.size(); ++row)
        {
            const auto global_discriminator = column_variant.globalDiscriminatorAt(row);
            if (global_discriminator == ColumnVariant::NULL_DISCRIMINATOR)
                rows[row] = null_fails;
            else if (const auto & failures = variant_failures[global_discriminator])
                rows[row] = assert_cast<const ColumnUInt8 &>(*failures).getData()[column_variant.offsetAt(row)];
        }
        return result;
    }

    if (const auto * from_map = typeid_cast<const DataTypeMap *>(from_type.get()))
        return getAccurateCastFailureMapImpl(
            {assert_cast<const ColumnMap &>(*column).getNestedColumnPtr(), from_map->getNestedTypeWithUnnamedTuple(), arg.name},
            to_type, cache, true);

    const auto * from_tuple = typeid_cast<const DataTypeTuple *>(from_type.get());
    if (const auto * to_map = typeid_cast<const DataTypeMap *>(to_type.get()))
    {
        /// A map is cast from an array of key-value tuples, or from a tuple of a key array and a value array.
        if (!from_tuple)
            return getAccurateCastFailureMapImpl({column, from_type, arg.name}, to_map->getNestedTypeWithUnnamedTuple(), cache, true);
        if (from_tuple->getElements().size() != 2)
            return {};

        const auto & elements = assert_cast<const ColumnTuple &>(*column).getColumns();
        const auto key_value_types = to_map->getKeyValueTypes();
        ColumnPtr result;
        for (size_t i = 0; i < 2; ++i)
            result = mergeNullMaps(std::move(result), getAccurateCastFailureMapImpl(
                {elements[i], from_tuple->getElements()[i], arg.name}, make_intrusive<DataTypeArray>(key_value_types[i]), cache, true));
        return result;
    }

    const auto * from_array = typeid_cast<const DataTypeArray *>(from_type.get());
    const auto * to_array = typeid_cast<const DataTypeArray *>(to_type.get());
    if (from_array && to_array)
    {
        const auto & array = assert_cast<const ColumnArray &>(*column);
        const ColumnPtr element_failures = getAccurateCastFailureMapImpl(
            {array.getDataPtr(), from_array->getNestedType(), arg.name}, to_array->getNestedType(), cache, true);
        if (!element_failures)
            return {};

        const auto & elements = assert_cast<const ColumnUInt8 &>(*element_failures).getData();
        const auto & offsets = array.getOffsets();
        auto result = ColumnUInt8::create(array.size(), UInt8(0));
        auto & rows = result->getData();
        for (size_t row = 0; row < rows.size(); ++row)
            for (size_t element = offsets[static_cast<ssize_t>(row) - 1]; element < offsets[row]; ++element)
                rows[row] |= elements[element];
        return result;
    }

    const auto * to_tuple = typeid_cast<const DataTypeTuple *>(to_type.get());
    if (from_tuple && to_tuple)
    {
        const auto positions = tryGetTupleCastElementPositions(*from_tuple, *to_tuple);
        if (!positions)
            return {};

        const auto & elements = assert_cast<const ColumnTuple &>(*column).getColumns();
        ColumnPtr result;
        for (size_t i = 0; i < positions->size(); ++i)
            if (const auto & position = (*positions)[i])
                result = mergeNullMaps(std::move(result), getAccurateCastFailureMapImpl(
                    {elements[*position], from_tuple->getElements()[*position], arg.name}, to_tuple->getElements()[i], cache, true));
        return result;
    }

    if (!canBeAccurateCastOrNullTarget(to_type))
        return {};

    /// `canBeSafelyCast` pairs the elements of tuples by position, while the cast pairs named ones by name.
    if (!isTuple(removeNullable(from_type)) && canBeSafelyCast(from_type, to_type))
        return {};

    const ColumnPtr converted = castColumnAccurateOrNullSkipNulls({column, from_type, arg.name}, removeNullable(to_type), cache);
    ColumnPtr failures = assert_cast<const ColumnNullable &>(*converted).tryGetNullMapColumnPtr();
    if (null_fails)
        failures = mergeNullMaps(std::move(failures), getOuterNullMap(*column));
    return failures;
}

ColumnPtr getAccurateCastFailureMap(const ColumnWithTypeAndName & arg, const DataTypePtr & type, InternalCastFunctionCache * cache)
{
    return getAccurateCastFailureMapImpl(arg, type, cache, false);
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
        return castColumn(arg, type);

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
