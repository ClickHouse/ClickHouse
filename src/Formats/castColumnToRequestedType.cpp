#include <Formats/castColumnToRequestedType.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <Formats/FormatSettings.h>
#include <Functions/DateTimeTransforms.h>
#include <Interpreters/castColumn.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Common/quoteString.h>

#include <algorithm>

#include <Poco/String.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int THERE_IS_NO_COLUMN;
}

namespace
{

void castImpl(
    ColumnWithTypeAndName & column,
    const DataTypePtr & requested_type,
    const RequestedTypeCastSettings & settings,
    size_t column_i,
    BlockMissingValues * block_missing_values);

ColumnPtr castRowsNotInNullMap(
    const ColumnWithTypeAndName & column,
    const DataTypePtr & requested_type,
    NullMapView null_map,
    const RequestedTypeCastSettings & settings)
{
    IColumn::Filter visible_rows(null_map.size());
    for (size_t i = 0; i < null_map.size(); ++i)
        visible_rows[i] = !null_map[i];

    ColumnWithTypeAndName visible{column.column->filter(visible_rows, -1), column.type, column.name};
    castImpl(visible, requested_type, settings, 0, nullptr);

    auto converted = IColumn::mutate(visible.column->convertToFullColumnIfConst());
    const size_t default_index = converted->size();
    requested_type->insertDefaultInto(*converted);
    auto indexes = ColumnUInt64::create(null_map.size());
    auto & index_data = indexes->getData();
    size_t visible_index = 0;
    for (size_t i = 0; i < null_map.size(); ++i)
    {
        if (null_map[i])
        {
            index_data[i] = default_index;
        }
        else
        {
            index_data[i] = visible_index;
            ++visible_index;
        }
    }
    return converted->index(*indexes, 0);
}

/// The date or time type to convert `from` to with a range check, nullptr if the conversion to `to` needs none.
DataTypePtr getRangeCheckedType(const DataTypePtr & from, const DataTypePtr & to, const RequestedTypeCastSettings & settings)
{
    if (!settings.check_date_range && !settings.check_timestamp_range)
        return nullptr;

    const WhichDataType source(removeNullable(from));
    DataTypePtr target_type = removeNullable(removeLowCardinality(to));
    const WhichDataType target(target_type);
    if (settings.check_date_range && source.isDate32() && (target.isDate() || target.isDateTime() || target.isDateTime64()))
        return target_type;
    if (settings.check_timestamp_range && source.isDateTime64())
    {
        if (target.isDateTime64())
            return target_type;
        if (target.isDate() || target.isDateTime())
            return make_intrusive<DataTypeDateTime64>(9, assert_cast<const DataTypeDateTime64 &>(*removeNullable(from)));
    }
    return nullptr;
}

/// Clamps the days of a `Date32` column to those whose midnight the `DateTime64` type `to` can hold.
ColumnPtr clampDays(const ColumnPtr & column, const DataTypeDateTime64 & to)
{
    const auto [min_day, max_day]
        = getDateTime64DayNumRange(DecimalUtils::scaleMultiplier<DateTime64::NativeType>(to.getScale()), to.getTimeZone());
    auto clamped = IColumn::mutate(column);
    auto * nullable = typeid_cast<ColumnNullable *>(clamped.get());
    for (auto & day : assert_cast<ColumnInt32 &>(nullable ? nullable->getNestedColumn() : *clamped).getData())
        day = std::clamp(day, min_day, max_day);
    return clamped;
}

/// Prepares `from` for the cast to `to`: the value of a NULL row is never converted, the row gets the default of `to`.
ColumnWithTypeAndName prepareForCast(
    ColumnWithTypeAndName from,
    const DataTypePtr & to,
    const RequestedTypeCastSettings & settings,
    size_t column_i = 0,
    BlockMissingValues * block_missing_values = nullptr)
{
    if (from.type->equals(*to))
        return from;

    if (const auto checked_type = getRangeCheckedType(from.type, to, settings))
    {
        const DataTypePtr type = from.type->isNullable() ? makeNullable(checked_type) : checked_type;
        from = {castColumn(from, type, InternalCastSettings{.throw_on_date_time_overflow = true}), type, from.name};
        if (type->equals(*to))
            return from;
    }
    if (settings.clamp_date_to_midnight && isDate32(removeNullable(from.type)))
    {
        const auto target_type = removeNullable(removeLowCardinality(to));
        if (const auto * date_time_64 = typeid_cast<const DataTypeDateTime64 *>(target_type.get()))
            from.column = clampDays(from.column, *date_time_64);
    }

    const bool to_can_be_null = isNullableOrLowCardinalityNullable(to);
    /// `Dynamic` and `Variant` hold NULL themselves, and `CAST` needs the dictionary to give them the `LowCardinality(T)` type.
    if (const auto * from_lc = typeid_cast<const DataTypeLowCardinality *>(from.type.get());
        from_lc && from_lc->getDictionaryType()->isNullable() && !canContainNull(*to) && settings.null_as_default)
    {
        const auto & lc_column = assert_cast<const ColumnLowCardinality &>(*from.column);
        DataTypePtr dictionary_type = removeNullable(from_lc->getDictionaryType());
        if (dictionary_type->equals(*removeLowCardinality(to)))
        {
            if (block_missing_values)
                for (size_t i = 0; i < lc_column.size(); ++i)
                    if (lc_column.isNullAt(i))
                        block_missing_values->setBit(column_i, i);
            from.column = lc_column.cloneWithDefaultOnNull();
            from.type = make_intrusive<DataTypeLowCardinality>(std::move(dictionary_type));
            return from;
        }
        if (!lc_column.containsNull())
            return from;
        from.column = from.column->convertToFullColumnIfLowCardinality();
        from.type = from_lc->getDictionaryType();
    }

    if (const auto * from_null = typeid_cast<const DataTypeNullable *>(from.type.get()))
    {
        const auto & from_null_column = assert_cast<const ColumnNullable &>(*from.column);
        ColumnWithTypeAndName nested{from_null_column.getNestedColumnPtr(), from_null->getNestedType(), from.name};
        const DataTypePtr to_nested = removeNullable(to);
        /// A column without a null map has no NULLs.
        std::optional<NullMapView> null_map = from_null_column.tryGetNullMapData();
        const bool has_nulls = null_map && !memoryIsZero(null_map->data(), 0, null_map->size());
        /// `Dynamic` and `Variant` hold NULL themselves, so their NULL rows stay NULL whatever `null_as_default` is.
        const bool strip_nullable = !canContainNull(*to)
            && (settings.null_as_default || (settings.null_tuple_as_default && isTuple(nested.type) && isTuple(to)));
        if (has_nulls && strip_nullable && settings.null_as_default && block_missing_values)
            block_missing_values->setBitsFromNullMap(column_i, *null_map);

        /// The column zero under a NULL row is the default of `to` only for an equal type with a trivial default.
        /// `CAST` itself keeps the NULL rows of every type but a tuple.
        const bool convert_visible_rows = has_nulls
            && (strip_nullable ? !nested.type->equals(*to_nested) || !to_nested->isDefaultInsertTrivial()
                               : settings.allow_types_conversion && to_can_be_null && isTuple(nested.type)
                                   && !nested.type->equals(*to_nested));
        if (convert_visible_rows)
            return {castRowsNotInNullMap(nested, to, *null_map, settings), to, from.name};

        if (strip_nullable)
        {
            if (has_nulls)
                nested.column = from_null_column.getNestedColumnWithDefaultOnNull();
            return prepareForCast(nested, to, settings);
        }

        nested = prepareForCast(nested, to_nested, settings);
        from.column = ColumnNullable::create(nested.column, from_null_column.tryGetNullMapColumnPtr());
        from.type = make_intrusive<DataTypeNullable>(nested.type);
        return from;
    }
    /// A `LowCardinality(Nullable)` column keeps its NULL rows for a Nullable `to`, as `CAST` does.
    if (const auto * to_null = typeid_cast<const DataTypeNullable *>(to.get()))
        return from.type->lowCardinality() ? from : prepareForCast(from, to_null->getNestedType(), settings);

    if (const auto * to_arr = typeid_cast<const DataTypeArray *>(to.get()))
    {
        /// `CAST` converts a map as the array of its unnamed (key, value) tuples.
        if (const auto * from_map = typeid_cast<const DataTypeMap *>(from.type.get()); from_map && settings.allow_types_conversion)
            from = {assert_cast<const ColumnMap &>(*from.column).getNestedColumnPtr(), from_map->getNestedTypeWithUnnamedTuple(), from.name};
        const auto * from_arr = typeid_cast<const DataTypeArray *>(from.type.get());
        if (!from_arr)
            return from;
        const auto & from_arr_column = assert_cast<const ColumnArray &>(*from.column);
        auto prepared = prepareForCast(
            {from_arr_column.getDataPtr(), from_arr->getNestedType(), from.name}, to_arr->getNestedType(), settings);
        /// An unchanged array keeps its custom name, such as `LineString`, which `CAST` needs for the geometry promotions.
        if (prepared.column == from_arr_column.getDataPtr() && prepared.type == from_arr->getNestedType())
            return from;
        from.column = ColumnArray::create(prepared.column, from_arr_column.getOffsetsPtr());
        from.type = make_intrusive<DataTypeArray>(prepared.type);
        return from;
    }
    if (const auto * to_map = typeid_cast<const DataTypeMap *>(to.get()))
    {
        /// `CAST` builds a map from the (key, value) tuples of a map or an array, or from a tuple of a key array and a value array.
        const DataTypes key_value_types = to_map->getKeyValueTypes();
        if (isTuple(from.type))
            return prepareForCast(from, make_intrusive<DataTypeTuple>(DataTypes{
                make_intrusive<DataTypeArray>(key_value_types[0]), make_intrusive<DataTypeArray>(key_value_types[1])}), settings);
        const auto * from_map = typeid_cast<const DataTypeMap *>(from.type.get());
        if (from_map)
            from = {assert_cast<const ColumnMap &>(*from.column).getNestedColumnPtr(), from_map->getNestedType(), from.name};
        auto entries = prepareForCast(from, make_intrusive<DataTypeArray>(make_intrusive<DataTypeTuple>(key_value_types)), settings);
        if (!from_map)
            return entries;
        const auto & entry_type = assert_cast<const DataTypeArray &>(*entries.type).getNestedType();
        return {ColumnMap::create(entries.column), make_intrusive<DataTypeMap>(assert_cast<const DataTypeTuple &>(*entry_type).getElements()), from.name};
    }
    if (const auto * to_tuple = typeid_cast<const DataTypeTuple *>(to.get()))
    {
        const auto * from_tuple = typeid_cast<const DataTypeTuple *>(from.type.get());
        if (!from_tuple)
            return from;

        const auto & tuple_column = assert_cast<const ColumnTuple &>(*from.column);
        const auto & source_types = from_tuple->getElements();
        const auto & target_types = to_tuple->getElements();
        VectorWithMemoryTracking<std::optional<size_t>> source_positions;
        /// Without type conversion the column is only relabeled, which pairs the elements by position.
        if (settings.allow_types_conversion && from_tuple->hasExplicitNames() && to_tuple->hasExplicitNames())
            source_positions = from_tuple->matchElementsByName(*to_tuple, settings.case_insensitive);
        const bool match_by_name = !source_positions.empty()
            && (settings.tuple_elements_by_name || std::ranges::any_of(source_positions, [](const auto & pos) { return pos.has_value(); }));
        if (!match_by_name && source_types.size() != target_types.size())
            return from;

        VectorWithMemoryTracking<std::optional<size_t>> target_positions(source_types.size());
        if (match_by_name)
        {
            for (size_t target_i = 0; target_i < source_positions.size(); ++target_i)
                if (source_positions[target_i])
                    target_positions[*source_positions[target_i]] = target_i;
        }
        else
        {
            for (size_t i = 0; i < source_types.size(); ++i)
                target_positions[i] = i;
        }

        Columns columns;
        DataTypes types;
        columns.reserve(source_types.size());
        types.reserve(source_types.size());
        for (size_t i = 0; i < source_types.size(); ++i)
        {
            if (!target_positions[i])
            {
                columns.push_back(tuple_column.getColumnPtr(i));
                types.push_back(source_types[i]);
                continue;
            }
            auto prepared = prepareForCast(
                {tuple_column.getColumnPtr(i), source_types[i], from.name}, target_types[*target_positions[i]], settings);
            columns.push_back(std::move(prepared.column));
            types.push_back(std::move(prepared.type));
        }

        /// An empty tuple has no element columns to carry its row count.
        from.column = columns.empty() ? ColumnTuple::create(tuple_column.size()) : ColumnTuple::create(std::move(columns));
        if (match_by_name)
            from.type = make_intrusive<DataTypeTuple>(std::move(types), from_tuple->getElementNames());
        else if (to_tuple->hasExplicitNames())
            from.type = make_intrusive<DataTypeTuple>(std::move(types), to_tuple->getElementNames());
        else
            from.type = make_intrusive<DataTypeTuple>(std::move(types));
        return from;
    }
    return from;
}

void castImpl(
    ColumnWithTypeAndName & column,
    const DataTypePtr & requested_type,
    const RequestedTypeCastSettings & settings,
    size_t column_i,
    BlockMissingValues * block_missing_values)
{
    /// `prepareForCast` expects the concrete column of each type, but `NativeReader` can give `Sparse` and `Replicated` ones.
    column.column = removeSpecialRepresentations(column.column);
    column = prepareForCast(column, requested_type, settings, column_i, block_missing_values);
    if (!settings.allow_types_conversion)
    {
        column.column = recursiveLowCardinalityTypeConversion(column.column, column.type, requested_type);
    }
    else
    {
        InternalCastSettings internal_settings{
            .check_conversion_from_numbers_to_enum = settings.check_conversion_from_numbers_to_enum,
            .format_settings = settings.format_settings};
        if (settings.tuple_elements_by_name)
            internal_settings.tuple_elements_matching
                = settings.case_insensitive ? TupleElementsMatching::ByNameCaseInsensitive : TupleElementsMatching::ByName;
        column.column = castColumn(column, requested_type, internal_settings);
    }
    column.type = requested_type;
}

void addConversionMessage(Exception & e, const String & column_name, const DataTypePtr & read_type, const DataTypePtr & requested_type)
{
    e.addMessage(fmt::format(
        "while converting column {} from type {} to type {}",
        backQuote(column_name), read_type->getName(), requested_type->getName()));
}

}

RequestedTypeCastSettings getCastSettingsOfReader(
    const String & format_name, const FormatSettings & format_settings, bool match_names_in_any_case)
{
    const bool check_range = format_settings.date_time_overflow_behavior != FormatSettings::DateTimeOverflowBehavior::Saturate;
    return {
        .null_as_default = format_settings.null_as_default,
        .case_insensitive = match_names_in_any_case,
        .check_conversion_from_numbers_to_enum = format_settings.check_conversion_from_numbers_to_enum,
        .check_date_range = check_range,
        .clamp_date_to_midnight = !check_range,
        .check_timestamp_range = check_range && Poco::toLower(format_name) == "orc",
        .format_settings = &format_settings};
}

void castColumnToRequestedType(
    ColumnWithTypeAndName & column,
    const DataTypePtr & requested_type,
    const RequestedTypeCastSettings & settings,
    size_t column_i,
    BlockMissingValues * block_missing_values)
{
    if (column.type->equals(*requested_type))
        return;

    const DataTypePtr read_type = column.type;
    try
    {
        castImpl(column, requested_type, settings, column_i, block_missing_values);
    }
    catch (Exception & e)
    {
        addConversionMessage(e, column.name, read_type, requested_type);
        throw;
    }
}

void castColumnToRequestedType(
    ColumnWithTypeAndName & column,
    const DataTypePtr & requested_type,
    NullMapView null_map,
    const RequestedTypeCastSettings & settings)
{
    if (column.type->equals(*requested_type))
        return;

    const DataTypePtr read_type = column.type;
    try
    {
        column.column = castRowsNotInNullMap(column, requested_type, null_map, settings);
        column.type = requested_type;
    }
    catch (Exception & e)
    {
        addConversionMessage(e, column.name, read_type, requested_type);
        throw;
    }
}

ColumnPtr createMissingColumn(
    const ColumnWithTypeAndName & header_column,
    size_t num_rows,
    bool allow_missing_columns,
    size_t column_i,
    BlockMissingValues * block_missing_values)
{
    if (!allow_missing_columns)
        throw Exception(ErrorCodes::THERE_IS_NO_COLUMN, "Column '{}' is not presented in input data.", header_column.name);

    if (block_missing_values)
        block_missing_values->setBits(column_i, num_rows);
    auto column = header_column.type->createColumn();
    header_column.type->insertManyDefaultsInto(*column, num_rows);
    return column;
}

void matchTupleElementsByName(ColumnWithTypeAndName & column, const DataTypePtr & requested_type)
{
    const auto * tuple_type = typeid_cast<const DataTypeTuple *>(removeNullable(column.type).get());
    const auto * requested_tuple_type = typeid_cast<const DataTypeTuple *>(removeNullable(requested_type).get());
    if (!tuple_type || !requested_tuple_type || !tuple_type->hasExplicitNames() || !requested_tuple_type->hasExplicitNames())
        return;

    DataTypes element_types;
    element_types.reserve(requested_tuple_type->getElements().size());
    for (size_t i = 0; i < requested_tuple_type->getElements().size(); ++i)
    {
        auto pos = tuple_type->tryGetPositionByName(requested_tuple_type->getNameByPosition(i + 1));
        element_types.push_back(pos ? tuple_type->getElement(*pos) : requested_tuple_type->getElement(i));
    }

    DataTypePtr target_type = make_intrusive<DataTypeTuple>(element_types, requested_tuple_type->getElementNames());
    if (column.type->isNullable())
        target_type = make_intrusive<DataTypeNullable>(target_type);

    column.column = castColumn(column, target_type, InternalCastSettings{.tuple_elements_matching = TupleElementsMatching::ByName});
    column.type = target_type;
}

}
