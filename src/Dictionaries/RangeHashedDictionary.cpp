#include <Dictionaries/RangeHashedDictionary.h>

#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnVector.h>
#include <Common/typeid_cast.h>
#include <Core/callOnTypeIndex.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeTime.h>
#include <DataTypes/DataTypeTime64.h>
#include <DataTypes/DataTypesDecimal.h>

#include <optional>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int TYPE_MISMATCH;
}

namespace impl
{

namespace
{

/// Calls `func` with the type of the column of a range of `range_type`.
template <typename F>
void callOnRangeType(const DataTypePtr & range_type, F && func)
{
    auto call = [&](const auto & types)
    {
        using Types = std::decay_t<decltype(types)>;
        using DataType = typename Types::LeftType;

        if constexpr ((IsDataTypeDecimalOrNumber<DataType> || IsDataTypeDateOrDateTimeOrTime<DataType> || IsDataTypeEnum<DataType>)
            && !std::is_same_v<DataType, DataTypeBFloat16>)
        {
            using ColumnType = typename DataType::ColumnType;

            /// There is no stored type for the values of more than 256 bits (see `RangeStorageValues`),
            /// so the code is not instantiated for the 512-bit types, and a range of such a type is refused.
            if constexpr (sizeof(typename ColumnType::ValueType) <= sizeof(Int256))
            {
                func(TypePair<ColumnType, void>());
                return true;
            }
        }

        return false;
    };

    auto type_index = range_type->getTypeId();
    if (!callOnIndexAndDataType<void>(type_index, call))
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Dictionary structure type of 'range_min' and 'range_max' should "
                        "be an Integer, Float, Decimal, Date, Date32, DateTime DateTime64, or Enum, of at most 256 bits."
                        " Actual 'range_min' and 'range_max' type is {}",
                        range_type->getName());
    }
}

/// `std::numeric_limits` is not specialized for `Decimal` (which is the type of the values of
/// `DateTime64`, `Time64` and `Decimal*` range columns), so it would value-initialize to zero.
/// That turns an open-ended (NULL bound) interval into an empty one, so a lookup falling into it
/// returns nothing. Use the limits of the underlying native type for decimal types.
///
/// `std::numeric_limits::min` of a floating point type is its least positive value, and `max` is its greatest
/// finite value. An open-ended interval with these bounds has no zero, no negative values and no infinity,
/// so the bounds of such an interval of floating point numbers are the infinities.
template <typename RangeType>
constexpr RangeType rangeTypeMin()
{
    if constexpr (is_decimal<RangeType>)
        return RangeType{std::numeric_limits<typename RangeType::NativeType>::min()};
    else if constexpr (std::is_floating_point_v<RangeType>)
        return -std::numeric_limits<RangeType>::infinity();
    else
        return std::numeric_limits<RangeType>::min();
}

template <typename RangeType>
constexpr RangeType rangeTypeMax()
{
    if constexpr (is_decimal<RangeType>)
        return RangeType{std::numeric_limits<typename RangeType::NativeType>::max()};
    else if constexpr (std::is_floating_point_v<RangeType>)
        return std::numeric_limits<RangeType>::infinity();
    else
        return std::numeric_limits<RangeType>::max();
}

/// The type that the values of the type `RangeType` are stored as, see `RangeStorageValues`.
template <typename RangeType>
using RangeStorageTypeOf = std::conditional_t<std::is_floating_point_v<RangeType>, RangeType,
    std::conditional_t<sizeof(RangeType) <= 4, Int32,
    std::conditional_t<sizeof(RangeType) == 8, Int64,
    std::conditional_t<sizeof(RangeType) == 16, Int128, Int256>>>>;

/// The greatest values of an unsigned integer of the size of the stored type are not values of the stored type,
/// which is signed. So its values are shifted by a half of their range: the highest bit is flipped.
template <typename RangeType>
constexpr bool is_shifted_in_range_storage = is_unsigned_v<RangeType> && sizeof(RangeType) == sizeof(RangeStorageTypeOf<RangeType>);

template <typename RangeType>
constexpr RangeType highest_bit = RangeType(1) << (sizeof(RangeType) * 8 - 1);

template <typename RangeType>
RangeStorageTypeOf<RangeType> toRangeStorage(RangeType value)
{
    /// Otherwise the conversion below would cut the value.
    static_assert(sizeof(RangeType) <= sizeof(RangeStorageTypeOf<RangeType>));

    if constexpr (is_decimal<RangeType>)
        return value.value;
    else if constexpr (is_shifted_in_range_storage<RangeType>)
        return static_cast<RangeStorageTypeOf<RangeType>>(value ^ highest_bit<RangeType>);
    else
        return static_cast<RangeStorageTypeOf<RangeType>>(value);
}

template <typename RangeType>
RangeType fromRangeStorage(RangeStorageTypeOf<RangeType> value)
{
    if constexpr (is_decimal<RangeType>)
        return RangeType{value};
    else if constexpr (is_shifted_in_range_storage<RangeType>)
        return static_cast<RangeType>(value) ^ highest_bit<RangeType>;
    else
        return static_cast<RangeType>(value);
}

}

RangeStorageValues createRangeStorageValues(const DataTypePtr & range_type)
{
    RangeStorageValues res;

    callOnRangeType(range_type, [&](const auto & types)
    {
        using RangeColumnType = typename std::decay_t<decltype(types)>::LeftType;
        using RangeType = typename RangeColumnType::ValueType;

        res.template emplace<PaddedPODArray<RangeStorageTypeOf<RangeType>>>();
    });

    return res;
}

RangeStorageValues toRangeStorageValues(
    const IColumn & column,
    std::optional<NullMapView> null_map,
    bool null_is_greatest,
    const DataTypePtr & range_type,
    const IDictionary & dictionary,
    std::string_view column_description)
{
    RangeStorageValues res;

    callOnRangeType(range_type, [&](const auto & types)
    {
        using RangeColumnType = typename std::decay_t<decltype(types)>::LeftType;
        using RangeType = typename RangeColumnType::ValueType;

        const auto * column_typed = typeid_cast<const RangeColumnType *>(&column);
        if (!column_typed)
            throw Exception(ErrorCodes::TYPE_MISMATCH,
                "Dictionary {} {} column type should be equal to {}",
                dictionary.getFullName(),
                column_description,
                range_type->getName());

        const auto & data = column_typed->getData();
        const size_t size = data.size();

        auto & values = res.template emplace<PaddedPODArray<RangeStorageTypeOf<RangeType>>>(size);
        for (size_t i = 0; i < size; ++i)
            values[i] = toRangeStorage<RangeType>(data[i]);

        if (null_map)
        {
            const auto null_value = toRangeStorage<RangeType>(null_is_greatest ? rangeTypeMax<RangeType>() : rangeTypeMin<RangeType>());
            for (size_t i = 0; i < size; ++i)
                if ((*null_map)[i])
                    values[i] = null_value;
        }
    });

    return res;
}

void fillColumnFromRangeStorageValues(
    IColumn & column,
    const RangeStorageValues & values,
    const DataTypePtr & range_type,
    const IDictionary & dictionary,
    std::string_view column_description)
{
    callOnRangeType(range_type, [&](const auto & types)
    {
        using RangeColumnType = typename std::decay_t<decltype(types)>::LeftType;
        using RangeType = typename RangeColumnType::ValueType;

        auto * column_typed = typeid_cast<RangeColumnType *>(&column);
        if (!column_typed)
            throw Exception(ErrorCodes::TYPE_MISMATCH,
                "Dictionary {} {} column type should be equal to {}",
                dictionary.getFullName(),
                column_description,
                range_type->getName());

        const auto & stored_values = std::get<PaddedPODArray<RangeStorageTypeOf<RangeType>>>(values);
        const size_t size = stored_values.size();

        auto & data = column_typed->getData();
        data.resize(size);
        for (size_t i = 0; i < size; ++i)
            data[i] = fromRangeStorage<RangeType>(stored_values[i]);
    });
}

}

template <DictionaryKeyType dictionary_key_type>
ColumnPtr RangeHashedDictionary<dictionary_key_type>::getColumn(
    const std::string & attribute_name,
    const DataTypePtr & attribute_type,
    const Columns & key_columns,
    const DataTypes & key_types,
    DefaultOrFilter default_or_filter) const
{
    bool is_short_circuit = std::holds_alternative<RefFilter>(default_or_filter);
    chassert(is_short_circuit || std::holds_alternative<RefDefault>(default_or_filter));

    if (dictionary_key_type == DictionaryKeyType::Complex)
    {
        auto key_types_copy = key_types;
        key_types_copy.pop_back();
        dict_struct.validateKeyTypes(key_types_copy);
    }

    ColumnPtr result;

    const auto & dictionary_attribute = dict_struct.getAttribute(attribute_name, attribute_type);
    const size_t attribute_index = dict_struct.attribute_name_to_index.find(attribute_name)->second;
    const auto & attribute = attributes[attribute_index];

    /// Cast range column to storage type
    Columns modified_key_columns = key_columns;
    const ColumnPtr & range_storage_column = key_columns.back();
    ColumnWithTypeAndName column_to_cast = {range_storage_column->convertToFullColumnIfConst(), key_types.back(), ""};
    modified_key_columns.back() = castColumnAccurate(column_to_cast, dict_struct.range_min->type);

    size_t keys_size = key_columns.front()->size();
    bool is_attribute_nullable = attribute.is_value_nullable.has_value();

    ColumnUInt8::MutablePtr col_null_map_to;
    ColumnUInt8::Container * vec_null_map_to = nullptr;
    if (is_attribute_nullable)
    {
        col_null_map_to = ColumnUInt8::create(keys_size, false);
        vec_null_map_to = &col_null_map_to->getData();
    }

    auto type_call = [&](const auto & dictionary_attribute_type)
    {
        using Type = std::decay_t<decltype(dictionary_attribute_type)>;
        using AttributeType = typename Type::AttributeType;
        using ValueType = DictionaryValueType<AttributeType>;
        using ColumnProvider = DictionaryAttributeColumnProvider<AttributeType>;

        auto column = ColumnProvider::getColumn(dictionary_attribute, keys_size);

        /// The type of the attribute is checked here and not in the loops over the keys, see the declaration of the loops.
        const auto & attribute_container = std::get<AttributeContainerType<ValueType>>(attribute.container);

        if (is_short_circuit)
        {
            IColumn::Filter & default_mask = std::get<RefFilter>(default_or_filter).get();

            PaddedPODArray<UInt64> value_indexes;
            const size_t keys_found = findValueIndexes(modified_key_columns, value_indexes);

            if constexpr (is_column_attribute_value<ValueType>)
            {
                auto * out = column.get();

                if (is_attribute_nullable)
                    getItemsShortCircuitImpl<ValueType, true>(
                        attribute,
                        attribute_container,
                        value_indexes,
                        keys_found,
                        [&](size_t row, const ColumnAttributeValue<ValueType> & value, bool is_null)
                        {
                            (*vec_null_map_to)[row] = is_null;
                            value.insertInto(*out);
                        },
                        default_mask);
                else
                    getItemsShortCircuitImpl<ValueType, false>(
                        attribute,
                        attribute_container,
                        value_indexes,
                        keys_found,
                        [&](size_t, const ColumnAttributeValue<ValueType> & value, bool) { value.insertInto(*out); },
                        default_mask);
            }
            else if constexpr (std::is_same_v<ValueType, std::string_view>)
            {
                auto * out = column.get();

                if (is_attribute_nullable)
                    getItemsShortCircuitImpl<ValueType, true>(
                        attribute,
                        attribute_container,
                        value_indexes,
                        keys_found,
                        [&](size_t row, std::string_view value, bool is_null)
                        {
                            (*vec_null_map_to)[row] = is_null;
                            out->insertData(value.data(), value.size());
                        },
                        default_mask);
                else
                    getItemsShortCircuitImpl<ValueType, false>(
                        attribute,
                        attribute_container,
                        value_indexes,
                        keys_found,
                        [&](size_t, std::string_view value, bool) { out->insertData(value.data(), value.size()); },
                        default_mask);
            }
            else
            {
                auto & out = column->getData();

                if (is_attribute_nullable)
                    getItemsShortCircuitImpl<ValueType, true>(
                        attribute,
                        attribute_container,
                        value_indexes,
                        keys_found,
                        [&](size_t row, const auto value, bool is_null)
                        {
                            (*vec_null_map_to)[row] = is_null;
                            out[row] = value;
                        },
                        default_mask);
                else
                    getItemsShortCircuitImpl<ValueType, false>(
                        attribute,
                        attribute_container,
                        value_indexes,
                        keys_found,
                        [&](size_t row, const auto value, bool) { out[row] = value; },
                        default_mask);
            }
        }
        else
        {
            const ColumnPtr & default_values_column = std::get<RefDefault>(default_or_filter).get();

            DictionaryDefaultValueExtractor<AttributeType> default_value_extractor(
            dictionary_attribute.null_value, default_values_column);

            PaddedPODArray<UInt64> value_indexes;
            const size_t keys_found = findValueIndexes(modified_key_columns, value_indexes);

            if constexpr (is_column_attribute_value<ValueType>)
            {
                auto * out = column.get();

                if (is_attribute_nullable)
                    getItemsImpl<ValueType, true>(
                        attribute,
                        attribute_container,
                        value_indexes,
                        keys_found,
                        [&](size_t row, const ColumnAttributeValue<ValueType> & value, bool is_null)
                        {
                            (*vec_null_map_to)[row] = is_null;
                            value.insertInto(*out);
                        },
                        default_value_extractor);
                else
                    getItemsImpl<ValueType, false>(
                        attribute,
                        attribute_container,
                        value_indexes,
                        keys_found,
                        [&](size_t, const ColumnAttributeValue<ValueType> & value, bool) { value.insertInto(*out); },
                        default_value_extractor);
            }
            else if constexpr (std::is_same_v<ValueType, std::string_view>)
            {
                auto * out = column.get();

                if (is_attribute_nullable)
                    getItemsImpl<ValueType, true>(
                        attribute,
                        attribute_container,
                        value_indexes,
                        keys_found,
                        [&](size_t row, std::string_view value, bool is_null)
                        {
                            (*vec_null_map_to)[row] = is_null;
                            out->insertData(value.data(), value.size());
                        },
                        default_value_extractor);
                else
                    getItemsImpl<ValueType, false>(
                        attribute,
                        attribute_container,
                        value_indexes,
                        keys_found,
                        [&](size_t, std::string_view value, bool)
                        {
                            out->insertData(value.data(), value.size());
                        },
                        default_value_extractor);
            }
            else
            {
                auto & out = column->getData();

                if (is_attribute_nullable)
                    getItemsImpl<ValueType, true>(
                        attribute,
                        attribute_container,
                        value_indexes,
                        keys_found,
                        [&](size_t row, const auto value, bool is_null)
                        {
                            (*vec_null_map_to)[row] = is_null;
                            out[row] = value;
                        },
                        default_value_extractor);
                else
                    getItemsImpl<ValueType, false>(
                        attribute,
                        attribute_container,
                        value_indexes,
                        keys_found,
                        [&](size_t row, const auto value, bool)
                        {
                            out[row] = value;
                        },
                        default_value_extractor);
            }
        }

        result = std::move(column);
    };

    callOnDictionaryAttributeType(attribute.type, type_call);

    if (is_attribute_nullable)
        result = ColumnNullable::create(result, std::move(col_null_map_to));

    return result;
}

template
ColumnPtr RangeHashedDictionary<DictionaryKeyType::Simple>::getColumn(
    const std::string & attribute_name,
    const DataTypePtr & attribute_type,
    const Columns & key_columns,
    const DataTypes & key_types,
    DefaultOrFilter default_or_filter) const;

template
ColumnPtr RangeHashedDictionary<DictionaryKeyType::Complex>::getColumn(
    const std::string & attribute_name,
    const DataTypePtr & attribute_type,
    const Columns & key_columns,
    const DataTypes & key_types,
    DefaultOrFilter default_or_filter) const;

}
