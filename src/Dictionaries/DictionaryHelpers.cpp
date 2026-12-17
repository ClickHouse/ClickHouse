#include <Dictionaries/DictionaryHelpers.h>

#include <Common/assert_cast.h>
#include <Common/memcpySmall.h>
#include <base/unaligned.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int TYPE_MISMATCH;
}

DictionaryAttributeResultColumn::DictionaryAttributeResultColumn(
    AttributeUnderlyingType type, const DictionaryAttribute & dictionary_attribute, size_t size)
{
    auto type_call = [&](const auto & dictionary_attribute_type)
    {
        using Type = std::decay_t<decltype(dictionary_attribute_type)>;
        using AttributeType = typename Type::AttributeType;
        using ValueType = DictionaryValueType<AttributeType>;

        auto typed_column = DictionaryAttributeColumnProvider<AttributeType>::getColumn(dictionary_attribute, size);

        if constexpr (!is_column_attribute_value<ValueType> && !std::is_same_v<ValueType, std::string_view>)
        {
            data = reinterpret_cast<char *>(typed_column->getData().data());
            value_size = sizeof(ValueType);
        }

        column = std::move(typed_column);
    };

    callOnDictionaryAttributeType(type, type_call);
}

DictionaryDefaultValues::DictionaryDefaultValues(
    const IColumn & result_column, const Field & attribute_default_value, const ColumnPtr & default_values_column)
{
    if (default_values_column != nullptr && isColumnConst(*default_values_column))
    {
        setConstant(result_column, (*default_values_column)[0]);
    }
    else if (default_values_column == nullptr)
    {
        setConstant(result_column, attribute_default_value);
    }
    else
    {
        const IColumn * values = default_values_column.get();

        if (const auto * nullable_column = typeid_cast<const ColumnNullable *>(values))
        {
            values = &nullable_column->getNestedColumn();
            if (auto nullable_null_map = nullable_column->tryGetNullMapData())
                null_map = nullable_null_map->data();
        }

        if (typeid(*values) != typeid(result_column))
            throw Exception(ErrorCodes::TYPE_MISMATCH, "Type of default column is not the same as dictionary attribute type.");

        column = values;
    }
}

void DictionaryDefaultValues::setConstant(const IColumn & result_column, const Field & value)
{
    is_constant = true;
    constant_is_null = value.isNull();

    if (result_column.isFixedAndContiguous())
    {
        /// The bytes of the value, as the column of the result keeps them. NULL has the bytes of the default value.
        auto holder = result_column.cloneEmpty();
        if (constant_is_null)
            holder->insertDefault();
        else
            holder->insert(value);

        std::string_view bytes = holder->getRawData();
        if (bytes.size() > sizeof(constant_bytes))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected size of a value of a dictionary attribute: {}", bytes.size());
        memcpy(constant_bytes, bytes.data(), bytes.size());
    }
    else if (!constant_is_null)
    {
        constant = value;

        /// The type of the value is checked here, and not when it is inserted for a key that is not found.
        if (typeid_cast<const ColumnString *>(&result_column))
        {
            /// A copy with the padding of `PODArray`, so that it can be read past its end, see `getString`.
            const String & string = constant.safeGet<String>();
            constant_string_chars.assign(string.data(), string.data() + string.size());
            constant_string = {constant_string_chars.data(), constant_string_chars.size()};
        }
        else if (typeid_cast<const ColumnArray *>(&result_column))
            std::ignore = constant.safeGet<Array>();
        else if (typeid_cast<const ColumnMap *>(&result_column))
            std::ignore = constant.safeGet<Map>();
        else
            std::ignore = constant.safeGet<Object>();
    }
}

namespace
{

/// `value_size` is a template argument, so that a value is copied by a couple of instructions.
template <size_t value_size>
void fillDefaultValuesImpl(
    char * __restrict values, const UInt8 * __restrict states, size_t size, const char * __restrict default_values, bool is_constant)
{
    if (is_constant)
    {
        char value[value_size];
        memcpy(value, default_values, value_size);

        for (size_t i = 0; i < size; ++i)
            if (states[i] != DictionaryLookupState::found)
                memcpy(values + i * value_size, value, value_size);
    }
    else
    {
        for (size_t i = 0; i < size; ++i)
            if (states[i] != DictionaryLookupState::found)
                memcpy(values + i * value_size, default_values + i * value_size, value_size);
    }
}

/// The same for the values that fit into a register, `T` is an unsigned integer of their size: every value is
/// written, either the default one or what it was, so the loops have no branches and the compiler vectorizes them.
template <typename T>
void selectDefaultValuesImpl(
    char * __restrict values, const UInt8 * __restrict states, size_t size, const char * __restrict default_values, bool is_constant)
{
    if (is_constant)
    {
        const T value = unalignedLoad<T>(default_values);

        for (size_t i = 0; i < size; ++i)
        {
            const T current = unalignedLoad<T>(values + i * sizeof(T));
            unalignedStore<T>(values + i * sizeof(T), states[i] != DictionaryLookupState::found ? value : current);
        }
    }
    else
    {
        for (size_t i = 0; i < size; ++i)
        {
            const T current = unalignedLoad<T>(values + i * sizeof(T));
            const T value = unalignedLoad<T>(default_values + i * sizeof(T));
            unalignedStore<T>(values + i * sizeof(T), states[i] != DictionaryLookupState::found ? value : current);
        }
    }
}

}

void DictionaryDefaultValues::fillValues(char * values, size_t value_size, const UInt8 * states, size_t size) const
{
    const char * default_values = is_constant ? constant_bytes : column->getRawData().data();

    switch (value_size)
    {
        case 1: selectDefaultValuesImpl<UInt8>(values, states, size, default_values, is_constant); break;
        case 2: selectDefaultValuesImpl<UInt16>(values, states, size, default_values, is_constant); break;
        case 4: selectDefaultValuesImpl<UInt32>(values, states, size, default_values, is_constant); break;
        case 8: selectDefaultValuesImpl<UInt64>(values, states, size, default_values, is_constant); break;
        case 16: fillDefaultValuesImpl<16>(values, states, size, default_values, is_constant); break;
        case 32: fillDefaultValuesImpl<32>(values, states, size, default_values, is_constant); break;
        case 64: fillDefaultValuesImpl<64>(values, states, size, default_values, is_constant); break;
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected size of a value of a dictionary attribute: {}", value_size);
    }
}

void DictionaryDefaultValues::fillNullMap(UInt8 * result_null_map, const UInt8 * states, size_t size) const
{
    /// The loops have no branches, and the arrays do not overlap, so the compiler vectorizes them.
    UInt8 * __restrict res = result_null_map;
    const UInt8 * __restrict states_data = states;

    if (constant_is_null)
    {
        for (size_t i = 0; i < size; ++i)
            res[i] |= static_cast<UInt8>(states_data[i] != DictionaryLookupState::found);
    }
    else if (null_map)
    {
        const UInt8 * __restrict default_null_map = null_map;

        for (size_t i = 0; i < size; ++i)
        {
            const UInt8 is_null = static_cast<UInt8>(states_data[i] == DictionaryLookupState::null) | default_null_map[i];
            res[i] = states_data[i] != DictionaryLookupState::found ? is_null : res[i];
        }
    }
    else
    {
        for (size_t i = 0; i < size; ++i)
        {
            const UInt8 is_null = states_data[i] == DictionaryLookupState::null;
            res[i] = states_data[i] != DictionaryLookupState::found ? is_null : res[i];
        }
    }
}

namespace
{

template <size_t value_size>
void gatherDictionaryValuesImpl(
    char * __restrict values,
    const char * const * __restrict data_of_shards,
    const UInt32 * __restrict shards,
    const ssize_t * __restrict element_indexes,
    size_t size)
{
    if (shards)
    {
        for (size_t i = 0; i < size; ++i)
        {
            const ssize_t element_index = element_indexes[i];
            if (element_index != -1)
                memcpy(values + i * value_size, data_of_shards[shards[i]] + element_index * value_size, value_size);
            else
                memset(values + i * value_size, 0, value_size);
        }
    }
    else
    {
        const char * data = data_of_shards[0];

        for (size_t i = 0; i < size; ++i)
        {
            const ssize_t element_index = element_indexes[i];
            if (element_index != -1)
                memcpy(values + i * value_size, data + element_index * value_size, value_size);
            else
                memset(values + i * value_size, 0, value_size);
        }
    }
}

}

void gatherDictionaryValues(
    char * values,
    size_t value_size,
    const char * const * data_of_shards,
    const UInt32 * shards,
    const ssize_t * element_indexes,
    size_t size)
{
    switch (value_size)
    {
        case 1: gatherDictionaryValuesImpl<1>(values, data_of_shards, shards, element_indexes, size); break;
        case 2: gatherDictionaryValuesImpl<2>(values, data_of_shards, shards, element_indexes, size); break;
        case 4: gatherDictionaryValuesImpl<4>(values, data_of_shards, shards, element_indexes, size); break;
        case 8: gatherDictionaryValuesImpl<8>(values, data_of_shards, shards, element_indexes, size); break;
        case 16: gatherDictionaryValuesImpl<16>(values, data_of_shards, shards, element_indexes, size); break;
        case 32: gatherDictionaryValuesImpl<32>(values, data_of_shards, shards, element_indexes, size); break;
        case 64: gatherDictionaryValuesImpl<64>(values, data_of_shards, shards, element_indexes, size); break;
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected size of a value of a dictionary attribute: {}", value_size);
    }
}

std::string_view DictionaryDefaultValues::getString(size_t row) const
{
    if (is_constant)
        return constant_string;

    return assert_cast<const ColumnString &>(*column).getDataAt(row);
}

void DictionaryDefaultValues::insertInto(IColumn & out, size_t row) const
{
    if (!is_constant)
    {
        Field value;
        column->get(row, value);
        out.insert(value);
    }
    else if (constant_is_null)
        out.insertDefault();
    else
        out.insert(constant);
}

void convertDictionaryLookupStatesToDefaultMask(UInt8 * default_mask, UInt8 * null_map, size_t size)
{
    UInt8 * __restrict mask = default_mask;
    UInt8 * __restrict res = null_map;

    for (size_t i = 0; i < size; ++i)
    {
        const UInt8 state = mask[i];
        res[i] = state != DictionaryLookupState::found;
        mask[i] = state == DictionaryLookupState::not_found;
    }
}

namespace
{

/// Copies a value to the characters of a `String` result, see `insertDictionaryStringValues`.
ALWAYS_INLINE void copyStringValue(UInt8 * __restrict to, const char * __restrict from, size_t size)
{
    /// A short value is copied by one 16-byte load and store. `memcpy` is faster than that for the longer ones.
    if (size <= 16)
        memcpySmallAllowReadWriteOverflow15(to, from, size);
    else
        memcpy(to, from, size);
}

}

void insertDictionaryStringValues(
    ColumnString & out,
    std::string_view * values,
    const UInt8 * states,
    size_t size,
    const DictionaryDefaultValues * default_values)
{
    /// The keys that have no value get their values here, so that the loops below do not look at the states.
    UInt8 any_key_without_value = 0;
    for (size_t i = 0; i < size; ++i)
        any_key_without_value |= states[i];

    if (any_key_without_value)
    {
        for (size_t i = 0; i < size; ++i)
            if (states[i] != DictionaryLookupState::found)
                values[i] = default_values ? default_values->getString(i) : std::string_view{};
    }

    auto & chars = out.getChars();
    auto & offsets = out.getOffsets();

    /// The offsets first: then the characters are allocated once, and the loop that copies them checks nothing.
    /// Inserting the values one by one costs more than the lookups when the values are short.
    const size_t old_rows = offsets.size();
    offsets.resize(old_rows + size);
    IColumn::Offset * __restrict res_offsets = offsets.data() + old_rows;

    const IColumn::Offset old_bytes = chars.size();
    IColumn::Offset end = old_bytes;
    for (size_t i = 0; i < size; ++i)
    {
        end += values[i].size();
        res_offsets[i] = end;
    }

    chars.resize(end);
    UInt8 * __restrict res_chars = chars.data();

    /// The values can be read past their ends: the layouts keep them in `Arena`, which has the padding, and so do
    /// the default values (`DictionaryDefaultValues::getString`). The characters of the result can be written past
    /// their end (`PaddedPODArray`), and a copy writes over what the copy of the previous value left after it.
    IColumn::Offset begin = old_bytes;
    for (size_t i = 0; i < size; ++i)
    {
        copyStringValue(res_chars + begin, values[i].data(), values[i].size());
        begin = res_offsets[i];
    }
}

void insertDictionaryColumnValues(
    IColumn & out,
    const IColumn * const * columns_of_shards,
    const UInt32 * shards,
    const UInt64 * rows,
    const UInt8 * states,
    size_t size,
    const DictionaryDefaultValues * default_values)
{
    for (size_t i = 0; i < size; ++i)
    {
        if (states[i] == DictionaryLookupState::found)
            out.insertFrom(*columns_of_shards[shards ? shards[i] : 0], rows[i]);
        else if (default_values)
            default_values->insertInto(out, i);
        else
            out.insertDefault();
    }
}

MutableColumns deserializeColumnsFromKeys(
    const DictionaryStructure & dictionary_structure,
    PaddedSpan<const std::string_view> keys,
    size_t start,
    size_t end)
{
    MutableColumns result_columns;
    result_columns.reserve(dictionary_structure.key->size());

    for (const DictionaryAttribute & attribute : *dictionary_structure.key)
        result_columns.emplace_back(attribute.type->createColumn());

    for (size_t index = start; index < end; ++index)
    {
        const auto & key = keys[index];
        ReadBufferFromString in(key);

        for (auto & result_column : result_columns)
            result_column->deserializeAndInsertFromArena(in, nullptr);
    }

    return result_columns;
}

ColumnsWithTypeAndName deserializeColumnsWithTypeAndNameFromKeys(
    const DictionaryStructure & dictionary_structure,
    PaddedSpan<const std::string_view> keys,
    size_t start,
    size_t end)
{
    ColumnsWithTypeAndName result;
    MutableColumns columns = deserializeColumnsFromKeys(dictionary_structure, keys, start, end);

    for (size_t i = 0, num_columns = columns.size(); i < num_columns; ++i)
    {
        const auto & dictionary_attribute = (*dictionary_structure.key)[i];
        result.emplace_back(ColumnWithTypeAndName{std::move(columns[i]), dictionary_attribute.type, dictionary_attribute.name});
    }

    return result;
}

}
