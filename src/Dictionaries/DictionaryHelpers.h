#pragma once

#include <base/unaligned.h>
#include <boost/noncopyable.hpp>
#include <Common/HashTable/HashMap.h>
#include <Columns/IColumn.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnObject.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnSparse.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeNullable.h>
#include <Core/Block.h>
#include <IO/ReadBufferFromString.h>
#include <Dictionaries/IDictionary.h>
#include <Dictionaries/DictionaryStructure.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <QueryPipeline/QueryPipelineBuilder.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int TYPE_MISMATCH;
    extern const int BAD_ARGUMENTS;
    extern const int CORRUPTED_DATA;
}

class Arena;

/** Simple helper for getting default.
  * Initialized with default value and default values column.
  * If default values column is not null default value is taken from column.
  * If default value is null default value is taken from initializer.
  */
class DefaultValueProvider final
{
public:
    explicit DefaultValueProvider(Field default_value_, ColumnPtr default_values_column_ = nullptr)
        : default_value(std::move(default_value_))
        , default_values_column(default_values_column_)
    {
    }

    [[nodiscard]] bool isConstant() const { return default_values_column == nullptr; }

    [[nodiscard]] Field getDefaultValue(size_t row) const
    {
        if (default_values_column)
            return (*default_values_column)[row];

        return default_value;
    }

private:
    Field default_value;
    ColumnPtr default_values_column;
};

/** Support class for dictionary storages.

    The main idea is that during fetch we create all columns, but fill only columns that client requested.

    We need to create other columns during fetch, because in case of serialized storage the serialized
    values of unnecessary columns are skipped using the header of serialized sizes that prefixes them.

    When result is fetched from the storage client of storage can filterOnlyNecessaryColumns
    and get only columns that match attributes_names_to_fetch.
 */
class DictionaryStorageFetchRequest
{
public:
    DictionaryStorageFetchRequest(const DictionaryStructure & structure,
        const Strings & attributes_to_fetch_names,
        const DataTypes & attributes_to_fetch_types,
        const Columns * const attributes_to_fetch_default_values_columns = nullptr)
        : attributes_to_fetch_filter(structure.attributes.size(), false)
    {
        size_t attributes_to_fetch_size = attributes_to_fetch_names.size();

        chassert(attributes_to_fetch_size == attributes_to_fetch_types.size());

        bool has_default = attributes_to_fetch_default_values_columns;
        chassert(!has_default || attributes_to_fetch_size == attributes_to_fetch_default_values_columns->size());

        for (size_t i = 0; i < attributes_to_fetch_size; ++i)
            attributes_to_fetch_name_to_index.emplace(attributes_to_fetch_names[i], i);

        if (attributes_to_fetch_name_to_index.size() != attributes_to_fetch_name_to_index.size())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Attribute names to fetch should be unique");

        size_t attributes_size = structure.attributes.size();
        dictionary_attributes_names_and_types.reserve(attributes_size);
        attributes_default_value_providers.reserve(attributes_size);

        for (size_t attribute_index = 0; attribute_index < attributes_size; ++attribute_index)
        {
            const auto & dictionary_attribute = structure.attributes[attribute_index];
            dictionary_attributes_names_and_types.emplace_back(dictionary_attribute.name, dictionary_attribute.type);

            auto attribute_to_fetch_index_it = attributes_to_fetch_name_to_index.find(dictionary_attribute.name);
            if (attribute_to_fetch_index_it == attributes_to_fetch_name_to_index.end())
            {
                attributes_default_value_providers.emplace_back(dictionary_attribute.null_value);
                continue;
            }

            attributes_to_fetch_filter[attribute_index] = true;

            size_t attributes_to_fetch_index = attribute_to_fetch_index_it->second;
            const auto & attribute_to_fetch_result_type = attributes_to_fetch_types[attributes_to_fetch_index];

            if (!attribute_to_fetch_result_type->equals(*dictionary_attribute.type))
                throw Exception(ErrorCodes::TYPE_MISMATCH,
                    "Attribute {} type does not match, expected {}, found {}",
                    dictionary_attribute.name,
                    attribute_to_fetch_result_type->getName(),
                    dictionary_attribute.type->getName());

            if (has_default)
            {
                const auto & attribute_to_fetch_default_value_column =
                    (*attributes_to_fetch_default_values_columns)[attributes_to_fetch_index];
                attributes_default_value_providers.emplace_back(dictionary_attribute.null_value,
                    attribute_to_fetch_default_value_column);
            }
        }
    }

    DictionaryStorageFetchRequest() = default;

    /// Check requested attributes size
    [[nodiscard]] ALWAYS_INLINE size_t attributesSize() const
    {
        return dictionary_attributes_names_and_types.size();
    }

    /// Check if attribute with attribute_name was requested to fetch
    [[nodiscard]] ALWAYS_INLINE bool containsAttribute(const String & attribute_name) const
    {
        return attributes_to_fetch_name_to_index.contains(attribute_name);
    }

    /// Check if attribute with attribute_index should be filled during fetch
    [[nodiscard]] ALWAYS_INLINE bool shouldFillResultColumnWithIndex(size_t attribute_index) const
    {
        return attributes_to_fetch_filter[attribute_index];
    }

    [[nodiscard]] const DataTypePtr & dataTypeAtIndex(size_t attribute_index) const
    {
        return dictionary_attributes_names_and_types[attribute_index].type;
    }

    [[nodiscard]] const DefaultValueProvider & defaultValueProviderAtIndex(size_t attribute_index) const
    {
        return attributes_default_value_providers[attribute_index];
    }

    /// Create columns for each of dictionary attributes
    [[nodiscard]] MutableColumns makeAttributesResultColumns() const
    {
        MutableColumns result;
        result.reserve(dictionary_attributes_names_and_types.size());

        for (const auto & name_and_type : dictionary_attributes_names_and_types)
            result.emplace_back(name_and_type.type->createColumn());

        return result;
    }

    [[nodiscard]] Columns makeAttributesResultColumnsNonMutable() const
    {
        Columns result;
        result.reserve(dictionary_attributes_names_and_types.size());

        for (const auto & name_and_type : dictionary_attributes_names_and_types)
            result.emplace_back(name_and_type.type->createColumn());

        return result;
    }

    /// Filter only requested columns
    Columns filterRequestedColumns(MutableColumns & fetched_mutable_columns) const
    {
        Columns result(attributes_to_fetch_name_to_index.size());
        size_t dictionary_attributes_size = dictionary_attributes_names_and_types.size();

        for (size_t attribute_index = 0; attribute_index < dictionary_attributes_size; ++attribute_index)
        {
            if (!shouldFillResultColumnWithIndex(attribute_index))
                continue;

            const auto & dictionary_attribute_name = dictionary_attributes_names_and_types[attribute_index].name;
            size_t fetch_attribute_index = attributes_to_fetch_name_to_index.find(dictionary_attribute_name)->second;
            result[fetch_attribute_index] = std::move(fetched_mutable_columns[attribute_index]);
        }

        return result;
    }
private:
    NamesAndTypes dictionary_attributes_names_and_types;
    UnorderedMapWithMemoryTracking<String, size_t> attributes_to_fetch_name_to_index;
    VectorWithMemoryTracking<bool> attributes_to_fetch_filter;
    VectorWithMemoryTracking<DefaultValueProvider> attributes_default_value_providers;
};

static inline void insertDefaultValuesIntoColumns( /// NOLINT
    MutableColumns & columns,
    const DictionaryStorageFetchRequest & fetch_request,
    size_t row_index)
{
    size_t columns_size = columns.size();

    for (size_t column_index = 0; column_index < columns_size; ++column_index)
    {
        const auto & column = columns[column_index];
        const auto & default_value_provider = fetch_request.defaultValueProviderAtIndex(column_index);

        if (fetch_request.shouldFillResultColumnWithIndex(column_index))
            column->insert(default_value_provider.getDefaultValue(row_index));
    }
}

/// Deserialize column values and insert them into columns.
/// The values are prefixed with a header of their serialized sizes,
/// which is used to skip over columns that were not requested.
static inline void deserializeAndInsertIntoColumns( /// NOLINT
    MutableColumns & columns,
    const DictionaryStorageFetchRequest & fetch_request,
    ReadBufferFromString & in)
{
    size_t columns_size = columns.size();

    /// The buffer is contiguous and never refills, so the header is read in
    /// place and stays addressable while the values are deserialized.
    /// The data may be read from a file (`ssd_cache` dictionaries), so check that it has the header.
    size_t sizes_header_size = columns_size * sizeof(UInt32);
    if (in.available() < sizes_header_size)
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Cache data corrupted. A record of {} bytes is shorter than the sizes of its {} columns ({} bytes)",
            in.available(), columns_size, sizes_header_size);
    const char * sizes_header = in.position();
    in.ignore(sizes_header_size);

    for (size_t column_index = 0; column_index < columns_size; ++column_index)
    {
        const auto & column = columns[column_index];

        if (fetch_request.shouldFillResultColumnWithIndex(column_index))
            column->deserializeAndInsertFromArena(in, nullptr);
        else
            in.ignore(unalignedLoad<UInt32>(sizes_header + column_index * sizeof(UInt32)));
    }
}

/**
 * In Dictionaries implementation String attribute is stored in arena and std::string_views are pointing to it.
 */
template <typename DictionaryAttributeType>
using DictionaryValueType =
    std::conditional_t<std::is_same_v<DictionaryAttributeType, String>, std::string_view, DictionaryAttributeType>;

/**
 * Used to create column with right type for DictionaryAttributeType.
 */
template <typename DictionaryAttributeType>
class DictionaryAttributeColumnProvider
{
public:
    using ColumnType =
        std::conditional_t<std::is_same_v<DictionaryAttributeType, Array>, ColumnArray,
            std::conditional_t<std::is_same_v<DictionaryAttributeType, Map>, ColumnMap,
                std::conditional_t<std::is_same_v<DictionaryAttributeType, Object>, ColumnObject,
                    std::conditional_t<std::is_same_v<DictionaryAttributeType, String>, ColumnString,
                        ColumnVectorOrDecimal<DictionaryAttributeType>>>>>;

    using ColumnPtr = typename ColumnType::MutablePtr;

    /// A dynamic path of `JSON` or a dynamic type of `Dynamic` has a value for every row, so rows with different paths
    /// or types would cost rows x paths. Without them, all values go to the shared data, which keeps only the values of each row.
    static void removeDynamicSubcolumns(IColumn & column)
    {
        auto remove = [](IColumn & subcolumn)
        {
            if (auto * object = typeid_cast<ColumnObject *>(&subcolumn))
                object->setMaxDynamicPaths(0);
            else if (auto * dynamic = typeid_cast<ColumnDynamic *>(&subcolumn))
                dynamic->setMaxDynamicPaths(0);
        };
        remove(column);
        column.forEachMutableSubcolumnRecursively(remove);
    }

    /// Not inline, for the same reason as the constructor of `DictionaryDefaultValueExtractor`.
    static NO_INLINE ColumnPtr getColumn(const DictionaryAttribute & dictionary_attribute, size_t size)
    {
        if constexpr (std::is_same_v<DictionaryAttributeType, Array>)
        {
            if (const auto * array_type = typeid_cast<const DataTypeArray *>(dictionary_attribute.type.get()))
            {
                auto column = ColumnArray::create(array_type->getNestedType()->createColumn());
                removeDynamicSubcolumns(*column);
                return column;
            }

            throw Exception(ErrorCodes::TYPE_MISMATCH, "Unsupported attribute type.");
        }
        if constexpr (std::is_same_v<DictionaryAttributeType, Map>)
        {
            if (const auto * map_type = typeid_cast<const DataTypeMap *>(dictionary_attribute.type.get()))
            {
                auto column = ColumnMap::create(map_type->getNestedType()->createColumn());
                removeDynamicSubcolumns(*column);
                return column;
            }

            throw Exception(ErrorCodes::TYPE_MISMATCH, "Unsupported Map attribute type.");
        }
        if constexpr (std::is_same_v<DictionaryAttributeType, Object>)
        {
            auto non_nullable_type = removeNullable(dictionary_attribute.type);
            if (const auto * object_type = typeid_cast<const DataTypeObject *>(non_nullable_type.get()))
            {
                UnorderedMapWithMemoryTracking<String, MutableColumnPtr> typed_path_columns;
                typed_path_columns.reserve(object_type->getTypedPaths().size());
                for (const auto & [path, type] : object_type->getTypedPaths())
                    typed_path_columns[path] = type->createColumn();

                auto column = ColumnObject::create(std::move(typed_path_columns), object_type->getMaxDynamicPaths(), object_type->getMaxDynamicTypes());
                removeDynamicSubcolumns(*column);
                return column;
            }

            throw Exception(ErrorCodes::TYPE_MISMATCH, "Unsupported Object attribute type.");
        }
        if constexpr (std::is_same_v<DictionaryAttributeType, String>)
        {
            return ColumnType::create();
        }
        else if constexpr (std::is_same_v<DictionaryAttributeType, UUID>)
        {
            return ColumnType::create(size);
        }
        else if constexpr (std::is_same_v<DictionaryAttributeType, IPv4>)
        {
            return ColumnType::create(size);
        }
        else if constexpr (std::is_same_v<DictionaryAttributeType, IPv6>)
        {
            return ColumnType::create(size);
        }
        else if constexpr (is_decimal<DictionaryAttributeType>)
        {
            auto nested_type = removeNullable(dictionary_attribute.type);
            auto scale = getDecimalScale(*nested_type);
            return ColumnType::create(size, scale);
        }
        else if constexpr (is_arithmetic_v<DictionaryAttributeType>)
        {
            return ColumnType::create(size);
        }
        else
            throw Exception(ErrorCodes::TYPE_MISMATCH, "Unsupported attribute type.");
    }
};

template <typename Value>
constexpr bool is_column_attribute_value = std::is_same_v<Value, Array> || std::is_same_v<Value, Map> || std::is_same_v<Value, Object>;

/// Passed to lookup callbacks for `Array`, `Map` and `Object` attributes: a row of the stored column, or a default value.
/// Copying the row with `insertFrom` avoids building a `Field` for every found key.
template <typename Value>
struct ColumnAttributeValue
{
    ColumnAttributeValue(const IColumn & column_, size_t row_) : column(&column_), row(row_) {}
    ColumnAttributeValue(Value default_value_) : default_value(std::move(default_value_)) {} /// NOLINT(google-explicit-constructor)

    void insertInto(IColumn & out) const
    {
        if (column)
            out.insertFrom(*column, row);
        else
            out.insert(default_value);
    }

    const IColumn * column = nullptr;
    size_t row = 0;
    Value default_value;
};

template <typename Value>
using AttributeLookupValue = std::conditional_t<is_column_attribute_value<Value>, ColumnAttributeValue<Value>, Value>;

/// Stores `Array`, `Map` and `Object` attribute values in one column. Keeping one `Field` per row costs a heap
/// allocation per row, and each jemalloc slab of such small allocations needs a metadata header that is never freed.
template <typename Value>
class ColumnAttributeContainer
{
public:
    explicit ColumnAttributeContainer(const DictionaryAttribute & dictionary_attribute)
        : column(DictionaryAttributeColumnProvider<Value>::getColumn(dictionary_attribute, 0))
    {
    }

    [[nodiscard]] size_t size() const { return column->size(); }
    [[nodiscard]] size_t capacity() const { return column->capacity(); }
    ColumnAttributeValue<Value> operator[](size_t index) const { return {*column, index}; }
    [[nodiscard]] const IColumn & getColumn() const { return *column; }
    void filter(IColumn::FilterView mask, size_t result_size) { column = IColumn::mutate(column->filter(mask, result_size)); }
    /// A `Null` still takes a row to keep row numbers aligned; nullability is tracked by the layout.
    void insert(const Field & value)
    {
        if (value.isNull())
            column->insertDefault();
        else
            column->insert(value);
    }

    [[nodiscard]] size_t allocatedBytes() const { return column->allocatedBytes(); }

private:
    IColumn::MutablePtr column;
};

/**
  * DictionaryDefaultValueExtractor used to simplify getting default value for IDictionary function `getColumn`.
  * Provides interface for getting default value with operator[];
  *
  * If default_values_column is null then attribute_default_value will be used.
  * If default_values_column is not null in constructor than this column values will be used as default values.
  *
  * For nullable dictionary attribute isNullAt method is provided.
 */
template <typename DictionaryAttributeType>
class DictionaryDefaultValueExtractor
{
    using DefaultColumnType = typename DictionaryAttributeColumnProvider<DictionaryAttributeType>::ColumnType;

public:
    using DefaultValueType = DictionaryValueType<DictionaryAttributeType>;

    /// Not inline: every dictionary creates it in a function that has the code for all types of attributes,
    /// so inlined it would be repeated for every type in every dictionary.
    NO_INLINE explicit DictionaryDefaultValueExtractor(
        const Field & attribute_default_value,
        const ColumnPtr & default_values_column_)
    {
        if (default_values_column_ != nullptr && isColumnConst(*default_values_column_))
        {
            setDefaultValue((*default_values_column_)[0]);
        }
        else if (default_values_column_ == nullptr)
        {
            setDefaultValue(attribute_default_value);
        }
        else
        {
            const IColumn * default_values_column_ptr = default_values_column_.get();

            if (const ColumnNullable * nullable_column = typeid_cast<const ColumnNullable *>(default_values_column_.get()))
            {
                default_values_column_ptr = nullable_column->getNestedColumnPtr().get();
                is_null_map = &nullable_column->getNullMapColumn();
            }

            if (const auto * const default_col = checkAndGetColumn<DefaultColumnType>(default_values_column_ptr))
            {
                default_values_column = default_col;
                use_attribute_default_value = false;
            }
            else
                throw Exception(ErrorCodes::TYPE_MISMATCH, "Type of default column is not the same as dictionary attribute type.");
        }
    }

    DefaultValueType operator[](size_t row)
    {
        if (use_attribute_default_value)
            return static_cast<DefaultValueType>(default_value);

        chassert(default_values_column != nullptr);

        if constexpr (std::is_same_v<DefaultColumnType, ColumnArray>)
        {
            Field field = (*default_values_column)[row];
            return field.safeGet<Array>();
        }
        else if constexpr (std::is_same_v<DefaultColumnType, ColumnMap>)
        {
            Field field = (*default_values_column)[row];
            return field.safeGet<Map>();
        }
        else if constexpr (std::is_same_v<DefaultColumnType, ColumnObject>)
        {
            Field field = (*default_values_column)[row];
            return field.safeGet<Object>();
        }
        else if constexpr (std::is_same_v<DefaultColumnType, ColumnString>)
            return default_values_column->getDataAt(row);
        else
            return default_values_column->getData()[row];
    }

    bool isNullAt(size_t row)
    {
        if (default_value_is_null)
            return true;

        if (is_null_map)
            return is_null_map->getData()[row];

        return false;
    }

private:
    void setDefaultValue(const Field & value)
    {
        use_attribute_default_value = true;

        if (value.isNull())
            default_value_is_null = true;
        else
            default_value = static_cast<DictionaryAttributeType>(value.safeGet<DictionaryAttributeType>());
    }

    DictionaryAttributeType default_value {};
    const DefaultColumnType * default_values_column = nullptr;
    const ColumnUInt8 * is_null_map = nullptr;
    bool use_attribute_default_value = false;
    bool default_value_is_null = false;
};

/** `IDictionary::getColumn` has a part that depends on the layout of the dictionary: the search of the keys and
  * the reading of the stored values. The rest depends on the type of the attribute and on what the caller wants for
  * the keys that are not in the dictionary: the default value of the attribute, a constant, the values of a column,
  * or a mask for the short circuit evaluation. And the attribute may be `Nullable`. If one loop over the keys does
  * all of it, a layout has a loop for every combination of these.
  *
  * So the loop of a layout only copies the values that it finds, as they are stored, and writes a state for every key
  * (`DictionaryLookupState`). The code below does the rest. It is the same for every layout, and it depends on the size
  * of the values, but not on the type of the attribute.
  */

/// The state of a key after the loop of a layout. The loop gets zeros, and it writes only the states of the keys
/// that have no value.
namespace DictionaryLookupState
{
    constexpr UInt8 found = 0;
    /// The key is not in the dictionary.
    constexpr UInt8 not_found = 1;
    /// The key is in the dictionary, and the attribute is NULL for it.
    constexpr UInt8 null = 2;
}

/// The column for the values of `getColumn`, without `Nullable`.
struct DictionaryAttributeResultColumn
{
    DictionaryAttributeResultColumn(AttributeUnderlyingType type, const DictionaryAttribute & dictionary_attribute, size_t size);

    MutableColumnPtr column;

    /// If the values of the attribute have a fixed size, the column has a row for every key, and these are the values,
    /// `value_size` bytes each. Otherwise (`String`, `Array`, `Map`, `Object`) the column is empty.
    char * data = nullptr;
    size_t value_size = 0;
};

/// The values of `getColumn` for the keys that are not in the dictionary, if there is no short circuit evaluation.
/// It is `DictionaryDefaultValueExtractor` without the type of the attribute.
class DictionaryDefaultValues : private boost::noncopyable
{
public:
    /// `result_column` is the column of `DictionaryAttributeResultColumn`.
    DictionaryDefaultValues(const IColumn & result_column, const Field & attribute_default_value, const ColumnPtr & default_values_column);

    /// For the attributes with values of a fixed size: writes the default values over the values of the keys
    /// whose state is not `found`.
    void fillValues(char * values, size_t value_size, const UInt8 * states, size_t size) const;

    /// For a `Nullable` attribute: fills the null map of the result for the keys whose state is not `found`.
    void fillNullMap(UInt8 * result_null_map, const UInt8 * states, size_t size) const;

    /// For `String`.
    [[nodiscard]] std::string_view getString(size_t row) const;

    /// For `Array`, `Map` and `Object`.
    void insertInto(IColumn & out, size_t row) const;

private:
    void setConstant(const IColumn & result_column, const Field & value);

    /// If the default value is the same for every key: the value, its bytes if the size of the values is fixed,
    /// and the string if it is a `String`.
    bool is_constant = false;
    bool constant_is_null = false;
    Field constant;
    char constant_bytes[64]{};
    std::string_view constant_string;

    /// Otherwise the column with a default value for every key, without `Nullable`, and its null map.
    const IColumn * column = nullptr;
    const UInt8 * null_map = nullptr;
};

/// For the layouts that find the index of the element of a key first, and keep the values of an attribute in arrays,
/// an array per shard. Copies the values of the found keys, `value_size` bytes each, and writes zero bytes for the keys
/// that are not found, whose index is -1. `shards` are the numbers of the shards of the elements (nullptr if there is
/// one shard).
void gatherDictionaryValues(
    char * values,
    size_t value_size,
    const char * const * data_of_shards,
    const UInt32 * shards,
    const ssize_t * element_indexes,
    size_t size);

/// For the short circuit evaluation and a `Nullable` attribute. `default_mask` has the states of the keys.
/// Makes it the mask of the keys that are not in the dictionary, and fills the null map of the result.
void convertDictionaryLookupStatesToDefaultMask(UInt8 * default_mask, UInt8 * null_map, size_t size);

/// Inserts the values of a `String` attribute for all keys: the found values, and for the other keys
/// the default values, or empty strings if there are no default values (the short circuit evaluation).
void insertDictionaryStringValues(
    ColumnString & out,
    const std::string_view * values,
    const UInt8 * states,
    size_t size,
    const DictionaryDefaultValues * default_values);

/// The same for `Array`, `Map` and `Object`, whose values are rows of the columns of a dictionary, a column per shard.
/// `rows` are the numbers of the rows of the found keys, and `shards` are the numbers of their shards
/// (nullptr if there is one shard).
void insertDictionaryColumnValues(
    IColumn & out,
    const IColumn * const * columns_of_shards,
    const UInt32 * shards,
    const UInt64 * rows,
    const UInt8 * states,
    size_t size,
    const DictionaryDefaultValues * default_values);

template <DictionaryKeyType key_type>
class DictionaryKeysArenaHolder;

template <>
class DictionaryKeysArenaHolder<DictionaryKeyType::Simple>
{
public:
    static Arena * getComplexKeyArena() { return nullptr; }
};

template <>
class DictionaryKeysArenaHolder<DictionaryKeyType::Complex>
{
public:

    Arena * getComplexKeyArena() { return &complex_key_arena; }

private:
    Arena complex_key_arena;
};


template <DictionaryKeyType key_type>
class DictionaryKeysExtractor
{
public:
    using KeyType = std::conditional_t<key_type == DictionaryKeyType::Simple, UInt64, std::string_view>;

    explicit DictionaryKeysExtractor(const Columns & key_columns_, Arena * complex_key_arena_)
        : key_columns(key_columns_)
        , complex_key_arena(complex_key_arena_)
    {
        chassert(!key_columns.empty());

        if constexpr (key_type == DictionaryKeyType::Simple)
        {
            key_columns[0] = removeSpecialRepresentations(key_columns[0]->convertToFullColumnIfConst());

            const auto * vector_col = checkAndGetColumn<ColumnVector<UInt64>>(key_columns[0].get());
            if (!vector_col)
                throw Exception(ErrorCodes::TYPE_MISMATCH, "Column type mismatch for simple key expected UInt64");

            simple_keys = vector_col->getData().data();
        }

        keys_size = key_columns.front()->size();
    }

    [[nodiscard]] size_t getKeysSize() const
    {
        return keys_size;
    }

    [[nodiscard]] size_t getCurrentKeyIndex() const
    {
        return current_key_index;
    }

    KeyType extractCurrentKey()
    {
        chassert(current_key_index < keys_size);

        if constexpr (key_type == DictionaryKeyType::Simple)
        {
            auto key = simple_keys[current_key_index];
            ++current_key_index;
            return key;
        }
        else
        {
            size_t allocated_size_for_columns = 0;
            const char * block_start = nullptr;

            for (const auto & column : key_columns)
            {
                std::string_view serialized_data = column->serializeValueIntoArena(current_key_index, *complex_key_arena, block_start, nullptr);
                allocated_size_for_columns += serialized_data.size();
            }

            ++current_key_index;
            current_complex_key = std::string_view{block_start, allocated_size_for_columns};
            return  current_complex_key;
        }
    }

    void rollbackCurrentKey() const
    {
        if constexpr (key_type == DictionaryKeyType::Complex)
            complex_key_arena->rollback(current_complex_key.size());
    }

    /// Calls `callback(key_index, key)` for every key, in order, and leaves the extractor past the last key.
    /// Hot loops use it instead of `extractCurrentKey` per key: the store of `current_key_index` for every
    /// key keeps the compiler from hoisting loads out of the loop. It is inlined along with the callback, so that
    /// what the callback captures by reference stays in registers.
    template <typename Callback>
    ALWAYS_INLINE void forEachKey(Callback && callback)
    {
        if constexpr (key_type == DictionaryKeyType::Simple)
        {
            const UInt64 * __restrict keys = simple_keys;
            for (size_t key_index = current_key_index; key_index < keys_size; ++key_index)
                callback(key_index, keys[key_index]);
            current_key_index = keys_size;
        }
        else
        {
            while (current_key_index < keys_size)
            {
                size_t key_index = current_key_index;
                callback(key_index, extractCurrentKey());
                rollbackCurrentKey();
            }
        }
    }

    /// Like `forEachKey`, but if `prefetch_distance` is not zero, it also calls `prefetch(key)` for every simple key,
    /// `prefetch_distance` keys before `callback` gets it. A lookup in a hash table that does not fit in the CPU caches
    /// is a cache miss per key, and `prefetch` starts it in advance, so that the misses of several keys are in flight
    /// at once whatever the callback does with a key. Complex keys are serialized one at a time, so they are not prefetched.
    template <typename Callback, typename Prefetch>
    ALWAYS_INLINE void forEachKeyWithPrefetch(size_t prefetch_distance, Callback && callback, Prefetch && prefetch)
    {
        if constexpr (key_type == DictionaryKeyType::Simple)
        {
            const UInt64 * __restrict keys = simple_keys;
            size_t key_index = current_key_index;

            /// A single key has nothing to overlap its cache miss with: the prefetch would be followed by the lookup at once.
            if (keys_size - key_index < 2)
                prefetch_distance = 0;

            /// The first keys have no keys before them to be prefetched along with.
            size_t prefetched_end = prefetch_distance ? std::min(key_index + prefetch_distance, keys_size) : key_index;
            for (size_t i = key_index; i < prefetched_end; ++i)
                prefetch(keys[i]);

            /// The keys before this one have a key `prefetch_distance` keys after them. Without the prefetch it is zero.
            /// It is one loop with a branch, which is predicted, and not a loop with the prefetch and a loop without it:
            /// the callback is inlined, and two loops would be two copies of it for every hash table type.
            size_t with_prefetch_end = prefetch_distance && keys_size > prefetch_distance ? keys_size - prefetch_distance : 0;
            for (; key_index < keys_size; ++key_index)
            {
                if (key_index < with_prefetch_end)
                    prefetch(keys[key_index + prefetch_distance]);
                callback(key_index, keys[key_index]);
            }

            current_key_index = keys_size;
        }
        else
        {
            forEachKey(callback);
        }
    }

    /// Like `forEachKeyWithPrefetch`, for the hash tables whose lookup is two memory accesses, the second of which
    /// depends on the first one (see `SwissHashTable`): `prefetch(key)` is called `prefetch_distance` keys before
    /// `callback` gets the key, and `second_prefetch(key)` half that distance before, when what the first one has asked
    /// for is already in the cache. The latter returns a `Hint`, which is what it has found out about the key, and
    /// `callback(key_index, key, hint)` gets it, so that the lookup does not do the same work again.
    /// Without the prefetch, and for complex keys, the hint is a default-constructed one.
    /// `prefetch_distance` is zero or a power of two from 2 to 16.
    template <typename Hint, typename Callback, typename Prefetch, typename SecondPrefetch>
    ALWAYS_INLINE void forEachKeyWithTwoPrefetches(
        size_t prefetch_distance, Callback && callback, Prefetch && prefetch, SecondPrefetch && second_prefetch)
    {
        if constexpr (key_type == DictionaryKeyType::Simple)
        {
            const UInt64 * __restrict keys = simple_keys;
            const size_t begin = current_key_index;

            if (keys_size - begin < 2)
                prefetch_distance = 0;

            static constexpr size_t max_second_distance = 8;
            const size_t second_distance = prefetch_distance / 2;
            chassert(second_distance <= max_second_distance && (second_distance & (second_distance - 1)) == 0);

            /// The hints of the keys between the second prefetch and the lookup, by the number of the key.
            /// Without the prefetch there is one hint, which tells nothing.
            Hint hints[max_second_distance]{};
            const size_t hints_mask = second_distance ? second_distance - 1 : 0;

            /// The first keys have no keys before them to be prefetched along with.
            size_t prefetched_end = prefetch_distance ? std::min(begin + prefetch_distance, keys_size) : begin;
            for (size_t i = begin; i < prefetched_end; ++i)
                prefetch(keys[i]);

            size_t second_prefetched_end = second_distance ? std::min(begin + second_distance, keys_size) : begin;
            for (size_t i = begin; i < second_prefetched_end; ++i)
                hints[i & hints_mask] = second_prefetch(keys[i]);

            size_t with_prefetch_end = prefetch_distance && keys_size > prefetch_distance ? keys_size - prefetch_distance : 0;
            size_t with_second_prefetch_end = second_distance && keys_size > second_distance ? keys_size - second_distance : 0;
            for (size_t key_index = begin; key_index < keys_size; ++key_index)
            {
                if (key_index < with_prefetch_end)
                    prefetch(keys[key_index + prefetch_distance]);

                /// The key that gets its hint takes the place of the key that is looked up.
                const Hint hint = hints[key_index & hints_mask];
                if (key_index < with_second_prefetch_end)
                    hints[key_index & hints_mask] = second_prefetch(keys[key_index + second_distance]);

                callback(key_index, keys[key_index], hint);
            }

            current_key_index = keys_size;
        }
        else
        {
            forEachKey([&](size_t key_index, auto key) ALWAYS_INLINE { callback(key_index, key, Hint{}); });
        }
    }

    PaddedPODArray<KeyType> extractAllKeys()
    {
        PaddedPODArray<KeyType> result;
        result.reserve(keys_size - current_key_index);

        for (; current_key_index < keys_size;)
        {
            auto value = extractCurrentKey();
            result.emplace_back(value);
        }

        return result;
    }

    void reset()
    {
        current_key_index = 0;
    }
private:
    Columns key_columns;
    /// Data of the simple key column, which is kept alive by `key_columns`.
    const UInt64 * simple_keys = nullptr;

    size_t keys_size = 0;
    size_t current_key_index = 0;

    KeyType current_complex_key {};
    Arena * complex_key_arena;
};

/// Deserialize columns from keys array using dictionary structure
MutableColumns deserializeColumnsFromKeys(
    const DictionaryStructure & dictionary_structure,
    PaddedSpan<const std::string_view> keys,
    size_t start,
    size_t end);

/// Deserialize columns with type and name from keys array using dictionary structure
ColumnsWithTypeAndName deserializeColumnsWithTypeAndNameFromKeys(
    const DictionaryStructure & dictionary_structure,
    PaddedSpan<const std::string_view> keys,
    size_t start,
    size_t end);

/** Merge block with blocks from stream. If there are duplicate keys in block they are filtered out.
  * In result block_to_update will be merged with blocks from stream.
  * Note: readPrefix readImpl readSuffix will be called on stream object during function execution.
  */
template <DictionaryKeyType dictionary_key_type>
Block mergeBlockWithPipe(
    size_t key_columns_size,
    const Block & block_to_update,
    BlockIO && io)
{
    using KeyType = std::conditional_t<dictionary_key_type == DictionaryKeyType::Simple, UInt64, std::string_view>;

    Columns saved_block_key_columns;
    saved_block_key_columns.reserve(key_columns_size);

    /// Split into keys columns and attribute columns
    for (size_t i = 0; i < key_columns_size; ++i)
        saved_block_key_columns.emplace_back(block_to_update.safeGetByPosition(i).column);

    DictionaryKeysArenaHolder<dictionary_key_type> arena_holder;
    DictionaryKeysExtractor<dictionary_key_type> saved_keys_extractor(saved_block_key_columns, arena_holder.getComplexKeyArena());
    auto saved_keys_extracted_from_block = saved_keys_extractor.extractAllKeys();

    /**
     * We create filter with our block to update size, because we want to filter out values that have duplicate keys
     * if they appear in blocks that we fetch from stream.
     * But first we try to filter out duplicate keys from existing block.
     * For example if we have block with keys 1, 2, 2, 2, 3, 3
     * Our filter will have [1, 0, 0, 1, 0, 1] after first stage.
     * We also update saved_key_to_index hash map for keys to point to their latest indexes.
     * For example if in blocks from stream we will get keys [4, 2, 3]
     * Our filter will be [1, 0, 0, 0, 0, 0].
     * After reading all blocks from stream we filter our duplicate keys from block_to_update and insert loaded columns.
     */

    IColumn::Filter filter(saved_keys_extracted_from_block.size(), true);

    HashMap<KeyType, size_t> saved_key_to_index;
    saved_key_to_index.reserve(saved_keys_extracted_from_block.size());

    size_t indexes_to_remove_count = 0;

    for (size_t i = 0; i < saved_keys_extracted_from_block.size(); ++i)
    {
        auto saved_key = saved_keys_extracted_from_block[i];
        auto [it, was_inserted] = saved_key_to_index.insert(makePairNoInit(saved_key, i));

        if (!was_inserted)
        {
            size_t index_to_remove = it->getMapped();
            filter[index_to_remove] = false;
            it->getMapped() = i;
            ++indexes_to_remove_count;
        }
    }

    auto result_fetched_columns = block_to_update.cloneEmptyColumns();

    io.executeWithCallbacks([&]()
    {
        PullingPipelineExecutor executor(io.pipeline);

        Block block;
        while (executor.pull(block))
        {
            removeSpecialColumnRepresentations(block);
            block.checkNumberOfRows();

            Columns block_key_columns;
            block_key_columns.reserve(key_columns_size);

            /// Split into keys columns and attribute columns
            for (size_t i = 0; i < key_columns_size; ++i)
                block_key_columns.emplace_back(block.safeGetByPosition(i).column);

            DictionaryKeysExtractor<dictionary_key_type> update_keys_extractor(block_key_columns, arena_holder.getComplexKeyArena());
            PaddedPODArray<KeyType> update_keys = update_keys_extractor.extractAllKeys();

            for (auto update_key : update_keys)
            {
                const auto * it = saved_key_to_index.find(update_key);
                if (it != nullptr)
                {
                    size_t index_to_filter = it->getMapped();
                    filter[index_to_filter] = false;
                    ++indexes_to_remove_count;
                }
            }

            size_t rows = block.rows();

            for (size_t column_index = 0; column_index < block.columns(); ++column_index)
            {
                const auto update_column = block.safeGetByPosition(column_index).column;
                MutableColumnPtr & result_fetched_column = result_fetched_columns[column_index];

                result_fetched_column->insertRangeFrom(*update_column, 0, rows);
            }
        }
    });

    size_t result_fetched_rows = result_fetched_columns.front()->size();
    /// `filter` takes an `ssize_t` hint where a negative value means "unknown". More indexes can be
    /// removed than the filter has rows, so compute the shortfall signed rather than letting it wrap.
    ssize_t filter_hint = static_cast<ssize_t>(filter.size()) - static_cast<ssize_t>(indexes_to_remove_count);

    Block result_block = block_to_update.cloneEmpty();
    for (size_t column_index = 0; column_index < block_to_update.columns(); ++column_index)
    {
        const auto & column = block_to_update.getByPosition(column_index).column;

        auto & res_column = result_block.getByPosition(column_index).column;
        res_column = column->filter(filter, filter_hint);

        MutableColumnPtr mutable_column = res_column->assumeMutable();
        const IColumn & fetched_column = *result_fetched_columns[column_index];
        mutable_column->insertRangeFrom(fetched_column, 0, result_fetched_rows);
    }
    return result_block;
}

/**
 * Returns ColumnVector data as PaddedPodArray.

 * If the column has to be converted to a full one, parameter backup_storage is used to store values,
 * because the converted column may not be owned by anything that outlives this call.
 */
/// TODO: Remove
template <typename T>
static const PaddedPODArray<T> & getColumnVectorData(
    const IDictionary * dictionary,
    const ColumnPtr column,
    PaddedPODArray<T> & backup_storage)
{
    auto full_column = removeSpecialRepresentations(column->convertToFullColumnIfConst());
    auto vector_col = checkAndGetColumn<ColumnVector<T>>(full_column.get());

    if (!vector_col)
    {
        throw Exception(ErrorCodes::TYPE_MISMATCH,
            "{}: type mismatch: column has wrong type expected {}",
            dictionary->getDictionaryID().getNameForLogs(),
            TypeName<T>);
    }

    /// A different pointer means a conversion happened (Const, Sparse or ColumnReplicated; a Tuple
    /// never reaches here because the check above requires a ColumnVector), so the data may live
    /// only in a column owned by `full_column` and die at return: copy it. An unconverted column is
    /// kept alive by `column` itself.
    if (full_column.get() != column.get())
    {
        backup_storage.assign(vector_col->getData());
        return backup_storage;
    }

    return vector_col->getData();
}

template <typename T>
static ColumnPtr getColumnFromPODArray(const PaddedPODArray<T> & array)
{
    auto column_vector = ColumnVector<T>::create();
    column_vector->getData().reserve(array.size());
    column_vector->getData().insert(array.begin(), array.end());

    return column_vector;
}

template <typename T>
static ColumnPtr getColumnFromPODArray(PaddedPODArray<T> && array)
{
    auto column_vector = ColumnVector<T>::create();
    column_vector->getData() = std::move(array);

    return column_vector;
}

template <typename T>
static ColumnPtr getColumnFromPODArray(const PaddedPODArray<T> & array, size_t start, size_t length)
{
    auto column_vector = ColumnVector<T>::create();
    column_vector->getData().reserve(length);
    column_vector->getData().insert(array.begin() + start, array.begin() + start + length);

    return column_vector;
}

}
