#pragma once

#include <atomic>
#include <memory>
#include <span>
#include <variant>
#include <optional>

#include <base/unaligned.h>

#include <Core/Block_fwd.h>
#include <Common/ArenaUtils.h>
#include <Common/HashTable/HashMap.h>
#include <Common/IntervalTree.h>

#include <Dictionaries/DictionaryStructure.h>
#include <Dictionaries/IDictionary.h>
#include <Dictionaries/IDictionarySource.h>
#include <Dictionaries/DictionaryHelpers.h>
#include <Dictionaries/DictionarySource.h>
#include <Dictionaries/DictionaryPipelineExecutor.h>

#include <DataTypes/DataTypesNumber.h>

#include <Columns/ColumnNullable.h>

#include <Interpreters/castColumn.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int DICTIONARY_IS_EMPTY;
    extern const int UNSUPPORTED_METHOD;
}

enum class RangeHashedDictionaryLookupStrategy : uint8_t
{
    min,
    max
};

struct RangeHashedDictionaryConfiguration
{
    bool convert_null_range_bound_to_open;
    RangeHashedDictionaryLookupStrategy lookup_strategy;
    bool require_nonempty;
    bool use_async_executor = false;
};

namespace impl
{
    /** The bounds of the ranges are stored as values of one of a few types, so that the code of the dictionary
      * is compiled for each of these types and not for every type that a range can have:
      * - `Int32`, if the values of the range have 32 bits or fewer;
      * - a signed integer of the same size, if they have more;
      * - the same type, if they are floating point numbers.
      *
      * The order of the values is the same in the stored type. For that an unsigned integer of the size
      * of the stored type has its highest bit flipped, so zero is the least value of the stored type.
      *
      * The dictionary does not take more memory with it: an interval is stored along with an index of 8 bytes,
      * so its two bounds are padded to 8 bytes if they are shorter.
      *
      * A range of a 512-bit type (`Int512`, `UInt512`, `Decimal512`) is not supported: these types are too rare
      * to compile the dictionary for one more stored type. `DictionaryStructure` refuses such a range.
      *
      * This is an array of the stored values of a column of the range.
      */
    using RangeStorageValues = std::variant<
        PaddedPODArray<Int32>,
        PaddedPODArray<Int64>,
        PaddedPODArray<Int128>,
        PaddedPODArray<Int256>,
        PaddedPODArray<Float32>,
        PaddedPODArray<Float64>>;

    /// An empty array of the type that the values of `range_type` are stored as.
    /// Throws if a range cannot be of this type.
    RangeStorageValues createRangeStorageValues(const DataTypePtr & range_type);

    /// The stored values of a column of `range_type`. A NULL of `null_map` is the least value of `range_type`,
    /// or the greatest one if `null_is_greatest`: it is a bound of a range that is open.
    /// `column_description` is for the message of the exception, as well as `dictionary`.
    RangeStorageValues toRangeStorageValues(
        const IColumn & column,
        std::optional<NullMapView> null_map,
        bool null_is_greatest,
        const DataTypePtr & range_type,
        const IDictionary & dictionary,
        std::string_view column_description);

    /// Whether the values of `range_type` are stored with their highest bit flipped (see `RangeStorageValues`).
    bool isShiftedInRangeStorage(const DataTypePtr & range_type);

    [[noreturn]] void throwRangeColumnSizeMismatch(size_t size, size_t written);

    /// The reverse of `toRangeStorageValues` without an array of stored values: writes them into the memory of a range column.
    /// The stored value is cut to `ColumnValue` (the size of a column value) and copied as bytes, as the column type can differ.
    template <typename ColumnValue, typename RangeStorageType>
    class RangeColumnWriter
    {
    public:
        RangeColumnWriter(std::span<char> data_, bool flip_highest_bit)
            : begin(data_.data())
            , pos(data_.data())
            , end(data_.data() + data_.size())
        {
            if constexpr (!std::is_floating_point_v<RangeStorageType>)
            {
                if (flip_highest_bit)
                    highest_bit_mask = std::numeric_limits<RangeStorageType>::min();
            }
        }

        ALWAYS_INLINE void write(RangeStorageType value)
        {
            if (unlikely(static_cast<size_t>(end - pos) < sizeof(ColumnValue)))
                throwRangeColumnSizeMismatch(size(), written() + 1);

            if constexpr (std::is_floating_point_v<RangeStorageType>)
                unalignedStore<ColumnValue>(pos, value);
            else
                unalignedStore<ColumnValue>(pos, static_cast<ColumnValue>(value ^ highest_bit_mask));

            pos += sizeof(ColumnValue);
        }

        void finish() const
        {
            if (pos != end)
                throwRangeColumnSizeMismatch(size(), written());
        }

    private:
        [[nodiscard]] size_t size() const { return static_cast<size_t>(end - begin) / sizeof(ColumnValue); }
        [[nodiscard]] size_t written() const { return static_cast<size_t>(pos - begin) / sizeof(ColumnValue); }

        char * begin;
        char * pos;
        char * end;
        RangeStorageType highest_bit_mask{};
    };

    /// Not inlined into `read`, so that the loop keeps its state in registers.
    template <typename ColumnValue, typename RangeStorageType, typename Container, typename InvalidIntervals, typename Keys>
    NO_INLINE void writeRanges(
        const Container & container,
        const InvalidIntervals & invalid_intervals_container,
        Keys & keys,
        PaddedPODArray<UInt64> & key_to_index,
        std::span<char> range_min_data,
        std::span<char> range_max_data,
        bool flip_highest_bit)
    {
        RangeColumnWriter<ColumnValue, RangeStorageType> range_min_writer(range_min_data, flip_highest_bit);
        RangeColumnWriter<ColumnValue, RangeStorageType> range_max_writer(range_max_data, flip_highest_bit);

        for (const auto & key : container)
        {
            for (const auto & [interval, index] : key.getMapped())
            {
                keys.emplace_back(key.getKey());
                key_to_index.emplace_back(index);
                range_min_writer.write(interval.left);
                range_max_writer.write(interval.right);
            }
        }

        for (const auto & invalid_interval_with_key : invalid_intervals_container)
        {
            keys.emplace_back(invalid_interval_with_key.key);
            key_to_index.emplace_back(invalid_interval_with_key.attribute_value_index);
            range_min_writer.write(invalid_interval_with_key.interval.left);
            range_max_writer.write(invalid_interval_with_key.interval.right);
        }

        range_min_writer.finish();
        range_max_writer.finish();
    }
}

template <DictionaryKeyType dictionary_key_type>
class RangeHashedDictionary final : public IDictionary
{
public:
    using KeyType = std::conditional_t<dictionary_key_type == DictionaryKeyType::Simple, UInt64, std::string_view>;

    RangeHashedDictionary(
        const StorageID & dict_id_,
        const DictionaryStructure & dict_struct_,
        DictionarySourcePtr source_ptr_,
        DictionaryLifetime dict_lifetime_,
        RangeHashedDictionaryConfiguration configuration_,
        BlockPtr update_field_loaded_block_ = nullptr);

    std::string getTypeName() const override
    {
        if constexpr (dictionary_key_type == DictionaryKeyType::Simple)
            return "RangeHashed";
        else
            return "ComplexKeyRangeHashed";
    }

    size_t getBytesAllocated() const override { return bytes_allocated; }

    size_t getQueryCount() const override { return query_count.load(); }

    double getFoundRate() const override
    {
        size_t queries = query_count.load();
        if (!queries)
            return 0;
        return std::min(1.0, static_cast<double>(found_count.load()) / static_cast<double>(queries));
    }

    double getHitRate() const override { return 1.0; }

    size_t getElementCount() const override { return element_count; }

    double getLoadFactor() const override { return static_cast<double>(element_count) / static_cast<double>(bucket_count); }

    std::shared_ptr<IExternalLoadable> clone() const override
    {
        auto result = std::make_shared<RangeHashedDictionary>(
            getDictionaryID(),
            dict_struct,
            source_ptr->clone(),
            dict_lifetime,
            configuration,
            update_field_loaded_block);

        return result;
    }

    DictionarySourcePtr getSource() const override { return source_ptr; }

    const DictionaryLifetime & getLifetime() const override { return dict_lifetime; }

    const DictionaryStructure & getStructure() const override { return dict_struct; }

    bool isInjective(const std::string & attribute_name) const override
    {
        return dict_struct.getAttribute(attribute_name).injective;
    }

    DictionaryKeyType getKeyType() const override { return dictionary_key_type; }

    DictionarySpecialKeyType getSpecialKeyType() const override { return DictionarySpecialKeyType::Range;}

    ColumnPtr getColumn(
        const std::string & attribute_name,
        const DataTypePtr & attribute_type,
        const Columns & key_columns,
        const DataTypes & key_types,
        DefaultOrFilter default_or_filter) const override;

    ColumnUInt8::Ptr hasKeys(const Columns & key_columns, const DataTypes & key_types) const override;

    Pipe read(const Names & column_names, size_t max_block_size, size_t num_streams) const override;

private:

    template <typename RangeStorageType>
    using IntervalMap = IntervalMap<Interval<RangeStorageType>, size_t>;

    template <typename RangeStorageType>
    using KeyAttributeContainerType = std::conditional_t<
        dictionary_key_type == DictionaryKeyType::Simple,
        HashMap<UInt64, IntervalMap<RangeStorageType>, DefaultHash<UInt64>>,
        HashMapWithSavedHash<std::string_view, IntervalMap<RangeStorageType>, DefaultHash<std::string_view>>>;

    template <typename Value>
    using AttributeContainerType = std::conditional_t<is_column_attribute_value<Value>, ColumnAttributeContainer<Value>, PaddedPODArray<Value>>;

    struct Attribute final
    {
        AttributeUnderlyingType type{};

        std::variant<
            AttributeContainerType<UInt8>,
            AttributeContainerType<UInt16>,
            AttributeContainerType<UInt32>,
            AttributeContainerType<UInt64>,
            AttributeContainerType<UInt128>,
            AttributeContainerType<UInt256>,
            AttributeContainerType<UInt512>,
            AttributeContainerType<Int8>,
            AttributeContainerType<Int16>,
            AttributeContainerType<Int32>,
            AttributeContainerType<Int64>,
            AttributeContainerType<Int128>,
            AttributeContainerType<Int256>,
            AttributeContainerType<Int512>,
            AttributeContainerType<Decimal32>,
            AttributeContainerType<Decimal64>,
            AttributeContainerType<Decimal128>,
            AttributeContainerType<Decimal256>,
            AttributeContainerType<Decimal512>,
            AttributeContainerType<DateTime64>,
            AttributeContainerType<Time64>,
            AttributeContainerType<Float32>,
            AttributeContainerType<Float64>,
            AttributeContainerType<UUID>,
            AttributeContainerType<IPv4>,
            AttributeContainerType<IPv6>,
            AttributeContainerType<std::string_view>,
            AttributeContainerType<Array>,
            AttributeContainerType<Map>,
            AttributeContainerType<Object>>
            container;

        /// `VectorWithMemoryTracking<bool>` instantiates the bit-packed `std::vector<bool>` specialization.
        std::optional<VectorWithMemoryTracking<bool>> is_value_nullable;
    };

    template <typename RangeStorageType>
    struct InvalidIntervalWithKey
    {
        KeyType key;
        Interval<RangeStorageType> interval;
        size_t attribute_value_index;
    };

    template <typename RangeStorageType>
    using InvalidIntervalsContainerType = PaddedPODArray<InvalidIntervalWithKey<RangeStorageType>>;

    /// See `impl::RangeStorageValues` for these types.
    template <template<typename> typename ContainerType>
    using RangeStorageTypeContainer = std::variant<
        ContainerType<Int32>,
        ContainerType<Int64>,
        ContainerType<Int128>,
        ContainerType<Int256>,
        ContainerType<Float32>,
        ContainerType<Float64>>;

    /// The type of the bounds of the ranges of a `KeyAttributeContainerType`.
    template <typename Container>
    using RangeStorageTypeOfContainer = typename std::decay_t<Container>::mapped_type::IntervalStorageType;

    struct KeyAttribute final
    {
        RangeStorageTypeContainer<KeyAttributeContainerType> container;
        RangeStorageTypeContainer<InvalidIntervalsContainerType> invalid_intervals_container;
    };

    void createAttributes();

    void loadData();

    void calculateBytesAllocated();

    static Attribute createAttribute(const DictionaryAttribute & dictionary_attribute);

    template <typename ValueType>
    using ValueSetterFunc = std::function<void(size_t, const AttributeLookupValue<ValueType> &, bool)>;

    /// The loops over the keys take the container of the attribute, which the caller gets from `Attribute::container`
    /// by the type of the attribute. Then nothing in a loop depends on the type but the size of the value, so the loops
    /// for the types with values of the same size (such as `Int32`, `UInt32` and `Decimal32`) are the same machine code,
    /// and the linker keeps one copy of it (identical code folding). A check of the type inside the loop function
    /// is enough to make every copy different. `NO_INLINE` keeps the loops out of the callers for the same reason.
    /// The caller also finds the values (`findValueIndexes`): a function that owns an array has code to destroy it
    /// when an exception is thrown, and the linker does not fold functions with such code.
    template <typename ValueType, bool is_nullable, typename DefaultValueExtractor>
    NO_INLINE void getItemsImpl(
        const Attribute & attribute,
        const AttributeContainerType<ValueType> & attribute_container,
        PaddedSpan<const UInt64> value_indexes,
        size_t keys_found,
        ValueSetterFunc<ValueType> && set_value,
        DefaultValueExtractor & default_value_extractor) const;

    template <typename ValueType, bool is_nullable>
    NO_INLINE void getItemsShortCircuitImpl(
        const Attribute & attribute,
        const AttributeContainerType<ValueType> & attribute_container,
        PaddedSpan<const UInt64> value_indexes,
        size_t keys_found,
        ValueSetterFunc<ValueType> && set_value,
        IColumn::Filter & default_mask) const;

    static constexpr UInt64 value_index_not_found = std::numeric_limits<UInt64>::max();

    /// For each key, the index of its value in the attribute containers, or `value_index_not_found`. Returns the number of keys found.
    size_t findValueIndexes(const Columns & key_columns, PaddedPODArray<UInt64> & value_indexes) const;

    ColumnPtr getColumnInternal(
        const std::string & attribute_name,
        const DataTypePtr & result_type,
        PaddedSpan<const UInt64> key_to_index) const;

    /// Not in the loop of `getItemsInternalImpl`, because the message needs a temporary string, see above.
    [[noreturn]] NO_INLINE void throwContainerIndexOutOfBounds(UInt64 container_index, size_t container_size) const;

    template <typename AttributeType, bool is_nullable, typename ValueSetter>
    NO_INLINE void getItemsInternalImpl(
        const Attribute & attribute,
        const AttributeContainerType<AttributeType> & container,
        PaddedSpan<const UInt64> key_to_index,
        ValueSetter && set_value) const;

    void updateData();

    void blockToAttributes(const Block & block);

    void setAttributeValue(Attribute & attribute, const Field & value);

    const DictionaryStructure dict_struct;
    const DictionarySourcePtr source_ptr;
    const DictionaryLifetime dict_lifetime;
    const RangeHashedDictionaryConfiguration configuration;
    BlockPtr update_field_loaded_block;

    VectorWithMemoryTracking<Attribute> attributes;
    KeyAttribute key_attribute;

    size_t bytes_allocated = 0;
    size_t element_count = 0;
    size_t bucket_count = 0;
    mutable std::atomic<size_t> query_count{0};
    mutable std::atomic<size_t> found_count{0};
    Arena string_arena;
};

extern template class RangeHashedDictionary<DictionaryKeyType::Simple>;
extern template class RangeHashedDictionary<DictionaryKeyType::Complex>;

template <DictionaryKeyType dictionary_key_type>
RangeHashedDictionary<dictionary_key_type>::RangeHashedDictionary(
    const StorageID & dict_id_,
    const DictionaryStructure & dict_struct_,
    DictionarySourcePtr source_ptr_,
    DictionaryLifetime dict_lifetime_,
    RangeHashedDictionaryConfiguration configuration_,
    BlockPtr update_field_loaded_block_)
    : IDictionary(dict_id_)
    , dict_struct(dict_struct_)
    , source_ptr(std::move(source_ptr_))
    , dict_lifetime(dict_lifetime_)
    , configuration(configuration_)
    , update_field_loaded_block(std::move(update_field_loaded_block_))
{
    createAttributes();
    loadData();
    calculateBytesAllocated();
}

template <DictionaryKeyType dictionary_key_type>
ColumnPtr RangeHashedDictionary<dictionary_key_type>::getColumnInternal(
    const std::string & attribute_name,
    const DataTypePtr & result_type,
    PaddedSpan<const UInt64> key_to_index) const
{
    ColumnPtr result;

    const auto & dictionary_attribute = dict_struct.getAttribute(attribute_name, result_type);
    const size_t attribute_index = dict_struct.attribute_name_to_index.find(attribute_name)->second;
    const auto & attribute = attributes[attribute_index];

    size_t keys_size = key_to_index.size();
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

        if constexpr (is_column_attribute_value<ValueType>)
        {
            auto * out = column.get();

            if (is_attribute_nullable)
                getItemsInternalImpl<ValueType, true>(
                    attribute,
                    attribute_container,
                    key_to_index,
                    [&](size_t row, const ColumnAttributeValue<ValueType> & value, bool is_null)
                    {
                        (*vec_null_map_to)[row] = is_null;
                        value.insertInto(*out);
                    });
            else
                getItemsInternalImpl<ValueType, false>(
                    attribute,
                    attribute_container,
                    key_to_index,
                    [&](size_t, const ColumnAttributeValue<ValueType> & value, bool)
                    {
                        value.insertInto(*out);
                    });
        }
        else if constexpr (std::is_same_v<ValueType, std::string_view>)
        {
            auto * out = column.get();

            if (is_attribute_nullable)
                getItemsInternalImpl<ValueType, true>(
                    attribute,
                    attribute_container,
                    key_to_index,
                    [&](size_t row, std::string_view value, bool is_null)
                    {
                        (*vec_null_map_to)[row] = is_null;
                        out->insertData(value.data(), value.size());
                    });
            else
                getItemsInternalImpl<ValueType, false>(
                    attribute,
                    attribute_container,
                    key_to_index,
                    [&](size_t, std::string_view value, bool)
                    {
                        out->insertData(value.data(), value.size());
                    });
        }
        else
        {
            auto & out = column->getData();

            if (is_attribute_nullable)
                getItemsInternalImpl<ValueType, true>(
                    attribute,
                    attribute_container,
                    key_to_index,
                    [&](size_t row, const auto value, bool is_null)
                    {
                        (*vec_null_map_to)[row] = is_null;
                        out[row] = value;
                    });
            else
                getItemsInternalImpl<ValueType, false>(
                    attribute,
                    attribute_container,
                    key_to_index,
                    [&](size_t row, const auto value, bool)
                    {
                        out[row] = value;
                    });
        }

        result = std::move(column);
    };

    callOnDictionaryAttributeType(attribute.type, type_call);

    if (is_attribute_nullable)
        result = ColumnNullable::create(result, std::move(col_null_map_to));

    return result;
}

template <DictionaryKeyType dictionary_key_type>
ColumnUInt8::Ptr RangeHashedDictionary<dictionary_key_type>::hasKeys(const Columns & key_columns, const DataTypes & key_types) const
{
    if (dictionary_key_type == DictionaryKeyType::Complex)
    {
        auto key_types_copy = key_types;
        key_types_copy.pop_back();
        dict_struct.validateKeyTypes(key_types_copy);
    }

    /// Cast range column to storage type
    const ColumnPtr & range_storage_column = key_columns.back();
    ColumnWithTypeAndName column_to_cast = {range_storage_column->convertToFullColumnIfConst(), key_types.back(), ""};
    auto range_column_updated = castColumnAccurate(column_to_cast, dict_struct.range_min->type);
    auto key_columns_copy = key_columns;
    key_columns_copy.pop_back();

    DictionaryKeysArenaHolder<dictionary_key_type> arena_holder;
    DictionaryKeysExtractor<dictionary_key_type> keys_extractor(key_columns_copy, arena_holder.getComplexKeyArena());
    const size_t keys_size = keys_extractor.getKeysSize();

    auto result = ColumnUInt8::create(keys_size);
    auto & out = result->getData();
    size_t keys_found = 0;

    const auto range_values = impl::toRangeStorageValues(
        *range_column_updated, std::nullopt, false, dict_struct.range_min->type, *this, "range");

    std::visit([&](const auto & key_attribute_container)
    {
        using RangeStorageType = RangeStorageTypeOfContainer<decltype(key_attribute_container)>;
        const auto & range_column_data = std::get<PaddedPODArray<RangeStorageType>>(range_values);

        for (size_t key_index = 0; key_index < keys_size; ++key_index)
        {
            const auto key = keys_extractor.extractCurrentKey();
            const auto it = key_attribute_container.find(key);

            if (it)
            {
                const auto date = range_column_data[key_index];
                const auto & interval_tree = it->getMapped();
                out[key_index] = interval_tree.has(date);
                keys_found += out[key_index];
            }
            else
            {
                out[key_index] = false;
            }

            keys_extractor.rollbackCurrentKey();
        }
    }, key_attribute.container);

    query_count.fetch_add(keys_size, std::memory_order_relaxed);
    found_count.fetch_add(keys_found, std::memory_order_relaxed);

    return result;
}

template <DictionaryKeyType dictionary_key_type>
size_t RangeHashedDictionary<dictionary_key_type>::findValueIndexes(const Columns & key_columns, PaddedPODArray<UInt64> & value_indexes) const
{
    size_t keys_found = 0;

    const ColumnPtr & range_column = key_columns.back();
    auto key_columns_copy = key_columns;
    key_columns_copy.pop_back();

    DictionaryKeysArenaHolder<dictionary_key_type> arena_holder;
    DictionaryKeysExtractor<dictionary_key_type> keys_extractor(key_columns_copy, arena_holder.getComplexKeyArena());
    const size_t keys_size = keys_extractor.getKeysSize();
    value_indexes.resize(keys_size);

    const auto range_values = impl::toRangeStorageValues(*range_column, std::nullopt, false, dict_struct.range_min->type, *this, "range");

    std::visit(
        [&](const auto & key_attribute_container)
        {
            using RangeStorageType = RangeStorageTypeOfContainer<decltype(key_attribute_container)>;
            using RangeInterval = Interval<RangeStorageType>;
            const auto & range_column_data = std::get<PaddedPODArray<RangeStorageType>>(range_values);

            for (size_t key_index = 0; key_index < keys_size; ++key_index)
            {
                auto key = keys_extractor.extractCurrentKey();
                const auto it = key_attribute_container.find(key);
                UInt64 found_value_index = value_index_not_found;

                if (it)
                {
                    const auto date = range_column_data[key_index];
                    const auto & interval_tree = it->getMapped();

                    size_t value_index = 0;
                    std::optional<RangeInterval> range;

                    interval_tree.find(
                        date,
                        [&](auto & interval, auto & interval_value_index)
                        {
                            if (range)
                            {
                                if (likely(configuration.lookup_strategy == RangeHashedDictionaryLookupStrategy::min) && interval < *range)
                                {
                                    range = interval;
                                    value_index = interval_value_index;
                                }
                                else if (configuration.lookup_strategy == RangeHashedDictionaryLookupStrategy::max && interval > *range)
                                {
                                    range = interval;
                                    value_index = interval_value_index;
                                }
                            }
                            else
                            {
                                range = interval;
                                value_index = interval_value_index;
                            }

                            return true;
                        });

                    if (range.has_value())
                    {
                        ++keys_found;
                        found_value_index = value_index;
                    }
                }

                value_indexes[key_index] = found_value_index;
                keys_extractor.rollbackCurrentKey();
            }
        },
        key_attribute.container);

    return keys_found;
}

template <DictionaryKeyType dictionary_key_type>
void RangeHashedDictionary<dictionary_key_type>::createAttributes()
{
    const auto size = dict_struct.attributes.size();
    attributes.reserve(size);

    for (const auto & attribute : dict_struct.attributes)
    {
        attributes.push_back(createAttribute(attribute));

        if (attribute.hierarchical)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Hierarchical attributes not supported by {} dictionary.",
                            getDictionaryID().getNameForLogs());
    }

    std::visit([&](const auto & values)
    {
        using RangeStorageType = typename std::decay_t<decltype(values)>::value_type;

        key_attribute.container = KeyAttributeContainerType<RangeStorageType>();
        key_attribute.invalid_intervals_container = InvalidIntervalsContainerType<RangeStorageType>();
    }, impl::createRangeStorageValues(dict_struct.range_min->type));
}

template <DictionaryKeyType dictionary_key_type>
void RangeHashedDictionary<dictionary_key_type>::loadData()
{
    if (!source_ptr->hasUpdateField())
    {
        BlockIO io = source_ptr->loadAll();

        io.executeWithCallbacks([&]()
        {
            DictionaryPipelineExecutor executor(io.pipeline, configuration.use_async_executor);
            io.pipeline.setConcurrencyControl(false);

            Block block;
            while (executor.pull(block))
            {
                blockToAttributes(block);
            }
        });
    }
    else
    {
        updateData();
    }

    std::visit([](auto & key_attribute_container)
    {
        for (auto & [_, intervals] : key_attribute_container)
            intervals.build();
    }, key_attribute.container);

    if (configuration.require_nonempty && 0 == element_count)
        throw Exception(ErrorCodes::DICTIONARY_IS_EMPTY,
            "{}: dictionary source is empty and 'require_nonempty' property is set.", getFullName());
}

template <DictionaryKeyType dictionary_key_type>
void RangeHashedDictionary<dictionary_key_type>::calculateBytesAllocated()
{
    std::visit([&](auto & key_attribute_container)
    {
        bucket_count = key_attribute_container.getBufferSizeInCells();
        bytes_allocated += key_attribute_container.getBufferSizeInBytes();

        for (auto & [_, intervals] : key_attribute_container)
            bytes_allocated += intervals.getSizeInBytes();
    }, key_attribute.container);

    bytes_allocated += attributes.size() * sizeof(attributes.front());
    for (const auto & attribute : attributes)
    {
        auto type_call = [&](const auto & dictionary_attribute_type)
        {
            using Type = std::decay_t<decltype(dictionary_attribute_type)>;
            using AttributeType = typename Type::AttributeType;
            using ValueType = DictionaryValueType<AttributeType>;

            const auto & container = std::get<AttributeContainerType<ValueType>>(attribute.container);

            if constexpr (is_column_attribute_value<ValueType>)
                bytes_allocated += container.allocatedBytes();
            else
                bytes_allocated += container.size() * sizeof(ValueType);

            if (attribute.is_value_nullable)
                bytes_allocated += ((*attribute.is_value_nullable).capacity() + 7) / 8;
        };

        callOnDictionaryAttributeType(attribute.type, type_call);
    }

    if (update_field_loaded_block)
        bytes_allocated += update_field_loaded_block->allocatedBytes();

    bytes_allocated += string_arena.allocatedBytes();
}

template <DictionaryKeyType dictionary_key_type>
typename RangeHashedDictionary<dictionary_key_type>::Attribute RangeHashedDictionary<dictionary_key_type>::createAttribute(const DictionaryAttribute & dictionary_attribute)
{
    std::optional<VectorWithMemoryTracking<bool>> is_value_nullable;

    if (dictionary_attribute.is_nullable)
        is_value_nullable.emplace(VectorWithMemoryTracking<bool>());

    Attribute attribute{dictionary_attribute.underlying_type, {}, std::move(is_value_nullable)};

    auto type_call = [&](const auto & dictionary_attribute_type)
    {
        using Type = std::decay_t<decltype(dictionary_attribute_type)>;
        using AttributeType = typename Type::AttributeType;
        using ValueType = DictionaryValueType<AttributeType>;

        if constexpr (is_column_attribute_value<ValueType>)
            attribute.container = AttributeContainerType<ValueType>(dictionary_attribute);
        else
            attribute.container = AttributeContainerType<ValueType>();
    };

    callOnDictionaryAttributeType(dictionary_attribute.underlying_type, type_call);

    return attribute;
}

template <DictionaryKeyType dictionary_key_type>
void RangeHashedDictionary<dictionary_key_type>::throwContainerIndexOutOfBounds(UInt64 container_index, size_t container_size) const
{
    throw Exception(ErrorCodes::LOGICAL_ERROR,
        "Dictionary {} expected attribute container index {} must be less than attribute container size {}",
        getFullName(),
        container_index,
        container_size);
}

template <DictionaryKeyType dictionary_key_type>
template <typename AttributeType, bool is_nullable, typename ValueSetter>
void RangeHashedDictionary<dictionary_key_type>::getItemsInternalImpl(
        const Attribute & attribute,
        const AttributeContainerType<AttributeType> & container,
        PaddedSpan<const UInt64> key_to_index,
        ValueSetter && set_value) const
{
    size_t keys_size = key_to_index.size();
    size_t container_size = container.size();

    for (size_t key_index = 0; key_index < keys_size; ++key_index)
    {
        UInt64 container_index = key_to_index[key_index];

        if (unlikely(container_index >= container_size))
            throwContainerIndexOutOfBounds(container_index, container_size);

        AttributeLookupValue<AttributeType> value = container[container_index];

        if constexpr (is_nullable)
        {
            bool is_null = (*attribute.is_value_nullable)[container_index];

            if (!is_null)
                set_value(key_index, value, false);
            else
                set_value(key_index, value, true);
        }
        else
        {
            set_value(key_index, value, false);
        }
    }

    query_count.fetch_add(keys_size, std::memory_order_relaxed);
    found_count.fetch_add(keys_size, std::memory_order_relaxed);
}

template <DictionaryKeyType dictionary_key_type>
void RangeHashedDictionary<dictionary_key_type>::updateData()
{
    BlockIO io = source_ptr->loadUpdatedAll();

    if (!update_field_loaded_block || update_field_loaded_block->rows() == 0)
    {
        update_field_loaded_block.reset();

        io.executeWithCallbacks([&]()
        {
            DictionaryPipelineExecutor executor(io.pipeline, configuration.use_async_executor);
            io.pipeline.setConcurrencyControl(false);

            Block block;
            while (executor.pull(block))
            {
                if (!block.rows())
                    continue;

                removeSpecialColumnRepresentations(block);

                /// We are using this to keep saved data if input stream consists of multiple blocks
                if (!update_field_loaded_block)
                    update_field_loaded_block = std::make_shared<Block>(block.cloneEmpty());

                for (size_t attribute_index = 0; attribute_index < block.columns(); ++attribute_index)
                {
                    const IColumn & update_column = *block.getByPosition(attribute_index).column.get();
                    MutableColumnPtr saved_column = update_field_loaded_block->getByPosition(attribute_index).column->assumeMutable();
                    saved_column->insertRangeFrom(update_column, 0, update_column.size());
                }
            }
        });
    }
    else
    {
        static constexpr size_t range_columns_size = 2;

        /// Use complex dictionary key type to count range columns as part of complex primary key during update
        update_field_loaded_block = std::make_shared<Block>(mergeBlockWithPipe<DictionaryKeyType::Complex>(
            dict_struct.getKeysSize() + range_columns_size,
            *update_field_loaded_block,
            std::move(io)));
    }

    if (update_field_loaded_block)
    {
        blockToAttributes(*update_field_loaded_block.get());
    }
}

template <DictionaryKeyType dictionary_key_type>
void RangeHashedDictionary<dictionary_key_type>::blockToAttributes(const Block & block)
{
    size_t attributes_size = attributes.size();
    size_t dictionary_keys_size = dict_struct.getKeysSize();

    static constexpr size_t ranges_size = 2;

    size_t block_columns = block.columns();
    size_t range_dictionary_attributes_size = attributes_size + dictionary_keys_size + ranges_size;

    if (range_dictionary_attributes_size != block.columns())
    {
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
            "Block size mismatch. Actual {}. Expected {}",
            block_columns,
            range_dictionary_attributes_size);
    }

    Columns key_columns;
    key_columns.reserve(dictionary_keys_size);

    /// Split into keys columns and attribute columns
    for (size_t i = 0; i < dictionary_keys_size; ++i)
        key_columns.emplace_back(block.getByPosition(i).column);

    DictionaryKeysArenaHolder<dictionary_key_type> arena_holder;
    DictionaryKeysExtractor<dictionary_key_type> keys_extractor(key_columns, arena_holder.getComplexKeyArena());
    const size_t keys_size = keys_extractor.getKeysSize();

    size_t block_attributes_skip_offset = dictionary_keys_size;

    const auto * min_range_column = block.getByPosition(block_attributes_skip_offset).column.get();
    const auto * max_range_column = block.getByPosition(block_attributes_skip_offset + 1).column.get();

    std::optional<NullMapView> min_range_null_map;
    std::optional<NullMapView> max_range_null_map;

    if (const auto * min_range_column_nullable = checkAndGetColumn<ColumnNullable>(min_range_column))
    {
        min_range_column = &min_range_column_nullable->getNestedColumn();
        min_range_null_map = min_range_column_nullable->tryGetNullMapData();
    }

    if (const auto * max_range_column_nullable = checkAndGetColumn<ColumnNullable>(max_range_column))
    {
        max_range_column = &max_range_column_nullable->getNestedColumn();
        max_range_null_map = max_range_column_nullable->tryGetNullMapData();
    }

    /// A bound that is NULL is the least or the greatest value of the type of the range here: the range is open.
    /// The two bounds have the same type (see `DictionaryStructure`), which is the type of `key_attribute.container`.
    const auto & range_type = dict_struct.range_min->type;
    const auto lower_bounds = impl::toRangeStorageValues(*min_range_column, min_range_null_map, false, range_type, *this, "range min");
    const auto upper_bounds = impl::toRangeStorageValues(*max_range_column, max_range_null_map, true, range_type, *this, "range max");

    std::visit([&](auto & key_attribute_container)
    {
        using RangeStorageType = RangeStorageTypeOfContainer<decltype(key_attribute_container)>;

        const auto & min_range_column_data = std::get<PaddedPODArray<RangeStorageType>>(lower_bounds);
        const auto & max_range_column_data = std::get<PaddedPODArray<RangeStorageType>>(upper_bounds);

        auto & invalid_intervals_container = std::get<InvalidIntervalsContainerType<RangeStorageType>>(key_attribute.invalid_intervals_container);

        block_attributes_skip_offset += 2;

        Field column_value;

        for (size_t key_index = 0; key_index < keys_size; ++key_index)
        {
            auto key = keys_extractor.extractCurrentKey();

            const RangeStorageType lower_bound = min_range_column_data[key_index];
            const RangeStorageType upper_bound = max_range_column_data[key_index];

            const bool invalid_range = (min_range_null_map && (*min_range_null_map)[key_index])
                || (max_range_null_map && (*max_range_null_map)[key_index]);

            if (unlikely(!configuration.convert_null_range_bound_to_open && invalid_range))
            {
                keys_extractor.rollbackCurrentKey();
                continue;
            }

            if constexpr (std::is_same_v<KeyType, std::string_view>)
                key = copyStringInArena(string_arena, key);

            for (size_t attribute_index = 0; attribute_index < attributes.size(); ++attribute_index)
            {
                const auto & attribute_column = *block.getByPosition(attribute_index + block_attributes_skip_offset).column;
                auto & attribute = attributes[attribute_index];
                attribute_column.get(key_index, column_value);

                setAttributeValue(attribute, column_value);
            }

            auto interval = Interval<RangeStorageType>(lower_bound, upper_bound);
            auto it = key_attribute_container.find(key);

            bool emplaced_in_interval_tree = false;

            if (it)
            {
                auto & intervals = it->getMapped();
                emplaced_in_interval_tree = intervals.emplace(interval, element_count);
            }
            else
            {
                IntervalMap<RangeStorageType> intervals;
                emplaced_in_interval_tree = intervals.emplace(interval, element_count);
                key_attribute_container.insert({key, std::move(intervals)});
            }

            if (unlikely(!emplaced_in_interval_tree))
            {
                InvalidIntervalWithKey<RangeStorageType> invalid_interval{key, interval, element_count};
                invalid_intervals_container.emplace_back(invalid_interval);
            }

            ++element_count;
            keys_extractor.rollbackCurrentKey();
        }
    }, key_attribute.container);
}

template <DictionaryKeyType dictionary_key_type>
void RangeHashedDictionary<dictionary_key_type>::setAttributeValue(Attribute & attribute, const Field & value)
{
    auto type_call = [&](const auto & dictionary_attribute_type)
    {
        using Type = std::decay_t<decltype(dictionary_attribute_type)>;
        using AttributeType = typename Type::AttributeType;
        using ValueType = DictionaryValueType<AttributeType>;

        auto & container = std::get<AttributeContainerType<ValueType>>(attribute.container);

        bool value_is_null = value.isNull();
        if (unlikely(attribute.is_value_nullable.has_value()))
            attribute.is_value_nullable->emplace_back(value_is_null);

        if constexpr (is_column_attribute_value<ValueType>)
        {
            container.insert(value);
        }
        else
        {
            container.emplace_back();

            if (unlikely(value_is_null))
                return;

            if constexpr (std::is_same_v<AttributeType, String>)
                container.back() = copyStringInArena(string_arena, value.safeGet<String>());
            else
                container.back() = static_cast<ValueType>(value.safeGet<ValueType>());
        }
    };

    callOnDictionaryAttributeType(attribute.type, type_call);
}

template <DictionaryKeyType dictionary_key_type>
Pipe RangeHashedDictionary<dictionary_key_type>::read(const Names & column_names, size_t max_block_size, size_t num_streams) const
{
    auto key_to_index_column = ColumnUInt64::create();
    auto range_min_column = dict_struct.range_min->type->createColumn();
    auto range_max_column = dict_struct.range_max->type->createColumn();

    PaddedPODArray<KeyType> keys;

    std::visit([&](const auto & container)
    {
        using RangeStorageType = RangeStorageTypeOfContainer<decltype(container)>;

        auto & key_to_index_column_data = key_to_index_column->getData();

        const auto & invalid_intervals_container = std::get<InvalidIntervalsContainerType<RangeStorageType>>(key_attribute.invalid_intervals_container);

        keys.reserve(element_count);
        key_to_index_column_data.reserve(element_count);

        /// Every range is in `container` or in `invalid_intervals_container`, so there are `element_count` of them.
        /// The two bounds have the same type (see `DictionaryStructure`), which is the type of `key_attribute.container`.
        const bool flip_highest_bit = impl::isShiftedInRangeStorage(dict_struct.range_min->type);
        const size_t value_size = range_min_column->sizeOfValueIfFixed();
        const auto range_min_data = range_min_column->insertRawUninitialized(element_count);
        const auto range_max_data = range_max_column->insertRawUninitialized(element_count);

        auto fill = [&]<typename ColumnValue>(ColumnValue)
        {
            impl::writeRanges<ColumnValue, RangeStorageType>(
                container, invalid_intervals_container, keys, key_to_index_column_data, range_min_data, range_max_data, flip_highest_bit);
        };

        /// The values of fewer than 32 bits are stored as `Int32` too.
        if constexpr (std::is_same_v<RangeStorageType, Int32>)
        {
            if (value_size == 1)
                fill(Int8{});
            else if (value_size == 2)
                fill(Int16{});
            else
                fill(Int32{});
        }
        else
            fill(RangeStorageType{});
    }, key_attribute.container);

    auto range_min_column_with_type = ColumnWithTypeAndName{std::move(range_min_column), dict_struct.range_min->type, dict_struct.range_min->name};
    auto range_max_column_with_type = ColumnWithTypeAndName{std::move(range_max_column), dict_struct.range_max->type, dict_struct.range_max->name};

    ColumnsWithTypeAndName key_columns;
    if constexpr (dictionary_key_type == DictionaryKeyType::Simple)
    {
        auto keys_column = getColumnFromPODArray(std::move(keys));
        key_columns = {ColumnWithTypeAndName(std::move(keys_column), make_intrusive<DataTypeUInt64>(), dict_struct.id->name)};
    }

    key_columns.emplace_back(ColumnWithTypeAndName{std::move(key_to_index_column), make_intrusive<DataTypeUInt64>(), ""});

    ColumnsWithTypeAndName data_columns = {std::move(range_min_column_with_type), std::move(range_max_column_with_type)};

    std::shared_ptr<const IDictionary> dictionary = shared_from_this();

    DictionarySourceCoordinator::ReadColumnsFunc read_keys_func = [dictionary_copy = dictionary](
        const Strings & attribute_names,
        const DataTypes & result_types,
        const Columns & key_columns_,
        const DataTypes &,
        const Columns &)
    {
        auto range_dictionary_ptr = std::static_pointer_cast<const RangeHashedDictionary<dictionary_key_type>>(dictionary_copy);

        size_t attribute_names_size = attribute_names.size();

        Columns result;
        result.reserve(attribute_names_size);

        const ColumnPtr & key_column = key_columns_.back();

        const auto * key_to_index_column_ = typeid_cast<const ColumnUInt64 *>(key_column.get());
        if (!key_to_index_column_)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Dictionary {} read expect indexes column with type UInt64",
                range_dictionary_ptr->getFullName());

        const auto & data = key_to_index_column_->getData();

        for (size_t i = 0; i < attribute_names_size; ++i)
        {
            const auto & attribute_name = attribute_names[i];
            const auto & result_type = result_types[i];

            result.emplace_back(range_dictionary_ptr->getColumnInternal(attribute_name, result_type, data));
        }

        return result;
    };

    auto coordinator = std::make_shared<DictionarySourceCoordinator>(
        dictionary,
        column_names,
        std::move(key_columns),
        std::move(data_columns),
        max_block_size,
        std::move(read_keys_func));
    if constexpr (dictionary_key_type == DictionaryKeyType::Complex)
        coordinator->setSerializedKeys(std::move(keys));
    auto result = coordinator->read(num_streams);

    return result;
}

}
