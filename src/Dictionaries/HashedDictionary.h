#pragma once

#include <Dictionaries/DictionaryStructure.h>
#include <Dictionaries/IDictionary.h>
#include <Dictionaries/IDictionarySource.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Dictionaries/DictionaryHelpers.h>
#include <Dictionaries/ClickHouseDictionarySource.h>
#include <Dictionaries/DictionarySource.h>
#include <Dictionaries/DictionaryPipelineExecutor.h>
#include <Dictionaries/HierarchyDictionariesUtils.h>
#include <Dictionaries/HashedDictionaryCollectionType.h>
#include <Dictionaries/HashedDictionaryCollectionTraits.h>
#include <Dictionaries/HashedDictionaryParallelLoader.h>

#include <Core/Block_fwd.h>
#include <Core/Defines.h>

#include <Common/Arena.h>
#include <Common/ArenaUtils.h>
#include <Common/CurrentMetrics.h>
#include <Common/HashTable/HashTableKeyHolder.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/ThreadPool.h>
#include <Common/logger_useful.h>
#include <Common/scope_guard_safe.h>
#include <Common/setThreadName.h>

#include <DataTypes/DataTypesDecimal.h>

#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/MaskOperations.h>

#include <base/unaligned.h>

#include <atomic>
#include <bit>
#include <memory>
#include <variant>
#include <optional>


/** This dictionary stores all content in a hash table in memory
  * (a separate Key -> Value map for each attribute)
  * Two variants of hash table are supported: a fast HashMap and memory efficient sparse_hash_map.
  */

namespace CurrentMetrics
{
    extern const Metric HashedDictionaryThreads;
    extern const Metric HashedDictionaryThreadsActive;
    extern const Metric HashedDictionaryThreadsScheduled;
}

namespace DB
{

using namespace HashedDictionaryImpl;

namespace ErrorCodes
{
    extern const int DICTIONARY_IS_EMPTY;
}

struct HashedDictionaryConfiguration
{
    const UInt64 shards;
    const UInt64 shard_load_queue_backlog;
    const float max_load_factor;
    const bool require_nonempty;
    const DictionaryLifetime lifetime;
    bool use_async_executor = false;
    const std::chrono::seconds load_timeout{0};
};

template <DictionaryKeyType dictionary_key_type, bool sparse>
class HashedDictionary final : public IDictionary
{
    using DictionaryParallelLoaderType = HashedDictionaryParallelLoader<dictionary_key_type, HashedDictionary<dictionary_key_type, sparse>>;
    friend class HashedDictionaryParallelLoader<dictionary_key_type, HashedDictionary<dictionary_key_type, sparse>>;

public:
    using KeyType = std::conditional_t<dictionary_key_type == DictionaryKeyType::Simple, UInt64, std::string_view>;

    HashedDictionary(
        const StorageID & dict_id_,
        const DictionaryStructure & dict_struct_,
        DictionarySourcePtr source_ptr_,
        const HashedDictionaryConfiguration & configuration_,
        BlockPtr update_field_loaded_block_ = nullptr);
    ~HashedDictionary() override;

    std::string getTypeName() const override
    {
        if constexpr (dictionary_key_type == DictionaryKeyType::Simple && sparse)
            return "SparseHashed";
        else if constexpr (dictionary_key_type == DictionaryKeyType::Simple && !sparse)
            return "Hashed";
        else if constexpr (dictionary_key_type == DictionaryKeyType::Complex && sparse)
            return "ComplexKeySparseHashed";
        else
            return "ComplexKeyHashed";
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
        return std::make_shared<HashedDictionary<dictionary_key_type, sparse>>(
            getDictionaryID(),
            dict_struct,
            source_ptr->clone(),
            configuration,
            update_field_loaded_block);
    }

    DictionarySourcePtr getSource() const override { return source_ptr; }

    const DictionaryLifetime & getLifetime() const override { return configuration.lifetime; }

    const DictionaryStructure & getStructure() const override { return dict_struct; }

    bool isInjective(const std::string & attribute_name) const override
    {
        return dict_struct.getAttribute(attribute_name).injective;
    }

    DictionaryKeyType getKeyType() const override { return dictionary_key_type; }

    ColumnPtr getColumn(
        const std::string & attribute_name,
        const DataTypePtr & attribute_type,
        const Columns & key_columns,
        const DataTypes & key_types,
        DefaultOrFilter default_or_filter) const override;

    ColumnUInt8::Ptr hasKeys(const Columns & key_columns, const DataTypes & key_types) const override;

    bool hasHierarchy() const override { return dictionary_key_type == DictionaryKeyType::Simple && dict_struct.hierarchical_attribute_index.has_value(); }

    ColumnPtr getHierarchy(ColumnPtr key_column, const DataTypePtr & hierarchy_attribute_type) const override;

    ColumnUInt8::Ptr isInHierarchy(
        ColumnPtr key_column,
        ColumnPtr in_key_column,
        const DataTypePtr & key_type) const override;

    DictionaryHierarchicalParentToChildIndexPtr getHierarchicalIndex() const override;

    size_t getHierarchicalIndexBytesAllocated() const override { return hierarchical_index_bytes_allocated; }

    ColumnPtr getDescendants(
        ColumnPtr key_column,
        const DataTypePtr & key_type,
        size_t level,
        DictionaryHierarchicalParentToChildIndexPtr parent_to_child_index) const override;

    Pipe read(const Names & column_names, size_t max_block_size, size_t num_streams) const override;

private:
    /// What a hash map keeps for a key. For `Array`, `Map` and `Object` it is the number of a row
    /// of the shard's `ColumnAttributeContainer`.
    template <typename Value>
    using MappedType = std::conditional_t<is_column_attribute_value<Value>, UInt64, Value>;

    /// The hash maps keep it as an unsigned integer of the same size: `UInt32` for `Int32`, `Float32`, `Decimal32`
    /// and `IPv4`, `UInt128` for `Int128`, `Decimal128`, `UUID` and `IPv6`, and so on. A `String` is kept as
    /// a `std::string_view` of its copy in the arena.
    ///
    /// So there is one type of a hash map per size of the values, and not one per type of the attribute, and the code
    /// that fills, iterates and destroys the hash maps exists once per size. The cells of the hash maps are the same
    /// as they would be with the type of the attribute, and the conversion is a copy of the bytes.
    template <typename Value>
    using StoredType = std::conditional_t<
        std::is_same_v<Value, std::string_view>,
        std::string_view,
        typename UnsignedIntegerOfSize<sizeof(MappedType<Value>)>::Type>;

    template <typename Value>
    static StoredType<Value> toStored(const MappedType<Value> & value)
    {
        static_assert(sizeof(std::pair<KeyType, StoredType<Value>>) == sizeof(std::pair<KeyType, MappedType<Value>>));
        return std::bit_cast<StoredType<Value>>(value);
    }

    template <typename Value>
    static MappedType<Value> fromStored(const StoredType<Value> & stored)
    {
        return std::bit_cast<MappedType<Value>>(stored);
    }

    template <typename Value>
    using CollectionsHolder = VectorWithMemoryTracking<
        typename HashedDictionaryMapType<dictionary_key_type, sparse, KeyType, MappedType<Value>, StoredType<Value>>::Type>;

    template <typename Value>
    using ColumnAttributeShards = VectorWithMemoryTracking<ColumnAttributeContainer<Value>>;

    using NullableSet = HashSet<KeyType, DefaultHash<KeyType>>;
    using NullableSets = VectorWithMemoryTracking<NullableSet>;

    struct Attribute final
    {
        AttributeUnderlyingType type{};
        std::optional<NullableSets> is_nullable_sets;

        /// The hash maps of the attribute, one per shard. The types of the attributes are listed here,
        /// and the types of the hash maps for them are fewer, see `StoredType`.
        UniqueVariant<
            CollectionsHolder<UInt8>,
            CollectionsHolder<UInt16>,
            CollectionsHolder<UInt32>,
            CollectionsHolder<UInt64>,
            CollectionsHolder<UInt128>,
            CollectionsHolder<UInt256>,
            CollectionsHolder<UInt512>,
            CollectionsHolder<Int8>,
            CollectionsHolder<Int16>,
            CollectionsHolder<Int32>,
            CollectionsHolder<Int64>,
            CollectionsHolder<Int128>,
            CollectionsHolder<Int256>,
            CollectionsHolder<Int512>,
            CollectionsHolder<Decimal32>,
            CollectionsHolder<Decimal64>,
            CollectionsHolder<Decimal128>,
            CollectionsHolder<Decimal256>,
            CollectionsHolder<Decimal512>,
            CollectionsHolder<DateTime64>,
            CollectionsHolder<Float32>,
            CollectionsHolder<Float64>,
            CollectionsHolder<UUID>,
            CollectionsHolder<IPv4>,
            CollectionsHolder<IPv6>,
            CollectionsHolder<std::string_view>,
            CollectionsHolder<Array>,
            CollectionsHolder<Map>,
            CollectionsHolder<Object>>
            containers;

        /// Values of `Array`, `Map` and `Object` attributes, one column per shard.
        std::variant<std::monostate, ColumnAttributeShards<Array>, ColumnAttributeShards<Map>, ColumnAttributeShards<Object>> column_values;
    };

    /// Returns the value of a found cell; for `Array`, `Map` and `Object` it refers to a row of the shard's column.
    template <typename AttributeType, typename Cell>
    AttributeLookupValue<AttributeType> getCellValue(const Attribute & attribute, UInt64 shard, const Cell & cell) const
    {
        if constexpr (is_column_attribute_value<AttributeType>)
            return std::get<ColumnAttributeShards<AttributeType>>(attribute.column_values)[shard][getValueFromCell(cell)];
        else
            return fromStored<AttributeType>(getValueFromCell(cell));
    }

    /// Creates the hash maps of an attribute, one per shard.
    template <typename Collections>
    NO_INLINE void createContainers(Collections & collections, const HashTableGrowerWithPrecalculationAndMaxLoadFactor<> & grower);

    /// The values of the rows of a block for `insertRows`, by the type of what the hash maps keep (`StoredType`).
    /// `isNull` is called only for a nullable attribute, and `get` only for a row that is not NULL.

    /// The column has the type of the attribute, and the values are read from its data.
    /// This avoids a virtual `IColumn::get` and a `Field` for every row, which is most of the cost
    /// of loading a dictionary when the hash table does not fit in the cache.
    template <typename Stored>
    struct ColumnDataSource
    {
        const char * data;
        const UInt8 * null_map;

        [[nodiscard]] bool isNull(size_t row) const { return null_map && null_map[row]; }
        [[nodiscard]] Stored get(size_t row) const { return unalignedLoad<Stored>(data + row * sizeof(Stored)); }
    };

    struct ColumnStringSource
    {
        const ColumnString & column;
        const UInt8 * null_map;
        Arena & arena;

        [[nodiscard]] bool isNull(size_t row) const { return null_map && null_map[row]; }
        [[nodiscard]] std::string_view get(size_t row) const { return copyStringInArena(arena, column.getDataAt(row)); }
    };

    /// A source is not required to return the exact type of the attribute (e.g. `UInt16` for a `UInt64` attribute),
    /// so the other columns are read through `Field`, which converts between the types.
    /// The conversion is the only thing here that depends on the type of the attribute, so it is a pointer to a function.
    template <typename Stored>
    struct FieldSource
    {
        const IColumn & column;
        Field & field;
        Stored (*convert)(const Field & field, void * context);
        void * context;

        [[nodiscard]] bool isNull(size_t row) const { return column.isNullAt(row); }

        [[nodiscard]] Stored get(size_t row) const
        {
            column.get(row, field);
            return convert(field, context);
        }
    };

    /// Inserts the rows of a block whose keys are not in the dictionary yet into the hash map of the shard.
    /// Returns the number of the inserted rows.
    template <typename Container, typename Source>
    NO_INLINE size_t insertRows(
        Container & container,
        Attribute & attribute,
        UInt64 shard,
        DictionaryKeysExtractor<dictionary_key_type> & keys_extractor,
        Source source);

    void createAttributes();

    void blockToAttributes(const Block & block, DictionaryKeysArenaHolder<dictionary_key_type> & arena_holder, UInt64 shard);

    void updateData();

    void loadData();

    void buildHierarchyParentToChildIndexIfNeeded();

    void calculateBytesAllocated();

    /// Sharding is a runtime property (`SHARDS` layout parameter), not a template parameter:
    /// making it a template parameter would instantiate the whole dictionary twice.
    /// The per-key lookup loops still dispatch on it once per call (via the `sharded_`
    /// template parameter below), so that the non-sharded fast path keeps a constant
    /// shard index and the hash+modulo does not get inlined into the loop body.
    bool sharded() const { return configuration.shards > 1; }

    template <bool sharded_>
    UInt64 getShard(UInt64 key) const
    {
        if constexpr (!sharded_)
            return 0;
        /// NOTE: function here should not match with the DefaultHash<> since
        /// it used for the HashMap/sparse_hash_map.
        return intHashCRC32(key) % configuration.shards;
    }

    template <bool sharded_>
    UInt64 getShard(std::string_view key) const
    {
        if constexpr (!sharded_)
            return 0;
        return StringViewHash()(key) % configuration.shards;
    }

    UInt64 getShard(UInt64 key) const { return sharded() ? getShard<true>(key) : 0; }

    UInt64 getShard(std::string_view key) const { return sharded() ? getShard<true>(key) : 0; }

    template <typename AttributeType, bool is_nullable, typename ValueSetter, typename DefaultValueExtractor>
    void getItemsImpl(
        const Attribute & attribute,
        DictionaryKeysExtractor<dictionary_key_type> & keys_extractor,
        ValueSetter set_value,
        DefaultValueExtractor & default_value_extractor) const;

    /// The loops over the keys take the hash maps of the attribute, which the caller gets from `Attribute::containers`
    /// by the type of the attribute. Then nothing in a loop depends on the type but the size of the value, so the loops
    /// for the types with values of the same size (such as `Int32`, `UInt32` and `Decimal32`) are the same machine code,
    /// and the linker keeps one copy of it (identical code folding). A check of the type inside the loop function
    /// is enough to make every copy different. `NO_INLINE` keeps the loops out of the callers for the same reason.
    /// The setters are passed by value and capture pointers by value, so that a loop keeps them in registers. If they
    /// referred to the variables of the caller, the loop would read these variables from memory for every key, because
    /// it writes through pointers to `char`, which may point to anything as far as the compiler knows.
    template <typename AttributeType, bool is_nullable, bool sharded_, typename ValueSetter, typename DefaultValueExtractor>
    NO_INLINE void getItemsImpl(
        const Attribute & attribute,
        const CollectionsHolder<AttributeType> & collections,
        DictionaryKeysExtractor<dictionary_key_type> & keys_extractor,
        ValueSetter set_value,
        DefaultValueExtractor & default_value_extractor) const;

    template <typename AttributeType, bool is_nullable, typename ValueSetter, typename NullAndDefaultSetter>
    void getItemsShortCircuitImpl(
        const Attribute & attribute,
        DictionaryKeysExtractor<dictionary_key_type> & keys_extractor,
        ValueSetter set_value,
        NullAndDefaultSetter set_null_and_default,
        IColumn::Filter & default_mask) const;

    template <typename AttributeType, bool is_nullable, bool sharded_, typename ValueSetter, typename NullAndDefaultSetter>
    NO_INLINE void getItemsShortCircuitImpl(
        const Attribute & attribute,
        const CollectionsHolder<AttributeType> & collections,
        DictionaryKeysExtractor<dictionary_key_type> & keys_extractor,
        ValueSetter set_value,
        NullAndDefaultSetter set_null_and_default,
        IColumn::Filter & default_mask) const;

    /// Calls the function with the hash maps of the attribute, one per shard.
    /// Their type tells the size of the values, but not the type of the attribute, see `StoredType`.
    template <typename GetContainersFunc>
    void getAttributeContainers(size_t attribute_index, GetContainersFunc && get_containers_func);

    template <typename GetContainersFunc>
    void getAttributeContainers(size_t attribute_index, GetContainersFunc && get_containers_func) const;

    void resize(size_t added_rows);

    LoggerPtr log;

    const DictionaryStructure dict_struct;
    const DictionarySourcePtr source_ptr;
    const HashedDictionaryConfiguration configuration;

    VectorWithMemoryTracking<Attribute> attributes;

    size_t bytes_allocated = 0;
    size_t hierarchical_index_bytes_allocated = 0;
    std::atomic<size_t> element_count = 0;
    size_t bucket_count = 0;
    mutable std::atomic<size_t> query_count{0};
    mutable std::atomic<size_t> found_count{0};

    BlockPtr update_field_loaded_block;
    VectorWithMemoryTracking<std::unique_ptr<Arena>> string_arenas;
    VectorWithMemoryTracking<typename HashedDictionarySetType<dictionary_key_type, sparse, KeyType>::Type> no_attributes_containers;
    DictionaryHierarchicalParentToChildIndexPtr hierarchical_index;
};

/// hashed
extern template class HashedDictionary<DictionaryKeyType::Simple, /* sparse= */ false>;
extern template class HashedDictionary<DictionaryKeyType::Complex, /* sparse= */ false>;

/// sparse_hashed
extern template class HashedDictionary<DictionaryKeyType::Simple, /* sparse= */ true>;
extern template class HashedDictionary<DictionaryKeyType::Complex, /* sparse= */ true>;


template <DictionaryKeyType dictionary_key_type, bool sparse>
HashedDictionary<dictionary_key_type, sparse>::HashedDictionary(
    const StorageID & dict_id_,
    const DictionaryStructure & dict_struct_,
    DictionarySourcePtr source_ptr_,
    const HashedDictionaryConfiguration & configuration_,
    BlockPtr update_field_loaded_block_)
    : IDictionary(dict_id_)
    , log(getLogger("HashedDictionary"))
    , dict_struct(dict_struct_)
    , source_ptr(std::move(source_ptr_))
    , configuration(configuration_)
    , update_field_loaded_block(std::move(update_field_loaded_block_))
{
    createAttributes();
    loadData();
    buildHierarchyParentToChildIndexIfNeeded();
    calculateBytesAllocated();
}

template <DictionaryKeyType dictionary_key_type, bool sparse>
HashedDictionary<dictionary_key_type, sparse>::~HashedDictionary()
{
    /// Do a regular sequential destroy in case of non sharded dictionary
    ///
    /// Note, that even in non-sharded dictionaries you can have multiple hash
    /// tables, since each attribute is stored in a separate hash table.
    if (!sharded())
        return;

    size_t shards = std::max<size_t>(configuration.shards, 1);
    ThreadPool pool(CurrentMetrics::HashedDictionaryThreads, CurrentMetrics::HashedDictionaryThreadsActive, CurrentMetrics::HashedDictionaryThreadsScheduled, shards);

    size_t hash_tables_count = 0;
    auto schedule_destroy = [&hash_tables_count, &pool](auto & container)
    {
        if (container.empty())
            return;

        if (!pool.trySchedule(attachedJob(ThreadName::HASHED_DICT_DTOR, [&container]
            {
                /// Do not account memory that was occupied by the dictionaries for the query/user context.
                ServerOwnedMemoryScope memory_blocker;

                clearContainer(container);
            })))
        {
            ServerOwnedMemoryScope memory_blocker;
            clearContainer(container);
        }

        ++hash_tables_count;
    };

    if (attributes.empty())
    {
        for (size_t shard = 0; shard < shards; ++shard)
        {
            schedule_destroy(no_attributes_containers[shard]);
        }
    }
    else
    {
        for (size_t attribute_index = 0; attribute_index < attributes.size(); ++attribute_index)
        {
            getAttributeContainers(attribute_index, [&](auto & containers)
            {
                for (size_t shard = 0; shard < shards; ++shard)
                {
                    schedule_destroy(containers[shard]);
                }
            });
        }
    }

    String dictionary_name = getFullName();
    LOG_TRACE(log, "Destroying {} non empty hash tables for dictionary {} (using {} threads) ", hash_tables_count, dictionary_name, pool.getMaxThreads());
    pool.wait();
    LOG_TRACE(log, "Hash tables for dictionary {} destroyed", dictionary_name);
}

template <DictionaryKeyType dictionary_key_type, bool sparse>
ColumnPtr HashedDictionary<dictionary_key_type, sparse>::getColumn(
    const std::string & attribute_name,
    const DataTypePtr & attribute_type,
    const Columns & key_columns,
    const DataTypes & key_types,
    DefaultOrFilter default_or_filter) const
{
    bool is_short_circuit = std::holds_alternative<RefFilter>(default_or_filter);
    chassert(is_short_circuit || std::holds_alternative<RefDefault>(default_or_filter));

    if (dictionary_key_type == DictionaryKeyType::Complex)
        dict_struct.validateKeyTypes(key_types);

    ColumnPtr result;

    DictionaryKeysArenaHolder<dictionary_key_type> arena_holder;
    DictionaryKeysExtractor<dictionary_key_type> extractor(key_columns, arena_holder.getComplexKeyArena());

    const size_t size = extractor.getKeysSize();

    const auto & dictionary_attribute = dict_struct.getAttribute(attribute_name, attribute_type);
    const size_t attribute_index = dict_struct.attribute_name_to_index.find(attribute_name)->second;
    auto & attribute = attributes[attribute_index];

    bool is_attribute_nullable = attribute.is_nullable_sets.has_value();

    ColumnUInt8::MutablePtr col_null_map_to;
    UInt8 * null_map = nullptr;
    if (is_attribute_nullable)
    {
        col_null_map_to = ColumnUInt8::create(size, false);
        null_map = col_null_map_to->getData().data();
    }

    auto type_call = [&](const auto & dictionary_attribute_type)
    {
        using Type = std::decay_t<decltype(dictionary_attribute_type)>;
        using AttributeType = typename Type::AttributeType;
        using ValueType = DictionaryValueType<AttributeType>;
        using ColumnProvider = DictionaryAttributeColumnProvider<AttributeType>;

        auto column = ColumnProvider::getColumn(dictionary_attribute, size);

        if (is_short_circuit)
        {
            IColumn::Filter & default_mask = std::get<RefFilter>(default_or_filter).get();

            if constexpr (is_column_attribute_value<ValueType>)
            {
                auto * out = column.get();
                if (is_attribute_nullable)
                {
                    getItemsShortCircuitImpl<ValueType, true>(
                        attribute,
                        extractor,
                        [out, null_map](size_t row, const ColumnAttributeValue<ValueType> & value)
                        {
                            null_map[row] = false;
                            value.insertInto(*out);
                        },
                        [out, null_map](size_t row)
                        {
                            null_map[row] = true;
                            out->insertDefault();
                        },
                        default_mask);
                }
                else
                    getItemsShortCircuitImpl<ValueType, false>(
                        attribute,
                        extractor,
                        [out](const size_t, const ColumnAttributeValue<ValueType> & value) { value.insertInto(*out); },
                        [out](size_t) { out->insertDefault(); },
                        default_mask);
            }
            else if constexpr (std::is_same_v<ValueType, std::string_view>)
            {
                auto * out = column.get();

                if (is_attribute_nullable)
                {
                    getItemsShortCircuitImpl<ValueType, true>(
                        attribute,
                        extractor,
                        [out, null_map](size_t row, std::string_view value)
                        {
                            null_map[row] = false;
                            out->insertData(value.data(), value.size());
                        },
                        [out, null_map](size_t row)
                        {
                            null_map[row] = true;
                            out->insertDefault();
                        },
                        default_mask);
                }
                else
                    getItemsShortCircuitImpl<ValueType, false>(
                        attribute,
                        extractor,
                        [out](size_t, std::string_view value) { out->insertData(value.data(), value.size()); },
                        [out](size_t) { out->insertDefault(); },
                        default_mask);
            }
            else
            {
                auto * out = column->getData().data();

                if (is_attribute_nullable)
                    getItemsShortCircuitImpl<ValueType, true>(
                        attribute,
                        extractor,
                        [out, null_map](size_t row, const auto value)
                        {
                            null_map[row] = false;
                            out[row] = value;
                        },
                        [null_map](size_t row) { null_map[row] = true; },
                        default_mask);
                else
                    getItemsShortCircuitImpl<ValueType, false>(
                        attribute, extractor, [out](size_t row, const auto value) { out[row] = value; }, [](size_t) {}, default_mask);
            }
        }
        else
        {
            const ColumnPtr & default_values_column = std::get<RefDefault>(default_or_filter).get();

            DictionaryDefaultValueExtractor<AttributeType> default_value_extractor(
                dictionary_attribute.null_value, default_values_column);

            if constexpr (is_column_attribute_value<ValueType>)
            {
                auto * out = column.get();
                if (is_attribute_nullable)
                    getItemsImpl<ValueType, true>(
                        attribute,
                        extractor,
                        [out, null_map](size_t row, const ColumnAttributeValue<ValueType> & value, bool is_null)
                        {
                            null_map[row] = is_null;
                            value.insertInto(*out);
                        },
                        default_value_extractor);
                else
                    getItemsImpl<ValueType, false>(
                        attribute,
                        extractor,
                        [out](const size_t, const ColumnAttributeValue<ValueType> & value, bool) { value.insertInto(*out); },
                        default_value_extractor);
            }
            else if constexpr (std::is_same_v<ValueType, std::string_view>)
            {
                auto * out = column.get();

                if (is_attribute_nullable)
                    getItemsImpl<ValueType, true>(
                        attribute,
                        extractor,
                        [out, null_map](size_t row, std::string_view value, bool is_null)
                        {
                            null_map[row] = is_null;
                            out->insertData(value.data(), value.size());
                        },
                        default_value_extractor);
                else
                    getItemsImpl<ValueType, false>(
                        attribute,
                        extractor,
                        [out](size_t, std::string_view value, bool) { out->insertData(value.data(), value.size()); },
                        default_value_extractor);
            }
            else
            {
                auto * out = column->getData().data();

                if (is_attribute_nullable)
                    getItemsImpl<ValueType, true>(
                        attribute,
                        extractor,
                        [out, null_map](size_t row, const auto value, bool is_null)
                        {
                            null_map[row] = is_null;
                            out[row] = value;
                        },
                        default_value_extractor);
                else
                    getItemsImpl<ValueType, false>(
                        attribute,
                        extractor,
                        [out](size_t row, const auto value, bool) { out[row] = value; },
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

template <DictionaryKeyType dictionary_key_type, bool sparse>
ColumnUInt8::Ptr HashedDictionary<dictionary_key_type, sparse>::hasKeys(const Columns & key_columns, const DataTypes & key_types) const
{
    if (dictionary_key_type == DictionaryKeyType::Complex)
        dict_struct.validateKeyTypes(key_types);

    DictionaryKeysArenaHolder<dictionary_key_type> arena_holder;
    DictionaryKeysExtractor<dictionary_key_type> extractor(key_columns, arena_holder.getComplexKeyArena());

    size_t keys_size = extractor.getKeysSize();

    auto result = ColumnUInt8::create(keys_size, false);
    auto & out = result->getData();

    size_t keys_found = 0;

    if (unlikely(attributes.empty()))
    {
        auto has_keys = [&]<bool sharded_>()
        {
            if constexpr (dictionary_key_type == DictionaryKeyType::Complex && !sparse)
            {
                /// Not through `forEachKey`: in that shape clang tests a probed cell's key size before its saved hash.
                for (size_t requested_key_index = 0; requested_key_index < keys_size; ++requested_key_index)
                {
                    auto key = extractor.extractCurrentKey();
                    const auto & container = no_attributes_containers[getShard<sharded_>(key)];
                    out[requested_key_index] = container.find(key) != container.end();
                    keys_found += out[requested_key_index];
                    extractor.rollbackCurrentKey();
                }
            }
            else
            {
                /// See the comment on the loop below.
                UInt8 * __restrict out_data = out.data();
                const auto * __restrict containers_data = no_attributes_containers.data();
                size_t found = 0;

                extractor.forEachKey([&](size_t requested_key_index, auto key)
                {
                    const auto & container = containers_data[getShard<sharded_>(key)];
                    UInt8 has = container.find(key) != container.end();
                    out_data[requested_key_index] = has;
                    found += has;
                });

                keys_found += found;
            }
        };

        if (sharded())
            has_keys.template operator()<true>();
        else
            has_keys.template operator()<false>();

        query_count.fetch_add(keys_size, std::memory_order_relaxed);
        found_count.fetch_add(keys_found, std::memory_order_relaxed);
        return result;
    }

    const auto & attribute = attributes.front();
    bool is_attribute_nullable = attribute.is_nullable_sets.has_value();

    getAttributeContainers(0 /*attribute_index*/, [&](const auto & containers)
    {
        auto has_keys = [&]<bool sharded_>()
        {
            if constexpr (dictionary_key_type == DictionaryKeyType::Complex && !sparse)
            {
                /// Not through `forEachKey`: in that shape clang tests a probed cell's key size before its saved hash.
                for (size_t requested_key_index = 0; requested_key_index < keys_size; ++requested_key_index)
                {
                    auto key = extractor.extractCurrentKey();
                    auto shard = getShard<sharded_>(key);
                    const auto & container = containers[shard];
                    out[requested_key_index] = container.find(key) != container.end();
                    if (is_attribute_nullable && !out[requested_key_index])
                        out[requested_key_index] = (*attribute.is_nullable_sets)[shard].find(key) != nullptr;
                    keys_found += out[requested_key_index];
                    extractor.rollbackCurrentKey();
                }
            }
            else
            {
                /// The loop is memory-bound, one random access into the hash table per key, so its throughput
                /// is set by how many keys the out-of-order window keeps in flight, that is by the number of
                /// instructions between two lookups. Everything captured by reference lives behind pointers,
                /// and the compiler does not always prove that the stores into `out` and the key counters do
                /// not clobber them: clang-23 with libc++ 23 reloads the key column, its data pointer and the
                /// container vector, with their bounds checks, for every key (`hashed_dictionary_load_factor`,
                /// +16% on AArch64). Hoist them by hand and read the keys through one pointer.
                UInt8 * __restrict out_data = out.data();
                const auto * __restrict containers_data = containers.data();
                const auto * __restrict nullable_sets_data = is_attribute_nullable ? attribute.is_nullable_sets->data() : nullptr;
                size_t found = 0;

                extractor.forEachKey([&](size_t requested_key_index, auto key)
                {
                    auto shard = getShard<sharded_>(key);
                    const auto & container = containers_data[shard];

                    UInt8 has = container.find(key) != container.end();
                    if (nullable_sets_data && !has)
                        has = nullable_sets_data[shard].find(key) != nullptr;

                    out_data[requested_key_index] = has;
                    found += has;
                });

                keys_found += found;
            }
        };

        if (sharded())
            has_keys.template operator()<true>();
        else
            has_keys.template operator()<false>();
    });

    query_count.fetch_add(keys_size, std::memory_order_relaxed);
    found_count.fetch_add(keys_found, std::memory_order_relaxed);

    return result;
}

template <DictionaryKeyType dictionary_key_type, bool sparse>
ColumnPtr HashedDictionary<dictionary_key_type, sparse>::getHierarchy(ColumnPtr key_column [[maybe_unused]], const DataTypePtr &) const
{
    if constexpr (dictionary_key_type == DictionaryKeyType::Simple)
    {
        PaddedPODArray<UInt64> keys_backup_storage;
        const auto & keys = getColumnVectorData(this, key_column, keys_backup_storage);

        size_t hierarchical_attribute_index = *dict_struct.hierarchical_attribute_index;

        const auto & dictionary_attribute = dict_struct.attributes[hierarchical_attribute_index];
        const auto & hierarchical_attribute = attributes[hierarchical_attribute_index];

        std::optional<UInt64> null_value;

        if (!dictionary_attribute.null_value.isNull())
            null_value = dictionary_attribute.null_value.safeGet<UInt64>();

        const CollectionsHolder<UInt64> & child_key_to_parent_key_maps = std::get<CollectionsHolder<UInt64>>(hierarchical_attribute.containers);

        size_t keys_found = 0;

        auto get_hierarchy = [&]<bool sharded_>()
        {
            auto is_key_valid_func = [&](auto & hierarchy_key)
            {
                auto shard = getShard<sharded_>(hierarchy_key);

                if (unlikely(hierarchical_attribute.is_nullable_sets) && (*hierarchical_attribute.is_nullable_sets)[shard].find(hierarchy_key))
                    return true;

                const auto & map = child_key_to_parent_key_maps[shard];
                return map.find(hierarchy_key) != map.end();
            };

            auto get_parent_func = [&](auto & hierarchy_key)
            {
                std::optional<UInt64> result;

                const auto & map = child_key_to_parent_key_maps[getShard<sharded_>(hierarchy_key)];
                auto it = map.find(hierarchy_key);
                if (it == map.end())
                    return result;

                UInt64 parent_key = getValueFromCell(it);
                if (null_value && *null_value == parent_key)
                    return result;

                result = parent_key;
                keys_found += 1;

                return result;
            };

            return getKeysHierarchyArray(keys, is_key_valid_func, get_parent_func);
        };

        auto dictionary_hierarchy_array
            = sharded() ? get_hierarchy.template operator()<true>() : get_hierarchy.template operator()<false>();

        query_count.fetch_add(keys.size(), std::memory_order_relaxed);
        found_count.fetch_add(keys_found, std::memory_order_relaxed);

        return dictionary_hierarchy_array;
    }
    else
    {
        return nullptr;
    }
}

template <DictionaryKeyType dictionary_key_type, bool sparse>
ColumnUInt8::Ptr HashedDictionary<dictionary_key_type, sparse>::isInHierarchy(
    ColumnPtr key_column [[maybe_unused]],
    ColumnPtr in_key_column [[maybe_unused]],
    const DataTypePtr &) const
{
    if constexpr (dictionary_key_type == DictionaryKeyType::Simple)
    {
        if (key_column->isNullable())
            key_column = assert_cast<const ColumnNullable *>(key_column.get())->getNestedColumnPtr();

        PaddedPODArray<UInt64> keys_backup_storage;
        const auto & keys = getColumnVectorData(this, key_column, keys_backup_storage);

        PaddedPODArray<UInt64> keys_in_backup_storage;
        const auto & keys_in = getColumnVectorData(this, in_key_column, keys_in_backup_storage);

        size_t hierarchical_attribute_index = *dict_struct.hierarchical_attribute_index;

        const auto & dictionary_attribute = dict_struct.attributes[hierarchical_attribute_index];
        auto & hierarchical_attribute = attributes[hierarchical_attribute_index];

        std::optional<UInt64> null_value;

        if (!dictionary_attribute.null_value.isNull())
            null_value = dictionary_attribute.null_value.safeGet<UInt64>();

        const CollectionsHolder<UInt64> & child_key_to_parent_key_maps = std::get<CollectionsHolder<UInt64>>(hierarchical_attribute.containers);

        size_t keys_found = 0;

        auto is_in_hierarchy = [&]<bool sharded_>()
        {
            auto is_key_valid_func = [&](auto & hierarchy_key)
            {
                auto shard = getShard<sharded_>(hierarchy_key);

                if (unlikely(hierarchical_attribute.is_nullable_sets) && (*hierarchical_attribute.is_nullable_sets)[shard].find(hierarchy_key))
                    return true;

                const auto & map = child_key_to_parent_key_maps[shard];
                return map.find(hierarchy_key) != map.end();
            };

            auto get_parent_key_func = [&](auto & hierarchy_key)
            {
                std::optional<UInt64> result;

                const auto & map = child_key_to_parent_key_maps[getShard<sharded_>(hierarchy_key)];
                auto it = map.find(hierarchy_key);
                if (it == map.end())
                    return result;

                UInt64 parent_key = getValueFromCell(it);
                if (null_value && *null_value == parent_key)
                    return result;

                result = parent_key;
                keys_found += 1;

                return result;
            };

            return getKeysIsInHierarchyColumn(keys, keys_in, is_key_valid_func, get_parent_key_func);
        };

        auto result = sharded() ? is_in_hierarchy.template operator()<true>() : is_in_hierarchy.template operator()<false>();

        query_count.fetch_add(keys.size(), std::memory_order_relaxed);
        found_count.fetch_add(keys_found, std::memory_order_relaxed);

        return result;
    }
    else
        return nullptr;
}

template <DictionaryKeyType dictionary_key_type, bool sparse>
DictionaryHierarchyParentToChildIndexPtr HashedDictionary<dictionary_key_type, sparse>::getHierarchicalIndex() const
{
    if constexpr (dictionary_key_type == DictionaryKeyType::Simple)
    {
        if (hierarchical_index)
            return hierarchical_index;

        size_t hierarchical_attribute_index = *dict_struct.hierarchical_attribute_index;
        const auto & hierarchical_attribute = attributes[hierarchical_attribute_index];
        const CollectionsHolder<UInt64> & child_key_to_parent_key_maps = std::get<CollectionsHolder<UInt64>>(hierarchical_attribute.containers);

        size_t size = 0;
        for (const auto & map : child_key_to_parent_key_maps)
            size += map.size();

        DictionaryHierarchicalParentToChildIndex::ParentToChildIndex parent_to_child;
        parent_to_child.reserve(size);

        for (const auto & map : child_key_to_parent_key_maps)
        {
            for (const auto & [child_key, parent_key] : map)
            {
                parent_to_child[parent_key].emplace_back(child_key);
            }
        }

        return std::make_shared<DictionaryHierarchicalParentToChildIndex>(parent_to_child);
    }
    else
    {
        return nullptr;
    }
}

template <DictionaryKeyType dictionary_key_type, bool sparse>
ColumnPtr HashedDictionary<dictionary_key_type, sparse>::getDescendants(
    ColumnPtr key_column [[maybe_unused]],
    const DataTypePtr &,
    size_t level [[maybe_unused]],
    DictionaryHierarchicalParentToChildIndexPtr parent_to_child_index [[maybe_unused]]) const
{
    if constexpr (dictionary_key_type == DictionaryKeyType::Simple)
    {
        PaddedPODArray<UInt64> keys_backup;
        const auto & keys = getColumnVectorData(this, key_column, keys_backup);

        size_t keys_found = 0;
        auto result = getKeysDescendantsArray(keys, *parent_to_child_index, level, keys_found);

        query_count.fetch_add(keys.size(), std::memory_order_relaxed);
        found_count.fetch_add(keys_found, std::memory_order_relaxed);

        return result;
    }
    else
    {
        return nullptr;
    }
}

template <DictionaryKeyType dictionary_key_type, bool sparse>
void HashedDictionary<dictionary_key_type, sparse>::createAttributes()
{
    const auto size = dict_struct.attributes.size();
    attributes.reserve(size);

    HashTableGrowerWithPrecalculationAndMaxLoadFactor grower(configuration.max_load_factor);
    String dictionary_name = getFullName();

    for (const auto & dictionary_attribute : dict_struct.attributes)
    {
        auto & attribute = attributes.emplace_back();
        attribute.type = dictionary_attribute.underlying_type;
        if (dictionary_attribute.is_nullable)
            attribute.is_nullable_sets.emplace(configuration.shards);

        bool is_builtin_hash_table = false;

        /// Only what depends on the type of the attribute is done here, the rest is the same for all types.
        auto type_call = [&, this](const auto & dictionary_attribute_type)
        {
            using Type = std::decay_t<decltype(dictionary_attribute_type)>;
            using AttributeType = typename Type::AttributeType;
            using ValueType = DictionaryValueType<AttributeType>;

            createContainers(attribute.containers.template emplace<CollectionsHolder<ValueType>>(), grower);
            is_builtin_hash_table = IsBuiltinHashTable<typename CollectionsHolder<ValueType>::value_type>;

            if constexpr (is_column_attribute_value<ValueType>)
            {
                auto & shards = attribute.column_values.template emplace<ColumnAttributeShards<ValueType>>();
                shards.reserve(configuration.shards);
                for (size_t i = 0; i < configuration.shards; ++i)
                    shards.emplace_back(dictionary_attribute);
            }
        };

        callOnDictionaryAttributeType(dictionary_attribute.underlying_type, type_call);

        if (is_builtin_hash_table)
            LOG_TRACE(log, "Using builtin hash table for {} attribute of {}", dictionary_attribute.name, dictionary_name);
        else
            LOG_TRACE(log, "Using sparsehash for {} attribute of {}", dictionary_attribute.name, dictionary_name);
    }

    if (unlikely(attributes.size()) == 0)
    {
        no_attributes_containers.reserve(configuration.shards);
        for (size_t i = 0; i < configuration.shards; ++i)
            no_attributes_containers.emplace_back(grower);
    }

    string_arenas.resize(configuration.shards);
    for (auto & arena : string_arenas)
        arena = std::make_unique<Arena>();
}

template <DictionaryKeyType dictionary_key_type, bool sparse>
template <typename Collections>
void HashedDictionary<dictionary_key_type, sparse>::createContainers(
    Collections & collections, const HashTableGrowerWithPrecalculationAndMaxLoadFactor<> & grower)
{
    if constexpr (IsBuiltinHashTable<typename Collections::value_type>)
    {
        collections.reserve(configuration.shards);
        for (size_t i = 0; i < configuration.shards; ++i)
            collections.emplace_back(grower);
    }
    else
    {
        collections.resize(configuration.shards);
        for (auto & container : collections)
            container.max_load_factor(configuration.max_load_factor);
    }
}

template <DictionaryKeyType dictionary_key_type, bool sparse>
void HashedDictionary<dictionary_key_type, sparse>::updateData()
{
    /// NOTE: updateData() does not preallocation since it may increase memory usage.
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
        update_field_loaded_block = std::make_shared<Block>(mergeBlockWithPipe<dictionary_key_type>(
            dict_struct.getKeysSize(),
            *update_field_loaded_block,
            std::move(io)));
    }

    if (update_field_loaded_block)
    {
        resize(update_field_loaded_block->rows());
        DictionaryKeysArenaHolder<dictionary_key_type> arena_holder;
        blockToAttributes(*update_field_loaded_block.get(), arena_holder, /* shard= */ 0);
    }
}

template <DictionaryKeyType dictionary_key_type, bool sparse>
void HashedDictionary<dictionary_key_type, sparse>::blockToAttributes(const Block & block, DictionaryKeysArenaHolder<dictionary_key_type> & arena_holder, UInt64 shard)
{
    size_t skip_keys_size_offset = dict_struct.getKeysSize();
    size_t new_element_count = 0;

    Columns key_columns;
    key_columns.reserve(skip_keys_size_offset);

    /// Split into keys columns and attribute columns
    for (size_t i = 0; i < skip_keys_size_offset; ++i)
        key_columns.emplace_back(block.safeGetByPosition(i).column);

    DictionaryKeysExtractor<dictionary_key_type> keys_extractor(key_columns, arena_holder.getComplexKeyArena());
    const size_t keys_size = keys_extractor.getKeysSize();

    Field column_value_to_insert;

    size_t attributes_size = attributes.size();

    if (unlikely(attributes_size == 0))
    {
        auto & container = no_attributes_containers[shard];

        for (size_t key_index = 0; key_index < keys_size; ++key_index)
        {
            auto key = keys_extractor.extractCurrentKey();

            /// A key that the source returns more than once is one element, as in a dictionary with attributes,
            /// and it is copied to the arena only when it is inserted.
            typename std::remove_reference_t<decltype(container)>::LookupResult it;
            bool inserted = false;

            if constexpr (std::is_same_v<KeyType, std::string_view>)
                container.emplace(ArenaKeyHolder{key, *string_arenas[shard]}, it, inserted);
            else
                container.emplace(key, it, inserted);

            new_element_count += inserted;
            keys_extractor.rollbackCurrentKey();
        }

        element_count += new_element_count;
        return;
    }

    for (size_t attribute_index = 0; attribute_index < attributes_size; ++attribute_index)
    {
        const IColumn & attribute_column = *block.safeGetByPosition(skip_keys_size_offset + attribute_index).column;
        auto & attribute = attributes[attribute_index];

        /// The values are read from the data of the column when it has the type of the attribute (`ColumnDataSource`),
        /// and through `Field` otherwise (`FieldSource`).
        const IColumn * values_column = &attribute_column;
        const UInt8 * null_map = nullptr;

        if (attribute.is_nullable_sets.has_value())
        {
            if (const auto * nullable_column = checkAndGetColumn<ColumnNullable>(&attribute_column))
            {
                values_column = &nullable_column->getNestedColumn();
                null_map = nullable_column->getNullMapData().data();
            }
        }

        /// Only what depends on the type of the attribute is done here: the loops over the rows are in `insertRows`,
        /// which exists once per type of the hash maps, and there are fewer of these, see `StoredType`.
        auto type_call = [&](const auto & dictionary_attribute_type)
        {
            using Type = std::decay_t<decltype(dictionary_attribute_type)>;
            using AttributeType = typename Type::AttributeType;
            using ValueType = DictionaryValueType<AttributeType>;
            using Stored = StoredType<ValueType>;

            auto & container = std::get<CollectionsHolder<ValueType>>(attribute.containers)[shard];

            if constexpr (is_column_attribute_value<ValueType>)
            {
                /// The value is added to the column of the shard, and the hash map gets the number of its row.
                auto & values = std::get<ColumnAttributeShards<ValueType>>(attribute.column_values)[shard];

                new_element_count = insertRows(container, attribute, shard, keys_extractor, FieldSource<Stored>{
                    attribute_column,
                    column_value_to_insert,
                    [](const Field & value, void * context) -> Stored
                    {
                        auto & values_of_shard = *static_cast<ColumnAttributeContainer<ValueType> *>(context);
                        Stored row = values_of_shard.size();
                        values_of_shard.insert(value);
                        return row;
                    },
                    &values});
            }
            else if constexpr (std::is_same_v<ValueType, std::string_view>)
            {
                Arena & arena = *string_arenas[shard];

                if (const auto * typed_column = typeid_cast<const ColumnString *>(values_column))
                    new_element_count = insertRows(
                        container, attribute, shard, keys_extractor, ColumnStringSource{*typed_column, null_map, arena});
                else
                    new_element_count = insertRows(container, attribute, shard, keys_extractor, FieldSource<Stored>{
                        attribute_column,
                        column_value_to_insert,
                        [](const Field & value, void * context) -> Stored
                        {
                            return copyStringInArena(*static_cast<Arena *>(context), value.safeGet<String>());
                        },
                        &arena});
            }
            else
            {
                if (const auto * typed_column = typeid_cast<const ColumnVectorOrDecimal<ValueType> *>(values_column))
                    new_element_count = insertRows(container, attribute, shard, keys_extractor, ColumnDataSource<Stored>{
                        reinterpret_cast<const char *>(typed_column->getData().data()), null_map});
                else
                    new_element_count = insertRows(container, attribute, shard, keys_extractor, FieldSource<Stored>{
                        attribute_column,
                        column_value_to_insert,
                        [](const Field & value, void *) -> Stored
                        {
                            return toStored<ValueType>(static_cast<ValueType>(value.safeGet<ValueType>()));
                        },
                        nullptr});
            }
        };

        /// Number of elements should not take into account multiple attributes: it is the one of the last attribute.
        callOnDictionaryAttributeType(attribute.type, type_call);

        keys_extractor.reset();
    }

    element_count += new_element_count;
}

template <DictionaryKeyType dictionary_key_type, bool sparse>
template <typename Container, typename Source>
size_t HashedDictionary<dictionary_key_type, sparse>::insertRows(
    Container & container,
    Attribute & attribute,
    UInt64 shard,
    DictionaryKeysExtractor<dictionary_key_type> & keys_extractor,
    Source source)
{
    const size_t keys_size = keys_extractor.getKeysSize();
    NullableSet * nullable_set = attribute.is_nullable_sets.has_value() ? &(*attribute.is_nullable_sets)[shard] : nullptr;
    size_t new_element_count = 0;

    for (size_t key_index = 0; key_index < keys_size; ++key_index)
    {
        auto key = keys_extractor.extractCurrentKey();

        if constexpr (IsBuiltinHashTable<Container>)
        {
            /// The hash map and the set of the keys with NULL values have the same hash function,
            /// so the hash of the key is calculated once, and not for every lookup and insertion.
            /// The loop is memory-bound, and the fewer instructions it has per row, the more rows the CPU has in flight.
            const size_t hash = container.hash(key);

            if (container.find(key, hash) != nullptr || (nullable_set && nullable_set->find(key, hash) != nullptr))
            {
                keys_extractor.rollbackCurrentKey();
                continue;
            }

            if constexpr (std::is_same_v<KeyType, std::string_view>)
                key = copyStringInArena(*string_arenas[shard], key);

            if (nullable_set && source.isNull(key_index))
            {
                typename NullableSet::LookupResult it;
                bool inserted = false;
                nullable_set->emplace(key, it, inserted, hash);
            }
            else
            {
                typename Container::value_type value{key, source.get(key_index)};
                typename Container::LookupResult it;
                bool inserted = false;
                container.emplace(key, it, inserted, hash);
                if (inserted)
                    it->setMapped(value);
            }
        }
        else
        {
            if (container.find(key) != container.end() || (nullable_set && nullable_set->find(key) != nullptr))
            {
                keys_extractor.rollbackCurrentKey();
                continue;
            }

            if constexpr (std::is_same_v<KeyType, std::string_view>)
                key = copyStringInArena(*string_arenas[shard], key);

            if (nullable_set && source.isNull(key_index))
                nullable_set->insert(key);
            else
                container.insert({key, source.get(key_index)});
        }

        ++new_element_count;
        keys_extractor.rollbackCurrentKey();
    }

    return new_element_count;
}

template <DictionaryKeyType dictionary_key_type, bool sparse>
void HashedDictionary<dictionary_key_type, sparse>::resize(size_t added_rows)
{
    if (unlikely(!added_rows))
        return;

    /// In multi shards configuration it is pointless.
    if (sharded())
        return;

    size_t attributes_size = attributes.size();

    if (unlikely(attributes_size == 0))
    {
        size_t reserve_size = added_rows + no_attributes_containers.front().size();
        resizeContainer(no_attributes_containers.front(), reserve_size);
        return;
    }

    for (size_t attribute_index = 0; attribute_index < attributes_size; ++attribute_index)
    {
        getAttributeContainers(attribute_index, [added_rows](auto & containers)
        {
            auto & container = containers.front();
            size_t reserve_size = added_rows + container.size();
            resizeContainer(container, reserve_size);
        });
    }
}

template <DictionaryKeyType dictionary_key_type, bool sparse>
template <typename AttributeType, bool is_nullable, typename ValueSetter, typename DefaultValueExtractor>
void HashedDictionary<dictionary_key_type, sparse>::getItemsImpl(
    const Attribute & attribute,
    DictionaryKeysExtractor<dictionary_key_type> & keys_extractor,
    ValueSetter set_value,
    DefaultValueExtractor & default_value_extractor) const
{
    /// The type of the attribute is checked here and not in the loop over the keys, see the declaration of the loop.
    const auto & collections = std::get<CollectionsHolder<AttributeType>>(attribute.containers);

    if (sharded())
        getItemsImpl<AttributeType, is_nullable, true>(
            attribute, collections, keys_extractor, set_value, default_value_extractor);
    else
        getItemsImpl<AttributeType, is_nullable, false>(
            attribute, collections, keys_extractor, set_value, default_value_extractor);
}

template <DictionaryKeyType dictionary_key_type, bool sparse>
template <typename AttributeType, bool is_nullable, bool sharded_, typename ValueSetter, typename DefaultValueExtractor>
void HashedDictionary<dictionary_key_type, sparse>::getItemsImpl(
    const Attribute & attribute,
    const CollectionsHolder<AttributeType> & collections,
    DictionaryKeysExtractor<dictionary_key_type> & keys_extractor,
    ValueSetter set_value,
    DefaultValueExtractor & default_value_extractor) const
{
    /// `getShard` returns an index below the number of shards, which is the size of both vectors.
    const auto * attribute_containers = collections.data();
    [[maybe_unused]] const auto * nullable_sets = is_nullable ? attribute.is_nullable_sets->data() : nullptr;
    const size_t keys_size = keys_extractor.getKeysSize();

    size_t keys_found = 0;

    for (size_t key_index = 0; key_index < keys_size; ++key_index)
    {
        auto key = keys_extractor.extractCurrentKey();
        auto shard = getShard<sharded_>(key);

        const auto & container = attribute_containers[shard];
        const auto it = container.find(key);

        if (it != container.end())
        {
            set_value(key_index, getCellValue<AttributeType>(attribute, shard, it), false);
            ++keys_found;
        }
        else
        {
            if constexpr (is_nullable)
            {
                bool is_value_nullable = (nullable_sets[shard].find(key) != nullptr) || default_value_extractor.isNullAt(key_index);
                set_value(key_index, default_value_extractor[key_index], is_value_nullable);
            }
            else
            {
                set_value(key_index, default_value_extractor[key_index], false);
            }
        }

        keys_extractor.rollbackCurrentKey();
    }

    query_count.fetch_add(keys_size, std::memory_order_relaxed);
    found_count.fetch_add(keys_found, std::memory_order_relaxed);
}

template <DictionaryKeyType dictionary_key_type, bool sparse>
template <typename AttributeType, bool is_nullable, typename ValueSetter, typename NullAndDefaultSetter>
void HashedDictionary<dictionary_key_type, sparse>::getItemsShortCircuitImpl(
    const Attribute & attribute,
    DictionaryKeysExtractor<dictionary_key_type> & keys_extractor,
    ValueSetter set_value,
    NullAndDefaultSetter set_null_and_default,
    IColumn::Filter & default_mask) const
{
    /// The type of the attribute is checked here and not in the loop over the keys, see the declaration of the loop.
    const auto & collections = std::get<CollectionsHolder<AttributeType>>(attribute.containers);

    if (sharded())
        getItemsShortCircuitImpl<AttributeType, is_nullable, true>(
            attribute, collections, keys_extractor,
            set_value, set_null_and_default, default_mask);
    else
        getItemsShortCircuitImpl<AttributeType, is_nullable, false>(
            attribute, collections, keys_extractor,
            set_value, set_null_and_default, default_mask);
}

template <DictionaryKeyType dictionary_key_type, bool sparse>
template <typename AttributeType, bool is_nullable, bool sharded_, typename ValueSetter, typename NullAndDefaultSetter>
void HashedDictionary<dictionary_key_type, sparse>::getItemsShortCircuitImpl(
    const Attribute & attribute,
    const CollectionsHolder<AttributeType> & collections,
    DictionaryKeysExtractor<dictionary_key_type> & keys_extractor,
    ValueSetter set_value,
    NullAndDefaultSetter set_null_and_default,
    IColumn::Filter & default_mask) const
{
    /// `getShard` returns an index below the number of shards, which is the size of both vectors.
    const auto * attribute_containers = collections.data();
    const auto * nullable_sets = is_nullable ? attribute.is_nullable_sets->data() : nullptr;
    const size_t keys_size = keys_extractor.getKeysSize();
    default_mask.resize(keys_size);
    size_t keys_found = 0;

    for (size_t key_index = 0; key_index < keys_size; ++key_index)
    {
        auto key = keys_extractor.extractCurrentKey();
        auto shard = getShard<sharded_>(key);

        const auto & container = attribute_containers[shard];
        const auto it = container.find(key);

        if (it != container.end())
        {
            set_value(key_index, getCellValue<AttributeType>(attribute, shard, it));
            default_mask[key_index] = 0;

            ++keys_found;
        }
        // Need to consider items in is_nullable_sets as well, see blockToAttributes()
        else if (is_nullable && nullable_sets[shard].find(key) != nullptr)
        {
            set_null_and_default(key_index);
            default_mask[key_index] = 0;

            ++keys_found;
        }
        else
        {
            set_null_and_default(key_index);
            default_mask[key_index] = 1;
        }

        keys_extractor.rollbackCurrentKey();
    }

    query_count.fetch_add(keys_size, std::memory_order_relaxed);
    found_count.fetch_add(keys_found, std::memory_order_relaxed);
}

template <DictionaryKeyType dictionary_key_type, bool sparse>
void HashedDictionary<dictionary_key_type, sparse>::loadData()
{
    if (!source_ptr->hasUpdateField())
    {
        std::optional<DictionaryParallelLoaderType> parallel_loader;
        if (sharded())
            parallel_loader.emplace(*this);

        BlockIO io = source_ptr->loadAll();

        DictionaryKeysArenaHolder<dictionary_key_type> arena_holder;
        io.executeWithCallbacks([&]()
        {
            DictionaryPipelineExecutor executor(io.pipeline, configuration.use_async_executor);
            io.pipeline.setConcurrencyControl(false);

            Block block;
            while (executor.pull(block))
            {
                resize(block.rows());
                if (parallel_loader)
                    parallel_loader->addBlock(block);
                else
                    blockToAttributes(block, arena_holder, /* shard= */ 0);
            }
        });

        if (parallel_loader)
            parallel_loader->finish();
    }
    else
    {
        updateData();
    }

    if (configuration.require_nonempty && 0 == element_count)
        throw Exception(ErrorCodes::DICTIONARY_IS_EMPTY,
            "{}: dictionary source is empty and 'require_nonempty' property is set.",
            getFullName());
}

template <DictionaryKeyType dictionary_key_type, bool sparse>
void HashedDictionary<dictionary_key_type, sparse>::buildHierarchyParentToChildIndexIfNeeded()
{
    if (!dict_struct.hierarchical_attribute_index)
        return;

    if (dict_struct.attributes[*dict_struct.hierarchical_attribute_index].bidirectional)
        hierarchical_index = getHierarchicalIndex();
}

template <DictionaryKeyType dictionary_key_type, bool sparse>
void HashedDictionary<dictionary_key_type, sparse>::calculateBytesAllocated()
{
    size_t attributes_size = attributes.size();
    bytes_allocated += attributes_size * sizeof(attributes.front());

    for (size_t attribute_index = 0; attribute_index < attributes_size; ++attribute_index)
    {
        /// bucket_count should be a sum over all shards (CollectionsHolder),
        /// but it should not be a sum over all attributes, since it is used to
        /// calculate load_factor like this:
        ///
        ///    element_count / bucket_count
        ///
        /// While element_count is a sum over all shards, not over all attributes.
        bucket_count = 0;

        getAttributeContainers(attribute_index, [&](const auto & containers)
        {
            for (const auto & container : containers)
            {
                bytes_allocated += sizeof(container);
                bytes_allocated += getBufferSizeInBytes(container);
                bucket_count += getBufferSizeInCells(container);
            }
        });

        const auto & attribute = attributes[attribute_index];

        std::visit([&](const auto & shards)
        {
            if constexpr (!std::is_same_v<std::decay_t<decltype(shards)>, std::monostate>)
            {
                for (const auto & values : shards)
                    bytes_allocated += values.allocatedBytes();
            }
        }, attribute.column_values);

        bytes_allocated += sizeof(attribute.is_nullable_sets);

        if (attribute.is_nullable_sets.has_value())
        {
            for (auto & is_nullable_set : *attribute.is_nullable_sets)
                bytes_allocated += is_nullable_set.getBufferSizeInBytes();
        }
    }

    if (unlikely(attributes_size == 0))
    {
        for (const auto & container : no_attributes_containers)
        {
            bytes_allocated += sizeof(container);
            bytes_allocated += getBufferSizeInBytes(container);
            bucket_count += getBufferSizeInCells(container);
        }
    }

    if (update_field_loaded_block)
        bytes_allocated += update_field_loaded_block->allocatedBytes();

    if (hierarchical_index)
    {
        hierarchical_index_bytes_allocated = hierarchical_index->getSizeInBytes();
        bytes_allocated += hierarchical_index_bytes_allocated;
    }

    for (const auto & arena : string_arenas)
        bytes_allocated += arena->allocatedBytes();
}

template <DictionaryKeyType dictionary_key_type, bool sparse>
Pipe HashedDictionary<dictionary_key_type, sparse>::read(const Names & column_names, size_t max_block_size, size_t num_streams) const
{
    PaddedPODArray<HashedDictionary::KeyType> keys;

    /// NOTE: could read multiple shards in parallel
    if (!attributes.empty())
    {
        const auto & attribute = attributes.front();

        getAttributeContainers(0 /*attribute_index*/, [&](auto & containers)
        {
            for (const auto & container : containers)
            {
                keys.reserve(container.size());

                for (const auto & [key, _] : container)
                {
                    keys.emplace_back(key);
                }
            }
        });

        if (attribute.is_nullable_sets)
        {
            for (auto & is_nullable_set : *attribute.is_nullable_sets)
            {
                keys.reserve(is_nullable_set.size());

                for (auto & node : is_nullable_set)
                    keys.emplace_back(node.getKey());
            }
        }
    }
    else
    {
        for (const auto & container : no_attributes_containers)
        {
            keys.reserve(keys.size() + container.size());

            for (const auto & key : container)
                keys.emplace_back(getSetKeyFromCell(key));
        }
    }

    ColumnsWithTypeAndName key_columns;

    if constexpr (dictionary_key_type == DictionaryKeyType::Simple)
    {
        auto keys_column = getColumnFromPODArray(std::move(keys));
        key_columns = {ColumnWithTypeAndName(std::move(keys_column), std::make_shared<DataTypeUInt64>(), dict_struct.id->name)};
    }

    std::shared_ptr<const IDictionary> dictionary = shared_from_this();
    auto coordinator = std::make_shared<DictionarySourceCoordinator>(dictionary, column_names, std::move(key_columns), max_block_size);
    if constexpr (dictionary_key_type == DictionaryKeyType::Complex)
        coordinator->setSerializedKeys(std::move(keys));
    auto result = coordinator->read(num_streams);

    return result;
}

template <DictionaryKeyType dictionary_key_type, bool sparse>
template <typename GetContainersFunc>
void HashedDictionary<dictionary_key_type, sparse>::getAttributeContainers(size_t attribute_index, GetContainersFunc && get_containers_func)
{
    chassert(attribute_index < attributes.size());
    std::visit(get_containers_func, attributes[attribute_index].containers);
}

template <DictionaryKeyType dictionary_key_type, bool sparse>
template <typename GetContainersFunc>
void HashedDictionary<dictionary_key_type, sparse>::getAttributeContainers(size_t attribute_index, GetContainersFunc && get_containers_func) const
{
    chassert(attribute_index < attributes.size());
    std::visit(get_containers_func, attributes[attribute_index].containers);
}

}
