#pragma once

#include <atomic>
#include <memory>
#include <variant>
#include <optional>

#include <Core/Block_fwd.h>
#include <Common/HashTable/HashMap.h>
#include <Common/HashTable/HashSet.h>

#include <Dictionaries/DictionaryStructure.h>
#include <Dictionaries/IDictionary.h>
#include <Dictionaries/IDictionarySource.h>
#include <Dictionaries/DictionaryHelpers.h>
#include <Dictionaries/HashedDictionaryParallelLoader.h>

/** This dictionary stores all attributes in arrays.
  * Key is stored in hash table and value is index into attribute array.
  */

namespace DB
{

struct HashedArrayDictionaryStorageConfiguration
{
    const bool require_nonempty;
    const DictionaryLifetime lifetime;
    size_t shards = 1;
    size_t shard_load_queue_backlog = 10000;
    bool use_async_executor = false;
    std::chrono::seconds load_timeout{0};
};

template <DictionaryKeyType dictionary_key_type, bool sharded>
class HashedArrayDictionary final : public IDictionary
{
    using DictionaryParallelLoaderType = HashedDictionaryImpl::HashedDictionaryParallelLoader<dictionary_key_type, HashedArrayDictionary<dictionary_key_type, sharded>>;
    friend class HashedDictionaryImpl::HashedDictionaryParallelLoader<dictionary_key_type, HashedArrayDictionary<dictionary_key_type, sharded>>;

public:
    using KeyType = std::conditional_t<dictionary_key_type == DictionaryKeyType::Simple, UInt64, std::string_view>;

    HashedArrayDictionary(
        const StorageID & dict_id_,
        const DictionaryStructure & dict_struct_,
        DictionarySourcePtr source_ptr_,
        const HashedArrayDictionaryStorageConfiguration & configuration_,
        BlockPtr update_field_loaded_block_ = nullptr);

    std::string getTypeName() const override
    {
        if constexpr (dictionary_key_type == DictionaryKeyType::Simple)
            return "HashedArray";
        else
            return "ComplexHashedArray";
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

    size_t getElementCount() const override { return total_element_count; }

    double getLoadFactor() const override { return static_cast<double>(total_element_count) / static_cast<double>(bucket_count) ; }

    std::shared_ptr<IExternalLoadable> clone() const override
    {
        return std::make_shared<HashedArrayDictionary<dictionary_key_type, sharded>>(getDictionaryID(), dict_struct, source_ptr->clone(), configuration, update_field_loaded_block);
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

    Columns getColumns(
        const Strings & attribute_names,
        const DataTypes & attribute_types,
        const Columns & key_columns,
        const DataTypes & key_types,
        DefaultsOrFilter defaults_or_filter) const override;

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
    using KeyContainerType = std::conditional_t<
        dictionary_key_type == DictionaryKeyType::Simple,
        HashMap<UInt64, size_t>,
        HashMapWithSavedHash<std::string_view, size_t, DefaultHash<std::string_view>>>;

    template <typename Value>
    using AttributeContainerType = std::conditional_t<is_column_attribute_value<Value>, ColumnAttributeContainer<Value>, PaddedPODArray<Value>>;

    template <typename Value>
    using AttributeContainerShardsType = VectorWithMemoryTracking<AttributeContainerType<Value>>;

    struct Attribute final
    {
        std::variant<
            AttributeContainerShardsType<UInt8>,
            AttributeContainerShardsType<UInt16>,
            AttributeContainerShardsType<UInt32>,
            AttributeContainerShardsType<UInt64>,
            AttributeContainerShardsType<UInt128>,
            AttributeContainerShardsType<UInt256>,
            AttributeContainerShardsType<UInt512>,
            AttributeContainerShardsType<Int8>,
            AttributeContainerShardsType<Int16>,
            AttributeContainerShardsType<Int32>,
            AttributeContainerShardsType<Int64>,
            AttributeContainerShardsType<Int128>,
            AttributeContainerShardsType<Int256>,
            AttributeContainerShardsType<Int512>,
            AttributeContainerShardsType<Decimal32>,
            AttributeContainerShardsType<Decimal64>,
            AttributeContainerShardsType<Decimal128>,
            AttributeContainerShardsType<Decimal256>,
            AttributeContainerShardsType<Decimal512>,
            AttributeContainerShardsType<DateTime64>,
            AttributeContainerShardsType<Float32>,
            AttributeContainerShardsType<Float64>,
            AttributeContainerShardsType<UUID>,
            AttributeContainerShardsType<IPv4>,
            AttributeContainerShardsType<IPv6>,
            AttributeContainerShardsType<std::string_view>,
            AttributeContainerShardsType<Array>,
            AttributeContainerShardsType<Map>,
            AttributeContainerShardsType<Object>>
            containers;

        /// One container per shard
        using RowsMask = VectorWithMemoryTracking<bool>;
        std::optional<VectorWithMemoryTracking<RowsMask>> is_index_null;

        AttributeUnderlyingType type{};
    };

    struct KeyAttribute final
    {
        /// One container per shard
        VectorWithMemoryTracking<KeyContainerType> containers;
    };

    void createAttributes();

    void blockToAttributes(const Block & block, DictionaryKeysArenaHolder<dictionary_key_type> & arena_holder, size_t shard);

    void updateData();

    void loadData();

    void buildHierarchyParentToChildIndexIfNeeded();

    void calculateBytesAllocated();

    UInt64 getShard(UInt64 key) const
    {
        if constexpr (!sharded)
            return 0;
        /// NOTE: function here should not match with the DefaultHash<> since
        /// it used for the HashMap/sparse_hash_map.
        return intHashCRC32(key) % configuration.shards;
    }

    UInt64 getShard(std::string_view key) const
    {
        if constexpr (!sharded)
            return 0;
        return StringViewHash()(key) % configuration.shards;
    }

    template <typename KeysProvider>
    ColumnPtr getAttributeColumn(
        const Attribute & attribute,
        const DictionaryAttribute & dictionary_attribute,
        size_t keys_size,
        DefaultOrFilter default_or_filter,
        KeysProvider && keys_object) const;

    /// The loops over the keys take the containers of the attribute, which the caller gets from `Attribute::containers`
    /// by the type of the attribute. Then nothing in a loop depends on the type but the size of the value, so the loops
    /// for the types with values of the same size (such as `Int32`, `UInt32` and `Decimal32`) are the same machine code,
    /// and the linker keeps one copy of it (identical code folding). A check of the type inside the loop function
    /// is enough to make every copy different. `NO_INLINE` keeps the loops out of the callers for the same reason.
    /// The setters are passed by value and capture pointers by value, so that a loop keeps them in registers. If they
    /// referred to the variables of the caller, the loop would read these variables from memory for every key, because
    /// it writes through pointers to `char`, which may point to anything as far as the compiler knows.
    template <typename AttributeType, bool is_nullable, typename ValueSetter, typename DefaultValueExtractor>
    NO_INLINE void getItemsImpl(
        const Attribute & attribute,
        const AttributeContainerShardsType<AttributeType> & containers,
        DictionaryKeysExtractor<dictionary_key_type> & keys_extractor,
        ValueSetter set_value,
        DefaultValueExtractor & default_value_extractor) const;

    template <typename AttributeType, bool is_nullable, typename ValueSetter>
    NO_INLINE void getItemsShortCircuitImpl(
        const Attribute & attribute,
        const AttributeContainerShardsType<AttributeType> & containers,
        DictionaryKeysExtractor<dictionary_key_type> & keys_extractor,
        ValueSetter set_value,
        IColumn::Filter & default_mask) const;

    using KeyIndexToElementIndex = std::conditional_t<sharded, PaddedPODArray<std::pair<ssize_t, UInt8>>, PaddedPODArray<ssize_t>>;

    template <typename AttributeType, bool is_nullable, typename ValueSetter, typename DefaultValueExtractor>
    NO_INLINE void getItemsImpl(
        const Attribute & attribute,
        const AttributeContainerShardsType<AttributeType> & attribute_containers,
        const KeyIndexToElementIndex & key_index_to_element_index,
        ValueSetter set_value,
        DefaultValueExtractor & default_value_extractor) const;

    template <typename AttributeType, bool is_nullable, typename ValueSetter>
    NO_INLINE void getItemsShortCircuitImpl(
        const Attribute & attribute,
        const AttributeContainerShardsType<AttributeType> & attribute_containers,
        const KeyIndexToElementIndex & key_index_to_element_index,
        ValueSetter set_value,
        IColumn::Filter & default_mask [[maybe_unused]]) const;

    template <typename GetContainerFunc>
    void getAttributeContainer(size_t attribute_index, GetContainerFunc && get_container_func);

    template <typename GetContainerFunc>
    void getAttributeContainer(size_t attribute_index, GetContainerFunc && get_container_func) const;

    void resize(size_t total_rows);

    LoggerPtr log;

    const DictionaryStructure dict_struct;
    const DictionarySourcePtr source_ptr;
    const HashedArrayDictionaryStorageConfiguration configuration;

    VectorWithMemoryTracking<Attribute> attributes;

    KeyAttribute key_attribute;

    size_t bytes_allocated = 0;
    size_t hierarchical_index_bytes_allocated = 0;
    std::atomic<size_t> total_element_count = 0;
    VectorWithMemoryTracking<size_t> element_counts;
    size_t bucket_count = 0;
    mutable std::atomic<size_t> query_count{0};
    mutable std::atomic<size_t> found_count{0};

    BlockPtr update_field_loaded_block;
    VectorWithMemoryTracking<std::unique_ptr<Arena>> string_arenas;
    DictionaryHierarchicalParentToChildIndexPtr hierarchical_index;
};

extern template class HashedArrayDictionary<DictionaryKeyType::Simple, false>;
extern template class HashedArrayDictionary<DictionaryKeyType::Simple, true>;
extern template class HashedArrayDictionary<DictionaryKeyType::Complex, false>;
extern template class HashedArrayDictionary<DictionaryKeyType::Complex, true>;

}
