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

    [[nodiscard]] bool hasKeyPresenceInDefaultMask() const override { return true; }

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
        return intHashCRC32(StringViewHash()(key)) % configuration.shards;
    }

    /// For every key, the index of its element in the containers of the attributes, or -1 if the dictionary does not
    /// have the key, and the shard of the element if the dictionary has shards.
    struct KeyIndexToElementIndex
    {
        PaddedPODArray<ssize_t> element_indexes;
        PaddedPODArray<UInt32> shards;
    };

    /// How the values of an attribute are stored, without the type of the attribute: the code of the lookups
    /// depends on the size of the values only.
    struct AttributeValues
    {
        /// The values of a fixed size, and the strings as `std::string_view` to the arena of the dictionary:
        /// the arrays of the shards.
        PODArrayWithStackMemory<const char *, 64> data_of_shards;
        size_t value_size = 0;
        bool is_string = false;

        /// `Array`, `Map` and `Object`: the columns of the shards, an element is a row.
        PODArrayWithStackMemory<const IColumn *, 64> columns_of_shards;

        [[nodiscard]] bool inColumns() const { return !columns_of_shards.empty(); }
    };

    static void getAttributeValues(const Attribute & attribute, AttributeValues & res);

    /// The lookup of one attribute whose values are in arrays, `getColumn`: one loop over the keys finds the element
    /// of a key in the hash table of the keys and copies its value to `values`. It writes zero bytes for the keys that
    /// have no value, and for them it also writes the states, see `DictionaryLookupState`; the states of the keys
    /// with values stay as they are, zeros. Returns the number of the keys with values, and adds the number of the keys
    /// with NULL to `null_keys`.
    ///
    /// The loop depends on the size of the values and on nothing else, like the loop of `HashedDictionary`.
    size_t findValues(
        DictionaryKeysExtractor<dictionary_key_type> & keys_extractor,
        const AttributeValues & attribute_values,
        const typename Attribute::RowsMask * is_null_of_shards,
        char * values,
        UInt8 * states,
        size_t & null_keys) const;

    template <size_t value_size>
    NO_INLINE size_t findValuesImpl(
        DictionaryKeysExtractor<dictionary_key_type> & keys_extractor,
        const char * const * __restrict data_of_shards,
        const typename Attribute::RowsMask * is_null_of_shards,
        char * __restrict values,
        UInt8 * __restrict states,
        size_t & null_keys) const;

    /// The lookup of several attributes, `getColumns`, and of an attribute whose values are in columns, has two steps.
    /// The first one finds the elements of the keys in the hash table of the keys: it does not depend on
    /// the attributes, so it is done once for all of them. It also writes the states of the keys, `found` or
    /// `not_found` of `DictionaryLookupState`: they are the mask of the default values of the short circuit
    /// evaluation. Returns the number of the found keys.
    ///
    /// The second step takes the values of an attribute by the indexes. Its code is in DictionaryHelpers: it is the same
    /// for every layout, and it depends on the size of the values, but not on the type of the attribute.
    size_t findElementIndexes(
        DictionaryKeysExtractor<dictionary_key_type> & keys_extractor,
        KeyIndexToElementIndex & key_index_to_element_index,
        UInt8 * states) const;

    ColumnPtr getAttributeColumn(
        const Attribute & attribute,
        const DictionaryAttribute & dictionary_attribute,
        size_t keys_size,
        size_t keys_found,
        DefaultOrFilter default_or_filter,
        const KeyIndexToElementIndex & key_index_to_element_index,
        const UInt8 * states) const;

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
