#include <memory>
#include <Dictionaries/HashedArrayDictionary.h>

#include <Common/ArenaUtils.h>
#include <Common/HashTable/HashTableKeyHolder.h>
#include <QueryPipeline/QueryPipeline.h>
#include <Core/Defines.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypesDecimal.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Functions/FunctionHelpers.h>
#include <Interpreters/Context.h>

#include <Dictionaries/ClickHouseDictionarySource.h>
#include <Dictionaries/DictionarySource.h>
#include <Dictionaries/DictionarySourceHelpers.h>
#include <Dictionaries/DictionaryPipelineExecutor.h>
#include <Dictionaries/DictionaryFactory.h>
#include <Dictionaries/HierarchyDictionariesUtils.h>

namespace DB
{
namespace Setting
{
    extern const SettingsBool dictionary_use_async_executor;
    extern const SettingsSeconds max_execution_time;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int DICTIONARY_IS_EMPTY;
    extern const int LOGICAL_ERROR;
    extern const int UNSUPPORTED_METHOD;
}

template <DictionaryKeyType dictionary_key_type, bool sharded>
HashedArrayDictionary<dictionary_key_type, sharded>::HashedArrayDictionary(
    const StorageID & dict_id_,
    const DictionaryStructure & dict_struct_,
    DictionarySourcePtr source_ptr_,
    const HashedArrayDictionaryStorageConfiguration & configuration_,
    BlockPtr update_field_loaded_block_)
    : IDictionary(dict_id_)
    , log(getLogger("HashedArrayDictionary"))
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

template <DictionaryKeyType dictionary_key_type, bool sharded>
ColumnPtr HashedArrayDictionary<dictionary_key_type, sharded>::getColumn(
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

    DictionaryKeysArenaHolder<dictionary_key_type> arena_holder;
    DictionaryKeysExtractor<dictionary_key_type> extractor(key_columns, arena_holder.getComplexKeyArena());

    const size_t keys_size = extractor.getKeysSize();

    const auto & dictionary_attribute = dict_struct.getAttribute(attribute_name, attribute_type);
    const size_t attribute_index = dict_struct.attribute_name_to_index.find(attribute_name)->second;
    const auto & attribute = attributes[attribute_index];

    /// With the short circuit evaluation the states of the keys are the mask of the default values.
    PaddedPODArray<UInt8> states_holder;
    PaddedPODArray<UInt8> & states = is_short_circuit ? std::get<RefFilter>(default_or_filter).get() : states_holder;

    AttributeValues attribute_values;
    getAttributeValues(attribute, attribute_values);

    if (attribute_values.inColumns())
    {
        states.resize(keys_size);

        KeyIndexToElementIndex key_index_to_element_index;
        const size_t keys_found = findElementIndexes(extractor, key_index_to_element_index, states.data());

        return getAttributeColumn(
            attribute, dictionary_attribute, keys_size, keys_found, default_or_filter, key_index_to_element_index, states.data());
    }

    /// The values are in arrays: one loop over the keys finds the keys and reads the values, see `findValues`.
    states.assign(keys_size, DictionaryLookupState::found);

    DictionaryAttributeResultColumn result(attribute.type, dictionary_attribute, keys_size);

    std::optional<DictionaryDefaultValues> default_values_holder;
    if (!is_short_circuit)
        default_values_holder.emplace(*result.column, dictionary_attribute.null_value, std::get<RefDefault>(default_or_filter).get());
    const DictionaryDefaultValues * default_values = default_values_holder ? &*default_values_holder : nullptr;

    const auto * is_null_of_shards = attribute.is_index_null ? attribute.is_index_null->data() : nullptr;
    size_t values_found = 0;
    size_t null_keys = 0;

    if (attribute_values.is_string)
    {
        /// The elements refer to the strings in the arena of the dictionary.
        PODArray<std::string_view> values(keys_size);
        values_found = findValues(
            extractor, attribute_values, is_null_of_shards, reinterpret_cast<char *>(values.data()), states.data(), null_keys);
        insertDictionaryStringValues(assert_cast<ColumnString &>(*result.column), values.data(), states.data(), keys_size, default_values);
    }
    else
    {
        /// The values go to the column of the result as the arrays keep them: they are the same bytes.
        chassert(result.value_size == attribute_values.value_size);
        values_found = findValues(extractor, attribute_values, is_null_of_shards, result.data, states.data(), null_keys);

        /// A key with NULL has a zero value, and it does not need a default one.
        if (default_values && values_found + null_keys != keys_size)
            default_values->fillValues(result.data, attribute_values.value_size, states.data(), keys_size);
    }

    ColumnPtr result_column = std::move(result.column);

    if (attribute.is_index_null)
    {
        auto col_null_map_to = ColumnUInt8::create(keys_size, false);
        UInt8 * null_map = col_null_map_to->getData().data();

        if (is_short_circuit)
            convertDictionaryLookupStatesToDefaultMask(states.data(), null_map, keys_size);
        else if (values_found != keys_size)
            default_values->fillNullMap(null_map, states.data(), keys_size);

        result_column = ColumnNullable::create(result_column, std::move(col_null_map_to));
    }

    return result_column;
}

template <DictionaryKeyType dictionary_key_type, bool sharded>
void HashedArrayDictionary<dictionary_key_type, sharded>::getAttributeValues(const Attribute & attribute, AttributeValues & res)
{
    std::visit([&](const auto & containers)
    {
        using Container = typename std::decay_t<decltype(containers)>::value_type;

        if constexpr (requires (const Container & container) { container.getColumn(); })
        {
            for (const auto & container : containers)
                res.columns_of_shards.push_back(&container.getColumn());
        }
        else
        {
            using Value = typename Container::value_type;

            res.value_size = sizeof(Value);
            res.is_string = std::is_same_v<Value, std::string_view>;

            for (const auto & container : containers)
                res.data_of_shards.push_back(reinterpret_cast<const char *>(container.data()));
        }
    }, attribute.containers);
}

template <DictionaryKeyType dictionary_key_type, bool sharded>
size_t HashedArrayDictionary<dictionary_key_type, sharded>::findValues(
    DictionaryKeysExtractor<dictionary_key_type> & keys_extractor,
    const AttributeValues & attribute_values,
    const typename Attribute::RowsMask * is_null_of_shards,
    char * values,
    UInt8 * states,
    size_t & null_keys) const
{
    const char * const * data_of_shards = attribute_values.data_of_shards.data();

    switch (attribute_values.value_size)
    {
        case 1: return findValuesImpl<1>(keys_extractor, data_of_shards, is_null_of_shards, values, states, null_keys);
        case 2: return findValuesImpl<2>(keys_extractor, data_of_shards, is_null_of_shards, values, states, null_keys);
        case 4: return findValuesImpl<4>(keys_extractor, data_of_shards, is_null_of_shards, values, states, null_keys);
        case 8: return findValuesImpl<8>(keys_extractor, data_of_shards, is_null_of_shards, values, states, null_keys);
        case 16: return findValuesImpl<16>(keys_extractor, data_of_shards, is_null_of_shards, values, states, null_keys);
        case 32: return findValuesImpl<32>(keys_extractor, data_of_shards, is_null_of_shards, values, states, null_keys);
        case 64: return findValuesImpl<64>(keys_extractor, data_of_shards, is_null_of_shards, values, states, null_keys);
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Unexpected size of a value of a dictionary attribute: {}", attribute_values.value_size);
    }
}

/// The outputs do not overlap with each other and with the data of the dictionary, which `__restrict` tells to
/// the compiler: otherwise it has to read everything again after every store through a pointer to `char`.
/// `value_size` is a template argument, so that a value is copied by a couple of instructions.
template <DictionaryKeyType dictionary_key_type, bool sharded>
template <size_t value_size>
size_t HashedArrayDictionary<dictionary_key_type, sharded>::findValuesImpl(
    DictionaryKeysExtractor<dictionary_key_type> & keys_extractor,
    const char * const * __restrict data_of_shards,
    const typename Attribute::RowsMask * is_null_of_shards,
    char * __restrict values,
    UInt8 * __restrict states,
    size_t & null_keys) const
{
    /// `getShard` returns an index below the number of shards, which is the size of the vectors.
    const auto * __restrict key_attribute_containers = key_attribute.containers.data();
    const size_t keys_size = keys_extractor.getKeysSize();

    size_t keys_found = 0;
    size_t keys_with_null = 0;

    /// The loop is memory-bound: the fewer instructions per key, the better.
    keys_extractor.forEachKey([&](size_t key_index, auto key) ALWAYS_INLINE
    {
        auto shard = getShard(key);
        const auto & key_attribute_container = key_attribute_containers[shard];
        const auto it = key_attribute_container.find(key);

        if (it == key_attribute_container.end())
        {
            memset(values + key_index * value_size, 0, value_size);
            states[key_index] = DictionaryLookupState::not_found;
            return;
        }

        const size_t element_index = it->getMapped();
        ++keys_found;

        if (is_null_of_shards && is_null_of_shards[shard][element_index])
        {
            memset(values + key_index * value_size, 0, value_size);
            states[key_index] = DictionaryLookupState::null;
            ++keys_with_null;
            return;
        }

        memcpy(values + key_index * value_size, data_of_shards[shard] + element_index * value_size, value_size);
    });

    /// A key with NULL is in the dictionary.
    query_count.fetch_add(keys_size, std::memory_order_relaxed);
    found_count.fetch_add(keys_found, std::memory_order_relaxed);

    null_keys += keys_with_null;
    return keys_found - keys_with_null;
}

template <DictionaryKeyType dictionary_key_type, bool sharded>
size_t HashedArrayDictionary<dictionary_key_type, sharded>::findElementIndexes(
    DictionaryKeysExtractor<dictionary_key_type> & keys_extractor,
    KeyIndexToElementIndex & key_index_to_element_index,
    UInt8 * states) const
{
    const size_t keys_size = keys_extractor.getKeysSize();

    key_index_to_element_index.element_indexes.resize(keys_size);
    if constexpr (sharded)
        key_index_to_element_index.shards.resize(keys_size);

    /// `getShard` returns an index below the number of shards, which is the size of the vector.
    /// The outputs do not overlap with each other and with the data of the dictionary.
    const auto * __restrict key_attribute_containers = key_attribute.containers.data();
    ssize_t * __restrict element_indexes = key_index_to_element_index.element_indexes.data();
    [[maybe_unused]] UInt32 * __restrict shards = key_index_to_element_index.shards.data();
    UInt8 * __restrict states_data = states;

    size_t keys_found = 0;

    keys_extractor.forEachKey([&](size_t key_index, auto key) ALWAYS_INLINE
    {
        auto shard = getShard(key);
        const auto & key_attribute_container = key_attribute_containers[shard];

        const auto it = key_attribute_container.find(key);
        const bool found = it != key_attribute_container.end();

        element_indexes[key_index] = found ? static_cast<ssize_t>(it->getMapped()) : -1;
        if constexpr (sharded)
            shards[key_index] = static_cast<UInt32>(shard);
        states_data[key_index] = found ? DictionaryLookupState::found : DictionaryLookupState::not_found;

        keys_found += found;
    });

    query_count.fetch_add(keys_size, std::memory_order_relaxed);
    found_count.fetch_add(keys_found, std::memory_order_relaxed);

    return keys_found;
}

template <DictionaryKeyType dictionary_key_type, bool sharded>
Columns HashedArrayDictionary<dictionary_key_type, sharded>::getColumns(
    const Strings & attribute_names,
    const DataTypes & attribute_types,
    const Columns & key_columns,
    const DataTypes & key_types,
    DefaultsOrFilter defaults_or_filter) const
{
    bool is_short_circuit = std::holds_alternative<RefFilter>(defaults_or_filter);
    chassert(is_short_circuit || std::holds_alternative<RefDefaults>(defaults_or_filter));

    if (dictionary_key_type == DictionaryKeyType::Complex)
        dict_struct.validateKeyTypes(key_types);

    DictionaryKeysArenaHolder<dictionary_key_type> arena_holder;
    DictionaryKeysExtractor<dictionary_key_type> extractor(key_columns, arena_holder.getComplexKeyArena());

    const size_t keys_size = extractor.getKeysSize();

    /// A read of the keys alone asks for no attributes (see `DictionarySource`): no key is looked up then,
    /// and only the mask of the default values gets its size.
    if (attribute_names.empty())
    {
        if (is_short_circuit)
            std::get<RefFilter>(defaults_or_filter).get().resize(keys_size);
        return {};
    }

    /// With the short circuit evaluation the states of the keys are the mask of the default values.
    PaddedPODArray<UInt8> states_holder;
    PaddedPODArray<UInt8> & states = is_short_circuit ? std::get<RefFilter>(defaults_or_filter).get() : states_holder;
    states.resize(keys_size);

    /// The elements of the keys are found once for all attributes.
    KeyIndexToElementIndex key_index_to_element_index;
    const size_t keys_found = findElementIndexes(extractor, key_index_to_element_index, states.data());

    size_t attribute_names_size = attribute_names.size();

    Columns result_columns;
    result_columns.reserve(attribute_names_size);

    for (size_t i = 0; i < attribute_names_size; ++i)
    {
        ColumnPtr result_column;

        const auto & attribute_name = attribute_names[i];
        const auto & attribute_type = attribute_types[i];

        const auto & dictionary_attribute = dict_struct.getAttribute(attribute_name, attribute_type);
        const size_t attribute_index = dict_struct.attribute_name_to_index.find(attribute_name)->second;
        const auto & attribute = attributes[attribute_index];

        if (is_short_circuit)
        {
            result_column = getAttributeColumn(attribute, dictionary_attribute, keys_size, keys_found,
                std::get<RefFilter>(defaults_or_filter).get(), key_index_to_element_index, states.data());
        }
        else
        {
            const Columns & default_values_columns = std::get<RefDefaults>(defaults_or_filter).get();
            const auto & default_values_column = default_values_columns[i];
            result_column = getAttributeColumn(attribute, dictionary_attribute, keys_size, keys_found,
                default_values_column, key_index_to_element_index, states.data());
        }

        result_columns.emplace_back(std::move(result_column));
    }

    return result_columns;
}

template <DictionaryKeyType dictionary_key_type, bool sharded>
ColumnUInt8::Ptr HashedArrayDictionary<dictionary_key_type, sharded>::hasKeys(const Columns & key_columns, const DataTypes & key_types) const
{
    if (dictionary_key_type == DictionaryKeyType::Complex)
        dict_struct.validateKeyTypes(key_types);

    DictionaryKeysArenaHolder<dictionary_key_type> arena_holder;
    DictionaryKeysExtractor<dictionary_key_type> extractor(key_columns, arena_holder.getComplexKeyArena());

    size_t keys_size = extractor.getKeysSize();

    auto result = ColumnUInt8::create(keys_size, false);
    auto & out = result->getData();

    size_t keys_found = 0;

    for (size_t requested_key_index = 0; requested_key_index < keys_size; ++requested_key_index)
    {
        auto requested_key = extractor.extractCurrentKey();
        auto shard = getShard(requested_key);
        const auto & key_attribute_container = key_attribute.containers[shard];

        out[requested_key_index] = key_attribute_container.find(requested_key) != key_attribute_container.end();

        keys_found += out[requested_key_index];
        extractor.rollbackCurrentKey();
    }

    query_count.fetch_add(keys_size, std::memory_order_relaxed);
    found_count.fetch_add(keys_found, std::memory_order_relaxed);

    return result;
}

template <DictionaryKeyType dictionary_key_type, bool sharded>
ColumnPtr HashedArrayDictionary<dictionary_key_type, sharded>::getHierarchy(ColumnPtr key_column [[maybe_unused]], const DataTypePtr &) const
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


        auto is_key_valid_func = [&, this](auto & key)
        {
            const auto & key_attribute_container = key_attribute.containers[getShard(key)];
            return key_attribute_container.find(key) != key_attribute_container.end();
        };

        size_t keys_found = 0;

        auto get_parent_func = [&, this](auto & hierarchy_key)
        {
            std::optional<UInt64> result;
            auto shard = getShard(hierarchy_key);
            const auto & key_attribute_container = key_attribute.containers[shard];

            auto it = key_attribute_container.find(hierarchy_key);

            if (it == key_attribute_container.end())
                return result;

            size_t key_index = it->getMapped();

            if (unlikely(hierarchical_attribute.is_index_null) && (*hierarchical_attribute.is_index_null)[shard][key_index])
                return result;
            const auto & parent_keys_container = std::get<AttributeContainerShardsType<UInt64>>(hierarchical_attribute.containers)[shard];

            UInt64 parent_key = parent_keys_container[key_index];
            if (null_value && *null_value == parent_key)
                return result;

            result = parent_key;
            keys_found += 1;

            return result;
        };

        auto dictionary_hierarchy_array = getKeysHierarchyArray(keys, is_key_valid_func, get_parent_func);

        query_count.fetch_add(keys.size(), std::memory_order_relaxed);
        found_count.fetch_add(keys_found, std::memory_order_relaxed);

        return dictionary_hierarchy_array;
    }
    else
    {
        return nullptr;
    }
}

template <DictionaryKeyType dictionary_key_type, bool sharded>
ColumnUInt8::Ptr HashedArrayDictionary<dictionary_key_type, sharded>::isInHierarchy(
    ColumnPtr key_column [[maybe_unused]],
    ColumnPtr in_key_column [[maybe_unused]],
    const DataTypePtr &) const
{
    if constexpr (dictionary_key_type == DictionaryKeyType::Simple)
    {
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


        auto is_key_valid_func = [&](auto & key)
        {
            const auto & key_attribute_container = key_attribute.containers[getShard(key)];
            return key_attribute_container.find(key) != key_attribute_container.end();
        };

        size_t keys_found = 0;

        auto get_parent_func = [&](auto & hierarchy_key)
        {
            std::optional<UInt64> result;
            auto shard = getShard(hierarchy_key);
            const auto & key_attribute_container = key_attribute.containers[shard];

            auto it = key_attribute_container.find(hierarchy_key);

            if (it == key_attribute_container.end())
                return result;

            size_t key_index = it->getMapped();

            if (unlikely(hierarchical_attribute.is_index_null) && (*hierarchical_attribute.is_index_null)[shard][key_index])
                return result;

            const auto & parent_keys_container = std::get<AttributeContainerShardsType<UInt64>>(hierarchical_attribute.containers)[shard];
            UInt64 parent_key = parent_keys_container[key_index];
            if (null_value && *null_value == parent_key)
                return result;

            result = parent_key;
            keys_found += 1;

            return result;
        };

        auto result = getKeysIsInHierarchyColumn(keys, keys_in, is_key_valid_func, get_parent_func);

        query_count.fetch_add(keys.size(), std::memory_order_relaxed);
        found_count.fetch_add(keys_found, std::memory_order_relaxed);

        return result;
    }
    else
    {
        return nullptr;
    }
}

template <DictionaryKeyType dictionary_key_type, bool sharded>
DictionaryHierarchicalParentToChildIndexPtr HashedArrayDictionary<dictionary_key_type, sharded>::getHierarchicalIndex() const
{
    if constexpr (dictionary_key_type == DictionaryKeyType::Simple)
    {
        if (hierarchical_index)
            return hierarchical_index;

        size_t hierarchical_attribute_index = *dict_struct.hierarchical_attribute_index;

        DictionaryHierarchicalParentToChildIndex::ParentToChildIndex parent_to_child;
        for (size_t shard = 0; shard < configuration.shards; ++shard)
        {
            HashMap<size_t, UInt64> index_to_key;
            index_to_key.reserve(element_counts[shard]);

            for (auto & [key, value] : key_attribute.containers[shard])
                index_to_key[value] = key;

            parent_to_child.reserve(parent_to_child.size() + index_to_key.size());

            const auto & hierarchical_attribute = attributes[hierarchical_attribute_index];
            const auto & parent_keys_container = std::get<AttributeContainerShardsType<UInt64>>(hierarchical_attribute.containers)[shard];

            size_t parent_keys_container_size = parent_keys_container.size();
            for (size_t i = 0; i < parent_keys_container_size; ++i)
            {
                if (unlikely(hierarchical_attribute.is_index_null) && (*hierarchical_attribute.is_index_null)[shard][i])
                    continue;

                const auto * it = index_to_key.find(i);
                if (it == index_to_key.end())
                    continue;

                auto child_key = it->getMapped();
                auto parent_key = parent_keys_container[i];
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

template <DictionaryKeyType dictionary_key_type, bool sharded>
ColumnPtr HashedArrayDictionary<dictionary_key_type, sharded>::getDescendants(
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

template <DictionaryKeyType dictionary_key_type, bool sharded>
void HashedArrayDictionary<dictionary_key_type, sharded>::createAttributes()
{
    const auto size = dict_struct.attributes.size();
    attributes.reserve(size);

    for (const auto & dictionary_attribute : dict_struct.attributes)
    {
        auto type_call = [&, this](const auto & dictionary_attribute_type)
        {
            using Type = std::decay_t<decltype(dictionary_attribute_type)>;
            using AttributeType = typename Type::AttributeType;
            using ValueType = DictionaryValueType<AttributeType>;

            auto is_index_null = dictionary_attribute.is_nullable ? std::make_optional<VectorWithMemoryTracking<typename Attribute::RowsMask>>(configuration.shards) : std::nullopt;

            AttributeContainerShardsType<ValueType> containers;
            if constexpr (is_column_attribute_value<ValueType>)
            {
                containers.reserve(configuration.shards);
                for (size_t shard = 0; shard < configuration.shards; ++shard)
                    containers.emplace_back(dictionary_attribute);
            }
            else
                containers.resize(configuration.shards);

            Attribute attribute{
                .containers = std::move(containers),
                .is_index_null = std::move(is_index_null),
                .type = dictionary_attribute.underlying_type};
            attributes.emplace_back(std::move(attribute));
        };

        callOnDictionaryAttributeType(dictionary_attribute.underlying_type, type_call);
    }

    key_attribute.containers.resize(configuration.shards);
    element_counts.resize(configuration.shards);

    string_arenas.resize(configuration.shards);
    for (auto & arena : string_arenas)
        arena = std::make_unique<Arena>();
}

template <DictionaryKeyType dictionary_key_type, bool sharded>
void HashedArrayDictionary<dictionary_key_type, sharded>::updateData()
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
        update_field_loaded_block = std::make_shared<Block>(mergeBlockWithPipe<dictionary_key_type>(
            dict_struct.getKeysSize(),
            *update_field_loaded_block,
            std::move(io)));
    }

    if (update_field_loaded_block)
    {
        resize(update_field_loaded_block->rows());
        DictionaryKeysArenaHolder<dictionary_key_type> arena_holder;
        blockToAttributes(*update_field_loaded_block.get(), arena_holder, /* shard = */ 0);
    }
}

namespace
{

/// Appends the values of the rows `rows` of the data of a column. A NULL gets the default value of the type,
/// as it does when the value is read through `Field`.
template <typename Value>
NO_INLINE void insertValuesOfRows(
    PaddedPODArray<Value> & values, const Value * data, const UInt8 * null_map, const UInt64 * rows, size_t rows_size)
{
    if (null_map)
    {
        for (size_t i = 0; i < rows_size; ++i)
            values.push_back(null_map[rows[i]] ? Value{} : data[rows[i]]);
    }
    else
    {
        for (size_t i = 0; i < rows_size; ++i)
            values.push_back(data[rows[i]]);
    }
}

NO_INLINE void insertNullFlagsOfRows(VectorWithMemoryTracking<bool> & is_null, const UInt8 * null_map, const UInt64 * rows, size_t rows_size)
{
    for (size_t i = 0; i < rows_size; ++i)
        is_null.push_back(null_map && null_map[rows[i]]);
}

}

template <DictionaryKeyType dictionary_key_type, bool sharded>
void HashedArrayDictionary<dictionary_key_type, sharded>::blockToAttributes(const Block & block, DictionaryKeysArenaHolder<dictionary_key_type> & arena_holder, size_t shard)
{
    if (unlikely(shard >= configuration.shards))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Shard number {} is out of range: 0..{}", shard, configuration.shards - 1);

    size_t skip_keys_size_offset = dict_struct.getKeysSize();

    Columns key_columns;
    key_columns.reserve(skip_keys_size_offset);

    /// Split into keys columns and attribute columns
    for (size_t i = 0; i < skip_keys_size_offset; ++i)
        key_columns.emplace_back(block.safeGetByPosition(i).column);

    DictionaryKeysExtractor<dictionary_key_type> keys_extractor(key_columns, arena_holder.getComplexKeyArena());
    const size_t keys_size = keys_extractor.getKeysSize();

    auto & keys_container = key_attribute.containers[shard];
    Arena & arena = *string_arenas[shard];
    const size_t attributes_size = attributes.size();

    /// The values are read from the data of the column when it has the type of the attribute, and through `Field` otherwise.
    /// For a nullable attribute this is the nested column of a `Nullable` column, with its null map.
    auto get_values_column = [](const Attribute & attribute, const IColumn & attribute_column, const UInt8 *& null_map) -> const IColumn *
    {
        null_map = nullptr;

        if (attribute.is_index_null.has_value())
        {
            if (const auto * nullable_column = checkAndGetColumn<ColumnNullable>(&attribute_column))
            {
                if (auto map = nullable_column->tryGetNullMapData())
                    null_map = map->data();
                return &nullable_column->getNestedColumn();
            }
        }

        return &attribute_column;
    };

    /// `String` values are copied to the arena right after the key of their row, in the order of the attributes,
    /// so the arena gets the same allocations in the same order as when the rows are inserted one by one.
    struct StringAttributeToInsert
    {
        PaddedPODArray<std::string_view> * values;
        typename Attribute::RowsMask * is_null;
        const IColumn * column;
        const ColumnString * string_column;
        const UInt8 * null_map;
    };

    VectorWithMemoryTracking<StringAttributeToInsert> string_attributes;
    for (size_t attribute_index = 0; attribute_index < attributes_size; ++attribute_index)
    {
        auto & attribute = attributes[attribute_index];
        if (attribute.type != AttributeUnderlyingType::String)
            continue;

        const IColumn & attribute_column = *block.safeGetByPosition(skip_keys_size_offset + attribute_index).column;
        const UInt8 * null_map = nullptr;
        const auto * string_column = typeid_cast<const ColumnString *>(get_values_column(attribute, attribute_column, null_map));

        string_attributes.push_back(StringAttributeToInsert{
            .values = &std::get<AttributeContainerShardsType<std::string_view>>(attribute.containers)[shard],
            .is_null = attribute.is_index_null.has_value() ? &(*attribute.is_index_null)[shard] : nullptr,
            .column = &attribute_column,
            .string_column = string_column,
            .null_map = string_column ? null_map : nullptr});
    }

    Field column_value_to_insert;

    /// The rows of a batch whose keys are inserted (the first row of a key wins). A batch bounds this list,
    /// because the block of a dictionary with `update_field` has all rows of the dictionary.
    static constexpr size_t max_batch_rows = 65536;
    PaddedPODArray<UInt64> inserted_rows;
    inserted_rows.reserve(std::min(keys_size, max_batch_rows));

    for (size_t batch_begin = 0; batch_begin < keys_size; batch_begin += max_batch_rows)
    {
        const size_t batch_end = std::min(keys_size, batch_begin + max_batch_rows);
        const size_t element_count_before_batch = element_counts[shard];
        inserted_rows.clear();

        for (size_t key_index = batch_begin; key_index < batch_end; ++key_index)
        {
            auto key = keys_extractor.extractCurrentKey();

            /// A complex key is copied to the arena only when it is inserted.
            typename KeyContainerType::LookupResult it;
            bool inserted = false;

            if constexpr (std::is_same_v<KeyType, std::string_view>)
                keys_container.emplace(ArenaKeyHolder{key, arena}, it, inserted);
            else
                keys_container.emplace(key, it, inserted);

            if (inserted)
            {
                it->getMapped() = element_count_before_batch + inserted_rows.size();
                inserted_rows.push_back(key_index);

                for (const auto & string_attribute : string_attributes)
                {
                    bool value_is_null = false;
                    std::string_view value;

                    if (string_attribute.string_column)
                    {
                        value_is_null = string_attribute.null_map && string_attribute.null_map[key_index];
                        if (!value_is_null)
                            value = string_attribute.string_column->getDataAt(key_index);
                    }
                    else
                    {
                        string_attribute.column->get(key_index, column_value_to_insert);
                        value_is_null = column_value_to_insert.isNull();
                        if (!value_is_null)
                            value = column_value_to_insert.safeGet<String>();
                    }

                    if (string_attribute.is_null)
                        string_attribute.is_null->push_back(value_is_null);

                    string_attribute.values->push_back(value_is_null ? std::string_view{} : copyStringInArena(arena, value));
                }
            }

            keys_extractor.rollbackCurrentKey();
        }

        const UInt64 * rows = inserted_rows.data();
        const size_t rows_size = inserted_rows.size();

        /// The values of the other attributes are appended column by column, with one dispatch by the type per attribute.
        for (size_t attribute_index = 0; attribute_index < attributes_size; ++attribute_index)
        {
            auto & attribute = attributes[attribute_index];
            if (attribute.type == AttributeUnderlyingType::String)
                continue;

            const IColumn & attribute_column = *block.safeGetByPosition(skip_keys_size_offset + attribute_index).column;
            auto * is_null = attribute.is_index_null.has_value() ? &(*attribute.is_index_null)[shard] : nullptr;

            auto type_call = [&](const auto & dictionary_attribute_type)
            {
                using Type = std::decay_t<decltype(dictionary_attribute_type)>;
                using AttributeType = typename Type::AttributeType;
                using AttributeValueType = DictionaryValueType<AttributeType>;

                if constexpr (!std::is_same_v<AttributeValueType, std::string_view>)
                {
                    auto & attribute_container = std::get<AttributeContainerShardsType<AttributeValueType>>(attribute.containers)[shard];

                    if constexpr (!is_column_attribute_value<AttributeValueType>)
                    {
                        const UInt8 * null_map = nullptr;
                        if (const auto * typed_column = typeid_cast<const ColumnVectorOrDecimal<AttributeValueType> *>(
                                get_values_column(attribute, attribute_column, null_map)))
                        {
                            if (is_null)
                                insertNullFlagsOfRows(*is_null, null_map, rows, rows_size);
                            insertValuesOfRows(attribute_container, typed_column->getData().data(), null_map, rows, rows_size);
                            return;
                        }
                    }

                    /// `Array`, `Map` and `Object` values, and the columns of another type than the attribute's
                    /// (e.g. `UInt16` for a `UInt64` attribute), are read through `Field`, which converts them.
                    for (size_t i = 0; i < rows_size; ++i)
                    {
                        attribute_column.get(rows[i], column_value_to_insert);

                        bool value_is_null = column_value_to_insert.isNull();
                        if (is_null)
                            is_null->push_back(value_is_null);

                        if constexpr (is_column_attribute_value<AttributeValueType>)
                        {
                            attribute_container.insert(column_value_to_insert);
                        }
                        else
                        {
                            attribute_container.emplace_back();
                            if (!value_is_null)
                                attribute_container.back() = static_cast<AttributeValueType>(column_value_to_insert.safeGet<AttributeValueType>());
                        }
                    }
                }
            };

            callOnDictionaryAttributeType(attribute.type, type_call);
        }

        element_counts[shard] += rows_size;
        total_element_count += rows_size;
    }
}

template <DictionaryKeyType dictionary_key_type, bool sharded>
void HashedArrayDictionary<dictionary_key_type, sharded>::resize(size_t total_rows)
{
    if (unlikely(!total_rows))
        return;

    /// In multi shards configuration it is pointless.
    if constexpr (sharded)
        return;

    for (auto & container : key_attribute.containers)
        container.reserve(total_rows);
}

namespace
{

/// The null map of a `Nullable` attribute by the indexes of the elements. A key that is not found gets NULL.
void gatherNullMap(
    UInt8 * null_map,
    const VectorWithMemoryTracking<VectorWithMemoryTracking<bool>> & is_index_null,
    const UInt32 * shards,
    const ssize_t * element_indexes,
    size_t size)
{
    for (size_t i = 0; i < size; ++i)
    {
        const ssize_t element_index = element_indexes[i];
        null_map[i] = element_index == -1 || is_index_null[shards ? shards[i] : 0][element_index];
    }
}

}

template <DictionaryKeyType dictionary_key_type, bool sharded>
ColumnPtr HashedArrayDictionary<dictionary_key_type, sharded>::getAttributeColumn(
    const Attribute & attribute,
    const DictionaryAttribute & dictionary_attribute,
    size_t keys_size,
    size_t keys_found,
    DefaultOrFilter default_or_filter,
    const KeyIndexToElementIndex & key_index_to_element_index,
    const UInt8 * states) const
{
    bool is_short_circuit = std::holds_alternative<RefFilter>(default_or_filter);
    chassert(is_short_circuit || std::holds_alternative<RefDefault>(default_or_filter));

    DictionaryAttributeResultColumn result(attribute.type, dictionary_attribute, keys_size);

    /// With the short circuit evaluation a key that is not found gets a default value of the type: the caller
    /// replaces it by the mask.
    std::optional<DictionaryDefaultValues> default_values_holder;
    if (!is_short_circuit)
        default_values_holder.emplace(*result.column, dictionary_attribute.null_value, std::get<RefDefault>(default_or_filter).get());
    const DictionaryDefaultValues * default_values = default_values_holder ? &*default_values_holder : nullptr;

    const ssize_t * element_indexes = key_index_to_element_index.element_indexes.data();
    const UInt32 * shards = sharded ? key_index_to_element_index.shards.data() : nullptr;

    AttributeValues attribute_values;
    getAttributeValues(attribute, attribute_values);

    if (attribute_values.inColumns())
    {
        insertDictionaryColumnValues(
            *result.column, attribute_values.columns_of_shards.data(), shards, reinterpret_cast<const UInt64 *>(element_indexes),
            states, keys_size, default_values);
    }
    else if (attribute_values.is_string)
    {
        /// The elements refer to the strings in the arena of the dictionary.
        PODArray<std::string_view> values(keys_size);
        gatherDictionaryValues(
            reinterpret_cast<char *>(values.data()), attribute_values.value_size, attribute_values.data_of_shards.data(),
            shards, element_indexes, keys_size);
        insertDictionaryStringValues(assert_cast<ColumnString &>(*result.column), values.data(), states, keys_size, default_values);
    }
    else
    {
        chassert(result.value_size == attribute_values.value_size);
        gatherDictionaryValues(
            result.data, attribute_values.value_size, attribute_values.data_of_shards.data(), shards, element_indexes, keys_size);

        if (default_values && keys_found != keys_size)
            default_values->fillValues(result.data, attribute_values.value_size, states, keys_size);
    }

    ColumnPtr result_column = std::move(result.column);

    if (attribute.is_index_null)
    {
        auto col_null_map_to = ColumnUInt8::create(keys_size);
        UInt8 * null_map = col_null_map_to->getData().data();

        gatherNullMap(null_map, *attribute.is_index_null, shards, element_indexes, keys_size);
        if (default_values && keys_found != keys_size)
            default_values->fillNullMap(null_map, states, keys_size);

        result_column = ColumnNullable::create(result_column, std::move(col_null_map_to));
    }

    return result_column;
}

template <DictionaryKeyType dictionary_key_type, bool sharded>
void HashedArrayDictionary<dictionary_key_type, sharded>::loadData()
{
    if (!source_ptr->hasUpdateField())
    {
        std::optional<DictionaryParallelLoaderType> parallel_loader;
        if constexpr (sharded)
            parallel_loader.emplace(*this);

        BlockIO io = source_ptr->loadAll();

        UInt64 pull_time_microseconds = 0;
        UInt64 process_time_microseconds = 0;

        size_t total_rows = 0;
        size_t total_blocks = 0;
        String dictionary_name = getFullName();

        io.executeWithCallbacks([&]()
        {
            DictionaryPipelineExecutor executor(io.pipeline, configuration.use_async_executor);
            io.pipeline.setConcurrencyControl(false);

            Block block;
            while (true)
            {
                Stopwatch watch_pull;
                bool has_data = executor.pull(block);
                pull_time_microseconds += watch_pull.elapsedMicroseconds();

                if (!has_data)
                    break;

                ++total_blocks;
                total_rows += block.rows(); // NOLINT(clang-analyzer-cplusplus.Move)

                Stopwatch watch_process;
                resize(total_rows);

                if (parallel_loader)
                {
                    parallel_loader->addBlock(std::move(block));
                }
                else
                {
                    DictionaryKeysArenaHolder<dictionary_key_type> arena_holder;
                    blockToAttributes(block, arena_holder, /* shard = */ 0);
                }
                process_time_microseconds += watch_process.elapsedMicroseconds();
            }
        });

        if (parallel_loader)
            parallel_loader->finish();

        LOG_DEBUG(
            log,
            "Finished {}reading {} blocks with {} rows to dictionary {} from pipeline in {:.2f} sec and inserted into hashtable in {:.2f} "
            "sec",
            configuration.use_async_executor ? "asynchronous " : "",
            total_blocks,
            total_rows,
            dictionary_name,
            static_cast<double>(pull_time_microseconds) / 1000000.0,
            static_cast<double>(process_time_microseconds) / 1000000.0);
    }
    else
    {
        updateData();
    }

    if (configuration.require_nonempty && 0 == total_element_count)
        throw Exception(ErrorCodes::DICTIONARY_IS_EMPTY,
            "{}: dictionary source is empty and 'require_nonempty' property is set.",
            getFullName());
}

template <DictionaryKeyType dictionary_key_type, bool sharded>
void HashedArrayDictionary<dictionary_key_type, sharded>::buildHierarchyParentToChildIndexIfNeeded()
{
    if (!dict_struct.hierarchical_attribute_index)
        return;

    if (dict_struct.attributes[*dict_struct.hierarchical_attribute_index].bidirectional)
        hierarchical_index = getHierarchicalIndex();
}

template <DictionaryKeyType dictionary_key_type, bool sharded>
void HashedArrayDictionary<dictionary_key_type, sharded>::calculateBytesAllocated()
{
    bytes_allocated += attributes.size() * sizeof(attributes.front());

    for (const auto & container : key_attribute.containers)
        bytes_allocated += container.getBufferSizeInBytes();

    for (auto & attribute : attributes)
    {
        auto type_call = [&](const auto & dictionary_attribute_type)
        {
            using Type = std::decay_t<decltype(dictionary_attribute_type)>;
            using AttributeType = typename Type::AttributeType;
            using ValueType = DictionaryValueType<AttributeType>;

            for (const auto & container : std::get<AttributeContainerShardsType<ValueType>>(attribute.containers))
            {
                bytes_allocated += sizeof(AttributeContainerType<ValueType>);

                if constexpr (is_column_attribute_value<ValueType>)
                    bytes_allocated += container.allocatedBytes();
                else
                    bytes_allocated += container.allocated_bytes();

                bucket_count += container.capacity();
            }
        };

        callOnDictionaryAttributeType(attribute.type, type_call);

        if (attribute.is_index_null.has_value())
            for (const auto & container : attribute.is_index_null.value())
                /// `RowsMask` is `std::vector<bool>`, which packs elements into bits, so `capacity()`
                /// is a number of flags rather than a number of bytes.
                bytes_allocated += (container.capacity() + 7) / 8;
    }

    /// `bucket_count` should be a sum over all shards,
    /// but it should not be a sum over all attributes, since it is used to
    /// calculate load_factor like this: `element_count / bucket_count`
    /// While element_count is a sum over all shards, not over all attributes.
    if (attributes.size())
        bucket_count /= attributes.size();

    if (update_field_loaded_block)
        bytes_allocated += update_field_loaded_block->allocatedBytes();

    if (hierarchical_index)
    {
        hierarchical_index_bytes_allocated = hierarchical_index->getSizeInBytes();
        bytes_allocated += hierarchical_index_bytes_allocated;
    }
    for (const auto & string_arena : string_arenas)
        bytes_allocated += string_arena->allocatedBytes();
}

template <DictionaryKeyType dictionary_key_type, bool sharded>
Pipe HashedArrayDictionary<dictionary_key_type, sharded>::read(const Names & column_names, size_t max_block_size, size_t num_streams) const
{
    std::shared_ptr<const IDictionary> dictionary = shared_from_this();
    auto coordinator = std::make_shared<DictionarySourceCoordinator>(dictionary, column_names, ColumnsWithTypeAndName{}, max_block_size);

    if constexpr (dictionary_key_type == DictionaryKeyType::Simple)
    {
        /// Each container is split into equal ranges of its cell offsets, one block per about `max_block_size` keys.
        VectorWithMemoryTracking<size_t> container_blocks;
        container_blocks.reserve(key_attribute.containers.size());
        size_t num_blocks = 0;
        for (const auto & container : key_attribute.containers)
        {
            size_t blocks = container.empty() ? 0 : (max_block_size ? (container.size() - 1) / max_block_size + 1 : 1);
            container_blocks.push_back(blocks);
            num_blocks += blocks;
        }

        coordinator->setKeysPerBlock(
            num_blocks,
            [this, container_blocks, key_type = make_intrusive<DataTypeUInt64>()](size_t block)
            {
                size_t container_index = 0;
                while (block >= container_blocks[container_index])
                    block -= container_blocks[container_index++];

                const auto & container = key_attribute.containers[container_index];
                const size_t blocks = container_blocks[container_index];
                const size_t offsets = container.getBufferSizeInCells() + 1;
                const size_t cells_per_block = offsets / blocks;
                const size_t extra_cells = offsets % blocks;
                const size_t range_begin = block * cells_per_block + std::min(block, extra_cells);
                const size_t range_end = range_begin + cells_per_block + (block < extra_cells ? 1 : 0);

                auto keys_column = ColumnUInt64::create();
                auto & keys = keys_column->getData();
                /// A range holds about the average number of keys; the headroom avoids reallocating for most ranges.
                keys.reserve(container.size() / blocks * 17 / 16 + 1);
                container.forEachCellInOffsetRange(range_begin, range_end, [&](const auto & cell) { keys.push_back(cell.getKey()); });

                return ColumnsWithTypeAndName{ColumnWithTypeAndName(std::move(keys_column), key_type, dict_struct.id->name)};
            });
    }
    else
    {
        PaddedPODArray<HashedArrayDictionary::KeyType> keys;
        keys.reserve(total_element_count);

        for (const auto & container : key_attribute.containers)
            for (auto & [key, _] : container)
                keys.emplace_back(key);

        coordinator->setSerializedKeys(std::move(keys));
    }

    auto result = coordinator->read(num_streams);

    return result;
}

template class HashedArrayDictionary<DictionaryKeyType::Simple, /* sharded */ false>;
template class HashedArrayDictionary<DictionaryKeyType::Simple, /* sharded */ true>;
template class HashedArrayDictionary<DictionaryKeyType::Complex, /* sharded */ false>;
template class HashedArrayDictionary<DictionaryKeyType::Complex, /* sharded */ true>;

void registerDictionaryArrayHashed(DictionaryFactory & factory);
void registerDictionaryArrayHashed(DictionaryFactory & factory)
{
    auto create_layout = [](const std::string & full_name,
                             const DictionaryStructure & dict_struct,
                             const Poco::Util::AbstractConfiguration & config,
                             const std::string & config_prefix,
                             ContextPtr global_context,
                             DictionarySourcePtr source_ptr,
                             DictionaryKeyType dictionary_key_type) -> DictionaryPtr
    {
        if (dictionary_key_type == DictionaryKeyType::Simple && dict_struct.key)
            throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "'key' is not supported for simple key hashed array dictionary");
        if (dictionary_key_type == DictionaryKeyType::Complex && dict_struct.id)
            throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "'id' is not supported for complex key hashed array dictionary");

        if (dict_struct.range_min || dict_struct.range_max)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "{}: elements .structure.range_min and .structure.range_max should be defined only "
                "for a dictionary of layout 'range_hashed'",
                full_name);

        const auto dict_id = StorageID::fromDictionaryConfig(config, config_prefix);
        const DictionaryLifetime dict_lifetime{config, config_prefix + ".lifetime"};
        const bool require_nonempty = config.getBool(config_prefix + ".require_nonempty", false);

        std::string dictionary_layout_name = dictionary_key_type == DictionaryKeyType::Simple ? "hashed_array" : "complex_key_hashed_array";
        std::string dictionary_layout_prefix = ".layout." + dictionary_layout_name;

        Int64 shards = config.getInt64(config_prefix + dictionary_layout_prefix + ".shards", 1);
        if (shards <= 0 || 128 < shards)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,"{}: SHARDS parameter should be within [1, 128]", full_name);

        Int64 shard_load_queue_backlog = config.getInt64(config_prefix + dictionary_layout_prefix + ".shard_load_queue_backlog", 10000);
        if (shard_load_queue_backlog <= 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "{}: SHARD_LOAD_QUEUE_BACKLOG parameter should be greater then zero", full_name);

        if (source_ptr->hasUpdateField() && shards > 1)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "{}: SHARDS parameter does not supports for updatable source (UPDATE_FIELD)", full_name);

        HashedArrayDictionaryStorageConfiguration configuration{require_nonempty, dict_lifetime, static_cast<size_t>(shards), static_cast<UInt64>(shard_load_queue_backlog)};

        ContextMutablePtr context = copyContextAndApplySettingsFromDictionaryConfig(global_context, config, config_prefix);
        const auto & settings = context->getSettingsRef();

        const auto * clickhouse_source = dynamic_cast<const ClickHouseDictionarySource *>(source_ptr.get());
        configuration.use_async_executor = clickhouse_source && clickhouse_source->isLocal() && settings[Setting::dictionary_use_async_executor];

        if (settings[Setting::max_execution_time].totalSeconds() > 0)
            configuration.load_timeout = std::chrono::seconds(settings[Setting::max_execution_time].totalSeconds());

        if (dictionary_key_type == DictionaryKeyType::Simple)
        {
            if (shards > 1)
                return std::make_unique<HashedArrayDictionary<DictionaryKeyType::Simple, true>>(dict_id, dict_struct, std::move(source_ptr), configuration);
            return std::make_unique<HashedArrayDictionary<DictionaryKeyType::Simple, false>>(dict_id, dict_struct, std::move(source_ptr), configuration);
        }

        if (shards > 1)
            return std::make_unique<HashedArrayDictionary<DictionaryKeyType::Complex, true>>(
                dict_id, dict_struct, std::move(source_ptr), configuration);
        return std::make_unique<HashedArrayDictionary<DictionaryKeyType::Complex, false>>(
            dict_id, dict_struct, std::move(source_ptr), configuration);
    };

    factory.registerLayout("hashed_array",
        [=](auto && a, auto && b, auto && c, auto && d, DictionarySourcePtr e, ContextPtr global_context, bool /*created_from_ddl*/)
        {
            return create_layout(a, b, c, d, global_context, std::move(e), DictionaryKeyType::Simple);
        }, false, true, Documentation{
        .description = R"DOCS_MD(
# hashed_array dictionary layout types

## hashed_array {#hashed_array}

The dictionary is completely stored in memory. Each attribute is stored in an array. The key attribute is stored in the form of a hashed table where value is an index in the attributes array. The dictionary can contain any number of elements with any identifiers. In practice, the number of keys can reach tens of millions of items.

The dictionary key has the [UInt64](/reference/data-types/int-uint) type.

All types of sources are supported. When updating, data (from a file or from a table) is read in its entirety.

Configuration example:

<Tabs>
<Tab title="DDL">

```sql
LAYOUT(HASHED_ARRAY([SHARDS 1]))
```

</Tab>
<Tab title="Configuration file">

```xml
<layout>
  <hashed_array>
  </hashed_array>
</layout>
```

</Tab>
</Tabs>
<br/>

## complex_key_hashed_array {#complex_key_hashed_array}

This type of storage is for use with composite [keys](/reference/statements/create/dictionary/attributes#composite-key). Similar to [hashed_array](#hashed_array).

Configuration example:

<Tabs>
<Tab title="DDL">

```sql
LAYOUT(COMPLEX_KEY_HASHED_ARRAY([SHARDS 1]))
```

</Tab>
<Tab title="Configuration file">

```xml
<layout>
  <complex_key_hashed_array />
</layout>
```

</Tab>
</Tabs>
<br/>
)DOCS_MD",
        .syntax = "LAYOUT(HASHED_ARRAY())",
        .related = {"hashed"}});
    factory.registerLayout("complex_key_hashed_array",
        [=](auto && a, auto && b, auto && c, auto && d, DictionarySourcePtr e, ContextPtr global_context, bool /*created_from_ddl*/)
        {
            return create_layout(a, b, c, d, global_context, std::move(e), DictionaryKeyType::Complex);
        }, true, true, Documentation{
        .description = "Like `hashed_array`, but supports composite keys.",
        .syntax = "LAYOUT(COMPLEX_KEY_HASHED_ARRAY())",
        .related = {"hashed_array"}});
}

}
