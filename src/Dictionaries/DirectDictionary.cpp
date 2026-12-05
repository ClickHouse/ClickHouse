#include <Dictionaries/DirectDictionary.h>

#include <Core/Defines.h>
#include <Core/Settings.h>
#include <Common/HashTable/HashMap.h>

#include <Interpreters/Context.h>
#include <Functions/FunctionHelpers.h>

#include <Dictionaries/ClickHouseDictionarySource.h>
#include <Dictionaries/DictionaryFactory.h>
#include <Dictionaries/DictionarySourceHelpers.h>
#include <Dictionaries/HierarchyDictionariesUtils.h>

#include <Processors/ISource.h>
#include <Processors/Executors/PullingAsyncPipelineExecutor.h>
#include <Processors/Executors/PullingPipelineExecutor.h>

#include <QueryPipeline/QueryPipeline.h>
#include <QueryPipeline/QueryPipelineBuilder.h>


namespace DB
{
namespace Setting
{
    extern const SettingsBool dictionary_use_async_executor;
}

namespace ErrorCodes
{
    extern const int UNSUPPORTED_METHOD;
    extern const int BAD_ARGUMENTS;
}

template <DictionaryKeyType dictionary_key_type>
DirectDictionary<dictionary_key_type>::DirectDictionary(
    const StorageID & dict_id_,
    const DictionaryStructure & dict_struct_,
    DictionarySourcePtr source_ptr_)
    : IDictionary(dict_id_)
    , dict_struct(dict_struct_)
    , source_ptr{std::move(source_ptr_)}
{
    if (!source_ptr->supportsSelectiveLoad())
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "{}: source cannot be used with DirectDictionary", getFullName());
}

Pipe getSourcePipe(QueryPipeline & pipeline, bool use_async_executor);

template <DictionaryKeyType dictionary_key_type>
Columns DirectDictionary<dictionary_key_type>::getColumns(
    const Strings & attribute_names,
    const DataTypes & attribute_types,
    const Columns & key_columns,
    const DataTypes & key_types,
    DefaultsOrFilter defaults_or_filter) const
{
    bool is_short_circuit = std::holds_alternative<RefFilter>(defaults_or_filter);
    chassert(is_short_circuit || std::holds_alternative<RefDefaults>(defaults_or_filter));

    if constexpr (dictionary_key_type == DictionaryKeyType::Complex)
        dict_struct.validateKeyTypes(key_types);

    DictionaryKeysArenaHolder<dictionary_key_type> arena_holder;
    DictionaryKeysExtractor<dictionary_key_type> extractor(key_columns, arena_holder.getComplexKeyArena());
    const auto requested_keys = extractor.extractAllKeys();

    DictionaryStorageFetchRequest request(dict_struct, attribute_names, attribute_types,
        is_short_circuit ? nullptr : &std::get<RefDefaults>(defaults_or_filter).get() /*default_values_columns*/);

    HashMap<KeyType, size_t> key_to_fetched_index;
    key_to_fetched_index.reserve(requested_keys.size());

    auto fetched_columns_from_storage = request.makeAttributesResultColumns();
    for (size_t attribute_index = 0; attribute_index < request.attributesSize(); ++attribute_index)
    {
        if (!request.shouldFillResultColumnWithIndex(attribute_index))
            continue;

        auto & fetched_column_from_storage = fetched_columns_from_storage[attribute_index];
        fetched_column_from_storage->reserve(requested_keys.size());
    }

    size_t fetched_key_index = 0;

    Columns block_key_columns;
    size_t dictionary_keys_size = dict_struct.getKeysNames().size();
    block_key_columns.reserve(dictionary_keys_size);

    BlockIO io = loadKeys(requested_keys, key_columns);

    Stopwatch watch;
    size_t block_num = 0;
    size_t rows_num = 0;

    io.executeWithCallbacks([&]()
    {
        QueryPipeline pipeline(getSourcePipe(io.pipeline, use_async_executor));
        PullingPipelineExecutor executor(pipeline);

        Block block;
        while (executor.pull(block))
        {
            if (block.empty())
                continue;

            ++block_num;
            rows_num += block.rows();
            removeSpecialColumnRepresentations(block);

            /// Split into keys columns and attribute columns
            for (size_t i = 0; i < dictionary_keys_size; ++i)
                block_key_columns.emplace_back(block.safeGetByPosition(i).column);

            DictionaryKeysExtractor<dictionary_key_type> block_keys_extractor(
                block_key_columns, arena_holder.getComplexKeyArena());
            auto block_keys = block_keys_extractor.extractAllKeys();

            for (size_t attribute_index = 0; attribute_index < request.attributesSize(); ++attribute_index)
            {
                if (!request.shouldFillResultColumnWithIndex(attribute_index))
                    continue;

                const auto & block_column = block.safeGetByPosition(dictionary_keys_size + attribute_index).column;
                fetched_columns_from_storage[attribute_index]->insertRangeFrom(*block_column, 0, block_keys.size());
            }

            for (size_t block_key_index = 0; block_key_index < block_keys.size(); ++block_key_index)
            {
                auto block_key = block_keys[block_key_index];
                key_to_fetched_index[block_key] = fetched_key_index;
                ++fetched_key_index;
            }

            block_key_columns.clear();
        }
    });

    LOG_DEBUG(getLogger("DirectDictionary"), "read {} blocks with {} rows from pipeline in {} ms",
        block_num, rows_num, watch.elapsedMilliseconds());

    Field value_to_insert;

    size_t requested_keys_size = requested_keys.size();

    auto result_columns = request.makeAttributesResultColumns();

    size_t keys_found = 0;

    IColumn::Filter * default_mask = nullptr;
    if (is_short_circuit)
        default_mask= &std::get<RefFilter>(defaults_or_filter).get();

    bool mask_filled = false;
    for (size_t attribute_index = 0; attribute_index < result_columns.size(); ++attribute_index)
    {
        if (!request.shouldFillResultColumnWithIndex(attribute_index))
            continue;

        auto & result_column = result_columns[attribute_index];

        const auto & fetched_column_from_storage = fetched_columns_from_storage[attribute_index];

        result_column->reserve(requested_keys_size);

        if (default_mask && !mask_filled)
            default_mask->resize(requested_keys_size);

        for (size_t requested_key_index = 0; requested_key_index < requested_keys_size; ++requested_key_index)
        {
            const auto requested_key = requested_keys[requested_key_index];
            const auto * it = key_to_fetched_index.find(requested_key);

            if (it)
            {
                fetched_column_from_storage->get(it->getMapped(), value_to_insert);
                ++keys_found;

                if (default_mask && !mask_filled)
                    (*default_mask)[requested_key_index] = 0;

                result_column->insert(value_to_insert);
            }
            else
            {
                if (default_mask)
                {
                    if (!mask_filled)
                        (*default_mask)[requested_key_index] = 1;

                    result_column->insertDefault();
                }
                else
                {
                    const auto & default_value_provider = request.defaultValueProviderAtIndex(attribute_index);
                    value_to_insert = default_value_provider.getDefaultValue(requested_key_index);
                    result_column->insert(value_to_insert);
                }
            }
        }

        mask_filled = true;
    }

    query_count.fetch_add(requested_keys_size, std::memory_order_relaxed);
    found_count.fetch_add(keys_found, std::memory_order_relaxed);

    return request.filterRequestedColumns(result_columns);
}

template <DictionaryKeyType dictionary_key_type>
ColumnPtr DirectDictionary<dictionary_key_type>::getColumn(
    const std::string & attribute_name,
    const DataTypePtr & attribute_type,
    const Columns & key_columns,
    const DataTypes & key_types,
    DefaultOrFilter default_or_filter) const
{
    bool is_short_circuit = std::holds_alternative<RefFilter>(default_or_filter);
    chassert(is_short_circuit || std::holds_alternative<RefDefault>(default_or_filter));

    if (is_short_circuit)
    {
        IColumn::Filter & default_mask = std::get<RefFilter>(default_or_filter).get();
        return getColumns({attribute_name}, {attribute_type}, key_columns, key_types, default_mask).front();
    }

    const ColumnPtr & default_values_column = std::get<RefDefault>(default_or_filter).get();
    const Columns & columns = Columns({default_values_column});
    return getColumns({attribute_name}, {attribute_type}, key_columns, key_types, columns).front();
}

template <DictionaryKeyType dictionary_key_type>
ColumnUInt8::Ptr DirectDictionary<dictionary_key_type>::hasKeys(
    const Columns & key_columns,
    const DataTypes & key_types [[maybe_unused]]) const
{
    if constexpr (dictionary_key_type == DictionaryKeyType::Complex)
        dict_struct.validateKeyTypes(key_types);

    DictionaryKeysArenaHolder<dictionary_key_type> arena_holder;
    DictionaryKeysExtractor<dictionary_key_type> requested_keys_extractor(key_columns, arena_holder.getComplexKeyArena());
    auto requested_keys = requested_keys_extractor.extractAllKeys();
    size_t requested_keys_size = requested_keys.size();

    HashMap<KeyType, PaddedPODArray<size_t>> requested_key_to_index;
    requested_key_to_index.reserve(requested_keys_size);

    for (size_t i = 0; i < requested_keys.size(); ++i)
    {
        auto requested_key = requested_keys[i];
        requested_key_to_index[requested_key].push_back(i);
    }

    auto result = ColumnUInt8::create(requested_keys_size, false);
    auto & result_data = result->getData();

    Columns block_key_columns;
    size_t dictionary_keys_size = dict_struct.getKeysNames().size();
    block_key_columns.reserve(dictionary_keys_size);

    BlockIO io = loadKeys(requested_keys, key_columns);

    size_t keys_found = 0;

    io.executeWithCallbacks([&]()
    {
        QueryPipeline pipeline(getSourcePipe(io.pipeline, use_async_executor));
        PullingPipelineExecutor executor(pipeline);

        Block block;
        while (executor.pull(block))
        {
            /// Materialize special representations of the keys (e.g. `Sparse` or automatic `LowCardinality`)
            /// like `getColumns` does, so that the keys extractor sees columns matching their data types.
            removeSpecialColumnRepresentations(block);

            /// Split into keys columns and attribute columns
            for (size_t i = 0; i < dictionary_keys_size; ++i)
                block_key_columns.emplace_back(block.safeGetByPosition(i).column);

            DictionaryKeysExtractor<dictionary_key_type> block_keys_extractor(block_key_columns, arena_holder.getComplexKeyArena());
            size_t block_keys_size = block_keys_extractor.getKeysSize();

            for (size_t i = 0; i < block_keys_size; ++i)
            {
                auto block_key = block_keys_extractor.extractCurrentKey();

                const auto * it = requested_key_to_index.find(block_key);

                /// Never trust the answer of the source: it is an independent party, and it can be buggy or malicious.
                /// It can return a key that was not requested at all, e.g. the whole table instead of the requested keys,
                /// or a key that is not byte-identical to the requested one, e.g. `0` for `-0.0` or the canonical NaN
                /// for another NaN. Such keys are ignored, as in `getColumns`.
                if (!it)
                {
                    block_keys_extractor.rollbackCurrentKey();
                    continue;
                }

                auto & result_data_found_indexes = it->getMapped();
                for (size_t result_data_found_index : result_data_found_indexes)
                {
                    /// block_keys_size cannot be used, due to duplicates.
                    keys_found += !result_data[result_data_found_index];
                    result_data[result_data_found_index] = true;
                }

                block_keys_extractor.rollbackCurrentKey();
            }

            block_key_columns.clear();
        }

    });

    query_count.fetch_add(requested_keys_size, std::memory_order_relaxed);
    found_count.fetch_add(keys_found, std::memory_order_relaxed);

    return result;
}

template <DictionaryKeyType dictionary_key_type>
ColumnPtr DirectDictionary<dictionary_key_type>::getHierarchy(
    ColumnPtr key_column,
    const DataTypePtr & key_type) const
{
    if (dictionary_key_type == DictionaryKeyType::Simple)
    {
        size_t keys_found = 0;
        auto result = getKeysHierarchyDefaultImplementation(this, key_column, key_type, keys_found);
        query_count.fetch_add(key_column->size(), std::memory_order_relaxed);
        found_count.fetch_add(keys_found, std::memory_order_relaxed);
        return result;
    }
    return nullptr;
}

template <DictionaryKeyType dictionary_key_type>
ColumnUInt8::Ptr DirectDictionary<dictionary_key_type>::isInHierarchy(
    ColumnPtr key_column,
    ColumnPtr in_key_column,
    const DataTypePtr & key_type) const
{
    if (dictionary_key_type == DictionaryKeyType::Simple)
    {
        size_t keys_found = 0;
        auto result = getKeysIsInHierarchyDefaultImplementation(this, key_column, in_key_column, key_type, keys_found);
        query_count.fetch_add(key_column->size(), std::memory_order_relaxed);
        found_count.fetch_add(keys_found, std::memory_order_relaxed);
        return result;
    }
    return nullptr;
}

template <typename TExecutor = PullingPipelineExecutor>
class SourceFromQueryPipeline : public ISource
{
public:
    explicit SourceFromQueryPipeline(QueryPipeline & pipeline_)
        : ISource(std::make_shared<const Block>(pipeline_.getSharedHeader()->cloneEmpty()))
        , executor(std::in_place, pipeline_)
    {
        pipeline_.setConcurrencyControl(false);
    }

    explicit SourceFromQueryPipeline(BlockIO io)
        : ISource(std::make_shared<const Block>(io.pipeline.getSharedHeader()->cloneEmpty()))
        , io_holder(std::move(io))
        , executor(std::in_place, io_holder->pipeline)
    {
        io_holder->pipeline.setConcurrencyControl(false);
    }

    std::string getName() const override
    {
        return std::is_same_v<PullingAsyncPipelineExecutor, TExecutor> ? "SourceFromQueryPipelineAsync" : "SourceFromQueryPipeline";
    }

    Chunk generate() override
    {
        try
        {
            Chunk chunk;
            while (executor->pull(chunk))
            {
                if (chunk)
                    return chunk;
            }
        }
        catch (...)
        {
            if (io_holder)
            {
                executor.reset();
                io_holder->onException();
            }
            throw;
        }

        if (io_holder)
        {
            executor.reset();
            io_holder->onFinish();
        }
        return {};
    }

private:
    /// DirectDictionary<...>::read does not execute the pipeline it receives from the source itself.
    /// It returns it to be executed by the caller instead.
    /// And we need to retain the BlockIO object until the pipeline has been executed because:
    /// * We count on it holding the context and the query scope.
    /// * We need to run BlockIO::onFinish or BlockIO::onException.
    std::optional<BlockIO> io_holder;

    /// Reset before `io_holder` tears its pipeline down: the executor shares the pipeline's processors,
    /// and they must not outlive the table locks that `onFinish` / `onException` release.
    std::optional<TExecutor> executor;
};

Pipe getSourcePipe(QueryPipeline & pipeline, const bool use_async_executor)
{
    if (use_async_executor)
        return Pipe(std::make_shared<SourceFromQueryPipeline<PullingAsyncPipelineExecutor>>(pipeline));
    return Pipe(std::make_shared<SourceFromQueryPipeline<PullingPipelineExecutor>>(pipeline));
}

template <DictionaryKeyType dictionary_key_type>
BlockIO DirectDictionary<dictionary_key_type>::loadKeys(const PaddedPODArray<KeyType> & requested_keys, const Columns & key_columns) const
{
    if constexpr (dictionary_key_type == DictionaryKeyType::Simple)
    {
        VectorWithMemoryTracking<UInt64> ids(requested_keys.begin(), requested_keys.end());
        return source_ptr->loadIds(ids);
    }

    VectorWithMemoryTracking<size_t> requested_rows(requested_keys.size());
    iota(requested_rows.data(), requested_keys.size(), size_t(0));

    return source_ptr->loadKeys(key_columns, requested_rows);
}

template <DictionaryKeyType dictionary_key_type>
Pipe DirectDictionary<dictionary_key_type>::read(const Names & /* column_names */, size_t /* max_block_size */, size_t /* num_streams */) const
{
    BlockIO io;
    io = source_ptr->loadAll();

    return Pipe(std::make_shared<SourceFromQueryPipeline<>>(std::move(io)));
}

template <DictionaryKeyType dictionary_key_type>
void DirectDictionary<dictionary_key_type>::applySettings(const Settings & settings)
{
    if (const auto * clickhouse_source = dynamic_cast<const ClickHouseDictionarySource *>(source_ptr.get()))
    {
        /// Only applicable for CLICKHOUSE dictionary source.
        use_async_executor = settings[Setting::dictionary_use_async_executor] && clickhouse_source->isLocal();
    }
}

namespace
{
    template <DictionaryKeyType dictionary_key_type>
    DictionaryPtr createDirectDictionary(
        const std::string & full_name,
        const DictionaryStructure & dict_struct,
        const Poco::Util::AbstractConfiguration & config,
        const std::string & config_prefix,
        DictionarySourcePtr source_ptr,
        ContextPtr global_context,
        bool /* created_from_ddl */)
    {
        const auto * layout_name = dictionary_key_type == DictionaryKeyType::Simple ? "direct" : "complex_key_direct";

        if constexpr (dictionary_key_type == DictionaryKeyType::Simple)
        {
            if (dict_struct.key)
                throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                    "'key' is not supported for dictionary of layout '{}'",
                    layout_name);
        }
        else
        {
            if (dict_struct.id)
                throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                    "'id' is not supported for dictionary of layout '{}'",
                    layout_name);
        }

        if (dict_struct.range_min || dict_struct.range_max)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "{}: elements .structure.range_min and .structure.range_max should be defined only "
                "for a dictionary of layout 'range_hashed'",
                full_name);

        const auto dict_id = StorageID::fromDictionaryConfig(config, config_prefix);

        if (config.has(config_prefix + ".lifetime.min") || config.has(config_prefix + ".lifetime.max"))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "'lifetime' parameter is redundant for the dictionary' of layout '{}'",
                layout_name);

        auto dictionary = std::make_unique<DirectDictionary<dictionary_key_type>>(dict_id, dict_struct, std::move(source_ptr));

        auto context = copyContextAndApplySettingsFromDictionaryConfig(global_context, config, config_prefix);
        dictionary->applySettings(context->getSettingsRef());

        return dictionary;
    }
}

template class DirectDictionary<DictionaryKeyType::Simple>;
template class DirectDictionary<DictionaryKeyType::Complex>;

void registerDictionaryDirect(DictionaryFactory & factory);
void registerDictionaryDirect(DictionaryFactory & factory)
{
    factory.registerLayout("direct", createDirectDictionary<DictionaryKeyType::Simple>, false, true, Documentation{
        .description = R"DOCS_MD(
# direct dictionary layout

## direct {#direct}

The dictionary is not stored in memory and directly goes to the source during the processing of a request.

The dictionary key has the [UInt64](/reference/data-types/int-uint) type.

Only a lookup is selective. `dictGet` and the other dictionary functions query the source for the requested keys, but reading the dictionary **as a table** is not a keyed fetch: `SELECT ... FROM <dictionary> WHERE key IN (...)` reads the whole source and filters the result afterwards, because the key filter is not pushed down into the dictionary. Use the dictionary functions when you want the source to be queried for particular keys.

All types of [sources](/reference/statements/create/dictionary/sources/overview#dictionary-sources), except local files, are supported.

Configuration example:

<Tabs>
<Tab title="DDL">

```sql
LAYOUT(DIRECT())
```

</Tab>
<Tab title="Configuration file">

```xml
<layout>
  <direct />
</layout>
```

</Tab>
</Tabs>
<br/>

## complex_key_direct {#complex_key_direct}

This type of storage is for use with composite [keys](/reference/statements/create/dictionary/attributes#composite-key). Similar to `direct`.
)DOCS_MD",
        .syntax = "LAYOUT(DIRECT())",
        .related = {"cache"}});
    factory.registerLayout("complex_key_direct", createDirectDictionary<DictionaryKeyType::Complex>, true, true, Documentation{
        .description = "Like `direct`, but supports composite keys. As with `direct`, a table read of the dictionary "
                       "reads the whole source and filters afterwards; only the dictionary functions query the source for particular keys.",
        .syntax = "LAYOUT(COMPLEX_KEY_DIRECT())",
        .related = {"direct"}});
}


}
