#if (defined(__ELF__) && !defined(OS_FREEBSD)) || defined(OS_DARWIN)

#include <base/demangle.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Storages/System/StorageSystemSymbols.h>
#include <Storages/System/getQueriedColumnsMaskAndHeader.h>
#include <Access/ContextAccess.h>
#include <Interpreters/Context.h>
#include <Interpreters/InstrumentationManager.h>
#include <Processors/ISource.h>
#include <QueryPipeline/Pipe.h>
#include <Common/SymbolIndex.h>


namespace DB
{


StorageSystemSymbols::StorageSystemSymbols(const StorageID & table_id_)
    : StorageWithCommonVirtualColumns(table_id_)
{
    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(ColumnsDescription(
    {
        {"symbol", make_intrusive<DataTypeString>(), "Symbol name in the binary. It is mangled. You can apply demangle(symbol) to obtain a readable name."},
#if USE_XRAY
        {"symbol_demangled", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()), "Demangled symbol used for XRay instrumentation."},
        {"function_id", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeInt32>()), "Function ID in the XRay instrumentation map."},
#endif
        {"address_begin", make_intrusive<DataTypeUInt64>(), "Start address of the symbol, as an offset inside the main executable."},
        {"address_end", make_intrusive<DataTypeUInt64>(), "End address of the symbol, as an offset inside the main executable."},
    }));
    storage_metadata.setVirtuals(createVirtuals());
    setInMemoryMetadata(storage_metadata);
}

VirtualColumnsDescription StorageSystemSymbols::createVirtuals()
{
    VirtualColumnsDescription desc;
    desc.addEphemeral("_table", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    desc.addEphemeral("_database", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    return desc;
}


namespace
{

class SymbolsBlockSource final : public ISource
{
private:
    SymbolIndex::SymbolIterator iterator;
    bool iteration_finished = false;
    std::vector<UInt8> columns_mask;
    UInt64 max_block_size;

public:
    SymbolsBlockSource(
        const SymbolIndex & symbol_index,
        std::vector<UInt8> columns_mask_,
        Block header,
        UInt64 max_block_size_)
        : ISource(std::make_shared<const Block>(std::move(header)))
        , iterator(symbol_index.iterateSymbols()), columns_mask(std::move(columns_mask_)), max_block_size(max_block_size_)
    {
    }

    String getName() const override { return "Symbols"; }

protected:
    Chunk generate() override
    {
        if (iteration_finished)
            return {};

        MutableColumns res_columns = getPort().getHeader().cloneEmptyColumns();

#if USE_XRAY
        /// Loading the instrumentation map demangles every instrumented function, so do it only when an XRay column is read.
        const bool read_xray_columns = columns_mask[1] || columns_mask[2];
        const auto * instrumentation_functions = read_xray_columns ? &InstrumentationManager::instance().getFunctions() : nullptr;
#endif

        size_t rows_count = 0;
        while (rows_count < max_block_size)
        {
            const SymbolIndex::Symbol * symbol = nullptr;
            std::string_view symbol_name;
            if (!iterator.next(symbol, symbol_name))
            {
                iteration_finished = true;
                break;
            }

            size_t src_index = 0;
            size_t res_index = 0;

            if (columns_mask[src_index])
            {
                res_columns[res_index]->insertData(symbol_name.empty() ? "" : symbol_name.data(), symbol_name.size());
                ++res_index;
            }
            ++src_index;
#if USE_XRAY
            /// Demangling every symbol dominates the scan, so skip it unless an XRay column is read.
            if (read_xray_columns)
            {
                const char * symbol_name_c_string = SymbolIndex::instance().getSymbolNameCString(*symbol);
                const auto function_name = *symbol_name_c_string ? demangle(symbol_name_c_string) : String{};
                const auto instrumentation_function = instrumentation_functions->get<InstrumentationManager::FunctionName>().find(function_name);

                /// Not every function is instrumented, so we need to look for those which are.
                if (instrumentation_function != instrumentation_functions->get<InstrumentationManager::FunctionName>().end())
                {
                    if (columns_mask[src_index])
                    {
                        res_columns[res_index]->insert(instrumentation_function->function_name);
                        ++res_index;
                    }
                    ++src_index;
                    if (columns_mask[src_index])
                    {
                        res_columns[res_index]->insert(instrumentation_function->function_id);
                        ++res_index;
                    }
                    ++src_index;
                }
                else
                {
                    if (columns_mask[src_index])
                    {
                        res_columns[res_index]->insert(Field());
                        ++res_index;
                    }
                    ++src_index;
                    if (columns_mask[src_index])
                    {
                        res_columns[res_index]->insert(Field());
                        ++res_index;
                    }
                    ++src_index;
                }
            }
            else
                src_index += 2;
#endif
            if (columns_mask[src_index])
            {
                res_columns[res_index]->insert(reinterpret_cast<uintptr_t>(symbol->offset_begin));
                ++res_index;
            }
            ++src_index;
            if (columns_mask[src_index])
            {
                res_columns[res_index]->insert(reinterpret_cast<uintptr_t>(symbol->offset_end));
                ++res_index;
            }
            ++src_index;

            ++rows_count;
        }

        if (!rows_count)
            return {};
        return Chunk(std::move(res_columns), rows_count);
    }
};

}


Pipe StorageSystemSymbols::read(
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & /* query_info */,
    ContextPtr context,
    QueryProcessingStage::Enum /*processed_stage*/,
    const size_t max_block_size,
    const size_t /*num_streams*/)
{
    context->getAccess()->checkAccess(AccessType::INTROSPECTION);

    storage_snapshot->check(column_names);
    Block sample_block = storage_snapshot->metadata->getSampleBlock();
    auto [columns_mask, res_block] = getQueriedColumnsMaskAndHeader(sample_block, column_names);

    const auto & symbol_index = SymbolIndex::instance();

    return Pipe(std::make_shared<SymbolsBlockSource>(
        symbol_index, std::move(columns_mask), std::move(res_block), max_block_size));
}

}


/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemSymbols) }

#endif
