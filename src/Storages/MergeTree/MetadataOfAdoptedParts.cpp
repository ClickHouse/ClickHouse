#include <Storages/MergeTree/MetadataOfAdoptedParts.h>

#include <Databases/LoadingStrictnessLevel.h>
#include <Interpreters/Context.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Storages/IndicesDescription.h>
#include <Storages/KeyDescription.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/ProjectionsDescription.h>
#include <Common/Exception.h>
#include <Common/quoteString.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
}

StorageMetadataPtr getMetadataOfAdoptedParts(const ASTCreateQuery & create_query, ContextPtr context)
{
    const auto table_name = create_query.getTable();

    if (!create_query.storage || !create_query.storage->engine || !create_query.storage->engine->name.ends_with("MergeTree"))
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "The data parts of table {} cannot be added to another table: it has the engine {}, "
            "and only the tables of the MergeTree family have data parts",
            backQuoteIfNeed(table_name),
            create_query.storage && create_query.storage->engine ? create_query.storage->engine->name : "of another kind");

    if (!create_query.columns_list || !create_query.columns_list->columns)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The definition of table {} has no columns", backQuoteIfNeed(table_name));

    const auto & storage_def = *create_query.storage;
    const auto & columns_def = *create_query.columns_list;

    ASTPtr partition_by = storage_def.partition_by ? storage_def.partition_by->ptr() : nullptr;
    ASTPtr primary_key = storage_def.primary_key ? storage_def.primary_key->ptr() : (columns_def.primary_key ? columns_def.primary_key->ptr() : nullptr);
    /// PRIMARY KEY without ORDER BY is considered as ORDER BY.
    ASTPtr order_by = storage_def.order_by ? storage_def.order_by->ptr() : primary_key;

    /// A table with the old syntax, `MergeTree(date, (key), 8192)`: the names of its data parts have the range of dates.
    if (!order_by)
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "The data parts of table {} cannot be added to another table: it is defined without ORDER BY, with the old syntax",
            backQuoteIfNeed(table_name));

    auto metadata = std::make_shared<StorageInMemoryMetadata>();
    metadata->setColumns(InterpreterCreateQuery::getColumnsDescription(columns_def, context, LoadingStrictnessLevel::ATTACH));

    /// The keys are made as the engine makes them, see `registerStorageMergeTree.cpp`.
    metadata->partition_key = KeyDescription::getKeyFromAST(partition_by, metadata->columns, MergeTreeData::createVirtuals(nullptr), context);
    metadata->virtuals = MergeTreeData::createVirtuals(&metadata->partition_key);

    metadata->sorting_key = KeyDescription::getKeyFromAST(order_by, metadata->columns, metadata->virtuals, context);

    if (primary_key)
    {
        metadata->primary_key
            = KeyDescription::getPrimaryKeyFromAST(primary_key, metadata->sorting_key, metadata->columns, metadata->virtuals, context);
    }
    else
    {
        metadata->primary_key = KeyDescription::getKeyFromAST(order_by, metadata->columns, metadata->virtuals, context);
        metadata->primary_key.definition_ast = nullptr;
    }

    if (columns_def.indices)
    {
        for (const auto & index : columns_def.indices->children)
            metadata->secondary_indices.push_back(
                IndexDescription::getIndexFromAST(
                    index,
                    metadata->columns,
                    /* is_implicitly_created= */ false,
                    /* escape_filenames= */ true,
                    context,
                    /* validate_expressions= */ false));
    }

    if (columns_def.projections)
    {
        for (const auto & projection : columns_def.projections->children)
            metadata->projections.add(
                ProjectionDescription::getProjectionFromAST(projection, metadata->columns, &metadata->partition_key, context));
    }

    return metadata;
}

}
