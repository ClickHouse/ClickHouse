#include <Interpreters/InterpreterHypotheticalIndexQuery.h>

#include <Access/Common/AccessFlags.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/HypotheticalObjectStore.h>
#include <Interpreters/InterpreterFactory.h>
#include <Parsers/ASTHypotheticalIndexQuery.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTIndexDeclaration.h>
#include <Core/Settings.h>
#include <Parsers/ASTFunction.h>
#include <Storages/IStorage.h>
#include <Storages/IndicesDescription.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Storages/StorageProxy.h>
#include <Disks/IDisk.h>

#include <fmt/ranges.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
    extern const int SUPPORT_IS_DISABLED;
}

namespace Setting
{
    extern const SettingsBool allow_suspicious_indices;
}

BlockIO InterpreterHypotheticalIndexQuery::execute()
{
    const auto & query = query_ptr->as<ASTHypotheticalIndexQuery &>();
    auto context = getContext();

    if (query.kind == ASTHypotheticalIndexQuery::DropAll)
    {
        context->getHypotheticalObjectStore().clear();
        return {};
    }

    /// Indexes need `SELECT` on their columns, which is checked once the index is built. Before that, the table lookup
    /// and the checks of its engine would reveal the existence and the engine of a table the user cannot see, both
    /// when creating and when dropping, so require the table to be visible first (any grant on it implies this).
    context->checkAccess(AccessType::SHOW_TABLES, context->resolveDatabase(query.getDatabase()), query.getTable());
    /// the build of the index resolves its expression over the whole table, so its errors can name any column
    if (query.kind == ASTHypotheticalIndexQuery::Create)
        context->checkAccess(AccessType::SHOW_COLUMNS, context->resolveDatabase(query.getDatabase()), query.getTable());

    auto table_id = context->resolveStorageID(StorageID(query.getDatabase(), query.getTable()));
    auto table = DatabaseCatalog::instance().getTable(table_id, context);
    auto & store = context->getHypotheticalObjectStore();

    /// Dropping only forgets a session entry, so it must not load a lazily loaded table.
    if (query.kind == ASTHypotheticalIndexQuery::Drop)
    {
        auto index_name = query.index_name->as<ASTIdentifier &>().name();
        store.remove(table_id, index_name, query.if_exists);
        return {};
    }

    table = resolveStorageProxyLoading(table);
    const auto * merge_tree = castStorage<MergeTreeData>(table, DeferredTable::Load).get();
    if (!merge_tree)
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Hypothetical indexes are only supported for MergeTree family tables, got {}",
            table->getName());

    /// The store keys entries by UUID; without one (Ordinary databases) a stored
    /// index would never match later lookups, so reject it up front
    if (table_id.uuid == UUIDHelpers::Nil)
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Hypothetical indexes require a table with a UUID (Atomic database); {}.{} has none",
            table_id.getDatabaseName(),
            table_id.getTableName());

    /// CREATE HYPOTHETICAL INDEX
    const auto & index_ast = query.index_decl->as<ASTIndexDeclaration &>();
    auto metadata = table->getInMemoryMetadataPtr(context, /* bypass_metadata_cache = */ false);

    /// `IF NOT EXISTS` must short-circuit before building/validating the descriptor,
    /// matching `ALTER TABLE ... ADD INDEX IF NOT EXISTS`. The name is taken if a
    /// hypothetical index already uses it or a real secondary index does
    if (query.if_not_exists)
    {
        for (const auto & existing : store.getForTable(table_id))
            if (existing.name == index_ast.name)
                return {};
        if (metadata->getSecondaryIndices().has(index_ast.name))
            return {};
    }

    auto index_desc = IndexDescription::getIndexFromAST(
        query.index_decl,
        metadata->getColumns(),
        /* is_implicitly_created = */ false,
        /* escape_filenames = */ true,
        context);

    /// Empirical estimation reads the index's columns, so require column-level
    /// SELECT — otherwise a user with table-level access could infer a restricted
    /// column's distribution from the reported skip ratio.
    if (index_desc.expression)
        context->checkAccess(
            AccessType::SELECT,
            table_id,
            metadata->getColumns().getColumnNamesForSelectAccessCheck(index_desc.expression->getRequiredColumns(), context, table_id));

    /// fail closed before the validation, which analyzes the arguments: a new index type is rejected until someone checks it
    static constexpr std::string_view supported_types[]
        {"bloom_filter", "minmax", "ngrambf_v1", "set", "sparse_grams", "tokenbf_v1"};
    if (!std::ranges::contains(supported_types, index_desc.type))
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Hypothetical indexes of type '{}' are not supported. Supported types: {}",
            index_desc.type,
            fmt::join(supported_types, ", "));

    /// validate() must run before get(): index creators assume their arguments were already
    /// validated and read them unguarded (e.g. set/bloom_filter index.arguments->children[0]),
    /// so calling get() on an unvalidated user AST can dereference absent arguments.
    MergeTreeIndexFactory::instance().validate(index_desc, /* attach = */ false, *merge_tree->getSettings());

    /// some argument checks live in the creator, not the validator (tokenizer bounds for
    /// sparse_grams), so construct once here instead of failing later inside EXPLAIN WHATIF
    MergeTreeIndexFactory::instance().get(metadata, index_desc, *merge_tree->getSettings());

    /// Old-syntax MergeTree rejects `ALTER TABLE ... ADD INDEX`, so reject it here too.
    if (!merge_tree->is_custom_partitioned)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Hypothetical indexes are not supported for tables with the old MergeTree syntax");

    /// Mirror `checkAlterIsPossible`: `ALTER TABLE ... ADD INDEX` is rejected on immutable
    /// (no-hard-link) disks, so accepting one here would let EXPLAIN WHATIF report a benefit
    /// for an index the user could never materialize on that table.
    for (const auto & disk : merge_tree->getDisks())
        if (!disk->supportsHardLinks())
            throw Exception(
                ErrorCodes::SUPPORT_IS_DISABLED,
                "Hypothetical indexes are not supported on immutable disk '{}'",
                disk->getName());

    /// Mirror real ADD INDEX: the `auto_minmax_index_` prefix is reserved when
    /// implicit minmax indexes are enabled.
    const bool using_auto_minmax_index =
           metadata->add_minmax_index_for_numeric_columns
        || metadata->add_minmax_index_for_string_columns
        || metadata->add_minmax_index_for_temporal_columns
        || metadata->add_minmax_index_for_block_number_column
        || metadata->add_minmax_index_for_block_offset_column;
    if (using_auto_minmax_index && index_desc.name.starts_with(IMPLICITLY_ADDED_MINMAX_INDEX_PREFIX))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Cannot add hypothetical index {} because it uses a reserved index name",
            index_desc.name);

    for (const auto & existing : metadata->getSecondaryIndices())
    {
        if (existing.name == index_desc.name)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Hypothetical index '{}' conflicts with an existing secondary index on {}.{}",
                index_desc.name,
                table_id.getDatabaseName(),
                table_id.getTableName());
    }

    if (!context->getSettingsRef()[Setting::allow_suspicious_indices])
    {
        ASTPtr index_expression = index_ast.getExpression();
        if (const auto * index_function = index_expression ? index_expression->as<ASTFunction>() : nullptr)
            checkSuspiciousIndices(index_function);
    }

    store.add(table_id, index_desc, query.if_not_exists);
    return {};
}

void registerInterpreterHypotheticalIndexQuery(InterpreterFactory & factory);

void registerInterpreterHypotheticalIndexQuery(InterpreterFactory & factory)
{
    auto create_fn = [](const InterpreterFactory::Arguments & args)
    {
        return std::make_unique<InterpreterHypotheticalIndexQuery>(args.query, args.context);
    };
    factory.registerInterpreter("InterpreterHypotheticalIndexQuery", create_fn);
}

}
