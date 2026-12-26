#include <algorithm>
#include <cctype>
#include <functional>
#include <memory>
#include <utility>
#include <Interpreters/Cache/VectorQueryPlanCache.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Functions/FunctionFactory.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/StorageID.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTDeleteQuery.h>
#include <Parsers/ASTDictionary.h>
#include <Parsers/ASTDropQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTOptimizeQuery.h>
#include <Parsers/ASTSystemQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTFunctionWithKeyValueArguments.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTUpdateQuery.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTQueryWithTableAndOutput.h>
#include <Parsers/ASTRenameQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/IAST.h>
#include <Parsers/IParser.h>
#include <Parsers/TokenIterator.h>
#include <Parsers/parseDatabaseAndTableName.h>
#include <Common/Logger.h>
#include <Common/ProfileEvents.h>
#include <Common/assert_cast.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/StorageSnapshot.h>
#include <Common/SipHash.h>
#include <Common/TTLCachePolicy.h>
#include <Common/CurrentMetrics.h>
#include <Common/FieldVisitorToString.h>
#include <Common/formatReadable.h>
#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>
#include <Common/quoteString.h>
#include <Core/Settings.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <base/defines.h>

namespace ProfileEvents
{
    extern const Event VectorQueryPlanCacheVersionInvalidations;
    extern const Event VectorQueryPlanCacheDataRefresh;
    extern const Event VectorQueryPlanCacheDataRefreshFailures;
    extern const Event VectorQueryPlanCacheCloneFailures;
    extern const Event VectorQueryPlanCacheHits;
    extern const Event VectorQueryPlanCacheMisses;
}

namespace CurrentMetrics
{
    extern const Metric VectorQueryPlanCacheBytes;
    extern const Metric VectorQueryPlanCacheEntries;
}

namespace DB
{

namespace Setting
{
    extern const SettingsString vector_query_plan_cache_tag;
    extern const SettingsBool vector_query_plan_cache_single_flight_refresh;
    extern const SettingsBool vector_query_plan_cache_data_version_check;
}

namespace
{

bool containsTextIndexRead(QueryPlan & plan)
{
    auto * root = plan.getRootNode();
    if (!root)
        return false;

    std::vector<QueryPlan::Node *> stack;
    stack.push_back(root);
    std::unordered_set<QueryPlan::Node *> visited;

    while (!stack.empty())
    {
        auto * node = stack.back();
        stack.pop_back();

        if (!node || !visited.insert(node).second)
            continue;

        if (const auto * read_from_merge_tree = typeid_cast<const ReadFromMergeTree *>(node->step.get());
            read_from_merge_tree && read_from_merge_tree->hasTextIndexInMetadata())
            return true;

        for (auto * child : node->children)
            stack.push_back(child);
    }

    return false;
}

void collectDataVersionsFromNode(
    const QueryPlan::Node * node,
    bool & versionable,
    std::vector<TableDataVersion> & versions)
{
    /// A non-versionable source makes the whole plan non-versionable, so stop instead of walking
    /// and copying versions from the remaining subtree.
    if (!node || !versionable)
        return;

    if (const auto * step = node->step.get())
    {
        if (dynamic_cast<const ISourceStep *>(step))
        {
            if (const auto * read_from_merge_tree = dynamic_cast<const ReadFromMergeTree *>(step))
            {
                const DataVersion version = read_from_merge_tree->getDataVersion();
                if (version == DataVersion{})
                {
                    versionable = false;
                    return;
                }
                versions.push_back({read_from_merge_tree->getStorageID().uuid, version, read_from_merge_tree->getStorageMetadata()});
            }
            else
            {
                versionable = false;
                return;
            }
        }
    }

    for (const auto * child : node->children)
        collectDataVersionsFromNode(child, versionable, versions);
}

/// A late writer must not replace a newer template. Fingerprint-only changes still require
/// refresh, but contribute no sequence increments to the invalidation count.
std::optional<UInt64> computeVersionAdvance(
    const std::vector<TableDataVersion> & previous, const std::vector<TableDataVersion> & next)
{
    UInt64 advance = 0;
    for (const auto & table : next)
    {
        auto old = std::ranges::find(previous, table.table_uuid, &TableDataVersion::table_uuid);
        if (old == previous.end())
            continue;
        if (table.version.version < old->version.version)
            return std::nullopt;
        advance += table.version.version - old->version.version;
    }
    return advance;
}

bool isQueryPlanCacheRelatedSetting(const String & setting_name)
{
    /// Checked and unchecked readers must not share a versioned plan after DML.
    if (setting_name == "vector_query_plan_cache_data_version_check")
        return false;

    // Cache controls (size, TTL, min duration, the plan/tree level switch)
    // do not change how a plan is built, so they must not fragment the key. `vector_query_plan_cache_tag`
    // is a key component on its own and is compared explicitly.
    return (setting_name.find("query_plan_cache") != String::npos && setting_name != "vector_query_plan_cache_tag")
        || setting_name == "vector_only_cache_query_plan";
}

std::vector<std::pair<String, String>> getRelevantSettings(const Settings & settings)
{
    // Build a stable, deterministic list of settings that can influence planning decisions.
    SettingsChanges changed_settings = settings.changes();
    std::vector<std::pair<String, String>> changed_settings_sorted; /// (name, value)
    changed_settings_sorted.reserve(16);
    for (const auto & setting : changed_settings)
    {
        const String & name = setting.name;
        const String & value = applyVisitor(FieldVisitorToString(), setting.value);
        if (!isQueryPlanCacheRelatedSetting(name) && name != "allow_experimental_analyzer" && name != "use_query_cache")
            changed_settings_sorted.push_back({name, value});
    }
    std::sort(changed_settings_sorted.begin(), changed_settings_sorted.end(), [](auto & lhs, auto & rhs) { return lhs.first < rhs.first; });
    return changed_settings_sorted;
}

String getCanonicalTableName(const StorageID & table_id)
{
    // The reverse invalidation index stores unquoted `db.table` names so entries
    // created by different call sites still compare by a single canonical form.
    return table_id.getFullNameNotQuoted();
}

using NameSetForInvalidation = std::unordered_set<String>;

void addNameIfNotEmpty(std::vector<String> & names, NameSetForInvalidation & seen, const String & name)
{
    if (name.empty())
        return;

    if (seen.emplace(name).second)
        names.push_back(name);
}

void addResolvedTableForInvalidation(
    std::vector<String> & table_names,
    NameSetForInvalidation & seen_tables,
    ContextPtr context,
    const StorageID & table_id,
    bool bump_ddl = false)
{
    // Mutating queries may omit the database name or refer to temporary names.
    // Always resolve through Context before touching the reverse invalidation index.
    try
    {
        StorageID resolved_table_id = context->resolveStorageID(table_id, Context::ResolveOrdinary);
        const size_t previous_size = table_names.size();
        addNameIfNotEmpty(table_names, seen_tables, getCanonicalTableName(resolved_table_id));
        if (bump_ddl && previous_size != table_names.size())
        {
            /// Avoid retaining a storage in the query context while `DROP SYNC` waits for its destruction.
            auto storage = resolved_table_id.hasUUID()
                ? DatabaseCatalog::instance().tryGetByUUID(resolved_table_id.uuid).second
                : DatabaseCatalog::instance().tryGetTable(resolved_table_id, context->getGlobalContext());
            if (const auto * merge_tree = dynamic_cast<const MergeTreeData *>(storage.get()))
                merge_tree->bumpDataVersionCounter(DataVersionBumpReason::DDL);
        }
    }
    catch (...)
    {
        LOG_DEBUG(getLogger("VectorQueryPlanCache"), "addResolvedTableForInvalidation error");
    }
}

void addResolvedTableForInvalidation(
    std::vector<String> & table_names,
    NameSetForInvalidation & seen_tables,
    ContextPtr context,
    const ASTQueryWithTableAndOutput & query,
    bool bump_ddl = false)
{
    const String table_name = query.getTable();
    if (table_name.empty())
        return;

    addResolvedTableForInvalidation(
        table_names,
        seen_tables,
        context,
        StorageID(query.getDatabase(), table_name, query.uuid),
        bump_ddl);
}

void collectMutationTargets(
    const ASTPtr & ast,
    ContextPtr context,
    std::vector<String> & table_names,
    std::vector<String> & database_names,
    bool & dml)
{
    // VectorQueryPlanCache is only populated for SELECTs, but writes to tables or table
    // metadata may invalidate those cached SELECTs. This helper recognizes the main
    // mutating AST families and returns the precise table/database scopes to clear.
    NameSetForInvalidation seen_tables;
    NameSetForInvalidation seen_databases;

    if (const auto * optimize_query = ast->as<ASTOptimizeQuery>())
    {
        if (!optimize_query->getTable().empty())
            addResolvedTableForInvalidation(table_names, seen_tables, context, StorageID(optimize_query->getDatabase(), optimize_query->getTable()));
    }

    /// DML targets are always collected: when data version checking is enabled a DML drops only
    /// the entries without recorded versions, while a DDL (and a DML with the check disabled) drops
    /// every affected entry. `dml` lets the caller pick that policy; it cannot replace the
    /// collection because the affected table names are needed in both cases.
    if (const auto * update_query = ast->as<ASTUpdateQuery>())
    {
        addResolvedTableForInvalidation(table_names, seen_tables, context, *update_query);
        dml = true;
        return;
    }

    if (const auto * insert_query = ast->as<ASTInsertQuery>())
    {
        if (insert_query->table_id)
            addNameIfNotEmpty(table_names, seen_tables, getCanonicalTableName(insert_query->table_id));
        else if (!insert_query->getTable().empty())
            addResolvedTableForInvalidation(table_names, seen_tables, context, StorageID(insert_query->getDatabase(), insert_query->getTable()));
        dml = true;
        return;
    }

    if (const auto * delete_query = ast->as<ASTDeleteQuery>())
    {
        addResolvedTableForInvalidation(table_names, seen_tables, context, *delete_query);
        dml = true;
        return;
    }

    if (const auto * alter_query = ast->as<ASTAlterQuery>())
    {
        if (alter_query->alter_object == ASTAlterQuery::AlterObjectType::DATABASE)
            addNameIfNotEmpty(database_names, seen_databases, alter_query->getDatabase());
        else
        {
            /// Mutation parts advance at commit. Advancing at statement entry would label the old parts twice.
            const bool mutation_only = alter_query->command_list && !alter_query->command_list->children.empty()
                && std::ranges::all_of(alter_query->command_list->children, [](const ASTPtr & child)
                {
                    const auto * command = child->as<ASTAlterCommand>();
                    return command && (command->type == ASTAlterCommand::DELETE || command->type == ASTAlterCommand::UPDATE
                        || command->type == ASTAlterCommand::APPLY_DELETED_MASK || command->type == ASTAlterCommand::APPLY_PATCHES);
                });
            addResolvedTableForInvalidation(table_names, seen_tables, context, *alter_query, !mutation_only);
        }
        return;
    }

    if (const auto * drop_query = ast->as<ASTDropQuery>())
    {
        if (drop_query->database_and_tables)
        {
            // Multi-table DROP/TRUNCATE is normalized into per-table ASTs so the rest
            // of the invalidation logic can stay uniform.
            auto rewritten_drop = drop_query->clone();
            for (const auto & rewritten_ast : rewritten_drop->as<ASTDropQuery &>().getRewrittenASTsOfSingleTable(rewritten_drop))
            {
                if (const auto * single_drop = rewritten_ast->as<ASTDropQuery>())
                {
                    if (!single_drop->getTable().empty())
                        addResolvedTableForInvalidation(table_names, seen_tables, context, *single_drop, /*bump_ddl=*/ true);
                    else
                        addNameIfNotEmpty(database_names, seen_databases, single_drop->getDatabase());
                }
            }
            return;
        }

        if (drop_query->has_all || (drop_query->getTable().empty() && !drop_query->getDatabase().empty()))
        {
            addNameIfNotEmpty(database_names, seen_databases, drop_query->getDatabase());
            return;
        }

        addResolvedTableForInvalidation(table_names, seen_tables, context, *drop_query, /*bump_ddl=*/ true);
        return;
    }

    if (const auto * rename_query = ast->as<ASTRenameQuery>())
    {
        for (const auto & element : rename_query->getElements())
        {
            if (rename_query->database)
            {
                addNameIfNotEmpty(database_names, seen_databases, element.from.getDatabase());
                addNameIfNotEmpty(database_names, seen_databases, element.to.getDatabase());
                continue;
            }

            addResolvedTableForInvalidation(
                table_names,
                seen_tables,
                context,
                StorageID(!element.from.database ? context->getCurrentDatabase() : element.from.getDatabase(), element.from.getTable()),
                /*bump_ddl=*/ true);
            addResolvedTableForInvalidation(
                table_names,
                seen_tables,
                context,
                StorageID(!element.to.database ? context->getCurrentDatabase() : element.to.getDatabase(), element.to.getTable()),
                /*bump_ddl=*/ true);
        }
        return;
    }

    if (const auto * create_query = ast->as<ASTCreateQuery>())
    {
        if (create_query->is_dictionary && create_query->dictionary)
        {
            auto * dict_source = create_query->dictionary->source;
            if (dict_source && dict_source->elements)
            {
                const auto * expr_list = dict_source->elements->as<const ASTExpressionList>();
                if (expr_list)
                {
                    String table_name;
                    String database_name;
                    for (const auto & child : expr_list->children)
                    {
                        if (const auto * pair = child->as<ASTPair>())
                        {
                            if (pair->first == "TABLE" || pair->first == "table")
                            {
                                if (const auto * identifier = pair->second->as<ASTIdentifier>())
                                    table_name = identifier->name();
                                else if (const auto * literal = pair->second->as<ASTLiteral>())
                                    table_name = literal->value.safeGet<String>();
                            }
                            else if (pair->first == "DB" || pair->first == "DATABASE" || pair->first == "db" || pair->first == "database")
                            {
                                if (const auto * identifier = pair->second->as<ASTIdentifier>())
                                    database_name = identifier->name();
                                else if (const auto * literal = pair->second->as<ASTLiteral>())
                                    database_name = literal->value.safeGet<String>();
                            }
                        }
                    }

                    if (!table_name.empty())
                    {
                        if (database_name.empty())
                            database_name = context->getCurrentDatabase();
                        addNameIfNotEmpty(table_names, seen_tables, database_name + "." + table_name);
                    }
                }
            }
        }
        else if (!create_query->getTable().empty())
            addResolvedTableForInvalidation(table_names, seen_tables, context, *create_query, /*bump_ddl=*/ true);
    }

    if (const auto * system_query = ast->as<ASTSystemQuery>())
    {
        if (system_query->type == ASTSystemQuery::Type::SYNC_REPLICA)
        {
            if (!system_query->getTable().empty())
                addResolvedTableForInvalidation(table_names, seen_tables, context, StorageID(system_query->getDatabase(), system_query->getTable()));
        }
    }
}

}

VectorQueryPlanCache::Key::Key(
    String query_string_,
    const String & current_database_,
    const Settings & settings,
    Block header_,
    std::optional<UUID> user_id_,
    const std::vector<UUID> & current_user_roles_,
    bool is_shared_,
    std::chrono::time_point<std::chrono::system_clock> expires_at_,
    bool is_compressed_)
    : query_string(std::move(query_string_))
    , current_database(current_database_)
    , relevant_settings(getRelevantSettings(settings))
    , header(std::move(header_))
    , header_structure(this->header.dumpStructure())
    , user_id(user_id_)
    , current_user_roles(current_user_roles_)
    , is_shared(is_shared_)
    , expires_at(expires_at_)
    , tag(settings[Setting::vector_query_plan_cache_tag])
    , is_compressed(is_compressed_)
{
    // Sort roles to ensure deterministic key regardless of order from source
    std::sort(current_user_roles.begin(), current_user_roles.end());
}

VectorQueryPlanCache::Key::Key(
    String query_string_,
    const String & current_database_,
    const Settings & settings,
    std::optional<UUID> user_id_,
    const std::vector<UUID> & current_user_roles_)
    : query_string(std::move(query_string_))
    , current_database(current_database_)
    , relevant_settings(getRelevantSettings(settings))
    , header({})
    , header_structure(this->header.dumpStructure())
    , user_id(user_id_)
    , current_user_roles(current_user_roles_)
    , is_shared(false)
    , expires_at(std::chrono::system_clock::from_time_t(1))
    , tag(settings[Setting::vector_query_plan_cache_tag])
    , is_compressed(false)
{
    // Sort roles to ensure deterministic key regardless of order from source
    std::sort(current_user_roles.begin(), current_user_roles.end());
}

bool VectorQueryPlanCache::Key::operator==(const Key & other) const
{
    return query_string == other.query_string &&
           current_database == other.current_database &&
           relevant_settings == other.relevant_settings &&
           tag == other.tag &&
           user_id == other.user_id &&
           current_user_roles == other.current_user_roles &&
           is_shared == other.is_shared &&
           header_structure == other.header_structure;
}

size_t VectorQueryPlanCache::KeyHasher::operator()(const Key & key) const
{
    SipHash hash;
    hash.update(key.query_string);
    hash.update(key.current_database);
    for (const auto & setting : key.relevant_settings)
    {
        hash.update(setting.first);
        hash.update(setting.second);
    }
    hash.update(key.tag);
    if (key.user_id)
        hash.update(key.user_id->toUnderType());
    else
        hash.update(static_cast<UInt128>(0));
    for (const auto & role_id : key.current_user_roles)
        hash.update(role_id.toUnderType());
    hash.update(key.is_shared);
    // Hash the cached structure string used by operator==. This keeps hashing
    // consistent with equality and avoids walking the Block again on every lookup.
    hash.update(key.header_structure);
    return hash.get64();
}

size_t VectorQueryPlanCache::EntryWeight::operator()(const Entry & entry) const
{
    return entry.plan_size + entry.tree_size + entry.metadata_size + entry.query_access_info_cache.size();
}

bool VectorQueryPlanCache::IsStale::operator()(const Key & key) const
{
    return key.expires_at < std::chrono::system_clock::now();
}

VectorQueryPlanCache::Writer::Writer(
    VectorQueryPlanCache & owner_,
    Cache & cache_,
    const VectorQueryPlanCache::Key & key_,
    size_t max_entry_size_in_bytes_,
    size_t max_entry_size_in_rows_,
    std::chrono::milliseconds min_plan_build_time_,
    bool data_version_check_)
    : owner(owner_)
    , cache(cache_)
    , key(key_)
    , max_entry_size_in_bytes(max_entry_size_in_bytes_)
    , max_entry_size_in_rows(max_entry_size_in_rows_)
    , query_start_time(std::chrono::system_clock::now())
    , min_plan_build_time(min_plan_build_time_)
    , data_version_check(data_version_check_)
{
    /// Whether a fresh entry may be overwritten is decided in `finalizeWrite`, which merges the
    /// missing components and publishes only when the new entry actually brings something (a new
    /// plan, a new tree, or a plan built against different table data versions). Refusing to stage
    /// anything here would make it impossible to refresh a stale plan of an entry whose query tree
    /// is still being reused.
}

VectorQueryPlanCache::Writer::Writer(const Writer & other)
    : owner(other.owner)
    , cache(other.cache)
    , key(other.key)
    , max_entry_size_in_bytes(other.max_entry_size_in_bytes)
    , max_entry_size_in_rows(other.max_entry_size_in_rows)
    , query_start_time(other.query_start_time)
    , min_plan_build_time(other.min_plan_build_time)
    , data_version_check(other.data_version_check)
    , query_plan(other.query_plan)  // Copy the shared_ptr directly, which is thread-safe
    , skip_insert(other.skip_insert.load())
    , was_finalized(other.was_finalized.load())
    , logger(other.logger)
{
    // query_plan is a shared_ptr, so direct copy is thread-safe
    // No need to lock other.mutex as shared_ptr copy is atomic
}

bool VectorQueryPlanCache::Writer::setPlan(QueryPlan & plan)
{
    std::lock_guard lock(mutex);
    if (skip_insert)
        return false;

    if (containsTextIndexRead(plan))
    {
        LOG_TRACE(logger, "Skipped plan clone for query {} because it reads from a table with a text index", doubleQuoteString(key.query_string));
        return false;
    }

    /// Store a cloned plan to avoid mutation during pipeline build.
    try
    {
        /// Only when data version checking is enabled are versions recorded. When every source is
        /// versionable the entry is validated against them; otherwise it is stored without versions
        /// and the reader reuses it without a check. Disabled keeps the legacy behavior.
        bool versionable = data_version_check;
        std::vector<TableDataVersion> table_data_versions;
        if (versionable)
        {
            collectDataVersionsFromNode(plan.getRootNode(), versionable, table_data_versions);
            /// The collected versions are unused once a non-versionable source was found.
            if (!versionable)
                table_data_versions.clear();
        }

        query_plan->plan_cache = std::make_shared<QueryPlan>(plan.clone());
        query_plan->table_data_versions = std::move(table_data_versions);
        query_plan->data_versions_recorded = versionable;
        return true;
    }
    catch (const Exception & e)
    {
        LOG_TRACE(logger, "Skipped plan clone for query {}: {}", doubleQuoteString(key.query_string), e.message());
        return false;
    }
}


void VectorQueryPlanCache::Writer::setAstLiteralPositions(std::vector<ASTLiteralPosition> ast_literal_positions)
{
    std::lock_guard lock(mutex);
    if (skip_insert)
        return;

    query_plan->ast_literal_positions = std::move(ast_literal_positions);
}

void VectorQueryPlanCache::Writer::setPlanConstantBindings(std::vector<PlanConstantBinding> plan_constant_bindings)
{
    std::lock_guard lock(mutex);
    if (skip_insert)
        return;

    query_plan->plan_constant_bindings = std::move(plan_constant_bindings);
}

void VectorQueryPlanCache::Writer::setTableNames(std::vector<String> table_names)
{
    std::lock_guard lock(mutex);
    if (skip_insert)
        return;

    // The writer stores resolved source tables together with the entry so publication
    // can rebuild the reverse invalidation map in one place.
    query_plan->table_names = std::move(table_names);
}

void VectorQueryPlanCache::Writer::setQueryAccessInfo(String query_access_info)
{
    std::lock_guard<std::mutex> lock(mutex);
    if (skip_insert)
        return;

    query_plan->query_access_info_cache = query_access_info;
}

void VectorQueryPlanCache::Writer::setTree(QueryTreeNodePtr tree)
{
    std::lock_guard lock(mutex);
    if (skip_insert || !tree)
        return;

    /// A rough estimate, not a real sizing walk: the caller already traversed the tree to detach
    /// its tables and bind the constant slots, and a second traversal would cost more than the
    /// number is worth. The template is stored as handed in; the caller cloned and detached it.
    query_plan->tree = std::move(tree);
    query_plan->tree_size += 64 * 1024;
}

void VectorQueryPlanCache::Writer::setConstantSlots(std::vector<ConstantSlot> constant_slots)
{
    std::lock_guard lock(mutex);
    if (skip_insert)
        return;

    query_plan->metadata_size += constant_slots.size() * sizeof(ConstantSlot);
    query_plan->constant_slots = std::move(constant_slots);
}

void VectorQueryPlanCache::Writer::setTreeTablePaths(std::vector<std::vector<UInt32>> tree_table_paths)
{
    std::lock_guard lock(mutex);
    if (skip_insert)
        return;

    for (const auto & path : tree_table_paths)
        query_plan->metadata_size += path.size() * sizeof(UInt32);
    query_plan->tree_table_paths = std::move(tree_table_paths);
}

void VectorQueryPlanCache::Writer::setTreeColumnReferences(std::vector<TreeColumnReference> tree_column_references)
{
    std::lock_guard lock(mutex);
    if (skip_insert)
        return;

    query_plan->metadata_size += tree_column_references.size() * sizeof(TreeColumnReference);
    query_plan->tree_column_references = std::move(tree_column_references);
}


void VectorQueryPlanCache::Writer::finalizeWrite()
{
    Cache::MappedPtr query_plan_snapshot;
    {
        std::lock_guard lock(mutex);
        if (skip_insert)
            return;

        // Protect against null entry due to unexpected allocation failure or race.
        if (!query_plan)
            return;

        query_plan_snapshot = query_plan;
    }

    std::lock_guard cache_lock(owner.mutex);
    {
        std::lock_guard lock(mutex);
        if (skip_insert)
            return;

        if (was_finalized.load())
            return;

        // Skip caching if the query is too fast; we only cache expensive plan builds.
        if (auto query_runtime = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now() - query_start_time); query_runtime < min_plan_build_time)
        {
            LOG_TRACE(logger, "Skipped insert because the query is not expensive enough, query runtime: {} msec (minimum query runtime: {} msec), query: {}",
                query_runtime.count(), min_plan_build_time.count(), doubleQuoteString(key.query_string));
            return;
        }

        UInt64 version_advance = 0;
        auto existing_entry = cache.getWithKey(key);
        if (existing_entry.has_value())
        {
            const auto & existing = existing_entry->mapped;
            const bool existing_is_stale = IsStale()(existing_entry->key);

            if (!existing_is_stale)
            {
                const bool has_new_component
                    = (query_plan_snapshot->plan_cache && !existing->plan_cache)
                    || (query_plan_snapshot->tree && !existing->tree)
                    || (!query_plan_snapshot->ast_literal_positions.empty() && existing->ast_literal_positions.empty())
                    || (!query_plan_snapshot->plan_constant_bindings.empty() && existing->plan_constant_bindings.empty())
                    || (!query_plan_snapshot->constant_slots.empty() && existing->constant_slots.empty())
                    /// A plan whose source data changed must be replaced even though both entries
                    /// "have a plan", otherwise every later query would keep re-validating the stale one.
                    || (query_plan_snapshot->table_data_versions != existing->table_data_versions)
                    || (!query_plan_snapshot->query_access_info_cache.empty() && existing->query_access_info_cache.empty());

                if (!has_new_component)
                    return;
            }

            if (existing->data_versions_recorded && query_plan_snapshot->data_versions_recorded)
            {
                auto advance = computeVersionAdvance(existing->table_data_versions, query_plan_snapshot->table_data_versions);
                if (!advance && !existing_is_stale)
                    return;
                version_advance = advance.value_or(0);
            }

            // Preserve missing components by merging with the previous entry if it exists.
            if (!query_plan_snapshot->plan_cache && existing->plan_cache)
            {
                query_plan_snapshot->plan_cache = existing->plan_cache;
                query_plan_snapshot->plan_size = existing->plan_size;
                /// Keep the data versions that belong to the reused plan, otherwise the merged
                /// entry would carry a plan without the versions it was built against.
                query_plan_snapshot->table_data_versions = existing->table_data_versions;
                query_plan_snapshot->data_versions_recorded = existing->data_versions_recorded;
            }
            if (!query_plan_snapshot->tree && existing->tree)
            {
                query_plan_snapshot->tree = existing->tree;
                query_plan_snapshot->tree_size = existing->tree_size;
                if (query_plan_snapshot->constant_slots.empty())
                    query_plan_snapshot->constant_slots = existing->constant_slots;
                if (query_plan_snapshot->tree_table_paths.empty())
                    query_plan_snapshot->tree_table_paths = existing->tree_table_paths;
                if (query_plan_snapshot->tree_column_references.empty())
                    query_plan_snapshot->tree_column_references = existing->tree_column_references;
            }
            if (query_plan_snapshot->ast_literal_positions.empty() && !existing->ast_literal_positions.empty())
                query_plan_snapshot->ast_literal_positions = existing->ast_literal_positions;
            if (query_plan_snapshot->plan_constant_bindings.empty() && !existing->plan_constant_bindings.empty())
                query_plan_snapshot->plan_constant_bindings = existing->plan_constant_bindings;
            if (query_plan_snapshot->table_names.empty() && !existing->table_names.empty())
                query_plan_snapshot->table_names = existing->table_names;
            if (query_plan_snapshot->query_access_info_cache.empty() && !existing->query_access_info_cache.empty())
                query_plan_snapshot->query_access_info_cache = existing->query_access_info_cache;
        }

        if (!query_plan_snapshot->plan_cache && !query_plan_snapshot->tree)
        {
            /// Nothing reusable (e.g. a QueryPlan was rejected because it cannot be cloned and the
            /// query-tree slots could not be bound).
            LOG_TRACE(logger, "Skipped insert because the entry has neither QueryPlan nor QueryTreeNode, query: {}", doubleQuoteString(key.query_string));
            return;
        }

        // Charge plan+AST size and enforce per-entry cap.
        // AST size was pre-computed before acquiring the lock.
        size_t new_entry_size_in_bytes = query_plan_snapshot->plan_size + query_plan_snapshot->tree_size
            + query_plan_snapshot->metadata_size;

        if (new_entry_size_in_bytes > max_entry_size_in_bytes)
        {
            LOG_TRACE(logger, "Skipped insert because the query plan is too big, query plan size: {} (maximum size: {}), query: {}",
                formatReadableSizeWithBinarySuffix(new_entry_size_in_bytes, 0), formatReadableSizeWithBinarySuffix(max_entry_size_in_bytes, 0), doubleQuoteString(key.query_string));
            return;
        }

        cache.set(key, query_plan_snapshot);
        if (version_advance)
            ProfileEvents::increment(ProfileEvents::VectorQueryPlanCacheVersionInvalidations, version_advance);
        was_finalized.store(true);
        LOG_TRACE(logger, "Stored query result of query {}", doubleQuoteString(key.query_string));
    } // lock goes out of scope here

    owner.rebuildTableMappings();
}

VectorQueryPlanCache::Reader::Reader(Cache & cache_, const Cache::Key & key, const std::lock_guard<std::mutex> &)
{
    // Snapshot the cache entry under a mutex to keep it consistent for this reader.
    auto entry = cache_.getWithKey(key);
    if (!entry.has_value())
    {
        LOG_TRACE(logger, "No cache entry found for query {}", doubleQuoteString(key.query_string));
        return;
    }

    const auto & entry_key = entry->key;
    const auto & entry_mapped_ref = entry->mapped;

    const bool is_same_user = ((!entry_key.user_id.has_value() && !key.user_id.has_value())
        || (entry_key.user_id.has_value() && key.user_id.has_value() && *entry_key.user_id == *key.user_id));
    const bool is_same_roles = (entry_key.current_user_roles == key.current_user_roles);
    if (!entry_key.is_shared && (!is_same_user || !is_same_roles))
    {
        // Private entries are only visible to the same user+roles.
        LOG_TRACE(logger, "Inaccessible cache entry for query {}", doubleQuoteString(key.query_string));
        return;
    }

    if (IsStale()(entry_key))
    {
        LOG_TRACE(logger, "Stale cache entry for query {}", doubleQuoteString(key.query_string));
        return;
    }
    // Copy shared_ptr snapshots so the reader does not hold the cache lock.
    this->entry_mapped = entry_mapped_ref;
    plan = entry_mapped_ref->plan_cache;
    ast_literal_positions = entry_mapped_ref->ast_literal_positions;
    plan_constant_bindings = entry_mapped_ref->plan_constant_bindings;
    query_access_info = entry_mapped_ref->query_access_info_cache;
    table_data_versions = entry_mapped_ref->table_data_versions;
    data_versions_recorded = entry_mapped_ref->data_versions_recorded;
    // Store sizes for deferred statistics counting
    plan_size = entry_mapped_ref->plan_size;
    tree = entry_mapped_ref->tree;
    constant_slots = entry_mapped_ref->constant_slots;
    tree_table_paths = entry_mapped_ref->tree_table_paths;
    tree_column_references = entry_mapped_ref->tree_column_references;
    tree_size = entry_mapped_ref->tree_size;
    metadata_size = entry_mapped_ref->metadata_size;
}

bool VectorQueryPlanCache::Reader::hasCacheEntryForKey(bool update_profile_events) const
{
    bool has_entry = static_cast<bool>(plan);
    if (update_profile_events)
    {
        if (has_entry)
        {
            ProfileEvents::increment(ProfileEvents::VectorQueryPlanCacheHits);
        }
        else
            ProfileEvents::increment(ProfileEvents::VectorQueryPlanCacheMisses);
    }
    return has_entry;
}

bool VectorQueryPlanCache::Reader::hasTreeCacheEntryForKey() const
{
    return tree != nullptr;
}

QueryPlanPtr VectorQueryPlanCache::Reader::getPlan()
{
    if (!plan)
        return {};
    /// Return a fresh clone for each cache hit to keep steps reusable.
    try
    {
        // Each caller receives its own plan instance to avoid shared mutable state.
        return std::make_unique<QueryPlan>(plan->clone());
    }
    catch (const Exception & e)
    {
        LOG_TRACE(logger, "Failed to clone cached plan: {}", e.message());
        return {};
    }
}


const std::vector<VectorQueryPlanCache::ASTLiteralPosition> & VectorQueryPlanCache::Reader::getAstLiteralPositions() const
{
    return ast_literal_positions;
}

const std::vector<VectorQueryPlanCache::PlanConstantBinding> & VectorQueryPlanCache::Reader::getPlanConstantBindings() const
{
    return plan_constant_bindings;
}

String VectorQueryPlanCache::Reader::getQueryAccessInfo()
{
    return query_access_info;
}

bool VectorQueryPlanCache::Reader::isDataVersionValid(const Settings & settings, const ContextPtr & context) const
{
    if (!settings[Setting::vector_query_plan_cache_data_version_check])
        return true;

    /// Entries stored without versions (sources that cannot be versioned) are reused without a
    /// check; only versioned entries can be compared.
    if (!data_versions_recorded)
        return true;

    for (const auto & cached_table : table_data_versions)
    {
        StoragePtr storage = DatabaseCatalog::instance().tryGetByUUID(cached_table.table_uuid).second;
        if (!storage)
            return false;

        const auto * merge_tree = dynamic_cast<const MergeTreeData *>(storage.get());
        /// Reject changed tables before building a snapshot. Equal counters still require the
        /// snapshot checks below for in-flight mutations, patch parts and transaction visibility.
        if (!merge_tree || merge_tree->loadDataVersionCounter() != cached_table.version.version)
            return false;

        auto metadata = storage->getInMemoryMetadataPtr(context, false);
        if (!metadata || cached_table.metadata.get() != &*metadata)
            return false;
        auto snapshot = merge_tree->getStorageSnapshot(metadata, context);
        if (!snapshot || !snapshot->data)
            return false;

        const auto & snapshot_data = assert_cast<const MergeTreeData::SnapshotData &>(*snapshot->data);
        if (!(snapshot_data.data_version == cached_table.version))
            return false;
    }

    return true;
}

QueryPlanPtr VectorQueryPlanCache::restorePlan(const Key & key, Reader & reader, const ContextPtr & context)
{
    const auto & settings = context->getSettingsRef();
    if (reader.isDataVersionValid(settings, context))
        return reader.getPlan();

    std::unique_lock refresh_lock(refresh_mutexes[KeyHasher{}(key) % refresh_mutexes.size()], std::defer_lock);
    if (settings[Setting::vector_query_plan_cache_single_flight_refresh])
    {
        refresh_lock.lock();
        auto latest = createReader(key);
        if (latest.entry_mapped != reader.entry_mapped)
        {
            reader = std::move(latest);
            if (!reader.plan || reader.isDataVersionValid(settings, context))
                return reader.getPlan();
        }
    }

    auto plan = reader.getPlan();
    bool versionable = true;
    std::vector<TableDataVersion> versions;
    if (plan && refreshDataSnapshots(*plan, context))
        collectDataVersionsFromNode(plan->getRootNode(), versionable, versions);

    if (!versionable || versions.empty() || versions.size() != reader.table_data_versions.size())
    {
        ProfileEvents::increment(ProfileEvents::VectorQueryPlanCacheDataRefreshFailures);
        return {};
    }

    ProfileEvents::increment(ProfileEvents::VectorQueryPlanCacheDataRefresh);
    /// Publish before binding this query's literals. Preserve the tree, access checks and original expiry.
    auto updated = std::make_shared<Entry>(*reader.entry_mapped);
    try
    {
        updated->plan_cache = std::make_shared<QueryPlan>(plan->clone());
    }
    catch (const Exception &)
    {
        ProfileEvents::increment(ProfileEvents::VectorQueryPlanCacheCloneFailures);
        return plan;
    }
    auto advance = computeVersionAdvance(reader.table_data_versions, versions);
    if (!advance)
        return plan;
    updated->table_data_versions = std::move(versions);

    /// A concurrent writer, invalidation or eviction takes precedence over this refresh.
    std::lock_guard lock(mutex);
    auto current = cache->getWithKey(key);
    if (current && current->mapped == reader.entry_mapped && !IsStale{}(current->key))
    {
        cache->set(current->key, updated);
        if (*advance)
            ProfileEvents::increment(ProfileEvents::VectorQueryPlanCacheVersionInvalidations, *advance);
    }
    return plan;
}

VectorQueryPlanCache::VectorQueryPlanCache(size_t max_size_in_bytes, size_t max_entries, size_t max_entry_size_in_bytes_, size_t max_entry_size_in_rows_)
    : cache(std::make_unique<Cache>(std::make_unique<TTLCachePolicy<Key, Entry, KeyHasher, EntryWeight, IsStale, IsAccessible>>(
        CurrentMetrics::VectorQueryPlanCacheBytes,
        CurrentMetrics::VectorQueryPlanCacheEntries,
        std::make_unique<PerUserTTLCachePolicyUserQuota>())))
{
    updateConfiguration(max_size_in_bytes, max_entries, max_entry_size_in_bytes_, max_entry_size_in_rows_);
}

void VectorQueryPlanCache::updateConfiguration(size_t max_size_in_bytes, size_t max_entries, size_t max_entry_size_in_bytes_, size_t max_entry_size_in_rows_)
{
    std::lock_guard lock(mutex);
    cache->setMaxSizeInBytes(max_size_in_bytes);
    cache->setMaxCount(max_entries);
    max_entry_size_in_bytes = max_entry_size_in_bytes_;
    max_entry_size_in_rows = max_entry_size_in_rows_;
}

VectorQueryPlanCache::Reader VectorQueryPlanCache::createReader(const Key & key)
{
    std::lock_guard lock(mutex);
    return Reader(*cache, key, lock);
}

VectorQueryPlanCache::Writer VectorQueryPlanCache::createWriter(
    const Key & key,
    std::chrono::milliseconds min_plan_build_time,
    size_t max_query_plan_cache_size_in_bytes_quota,
    size_t max_query_cache_entries_quota,
    bool data_version_check)
{
    if (key.user_id.has_value())
        cache->setQuotaForUser(*key.user_id, max_query_plan_cache_size_in_bytes_quota, max_query_cache_entries_quota);

    std::lock_guard lock(mutex);
    return Writer(*this, *cache, key, max_entry_size_in_bytes, max_entry_size_in_rows, min_plan_build_time, data_version_check);
}

void VectorQueryPlanCache::clear(const std::optional<String> & tag)
{
    std::lock_guard lock(mutex);
    if (tag)
    {
        auto predicate = [tag](const Key & key, const Cache::MappedPtr &) { return key.tag == tag.value(); };
        cache->remove(predicate);
    }
    else
    {
        cache->clear();
    }

    table_to_keys.clear();
    if (tag)
        rebuildTableMappings();
}

void VectorQueryPlanCache::remove(const Key & key)
{
    std::lock_guard lock(mutex);
    cache->remove(key);
    rebuildTableMappings();
}



void VectorQueryPlanCache::clearByTables(const std::vector<String> & table_names)
{
    if (table_names.empty())
        return;

    std::unordered_set<Key, KeyHasher> keys_to_remove;
    keys_to_remove.reserve(table_names.size());
    {
        std::lock_guard lock(mutex);
        // Reverse lookup lets us invalidate only plans that reference the changed
        // table instead of dropping the entire plan cache.
        for (const auto & table_name : table_names)
        {
            auto it = table_to_keys.find(table_name);
            if (it == table_to_keys.end())
                continue;

            keys_to_remove.insert(it->second.begin(), it->second.end());
        }
    }

    if (keys_to_remove.empty())
        return;

    auto predicate = [&keys_to_remove](const Key & key, const Cache::MappedPtr &)
    {
        return keys_to_remove.contains(key);
    };
    std::lock_guard lock(mutex);
    cache->remove(predicate);
    rebuildTableMappings();
}

void VectorQueryPlanCache::clearUnversionedByTables(const std::vector<String> & table_names)
{
    if (table_names.empty())
        return;

    std::unordered_set<Key, KeyHasher> keys_to_remove;
    keys_to_remove.reserve(table_names.size());
    {
        std::lock_guard lock(mutex);
        for (const auto & table_name : table_names)
        {
            auto it = table_to_keys.find(table_name);
            if (it == table_to_keys.end())
                continue;

            keys_to_remove.insert(it->second.begin(), it->second.end());
        }
    }

    if (keys_to_remove.empty())
        return;

    auto predicate = [&keys_to_remove](const Key & key, const Cache::MappedPtr & entry)
    {
        /// Entries with recorded versions can detect the change themselves, so only the ones
        /// stored without versions need to be removed here.
        return keys_to_remove.contains(key) && (!entry || !entry->data_versions_recorded);
    };
    std::lock_guard lock(mutex);
    cache->remove(predicate);
    rebuildTableMappings();
}

void VectorQueryPlanCache::clearByDatabases(const std::vector<String> & database_names)
{
    if (database_names.empty())
        return;

    std::unordered_set<Key, KeyHasher> keys_to_remove;
    keys_to_remove.reserve(database_names.size());
    {
        std::lock_guard lock(mutex);
        for (const auto & database_name : database_names)
        {
            const String prefix = database_name + ".";

            // Iterate from lower_bound and break when prefix no longer matches.
            // This avoids using fragile upper_bound sentinel strings that may not work with UTF-8.
            for (auto it = table_to_keys.lower_bound(prefix); it != table_to_keys.end(); ++it)
            {
                const auto & [table_name, keys] = *it;
                if (!table_name.starts_with(prefix))
                    break;
                keys_to_remove.insert(keys.begin(), keys.end());
            }
        }
    }

    if (keys_to_remove.empty())
        return;

    auto predicate = [&keys_to_remove](const Key & key, const Cache::MappedPtr &)
    {
        return keys_to_remove.contains(key);
    };
    std::lock_guard lock(mutex);
    cache->remove(predicate);
    rebuildTableMappings();
}

void VectorQueryPlanCache::invalidateByQuery(const ASTPtr & ast, ContextPtr context)
{
    if (!ast || !context)
        return;

    // Keep executeQuery.cpp thin: it only forwards the AST here, while VectorQueryPlanCache
    // owns the policy for deciding which cached SELECTs must be invalidated.
    std::vector<String> invalidated_tables;
    std::vector<String> invalidated_databases;
    bool dml = false;
    collectMutationTargets(ast, context, invalidated_tables, invalidated_databases, dml);

    if (invalidated_tables.empty() && invalidated_databases.empty())
        return;
    auto plan_cache = context->getVectorQueryPlanCache();
    if (!plan_cache)
        return;

    const bool data_version_check = context->getSettingsRef()[Setting::vector_query_plan_cache_data_version_check];
    if (!invalidated_tables.empty())
    {
        /// DDL drops every entry of the touched tables. With data version checking enabled a DML
        /// drops only the entries without recorded versions: versioned plans detect the change
        /// themselves and are refreshed or rebuilt on the next hit.
        if (dml && data_version_check)
            plan_cache->clearUnversionedByTables(invalidated_tables);
        else
            plan_cache->clearByTables(invalidated_tables);
    }
    if (!invalidated_databases.empty())
        plan_cache->clearByDatabases(invalidated_databases);
}

namespace
{
    void visitASTForTableNames(const ASTPtr & node, ContextPtr context, std::vector<String> & table_names, std::unordered_set<String> & seen)
    {
        if (!node)
            return;

        if (const auto * table_expression = node->as<ASTTableExpression>())
        {
            if (table_expression->database_and_table_name)
            {
                // Cache entries should remember every physical source table touched by
                // the SELECT tree, including tables reached through nested subqueries.
                try
                {
                    StorageID table_id = context->resolveStorageID(table_expression->database_and_table_name);
                    String table_name = getCanonicalTableName(table_id);
                    if (seen.emplace(table_name).second)
                        table_names.push_back(std::move(table_name));
                }
                catch (...)
                {
                    // Log the exception but continue with other tables.
                    // A table that fails to resolve will simply be missing from the invalidation set,
                    // potentially leading to stale cache entries that won't be invalidated.
                    tryLogCurrentException(__PRETTY_FUNCTION__);
                }
            }
        }

        for (const auto & child : node->children)
            visitASTForTableNames(child, context, table_names, seen);
    }
}

std::vector<String> VectorQueryPlanCache::collectTableNames(const ASTPtr & ast, ContextPtr context)
{
    std::vector<String> table_names;
    std::unordered_set<String> seen;

    visitASTForTableNames(ast, context, table_names, seen);
    return table_names;
}

namespace
{
    void visitASTForSubquery(const ASTPtr & node, bool & has_subquery)
    {
        if (!node || has_subquery)
            return;

        if (node->as<ASTSubquery>())
        {
            has_subquery = true;
            return;
        }

        for (const auto & child : node->children)
            visitASTForSubquery(child, has_subquery);
    }
}

VectorQueryPlanCache::QueryTableAnalysis VectorQueryPlanCache::analyzeQueryTables(const ASTPtr & ast, const String & current_database)
{
    QueryTableAnalysis result;
    if (!ast)
        return result;

    std::function<void(const IAST &)> scan = [&](const IAST & node)
    {
        if (const auto * table_expression = node.as<ASTTableExpression>())
        {
            /// `typeid_cast` matches the exact type: the parser produces `ASTTableIdentifier`
            /// (a subclass), so try it before `ASTIdentifier`.
            const ASTIdentifier * table_identifier = nullptr;
            if (const auto & name_ast = table_expression->database_and_table_name)
            {
                if (const auto * table_identifier_node = name_ast->as<ASTTableIdentifier>())
                    table_identifier = table_identifier_node;
                else if (const auto * identifier_node = name_ast->as<ASTIdentifier>())
                    table_identifier = identifier_node;
            }

            if (table_identifier)
            {
                result.has_table_source = true;
                const String & qualified_name = table_identifier->name();
                const size_t dot = qualified_name.find('.');
                const String database = dot == String::npos ? current_database : qualified_name.substr(0, dot);
                if (database == "system")
                    result.has_system_table = true;
            }
        }

        for (const auto & child : node.children)
            if (child)
                scan(*child);
    };

    scan(*ast);
    return result;
}

bool VectorQueryPlanCache::containsSubquery(const ASTPtr & ast)
{
    if (!ast)
        return false;

    // Cache restore currently rebinds constants by positional order. As soon as
    // the original query contains a real subquery node, planner optimizations may
    // legally reorder or duplicate literals across query boundaries. We therefore
    // use a conservative policy here: any ASTSubquery means "do not publish this
    // query shape into VectorQueryPlanCache".
    bool has_subquery = false;
    visitASTForSubquery(ast, has_subquery);
    return has_subquery;
}


bool VectorQueryPlanCache::containsJoin(const ASTPtr & ast)
{
    if (!ast)
        return false;

    if (ast->as<ASTTableJoin>())
        return true;

    for (const auto & child : ast->children)
        if (containsJoin(child))
            return true;

    return false;
}

bool VectorQueryPlanCache::planHasMergeTreeRead(const QueryPlan & plan)
{
    const QueryPlan::Node * root = plan.getRootNode();
    if (!root)
        return false;

    std::vector<const QueryPlan::Node *> stack{root};
    std::unordered_set<const QueryPlan::Node *> visited;

    while (!stack.empty())
    {
        auto * node = stack.back();
        stack.pop_back();
        if (!node || !visited.insert(node).second)
            continue;

        if (typeid_cast<const ReadFromMergeTree *>(node->step.get()))
            return true;

        for (const auto * child : node->children)
            stack.push_back(child);
    }

    return false;
}


namespace
{

/// Visit every `ReadFromMergeTree` step of the plan. Stops and returns false as soon as the
/// visitor returns false.
template <typename Visitor>
bool forEachReadFromMergeTree(QueryPlan & plan, Visitor && visit)
{
    QueryPlan::Node * root = plan.getRootNode();
    if (!root)
        return false;

    std::vector<QueryPlan::Node *> stack{root};
    std::unordered_set<QueryPlan::Node *> visited;

    while (!stack.empty())
    {
        auto * node = stack.back();
        stack.pop_back();
        if (!node || !visited.insert(node).second)
            continue;

        if (auto * read = typeid_cast<ReadFromMergeTree *>(node->step.get()))
        {
            if (!visit(*read))
                return false;
        }

        for (auto * child : node->children)
            stack.push_back(child);
    }

    return true;
}

}

bool VectorQueryPlanCache::refreshDataSnapshots(QueryPlan & plan, const ContextPtr & context)
{
    size_t refreshed_reads = 0;
    const bool visited = forEachReadFromMergeTree(plan, [&](ReadFromMergeTree & read)
    {
        if (!read.refreshDataSnapshot(context))
            return false;
        ++refreshed_reads;
        return true;
    });

    return visited && refreshed_reads > 0;
}


void VectorQueryPlanCache::rebuildTableMappings()
{
    // The reverse index is derived state: rebuild it from the cache contents after
    // entry publication or removal so there is exactly one source of truth.
    table_to_keys.clear();
    for (const auto & key_mapped : cache->dump())
    {
        const auto & key = key_mapped.key;
        const auto & entry = key_mapped.mapped;
        if (!entry)
            continue;

        for (const auto & table_name : entry->table_names)
            table_to_keys[table_name].insert(key);
    }
}

}
