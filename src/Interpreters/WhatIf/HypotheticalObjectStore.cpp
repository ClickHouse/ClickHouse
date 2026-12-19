#include <Interpreters/WhatIf/HypotheticalObjectStore.h>

#include <Access/Common/AccessFlags.h>
#include <AggregateFunctions/Combinators/AggregateFunctionCombinatorFactory.h>
#include <Analyzer/MatcherNode.h>
#include <Analyzer/QueryTreeBuilder.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/RequiredSourceColumnsVisitor.h>
#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTColumnsMatcher.h>
#include <Parsers/ASTColumnsTransformers.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/IAST_erase.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Common/Exception.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/quoteString.h>

#include <Poco/String.h>

#include <fmt/ranges.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{

std::optional<HypotheticalBinding::Column> describeColumn(const String & name, const ColumnsDescription & columns)
{
    const auto column = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, name);
    if (!column)
        return std::nullopt;
    HypotheticalBinding::Column result;
    result.name_in_storage = column->getNameInStorage();
    result.type = column->type->getName();
    if (const auto column_default = columns.getDefault(result.name_in_storage))
    {
        result.default_kind = column_default->kind;
        result.default_hash = column_default->expression->getTreeHash(/*ignore_aliases=*/false);
        result.default_text = column_default->expression->formatForErrorMessage();
    }
    return result;
}

String describe(const std::optional<HypotheticalBinding::Column> & column)
{
    if (!column)
        return "absent";
    if (!column->default_kind)
        return column->type;
    return fmt::format("{} {} {}", column->type, toString(*column->default_kind), column->default_text);
}

/// false when the column is bound already, or the name is not a column, such as `_part_offset`
bool bindColumn(const String & name, const ColumnsDescription & columns, HypotheticalBinding & binding)
{
    if (binding.columns.contains(name))
        return false;
    auto column = describeColumn(name, columns);
    if (!column)
        return false;
    binding.columns.emplace(name, std::move(*column));
    return true;
}

/// the storage columns that an expression reads, also through `ALIAS` columns
void collectReads(const IAST & ast, const ColumnsDescription & columns, NameSet & names)
{
    if (const auto * identifier = ast.as<ASTIdentifier>())
    {
        const auto column = describeColumn(identifier->name(), columns);
        if (column && names.insert(column->name_in_storage).second && column->default_kind == ColumnDefaultKind::Alias)
            collectReads(*columns.getDefault(column->name_in_storage)->expression, columns, names);
    }
    for (const auto & child : ast.children)
        collectReads(*child, columns, names);
}

Names expand(const IAST & matcher, const ColumnsDescription & columns);

/// like an identifier, a recorded matcher binds neither a lambda parameter nor a name that is not a column
void eraseUnbound(ASTs & names, const ColumnsDescription & columns, const NameSet & masked)
{
    std::erase_if(
        names,
        [&](const ASTPtr & name)
        {
            const auto & column = name->as<ASTIdentifier &>().name();
            return masked.contains(column) || !describeColumn(column, columns);
        });
}

/// the columns that the definition names, also inside `ALIAS` columns: constant folding can remove a column
/// from the analysis, such as `b` in `isNull(b)`, while its type decides the result;
/// as `ReplaceAliasByExpressionMatcher`, a lambda parameter masks a column of the same name
void bindNames(
    const IAST & ast,
    const ColumnsDescription & columns,
    const ContextPtr & context,
    const NameSet & masked,
    const UnorderedSetWithMemoryTracking<const IAST *> & unresolved,
    HypotheticalBinding & binding)
{
    if (unresolved.contains(&ast))
        return;
    /// the names in `EXCEPT` are not read, but `EXCEPT STRICT` and `COLUMNS(t.b) EXCEPT b` need them to exist
    if (ast.as<ASTColumnsExceptTransformer>())
    {
        auto table_except = ast.clone();
        eraseUnbound(table_except->children, columns, masked);
        binding.expansions.emplace_back(table_except, expand(*table_except, columns));
        return;
    }
    /// the names of `COLUMNS(...)` must exist, and those that the transformers discard are not read
    if (const auto * list = ast.as<ASTColumnsListMatcher>())
    {
        auto table_list = ast.clone();
        eraseUnbound(table_list->as<ASTColumnsListMatcher &>().column_list->children, columns, masked);
        const auto matcher = buildQueryTree(table_list, context);
        for (const auto & name : table_list->as<ASTColumnsListMatcher &>().column_list->children)
            if (!matcher->as<MatcherNode &>().isColumnDiscardedByTransformers(name->as<ASTIdentifier &>().name()))
                bindNames(*name, columns, context, masked, unresolved, binding);
        binding.expansions.emplace_back(table_list, expand(*table_list, columns));
        for (const auto & child : ast.children)
            if (child != list->column_list)
                bindNames(*child, columns, context, masked, unresolved, binding);
        return;
    }
    /// the names of `t.COLUMNS(...)` stay bound for existence, and those that the transformers discard are not read
    if (const auto * list = ast.as<ASTQualifiedColumnsListMatcher>())
    {
        auto table_list = ast.clone();
        eraseUnbound(table_list->as<ASTQualifiedColumnsListMatcher &>().column_list->children, columns, masked);
        const auto matcher = buildQueryTree(table_list, context);
        for (const auto & name : table_list->as<ASTQualifiedColumnsListMatcher &>().column_list->children)
            if (!matcher->as<MatcherNode &>().isColumnDiscardedByTransformers(name->as<ASTIdentifier &>().name()))
                bindNames(*name, columns, context, masked, unresolved, binding);
        binding.expansions.emplace_back(table_list, expand(*table_list, columns));
        for (const auto & child : ast.children)
            if (child != list->column_list)
                bindNames(*child, columns, context, masked, unresolved, binding);
        return;
    }
    if (const auto * function = ast.as<ASTFunction>(); function && function->name == "lambda")
    {
        NameSet inner = masked;
        for (auto & name : RequiredSourceColumnsMatcher::extractNamesFromLambda(*function))
            inner.insert(std::move(name));
        bindNames(*function->arguments->children[1], columns, context, inner, unresolved, binding);
        return;
    }
    if (const auto * identifier = ast.as<ASTIdentifier>())
    {
        const auto & name = identifier->name();
        /// an `ALIAS` expression is written at table scope
        if (!masked.contains(name) && bindColumn(name, columns, binding) && columns.hasAlias(name))
            bindNames(*columns.getDefault(name)->expression, columns, context, {}, unresolved, binding);
    }
    for (const auto & child : ast.children)
        bindNames(*child, columns, context, masked, unresolved, binding);
}

/// the analyzer reads a projection with every column as ordinary, so a matcher expands over all of them
Names expand(const IAST & matcher, const ColumnsDescription & columns)
{
    const ASTs * listed = nullptr;
    if (const auto * list = matcher.as<ASTColumnsListMatcher>())
        listed = &list->column_list->children;
    else if (const auto * qualified_list = matcher.as<ASTQualifiedColumnsListMatcher>())
        listed = &qualified_list->column_list->children;
    else if (matcher.as<ASTColumnsExceptTransformer>())
        listed = &matcher.children;
    if (listed)
    {
        Names names;
        for (const auto & name : *listed)
            if (describeColumn(name->as<ASTIdentifier &>().name(), columns))
                names.push_back(name->as<ASTIdentifier &>().name());
        return names;
    }
    const auto * regexp = matcher.as<ASTColumnsRegexpMatcher>();
    MatcherNode node = regexp ? MatcherNode(regexp->getPattern()) : MatcherNode();
    Names names;
    for (const auto & column : columns.getAll())
        if (node.isMatchingColumn(column.name))
            names.push_back(column.name);
    return names;
}

/// as `resolveFunction` and `TranslateQualifiedNamesMatcher`, `*` is removed from the arguments of `count` and `countState`,
/// also with combinators that keep the argument types, so `count(*)` reads no column
bool removesAsterisk(const ASTFunction & function)
{
    String name = function.name;
    while (const auto combinator = AggregateFunctionCombinatorFactory::instance().tryFindSuffix(name))
    {
        if (combinator->transformsArgumentTypes())
            return false;
        name.resize(name.size() - combinator->getName().size());
    }
    const auto lowercase = Poco::toLower(name);
    return (lowercase == "count" || lowercase == "countstate") && Poco::toLower(function.name) != "countdistinct";
}

void bindExpansions(
    const ASTPtr & ast,
    const ColumnsDescription & columns,
    const ContextPtr & context,
    const UnorderedSetWithMemoryTracking<const IAST *> & unresolved,
    HypotheticalBinding & binding)
{
    if (unresolved.contains(ast.get()))
        return;
    if (ast->as<ASTAsterisk>() || ast->as<ASTColumnsRegexpMatcher>())
    {
        const auto matcher = buildQueryTree(ast, context);
        auto names = expand(*ast, columns);
        for (const auto & name : names)
            if (!matcher->as<MatcherNode &>().isColumnDiscardedByTransformers(name))
                bindColumn(name, columns, binding);
        binding.expansions.emplace_back(ast, std::move(names));
    }
    const auto * function = ast->as<ASTFunction>();
    const bool skip_asterisk = function && function->arguments && removesAsterisk(*function);
    for (const auto & child : ast->children)
    {
        if (skip_asterisk && child == function->arguments)
        {
            for (const auto & argument : child->children)
                if (!argument->as<ASTAsterisk>())
                    bindExpansions(argument, columns, context, unresolved, binding);
            continue;
        }
        bindExpansions(child, columns, context, unresolved, binding);
    }
}

bool hasAlias(const IAST & ast)
{
    return !ast.tryGetAlias().empty() || std::ranges::any_of(ast.children, [](const ASTPtr & child) { return hasAlias(*child); });
}

/// as `resolveMatcher`, a `REPLACE` replacement is resolved only for a matched column that no earlier transformer takes
void collectUnresolved(
    const ASTPtr & ast,
    const ColumnsDescription & columns,
    const ContextPtr & context,
    UnorderedSetWithMemoryTracking<const IAST *> & unresolved,
    HypotheticalBinding & binding)
{
    if (unresolved.contains(ast.get()) || ast->as<ASTSubquery>())
        return;
    if (const auto * function = ast->as<ASTFunction>(); function && function->name == "lambda")
        return;
    /// as `resolveFunction`, `count` and `countState` drop an unqualified `*` argument before resolving it
    if (const auto * function = ast->as<ASTFunction>(); function && function->arguments && removesAsterisk(*function))
        for (const auto & argument : function->arguments->children)
            if (const auto * argument_asterisk = argument->as<ASTAsterisk>(); argument_asterisk && !argument_asterisk->expression)
                unresolved.insert(argument.get());

    const auto * asterisk = ast->as<ASTAsterisk>();
    const auto * regexp = ast->as<ASTColumnsRegexpMatcher>();
    const auto * list = ast->as<ASTColumnsListMatcher>();
    ASTPtr transformers;
    if (asterisk && !asterisk->expression)
        transformers = asterisk->transformers;
    else if (regexp && !regexp->expression)
        transformers = regexp->transformers;
    else if (list && !list->expression
        && std::ranges::none_of(list->column_list->children, [](const ASTPtr & name) { return name->as<ASTIdentifier &>().compound(); }))
        transformers = list->transformers;

    if (transformers)
    {
        const auto query_tree = buildQueryTree(ast, context);
        auto & matcher = query_tree->as<MatcherNode &>();
        const auto & nodes = matcher.getColumnTransformers().getNodes();
        for (size_t i = 0; i < nodes.size(); ++i)
        {
            if (!nodes[i]->as<ReplaceColumnTransformerNode>())
                continue;
            for (const auto & replacement : transformers->children[i]->children)
            {
                const auto & name = replacement->as<ASTColumnsReplaceTransformer::Replacement &>().name;
                const bool taken_here = matcher.isMatchingColumn(name) && matcher.findDiscardingTransformer(name) == nodes[i].get();
                const bool other_kind = regexp && !columns.tryGetColumn(GetColumnsOptions::AllPhysicalAndAliases, name);
                if (!taken_here || other_kind)
                    unresolved.insert(replacement.get());
                /// the replacement becomes active when its target turns into a kind that the regexp lists
                if (taken_here && other_kind && columns.has(name))
                    binding.unlisted_targets.emplace(name, *describeColumn(name, columns));
            }
        }
    }
    for (const auto & child : ast->children)
        collectUnresolved(child, columns, context, unresolved, binding);
}

HypotheticalBinding bindDefinition(
    const ASTPtr & definition, const Names & required_columns, const StorageInMemoryMetadata & metadata, const ContextPtr & context)
{
    HypotheticalBinding binding;
    const auto & columns = metadata.getColumns();
    for (const auto & name : required_columns)
        bindColumn(name, columns, binding);
    UnorderedSetWithMemoryTracking<const IAST *> unresolved;
    /// an alias is visible in the whole query, so it can rename a listed column or be read outside its replacement
    if (!hasAlias(*definition))
        collectUnresolved(definition, columns, context, unresolved, binding);
    bindNames(*definition, columns, context, {}, unresolved, binding);
    bindExpansions(definition, columns, context, unresolved, binding);
    for (const auto & [matcher, names] : binding.expansions)
        for (const auto & name : names)
            binding.expanded_columns.insert(columns.getColumnOrSubcolumn(GetColumnsOptions::All, name).getNameInStorage());
    if (metadata.hasSettingsChanges())
        binding.settings = metadata.getSettingsChanges()->formatWithSecretsOneLine();
    return binding;
}

bool sameTable(const StorageID & a, const StorageID & b)
{
    return a.uuid != UUIDHelpers::Nil && a.uuid == b.uuid;
}

/// false when if_not_exists suppressed the insert, throws when the name is taken
template <typename EntryT>
bool prepareInsert(
    std::vector<EntryT> & entries, const StorageID & table_id, const String & name, bool if_not_exists, const char * kind)
{
    for (const auto & entry : entries)
    {
        if (sameTable(entry.table_id, table_id) && entry.name() == name)
        {
            if (if_not_exists)
                return false;
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Hypothetical {} '{}' already exists on {}.{}",
                kind,
                name,
                table_id.getDatabaseName(),
                table_id.getTableName());
        }
    }
    return true;
}

template <typename EntryT>
bool eraseOrThrow(
    std::vector<EntryT> & entries, const StorageID & table_id, const String & name, bool if_exists, const char * kind)
{
    auto pos = std::ranges::find_if(entries, [&](const EntryT & e) { return e.name() == name && sameTable(e.table_id, table_id); });
    if (pos == entries.end())
    {
        if (if_exists)
            return false;
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Hypothetical {} '{}' does not exist on {}.{}",
            kind,
            name,
            table_id.getDatabaseName(),
            table_id.getTableName());
    }

    entries.erase(pos);
    return true;
}

}

HypotheticalBinding
HypotheticalBinding::of(const IndexDescription & index, const StorageInMemoryMetadata & metadata, const ContextPtr & context)
{
    return bindDefinition(index.definition_ast, index.expression->getRequiredColumns(), metadata, context);
}

HypotheticalBinding
HypotheticalBinding::of(const ProjectionDescription & projection, const StorageInMemoryMetadata & metadata, const ContextPtr & context)
{
    return bindDefinition(projection.definition_ast, projection.required_columns, metadata, context);
}

String HypotheticalBinding::changeIn(const StorageInMemoryMetadata & metadata, const ContextPtr & context, const StorageID & table_id) const
{
    const auto & current = metadata.getColumns();
    String change;
    NameSet names = expanded_columns;
    for (const auto & [name, before] : columns)
    {
        names.insert(before.name_in_storage);
        const auto now = describeColumn(name, current);
        if (now && now->default_kind == ColumnDefaultKind::Alias)
            collectReads(*current.getDefault(now->name_in_storage)->expression, current, names);
        if (!change.empty() || now == before)
            continue;
        /// defaults that differ only in masked text describe the same
        if (describe(before) == describe(now))
            change = fmt::format("the default of column {} changed", backQuote(name));
        else
            change = fmt::format("column {} was {}, now {}", backQuote(name), describe(before), describe(now));
    }
    for (const auto & [matcher, before] : expansions)
    {
        auto now = expand(*matcher, current);
        if (change.empty() && now != before)
            change = fmt::format(
                "the columns under `{}` were ({}), now ({})", matcher->formatForErrorMessage(), fmt::join(before, ", "), fmt::join(now, ", "));
        for (const auto & name : now)
            names.insert(current.getColumnOrSubcolumn(GetColumnsOptions::All, name).getNameInStorage());
    }
    for (const auto & [name, before] : unlisted_targets)
    {
        names.insert(name);
        if (change.empty() && current.tryGetColumn(GetColumnsOptions::AllPhysicalAndAliases, name))
            change = fmt::format("column {} was {}, now {}", backQuote(name), describe(before), describe(describeColumn(name, current)));
    }
    if (change.empty() && settings != (metadata.hasSettingsChanges() ? metadata.getSettingsChanges()->formatWithSecretsOneLine() : ""))
        change = "the table settings changed";
    /// the change describes bound columns, so it needs SELECT on them, as they were and as they are now
    if (!change.empty())
        context->checkAccess(AccessType::SELECT, table_id, Names(names.begin(), names.end()));
    return change;
}

bool HypotheticalObjectStore::add(
    const StorageID & table_id, const IndexDescription & index, const HypotheticalBinding & binding, bool if_not_exists)
{
    std::lock_guard lock(mutex);
    forgetObjectsOfGoneTables();
    if (!prepareInsert(entries, table_id, index.name, if_not_exists, "index"))
        return false;
    entries.push_back({table_id, index, binding});
    return true;
}

bool HypotheticalObjectStore::remove(const StorageID & table_id, const String & index_name, bool if_exists)
{
    std::lock_guard lock(mutex);
    forgetObjectsOfGoneTables();
    return eraseOrThrow(entries, table_id, index_name, if_exists, "index");
}

void HypotheticalObjectStore::clear()
{
    std::lock_guard lock(mutex);
    forgetObjectsOfGoneTables();
    entries.clear();
}

std::vector<HypotheticalObjectStore::Entry> HypotheticalObjectStore::getForTable(const StorageID & table_id) const
{
    std::lock_guard lock(mutex);
    forgetObjectsOfGoneTables();
    std::vector<Entry> result;
    for (const auto & entry : entries)
    {
        if (sameTable(entry.table_id, table_id))
            result.push_back(entry);
    }
    return result;
}

std::vector<HypotheticalObjectStore::Entry> HypotheticalObjectStore::getAll() const
{
    std::lock_guard lock(mutex);
    forgetObjectsOfGoneTables();
    return entries;
}

bool HypotheticalObjectStore::addProjection(
    const StorageID & table_id, const ProjectionDescription & projection, const HypotheticalBinding & binding, bool if_not_exists)
{
    std::lock_guard lock(mutex);
    forgetObjectsOfGoneTables();
    if (!prepareInsert(projection_entries, table_id, projection.name, if_not_exists, "projection"))
        return false;
    /// ProjectionDescription is move-only, so the caller's descriptor is cloned
    projection_entries.push_back({table_id, projection.clone(), binding});
    return true;
}

bool HypotheticalObjectStore::removeProjection(const StorageID & table_id, const String & projection_name, bool if_exists)
{
    std::lock_guard lock(mutex);
    forgetObjectsOfGoneTables();
    return eraseOrThrow(projection_entries, table_id, projection_name, if_exists, "projection");
}

void HypotheticalObjectStore::clearProjections()
{
    std::lock_guard lock(mutex);
    forgetObjectsOfGoneTables();
    projection_entries.clear();
}

std::vector<HypotheticalObjectStore::ProjectionEntry> HypotheticalObjectStore::getProjectionsForTable(const StorageID & table_id) const
{
    std::lock_guard lock(mutex);
    forgetObjectsOfGoneTables();
    std::vector<ProjectionEntry> result;
    for (const auto & entry : projection_entries)
    {
        if (sameTable(entry.table_id, table_id))
            result.push_back({entry.table_id, entry.projection.clone(), entry.binding});
    }
    return result;
}

std::vector<HypotheticalObjectStore::ProjectionEntry> HypotheticalObjectStore::getAllProjections() const
{
    std::lock_guard lock(mutex);
    forgetObjectsOfGoneTables();
    std::vector<ProjectionEntry> result;
    result.reserve(projection_entries.size());
    for (const auto & entry : projection_entries)
        result.push_back({entry.table_id, entry.projection.clone(), entry.binding});
    return result;
}

void HypotheticalObjectStore::forgetObjectsOfGoneTables() const
{
    const auto gone = [](const auto & entry)
    { return entry.table_id.uuid == UUIDHelpers::Nil || !DatabaseCatalog::instance().tryGetByUUID(entry.table_id.uuid).second; };
    std::erase_if(entries, gone);
    std::erase_if(projection_entries, gone);
}

}
