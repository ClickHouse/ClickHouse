#include <Analyzer/expandGraphTable.h>
#include <Access/Common/AccessFlags.h>
#include <Core/Settings.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTColumnsMatcher.h>
#include <Parsers/ASTCreateSQLFunctionQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTQualifiedAsterisk.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTWithElement.h>
#include <Parsers/GraphTable.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/StoragePropertyGraph.h>
#include <Storages/StorageTableProxy.h>
#include <Storages/getEffectiveRowPolicyFilter.h>
#include <Common/StringUtils.h>
#include <Common/checkStackSize.h>
#include <boost/algorithm/string/predicate.hpp>

namespace DB
{

namespace Setting
{
    extern const SettingsMap additional_table_filters;
    extern const SettingsBool enable_case_insensitive_syntax;
    extern const SettingsOverflowMode distinct_overflow_mode;
    extern const SettingsUInt64 max_expanded_ast_elements;
    extern const SettingsOverflowMode set_overflow_mode;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int TOO_BIG_AST;
    extern const int UNKNOWN_IDENTIFIER;
}

namespace
{

using Element = StoragePropertyGraph::Element;
using Elements = StoragePropertyGraph::Elements;
using Bindings = MapWithMemoryTracking<String, const Element *>;

using Pattern = GraphTable::Pattern;
using Traversal = GraphTable::Traversal;

void nameAnonymousElements(Pattern & pattern)
{
    NameSet names;
    for (const auto & term : pattern)
        names.insert(term.variable);
    size_t next_id = 0;
    for (auto & term : pattern)
        if (term.variable.empty())
        {
            do
            {
                term.variable = "__anonymous_graph_element_" + std::to_string(next_id);
                ++next_id;
            } while (names.contains(term.variable));
        }
}

/// The body of a lambda in `WITH` or of a SQL UDF is resolved in the scope of the call, which is the generated query.
/// It can name any column of a table there, such as a key that is not a property, and can make an expression that
/// looks like it reads keys only read other properties. So substitute such calls before `checkProperties`
/// sees the expressions, like the analyzer would do, and validate the result.
class UserFunctionInliner
{
public:
    UserFunctionInliner(const ASTPtr & query, const ContextPtr & context)
        : ignore_case(context->getSettingsRef()[Setting::enable_case_insensitive_syntax])
        , limit(context->getSettingsRef()[Setting::max_expanded_ast_elements])
    {
        collectAliases(query);
    }

    void inlineCalls(ASTPtr & ast, size_t depth = 0)
    {
        checkStackSize();
        for (auto & child : ast->children)
            inlineCalls(child, depth);
        auto * function = ast->as<ASTFunction>();
        if (!function || function->name == "lambda" || function->isWindowFunction())
            return;
        auto lambda = findLambda(function->name, 0);
        if (!lambda)
            return;
        if (depth > max_depth)
            throw Exception(ErrorCodes::TOO_BIG_AST, "Too deep nesting of lambdas and SQL user-defined functions in GRAPH_TABLE");
        if (function->parameters)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Lambda {} in GRAPH_TABLE cannot have parameters", function->name);

        const auto & lambda_args = lambda->as<ASTFunction &>().arguments->children;
        const auto & parameters = lambda_args[0]->as<ASTFunction &>().arguments->children;
        const ASTs arguments = function->arguments ? function->arguments->children : ASTs{};
        if (parameters.size() != arguments.size())
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Lambda {} in GRAPH_TABLE expects {} arguments, got {}", function->name, parameters.size(), arguments.size());
        MapWithMemoryTracking<String, ASTPtr> substitutions;
        for (size_t i = 0; i < parameters.size(); ++i)
            substitutions[parameters[i]->as<ASTIdentifier &>().name()] = arguments[i];

        auto alias = function->tryGetAlias();
        auto body = lambda_args[1]->clone();
        substitute(body, substitutions);
        if (!alias.empty())
            body->setAlias(alias);
        ast = body;
        inlineCalls(ast, depth + 1);
    }

private:
    static constexpr size_t max_depth = 100;
    const bool ignore_case;
    const size_t limit;
    size_t size = 0;
    MultiMapWithMemoryTracking<String, ASTPtr> aliases;

    [[nodiscard]] String normalize(const String & name) const { return ignore_case ? toLowerCopyASCII(name) : name; }

    void collectAliases(const ASTPtr & ast)
    {
        checkStackSize();
        if (auto alias = ast->tryGetAlias(); !alias.empty())
            aliases.emplace(normalize(alias), ast);
        for (const auto & child : ast->children)
            collectAliases(child);
    }

    static bool isLambda(const ASTPtr & ast)
    {
        const auto * function = ast->as<ASTFunction>();
        if (!function || function->name != "lambda" || !function->arguments || function->arguments->children.size() != 2)
            return false;
        const auto * parameters = function->arguments->children[0]->as<ASTFunction>();
        return parameters && parameters->name == "tuple" && parameters->arguments
            && std::ranges::all_of(parameters->arguments->children, [](const auto & parameter)
            {
                const auto * id = parameter->template as<ASTIdentifier>();
                return id && id->name_parts.size() == 1;
            });
    }

    /// An alias in the query takes precedence over a SQL UDF, as in the analyzer. An alias of a single identifier can
    /// name another lambda. Without the scopes of the analyzer, refuse a name that can mean several different lambdas.
    ASTPtr findLambda(const String & name, size_t depth)
    {
        if (depth > max_depth)
            throw Exception(ErrorCodes::TOO_BIG_AST, "Too deep nesting of aliases in GRAPH_TABLE");
        ASTPtr result;
        auto [begin, end] = aliases.equal_range(normalize(name));
        for (auto it = begin; it != end; ++it)
        {
            ASTPtr lambda;
            if (const auto * function = it->second->as<ASTFunction>(); function && function->name == "lambda")
            {
                if (!isLambda(it->second))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported lambda {} in GRAPH_TABLE", name);
                lambda = it->second;
            }
            else if (const auto * id = it->second->as<ASTIdentifier>(); id && id->name_parts.size() == 1 && normalize(id->name()) != normalize(name))
                lambda = findLambda(id->name(), depth + 1);
            if (!lambda)
                continue;
            if (result && result->formatWithSecretsOneLine() != lambda->formatWithSecretsOneLine())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Ambiguous lambda {} in GRAPH_TABLE: it has several definitions", name);
            result = lambda;
        }
        if (result)
            return result;
        if (auto udf = UserDefinedSQLFunctionFactory::instance().tryGet(name))
        {
            if (const auto * create = udf->as<ASTCreateSQLFunctionQuery>(); create && create->function_core)
            {
                if (!isLambda(create->function_core))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported SQL user-defined function {} in GRAPH_TABLE", name);
                return create->function_core;
            }
        }
        return nullptr;
    }

    /// A lambda nested in the body could rebind a parameter. `checkProperties` rejects nested lambdas anyway.
    void substitute(ASTPtr & ast, const MapWithMemoryTracking<String, ASTPtr> & substitutions)
    {
        checkStackSize();
        if (const auto * function = ast->as<ASTFunction>(); function && function->name == "lambda")
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Lambdas nested in the body of a lambda are not supported in GRAPH_TABLE");
        if (const auto * id = ast->as<ASTIdentifier>(); id && id->name_parts.size() == 1)
        {
            if (auto it = substitutions.find(id->name()); it != substitutions.end())
            {
                auto alias = id->tryGetAlias();
                ast = it->second->clone();
                if (!alias.empty())
                    ast->setAlias(alias);
                /// The size of the result can grow exponentially with the depth of the calls.
                size += ast->size();
                if (limit && size > limit)
                    throw Exception(ErrorCodes::TOO_BIG_AST, "GRAPH_TABLE expansion exceeds max_expanded_ast_elements ({})", limit);
            }
            return;
        }
        for (auto & child : ast->children)
            substitute(child, substitutions);
    }
};

/// Validate user expressions before adding the join predicates. Keys need not be exposed as properties.
/// Return whether every referenced vertex property is its single-column key.
bool checkProperties(const ASTPtr & ast, const Bindings & bindings, NameSet * variables = nullptr)
{
    checkStackSize();
    if (const auto * id = ast->as<ASTIdentifier>())
    {
        const auto & parts = id->name_parts;
        if (parts.size() != 2 || !bindings.contains(parts.front()))
            throw Exception(ErrorCodes::UNKNOWN_IDENTIFIER, "Expected a graph variable and property, got {}", id->formatForErrorMessage());
        const auto & element = *bindings.at(parts.front());
        if (element.properties && std::ranges::find(*element.properties, parts.back()) == element.properties->end())
            throw Exception(ErrorCodes::UNKNOWN_IDENTIFIER, "Unknown property {} of graph variable {}", parts.back(), parts.front());
        if (variables)
            variables->insert(parts.front());
        return element.isEdge() || (element.key.size() == 1 && element.key.front() == parts.back());
    }
    if (ast->as<ASTAsterisk>() || ast->as<ASTQualifiedAsterisk>() || ast->as<ASTColumnsRegexpMatcher>() || ast->as<ASTColumnsListMatcher>()
        || ast->as<ASTQualifiedColumnsRegexpMatcher>() || ast->as<ASTQualifiedColumnsListMatcher>() || ast->as<ASTSubquery>())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Graph expressions must reference individual properties");
    bool keys_only = true;
    for (const auto & child : ast->children)
        keys_only &= checkProperties(child, bindings, variables);
    return keys_only;
}

ASTPtr takeConjunction(ASTs & predicates)
{
    if (predicates.size() == 1)
    {
        auto result = predicates.front();
        predicates.clear();
        return result;
    }
    auto result = makeASTFunction("and");
    result->arguments->children.swap(predicates);
    return result;
}

ASTPtr equalKeys(const String & left, const Names & left_key, const String & right, const Names & right_key)
{
    ASTs predicates;
    for (size_t i = 0; i < left_key.size(); ++i)
        predicates.push_back(makeASTFunction("equals", make_intrusive<ASTIdentifier>(Strings{left, left_key[i]}),
            make_intrusive<ASTIdentifier>(Strings{right, right_key[i]})));
    return takeConjunction(predicates);
}

void addTable(
    ASTTablesInSelectQuery & tables,
    const ASTPtr & identifier,
    const String & alias,
    const ASTPtr & condition = {},
    JoinStrictness strictness = JoinStrictness::All,
    JoinKind kind = JoinKind::Inner)
{
    auto table = make_intrusive<ASTTablesInSelectQueryElement>();
    if (!tables.children.empty())
    {
        auto join = make_intrusive<ASTTableJoin>();
        if (condition)
        {
            join->kind = kind;
            join->strictness = strictness;
            join->set(join->on_expression, condition);
        }
        else
            join->kind = JoinKind::Cross;
        table->set(table->table_join, join);
    }
    auto expression = make_intrusive<ASTTableExpression>();
    identifier->setAlias(alias);
    if (identifier->as<ASTSubquery>())
        expression->set(expression->subquery, identifier);
    else
        expression->set(expression->database_and_table_name, identifier);
    table->set(table->table_expression, expression);
    tables.children.push_back(table);
}

ASTPtr columnRef(const String & variable, const String & column)
{
    return make_intrusive<ASTIdentifier>(Strings{variable, column});
}

/// `checkProperties` sees only the text of `GRAPH_TABLE`. A `WITH` lambda or a SQL UDF expands later, in the scope
/// of the generated query, and its body can name any column of a table in that scope. So, if the element declares
/// its properties, read it through a subquery with only these properties and the keys for the internal joins.
ASTPtr sourceTable(const Element & element)
{
    auto table = make_intrusive<ASTTableIdentifier>(element.database, element.table);
    if (!element.properties)
        return table;
    auto projection = make_intrusive<ASTExpressionList>();
    NameSet columns;
    for (const auto * names : {&element.key, &element.source.key, &element.destination.key, &*element.properties})
        for (const auto & name : *names)
            if (columns.insert(name).second)
                projection->children.push_back(make_intrusive<ASTIdentifier>(name));
    auto select = make_intrusive<ASTSelectQuery>();
    select->setExpression(ASTSelectQuery::Expression::SELECT, projection);
    auto tables = make_intrusive<ASTTablesInSelectQuery>();
    auto element_ast = make_intrusive<ASTTablesInSelectQueryElement>();
    auto expression = make_intrusive<ASTTableExpression>();
    expression->set(expression->database_and_table_name, table);
    element_ast->set(element_ast->table_expression, expression);
    tables->children.push_back(element_ast);
    select->setExpression(ASTSelectQuery::Expression::TABLES, tables);
    return make_intrusive<ASTSubquery>(makeASTUnionAll({select}));
}

/// Each distinct variable contributes one table. A repeated variable closes a cycle or connects two paths.
void joinElements(const Pattern & pattern, const Bindings & bindings, ASTTablesInSelectQuery & tables, ASTs & predicates)
{
    NameSet joined;
    for (size_t i = 0; i < pattern.size(); ++i)
    {
        const auto & term = pattern[i];
        const auto & variable = term.variable;
        const auto & element = *bindings.at(variable);
        ASTPtr condition;
        if (term.isEdge())
        {
            const auto & left = pattern[i - 1].variable;
            const auto & endpoint = term.reversed ? element.destination : element.source;
            condition = equalKeys(left, bindings.at(left)->key, variable, endpoint.key);
        }
        else if (i && pattern[i - 1].isEdge())
        {
            const auto & edge = pattern[i - 1];
            const auto & table = *bindings.at(edge.variable);
            const auto & endpoint = edge.reversed ? table.source : table.destination;
            condition = equalKeys(edge.variable, endpoint.key, variable, element.key);
        }

        if (!joined.insert(variable).second)
        {
            if (condition)
                predicates.push_back(condition);
            continue;
        }
        addTable(tables, sourceTable(element), variable, condition);
    }
}

/// An edge key can stand in for its vertex key only if the two have identical types and
/// equality preserves the value. In particular, don't substitute nullable keys or floats.
class GraphSources
{
public:
    GraphSources(const ContextPtr & context_, bool trusted_)
        : context(context_), trusted(trusted_)
    {
    }

    bool canReadKeys(const Pattern & pattern, const Bindings & bindings)
    {
        if (pattern.size() < 3)
            return false;
        NameSet edges;
        for (size_t i = 1; i < pattern.size(); i += 2)
        {
            const auto & term = pattern[i];
            if (!term.isEdge() || !edges.insert(term.variable).second)
                return false;
            const auto & edge = *bindings.at(term.variable);
            const auto & left = *bindings.at(pattern[i - 1].variable);
            const auto & right = *bindings.at(pattern[i + 1].variable);
            if (!matches(edge, edge.source, term.reversed ? right : left) || !matches(edge, edge.destination, term.reversed ? left : right))
                return false;
        }
        return true;
    }

    [[nodiscard]] bool hasTableFilters() const { return !context->getSettingsRef()[Setting::additional_table_filters].value.empty(); }

    [[nodiscard]] bool canSkipVertices(const Bindings & bindings) const
    {
        return trusted && !hasTableFilters() && std::ranges::all_of(bindings, [&](const auto & entry)
        {
            return metadata.at(entry.second).can_skip;
        });
    }

    [[nodiscard]] bool canDeduplicate() const
    {
        return !hasTableFilters() && context->getSettingsRef()[Setting::distinct_overflow_mode] == OverflowMode::THROW;
    }

    [[nodiscard]] bool hasIntegerKey(const Element & vertex) const
    {
        const auto & columns = metadata.at(&vertex).metadata->getColumns();
        return isInteger(columns.getPhysical(vertex.key.front()).type);
    }

    /// Each edge has two endpoints. If the average fan-out is below two, scanning a
    /// vertex table can be cheaper than building a set of every vertex for a filtered path.
    [[nodiscard]] bool isSparse(const Element & vertex, const Element & edge) const
    {
        const auto & vertex_rows = metadata.at(&vertex).rows;
        const auto & edge_rows = metadata.at(&edge).rows;
        return vertex_rows && edge_rows && *vertex_rows > *edge_rows / 2;
    }

    [[nodiscard]] bool canUseSet(const Bindings & bindings, const Element & vertex) const
    {
        return metadata.at(&vertex).rows && !hasTableFilters()
            && context->getSettingsRef()[Setting::set_overflow_mode] == OverflowMode::THROW
            && std::ranges::all_of(bindings, [&](const auto & entry) { return entry.second->isEdge() || entry.second == &vertex; });
    }

private:
    struct Source
    {
        StorageMetadataHandle metadata;
        std::optional<UInt64> rows;
        bool can_skip = false;
    };

    const ContextPtr & context;
    const bool trusted;
    MapWithMemoryTracking<const Element *, Source> metadata;

    const ColumnsDescription & columns(const Element & element)
    {
        auto & result = metadata[&element];
        if (!result.metadata)
        {
            const StorageID id(element.database, element.table);
            auto table = DatabaseCatalog::instance().getTable(id, context);
            if (auto proxy = std::dynamic_pointer_cast<StorageTableProxy>(table))
                table = proxy->getNested();
            result.metadata = table->getInMemoryMetadataPtr(context, false);
            /// Only elide lookups on plain tables. A view or a policy can hide vertices
            /// even if all foreign keys in the underlying data are valid.
            /// Check the actual engine: `isMergeTree` of an `Alias` answers for its target, and `Alias::read`
            /// checks the access to the target, which an elided read would skip.
            const bool local_table = castStorage<MergeTreeData>(table, DeferredTable::Load) || table->getName() == "Memory";

            result.can_skip = trusted && local_table
                && !MergeTreeData::hasEnabledMaskingPolicies(id, context)
                && (element.isEdge() || !getEffectiveRowPolicyFilter(*table, id, context));
            if (local_table && !result.can_skip)
                result.rows = table->totalRows(context);
            if (result.can_skip)
            {
                /// A key can disappear from the query entirely, e.g. for `count`.
                if (element.isEdge())
                {
                    context->checkAccess(AccessType::SELECT, id, element.source.key);
                    context->checkAccess(AccessType::SELECT, id, element.destination.key);
                }
                else
                    context->checkAccess(AccessType::SELECT, id, element.key);
            }
        }
        return result.metadata->getColumns();
    }

    bool matches(const Element & edge, const StoragePropertyGraph::Endpoint & endpoint, const Element & vertex)
    {
        if (vertex.key.size() != 1)
            return false;
        auto key = columns(vertex).tryGetPhysical(vertex.key.front());
        auto foreign_key = columns(edge).tryGetPhysical(endpoint.key.front());
        return key && foreign_key && (isInteger(key->type) || isUUID(key->type) || isString(key->type))
            && key->type->equals(*foreign_key->type) && key->type->getName() == foreign_key->type->getName();
    }
};

struct KeyReference
{
    String variable;
    String column;
};
using KeyReferences = MapWithMemoryTracking<String, KeyReference>;

void substituteKeys(ASTPtr & expression, const KeyReferences & keys)
{
    checkStackSize();
    if (const auto * id = expression->as<ASTIdentifier>())
    {
        if (auto it = keys.find(id->name_parts.front()); it != keys.end())
            expression = setAlias(columnRef(it->second.variable, it->second.column), id->tryGetAlias());
        return;
    }
    for (auto & child : expression->children)
        substituteKeys(child, keys);
}

void substituteProjectionKeys(ASTs & expressions, const KeyReferences & keys)
{
    for (auto & expression : expressions)
    {
        /// Keep the public name of expressions such as `a.id + b.id` across the rewrite.
        if (expression->as<ASTFunction>() && !expression->hasAlias())
            expression->setAlias(expression->getColumnName());
        substituteKeys(expression, keys);
    }
}

/// Identical `IN` subqueries share one prepared set, including across both ends of an edge.
ASTPtr vertexSet(const Element & vertex, const String & alias, const ASTPtr & filter = {})
{
    auto select = make_intrusive<ASTSelectQuery>();
    auto projection = make_intrusive<ASTExpressionList>();
    projection->children.push_back(columnRef(alias, vertex.key.front()));
    select->setExpression(ASTSelectQuery::Expression::SELECT, projection);
    auto tables = make_intrusive<ASTTablesInSelectQuery>();
    addTable(*tables, sourceTable(vertex), alias);
    if (filter)
        select->setExpression(ASTSelectQuery::Expression::WHERE, filter->clone());
    select->setExpression(ASTSelectQuery::Expression::TABLES, tables);
    return make_intrusive<ASTSubquery>(makeASTUnionAll({select}));
}

/// Join edges directly on their shared endpoints. Each vertex variable maps to one edge column.
KeyReferences joinEdges(
    const Pattern & pattern, const Bindings & bindings, ASTTablesInSelectQuery & tables, ASTs & predicates, const NameSet & filtered)
{
    /// Put the filtered end on the build side when both edge scans have the same estimate.
    const bool backwards = filtered.contains(pattern.front().variable) || filtered.contains(pattern[1].variable);
    KeyReferences keys;
    for (size_t step = 1; step < pattern.size(); step += 2)
    {
        size_t i = backwards ? pattern.size() - 1 - step : step;
        const auto & term = pattern[i];
        const auto & edge = *bindings.at(term.variable);
        ASTs conditions;
        auto bind = [&](const String & vertex, const Names & key)
        {
            auto [it, inserted] = keys.emplace(vertex, KeyReference{term.variable, key.front()});
            if (inserted)
                return;
            const auto & other = it->second;
            auto condition = makeASTFunction("equals", columnRef(other.variable, other.column), columnRef(term.variable, key.front()));
            (other.variable == term.variable ? predicates : conditions).push_back(condition);
        };
        bind(pattern[backwards ? i + 1 : i - 1].variable, (term.reversed != backwards ? edge.destination : edge.source).key);
        bind(pattern[backwards ? i - 1 : i + 1].variable, (term.reversed != backwards ? edge.source : edge.destination).key);
        auto table = sourceTable(edge);
        addTable(tables, table, term.variable, conditions.empty() ? ASTPtr{} : takeConjunction(conditions));
    }
    return keys;
}

/// Evaluating a non-deterministic expression once per vertex instead of once per match could change the result.
bool isKeyComparison(const ASTPtr & filter)
{
    const auto * function = filter->as<ASTFunction>();
    if (!function || !function->arguments || function->parameters || function->isWindowFunction())
        return false;
    const auto & name = function->name;
    const auto & args = function->arguments->children;
    return (name == "equals" || name == "less" || name == "greater" || name == "lessOrEquals" || name == "greaterOrEquals")
        && args.size() == 2 && args[0]->as<ASTIdentifier>() && args[1]->as<ASTLiteral>();
}

/// For a selective path through a sparse graph, probe with the vertices. A `RIGHT SEMI JOIN`
/// builds its hash table on the matching paths and preserves parallel edges. Each enclosing
/// query exposes the same keys, so the original projection is evaluated after all checks.
void probeWithVertices(
    ASTPtr & tables, ASTs & predicates, KeyReferences & keys, const Element & vertex, const String & checked)
{
    const String path = "__pgq_path";
    const String probe = "__pgq_vertex";
    auto projection = make_intrusive<ASTExpressionList>();
    for (auto & [_, key] : keys)
    {
        auto alias = "__pgq_key_" + std::to_string(projection->children.size());
        projection->children.push_back(setAlias(columnRef(key.variable, key.column), alias));
        key = {path, alias};
    }
    for (const auto & [variable, key] : keys)
    {
        if (variable == checked)
            continue;
        auto select = make_intrusive<ASTSelectQuery>();
        select->setExpression(ASTSelectQuery::Expression::SELECT, projection);
        select->setExpression(ASTSelectQuery::Expression::TABLES, std::move(tables));
        if (!predicates.empty())
            select->setExpression(ASTSelectQuery::Expression::WHERE, takeConjunction(predicates));
        auto outer = make_intrusive<ASTTablesInSelectQuery>();
        addTable(*outer, sourceTable(vertex), probe);
        addTable(*outer, make_intrusive<ASTSubquery>(makeASTUnionAll({select})), path,
            equalKeys(probe, vertex.key, path, {key.column}), JoinStrictness::Semi, JoinKind::Right);
        tables = outer;
        auto all_keys = make_intrusive<ASTQualifiedAsterisk>();
        all_keys->set(all_keys->qualifier, make_intrusive<ASTIdentifier>(path));
        projection = make_intrusive<ASTExpressionList>();
        projection->children.push_back(all_keys);
    }
}

ASTPtr buildSelect(const Pattern & pattern, const Bindings & bindings, const ASTs & columns, const ASTPtr & filter, GraphSources & sources)
{
    auto select = make_intrusive<ASTSelectQuery>();
    auto projection = make_intrusive<ASTExpressionList>();
    bool keys_only = true;
    NameSet projected;
    for (const auto & column : columns)
    {
        keys_only &= checkProperties(column, bindings, &projected);
        auto expression = column->clone();
        if (const auto * id = expression->as<ASTIdentifier>(); id && !id->hasAlias())
            expression->setAlias(id->shortName());
        projection->children.push_back(expression);
    }
    select->setExpression(ASTSelectQuery::Expression::SELECT, projection);
    ASTs predicates;
    NameSet filtered;
    if (filter)
        keys_only &= checkProperties(filter, bindings, &filtered);

    /// Both orientations match a loop. Emit it only in the forward arm.
    for (const auto & term : pattern)
    {
        if (term.kind != "undirected" || !term.reversed)
            continue;
        const auto & edge = *bindings.at(term.variable);
        if (edge.source.vertex == edge.destination.vertex)
            predicates.push_back(makeASTFunction("not", equalKeys(term.variable, edge.source.key, term.variable, edge.destination.key)));
    }
    ASTPtr tables = make_intrusive<ASTTablesInSelectQuery>();
    auto & joins = tables->as<ASTTablesInSelectQuery &>();
    auto remaining_filter = filter ? filter->clone() : nullptr;
    if (keys_only && sources.canReadKeys(pattern, bindings))
    {
        auto keys = joinEdges(pattern, bindings, joins, predicates, filtered);
        if (!sources.canSkipVertices(bindings))
        {
            const auto & vertex = *bindings.at(pattern.front().variable);
            const bool sparse = sources.isSparse(vertex, *bindings.at(pattern[1].variable));
            const bool use_set = sources.canUseSet(bindings, vertex);
            const bool selective = filter && filtered.size() == 1 && keys.contains(*filtered.begin()) && isKeyComparison(filter);
            const bool cycle = !filter && pattern.front().variable == pattern.back().variable;
            if (sparse && use_set && keys.size() > 1 && (selective || cycle)
                && std::ranges::all_of(projected, [&](const auto & variable) { return keys.contains(variable); }))
            {
                String checked;
                if (selective)
                {
                    checked = *filtered.begin();
                    const auto & key = keys.at(checked);
                    predicates.push_back(makeASTFunction("in", columnRef(key.variable, key.column), vertexSet(vertex, checked, filter)));
                    remaining_filter.reset();
                }
                probeWithVertices(tables, predicates, keys, vertex, checked);
            }
            else
            {
                /// On a single edge, `PREWHERE` can evaluate both `IN` checks on the entire
                /// block. Semi joins let the edge scan apply the key predicate before either
                /// lookup and propagate the predicate to the corresponding vertex table.
                const bool filter_edge_first = pattern.size() == 3 && selective;
                for (const auto & [variable, key] : keys)
                {
                    const auto & source = *bindings.at(variable);
                    if (use_set && !sparse && !filter_edge_first)
                        predicates.push_back(makeASTFunction("in", columnRef(key.variable, key.column), vertexSet(source, "__pgq_vertex")));
                    else
                        addTable(joins, sourceTable(source), variable,
                            equalKeys(key.variable, {key.column}, variable, source.key), JoinStrictness::Semi, JoinKind::Left);
                }
            }
        }
        substituteProjectionKeys(projection->children, keys);
        if (remaining_filter)
            substituteKeys(remaining_filter, keys);
    }
    else
        joinElements(pattern, bindings, joins, predicates);
    if (remaining_filter)
        predicates.push_back(remaining_filter);
    select->setExpression(ASTSelectQuery::Expression::TABLES, std::move(tables));
    if (!predicates.empty())
        select->setExpression(ASTSelectQuery::Expression::WHERE, takeConjunction(predicates));
    return select;
}

/// All paths from one seed have the same source. Require exact integer equality, as a
/// floating-point comparison can select several different integer keys.
bool isSingleSeed(const ASTPtr & seeds, const String & key)
{
    if (!seeds || !isKeyComparison(seeds))
        return false;
    const auto & function = seeds->as<ASTFunction &>();
    const auto & args = function.arguments->children;
    const auto type = args[1]->as<ASTLiteral &>().value.getType();
    return function.name == "equals" && args[0]->as<ASTIdentifier &>().shortName() == key
        && (type == Field::Types::UInt64 || type == Field::Types::Int64);
}

/// Breadth-first search. Every row of the frontier has the same distance, so alternative routes to
/// a pair in this iteration yield identical rows. The anti join excludes every earlier distance.
ASTPtr buildShortest(
    const Pattern & pattern,
    const Bindings & bindings,
    const ASTs & columns,
    const ASTPtr & filter,
    const Traversal & traversal,
    GraphSources & sources)
{
    const auto & start = pattern.front().variable;
    const auto & finish = pattern.back().variable;
    const auto & vertex = *bindings.at(start);
    const auto & edge = *bindings.at(pattern[1].variable);
    if (start == finish || edge.source.vertex != edge.destination.vertex || vertex.key.size() != 1 || pattern[1].kind == "undirected")
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "ANY SHORTEST requires distinct endpoint variables and a directed edge on one single-key vertex table");
    if (!traversal.path.empty() && bindings.contains(traversal.path))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Path variable {} is already bound", traversal.path);

    const auto & key = vertex.key.front();
    const auto & source = (pattern[1].reversed ? edge.destination : edge.source).key;
    const auto & target = (pattern[1].reversed ? edge.source : edge.destination).key;
    const auto vertex_table = [&] { return sourceTable(vertex); };
    auto unique_name = [&](String name)
    {
        while (bindings.contains(name))
            name += '_';
        return name;
    };
    const auto walk = unique_name("__pgq_walk");
    const auto hop = unique_name("__pgq_hop");
    const auto next_vertex = unique_name("__pgq_next");
    const bool read_keys = sources.canReadKeys(pattern, bindings);
    const bool trusted = read_keys && sources.canSkipVertices(bindings);
    const bool check_after_step = read_keys && !trusted && sources.canDeduplicate();
    const bool single_seed = read_keys && sources.hasIntegerKey(vertex) && isSingleSeed(traversal.seeds, key);
    const auto & next_table = trusted || check_after_step ? hop : next_vertex;
    const auto & next_key = trusted || check_after_step ? target : vertex.key;

    auto member = [&](bool seed)
    {
        auto query = make_intrusive<ASTSelectQuery>();
        auto tables = make_intrusive<ASTTablesInSelectQuery>();
        auto projection = make_intrusive<ASTExpressionList>();
        auto project = [&](const ASTPtr & expression, const String & alias)
        {
            expression->setAlias(alias);
            projection->children.push_back(expression);
        };
        if (seed)
        {
            addTable(*tables, vertex_table(), start);
            if (traversal.seeds)
            {
                checkProperties(traversal.seeds, {{start, &vertex}});
                query->setExpression(ASTSelectQuery::Expression::WHERE, traversal.seeds->clone());
            }
        }
        else
            addTable(*tables, make_intrusive<ASTTableIdentifier>(walk), "frontier");

        const bool zero = seed && traversal.include_zero;
        if (!zero)
        {
            auto condition = seed ? equalKeys(start, vertex.key, hop, source) : equalKeys("frontier", {"dst"}, hop, source);
            addTable(*tables, sourceTable(edge), hop, condition);
            if (!trusted && !check_after_step)
                addTable(*tables, vertex_table(), next_vertex, equalKeys(hop, target, next_vertex, vertex.key));
        }
        if (!seed)
        {
            auto seen = equalKeys(next_table, next_key, "seen", {"dst"});
            if (!single_seed)
                seen = makeASTFunction("and", equalKeys("frontier", {"src"}, "seen", {"src"}), seen);
            addTable(*tables, make_intrusive<ASTTableIdentifier>(walk + "_settled"), "seen", seen, JoinStrictness::Anti, JoinKind::Left);
        }
        project(seed ? columnRef(start, key) : columnRef("frontier", "src"), "src");
        project(zero ? columnRef(start, key) : columnRef(next_table, next_key.front()), "dst");
        if (seed)
            project(makeASTFunction("toUInt64", make_intrusive<ASTLiteral>(UInt64(!zero))), "distance");
        else
            project(makeASTFunction("plus", columnRef("frontier", "distance"), make_intrusive<ASTLiteral>(UInt64(1))), "distance");
        query->setExpression(ASTSelectQuery::Expression::SELECT, projection);
        query->setExpression(ASTSelectQuery::Expression::TABLES, tables);
        if (check_after_step && !zero)
        {
            /// Check each new endpoint pair once, even if many paths reached it at this
            /// depth. Build the semi join on the new frontier and probe with visible vertices.
            query->distinct = true;
            auto outer = make_intrusive<ASTTablesInSelectQuery>();
            addTable(*outer, vertex_table(), next_vertex);
            addTable(*outer, make_intrusive<ASTSubquery>(makeASTUnionAll({query})), "step",
                equalKeys(next_vertex, vertex.key, "step", {"dst"}), JoinStrictness::Semi, JoinKind::Right);
            query = make_intrusive<ASTSelectQuery>();
            projection = make_intrusive<ASTExpressionList>();
            for (const auto * column : {"src", "dst", "distance"})
                project(columnRef("step", column), column);
            query->setExpression(ASTSelectQuery::Expression::SELECT, projection);
            query->setExpression(ASTSelectQuery::Expression::TABLES, outer);
        }
        return query;
    };

    auto cte = make_intrusive<ASTWithElement>();
    cte->name = walk;
    cte->key_columns = make_intrusive<ASTExpressionList>();
    if (!single_seed)
        cte->key_columns->children.push_back(make_intrusive<ASTIdentifier>("src"));
    cte->key_columns->children.push_back(make_intrusive<ASTIdentifier>("dst"));
    cte->set(cte->subquery, make_intrusive<ASTSubquery>(makeASTUnionAll({member(true), member(false)})));
    auto with = make_intrusive<ASTExpressionList>();
    with->children.push_back(cte);

    auto tables = make_intrusive<ASTTablesInSelectQuery>();
    addTable(*tables, make_intrusive<ASTTableIdentifier>(walk), walk);

    Bindings endpoints{{start, &vertex}, {finish, &vertex}};
    auto projection = make_intrusive<ASTExpressionList>();
    bool keys_only = true;
    for (const auto & column : columns)
    {
        auto expression = column->clone();
        if (const auto * f = column->as<ASTFunction>(); f && boost::iequals(f->name, "path_length"))
        {
            if (traversal.path.empty() || f->parameters || f->isWindowFunction() || !f->arguments || f->arguments->children.size() != 1
                || !f->arguments->children[0]->as<ASTIdentifier>() || f->arguments->children[0]->as<ASTIdentifier &>().name() != traversal.path)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "PATH_LENGTH requires the matched path variable");
            expression = columnRef(walk, "distance");
            expression->setAlias(column->getAliasOrColumnName());
        }
        else
        {
            keys_only &= checkProperties(expression, endpoints);
            if (const auto * id = expression->as<ASTIdentifier>(); id && !id->hasAlias())
                expression->setAlias(id->shortName());
        }
        projection->children.push_back(expression);
    }
    auto result_filter = filter ? filter->clone() : nullptr;
    if (result_filter)
        keys_only &= checkProperties(result_filter, endpoints);
    if (keys_only && !sources.hasTableFilters())
    {
        /// The seed and each hop already checked endpoint existence and visibility.
        KeyReferences keys{{start, {walk, "src"}}, {finish, {walk, "dst"}}};
        substituteProjectionKeys(projection->children, keys);
        if (result_filter)
            substituteKeys(result_filter, keys);
    }
    else
    {
        addTable(*tables, vertex_table(), start, equalKeys(walk, {"src"}, start, vertex.key));
        addTable(*tables, vertex_table(), finish, equalKeys(walk, {"dst"}, finish, vertex.key));
    }
    auto select = make_intrusive<ASTSelectQuery>();
    select->recursive_with = true;
    select->setExpression(ASTSelectQuery::Expression::WITH, with);
    select->setExpression(ASTSelectQuery::Expression::SELECT, projection);
    select->setExpression(ASTSelectQuery::Expression::TABLES, tables);
    if (result_filter)
        select->setExpression(ASTSelectQuery::Expression::WHERE, std::move(result_filter));
    return select;
}

/// Enumerate the possible table bindings for each pattern. An unlabeled element can match several tables, but each edge
/// fixes both endpoint tables. Keep only a single path on the stack and bound the expansion as we go.
class GraphExpansion
{
public:
    GraphExpansion(const StoragePropertyGraph & storage, GraphTable & graph, const ContextPtr & context)
        : elements(storage.getElements())
        , sources(context, storage.isTrusted())
        , pattern(graph.pattern)
        , traversal(graph.traversal)
        , columns(graph.columns->children)
        , filter(graph.filter)
        , limit(context->getSettingsRef()[Setting::max_expanded_ast_elements])
    {
        nameAnonymousElements(pattern);
    }

    ASTPtr expand()
    {
        visit(0);
        if (selects.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "No vertex and edge tables satisfy the graph pattern and its labels");
        return make_intrusive<ASTSubquery>(makeASTUnionAll(std::move(selects)));
    }

private:
    const Elements & elements;
    GraphSources sources;
    Pattern & pattern;
    const std::optional<Traversal> & traversal;
    const ASTs & columns;
    ASTPtr filter;
    size_t limit;
    size_t size = 0;
    Bindings bindings;
    ASTs selects;

    void account(size_t count)
    {
        size += count;
        if (limit && size > limit)
            throw Exception(ErrorCodes::TOO_BIG_AST, "GRAPH_TABLE expansion exceeds max_expanded_ast_elements ({})", limit);
    }

    void visit(size_t i)
    {
        checkStackSize();
        if (i == pattern.size())
        {
            if (traversal && !selects.empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "ANY SHORTEST must resolve to one edge table");
            auto select = traversal ? buildShortest(pattern, bindings, columns, filter, *traversal, sources)
                                    : buildSelect(pattern, bindings, columns, filter, sources);
            account(select->size());
            selects.push_back(select);
            return;
        }

        auto & term = pattern[i];
        const Element * required_vertex = nullptr;
        if (i && pattern[i - 1].isEdge())
        {
            const auto & edge = pattern[i - 1];
            const auto & table = *bindings.at(edge.variable);
            required_vertex = &elements.at((edge.reversed ? table.source : table.destination).vertex);
        }
        for (const auto & [_, element] : elements)
        {
            account(1);
            if ((required_vertex && required_vertex != &element) || element.isEdge() != term.isEdge()
                || (!term.label.empty() && term.label != element.label))
                continue;
            auto [it, inserted] = bindings.emplace(term.variable, &element);
            if (it->second != &element)
                continue;
            if (term.isEdge())
            {
                const auto * left = bindings.at(pattern[i - 1].variable);
                if (term.kind != "incoming" && left == &elements.at(element.source.vertex))
                {
                    term.reversed = false;
                    visit(i + 1);
                }
                if (term.kind != "outgoing" && left == &elements.at(element.destination.vertex))
                {
                    term.reversed = true;
                    visit(i + 1);
                }
            }
            else
                visit(i + 1);
            if (inserted)
                bindings.erase(it);
        }
    }
};

}

ASTPtr expandGraphTable(const ASTPtr & function, const ContextPtr & context, const ASTPtr & query_root)
{
    StoragePropertyGraph::checkEnabled(context);
    auto query = GraphTable::tryRead(function->as<ASTFunction &>());
    if (!query)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected GRAPH_TABLE(graph MATCH pattern COLUMNS (...))");
    StorageID id(query->database.empty() ? context->getCurrentDatabase() : query->database, query->graph);
    context->checkAccess(AccessType::SELECT, id);
    auto storage = DatabaseCatalog::instance().getTable(id, context);
    if (auto proxy = std::dynamic_pointer_cast<StorageTableProxy>(storage))
        storage = proxy->getNested();
    auto graph = std::dynamic_pointer_cast<StoragePropertyGraph>(storage);
    if (!graph)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} is not a property graph", id.getNameForLogs());

    UserFunctionInliner inliner(query_root ? query_root : function, context);
    query->columns = query->columns->clone();
    for (auto & column : query->columns->children)
        inliner.inlineCalls(column);
    if (query->filter)
    {
        query->filter = query->filter->clone();
        inliner.inlineCalls(query->filter);
    }
    if (query->traversal && query->traversal->seeds)
    {
        query->traversal->seeds = query->traversal->seeds->clone();
        inliner.inlineCalls(query->traversal->seeds);
    }

    auto result = GraphExpansion(*graph, *query, context).expand();
    result->setAlias(function->tryGetAlias());
    return result;
}

}
