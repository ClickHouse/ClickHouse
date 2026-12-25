#include <Analyzer/expandGraphTable.h>
#include <Access/Common/AccessFlags.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTColumnsMatcher.h>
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
#include <Storages/StoragePropertyGraph.h>
#include <Storages/StorageTableProxy.h>
#include <Common/checkStackSize.h>
#include <boost/algorithm/string/predicate.hpp>

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 max_expanded_ast_elements;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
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
                term.variable = "__anonymous_graph_element_" + std::to_string(next_id++);
            } while (names.contains(term.variable));
        }
}

/// Validate user expressions before adding the join predicates. Keys need not be exposed as properties.
void checkProperties(const ASTPtr & ast, const Bindings & bindings)
{
    checkStackSize();
    if (const auto * id = ast->as<ASTIdentifier>())
    {
        const auto & parts = id->name_parts;
        if (parts.size() != 2 || !bindings.contains(parts.front()))
            throw Exception(ErrorCodes::UNKNOWN_IDENTIFIER, "Expected a graph variable and property, got {}", id->formatForErrorMessage());
        const auto & properties = bindings.at(parts.front())->properties;
        if (properties && std::ranges::find(*properties, parts.back()) == properties->end())
            throw Exception(ErrorCodes::UNKNOWN_IDENTIFIER, "Unknown property {} of graph variable {}", parts.back(), parts.front());
    }
    if (ast->as<ASTAsterisk>() || ast->as<ASTQualifiedAsterisk>() || ast->as<ASTColumnsRegexpMatcher>() || ast->as<ASTColumnsListMatcher>()
        || ast->as<ASTQualifiedColumnsRegexpMatcher>() || ast->as<ASTQualifiedColumnsListMatcher>() || ast->as<ASTSubquery>())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Graph expressions must reference individual properties");
    for (const auto & child : ast->children)
        checkProperties(child, bindings);
}

ASTPtr conjunction(ASTs predicates)
{
    if (predicates.size() == 1)
        return predicates.front();
    auto result = makeASTFunction("and");
    result->arguments->children = std::move(predicates);
    return result;
}

ASTPtr equalKeys(const String & left, const Names & left_key, const String & right, const Names & right_key)
{
    ASTs predicates;
    for (size_t i = 0; i < left_key.size(); ++i)
        predicates.push_back(makeASTFunction("equals", make_intrusive<ASTIdentifier>(Strings{left, left_key[i]}),
            make_intrusive<ASTIdentifier>(Strings{right, right_key[i]})));
    return conjunction(std::move(predicates));
}

void addTable(ASTTablesInSelectQuery & tables, const ASTPtr & identifier, const String & alias, const ASTPtr & condition = {}, bool anti = false)
{
    auto table = make_intrusive<ASTTablesInSelectQueryElement>();
    if (!tables.children.empty())
    {
        auto join = make_intrusive<ASTTableJoin>();
        if (condition)
        {
            join->kind = anti ? JoinKind::Left : JoinKind::Inner;
            join->strictness = anti ? JoinStrictness::Anti : JoinStrictness::All;
            join->set(join->on_expression, condition);
        }
        else
            join->kind = JoinKind::Cross;
        table->set(table->table_join, join);
    }
    auto expression = make_intrusive<ASTTableExpression>();
    identifier->setAlias(alias);
    expression->set(expression->database_and_table_name, identifier);
    table->set(table->table_expression, expression);
    tables.children.push_back(table);
}

/// Each distinct variable contributes one table. A repeated variable closes a cycle or connects two paths.
ASTPtr buildSelect(const Pattern & pattern, const Bindings & bindings, const ASTs & columns, const ASTPtr & filter)
{
    auto select = make_intrusive<ASTSelectQuery>();
    auto projection = make_intrusive<ASTExpressionList>();
    for (const auto & column : columns)
    {
        checkProperties(column, bindings);
        auto expression = column->clone();
        if (const auto * id = expression->as<ASTIdentifier>(); id && !id->hasAlias())
            expression->setAlias(id->shortName());
        projection->children.push_back(expression);
    }
    select->setExpression(ASTSelectQuery::Expression::SELECT, projection);
    ASTs predicates;
    if (filter)
    {
        checkProperties(filter, bindings);
        predicates.push_back(filter->clone());
    }

    auto tables = make_intrusive<ASTTablesInSelectQuery>();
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
            /// Both orientations match a loop. Emit it only in the forward arm.
            if (term.kind == "undirected" && term.reversed && element.source.vertex == element.destination.vertex)
                predicates.push_back(makeASTFunction("not", equalKeys(variable, element.source.key, variable, element.destination.key)));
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
        addTable(*tables, make_intrusive<ASTTableIdentifier>(element.database, element.table), variable, condition);
    }
    select->setExpression(ASTSelectQuery::Expression::TABLES, tables);
    if (!predicates.empty())
        select->setExpression(ASTSelectQuery::Expression::WHERE, conjunction(std::move(predicates)));
    return select;
}

ASTPtr columnRef(const String & variable, const String & column)
{
    return make_intrusive<ASTIdentifier>(Strings{variable, column});
}

/// Breadth-first search. Every row of the frontier has the same distance, so alternative routes to
/// a pair in this iteration yield identical rows. The anti join excludes every earlier distance.
ASTPtr buildShortest(const Pattern & pattern, const Bindings & bindings, const ASTs & columns, const ASTPtr & filter, const Traversal & traversal)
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
    const auto vertex_table = [&] { return make_intrusive<ASTTableIdentifier>(vertex.database, vertex.table); };
    auto unique_name = [&](String name)
    {
        while (bindings.contains(name))
            name += '_';
        return name;
    };
    const auto walk = unique_name("__pgq_walk");
    const auto hop = unique_name("__pgq_hop");
    const auto next_vertex = unique_name("__pgq_next");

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
            addTable(*tables, make_intrusive<ASTTableIdentifier>(edge.database, edge.table), hop, condition);
            /// Check every intermediate vertex exists, including when referential integrity isn't enforced.
            addTable(*tables, vertex_table(), next_vertex, equalKeys(hop, target, next_vertex, vertex.key));
        }
        if (!seed)
        {
            auto seen = makeASTFunction("and", equalKeys("frontier", {"src"}, "seen", {"src"}),
                equalKeys(next_vertex, vertex.key, "seen", {"dst"}));
            addTable(*tables, make_intrusive<ASTTableIdentifier>(walk + "_settled"), "seen", seen, true);
        }
        project(seed ? columnRef(start, key) : columnRef("frontier", "src"), "src");
        project(columnRef(zero ? start : next_vertex, key), "dst");
        if (seed)
            project(makeASTFunction("toUInt64", make_intrusive<ASTLiteral>(UInt64(!zero))), "distance");
        else
            project(makeASTFunction("plus", columnRef("frontier", "distance"), make_intrusive<ASTLiteral>(UInt64(1))), "distance");
        query->setExpression(ASTSelectQuery::Expression::SELECT, projection);
        query->setExpression(ASTSelectQuery::Expression::TABLES, tables);
        return query;
    };

    auto cte = make_intrusive<ASTWithElement>();
    cte->name = walk;
    cte->key_columns = make_intrusive<ASTExpressionList>();
    cte->key_columns->children = {make_intrusive<ASTIdentifier>("src"), make_intrusive<ASTIdentifier>("dst")};
    cte->set(cte->subquery, make_intrusive<ASTSubquery>(makeASTUnionAll({member(true), member(false)})));
    auto with = make_intrusive<ASTExpressionList>();
    with->children.push_back(cte);

    auto tables = make_intrusive<ASTTablesInSelectQuery>();
    addTable(*tables, make_intrusive<ASTTableIdentifier>(walk), walk);
    addTable(*tables, vertex_table(), start, equalKeys(walk, {"src"}, start, vertex.key));
    addTable(*tables, vertex_table(), finish, equalKeys(walk, {"dst"}, finish, vertex.key));

    Bindings endpoints{{start, &vertex}, {finish, &vertex}};
    auto projection = make_intrusive<ASTExpressionList>();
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
            checkProperties(expression, endpoints);
            if (const auto * id = expression->as<ASTIdentifier>(); id && !id->hasAlias())
                expression->setAlias(id->shortName());
        }
        projection->children.push_back(expression);
    }
    auto select = make_intrusive<ASTSelectQuery>();
    select->recursive_with = true;
    select->setExpression(ASTSelectQuery::Expression::WITH, with);
    select->setExpression(ASTSelectQuery::Expression::SELECT, projection);
    select->setExpression(ASTSelectQuery::Expression::TABLES, tables);
    if (filter)
    {
        checkProperties(filter, endpoints);
        select->setExpression(ASTSelectQuery::Expression::WHERE, filter->clone());
    }
    return select;
}

/// Enumerate the possible table bindings for each pattern. An unlabeled element can match several tables, but each edge
/// fixes both endpoint tables. Keep only a single path on the stack and bound the expansion as we go.
class GraphExpansion
{
public:
    GraphExpansion(const Elements & elements_, GraphTable & graph, size_t limit_)
        : elements(elements_)
        , pattern(graph.pattern)
        , traversal(graph.traversal)
        , columns(graph.columns->children)
        , filter(graph.filter)
        , limit(limit_)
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
            auto select = traversal ? buildShortest(pattern, bindings, columns, filter, *traversal) : buildSelect(pattern, bindings, columns, filter);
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

ASTPtr expandGraphTable(const ASTPtr & function, const ContextPtr & context)
{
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

    auto result = GraphExpansion(graph->getElements(), *query, context->getSettingsRef()[Setting::max_expanded_ast_elements]).expand();
    result->setAlias(function->tryGetAlias());
    return result;
}

}
