#include <Parsers/ParserPropertyGraph.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ExpressionListParsers.h>

namespace DB
{
namespace
{

using Pos = IParser::Pos;

bool parseName(Pos & pos, String & name, Expected & expected)
{
    ASTPtr identifier;
    if (!ParserIdentifier().parse(pos, identifier, expected))
        return false;
    name = identifier->as<ASTIdentifier &>().name();
    return true;
}

/// Store names as literals so the analyzer does not resolve them as expressions.
bool parseNames(Pos & pos, ASTPtr & names, Expected & expected)
{
    auto parse_name = [&]
    {
        String name;
        if (!parseName(pos, name, expected))
            return false;
        names->as<ASTFunction &>().arguments->children.push_back(make_intrusive<ASTLiteral>(name));
        return true;
    };
    return ParserToken(TokenType::OpeningRoundBracket).ignore(pos, expected)
        && ParserList::parseUtil(pos, expected, parse_name, false)
        && ParserToken(TokenType::ClosingRoundBracket).ignore(pos, expected);
}

bool parseEndpoint(Pos & pos, ASTs & args, Expected & expected, Keyword keyword)
{
    ASTPtr key = makeASTFunction("graphKey");
    ASTPtr referenced_key = makeASTFunction("graphKey");
    String vertex;
    if (!ParserKeyword(keyword).ignore(pos, expected) || !ParserKeyword(Keyword::KEY).ignore(pos, expected)
        || !parseNames(pos, key, expected) || !ParserKeyword(Keyword::REFERENCES).ignore(pos, expected)
        || !parseName(pos, vertex, expected))
        return false;
    if (pos->type == TokenType::OpeningRoundBracket && !parseNames(pos, referenced_key, expected))
        return false;
    args.push_back(makeASTFunction(keyword == Keyword::SOURCE ? "source" : "destination", key, make_intrusive<ASTLiteral>(vertex), referenced_key));
    return true;
}

bool parseElementTable(Pos & pos, ASTs & tables, Expected & expected, bool edge)
{
    ASTPtr table;
    if (!ParserCompoundIdentifier({.table_name = true}).parse(pos, table, expected))
        return false;
    const auto & id = table->as<ASTTableIdentifier &>();
    String alias = id.getTableName();
    if (ParserKeyword(Keyword::AS).ignore(pos, expected) && !parseName(pos, alias, expected))
        return false;

    ASTPtr key = makeASTFunction("graphKey");
    if (ParserKeyword(Keyword::KEY).ignore(pos, expected))
    {
        if (!parseNames(pos, key, expected))
            return false;
    }
    else if (!edge)
        return false;

    auto element = makeASTFunction(edge ? "edge" : "vertex", make_intrusive<ASTLiteral>(id.getDatabaseName()),
        make_intrusive<ASTLiteral>(id.getTableName()), make_intrusive<ASTLiteral>(alias), key);
    auto & args = element->arguments->children;
    if (edge && (!parseEndpoint(pos, args, expected, Keyword::SOURCE) || !parseEndpoint(pos, args, expected, Keyword::DESTINATION)))
        return false;

    String label = alias;
    if (ParserKeyword(Keyword::LABEL).ignore(pos, expected) && !parseName(pos, label, expected))
        return false;
    args.push_back(make_intrusive<ASTLiteral>(label));
    ASTPtr properties = makeASTFunction("allProperties");
    if (ParserKeyword(Keyword::NO_PROPERTIES).ignore(pos, expected))
        properties = makeASTFunction("properties");
    else if (ParserKeyword(Keyword::PROPERTIES).ignore(pos, expected))
    {
        if (pos->type == TokenType::OpeningRoundBracket)
        {
            properties = makeASTFunction("properties");
            if (!parseNames(pos, properties, expected))
                return false;
        }
        else if (!ParserKeyword(Keyword::ALL).ignore(pos, expected) || !ParserKeyword(Keyword::COLUMNS).ignore(pos, expected))
            return false;
    }
    args.push_back(properties);
    tables.push_back(element);
    return true;
}

struct PatternParser
{
    Pos & pos;
    Expected & expected;
    ASTs & pattern;
    ASTs filters;

    bool filter()
    {
        if (!ParserKeyword(Keyword::WHERE).ignore(pos, expected))
            return true;
        ASTPtr predicate;
        if (!ParserExpression().parse(pos, predicate, expected))
            return false;
        filters.push_back(predicate);
        return true;
    }

    bool element(String & variable, String & label)
    {
        if (!ParserKeyword(Keyword::IS).checkWithoutMoving(pos, expected) && !ParserKeyword(Keyword::WHERE).checkWithoutMoving(pos, expected))
            parseName(pos, variable, expected);
        if ((ParserToken(TokenType::Colon).ignore(pos, expected) || ParserKeyword(Keyword::IS).ignore(pos, expected))
            && !parseName(pos, label, expected))
            return false;
        return filter();
    }

    bool vertex()
    {
        String variable;
        String label;
        if (!ParserToken(TokenType::OpeningRoundBracket).ignore(pos, expected) || !element(variable, label)
            || !ParserToken(TokenType::ClosingRoundBracket).ignore(pos, expected))
            return false;
        pattern.push_back(makeASTFunction("vertex", make_intrusive<ASTLiteral>(variable), make_intrusive<ASTLiteral>(label)));
        return true;
    }

    bool edge()
    {
        String variable;
        String label;
        bool incoming = ParserToken(TokenType::Less).ignore(pos, expected);
        bool outgoing = !incoming && ParserToken(TokenType::Arrow).ignore(pos, expected);
        if (!outgoing)
        {
            if (!ParserToken(TokenType::Minus).ignore(pos, expected))
                return false;
            if (ParserToken(TokenType::OpeningSquareBracket).ignore(pos, expected))
            {
                if (!element(variable, label) || !ParserToken(TokenType::ClosingSquareBracket).ignore(pos, expected))
                    return false;
                outgoing = !incoming && ParserToken(TokenType::Arrow).ignore(pos, expected);
                if (!outgoing && !ParserToken(TokenType::Minus).ignore(pos, expected))
                    return false;
            }
        }
        const char * direction = incoming ? "incoming" : outgoing ? "outgoing" : "undirected";
        pattern.push_back(makeASTFunction(direction, make_intrusive<ASTLiteral>(variable), make_intrusive<ASTLiteral>(label)));
        return true;
    }

    bool path()
    {
        if (!vertex())
            return false;
        while (pos->type == TokenType::Less || pos->type == TokenType::Arrow || pos->type == TokenType::Minus)
            if (!edge() || !vertex())
                return false;
        return true;
    }
};

}

bool ParserCreatePropertyGraph::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    if (!ParserKeyword(Keyword::CREATE).ignore(pos, expected) || !ParserKeyword(Keyword::PROPERTY_GRAPH).ignore(pos, expected))
        return false;
    auto query = make_intrusive<ASTCreateQuery>();
    query->if_not_exists = ParserKeyword(Keyword::IF_NOT_EXISTS).ignore(pos, expected);
    ASTPtr graph;
    if (!ParserCompoundIdentifier({.table_name = true}).parse(pos, graph, expected))
        return false;
    const auto & id = graph->as<ASTTableIdentifier &>();
    if (auto database = id.getDatabase())
        query->set(query->database, database);
    query->set(query->table, id.getTable());

    auto engine = makeASTFunction("PropertyGraph");
    engine->setKind(ASTFunction::Kind::TABLE_ENGINE);
    auto tables = [&](bool edge)
    {
        auto parse_table = [&] { return parseElementTable(pos, engine->arguments->children, expected, edge); };
        return ParserToken(TokenType::OpeningRoundBracket).ignore(pos, expected)
            && ParserList::parseUtil(pos, expected, parse_table, false)
            && ParserToken(TokenType::ClosingRoundBracket).ignore(pos, expected);
    };
    if (!ParserKeyword(Keyword::VERTEX_TABLES).ignore(pos, expected) || !tables(false))
        return false;
    if (ParserKeyword(Keyword::EDGE_TABLES).ignore(pos, expected) && !tables(true))
        return false;
    if (ParserKeyword(Keyword::OPTIONS).ignore(pos, expected))
    {
        if (!ParserToken(TokenType::OpeningRoundBracket).ignore(pos, expected)
            || !ParserKeyword(Keyword::TRUSTED_MODE).ignore(pos, expected)
            || !ParserToken(TokenType::ClosingRoundBracket).ignore(pos, expected))
            return false;
        engine->arguments->children.push_back(makeASTFunction("trustedMode"));
    }

    auto storage = make_intrusive<ASTStorage>();
    storage->set(storage->engine, engine);
    query->set(query->storage, storage);
    node = query;
    return true;
}

bool ParserGraphTable::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    ASTPtr graph;
    if (!ParserKeyword(Keyword::GRAPH_TABLE).ignore(pos, expected) || !ParserToken(TokenType::OpeningRoundBracket).ignore(pos, expected)
        || !ParserCompoundIdentifier({.table_name = true}).parse(pos, graph, expected) || !ParserKeyword(Keyword::MATCH).ignore(pos, expected))
        return false;

    auto pattern = makeASTFunction("graphPattern");
    PatternParser parser{pos, expected, pattern->arguments->children, {}};
    ASTPtr match = pattern;
    if (pos->type == TokenType::OpeningRoundBracket)
    {
        if (!ParserList::parseUtil(pos, expected, [&] { return parser.path(); }, false))
            return false;
    }
    else
    {
        /// `MATCH [p =] ANY SHORTEST (a)-[:label]->+(b)`. The first predicate restricts the seeds,
        /// the last vertex and path predicates apply to the result of the traversal.
        String path;
        if (!ParserKeyword(Keyword::ANY).checkWithoutMoving(pos, expected)
            && (!parseName(pos, path, expected) || !ParserToken(TokenType::Equals).ignore(pos, expected)))
            return false;
        if (!ParserKeyword(Keyword::ANY).ignore(pos, expected))
            return false;
        ParserKeyword(Keyword::SHORTEST).ignore(pos, expected);
        if (!parser.vertex())
            return false;
        auto seeds = std::move(parser.filters);
        parser.filters.clear();
        if (!parser.edge() || !parser.filters.empty() || (pos->type != TokenType::Plus && pos->type != TokenType::Asterisk))
            return false;
        const String quantifier = pos->type == TokenType::Plus ? "+" : "*";
        ++pos;
        if (!parser.vertex())
            return false;
        auto traversal = makeASTFunction("graphShortest", pattern, make_intrusive<ASTLiteral>(path), make_intrusive<ASTLiteral>(quantifier));
        if (!seeds.empty())
            traversal->arguments->children.push_back(seeds.front());
        match = traversal;
    }

    ASTPtr columns;
    if (!parser.filter()
        || !ParserKeyword(Keyword::COLUMNS).ignore(pos, expected) || !ParserToken(TokenType::OpeningRoundBracket).ignore(pos, expected)
        || !ParserNotEmptyExpressionList(false).parse(pos, columns, expected)
        || !ParserToken(TokenType::ClosingRoundBracket).ignore(pos, expected) || !ParserToken(TokenType::ClosingRoundBracket).ignore(pos, expected))
        return false;
    auto projection = make_intrusive<ASTFunction>();
    projection->name = "graphColumns";
    projection->set(projection->arguments, columns);

    const auto & id = graph->as<ASTTableIdentifier &>();
    auto function = makeASTFunction("GRAPH_TABLE", make_intrusive<ASTLiteral>(id.getDatabaseName()),
        make_intrusive<ASTLiteral>(id.getTableName()), match, projection);
    function->setKind(ASTFunction::Kind::TABLE_FUNCTION);
    if (parser.filters.size() == 1)
        function->arguments->children.push_back(parser.filters.front());
    else if (!parser.filters.empty())
    {
        auto conjunction = makeASTFunction("and");
        conjunction->arguments->children = std::move(parser.filters);
        function->arguments->children.push_back(conjunction);
    }
    node = function;
    return true;
}

}
