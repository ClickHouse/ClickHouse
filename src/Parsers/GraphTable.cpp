#include <Parsers/GraphTable.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <IO/Operators.h>

namespace DB
{

namespace
{

const ASTFunction * getCall(const ASTPtr & node)
{
    const auto * fn = node->as<ASTFunction>();
    if (!fn || !fn->arguments || fn->parameters || fn->isWindowFunction() || fn->hasAlias())
        return nullptr;
    return fn;
}

bool readName(const ASTPtr & node, String & name)
{
    const auto * literal = node->as<ASTLiteral>();
    if (!literal || literal->value.getType() != Field::Types::String || literal->hasAlias())
        return false;
    name = literal->value.safeGet<String>();
    return true;
}

}

/// Also called for arbitrary function calls and deserialized ASTs, before query validation.
std::optional<GraphTable> GraphTable::tryRead(const ASTFunction & function)
{
    if (!function.arguments || function.parameters || function.isWindowFunction())
        return {};
    const auto & args = function.arguments->children;
    GraphTable result;
    if ((args.size() != 4 && args.size() != 5) || !readName(args[0], result.database) || !readName(args[1], result.graph) || result.graph.empty())
        return {};
    const auto * columns = getCall(args[3]);
    if (!columns || columns->name != "graphColumns" || columns->arguments->children.empty())
        return {};
    result.columns = columns->arguments;
    if (args.size() == 5)
        result.filter = args[4];

    const auto * pattern = getCall(args[2]);
    if (pattern && pattern->name == "graphShortest")
    {
        const auto & operands = pattern->arguments->children;
        String path;
        String quantifier;
        if ((operands.size() != 3 && operands.size() != 4) || !readName(operands[1], path) || !readName(operands[2], quantifier)
            || (quantifier != "*" && quantifier != "+"))
            return {};
        result.traversal = Traversal{std::move(path), quantifier == "*", operands.size() == 4 ? operands[3] : nullptr};
        pattern = getCall(operands[0]);
    }
    if (!pattern || pattern->name != "graphPattern")
        return {};
    for (const auto & element : pattern->arguments->children)
    {
        const auto * term = getCall(element);
        if (!term || term->arguments->children.size() != 2)
            return {};
        const auto & kind = term->name;
        if (kind != "vertex" && ((kind != "incoming" && kind != "outgoing" && kind != "undirected")
            || result.pattern.empty() || result.pattern.back().isEdge()))
            return {};
        String variable;
        String label;
        if (!readName(term->arguments->children[0], variable) || !readName(term->arguments->children[1], label))
            return {};
        result.pattern.push_back({std::move(variable), std::move(label), kind});
    }
    if (result.pattern.empty() || result.pattern.back().isEdge()
        || (result.traversal && (result.pattern.size() != 3 || !result.pattern[1].isEdge())))
        return {};
    return result;
}

void GraphTable::format(WriteBuffer & out, const IAST::FormatSettings & settings, IAST::FormatState & state, IAST::FormatStateStacked frame) const
{
    auto identifier = [&](const String & name) { settings.writeIdentifier(out, name, /*ambiguous=*/false); };
    frame.need_parens = false;
    out << "GRAPH_TABLE(";
    if (!database.empty())
    {
        identifier(database);
        out << '.';
    }
    identifier(graph);
    out << " MATCH ";
    if (traversal)
    {
        if (!traversal->path.empty())
        {
            identifier(traversal->path);
            out << " = ";
        }
        out << "ANY SHORTEST ";
    }
    for (size_t i = 0; i < pattern.size(); ++i)
    {
        const auto & term = pattern[i];
        if (i && !term.isEdge() && !pattern[i - 1].isEdge())
            out << ", ";
        if (term.isEdge())
            out << (term.kind == "incoming" ? "<-[" : "-[");
        else
            out << '(';
        if (!term.variable.empty())
            identifier(term.variable);
        if (!term.label.empty())
        {
            out << ':';
            identifier(term.label);
        }
        if (i == 0 && traversal && traversal->seeds)
        {
            out << " WHERE ";
            traversal->seeds->format(out, settings, state, frame);
        }
        if (term.isEdge())
        {
            out << (term.kind == "outgoing" ? "]->" : "]-");
            if (traversal)
                out << (traversal->include_zero ? '*' : '+');
        }
        else
            out << ')';
    }
    if (filter)
    {
        out << " WHERE ";
        filter->format(out, settings, state, frame);
    }
    out << " COLUMNS (";
    columns->format(out, settings, state, frame);
    out << "))";
}

}
