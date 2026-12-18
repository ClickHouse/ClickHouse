#include <Parsers/HiddenSecretsCollector.h>

#include <Common/FieldVisitorToString.h>
#include <Common/HiddenSecret.h>
#include <Common/maskURIPassword.h>
#include <Common/quoteString.h>
#include <base/find_symbols.h>
#include <IO/WriteBufferFromString.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/IAST.h>

namespace DB
{

static constexpr size_t MIN_VALUE_SIZE = 8;

void HiddenSecretsCollector::addValue(std::string_view value)
{
    if (value.size() >= MIN_VALUE_SIZE && value != HIDDEN_SECRET)
        values.emplace_back(value);
}

void HiddenSecretsCollector::addString(const String & value)
{
    addValue(value);
    /// A message can show the value as it is written in the query, escaped: `quoteString` escapes these bytes.
    if (find_first_symbols<'\b', '\f', '\n', '\r', '\t', '\0', '\\', '\''>(value.data(), value.data() + value.size()) == value.data() + value.size())
        return;
    const String quoted = quoteString(value);
    addValue(std::string_view(quoted).substr(1, quoted.size() - 2));
}

void HiddenSecretsCollector::add(const Field & hidden)
{
    if (hidden.getType() == Field::Types::String)
    {
        addString(hidden.safeGet<String>());
        return;
    }
    addValue(applyVisitor(FieldVisitorToString(), hidden));
    /// A message can show any member of a composite literal, like `['key']`, on its own.
    if (hidden.getType() == Field::Types::Array)
    {
        for (const auto & member : hidden.safeGet<Array>())
            add(member);
    }
    else if (hidden.getType() == Field::Types::Tuple)
    {
        for (const auto & member : hidden.safeGet<Tuple>())
            add(member);
    }
    else if (hidden.getType() == Field::Types::Map)
    {
        for (const auto & member : hidden.safeGet<Map>())
            add(member);
    }
}

void HiddenSecretsCollector::add(const IAST & hidden)
{
    if (const auto * literal = hidden.as<ASTLiteral>())
    {
        add(literal->value);
        return;
    }
    if (const auto * identifier = hidden.as<ASTIdentifier>())
    {
        addValue(identifier->name());
        return;
    }

    WriteBufferFromOwnString text;
    hidden.format(text, IAST::FormatSettings(/*one_line=*/ true));
    addValue(text.str());

    std::vector<const IAST *> nodes{&hidden};
    while (!nodes.empty())
    {
        const IAST * node = nodes.back();
        nodes.pop_back();
        if (const auto * literal = node->as<ASTLiteral>())
            add(literal->value);
        for (const auto & child : node->children)
            nodes.push_back(child.get());
    }
}

Strings HiddenSecretsCollector::extractValues() &&
{
    /// A statement can repeat a value many times, like one password per authentication method.
    std::ranges::sort(values);
    values.erase(std::unique(values.begin(), values.end()), values.end());
    return std::move(values);
}

void HiddenSecretsCollector::add(std::string_view original, std::string_view masked)
{
    for (auto & value : collectHiddenValues(original, masked))
        values.push_back(std::move(value));
}

}
