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
    if (find_first_symbols<'\b', '\f', '\n', '\r', '\t', '\0', '\\', '\''>(value.data(), value.data() + value.size()) == value.data() + value.size())
    {
        addValue(value);
        return;
    }
    /// A message can show the value as it is written in the query, escaped by `quoteString`, which is also the size it counts by.
    const String quoted = quoteString(value);
    const std::string_view escaped = std::string_view(quoted).substr(1, quoted.size() - 2);
    if (escaped.size() < MIN_VALUE_SIZE)
        return;
    values.emplace_back(value);
    values.emplace_back(escaped);
}

void HiddenSecretsCollector::addMembers(const Field & composite)
{
    const auto add_member = [this](const Field & member)
    {
        if (member.getType() == Field::Types::String)
            addString(member.safeGet<String>());
        else if (member.getType() == Field::Types::Array || member.getType() == Field::Types::Tuple || member.getType() == Field::Types::Map)
            addMembers(member);
        else
            addValue(applyVisitor(FieldVisitorToString(), member));
    };
    if (composite.getType() == Field::Types::Array)
    {
        for (const auto & member : composite.safeGet<Array>())
            add_member(member);
    }
    else if (composite.getType() == Field::Types::Tuple)
    {
        for (const auto & member : composite.safeGet<Tuple>())
            add_member(member);
    }
    else if (composite.getType() == Field::Types::Map)
    {
        for (const auto & member : composite.safeGet<Map>())
            add_member(member);
    }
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
    addMembers(hidden);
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

void HiddenSecretsCollector::add(const IAST & original, std::string_view masked)
{
    if (masked == HIDDEN_SECRET_LITERAL)
        add(original);
    else
        add(original.formatWithSecretsOneLine(), masked);
}

void HiddenSecretsCollector::add(std::string_view original, std::string_view masked)
{
    for (auto & value : collectHiddenValues(original, masked))
        values.push_back(std::move(value));
}

}
