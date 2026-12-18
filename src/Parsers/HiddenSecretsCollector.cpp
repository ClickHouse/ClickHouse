#include <Parsers/HiddenSecretsCollector.h>

#include <Common/FieldVisitorToString.h>
#include <Common/HiddenSecret.h>
#include <Common/maskURIPassword.h>
#include <Common/quoteString.h>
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
    /// A message can show the value as it is written in the query, escaped.
    const String quoted = quoteString(value);
    addValue(std::string_view(quoted).substr(1, quoted.size() - 2));
}

void HiddenSecretsCollector::add(const Field & hidden)
{
    if (hidden.getType() == Field::Types::String)
        addString(hidden.safeGet<String>());
    else
        addValue(applyVisitor(FieldVisitorToString(), hidden));
}

void HiddenSecretsCollector::add(const IAST & hidden)
{
    addValue(hidden.formatWithSecretsOneLine());

    std::vector<const IAST *> nodes{&hidden};
    while (!nodes.empty())
    {
        const IAST * node = nodes.back();
        nodes.pop_back();
        if (const auto * literal = node->as<ASTLiteral>(); literal && literal->value.getType() == Field::Types::String)
            addString(literal->value.safeGet<String>());
        for (const auto & child : node->children)
            nodes.push_back(child.get());
    }
}

void HiddenSecretsCollector::add(std::string_view original, std::string_view masked)
{
    for (auto & value : collectHiddenValues(original, masked))
        values.push_back(std::move(value));
}

}
