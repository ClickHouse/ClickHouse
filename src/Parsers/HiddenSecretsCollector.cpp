#include <Parsers/HiddenSecretsCollector.h>

#include <Common/FieldVisitorToString.h>
#include <Common/HiddenSecret.h>
#include <Common/maskURIPassword.h>
#include <Common/quoteString.h>
#include <Common/StringUtils.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/find_symbols.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <Formats/FormatSettings.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/IAST.h>

namespace DB
{

static constexpr size_t MIN_VALUE_SIZE = 8;

void HiddenSecretsCollector::addValue(std::string_view value)
{
    if (value.size() >= MIN_VALUE_SIZE && value != HIDDEN_SECRET)
        values.emplace_back(value);
}

void HiddenSecretsCollector::addEscaped(const String & value, String (*quote)(std::string_view))
{
    if (find_first_symbols<'\b', '\f', '\n', '\r', '\t', '\0', '\\', '\'', '`'>(value.data(), value.data() + value.size()) == value.data() + value.size())
    {
        addValue(value);
        return;
    }
    /// A message can show the value as it is written in the query, escaped, which is also the size it counts by.
    const String quoted = quote(value);
    const std::string_view escaped = std::string_view(quoted).substr(1, quoted.size() - 2);
    if (escaped.size() < MIN_VALUE_SIZE)
        return;
    values.emplace_back(value);
    values.emplace_back(escaped);
}

void HiddenSecretsCollector::addScalar(const Field & scalar)
{
    if (scalar.getType() == Field::Types::String)
    {
        const auto & value = scalar.safeGet<String>();
        addEscaped(value, quoteString);
        /// A `JSON` value is a string literal cast to `JSON`, and a message can show any of its members on its own.
        if ((value.starts_with('{') || value.starts_with('[')) && addJSONMembers(value))
            return;
        /// A composite with `JSON` values, like a `Tuple(JSON)` parameter, is its text, with each `JSON` value quoted.
        if (value.starts_with('(') || value.starts_with('[') || value.starts_with('{'))
            addQuotedJSONMembers(value);
        return;
    }
    const String text = applyVisitor(FieldVisitorToString(), scalar);
    addValue(text);
    /// Some types are written as a quoted literal, like `'2001:db8::1'`, and a message can show the value without the quotes.
    if (text.size() > 2 && text.front() == '\'' && text.back() == '\'')
        addValue(std::string_view(text).substr(1, text.size() - 2));
}

bool HiddenSecretsCollector::addJSONMembers(std::string_view text)
{
    const FormatSettings::JSON settings;
    Strings members;
    VectorWithMemoryTracking<const char *> open;
    const char * pos = text.data();
    const char * const end = text.data() + text.size();
    do
    {
        if (pos == end)
            return false;
        const char c = *pos;
        if (c == '{' || c == '[')
        {
            open.push_back(pos++);
        }
        else if (c == '}' || c == ']')
        {
            if (open.empty() || *open.back() != (c == '}' ? '{' : '['))
                return false;
            members.emplace_back(open.back(), pos + 1);
            open.pop_back();
            ++pos;
        }
        else if (c == ':' || c == ',' || isWhitespaceASCII(c))
        {
            ++pos;
        }
        else if (c == '"')
        {
            ReadBufferFromMemory buf(pos, end - pos);
            String member;
            if (!tryReadJSONStringInto(member, buf, settings))
                return false;
            members.emplace_back(pos + 1, pos + buf.count() - 1);
            members.push_back(std::move(member));
            pos += buf.count();
        }
        else
        {
            const char * token_end = find_first_symbols<'{', '}', '[', ']', ':', ',', ' ', '\t', '\n', '\r', '"'>(pos, end);
            const std::string_view token(pos, token_end - pos);
            const bool is_number = (isNumericASCII(c) || c == '-')
                && std::ranges::all_of(token, [](char t) { return isNumericASCII(t) || t == '-' || t == '+' || t == '.' || t == 'e' || t == 'E'; });
            if (!is_number && token != "true" && token != "false" && token != "null")
                return false;
            members.emplace_back(token);
            pos = token_end;
        }
    } while (!open.empty());

    if (std::any_of(pos, end, [](char c) { return !isWhitespaceASCII(c); }))
        return false;
    for (const auto & member : members)
        addEscaped(member, quoteString);
    return true;
}

void HiddenSecretsCollector::addQuotedJSONMembers(std::string_view text)
{
    const char * pos = text.data();
    const char * const end = text.data() + text.size();
    while ((pos = find_first_symbols<'\''>(pos, end)) != end)
    {
        ReadBufferFromMemory buf(pos, end - pos);
        String part;
        if (!tryReadQuotedStringInto<false>(part, buf))
            return;
        if ((part.starts_with('{') || part.starts_with('[')) && addJSONMembers(part))
            addEscaped(part, quoteString);
        pos += buf.count();
    }
}

void HiddenSecretsCollector::addMembers(const Field & composite)
{
    const auto add_member = [this](const Field & member)
    {
        if (member.getType() == Field::Types::Array || member.getType() == Field::Types::Tuple || member.getType() == Field::Types::Map)
            addMembers(member);
        else
            addScalar(member);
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
    addScalar(hidden);
    /// A message can show any member of a composite literal, like `['key']`, on its own.
    addMembers(hidden);
}

void HiddenSecretsCollector::addQuotedParts(std::string_view text)
{
    const char * pos = text.data();
    const char * const end = text.data() + text.size();
    while ((pos = find_first_symbols<'\'', '`'>(pos, end)) != end)
    {
        const char quote = *pos;
        const char * token_end = pos + 1;
        while (token_end != end && *token_end != quote)
            token_end += (*token_end == '\\' && token_end + 1 != end) ? 2 : 1;
        if (token_end == end)
            return;
        ++token_end;

        const std::string_view escaped(pos + 1, token_end - pos - 2);
        if (escaped.size() >= MIN_VALUE_SIZE && escaped != HIDDEN_SECRET)
        {
            values.emplace_back(escaped);
            String value;
            ReadBufferFromMemory buf(pos, token_end - pos);
            if (quote == '\'')
                readQuotedStringWithSQLStyle(value, buf);
            else
                readBackQuotedStringWithSQLStyle(value, buf);
            values.push_back(std::move(value));
        }
        pos = token_end;
    }
}

void HiddenSecretsCollector::addIdentifier(const ASTIdentifier & identifier)
{
    addEscaped(identifier.name(), backQuote);
    /// A message can show a part of a compound identifier on its own, like the database of a table.
    if (identifier.compound())
    {
        for (const auto & part : identifier.name_parts)
            addEscaped(part, backQuote);
    }
    /// A message can show the identifier as it is written in the query, like `` `db`.`my table` ``.
    WriteBufferFromOwnString text;
    identifier.format(text, IAST::FormatSettings(/*one_line=*/ true));
    addValue(text.str());
}

void HiddenSecretsCollector::add(const IAST & hidden)
{
    if (const auto * literal = hidden.as<ASTLiteral>())
    {
        add(literal->value);
        return;
    }
    if (const auto * identifier = dynamic_cast<const ASTIdentifier *>(&hidden))
    {
        addIdentifier(*identifier);
        return;
    }

    WriteBufferFromOwnString text;
    hidden.format(text, IAST::FormatSettings(/*one_line=*/ true));
    addValue(text.str());
    /// Some nodes keep values outside of their children, like the changes of a nested `SETTINGS`: they are found in the text.
    addQuotedParts(text.str());

    VectorWithMemoryTracking<const IAST *> nodes{&hidden};
    while (!nodes.empty())
    {
        const IAST * node = nodes.back();
        nodes.pop_back();
        if (const auto * literal = node->as<ASTLiteral>())
            add(literal->value);
        else if (const auto * identifier = dynamic_cast<const ASTIdentifier *>(node))
            addIdentifier(*identifier);
        else if (const auto * set_query = node->as<ASTSetQuery>())
        {
            for (const auto & change : set_query->changes)
                add(change.value);
        }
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
