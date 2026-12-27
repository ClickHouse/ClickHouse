#include <Parsers/HiddenSecretsCollector.h>

#include <Common/FieldVisitorToString.h>
#include <Common/HiddenSecret.h>
#include "config.h"
#if USE_SIMDJSON
#include <Common/JSONParsers/SimdJSONParser.h>
#endif
#include <Common/maskURIPassword.h>
#include <Common/quoteString.h>
#include <Common/SipHash.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/find_symbols.h>
#include <Poco/String.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTQueryParameter.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/FieldFromAST.h>
#include <Parsers/IAST.h>
#include <Parsers/Lexer.h>

namespace DB
{

static constexpr size_t MIN_VALUE_SIZE = 8;

/// The hash of a value to compare with a `SETTINGS` binding: a `FixedString` is padded with zero bytes after substitution.
static UInt64 bindingHash(std::string_view value)
{
    while (value.ends_with('\0'))
        value.remove_suffix(1);
    return sipHash64(value.data(), value.size());
}

void HiddenSecretsCollector::addValue(std::string_view value)
{
    if (value == HIDDEN_SECRET)
        return;
    if (value.size() >= MIN_VALUE_SIZE)
        values.emplace_back(value);
    else
        value_hashes.insert(bindingHash(value));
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
    {
        value_hashes.insert(bindingHash(value));
        return;
    }
    values.emplace_back(value);
    values.emplace_back(escaped);
}

void HiddenSecretsCollector::addScalar(const Field & scalar)
{
    if (scalar.getType() == Field::Types::String)
    {
        const auto & value = scalar.safeGet<String>();
        addEscaped(value, quoteString);
        return;
    }
    const String text = applyVisitor(FieldVisitorToString(), scalar);
    addValue(text);
    /// Some types are written as a quoted literal, like `'2001:db8::1'`, and a message can show the value without the quotes.
    if (text.size() > 2 && text.front() == '\'' && text.back() == '\'')
        addValue(std::string_view(text).substr(1, text.size() - 2));
}

void HiddenSecretsCollector::addJSONString(std::string_view value)
{
    addEscaped(String(value), quoteString);
    /// As JSON output writes it, with and without escaping the forward slashes.
    for (const bool escape_forward_slashes : {true, false})
    {
        if (!escape_forward_slashes && !value.contains('/'))
            break;
        WriteBufferFromOwnString json;
        writeJSONStringWithSlashEscaping(value, json, escape_forward_slashes);
        addValue(std::string_view(json.str()).substr(1, json.str().size() - 2));
    }
}

bool HiddenSecretsCollector::addJSONMembers(std::string_view text)
{
#if USE_SIMDJSON
    SimdJSONParser parser;
    SimdJSONParser::Element root;
    if (!parser.parse(text, root))
        return false;

    VectorWithMemoryTracking<SimdJSONParser::Element> elements{root};
    while (!elements.empty())
    {
        const auto element = elements.back();
        elements.pop_back();
        if (element.isObject())
        {
            for (const auto [key, value] : element.getObject())
            {
                addJSONString(key);
                elements.push_back(value);
            }
        }
        else if (element.isArray())
        {
            for (const auto value : element.getArray())
                elements.push_back(value);
        }
        else if (element.isString())
            addJSONString(element.getString());
        else if (element.isInt64())
            addValue(toString(element.getInt64()));
        else if (element.isUInt64())
            addValue(toString(element.getUInt64()));
    }
    return true;
#else
    UNUSED(text);
    return false;
#endif
}

void HiddenSecretsCollector::addJSONMembersOfCast(const ASTFunction & cast)
{
    const auto * arguments = cast.arguments ? cast.arguments->as<ASTExpressionList>() : nullptr;
    if (!arguments || arguments->children.size() != 2)
        return;
    const auto * value = arguments->children[0]->as<ASTLiteral>();
    const auto * type = arguments->children[1]->as<ASTLiteral>();
    if (!value || !type || value->value.getType() != Field::Types::String || type->value.getType() != Field::Types::String
        || !Poco::toUpper(type->value.safeGet<String>()).contains("JSON"))
        return;

    const auto & text = value->value.safeGet<String>();
    if (addJSONMembers(text))
        return;
    /// A composite with `JSON` values, like `Tuple(JSON)`, is written with each of its values quoted.
    const char * pos = text.data();
    const char * const end = text.data() + text.size();
    while ((pos = find_first_symbols<'\''>(pos, end)) != end)
    {
        ReadBufferFromMemory buf(pos, end - pos);
        String part;
        if (!tryReadQuotedStringInto<false>(part, buf))
            return;
        if (addJSONMembers(part))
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

/// The AST of a setting value that is not a literal, like `{name:String}` or `disk(...)`.
static ASTPtr tryGetAST(const Field & field)
{
    CustomType custom;
    if (field.tryGet<CustomType>(custom) && std::string_view(custom.getTypeName()) == FieldFromASTImpl::name)
        return dynamic_cast<const FieldFromASTImpl &>(custom.getImpl()).ast;
    return nullptr;
}

void HiddenSecretsCollector::addParameters(const Field & partly_hidden)
{
    const ASTPtr ast = tryGetAST(partly_hidden);
    if (!ast)
        return;

    VectorWithMemoryTracking<const IAST *> nodes{ast.get()};
    while (!nodes.empty())
    {
        const IAST * node = nodes.back();
        nodes.pop_back();
        if (const auto * parameter = node->as<ASTQueryParameter>())
            hidden_parameters.insert(parameter->name);
        for (const auto & child : node->children)
            nodes.push_back(child.get());
    }
}

void HiddenSecretsCollector::add(const Field & hidden)
{
    if (const ASTPtr ast = tryGetAST(hidden))
    {
        add(*ast);
        return;
    }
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
        /// The placeholders of the identifier, like `{name:Identifier}`, that are not substituted yet.
        for (const auto & child : hidden.children)
        {
            if (const auto * parameter = child->as<ASTQueryParameter>())
                hidden_parameters.insert(parameter->name);
        }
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
        else if (const auto * parameter = node->as<ASTQueryParameter>())
            hidden_parameters.insert(parameter->name);
        /// A `JSON` value, like a query parameter, is a string literal cast to `JSON`, and a message can show any of its
        /// members on its own.
        else if (const auto * function = node->as<ASTFunction>(); function && (function->name == "_CAST" || function->name == "CAST"))
            addJSONMembersOfCast(*function);
        for (const auto & child : node->children)
            nodes.push_back(child.get());
    }
}

void HiddenSecretsCollector::addLiterals(const IAST & ast)
{
    VectorWithMemoryTracking<const IAST *> nodes{&ast};
    while (!nodes.empty())
    {
        const IAST * node = nodes.back();
        nodes.pop_back();
        if (const auto * literal = node->as<ASTLiteral>())
            add(literal->value);
        else if (const auto * set_query = node->as<ASTSetQuery>())
        {
            /// Kept outside of the children.
            for (const auto & change : set_query->changes)
            {
                /// Only the literals of a value like `disk(...)`: the names in it stay visible.
                if (const ASTPtr value_ast = tryGetAST(change.value))
                    nodes.push_back(value_ast.get());
                else
                    add(change.value);
            }
            for (const auto & [_, value] : set_query->query_parameters)
                add(Field(value));
        }
        else if (const auto * function = node->as<ASTFunction>(); function && (function->name == "_CAST" || function->name == "CAST"))
            addJSONMembersOfCast(*function);
        for (const auto & child : node->children)
            nodes.push_back(child.get());
    }
}

void HiddenSecretsCollector::addLiteralsOfText(std::string_view text)
{
    Lexer lexer(text.data(), text.data() + text.size());
    for (Token token = lexer.nextToken(); !token.isEnd() && !token.isError(); token = lexer.nextToken())
    {
        if (token.type == TokenType::StringLiteral)
        {
            String value;
            ReadBufferFromMemory buf(token.begin, token.size());
            if (tryReadQuotedStringWithSQLStyle(value, buf))
                addEscaped(value, quoteString);
        }
        else if (token.type == TokenType::HereDoc)
        {
            const std::string_view heredoc(token.begin, token.size());
            const size_t tag_size = heredoc.find('$', 1) + 1;
            if (tag_size != 0 && heredoc.size() >= 2 * tag_size)
                addValue(heredoc.substr(tag_size, heredoc.size() - 2 * tag_size));
        }
        else if (token.type == TokenType::Number)
            addValue(std::string_view(token.begin, token.size()));
    }
}

bool HiddenSecretsCollector::hidesBinding(const String & name, std::string_view value)
{
    if (hidden_parameters.contains(name))
        return true;
    for (; hashed_values < values.size(); ++hashed_values)
        value_hashes.insert(bindingHash(values[hashed_values]));
    return value_hashes.contains(bindingHash(value));
}

String formatHidingSecrets(const IAST & ast, IAST::FormatSettings settings, HiddenSecretsCollector & hidden_secrets)
{
    settings.show_secrets = false;
    settings.hidden_secrets = &hidden_secrets;
    WriteBufferFromOwnString buf;
    ast.format(buf, settings);
    if (!hidden_secrets.has_visible_binding || (hidden_secrets.values.empty() && hidden_secrets.value_hashes.empty()
        && hidden_secrets.hidden_parameters.empty()))
        return buf.str();

    hidden_secrets.has_visible_binding = false;
    WriteBufferFromOwnString second_buf;
    ast.format(second_buf, settings);
    return second_buf.str();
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
