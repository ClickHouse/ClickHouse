#include <Parsers/ParserRunPlanQuery.h>

#include <Common/HiddenSecret.h>
#include <Common/JSONParsers/SimdJSONParser.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTRunPlanQuery.h>
#include <Parsers/CommonParsers.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/HiddenSecretsCollector.h>

#if USE_SIMDJSON
#    include <Common/checkStackSize.h>
#    include <IO/WriteBufferFromString.h>
#    include <IO/WriteHelpers.h>
#    include <Parsers/ExpressionListParsers.h>
#    include <Parsers/TokenIterator.h>
#    include <Parsers/hideSecretsInUnparsedQuery.h>

#    include <initializer_list>
#endif

namespace DB
{

namespace
{

#if USE_SIMDJSON

/// Parses the whole of `text` with `parser`, within the limits of the parser of the query. Returns nothing when
/// the text is not what the parser reads.
ASTPtr tryParseWholeText(IParser & parser, const String & text, const IParser::Pos & pos_of_query)
{
    Tokens tokens(text.data(), text.data() + text.size());
    IParser::Pos pos(tokens, pos_of_query);
    Expected expected;
    ASTPtr ast;
    if (parser.parse(pos, ast, expected) && pos->isEnd())
        return ast;
    return nullptr;
}

/// A string of a plan document as the logs show it, or nothing when it has no secret. A string that is an SQL
/// text hides what the same text hides in a query. Another string is examined as a query text that is not parsed.
std::optional<String> hideSecretsInString(const String & text, const IParser::Pos & pos_of_query, HiddenSecretsCollector & hidden_secrets)
{
    ParserExpressionWithOptionalAlias expression_parser(/*allow_alias_without_as_keyword_=*/ false);
    ParserOrderByElement sort_element_parser;
    for (IParser * parser : std::initializer_list<IParser *>{&expression_parser, &sort_element_parser})
    {
        const ASTPtr ast = tryParseWholeText(*parser, text, pos_of_query);
        if (!ast)
            continue;
        if (!ast->hasSecretParts())
            return {};

        IAST::FormatSettings settings(/*one_line_=*/ true);
        settings.show_secrets = false;
        settings.hidden_secrets = &hidden_secrets;
        WriteBufferFromOwnString out;
        ast->format(out, settings);
        return out.str();
    }

    bool has_hidden_parts = false;
    String masked = hideSecretsInUnparsedQuery(text, /*hide_quoted_identifiers=*/ false, &has_hidden_parts);
    if (!has_hidden_parts)
        return {};
    hidden_secrets.add(text, masked);
    return masked;
}

/// Writes a value of a JSON document, with the secrets of its strings hidden. Sets `has_hidden_parts` when it
/// hides one. A character has an escape only when JSON needs it.
void writeValueWithHiddenSecrets(
    const SimdJSONParser::Element & value,
    const IParser::Pos & pos_of_query,
    HiddenSecretsCollector & hidden_secrets,
    WriteBuffer & out,
    bool & has_hidden_parts)
{
    checkStackSize();

    if (value.isObject())
    {
        writeChar('{', out);
        const char * separator = "";
        for (const auto [name, member] : value.getObject())
        {
            writeCString(separator, out);
            separator = ",";
            writeJSONStringWithSlashEscaping(name, out, /*escape_forward_slashes=*/ false);
            writeChar(':', out);
            writeValueWithHiddenSecrets(member, pos_of_query, hidden_secrets, out, has_hidden_parts);
        }
        writeChar('}', out);
    }
    else if (value.isArray())
    {
        writeChar('[', out);
        const char * separator = "";
        for (const auto element : value.getArray())
        {
            writeCString(separator, out);
            separator = ",";
            writeValueWithHiddenSecrets(element, pos_of_query, hidden_secrets, out, has_hidden_parts);
        }
        writeChar(']', out);
    }
    else if (value.getElement().is_string())
    {
        const String text(value.getString());
        const auto masked = hideSecretsInString(text, pos_of_query, hidden_secrets);
        if (masked)
            has_hidden_parts = true;
        writeJSONStringWithSlashEscaping(masked ? *masked : text, out, /*escape_forward_slashes=*/ false);
    }
    else
    {
        /// A number, a boolean or `null`.
        writeString(simdjson::to_string(value.getElement()), out);
    }
}

/// JSON can write `/` as `\/` and each character as `\u` with its code, and a quoted SQL string has escapes of its own. The
/// rules that find credentials in a logged text, such as a password in a URL, do not know these forms.
bool canHideTextInEscapes(const String & document, bool literal_has_escapes)
{
    return literal_has_escapes || document.contains("\\/") || document.contains("\\u");
}

#endif

/// What the logs show in place of the document, or nothing when they can show the document as it is.
/// `literal_has_escapes` is true when the query has the document as a quoted string with escapes.
std::optional<ASTRunPlanQuery::DocumentForLogs> documentForLogs(
    const String & document, [[maybe_unused]] bool literal_has_escapes, [[maybe_unused]] const IParser::Pos & pos)
{
#if USE_SIMDJSON
    /// The SQL texts of the document are strings of its JSON text.
    SimdJSONParser json_parser;
    SimdJSONParser::Element root;
    if (json_parser.parse(document, root))
    {
        HiddenSecretsCollector hidden_secrets;
        WriteBufferFromOwnString text;
        bool has_hidden_parts = false;
        writeValueWithHiddenSecrets(root, pos, hidden_secrets, text, has_hidden_parts);
        if (!has_hidden_parts && !canHideTextInEscapes(document, literal_has_escapes))
            return {};
        return ASTRunPlanQuery::DocumentForLogs{std::move(text.str()), std::move(hidden_secrets)};
    }
#endif

    /// The text is not JSON, or this build has no JSON parser that tells it without an exception. It is not known
    /// where the secrets are in such a text, so the whole of it is hidden.
    HiddenSecretsCollector hidden_secrets;
    hidden_secrets.addText(document);
    hidden_secrets.hideAllBindings();
    return ASTRunPlanQuery::DocumentForLogs{String(HIDDEN_SECRET), std::move(hidden_secrets)};
}

}

bool ParserRunPlanQuery::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    if (!ParserKeyword(Keyword::RUN_PLAN).ignore(pos, expected))
        return false;

    const Token literal = *pos;
    ASTPtr plan_document_literal;
    if (!ParserStringLiteral().parse(pos, plan_document_literal, expected))
        return false;

    const String & plan_document = plan_document_literal->as<ASTLiteral &>().value.safeGet<String>();
    const bool literal_has_escapes
        = literal.type == TokenType::StringLiteral && std::string_view(literal.begin, literal.end).contains('\\');
    node = make_intrusive<ASTRunPlanQuery>(plan_document, documentForLogs(plan_document, literal_has_escapes, pos));
    return true;
}

}
