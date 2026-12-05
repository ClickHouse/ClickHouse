#include <Parsers/maskSecretSettingValuesInText.h>

#include <Common/SettingsChanges.h>
#include <Core/Field.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/Lexer.h>

#include <algorithm>
#include <optional>


namespace DB
{

namespace
{

bool isSpaceOrComment(TokenType type)
{
    return type == TokenType::Whitespace || type == TokenType::Comment;
}

/// The name of the setting that a token spells, or `nullopt` if the token is not a name.
std::optional<String> getSettingName(const Token & token)
{
    if (token.type == TokenType::BareWord)
        return String(token.begin, token.end);

    /// A quoted name, as in `"catalog_credential"`. A name that is not closed is not a name of any setting.
    if (token.type == TokenType::QuotedIdentifier && token.size() >= 2)
        return String(token.begin + 1, token.end - 1);

    return {};
}

/// The text of a string literal token without the quotes.
///
/// The escape sequences stay as they are in the text. The value is only used to decide whether it holds a
/// credential, which does not depend on how a quote inside of it is written.
std::optional<String> getLiteralValue(const Token & token)
{
    switch (token.type)
    {
        case TokenType::StringLiteral:
            return String(token.begin + 1, token.end - 1);
        /// The literal that is never closed: the lexer takes everything up to the end of the text.
        case TokenType::ErrorSingleQuoteIsNotClosed:
            return String(token.begin + 1, token.end);
        case TokenType::HereDoc:
            return String(token.begin, token.end);
        default:
            return {};
    }
}

}


SecretSettingValues findSecretSettingValues(const char * begin, const char * end)
{
    SecretSettingValues result;

    Lexer lexer(begin, end);

    /// The two tokens before the current one, without the whitespace and the comments between them.
    std::optional<Token> previous;
    std::optional<Token> before_previous;

    while (true)
    {
        const Token token = lexer.nextToken();

        /// Any other error ends the text that can be told apart. Only the literal that is not closed is of interest,
        /// and it is the last token, since it runs up to the end.
        if (token.type == TokenType::EndOfStream || (token.isError() && token.type != TokenType::ErrorSingleQuoteIsNotClosed))
            break;

        if (isSpaceOrComment(token.type))
            continue;

        if (auto value = getLiteralValue(token); value && previous)
        {
            /// `name = 'value'`, and `name 'value'` with the `=` forgotten.
            std::optional<String> name;
            if (previous->type == TokenType::Equals)
            {
                if (before_previous)
                    name = getSettingName(*before_previous);
            }
            else
            {
                name = getSettingName(*previous);
            }

            if (name)
            {
                if (auto replacement = renderSecretChangeValue(SettingChange(*name, Field(std::move(*value)))))
                    result.push_back({token.begin, token.end, std::move(*replacement)});
            }
        }

        before_previous = previous;
        previous = token;

        if (token.isError())
            break;
    }

    return result;
}


String getTextWithSecretSettingValuesMasked(const char * from, const char * to, const SecretSettingValues & secrets)
{
    String result;
    const char * cursor = from;

    for (const auto & secret : secrets)
    {
        if (secret.end <= cursor)
            continue;
        if (secret.begin >= to)
            break;

        /// The value can start before `from`: then only its replacement is written.
        if (secret.begin > cursor)
            result.append(cursor, secret.begin - cursor);

        result.append(secret.replacement);
        cursor = std::min(secret.end, to);
    }

    if (cursor < to)
        result.append(cursor, to - cursor);

    return result;
}


String maskSecretSettingValues(std::string_view text)
{
    const char * begin = text.data();
    const char * end = begin + text.size();

    const auto secrets = findSecretSettingValues(begin, end);
    return getTextWithSecretSettingValuesMasked(begin, end, secrets);
}

}
