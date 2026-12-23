#include <Common/StringUtils.h>
#include <Parsers/Access/parseAccessRightsElements.h>

#include <Access/Common/AccessRightsElement.h>
#include <Parsers/ASTIdentifier_fwd.h>
#include <Parsers/CommonParsers.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/IAST.h>
#include <Parsers/IParserBase.h>
#include <Parsers/parseDatabaseAndTableName.h>
#include <Parsers/parseIdentifierOrStringLiteral.h>
#include <Common/VectorWithMemoryTracking.h>
#include <algorithm>


namespace DB
{

namespace
{
    bool parseParameterRegExp(IParser::Pos & pos, Expected & expected, String & parameter_regexp)
    {
        return IParserBase::wrapParseImpl(pos, [&]
        {
            if (!ParserToken{TokenType::OpeningRoundBracket}.ignore(pos, expected))
                return true;

            if (!parseIdentifierOrStringLiteral(pos, expected, parameter_regexp))
                return false;

            /// Whether the pattern actually compiles is checked by `InterpreterGrantQuery`:
            /// that is semantics, and it keeps a regex engine out of the parser.

            if (!ParserToken{TokenType::ClosingRoundBracket}.ignore(pos, expected))
                return false;

            return true;
        });
    }

    bool parseColumnNames(IParser::Pos & pos, Expected & expected, Strings & columns)
    {
        return IParserBase::wrapParseImpl(pos, [&]
        {
            if (!ParserToken{TokenType::OpeningRoundBracket}.ignore(pos, expected))
                return false;

            ASTPtr ast;
            if (!ParserList{std::make_unique<ParserIdentifier>(), std::make_unique<ParserToken>(TokenType::Comma), false}.parse(pos, ast, expected))
                return false;

            Strings res_columns;
            for (const auto & child : ast->children)
                res_columns.emplace_back(getIdentifierName(child));

            if (!ParserToken{TokenType::ClosingRoundBracket}.ignore(pos, expected))
                return false;

            columns = std::move(res_columns);
            return true;
        });
    }

    struct ParsedAccessType
    {
        AccessFlags access_flags;
        Strings columns;
        String unknown_access_type;
    };
}

static bool parseAccessFlagsImpl(IParser::Pos & pos, Expected & expected, AccessFlags & access_flags, String * unknown_access_type)
{
    static constexpr auto is_one_of_access_type_words = [](IParser::Pos & pos_)
    {
        if (pos_->type != TokenType::BareWord)
            return false;
        std::string_view word{pos_->begin, pos_->size()};
        return !(equalsCaseInsensitive(word, toStringView(Keyword::ON)) || equalsCaseInsensitive(word, toStringView(Keyword::TO)) || equalsCaseInsensitive(word, toStringView(Keyword::FROM)));
    };

    expected.add(pos, "access type");

    return IParserBase::wrapParseImpl(pos, [&]
    {
        if (!is_one_of_access_type_words(pos))
            return false;

        String str;
        do
        {
            if (!str.empty())
                str += " ";
            str += std::string_view(pos->begin, pos->size());
            ++pos;
        }
        while (is_one_of_access_type_words(pos));

        if (AccessFlags::tryFromKeyword(str, access_flags))
            return true;

        if (!unknown_access_type)
            return false;

        *unknown_access_type = std::move(str);
        return true;
    });
}

bool parseAccessFlags(IParser::Pos & pos, Expected & expected, AccessFlags & access_flags)
{
    return parseAccessFlagsImpl(pos, expected, access_flags, nullptr);
}

static bool parseAccessFlagsWithColumnsImpl(IParser::Pos & pos, Expected & expected,
                                            VectorWithMemoryTracking<ParsedAccessType> & access_types, bool allow_unknown_access_types)
{
    VectorWithMemoryTracking<ParsedAccessType> res;

    auto parse_access_and_columns = [&]
    {
        ParsedAccessType access_type;
        if (!parseAccessFlagsImpl(pos, expected, access_type.access_flags, allow_unknown_access_types ? &access_type.unknown_access_type : nullptr))
            return false;

        parseColumnNames(pos, expected, access_type.columns);
        res.emplace_back(std::move(access_type));
        return true;
    };

    if (!ParserList::parseUtil(pos, expected, parse_access_and_columns, false))
        return false;

    access_types = std::move(res);
    return true;
}

bool parseAccessFlagsWithColumns(IParser::Pos & pos, Expected & expected,
                                    VectorWithMemoryTracking<std::pair<AccessFlags, Strings>> & access_and_columns)
{
    VectorWithMemoryTracking<ParsedAccessType> access_types;
    if (!parseAccessFlagsWithColumnsImpl(pos, expected, access_types, false))
        return false;

    access_and_columns.clear();
    for (auto & access_type : access_types)
        access_and_columns.emplace_back(access_type.access_flags, std::move(access_type.columns));
    return true;
}


static bool parseAccessRightsElementsImpl(IParser::Pos & pos, Expected & expected, AccessRightsElements & elements, bool is_revoke, Strings * unknown_access_types)
{
    return IParserBase::wrapParseImpl(pos, [&]
    {
        AccessRightsElements res_elements;
        AccessRightsElements res_revoke_all_elements;
        Strings res_unknown_access_types;

        auto parse_around_on = [&]
        {
            VectorWithMemoryTracking<ParsedAccessType> access_and_columns;
            if (!parseAccessFlagsWithColumnsImpl(pos, expected, access_and_columns, unknown_access_types != nullptr))
                return false;

            String database_name;
            String table_name;
            String parameter;
            String filter;

            size_t num_known = 0;
            size_t is_global_with_parameter = 0;
            for (const auto & elem : access_and_columns)
            {
                if (!elem.unknown_access_type.empty())
                    continue;
                ++num_known;
                if (elem.access_flags.isGlobalWithParameter())
                    ++is_global_with_parameter;
            }

            if (!ParserKeyword{Keyword::ON}.ignore(pos, expected))
                return false;

            bool wildcard = false;
            bool default_database = false;
            if (is_global_with_parameter && is_global_with_parameter == num_known)
            {
                ASTPtr parameter_ast;
                // *[.*]
                if (ParserToken{TokenType::Asterisk}.ignore(pos, expected))
                {
                    ParserToken{TokenType::Dot}.ignore(pos, expected);
                    ParserToken{TokenType::Asterisk}.ignore(pos, expected);
                }
                else
                {
                    if (ParserIdentifier{}.parse(pos, parameter_ast, expected))
                        parameter = getIdentifierName(parameter_ast);
                    else
                        return false;
                }

                auto add_to_expected = [&](const char * name) { expected.add(pos, name); };
                for (const auto & elem : access_and_columns)
                {
                    if (elem.unknown_access_type.empty() && !elem.access_flags.validateParameter(parameter, add_to_expected))
                        return false;
                }

                if (ParserToken{TokenType::Asterisk}.ignore(pos, expected))
                    wildcard = true;

                /// `FUNCTION` checks only the name. Reject a filter here, before an empty pattern becomes indistinguishable from no filter.
                if (pos->type == TokenType::OpeningRoundBracket
                    && std::ranges::contains(access_and_columns, AccessFlags{AccessType::FUNCTION}, &ParsedAccessType::access_flags))
                    return false;

                /// GRANT READ ON S3('s3://foo/*')
                if (!parseParameterRegExp(pos, expected, filter))
                    return false;

                /// GRANT READ ON *(foo) is prohibited.
                if ((wildcard || parameter.empty()) && !filter.empty())
                    return false;

                /// What an unknown access type covers on a parameter target cannot be derived.
                if (is_revoke && num_known != access_and_columns.size())
                    return false;
            }
            else
            {
                if (!parseDatabaseAndTableNameOrAsterisks(pos, expected, database_name, table_name, wildcard, default_database))
                    return false;

                /// A target without a database (`ON *`, `ON name`) can be a parameter of the unknown access type.
                if (is_revoke && num_known != access_and_columns.size() && default_database)
                    return false;
            }

            AccessRightsElements revoke_all_elements;
            Strings unknown_names;
            for (auto & [access_flags, columns, unknown_access_type] : access_and_columns)
            {
                if ((wildcard || table_name.empty()) && !columns.empty())
                    return false;

                AccessRightsElement element;
                element.access_flags = access_flags;
                element.columns = std::move(columns);
                element.database = database_name;
                element.table = table_name;
                element.parameter = parameter;
                element.filter = filter;

                element.wildcard = wildcard;
                element.default_database = default_database;

                if (unknown_access_type.empty())
                {
                    res_elements.emplace_back(std::move(element));
                    continue;
                }

                unknown_names.emplace_back(std::move(unknown_access_type));
                if (is_revoke)
                {
                    element.access_flags = AccessFlags::allFlags();
                    element.eraseNotGrantable();
                    revoke_all_elements.emplace_back(std::move(element));
                }
            }

            std::move(revoke_all_elements.begin(), revoke_all_elements.end(), std::back_inserter(res_revoke_all_elements));
            std::move(unknown_names.begin(), unknown_names.end(), std::back_inserter(res_unknown_access_types));
            return true;
        };

        if (!ParserList::parseUtil(pos, expected, parse_around_on, false))
            return false;

        res_elements.replaceDeprecated();
        /// Appended after `replaceDeprecated`, which expects one access type per element.
        std::move(res_revoke_all_elements.begin(), res_revoke_all_elements.end(), std::back_inserter(res_elements));
        elements = std::move(res_elements);
        if (unknown_access_types)
            *unknown_access_types = std::move(res_unknown_access_types);
        return true;
    });
}

bool parseAccessRightsElementsWithoutOptions(IParser::Pos & pos, Expected & expected, AccessRightsElements & elements)
{
    return parseAccessRightsElementsImpl(pos, expected, elements, /* is_revoke = */ false, /* unknown_access_types = */ nullptr);
}

bool parseStoredAccessRightsElements(IParser::Pos & pos, Expected & expected, bool is_revoke, AccessRightsElements & elements, Strings & unknown_access_types)
{
    return parseAccessRightsElementsImpl(pos, expected, elements, is_revoke, &unknown_access_types);
}

}
