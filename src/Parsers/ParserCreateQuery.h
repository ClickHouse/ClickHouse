#pragma once

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTDataType.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTIdentifier_fwd.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTNameTypePair.h>
#include <Parsers/CommonParsers.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/IParserBase.h>
#include <Parsers/ParserDataType.h>
#include <Parsers/ParserSetQuery.h>
#include <Poco/String.h>
#include <Common/MapWithMemoryTracking.h>


namespace DB
{

/** Parses sql security option. DEFINER = user_name SQL SECURITY DEFINER
 */
class ParserSQLSecurity : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "sql security"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

/** Storage engine or Codec. For example:
 *         Memory()
 *         ReplicatedMergeTree('/path', 'replica')
 * Result of parsing - ASTFunction with or without parameters.
 */
class ParserIdentifierWithParameters : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "identifier with parameters"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

template <typename NameParser, bool allow_default = false>
class IParserNameTypePair : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const  override{ return "name and type pair"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

/** The name and type are separated by a space. For example, URL String. */
using ParserNameTypePair = IParserNameTypePair<ParserIdentifier>;
/** The same, but also accepts an optional DEFAULT expression after the type.
  * Used for the elements of Tuple and Nested data types, e.g. `Tuple(s String DEFAULT 'Hello')`.
  */
using ParserNameTypePairWithDefault = IParserNameTypePair<ParserIdentifier, true>;

template <typename NameParser, bool allow_default>
bool IParserNameTypePair<NameParser, allow_default>::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    NameParser name_parser;
    ParserDataType type_parser;

    ASTPtr name;
    ASTPtr type;
    if (name_parser.parse(pos, name, expected)
        && type_parser.parse(pos, type, expected))
    {
        auto name_type_pair = make_intrusive<ASTNameTypePair>();
        tryGetIdentifierNameInto(name, name_type_pair->name);
        name_type_pair->type = type;
        name_type_pair->children.push_back(type);

        /// Optional DEFAULT expression, e.g. `Tuple(s String DEFAULT 'Hello')`.
        /// It is accepted only at the syntax level here; InterpreterCreateQuery pulls it up to the
        /// column level, and an attempt to build a data type while it is set throws.
        if constexpr (allow_default)
        {
            if (ParserKeyword(Keyword::DEFAULT).ignore(pos, expected))
            {
                ParserExpression expr_parser;
                ASTPtr default_expression;
                if (!expr_parser.parse(pos, default_expression, expected))
                    return false;
                name_type_pair->default_expression = default_expression;
                name_type_pair->children.push_back(default_expression);
            }
        }

        node = name_type_pair;
        return true;
    }

    return false;
}

/** List of columns. */
class ParserNameTypePairList : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "name and type pair list"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

/** List of types. */
class ParserTypeList : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "type list"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override
    {
        return ParserList(std::make_unique<ParserDataType>(), std::make_unique<ParserToken>(TokenType::Comma), false).parse(pos, node, expected);
    }
};

/** List of table names. */
class ParserNameList : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "name list"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

class ParserStorageOrderByClause : public IParserBase
{
public:
    explicit ParserStorageOrderByClause(bool allow_order_) : allow_order(allow_order_) {}

protected:
    bool allow_order;

    [[nodiscard]] const char * getName() const override { return "storage order by clause"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

template <typename NameParser>
class IParserColumnDeclaration : public IParserBase
{
public:
    explicit IParserColumnDeclaration(bool require_type_ = true, bool allow_null_modifiers_ = false, bool check_keywords_after_name_ = false)
        : require_type(require_type_)
        , allow_null_modifiers(allow_null_modifiers_)
        , check_keywords_after_name(check_keywords_after_name_)
    {
    }

    void enableCheckTypeKeyword() { check_type_keyword = true; }

protected:
    [[nodiscard]] const char * getName() const  override{ return "column declaration"; }

    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;

    const bool require_type = true;
    const bool allow_null_modifiers = false;
    const bool check_keywords_after_name = false;
    /// just for ALTER TABLE ALTER COLUMN use
    bool check_type_keyword = false;
};

using ParserColumnDeclaration = IParserColumnDeclaration<ParserIdentifier>;
using ParserCompoundColumnDeclaration = IParserColumnDeclaration<ParserCompoundIdentifier>;

template <typename NameParser>
bool IParserColumnDeclaration<NameParser>::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserKeyword s_default{Keyword::DEFAULT};
    ParserKeyword s_null{Keyword::NULL_KEYWORD};
    ParserKeyword s_not{Keyword::NOT};
    ParserKeyword s_materialized{Keyword::MATERIALIZED};
    ParserKeyword s_ephemeral{Keyword::EPHEMERAL};
    ParserKeyword s_alias{Keyword::ALIAS};
    ParserKeyword s_auto_increment{Keyword::AUTO_INCREMENT};
    ParserKeyword s_comment{Keyword::COMMENT};
    ParserKeyword s_codec{Keyword::CODEC};
    ParserKeyword s_stat{Keyword::STATISTICS};
    ParserKeyword s_ttl{Keyword::TTL};
    ParserKeyword s_remove{Keyword::REMOVE};
    ParserKeyword s_modify_setting(Keyword::MODIFY_SETTING);
    ParserKeyword s_add_enum_values(Keyword::ADD_ENUM_VALUES);
    ParserKeyword s_reset_setting(Keyword::RESET_SETTING);
    ParserKeyword s_settings(Keyword::SETTINGS);
    ParserKeyword s_type{Keyword::TYPE};
    ParserKeyword s_collate{Keyword::COLLATE};
    ParserKeyword s_primary_key{Keyword::PRIMARY_KEY};

    NameParser name_parser;
    ParserDataType type_parser;
    ParserExpression expr_parser;
    ParserStringLiteral string_literal_parser;
    ParserLiteral literal_parser;
    ParserCodec codec_parser;
    ParserCollation collation_parser;
    ParserStatisticsType stat_type_parser;
    ParserExpression expression_parser;
    /// Column-level settings are consumed as a raw `SettingsChanges` (see
    /// `MergeTreeColumnSettings::validate`), so nothing there knows the settings schema and could
    /// reject a valueless setting. There is nothing to allow anyway: every setting permitted at
    /// column level is a number, and `name` with no value only ever means `name = true`.
    ParserSetQuery settings_parser(/* parse_only_internals_ = */ true, /* shorthand_syntax_ = */ false);

    /// mandatory column name
    ASTPtr name;
    if (!name_parser.parse(pos, name, expected))
        return false;

    const auto column_declaration = make_intrusive<ASTColumnDeclaration>();
    tryGetIdentifierNameInto(name, column_declaration->name);

    /// This keyword may occur only in MODIFY COLUMN query. We check it here
    /// because ParserDataType parses types as an arbitrary identifiers and
    /// doesn't check that parsed string is existing data type. In this way,
    /// REMOVE, MODIFY SETTING, RESET SETTING or ADD ENUM VALUES
    /// can be parsed as data type
    /// and further parsing will fail. So we just check these keyword and in
    /// case of success return column declaration with name only.
    if (!require_type
        && (s_remove.checkWithoutMoving(pos, expected) || s_modify_setting.checkWithoutMoving(pos, expected) || s_reset_setting.checkWithoutMoving(pos, expected) || s_add_enum_values.checkWithoutMoving(pos, expected)))
    {
        if (!check_keywords_after_name)
            return false;

        node = column_declaration;
        return true;
    }

    /** column name should be followed by type name if it
      *    is not immediately followed by a column modifier keyword
      */
    ASTPtr type;
    ColumnDefaultSpecifier default_specifier = ColumnDefaultSpecifier::Empty;
    std::optional<bool> null_modifier;
    bool ephemeral_default = false;
    ASTPtr default_expression;
    ASTPtr comment_expression;
    ASTPtr codec_expression;
    ASTPtr statistics_desc_expression;
    ASTPtr ttl_expression;
    ASTPtr collation_expression;
    ASTPtr settings;
    bool primary_key_specifier = false;
    /// The type as written in the query - what `astText` needs when there is no formatter.
    std::string_view type_text;

    auto null_check_without_moving = [&]() -> bool
    {
        if (!allow_null_modifiers)
            return false;

        if (s_null.checkWithoutMoving(pos, expected))
            return true;

        Pos before_null = pos;
        bool res = s_not.check(pos, expected) && s_null.checkWithoutMoving(pos, expected);
        pos = before_null;
        return res;
    };

    /// Keep this list of keywords in sync with ParserDataType::parseImpl().
    ///
    /// Only the modifiers that a type-less declaration can actually carry through the rest of the
    /// pipeline are exempted from the requirement to have a type: `AlterCommand::parse` applies
    /// `COMMENT`, `CODEC`, `SETTINGS` and `STATISTICS`. `COLLATE` is deliberately not in the list:
    /// it is unsupported in ALTER and rejected downstream regardless of where it is read, so it
    /// keeps being read as the type name, as before.
    if (!null_check_without_moving()
        && !s_default.checkWithoutMoving(pos, expected)
        && !s_materialized.checkWithoutMoving(pos, expected)
        && !s_ephemeral.checkWithoutMoving(pos, expected)
        && !s_alias.checkWithoutMoving(pos, expected)
        && !s_auto_increment.checkWithoutMoving(pos, expected)
        && !s_ttl.checkWithoutMoving(pos, expected)
        && !s_primary_key.checkWithoutMoving(pos, expected)
        && (require_type
            || (!s_comment.checkWithoutMoving(pos, expected)
                && !s_codec.checkWithoutMoving(pos, expected)
                && !s_stat.checkWithoutMoving(pos, expected)
                && !s_settings.checkWithoutMoving(pos, expected))))
    {
        if (check_type_keyword && !s_type.ignore(pos, expected))
            return false;
        Pos type_begin = pos;
        if (!type_parser.parse(pos, type, expected))
            return false;
        type_text = textBetween(type_begin, pos);
        if (s_collate.ignore(pos, expected)
            && !collation_parser.parse(pos, collation_expression, expected))
            return false;
    }

    if (allow_null_modifiers)
    {
        if (s_not.check(pos, expected))
        {
            if (!s_null.check(pos, expected))
                return false;
            null_modifier.emplace(false);
        }
        else if (s_null.check(pos, expected))
            null_modifier.emplace(true);
    }

    bool is_comment = false;
    /// Collate is also allowed after NULL/NOT NULL
    if (!collation_expression && s_collate.ignore(pos, expected)
        && !collation_parser.parse(pos, collation_expression, expected))
        return false;

    if (s_default.ignore(pos, expected))
    {
        default_specifier = ColumnDefaultSpecifier::Default;

        /// should be followed by an expression
        if (!expr_parser.parse(pos, default_expression, expected))
            return false;
    }
    else if (s_materialized.ignore(pos, expected))
    {
        default_specifier = ColumnDefaultSpecifier::Materialized;

        /// should be followed by an expression
        if (!expr_parser.parse(pos, default_expression, expected))
            return false;
    }
    else if (s_alias.ignore(pos, expected))
    {
        default_specifier = ColumnDefaultSpecifier::Alias;

        /// should be followed by an expression
        if (!expr_parser.parse(pos, default_expression, expected))
            return false;
    }
    else if (s_ephemeral.ignore(pos, expected))
    {
        default_specifier = ColumnDefaultSpecifier::Ephemeral;

        /// The expression is optional, and it can start with a column named `comment`:
        /// this is the `COMMENT` clause only if a string literal follows.
        auto old_pos = pos;
        is_comment = s_comment.ignore(pos, expected) && string_literal_parser.parse(pos, comment_expression, expected);
        if (!is_comment)
            pos = old_pos;

        if ((is_comment || !expr_parser.parse(pos, default_expression, expected)) && type)
        {
            ephemeral_default = true;

            auto default_function = make_intrusive<ASTFunction>();
            default_function->name = "defaultValueOfTypeName";
            default_function->arguments = make_intrusive<ASTExpressionList>();
            default_function->children.push_back(default_function->arguments);
            /// Not formatted at all: the type is taken from the query text as written, so
            /// `defaultValueOfTypeName` parses back exactly what the user wrote. This also subsumes
            /// master's move away from `formatForLogging`, which hid secrets a data type does not
            /// have and ran the server's `query_masking_rules` over the result.
            /// Reached only when a type was parsed above, which is what fills in `type_text`.
            chassert(!type_text.empty());
            default_function->arguments->children.emplace_back(make_intrusive<ASTLiteral>(astText(*type, type_text)));
            default_expression = default_function;
        }

        if (!default_expression && !type)
            return false;
    }
    else if (s_auto_increment.ignore(pos, expected))
    {
        default_specifier = ColumnDefaultSpecifier::AutoIncrement;
        /// if type is not provided for a column with AUTO_INCREMENT then using INT by default
        if (!type)
        {
            const String type_int("INT");
            Tokens tokens(type_int.data(), type_int.data() + type_int.size());
            Pos tmp_pos(tokens, pos.max_depth, pos.max_backtracks);
            Expected tmp_expected;
            ParserDataType().parse(tmp_pos, type, tmp_expected);
        }
    }
    /// This will rule out unusual expressions like *, t.* that cannot appear in DEFAULT
    if (default_expression && !dynamic_cast<const ASTWithAlias *>(default_expression.get()))
        return false;

    if (require_type && !type && !default_expression)
        return false; /// reject column name without type

    if (!is_comment)
    {
        if ((type || default_expression) && allow_null_modifiers && !null_modifier.has_value())
        {
            if (s_not.ignore(pos, expected))
            {
                if (!s_null.ignore(pos, expected))
                    return false;
                null_modifier.emplace(false);
            }
            else if (s_null.ignore(pos, expected))
                null_modifier.emplace(true);
        }
    }

    /** The remaining modifiers can be written in any order, and each of them at most once.
      * `ASTColumnDeclaration::formatImpl` prints them in a fixed canonical order, but there is no
      * reason to demand that order from the user: `CODEC(ZSTD) COMMENT 'text'` is as unambiguous as
      * `COMMENT 'text' CODEC(ZSTD)`.
      */
    while (true)
    {
        if (!comment_expression && s_comment.ignore(pos, expected))
        {
            /// should be followed by a string literal
            if (!string_literal_parser.parse(pos, comment_expression, expected))
                return false;
        }
        else if (!codec_expression && s_codec.ignore(pos, expected))
        {
            if (!codec_parser.parse(pos, codec_expression, expected))
                return false;
        }
        else if (!statistics_desc_expression && s_stat.ignore(pos, expected))
        {
            if (!stat_type_parser.parse(pos, statistics_desc_expression, expected))
                return false;
        }
        else if (!ttl_expression && s_ttl.ignore(pos, expected))
        {
            if (!expression_parser.parse(pos, ttl_expression, expected))
                return false;
        }
        else if (!collation_expression && s_collate.ignore(pos, expected))
        {
            if (!collation_parser.parse(pos, collation_expression, expected))
                return false;
        }
        else if (!primary_key_specifier && s_primary_key.ignore(pos, expected))
        {
            primary_key_specifier = true;
        }
        else if (!settings && s_settings.checkWithoutMoving(pos, expected))
        {
            /// When the keyword `SETTINGS` appear here, it can be a column settings declaration or query settings
            /// For example:
            /// - Column settings: `ALTER TABLE xx MODIFY COLUMN yy <new_type> SETTINGS (name = value)`
            /// - Query settings: ` ALTER TABLE xx MODIFY COLUMN yy <new_type> SETTINGS mutation_sync = 2`
            /// So after parsing keyword `SETTINGS`, we check if it's followed by an `(` then it's the column
            /// settings, otherwise it's the query settings, they do not belong to the column declaration,
            /// and we need to move `pos` back to the origin position and stop.
            auto old_pos = pos;
            s_settings.ignore(pos, expected);

            ParserToken parser_opening_bracket(TokenType::OpeningRoundBracket);
            if (!parser_opening_bracket.ignore(pos, expected))
            {
                pos = old_pos;
                break;
            }

            if (!settings_parser.parse(pos, settings, expected))
                return false;
            ParserToken parser_closing_bracket(TokenType::ClosingRoundBracket);
            if (!parser_closing_bracket.ignore(pos, expected))
                return false;
        }
        else
            break;
    }

    node = column_declaration;

    if (type)
        column_declaration->setType(std::move(type));

    column_declaration->null_modifier = null_modifier;

    column_declaration->default_specifier = default_specifier;
    if (default_expression)
    {
        column_declaration->ephemeral_default = ephemeral_default;
        column_declaration->setDefaultExpression(std::move(default_expression));
    }

    if (comment_expression)
        column_declaration->setComment(std::move(comment_expression));

    if (codec_expression)
        column_declaration->setCodec(std::move(codec_expression));

    if (settings)
        column_declaration->setSettings(std::move(settings));

    if (statistics_desc_expression)
        column_declaration->setStatisticsDesc(std::move(statistics_desc_expression));

    if (ttl_expression)
        column_declaration->setTTL(std::move(ttl_expression));

    if (collation_expression)
        column_declaration->setCollation(std::move(collation_expression));

    column_declaration->primary_key_specifier = primary_key_specifier;

    return true;
}

class ParserColumnDeclarationList : public IParserBase
{
public:
    explicit ParserColumnDeclarationList(bool require_type_ = true, bool allow_null_modifiers_ = true, bool check_keywords_after_name_ = false)
        : require_type(require_type_)
        , allow_null_modifiers(allow_null_modifiers_)
        , check_keywords_after_name(check_keywords_after_name_)
    {
    }

protected:
    [[nodiscard]] const char * getName() const override { return "column declaration list"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;

    const bool require_type;
    const bool allow_null_modifiers;
    const bool check_keywords_after_name;
};


/** CODEC name (codec, ...) for a column or a subcolumn.
  * Fails on a column named `codec`, such as `codec Nullable(String)`, so that the column parser gets it.
  */
class ParserCodecDeclaration : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "codec declaration"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};


/** name BY expr TYPE typename(arg1, arg2, ...) GRANULARITY value */
class ParserIndexDeclaration : public IParserBase
{
public:
    ParserIndexDeclaration() = default;

protected:
    [[nodiscard]] const char * getName() const override { return "index declaration"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

class ParserStatisticsDeclaration : public IParserBase
{
public:
    ParserStatisticsDeclaration() = default;

protected:
    [[nodiscard]] const char * getName() const override { return "statistics declaration"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

class ParserStatisticsDeclarationWithoutTypes : public IParserBase
{
public:
    ParserStatisticsDeclarationWithoutTypes() = default;

protected:
    [[nodiscard]] const char * getName() const override { return "statistics declaration"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};


class ParserConstraintDeclaration : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "constraint declaration"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

/// the part of a projection declaration after its name: `(SELECT ...)` or `INDEX ... TYPE ...`,
/// optionally followed by `WITH SETTINGS (...)`
bool parseProjectionDeclarationBody(IParser::Pos & pos, Expected & expected, const String & name, ASTPtr & node);

class ParserProjectionDeclaration : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "projection declaration"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

class ParserForeignKeyDeclaration : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "foreign key declaration"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

class ParserTablePropertyDeclaration : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "table property (column, index, constraint) declaration"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};


class ParserIndexDeclarationList : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "index declaration list"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

class ParserConstraintDeclarationList : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "constraint declaration list"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

class ParserProjectionDeclarationList : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "projection declaration list"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};


class ParserTablePropertiesDeclarationList : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "columns or indices declaration list"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};


/**
  * [ENGINE = name] [PARTITION BY expr] [ORDER BY expr] [PRIMARY KEY expr] [SAMPLE BY expr] [SETTINGS name = value, ...]
  */
class ParserStorage : public IParserBase
{
public:
    /// What kind of engine we're going to parse.
    enum EngineKind
    {
        TABLE_ENGINE,
        DATABASE_ENGINE,
    };

    explicit ParserStorage(EngineKind engine_kind_) : engine_kind(engine_kind_) {}

protected:
    [[nodiscard]] const char * getName() const override { return "storage definition"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
    EngineKind engine_kind;
};

/** Query like this:
  * CREATE|ATTACH TABLE [IF NOT EXISTS] [db.]name [UUID 'uuid'] [ON CLUSTER cluster]
  * (
  *     name1 type1,
  *     name2 type2,
  *     ...
  *     INDEX name1 expr TYPE type1(args) GRANULARITY value,
  *     ...
  * ) ENGINE = engine
  *   [DEFINER = {user_name | CURRENT_USER}] [SQL SECURITY {DEFINER | INVOKER | NONE}]
  *
  * Or:
  * CREATE|ATTACH TABLE [IF NOT EXISTS] [db.]name [UUID 'uuid'] [ON CLUSTER cluster] AS [db2.]name2 [ENGINE = engine]
  *
  * Or:
  * CREATE|ATTACH TABLE [IF NOT EXISTS] [db.]name [UUID 'uuid'] [ON CLUSTER cluster] [ENGINE = engine] AS SELECT ...
  *
  * Or (for engines that supports schema inference):
  * CREATE|ATTACH TABLE [IF NOT EXISTS] [db.]name [UUID 'uuid'] [ON CLUSTER cluster] ENGINE = engine
  */
class ParserCreateTableQuery : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "CREATE TABLE or ATTACH TABLE query"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

class ParserTableOverrideDeclaration : public IParserBase
{
public:
    const bool is_standalone;
    explicit ParserTableOverrideDeclaration(bool is_standalone_ = true) : is_standalone(is_standalone_) { }

protected:
    [[nodiscard]] const char * getName() const override { return "table override declaration"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

class ParserTableOverridesDeclarationList : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "table overrides declaration list"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

/// CREATE|ATTACH DATABASE db [ENGINE = engine]
class ParserCreateDatabaseQuery : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "CREATE DATABASE query"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

/// CREATE[OR REPLACE]|ATTACH [[MATERIALIZED] VIEW] | [VIEW]] [IF NOT EXISTS] [db.]name [UUID 'uuid'] [TO [db.]name] [ENGINE = engine] [POPULATE] AS SELECT ...
class ParserCreateViewQuery : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "CREATE VIEW query"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

/// Parses complete dictionary create query. Uses ParserDictionary and
/// ParserDictionaryAttributeDeclaration. Produces ASTCreateQuery.
/// CREATE DICTIONARY [IF NOT EXISTS] [db.]name (attrs) PRIMARY KEY key SOURCE(s(params)) LAYOUT(l(params)) LIFETIME([min v1 max] v2) [RANGE(min v1 max v2)]
class ParserCreateDictionaryQuery : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "CREATE DICTIONARY"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

/// CREATE NAMED COLLECTION name [ON CLUSTER cluster]
class ParserCreateNamedCollectionQuery : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "CREATE NAMED COLLECTION"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};


/** Query like this:
  * CREATE|ATTACH TABLE [IF NOT EXISTS] [db.]name
  * (
  *     name1 type1,
  *     name2 type2,
  *     ...
  *     INDEX name1 expr TYPE type1(args) GRANULARITY value,
  *     ...
  *     PRIMARY KEY expr
  * ) ENGINE = engine
  *
  * Or:
  * CREATE|ATTACH TABLE [IF NOT EXISTS] [db.]name AS [db2.]name2 [ENGINE = engine]
  *
  * Or:
  * CREATE|ATTACH TABLE [IF NOT EXISTS] [db.]name AS ENGINE = engine SELECT ...
  *
  * Or:
  * CREATE|ATTACH DATABASE db [ENGINE = engine]
  *
  * Or:
  * CREATE[OR REPLACE]|ATTACH [[MATERIALIZED] VIEW] | [VIEW]] [IF NOT EXISTS] [db.]name [TO [db.]name] [ENGINE = engine] [POPULATE] AS SELECT ...
  */
class ParserCreateQuery : public IParserBase
{
public:
    [[nodiscard]] MapWithMemoryTracking<String, Documentation> getDocumentation() const override;

protected:
    [[nodiscard]] const char * getName() const override { return "CREATE TABLE or ATTACH TABLE query"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

}
